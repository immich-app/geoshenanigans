//! Search entities over the geocoder's own records. Nothing here copies a name or a point:
//! place nodes, boundary polygons and POI records are read from the mapped geocoder files, and
//! the only derived table is the pair of polygon bitmaps and their node and point columns.
use crate::bitmap::Bitmap;
use crate::extras::{record_ref, Extras, KIND_PLACE_NODE, KIND_POI, KIND_POLYGON};
use crate::model::*;
use crate::query::admin_fields::Own;
use memmap2::Mmap;
use query_server::{coords_in_range, AdminPolygon, Index, PlaceNode, PoiRecord, NO_DATA};
use std::borrow::Cow;

/// Derived boundary slot: polygon index, label node (NO_DATA without one) and label point (the
/// label node's, else the ring's point on surface).
#[derive(Clone, Copy, Debug)]
pub struct BoundarySlot {
    pub poly: u32,
    pub node: u32,
    pub lat: f32,
    pub lng: f32,
}

impl BoundarySlot {
    pub fn linked(&self) -> bool {
        self.node != NO_DATA
    }

    /// The records whose extra names are the slot's: its polygon, then its label node.
    pub fn record_refs(&self) -> Vec<u32> {
        let mut refs = vec![record_ref(KIND_POLYGON, self.poly)];
        if self.linked() {
            refs.push(record_ref(KIND_PLACE_NODE, self.node));
        }
        refs
    }
}

/// A boundary's names: its primary name, its label node's (when the node kept it) else the one
/// its record goes by; and its own name where that is another, the record's, or for a polygon that
/// goes by its node's English name the name it had (admin_own_names.bin).
pub fn slot_name_ids(geo: &Index, s: &BoundarySlot) -> (u32, Option<u32>) {
    let shown = polygon_raw(geo, s.poly).map_or(NO_DATA, |ap| ap.name_id);
    let own = geo.admin_own_name(s.poly).unwrap_or(shown);
    let node = if s.linked() { place_node_raw(geo, s.node).map_or(NO_DATA, |pn| pn.name_id) } else { NO_DATA };
    let primary = if node != NO_DATA { node } else { shown };
    if own != NO_DATA && own != primary {
        return (primary, Some(own));
    }
    (primary, None)
}


/// Place node `i`; None past the place nodes.
pub fn place_node_raw(geo: &Index, i: u32) -> Option<PlaceNode> {
    geo.place_node_record(i)
}

/// Admin polygon `i`, a tombstone's record too; None past the polygons.
pub fn polygon_raw(geo: &Index, i: u32) -> Option<AdminPolygon> {
    geo.admin_polygon_record(i)
}

/// POI record `i`, a tombstone's too; None without POIs, past the records, or for one whose row
/// does not read.
pub fn poi_raw(geo: &Index, i: u32) -> Option<PoiRecord> {
    geo.poi_records.as_ref()?.record(i)
}

pub fn cc_of(code: u16) -> [u8; 2] {
    [(code >> 8) as u8, (code & 0xFF) as u8]
}

pub fn cc_str(cc: &[u8; 2]) -> &str {
    std::str::from_utf8(cc).unwrap_or("")
}

/// The most admin_parents links `parent_cc` follows, as the server's chain walk
/// (find_admin_from_chain_in).
const COUNTRY_WALK_STEPS: usize = 15;

/// Country of a record through its parent polygon: a POI's containing one, a boundary's own, a
/// place node's claiming boundary (NO_DATA unless the node is its label). Only countries and
/// postal areas carry a code, so a polygon without one asks its admin_parents chain, up to
/// COUNTRY_WALK_STEPS links and never round a loop; where there is no parent (NO_DATA), the set
/// has no chain (admin and admin-minimal modes) or the chain ends without a code, the boundaries
/// at the record's `point` answer (none at sea).
pub fn parent_cc(geo: &Index, parent: u32, point: Option<(f32, f32)>) -> [u8; 2] {
    let mut seen = [NO_DATA; COUNTRY_WALK_STEPS];
    let mut poly = parent;
    for step in 0..COUNTRY_WALK_STEPS {
        let Some(ap) = (poly != NO_DATA).then(|| polygon_raw(geo, poly)).flatten() else { break };
        if ap.country_code != 0 {
            return cc_of(ap.country_code);
        }
        seen[step] = poly;
        let Some(parents) = geo.admin_parents.as_ref().filter(|p| u64::from(poly) < p.len() / 4) else { break };
        poly = parents.read_at::<u32>(u64::from(poly));
        if seen[..=step].contains(&poly) {
            break;
        }
    }
    point
        .and_then(|(lat, lng)| geo.country_code_at(f64::from(lat), f64::from(lng)))
        .map_or([0, 0], |cc| cc.map(|b| b.to_ascii_uppercase()))
}

/// The kind and type of a boundary by its label node. A label without a settlement type
/// (county, state, region, ...) only places the boundary, which keeps its own type.
pub fn boundary_kind_and_type(ap: &AdminPolygon, label: Option<&PlaceNode>) -> (Kind, Cow<'static, str>) {
    let label = label.filter(|pn| pn.place_type != query_server::PLACE_NODE_LABEL_TYPE);
    (if label.is_some() { Kind::Linked } else { Kind::Area }, boundary_type(ap, label))
}

fn boundary_type(ap: &AdminPolygon, linked_node: Option<&PlaceNode>) -> Cow<'static, str> {
    if let Some(f) = query_server::place_type_to_field(ap.place_type_override) {
        return Cow::Borrowed(f);
    }
    if let Some(pn) = linked_node {
        return Cow::Borrowed(PLACE_NODE_TYPES.get(pn.place_type as usize).copied().unwrap_or("place"));
    }
    if ap.admin_level == 2 {
        return Cow::Borrowed("country");
    }
    Cow::Owned(format!("admin{}", ap.admin_level))
}

/// Node ids, then points, in polygon order within each column. Each column's
/// membership bitmap follows the data. The footer counts polygons and label nodes.
pub struct Boundaries {
    map: Mmap,
    polygons: usize,
    labelled: usize,
    unlabelled: usize,
    bits: usize,
}

impl Boundaries {
    pub fn open(map: Mmap) -> Result<Self, String> {
        let footer = map.len().checked_sub(8).ok_or("missing boundary footer")?;
        let read = |at| u32::from_le_bytes(map[at..][..4].try_into().unwrap()) as usize;
        let (polygons, labelled) = (read(footer), read(footer + 4));
        let bits = footer.checked_sub(Bitmap::bytes(polygons) * 2).ok_or("missing boundary bitmaps")?;
        let points = bits.checked_sub(labelled.checked_mul(4).ok_or("invalid node count")?).ok_or("missing boundary nodes")?;
        if points % 8 != 0 || labelled + points / 8 > polygons {
            return Err("invalid boundary columns".into());
        }
        Ok(Self { map, polygons, labelled, unlabelled: points / 8, bits })
    }

    fn bitmap(&self, linked: bool) -> Bitmap<'_> {
        let offset = self.bits + if linked { 0 } else { Bitmap::bytes(self.polygons) };
        Bitmap::new(&self.map[offset..], self.polygons).unwrap()
    }

    pub fn len(&self) -> usize { self.labelled + self.unlabelled }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    fn u32_at(&self, at: usize) -> u32 {
        u32::from_le_bytes(self.map[at..][..4].try_into().unwrap())
    }

    pub fn by_polygon(&self) -> impl Iterator<Item = usize> + '_ {
        self.slots_by_polygon().map(|(_, pos)| pos)
    }

    pub(crate) fn slots_by_polygon(&self) -> impl Iterator<Item = (u32, usize)> + '_ {
        let (labels, points) = (self.bitmap(true), self.bitmap(false));
        (0..self.polygons).filter_map(move |p| {
            let pos = match labels.rank(p)? {
                (rank, true) => rank,
                _ => {
                    let (rank, present) = points.rank(p)?;
                    if !present || rank >= self.unlabelled { return None; }
                    self.labelled + rank
                }
            };
            Some((p as u32, pos))
        })
    }

    pub fn at(&self, geo: &Index, pos: usize) -> Option<BoundarySlot> {
        let linked = pos < self.labelled;
        let rank = if linked { pos } else { pos.checked_sub(self.labelled)? };
        let poly = self.bitmap(linked).select(rank)?;
        self.read(geo, poly as u32, pos)
    }

    pub(crate) fn read(&self, geo: &Index, poly: u32, pos: usize) -> Option<BoundarySlot> {
        if poly >= geo.admin_polygon_count() { return None; }
        if pos < self.labelled {
            let node = self.u32_at(pos * 4);
            let pn = geo.place_node_record(node)?;
            if pn.is_visible() || pn._pad1 & PLACE_FLAG_LABEL_OF == 0 || pn.parent_poly_id != poly {
                return None;
            }
            Some(BoundarySlot { poly, node, lat: pn.lat, lng: pn.lng })
        } else if pos < self.len() {
            let at = self.labelled * 4 + (pos - self.labelled) * 8;
            let (lat, lng) = (f32::from_bits(self.u32_at(at)), f32::from_bits(self.u32_at(at + 4)));
            coords_in_range(lat as f64, lng as f64).then_some(BoundarySlot { poly, node: NO_DATA, lat, lng })
        } else { None }
    }

    pub(crate) fn label_node(&self, poly: u32) -> Option<u32> {
        let (rank, present) = self.bitmap(true).rank(poly as usize)?;
        (present && rank < self.labelled).then(|| self.u32_at(rank * 4))
    }

    pub fn find(&self, geo: &Index, poly: u32) -> Option<BoundarySlot> {
        let (rank, linked) = self.bitmap(true).rank(poly as usize)?;
        if linked {
            if rank >= self.labelled { return None; }
            return self.read(geo, poly, rank);
        }
        let (rank, present) = self.bitmap(false).rank(poly as usize)?;
        if !present || rank >= self.unlabelled { return None; }
        self.read(geo, poly, self.labelled + rank)
    }
}

/// Query-time view of one sub-index's entities.
pub struct Entities<'a> {
    pub geo: &'a Index,
    pub n_place_nodes: u32,
    pub bnd: Boundaries,
    pub extras: Option<Extras>,
}

impl<'a> Entities<'a> {
    /// Slot of boundary entity `n_place_nodes + poly` (entity ids are record ids, stable across
    /// daily builds); None for a polygon without one.
    pub fn slot(&self, poly: u32) -> Option<BoundarySlot> {
        self.bnd.find(self.geo, poly)
    }

    pub fn is_poi(e: u32) -> bool {
        e & POI_BIT != 0
    }

    /// Where entity `e` is; None for a boundary without a slot, and for an entity whose record
    /// does not read.
    pub fn point(&self, e: u32) -> Option<(f32, f32)> {
        if Self::is_poi(e) {
            return poi_raw(self.geo, e & !POI_BIT).map(|r| (r.lat, r.lng));
        }
        if e < self.n_place_nodes {
            return place_node_raw(self.geo, e).map(|p| (p.lat, p.lng));
        }
        self.slot(e - self.n_place_nodes).map(|s| (s.lat, s.lng))
    }

    /// The records whose extra names are entity `e`'s.
    pub fn record_refs(&self, e: u32) -> Vec<u32> {
        if Self::is_poi(e) {
            return vec![record_ref(KIND_POI, e & !POI_BIT)];
        }
        if e < self.n_place_nodes {
            return vec![record_ref(KIND_PLACE_NODE, e)];
        }
        self.slot(e - self.n_place_nodes).map(|s| s.record_refs()).unwrap_or_default()
    }

    /// The record's own name of entity `e` (empty for a boundary without a slot, and for an
    /// entity whose record does not read).
    pub fn base_name(&self, e: u32) -> Cow<'a, str> {
        let id = if Self::is_poi(e) {
            poi_raw(self.geo, e & !POI_BIT).map(|r| r.name_id)
        } else if e < self.n_place_nodes {
            place_node_raw(self.geo, e).map(|p| p.name_id)
        } else {
            self.slot(e - self.n_place_nodes).map(|s| slot_name_ids(self.geo, &s).0)
        };
        id.map_or(Cow::Borrowed(""), |id| self.geo.get_string(id))
    }

    /// The name a posting matched: the record's own (ord 0) or an extra name.
    pub fn name(&self, e: u32, ord: u8) -> Cow<'a, str> {
        if ord == 0 || ord >= crate::constants::MAX_NAME_ORD {
            return self.base_name(e);
        }
        if ord == crate::constants::ORD_BOUNDARY_NAME {
            if !Self::is_poi(e) && e >= self.n_place_nodes {
                if let Some(s) = self.slot(e - self.n_place_nodes) {
                    if let (_, Some(own)) = slot_name_ids(self.geo, &s) {
                        return self.geo.get_string(own);
                    }
                }
            }
            return self.base_name(e);
        }
        match self.extras.as_ref().and_then(|x| x.name_at(&self.record_refs(e), ord)) {
            Some((n, _)) => Cow::Owned(n.to_string()),
            None => self.base_name(e),
        }
    }

    /// Entity `e` as its admin fields see it (query::admin_fields): a boundary an area at its
    /// rank_address, else at its search rank in its country, as the core ranks one; a place node
    /// at its rank_address; a POI, and an entity that is nowhere (`point`), as a POI.
    pub fn own(&self, e: u32) -> Own {
        if Self::is_poi(e) {
            return Own::POI;
        }
        if e < self.n_place_nodes {
            return place_node_raw(self.geo, e).map_or(Own::POI, |p| Own { rank: p.rank_address, area: false });
        }
        let Some((s, ap)) = self.slot(e - self.n_place_nodes).and_then(|s| Some((s, polygon_raw(self.geo, s.poly)?))) else {
            return Own::POI;
        };
        let rank = match ap.rank_address {
            0 => query_server::area_search_rank(&ap, cc_str(&parent_cc(self.geo, s.poly, Some((s.lat, s.lng))))),
            rank => rank,
        };
        Own { rank, area: true }
    }

    /// The kind and type of entity `e`; None for one that is nowhere (`point`).
    pub fn kind_and_type_of(&self, e: u32) -> Option<(Kind, Cow<'a, str>)> {
        if Self::is_poi(e) {
            let r = poi_raw(self.geo, e & !POI_BIT)?;
            return Some((Kind::Poi, Cow::Owned(self.geo.poi_meta.category_name(r.category).to_string())));
        }
        if e < self.n_place_nodes {
            let p = place_node_raw(self.geo, e)?;
            let t = PLACE_NODE_TYPES.get(p.place_type as usize).copied().unwrap_or("place");
            return Some((place_node_kind(p.place_type), Cow::Borrowed(t)));
        }
        let (s, ap) = self.slot(e - self.n_place_nodes).and_then(|s| Some((s, polygon_raw(self.geo, s.poly)?)))?;
        // Typed as the build typed it for ranking (PlacesSource::fill): by its label node.
        let node = s.linked().then(|| place_node_raw(self.geo, s.node)).flatten();
        Some(boundary_kind_and_type(&ap, node.as_ref()))
    }

    /// The kind and type of entity `e` (`kind_and_type_of`), of no type for one that is nowhere:
    /// a POI, a place, or an area for a boundary without a slot.
    pub fn kind_and_type(&self, e: u32) -> (Kind, Cow<'a, str>) {
        self.kind_and_type_of(e).unwrap_or_else(|| {
            let k = if Self::is_poi(e) {
                Kind::Poi
            } else if e < self.n_place_nodes {
                Kind::Place
            } else {
                Kind::Area
            };
            (k, Cow::Borrowed(""))
        })
    }

    /// An area: of kind Area, or of an area type, by the kind and type of an entity.
    pub fn is_area(k: Kind, t: &str) -> bool {
        k == Kind::Area || crate::constants::AREA_TYPES.contains(&t)
    }

    /// A settlement: a visible place node of a settlement type (city, town, village, hamlet) or a
    /// boundary a place node labels, of no area type; not a suburb-like node, not a small place
    /// and not a POI. By the kind and type of an entity.
    pub fn is_settlement(k: Kind, t: &str) -> bool {
        matches!(k, Kind::Place | Kind::Linked)
            && !crate::constants::AREA_TYPES.contains(&t)
            && !crate::model::is_small_place(k, t)
    }
}

#[cfg(test)]
mod tests {
    use crate::fixture::{build_search, Geo, TempDir};
    use crate::model::Kind;
    use crate::query::Searcher;
    use crate::reader::SearchIndex;

    #[test]
    fn a_labelled_boundary_has_its_label_nodes_type() {
        let mut g = Geo::default();
        // An admin8 boundary without a place type override, labelled by a town node.
        let poly = g.boundary("Testville", 8, [10.0, 20.0, 10.2, 20.2]);
        let node = g.place("Testville", 1, 10.1, 20.1);
        g.claim(poly, node);
        let dir = TempDir::new("label-type");
        let geo = g.load(&dir.0.join("geo"));
        let out = dir.0.join("idx");
        build_search(&geo, &out, None);
        let idx = SearchIndex::open(&geo, &out, None, None).unwrap();

        let (found, _) = Searcher::new(&idx).search("Testville", 5);

        // The boundary is entity n_place_nodes (1) + its polygon; its node is not its own.
        let got: Vec<_> = found.iter().map(|f| (f.hit.entity, f.kind, f.typ.as_str())).collect();
        assert_eq!(got, [(1 + poly, Kind::Linked, "town")]);
    }

    #[test]
    fn a_boundary_labelled_by_a_node_without_a_settlement_type_keeps_its_own_type() {
        let mut g = Geo::default();
        let poly = g.boundary("Texas", 4, [10.0, 20.0, 10.2, 20.2]);
        let node = g.place("Texas", query_server::PLACE_NODE_LABEL_TYPE, 10.1, 20.1);
        g.claim(poly, node);
        let dir = TempDir::new("label-without-type");
        let geo = g.load(&dir.0.join("geo"));
        let out = dir.0.join("idx");
        build_search(&geo, &out, None);
        let idx = SearchIndex::open(&geo, &out, None, None).unwrap();

        let (found, _) = Searcher::new(&idx).search("Texas", 5);

        let got: Vec<_> = found.iter().map(|f| (f.hit.entity, f.kind, f.typ.as_str())).collect();
        assert_eq!(got, [(1 + poly, Kind::Area, "admin4")]);
    }

    #[test]
    fn only_a_settlement_label_types_its_boundary() {
        let mut g = Geo::default();
        let poly = g.boundary("Region", 4, [10.0, 20.0, 10.2, 20.2]);
        let town = g.place("Town", 1, 10.1, 20.1);
        let label = g.place("Label", query_server::PLACE_NODE_LABEL_TYPE, 10.1, 20.1);
        let dir = TempDir::new("boundary-kind");
        let geo = g.load(&dir.0.join("geo"));
        let ap = geo.admin_polygon(poly).unwrap();
        let node = |i| geo.place_node_record(i).unwrap();

        assert_eq!(super::boundary_kind_and_type(&ap, Some(&node(town))), (Kind::Linked, "town".into()));
        assert_eq!(super::boundary_kind_and_type(&ap, Some(&node(label))), (Kind::Area, "admin4".into()));
        assert_eq!(super::boundary_kind_and_type(&ap, None), (Kind::Area, "admin4".into()));
    }
}
