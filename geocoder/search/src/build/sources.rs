use crate::{
    constants::*,
    index::{areas::AreaLabel, entities::*, invalid},
    model::{default_importance_units, PLACE_NODE_TYPES},
    tags::TagBundle,
};
use query_server::{AdminPolygon, Index, SideBlocks, NO_DATA, POI_FLAG_SECONDARY_RING};
use std::{io, path::Path};

pub(crate) fn side(path: &Path, count: u32) -> io::Result<Option<SideBlocks>> {
    if !path.try_exists()? {
        return Ok(None);
    }
    let name = path.to_str().ok_or_else(|| invalid("non UTF-8 dataset path"))?;
    let bytes = query_server::mmap_file(name).map_err(invalid)?;
    bytes.advise_in_order(true);
    let rows = SideBlocks::open(bytes, name).map_err(invalid)?;
    if rows.count() != count {
        return Err(invalid(format!("{} has {} rows, expected {count}", path.display(), rows.count())));
    }
    Ok(Some(rows))
}

#[derive(Clone, Copy)]
pub(super) enum SourceRow {
    Place(query_server::PlaceNode),
    Area(AdminPolygon),
    Poi(query_server::PoiRecord),
}
impl SourceRow {
    pub(super) fn is_unnamed_poi(self) -> bool {
        matches!(self, Self::Poi(p) if p.name_id == NO_DATA)
    }

    pub(super) fn read(geo: &Index, e: EntityRef) -> Option<Self> {
        let i = e.record();
        match e.kind() {
            EntityKind::Place => geo
                .place_node_record(i)
                .filter(|p| p.is_visible() && p.name_id != NO_DATA && (p.place_type as usize) < PLACE_NODE_TYPES.len())
                .map(SourceRow::Place),
            // One result per OSM object: the parts of a multi-part boundary but the one the builder
            // keeps, like a multipolygon POI's rings but one, are no entities of their own.
            EntityKind::Area => Self::area(geo, i).filter(|row| !matches!(row, Self::Area(a) if a.secondary_part)),
            EntityKind::Poi => geo.poi_record(i).filter(|p| p.flags & POI_FLAG_SECONDARY_RING == 0).map(SourceRow::Poi),
            _ => None,
        }
    }

    /// Polygon `slot` as an area, an entity or a part the builder leaves out of search, which is
    /// no entity but is named all the same.
    pub(super) fn area(geo: &Index, slot: u32) -> Option<Self> {
        geo.admin_polygon(slot)
            .filter(|p| {
                ((COUNTRY_LEVEL..=ADMIN_LEVEL_MAX).contains(&p.admin_level) || p.admin_level == PLACE_AREA_LEVEL)
                    && geo.admin_geometry.has_rings(p)
            })
            .map(SourceRow::Area)
    }

    pub(super) fn point(self, geo: &Index) -> Option<(f64, f64)> {
        match self {
            Self::Area(a) => geo.area_centre(&a),
            Self::Place(p) => Some((p.lat.into(), p.lng.into())),
            Self::Poi(p) => Some((p.lat.into(), p.lng.into())),
        }
        .filter(|&(lat, lon)| query_server::coords_in_range(lat, lon))
    }
    pub(super) fn name_id(self) -> u32 {
        match self {
            Self::Area(a) => a.name_id,
            Self::Place(p) => p.name_id,
            Self::Poi(p) => p.name_id,
        }
    }
    pub(super) fn country(self) -> Option<[u8; 2]> {
        match self {
            Self::Area(a) => query_server::country_code_bytes(a.country_code),
            _ => None,
        }
    }
    pub(super) fn is_country(self) -> bool {
        matches!(self,Self::Area(a) if a.admin_level==COUNTRY_LEVEL)
    }
    pub(super) fn max_rank(self, geo: &Index, point: (f64, f64)) -> u8 {
        let rank = match self {
            Self::Place(p) if p.rank_address == 0 => query_server::PLACE_NODE_SEARCH_RANK[p.place_type as usize],
            Self::Place(p) => p.rank_address,
            Self::Area(a) if a.rank_address == 0 => {
                // Approximate geometry_to_rank by rank_search. Even a country outside
                // the address hierarchy can supply the country's search rank rules.
                let country = self
                    .country()
                    .or_else(|| geo.find_admin(point.0, point.1).country_code)
                    .unwrap_or_default()
                    .map(|b| b.to_ascii_uppercase());
                query_server::area_search_rank(&a, std::str::from_utf8(&country).unwrap_or(""))
            }
            Self::Area(a) => a.rank_address,
            Self::Poi(_) => MAX_ADDRESS_RANK,
        };
        rank.min(MAX_ADDRESS_RANK)
    }

    pub(super) fn settlement(self, e: EntityRef, areas: &crate::index::areas::AreaRanges) -> bool {
        match self {
            Self::Place(p) => crate::model::is_populated_place_type(PLACE_NODE_TYPES[p.place_type as usize]),
            Self::Area(_) => areas.device_label(e.record()) & AREA_LABEL_SETTLEMENT != 0,
            Self::Poi(_) => false,
        }
    }

    fn ranks(self, cc: &str) -> (u8, u8) {
        match self {
            Self::Place(p) => (query_server::PLACE_NODE_SEARCH_RANK[p.place_type as usize], p.rank_address),
            Self::Area(a) => (query_server::area_search_rank(&a, cc), a.rank_address),
            Self::Poi(_) => (POI_SEARCH_RANK, POI_SEARCH_RANK),
        }
    }
}
/// Full-profile object identities come from the builder's stable slot sidecars.
/// The four-byte slot prefix carries its type, tombstone flag and tier.
pub(crate) struct OsmRows(memmap2::Mmap);
impl OsmRows {
    pub(crate) fn open(path: &Path, count: u32) -> io::Result<Option<Self>> {
        if !path.try_exists()? {
            return Ok(None);
        }
        let bytes = crate::index::map(path)?;
        use crate::index::number;
        if number(&bytes, 0) != Some(OSM_SLOT_MAGIC)
            || number(&bytes, 4) != Some(OSM_SLOT_VERSION)
            || number(&bytes, 8) != Some(count)
            || bytes.len() as u64 != OSM_SLOT_HEADER as u64 + u64::from(count) * OSM_SLOT_BYTES as u64
        {
            return Err(invalid(format!("invalid OSM row map {}", path.display())));
        }
        Ok(Some(Self(bytes)))
    }
    pub(crate) fn get(&self, i: u32) -> Option<OsmRef> {
        let at = (i as usize).checked_mul(OSM_SLOT_BYTES)?.checked_add(OSM_SLOT_HEADER)?;
        let bytes = self.0.get(at..)?.get(..OSM_SLOT_BYTES)?;
        if bytes[1] & OSM_SLOT_TOMBSTONE != 0 {
            return None;
        }
        let kind = match bytes[0] {
            1 => OsmKind::Node,
            2 => OsmKind::Way,
            3 => OsmKind::Relation,
            _ => return None,
        };
        let stable_id = u64::from_le_bytes(bytes[4..].try_into().ok()?);
        // Slot assignment distinguishes a relation's rings. Search exposes the OSM object they share.
        let id = match kind {
            OsmKind::Relation => stable_id >> OSM_RELATION_RING_BITS,
            _ => stable_id,
        };
        (id != 0).then_some(OsmRef { kind, id })
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static AREA_CENTRES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static SOURCE_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static NAME_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static COUNTRY_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static FULL_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) struct Candidate {
    pub entity: EntityRef,
    row: SourceRow,
    centre: std::cell::OnceCell<Option<AreaLabel>>,
    pub rank_search: u8,
    pub rank_address: u8,
    pub importance: u32,
    outer: Option<u32>,
    area_country: Option<[u8; 2]>,
}

impl Candidate {
    fn centre(&self, records: &CoreRecords<'_>) -> Option<AreaLabel> {
        *self.centre.get_or_init(|| records.centre(self.entity, self.row, self.outer))
    }

    pub(crate) fn settlement(&self, areas: &crate::index::areas::AreaRanges) -> bool {
        self.row.settlement(self.entity, areas)
    }

    pub(crate) fn point(&self, records: &CoreRecords<'_>) -> Option<(f64, f64)> {
        Some(self.centre(records)?.point)
    }

    pub(crate) fn country(&self, records: &CoreRecords<'_>) -> Option<[u8; 2]> {
        let cc = if self.entity.kind() == EntityKind::Area {
            self.area_country
        } else {
            records.chain_country(self.outer).or_else(|| records.country_at(self.point(records)?))
        };
        cc.map(|v| v.map(|b| b.to_ascii_lowercase()))
    }

    pub(crate) fn categories<'a>(&self, records: &'a CoreRecords<'_>) -> impl Iterator<Item = Category<'a>> {
        records.categories(self.entity, self.row)
    }

    pub(crate) fn category<'a>(&self, records: &'a CoreRecords<'_>) -> Category<'a> {
        records.category(self.entity, self.row)
    }
}

/// Polygon `slot`, then the part the builder keeps of its object where search leaves `slot` out
/// (Index::kept_part): that part is no entity, so no address word names it, and its places are in
/// its kept part, which the object's words name.
pub(crate) fn with_kept(geo: &Index, slot: u32) -> impl Iterator<Item = u32> {
    std::iter::once(slot).chain(geo.kept_part(slot))
}

/// The parts search leaves out of each object, ascending, by the part it keeps (Index::kept_part).
pub(crate) fn left_out_parts(geo: &Index) -> std::collections::HashMap<u32, Vec<u32>> {
    let mut parts: std::collections::HashMap<u32, Vec<u32>> = std::collections::HashMap::new();
    for slot in 0..geo.admin_polygon_count() {
        if let Some(kept) = geo.kept_part(slot) {
            parts.entry(kept).or_default().push(slot);
        }
    }
    parts
}

/// left_out_parts, read on first use.
#[derive(Default)]
pub(crate) struct ObjectParts(std::sync::OnceLock<std::collections::HashMap<u32, Vec<u32>>>);

impl ObjectParts {
    /// Polygon `slot`, then, where it is the part search keeps of its object, the parts search
    /// leaves out of that object.
    pub(crate) fn of<'s>(&'s self, geo: &Index, slot: u32) -> impl Iterator<Item = u32> + 's {
        let left_out = self.0.get_or_init(|| left_out_parts(geo));
        std::iter::once(slot).chain(left_out.get(&slot).into_iter().flatten().copied())
    }
}

/// The part whose search result a hidden label node is: the part of its boundary the builder
/// keeps. The node claims the largest part, which the builder keeps unless the node lies in
/// another part by the exact rings; it then keeps that part and flags the claimed one.
pub(crate) fn label_part(geo: &Index, node: &query_server::PlaceNode) -> u32 {
    geo.kept_part(node.parent_poly_id).unwrap_or(node.parent_poly_id)
}

/// Refuses a set whose kept parts are not those the builder writes: a part search leaves out
/// answers through its kept part alone (Index::kept_part), which must be a part search keeps, and
/// no other polygon names one.
pub(crate) fn require_kept_parts(geo: &Index) -> io::Result<()> {
    for slot in 0..geo.admin_polygon_count() {
        let Some(polygon) = geo.admin_polygon_record(slot) else { continue };
        let refused = match geo.kept_part(slot) {
            None if polygon.secondary_part => "a part search leaves out without its kept part",
            Some(_) if !polygon.secondary_part => "a part search keeps that names a kept part",
            Some(kept) if geo.admin_polygon_record(kept).is_none_or(|k| k.secondary_part) => {
                "a part search leaves out whose kept part search leaves out too"
            }
            _ => continue,
        };
        return Err(invalid(format!("admin polygon {slot}: {refused}")));
    }
    Ok(())
}

pub(super) fn device_labels(geo: &Index) -> Vec<(u32, u32)> {
    let mut labels = Vec::new();
    if let Some(places) = &geo.places {
        let first = places.visible();
        places.for_nodes(first, places.count(), |id, node| {
            if node._pad1 & query_server::PLACE_FLAG_LABEL_OF == 0 {
                return;
            }
            let slot = label_part(geo, &node);
            if let Some(poly) = geo.admin_polygon(slot) {
                let (kind, typ) = crate::entities::boundary_kind_and_type(&poly, Some(&node));
                let settlement = kind == crate::model::Kind::Linked && crate::model::is_populated_place_type(&typ);
                let label = ((id - first + 1) << 1) | u32::from(settlement);
                labels.push((slot, label));
            }
        });
    }
    labels.sort_unstable();
    labels.dedup_by_key(|entry| entry.0);
    labels
}

type CachedArea = Option<(u32, AreaLabel)>;

#[derive(Default)]
struct AreaTags {
    entries: std::collections::HashMap<u32, TagBundle<'static>>,
    bytes: usize,
}
pub struct CoreRecords<'a> {
    area_tags: std::sync::Mutex<AreaTags>,
    area_centres: std::sync::Mutex<Vec<CachedArea>>,
    indexed_centres: bool,
    pub(crate) geo: &'a Index,
    files: crate::dataset::SearchFiles,
    pub(super) sizes: [u32; 3],
    areas: Option<&'a crate::index::areas::AreaRanges>,
    members: Option<&'a (crate::index::BlobTable, SideBlocks)>,
    osm: [Option<OsmRows>; 3],
    object_rows: [std::sync::OnceLock<std::collections::HashMap<u64, Box<[u32]>>>; 3],
    left_out: ObjectParts,
    raster: [Option<SideBlocks>; 3],
    classes: Option<(SideBlocks, Box<[Box<str>]>)>,
    poi_addresses: Option<crate::tags::TagBlob>,
    display_labels: std::sync::OnceLock<Box<[(u32, u32)]>>,
}
impl<'a> CoreRecords<'a> {
    pub fn open(geo: &'a Index, set: &Path) -> io::Result<Self> {
        Self::with_areas(geo, set, None, crate::profile::Profile::Immich, false)
    }
    pub(super) fn for_build(geo: &'a Index, set: &Path, profile: crate::profile::Profile) -> io::Result<Self> {
        Self::with_areas(geo, set, None, profile, true)
    }

    pub(super) fn for_categories(geo: &'a Index, set: &Path) -> io::Result<Self> {
        let mut records = Self::for_build(geo, set, crate::profile::Profile::Full)?;
        records.classes = Self::poi_classes(set, records.sizes[EntityKind::Poi as usize])?;
        Ok(records)
    }

    /// The class names are read whole: every POI candidate looks one up, at random.
    fn poi_classes(set: &Path, rows: u32) -> io::Result<Option<(SideBlocks, Box<[Box<str>]>)>> {
        let Some(ids) = side(&set.join("poi_classes.host"), rows)? else { return Ok(None) };
        let table = crate::dataset::host_tags(&set.join("poi_class_names.host")).map_err(invalid)?;
        let names = (0..table.count())
            .map(|i| table.get(i).map(String::into_boxed_str).ok_or_else(|| invalid("unreadable POI class name")))
            .collect::<io::Result<_>>()?;
        Ok(Some((ids, names)))
    }

    /// Display keeps the hidden node's stored name and type for a linked boundary.
    pub(crate) fn label(&self, slot: u32) -> Option<query_server::PlaceNode> {
        if let Some(areas) = self.areas.filter(|a| a.profile == crate::profile::Profile::Immich) {
            let hidden = (areas.device_label(slot) >> 1).checked_sub(1)?;
            let places = self.geo.places.as_ref()?;
            return self.geo.place_node_record(places.visible().checked_add(hidden)?);
        }
        let labels = self.display_labels.get_or_init(|| {
            let mut labels = Vec::new();
            if let Some(places) = &self.geo.places {
                places.for_nodes(places.visible(), places.count(), |id, node| {
                    if node._pad1 & query_server::PLACE_FLAG_LABEL_OF != 0 {
                        labels.push((label_part(self.geo, &node), id));
                    }
                });
            }
            labels.sort_unstable();
            labels.into_boxed_slice()
        });
        let i = labels.binary_search_by_key(&slot, |&(s, _)| s).ok()?;
        self.geo.place_node_record(labels[i].1)
    }

    /// A resolver for the same generation as the index's entities and outline bounds.
    pub fn for_index(geo: &'a Index, set: &Path, core: &'a crate::index::CoreIndex) -> io::Result<Self> {
        let mut records = Self::with_areas(geo, set, Some(&core.areas), core.areas.profile, false)?;
        records.members = core.members.as_ref();
        records.indexed_centres = true;
        Ok(records)
    }

    fn with_areas(
        geo: &'a Index,
        set: &Path,
        areas: Option<&'a crate::index::areas::AreaRanges>,
        profile: crate::profile::Profile,
        sequential: bool,
    ) -> io::Result<Self> {
        let sizes =
            [geo.place_node_count(), geo.admin_polygon_count(), geo.poi_records.as_ref().map_or(0, |p| p.len())];
        let mut osm = [None, None, None];
        let mut raster = [None, None, None];
        if profile.policy().raster_importance {
            for ((column, file), n) in raster.iter_mut().zip(RASTER_FILES).zip(sizes) {
                *column = side(&set.join(file), n)?;
            }
        }
        if areas.is_some() && profile == crate::profile::Profile::Full {
            for ((map, file), n) in osm.iter_mut().zip(OSM_ID_FILES).zip(sizes) {
                *map = OsmRows::open(&set.join(file), n)?;
            }
        }
        let classes = if areas.is_some() && profile == crate::profile::Profile::Full {
            Self::poi_classes(set, sizes[EntityKind::Poi as usize])?
        } else {
            None
        };
        let addresses = set.join("poi_addr.host");
        let poi_addresses = if profile == crate::profile::Profile::Full && areas.is_some() && addresses.try_exists()? {
            let bytes =
                query_server::mmap_file(addresses.to_str().ok_or_else(|| invalid("invalid address table path"))?)
                    .map_err(invalid)?;
            let table = crate::tags::TagBlob::open(bytes).map_err(invalid)?;
            if table.count() != sizes[EntityKind::Poi as usize] {
                return Err(invalid("wrong POI address row count"));
            }
            Some(table)
        } else {
            None
        };
        Ok(Self {
            area_tags: Default::default(),
            area_centres: Default::default(),
            indexed_centres: false,
            geo,
            files: crate::dataset::SearchFiles::with_access(set, geo, sequential).map_err(invalid)?,
            sizes,
            areas,
            members: None,
            osm,
            object_rows: Default::default(),
            left_out: Default::default(),
            raster,
            display_labels: Default::default(),
            classes,
            poi_addresses,
        })
    }

    /// The records of `kind` that OSM object `osm` has where it has several: the builder writes
    /// each outer ring of a relation as a record of its own. Empty for an object of one record.
    pub(crate) fn object_rows(&self, kind: EntityKind, osm: OsmRef) -> &[u32] {
        let Some(rows) = self.osm[kind as usize].as_ref().filter(|_| osm.kind == OsmKind::Relation) else {
            return &[];
        };
        self.object_rows[kind as usize]
            .get_or_init(|| {
                // Only a relation has rings; the POI rows are mostly nodes, millions of them.
                let mut ids: Vec<_> = (0..self.sizes[kind as usize])
                    .filter_map(|slot| rows.get(slot).filter(|o| o.kind == OsmKind::Relation).map(|o| (o.id, slot)))
                    .collect();
                ids.sort_unstable();
                ids.chunk_by(|a, b| a.0 == b.0)
                    .filter(|parts| parts.len() > 1)
                    .map(|parts| (parts[0].0, parts.iter().map(|&(_, slot)| slot).collect()))
                    .collect()
            })
            .get(&osm.id)
            .map_or(&[], |slots| slots.as_ref())
    }
    /// Polygon `slot`, then, where it is the part search keeps of its object, the parts search leaves
    /// out of that object (ObjectParts).
    pub(crate) fn object_parts(&self, slot: u32) -> impl Iterator<Item = u32> + '_ {
        self.left_out.of(self.geo, slot)
    }
    pub(super) fn row(&self, e: EntityRef) -> Option<SourceRow> {
        #[cfg(test)]
        SOURCE_ROWS.with(|n| n.set(n.get() + 1));
        SourceRow::read(self.geo, e)
    }
    fn kind(e: EntityRef) -> crate::model::Kind {
        match e.kind() {
            EntityKind::Place => crate::model::Kind::Place,
            EntityKind::Area => crate::model::Kind::Area,
            EntityKind::Poi => crate::model::Kind::Poi,
            _ => unreachable!(),
        }
    }
    pub(super) fn string_directory_bytes(&self) -> usize {
        self.files.string_directory_bytes()
            + self.geo.strings.tiers.iter().flatten().map(|tier| tier.directory_bytes()).sum::<usize>()
    }

    pub(super) fn bundle_id(&self, e: EntityRef) -> Option<u32> {
        self.files.bundle_id(Self::kind(e), e.record())
    }
    pub(super) fn bundle_at(&self, poi: bool, offset: u32) -> Option<TagBundle<'_>> {
        self.files.bundle_at(poi, offset)
    }
    pub(crate) fn tags(&self, e: EntityRef) -> Option<TagBundle<'_>> {
        #[cfg(test)]
        TAG_READS.with(|n| n.set(n.get() + 1));
        let full = self.areas.is_some_and(|a| a.profile == crate::profile::Profile::Full);
        if e.kind() != EntityKind::Area || !self.indexed_centres || !full {
            return self.files.bundle(Self::kind(e), e.record());
        }
        let id = self.bundle_id(e)?;
        if let Some(tags) = self.area_tags.lock().unwrap().entries.get(&id) {
            return Some(tags.clone());
        }
        let tags = self.files.bundle_at(false, id)?.shared();
        let bytes = tags.bytes();
        if bytes <= AREA_TAG_CACHE_BYTES {
            let mut cache = self.area_tags.lock().unwrap();
            if cache.bytes + bytes > AREA_TAG_CACHE_BYTES || cache.entries.len() >= AREA_TAG_CACHE_ENTRIES {
                cache.entries.clear();
                cache.bytes = 0;
            }
            if let std::collections::hash_map::Entry::Vacant(slot) = cache.entries.entry(id) {
                slot.insert(tags.clone());
                cache.bytes += bytes;
            }
        }
        Some(tags)
    }
    pub(crate) fn poi_address(&self, e: EntityRef) -> Option<TagBundle<'_>> {
        if e.kind() != EntityKind::Poi {
            return None;
        }
        TagBundle::parse(self.poi_addresses.as_ref()?.get(e.record())?)
    }
    pub(crate) fn description_members(
        &self,
        id: u32,
        e: EntityRef,
        node_point: Option<(f64, f64)>,
        point: (f64, f64),
    ) -> Option<Vec<u32>> {
        let (lists, ids) = self.members?;
        let sample = match e.kind() {
            EntityKind::Area => self.areas?.device_point(e.record())?,
            _ => node_point?,
        };
        if sample != point { return None; }
        let bytes = lists.slice(ids.get(id)? as usize)?;
        let mut slots = Vec::new();
        let mut at = 0;
        while at < bytes.len() { slots.push(crate::index::small(bytes, &mut at)?); }
        Some(slots)
    }

    pub(crate) fn poi_posting_importance(&self, entity: EntityRef) -> Option<u32> {
        (entity.kind() == EntityKind::Poi && entity.record() < self.sizes[EntityKind::Poi as usize])
            .then(|| self.resolve_importance(entity, || POI_SEARCH_RANK))
    }

    fn resolve_importance(&self, e: EntityRef, rank: impl FnOnce() -> u8) -> u32 {
        let column = match e.kind() {
            EntityKind::Place => 0,
            EntityKind::Area => 1,
            EntityKind::Poi => 2,
            _ => unreachable!(),
        };
        let raster = self.raster[column].as_ref().and_then(|side| side.get(e.record())).unwrap_or(0);
        let raw = self.files.importance_value(Self::kind(e), e.record()).unwrap_or(0);
        if e.kind() == EntityKind::Area && raster != 0 {
            // The two candidates may have different centres. The builder keeps
            // the better of the candidates that fell back to rank and raster.
            let base = (raster >> IMPORTANCE_RASTER_BITS).saturating_sub(1) as u8;
            let fallback = default_importance_units(base) + u32::from(raster as u16);
            return fallback.max(match raw {
                IMPORTANCE_WIKI_ZERO => 0,
                v if v & IMPORTANCE_RANK_FLAG != 0 => 0,
                v => v,
            });
        }
        let fallback_rank = match raw {
            0 => rank(),
            IMPORTANCE_WIKI_ZERO => return 0,
            v if v == (IMPORTANCE_RANK_FLAG | IMPORTANCE_CAPITAL_FLAG) => rank().saturating_sub(1),
            v if v & IMPORTANCE_RANK_FLAG != 0 => v as u8,
            wiki => return wiki,
        };
        default_importance_units(fallback_rank) + raster
    }
    pub(super) fn importance(&self, e: EntityRef, row: SourceRow, cc: &str) -> u32 {
        self.resolve_importance(e, || row.ranks(cc).0)
    }
    pub(crate) fn chain_country(&self, outer: Option<u32>) -> Option<[u8; 2]> {
        let slot = outer?;
        let poly = self.geo.admin_polygon(slot)?;
        if poly.admin_level != COUNTRY_LEVEL
            || query_server::polygon_field(&query_server::RankedPoly::of(slot, poly)) != Some("country")
        {
            return None;
        }
        query_server::country_code_bytes(poly.country_code)
    }

    pub(super) fn indexed_area(
        &self,
        e: EntityRef,
        row: SourceRow,
        outer: Option<u32>,
        areas: &crate::index::areas::AreaRanges,
    ) -> (Option<AreaLabel>, Option<[u8; 2]>) {
        let label = areas.label(e.record());
        let country = label.map_or_else(
            || row.country().or_else(|| self.chain_country(outer)).or_else(|| areas.fallback_country(e.record())),
            |label| label.country,
        );
        (label, country)
    }

    fn centre(&self, e: EntityRef, row: SourceRow, outer: Option<u32>) -> Option<AreaLabel> {
        if e.kind() != EntityKind::Area {
            return Some(AreaLabel { point: row.point(self.geo)?, country: None });
        }
        let indexed_country = if let Some(areas) = self.areas.filter(|_| self.indexed_centres) {
            let (label, country) = self.indexed_area(e, row, outer, areas);
            if let Some(label) = label {
                return Some(label);
            }
            if areas.profile == crate::profile::Profile::Immich {
                return Some(AreaLabel { point: areas.device_point(e.record())?, country });
            }
            country
        } else {
            row.country()
        };
        let pos = e.record() as usize % AREA_CENTRE_CACHE_SIZE;
        if let Some((slot, label)) = self.area_centres.lock().unwrap().get(pos).copied().flatten() {
            if slot == e.record() {
                return Some(label);
            }
        }
        #[cfg(test)]
        AREA_CENTRES.with(|n| n.set(n.get() + 1));
        let point = row.point(self.geo)?;
        // Both chain writers sample an area's label point. A standalone reader
        // has no associated chain generation, so it resolves that point itself.
        let country = indexed_country.or_else(|| self.country_at(point));
        let label = AreaLabel { point, country };
        let mut cache = self.area_centres.lock().unwrap();
        if cache.is_empty() {
            cache.resize(AREA_CENTRE_CACHE_SIZE, None);
        }
        cache[pos] = Some((e.record(), label));
        Some(label)
    }

    pub(crate) fn candidate(&self, e: EntityRef, outer: Option<u32>) -> Option<Candidate> {
        self.candidate_of(e, self.row(e)?, outer)
    }

    /// POI record `poi` as reverse geocoding names it the landmark round a point, beside the
    /// entities SourceRow::read gives: a ring search leaves out of its object too, which is no
    /// entity of its own but is the outline the point lies in.
    pub(crate) fn landmark_candidate(&self, poi: u32) -> Option<Candidate> {
        self.candidate_of(EntityRef::new(EntityKind::Poi, poi)?, SourceRow::Poi(self.geo.poi_record(poi)?), None)
    }

    fn candidate_of(&self, e: EntityRef, row: SourceRow, outer: Option<u32>) -> Option<Candidate> {
        if row.name_id() == NO_DATA
            && !(row.is_unnamed_poi() && self.areas.is_some_and(|a| a.profile == crate::profile::Profile::Full))
        {
            return None;
        }
        let (label, area_country) = match (row, self.areas) {
            (SourceRow::Area(_), Some(areas)) if self.indexed_centres => self.indexed_area(e, row, outer, areas),
            _ => {
                let label = self.centre(e, row, outer)?;
                (Some(label), label.country)
            }
        };
        let centre = label.map_or_else(std::cell::OnceCell::new, |l| std::cell::OnceCell::from(Some(l)));
        let cc = area_country.unwrap_or_default().map(|b| b.to_ascii_uppercase());
        let cc = std::str::from_utf8(&cc).unwrap_or("");
        let (rank_search, rank_address) = row.ranks(cc);
        Some(Candidate {
            entity: e,
            row,
            centre,
            outer,
            area_country,
            rank_search,
            rank_address,
            importance: self.importance(e, row, cc),
        })
    }

    pub(crate) fn candidate_importance(&self, e: EntityRef, outer: Option<u32>) -> Option<u32> {
        let candidate = self.candidate(e, outer)?;
        candidate.point(self)?;
        (!self.name(candidate.row).is_empty()).then_some(candidate.importance)
    }

    fn name(&self, row: SourceRow) -> std::borrow::Cow<'_, str> {
        #[cfg(test)]
        NAME_READS.with(|n| n.set(n.get() + 1));
        self.geo.get_string(row.name_id())
    }

    fn country_at(&self, point: (f64, f64)) -> Option<[u8; 2]> {
        #[cfg(test)]
        COUNTRY_SCANS.with(|n| n.set(n.get() + 1));
        self.geo.find_admin(point.0, point.1).country_code
    }

    fn class_names(&self, e: EntityRef) -> Option<&str> {
        let (ids, names) = self.classes.as_ref()?;
        names.get(ids.get(e.record())? as usize).map(|name| &**name)
    }

    pub(super) fn categories(&self, e: EntityRef, row: SourceRow) -> impl Iterator<Item = Category<'_>> {
        let stored = (e.kind() == EntityKind::Poi).then(|| self.class_names(e)).flatten();
        let list = stored.map(|s| s.split_once(TAG_KEY_SEP).map_or(s, |(_, categories)| categories));
        let categories = list.into_iter().flat_map(|s| s.split(TAG_PAIR_SEP)).filter_map(|s| {
            let (class, typ) = s.split_once('=')?;
            Some(Category { class: class.into(), typ: typ.into() })
        });
        categories.chain(list.is_none().then(|| self.category(e, row)))
    }

    pub(super) fn category(&self, e: EntityRef, row: SourceRow) -> Category<'_> {
        let (class, typ) = match row {
            SourceRow::Place(p) => ("place", PLACE_NODE_TYPES[p.place_type as usize]),
            SourceRow::Area(a) if a.admin_level == PLACE_AREA_LEVEL => {
                ("place", query_server::place_type_to_field(a.place_type_override).unwrap_or("locality"))
            }
            SourceRow::Area(_) => ("boundary", "administrative"),
            SourceRow::Poi(p) => self
                .class_names(e)
                .and_then(|s| s.split(TAG_KEY_SEP).next()?.split_once('='))
                .unwrap_or_else(|| {
                    (
                        query_server::poi_category_to_osm_class(p.category).unwrap_or("place"),
                        self.geo.poi_meta.category_name(p.category),
                    )
                }),
        };
        Category { class: class.into(), typ: typ.into() }
    }
    pub(crate) fn read_candidate(&self, candidate: &Candidate, with_tags: bool) -> Option<EntityRecord<'_>> {
        #[cfg(test)]
        FULL_READS.with(|n| n.set(n.get() + 1));
        let e = candidate.entity;
        let row = candidate.row;
        let name = self.name(row);
        if name.is_empty() && !row.is_unnamed_poi() {
            return None;
        }
        let bbox = match row {
            SourceRow::Area(_) => self.areas.and_then(|areas| areas.bbox(e.record())),
            _ => None,
        };
        let osm = self.osm[e.kind() as usize].as_ref().and_then(|map| map.get(e.record()));
        Some(EntityRecord {
            point: candidate.point(self)?,
            bbox,
            category: candidate.category(self),
            rank_search: candidate.rank_search,
            rank_address: candidate.rank_address,
            importance: f64::from(candidate.importance) * IMP_UNIT,
            country_code: candidate.country(self),
            name,
            tags: with_tags.then(|| self.tags(e)).flatten(),
            osm,
        })
    }
    pub(crate) fn display_record(
        &self,
        e: EntityRef,
        outer_slot: Option<u32>,
        with_tags: bool,
    ) -> Option<EntityRecord<'_>> {
        self.read_candidate(&self.candidate(e, outer_slot)?, with_tags)
    }
}
#[cfg(test)]
thread_local! { pub(crate) static TAG_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl Entities for CoreRecords<'_> {
    fn read(&self, e: EntityRef) -> Option<EntityRecord<'_>> {
        self.read_in_chain(e, None)
    }
    fn read_in_chain(&self, e: EntityRef, outer_slot: Option<u32>) -> Option<EntityRecord<'_>> {
        self.display_record(e, outer_slot, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::{Geo, TempDir};

    #[test]
    fn a_label_outside_every_boundary_part_keeps_its_owner() {
        let tmp = TempDir::new("outside-boundary-label");
        let mut f = Geo::default();
        let owner = f.boundary("Westport", 8, [0., 0., 1., 1.]);
        f.boundary_part(owner, [3., 3., 4., 4.]);
        let label = f.place("Westport", 0, 2., 2.);
        f.claim(owner, label);
        let geo = f.load(&tmp.0);
        let slots: Vec<_> = device_labels(&geo).into_iter().map(|(slot, _)| slot).collect();
        assert_eq!(slots, [owner]);
    }

    #[test]
    fn a_set_whose_kept_parts_are_not_the_builder_s_is_refused() {
        // Of Weston's three parts, the island names the sliver its kept part, which the builder
        // leaves out too; then the set without the kept parts, which names none for the island;
        // then Easton, which search keeps, naming Weston's kept part, as if it were left out.
        let tmp = TempDir::new("kept-parts-refused");
        let mut f = Geo::default();
        let mainland = f.boundary("Weston", 8, [0., 0., 1., 1.]);
        let island = f.boundary_part(mainland, [3., 3., 4., 4.]);
        let sliver = f.boundary_part(mainland, [1.2, 1.2, 1.21, 1.21]);
        f.secondary_part(island, sliver);
        f.secondary_part(sliver, mainland);
        let geo = f.load(&tmp.0);
        let refusal = |geo: &Index| require_kept_parts(geo).map_err(|e| e.to_string());
        assert_eq!(
            refusal(&geo),
            Err(format!("admin polygon {island}: a part search leaves out whose kept part search leaves out too"))
        );
        std::fs::remove_file(tmp.0.join(query_server::ADMIN_KEPT_PARTS_FILE)).unwrap();
        let dir = tmp.0.to_str().unwrap();
        let geo = Index::load(
            dir,
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let without = format!("admin polygon {island}: a part search leaves out without its kept part");
        assert_eq!(refusal(&geo), Err(without));

        let tmp = TempDir::new("kept-part-of-a-kept-polygon");
        let mut f = Geo::default();
        let mainland = f.boundary("Weston", 8, [0., 0., 1., 1.]);
        let island = f.boundary_part(mainland, [3., 3., 4., 4.]);
        f.secondary_part(island, mainland);
        let easton = f.boundary("Easton", 8, [5., 5., 6., 6.]);
        f.kept_part(easton, mainland);
        let geo = f.load(&tmp.0);
        let kept = format!("admin polygon {easton}: a part search keeps that names a kept part");
        assert_eq!(refusal(&geo), Err(kept));
    }

    #[test]
    fn display_opens_the_label_directory_on_first_use() {
        let tmp = TempDir::new("linked-storage");
        let mut f = Geo::default();
        let area = f.boundary("West", 8, [0., 0., 1., 1.]);
        let label = f.place("Lake", 1, 0.5, 0.5);
        f.claim(area, label);
        let geo = f.load(&tmp.0);
        let records = CoreRecords::open(&geo, &tmp.0).unwrap();
        assert!(records.display_labels.get().is_none());
        assert_eq!(records.label(area).unwrap().parent_poly_id, area);
        assert_eq!(records.display_labels.get().unwrap().len(), 1);
    }

    #[test]
    fn only_the_full_profile_keeps_area_tags_across_reads() {
        use crate::{
            build::{build_core, BuildOpts},
            index::CoreIndex,
            profile::Profile,
        };
        for (profile, cached) in [(Profile::Immich, 0), (Profile::Full, 1)] {
            let tmp = TempDir::new("area-tag-cache");
            let mut f = Geo::default();
            let area = f.boundary("County", 6, [0., 0., 1., 1.]);
            f.area_tags(area, &[("name", "County")]);
            let geo = f.load(&tmp.0);
            let out = tmp.0.join("index");
            let stamps = crate::dataset::load(&tmp.0, || Ok(())).unwrap().1;
            build_core(&geo, &stamps, &tmp.0, &out, profile, &BuildOpts::for_index(&out)).unwrap();
            let core = CoreIndex::open(&out).unwrap();
            let records = CoreRecords::for_index(&geo, &tmp.0, &core).unwrap();
            assert_eq!(
                records.tags(EntityRef::new(EntityKind::Area, area).unwrap()).unwrap().get("name"),
                Some("County")
            );
            assert_eq!(records.area_tags.lock().unwrap().entries.len(), cached, "{profile:?}");
        }
    }
}
