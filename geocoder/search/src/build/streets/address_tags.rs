//! Resolve an explicit address component against full name terms in the completed core.
//! A nearby area found by one of its names contributes all its address words.
use super::super::sources::SourceRow;
use super::*;
use crate::index::{entities::EntityTable, terms::TermSource, Dictionary};

pub(super) struct NameLookup {
    terms: Dictionary,
    entities: EntityTable,
    /// Every part of each object search leaves parts of out, the kept part first, with its own
    /// bounding box, by the part it keeps (Index::kept_part).
    objects: HashMap<u32, Vec<(u32, Envelope)>>,
}
impl NameLookup {
    pub fn open(dir: &Path, n: u32, geo: &Index) -> io::Result<Self> {
        let objects = super::super::sources::left_out_parts(geo)
            .into_iter()
            .map(|(kept, parts)| {
                let parts = std::iter::once(kept).chain(parts);
                (kept, parts.filter_map(|s| Some((s, bounds(geo, s)?))).collect())
            })
            .collect();
        Ok(Self {
            terms: Dictionary::open(dir, n, crate::profile::Profile::Full)?,
            entities: EntityTable::open(dir)?,
            objects,
        })
    }

    /// The parts of candidate `c` with their bounding boxes: a place node's box, or every part of an
    /// area's object, which Nominatim matches an area by (search_name and location_area_large hold
    /// the whole geometry).
    fn parts<'c>(&'c self, c: &'c Candidate) -> impl Iterator<Item = (u32, Envelope)> + 'c {
        let object = self.objects.get(&c.entity.record()).filter(|_| c.entity.kind() == K::Area);
        let own = object.is_none().then_some((c.entity.record(), c.footprint));
        own.into_iter().chain(object.into_iter().flatten().copied())
    }
}
struct Candidate {
    entity: E,
    centre: (f64, f64),
    footprint: Envelope,
    rank: u8,
    country: [u8; 2],
}
struct Analysis {
    keys: Vec<Vec<u8>>,
    candidates: Option<Vec<Candidate>>,
}
pub(super) struct AreaMatches<'a> {
    lookup: &'a NameLookup,
    values: HashMap<String, Analysis>,
}
impl<'a> AreaMatches<'a> {
    pub fn new(lookup: &'a NameLookup) -> Self {
        Self { lookup, values: HashMap::new() }
    }
    fn analysis(&mut self, value: &str) -> &mut Analysis {
        if self.values.len() >= ADDRESS_TILE_CACHE {
            self.values.clear();
        }
        self.values
            .entry(value.to_owned())
            .or_insert_with(|| Analysis { keys: name_keys(&Place::from_tags([("name", value)])), candidates: None })
    }
    pub fn keys(&mut self, value: &str) -> &[Vec<u8>] {
        &self.analysis(value).keys
    }
    pub fn covered_by(&mut self, names: &mut CoreNames, value: &str, areas: &[u32]) -> bool {
        self.keys(value).iter().all(|key| {
            areas.iter().any(|&s| {
                let area = E::new(K::Area, s).unwrap();
                names.keys(area).binary_search(key).is_ok()
            })
        })
    }
    pub fn named_place(&mut self, names: &mut CoreNames, value: &str, cc: [u8; 2], envelope: Envelope) -> Option<E> {
        let lookup = self.lookup;
        let found = self.analysis(value);
        let matches = found.candidates.get_or_insert_with(|| lookup.candidates(names, &found.keys));
        let geo = names.records.geo;
        matches
            .iter()
            .filter(|c| c.country == cc && (PLACE_LINK_MIN_RANK..=MAX_ADDRESS_RANK).contains(&c.rank))
            .map(|c| {
                let d = if c.entity.kind() == K::Place {
                    envelope.distance(c.centre)
                } else {
                    lookup
                        .parts(c)
                        .filter(|&(_, b)| envelope.gap(b) <= STREET_LINK_REACH_DEG)
                        .map(|(slot, _)| polygon_distance(geo, slot, envelope, STREET_LINK_REACH_DEG))
                        .fold(f64::INFINITY, f64::min)
                };
                (d, c.entity)
            })
            .filter(|(d, _)| *d <= STREET_LINK_REACH_DEG)
            .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
            .map(|(_, e)| e)
    }
    pub fn resolve(
        &mut self,
        names: &mut CoreNames,
        kind: &str,
        value: &str,
        cc: [u8; 2],
        envelope: Envelope,
    ) -> Option<E> {
        let lookup = self.lookup;
        let found = self.analysis(value);
        if found.keys.is_empty() {
            return None;
        }
        let (_, _, search, address) =
            ADDR_TAG_RANKS.iter().find(|(k, c, _, _)| *k == kind && (c.is_empty() || c.contains(&&cc)))?;
        let &(lo, hi) = ADDR_TAG_RANK_BANDS.iter().find(|&&(lo, hi)| (lo..=hi).contains(address))?;
        let extent = query_server::reverse_place_diameter(*search);
        let geo = names.records.geo;
        found
            .candidates
            .get_or_insert_with(|| lookup.candidates(names, &found.keys))
            .iter()
            .filter(|c| c.country == cc && (lo..=hi).contains(&c.rank))
            .filter_map(|c| {
                let mut near = lookup.parts(c).filter(|&(_, b)| overlaps(envelope, b, extent)).peekable();
                near.peek()?;
                Some((c, near.any(|part| intersects(geo, c, part, envelope)), envelope.distance(c.centre)))
            })
            .min_by(|a, b| b.1.cmp(&a.1).then(a.2.total_cmp(&b.2)).then(a.0.entity.cmp(&b.0.entity)))
            .map(|(c, _, _)| c.entity)
    }
}
impl NameLookup {
    fn candidates(&self, names: &mut CoreNames, keys: &[Vec<u8>]) -> Vec<Candidate> {
        let Some(full) = keys.iter().find(|k| k[0] == T::Word as u8) else {
            return Vec::new();
        };
        let mut candidates = BTreeSet::new();
        for term in self.terms.exact(T::Word, token(full)) {
            for list in term.postings.into_iter().filter_map(|r| self.terms.posting(r)) {
                for e in
                    list.ids().filter_map(|id| self.entities.get(id)).filter(|e| matches!(e.kind(), K::Place | K::Area))
                {
                    candidates.insert(e);
                }
            }
        }
        let mut result = Vec::new();
        for e in candidates {
            let known = names.keys(e);
            if !keys.iter().all(|k| known.binary_search(k).is_ok()) {
                continue;
            }
            let geo = names.records.geo;
            let Some(row) = names.records.row(e) else { continue };
            let (centre, footprint, rank, country) = match row {
                SourceRow::Area(a) => {
                    let Some(b) = names.labels.bbox(e.record()) else { continue };
                    let Some(label) = names.labels.label(e.record()) else { continue };
                    (
                        label.point,
                        Envelope([b.min_lat, b.min_lon, b.max_lat, b.max_lon]),
                        a.rank_address,
                        label.country.or_else(|| row.country()),
                    )
                }
                SourceRow::Place(p) => {
                    let Some(at) = row.point(geo) else { continue };
                    let half = query_server::place_fuzzy_half_side_m(p.place_type as usize);
                    let (s, w, n, e) = query_server::geography_box::expand_by_meters(at.0, at.1, half);
                    (at, Envelope([s, w, n, e]), p.rank_address, None)
                }
                _ => continue,
            };
            let cc = country
                .or_else(|| geo.find_admin(centre.0, centre.1).country_code)
                .unwrap_or_default()
                .map(|b| b.to_ascii_lowercase());
            if rank > 0 {
                result.push(Candidate { entity: e, centre, footprint, rank, country: cc });
            }
        }
        result
    }
}
fn overlaps(first: Envelope, second: Envelope, expand: f64) -> bool {
    let [s, w, n, e] = first.0;
    let [a, b, c, d] = second.0;
    s <= c + expand && w <= d + expand && n >= a - expand && e >= b - expand
}
/// Whether `part` of `candidate`, a polygon slot with its bounding box, meets `feature`.
fn intersects(geo: &Index, candidate: &Candidate, (slot, bounds): (u32, Envelope), feature: Envelope) -> bool {
    if !overlaps(bounds, feature, 0.) {
        return false;
    }
    if candidate.entity.kind() == K::Place {
        return true;
    }
    polygon_distance(geo, slot, feature, 0.) == 0.
}

/// The bounding box of polygon `slot`'s vertices; None for a polygon without rings.
fn bounds(geo: &Index, slot: u32) -> Option<Envelope> {
    let poly = geo.admin_polygon(slot)?;
    let mut b = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
    geo.admin_geometry.for_each_vertex(&poly, |v| {
        let (lat, lon) = v.degrees();
        b = [b[0].min(lat), b[1].min(lon), b[2].max(lat), b[3].max(lon)];
    })?;
    (b[0] <= b[2]).then_some(Envelope(b))
}

fn polygon_distance(geo: &Index, slot: u32, feature: Envelope, reach: f64) -> f64 {
    let Some(poly) = geo.admin_polygon(slot) else { return f64::INFINITY };
    let (lat, lon) = feature.centre();
    let p = query_server::AdminPoint::new(lat, lon);
    if geo.admin_geometry.contains_once(&poly, p) {
        return 0.;
    }
    // The circle is only an edge prefilter. Allow for rounding its centre to E7.
    let [s, w, n, e] = feature.0;
    let radius =
        ((n - s).hypot(e - w) / 2. + reach + crate::constants::E7_DEGREE_PADDING) * query_server::METRES_PER_DEGREE;
    let mut best = f64::INFINITY;
    geo.admin_geometry.edge_within(&poly, p, radius, |_, a, b| {
        best = best.min(feature.edge(a.degrees(), b.degrees()));
        best == 0.
    });
    best
}
