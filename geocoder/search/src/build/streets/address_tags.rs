//! Resolve an explicit address component against full name terms in the completed core.
//! A nearby area found by one of its names contributes all its address words.
use super::super::sources::SourceRow;
use super::*;
use crate::index::{entities::EntityTable, terms::TermSource, Dictionary};

pub(super) struct NameLookup {
    terms: Dictionary,
    entities: EntityTable,
}
impl NameLookup {
    pub fn open(dir: &Path, n: u32) -> io::Result<Self> {
        Ok(Self { terms: Dictionary::open(dir, n)?, entities: EntityTable::open(dir)? })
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
    pub fn resolve(
        &mut self,
        names: &mut CoreNames,
        kind: &str,
        value: &str,
        cc: [u8; 2],
        envelope: Envelope,
        areas: &[u32],
    ) -> Option<E> {
        if self.values.len() >= ADDRESS_TILE_CACHE {
            self.values.clear();
        }
        if !self.values.contains_key(value) {
            let keys = name_keys(&Place::from_tags([("name", value)]));
            self.values.insert(value.to_owned(), Analysis { keys, candidates: None });
        }
        let found = self.values.get_mut(value)?;
        if found.keys.is_empty() {
            return None;
        }
        for &slot in areas {
            let e = E::new(K::Area, slot)?;
            let known = names.keys(e);
            if found.keys.iter().all(|k| known.binary_search(k).is_ok()) {
                return Some(e);
            }
        }
        let (_, _, search, address) =
            ADDR_TAG_RANKS.iter().find(|(k, c, _, _)| *k == kind && (c.is_empty() || c.contains(&&cc)))?;
        let &(lo, hi) = ADDR_TAG_RANK_BANDS.iter().find(|&&(lo, hi)| (lo..=hi).contains(address))?;
        let extent = query_server::reverse_place_diameter(*search);
        found
            .candidates
            .get_or_insert_with(|| self.lookup.candidates(names, &found.keys))
            .iter()
            .filter(|c| c.country == cc && (lo..=hi).contains(&c.rank) && overlaps(envelope, c.footprint, extent))
            .map(|c| (c, intersects(names.records.geo, c, envelope), envelope.distance(c.centre)))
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
                    let dy =
                        query_server::place_fuzzy_half_side_m(p.place_type as usize) / query_server::METRES_PER_DEGREE;
                    let dx = dy / at.0.to_radians().cos();
                    (at, Envelope([at.0 - dy, at.1 - dx, at.0 + dy, at.1 + dx]), p.rank_address, None)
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
fn intersects(geo: &Index, candidate: &Candidate, feature: Envelope) -> bool {
    if !overlaps(candidate.footprint, feature, 0.) {
        return false;
    }
    if candidate.entity.kind() == K::Place {
        return true;
    }
    let Some(poly) = geo.admin_polygon(candidate.entity.record()) else { return false };
    let (lat, lon) = feature.centre();
    let p = query_server::AdminPoint::new(lat, lon);
    if geo.admin_geometry.contains_once(&poly, p) {
        return true;
    }
    let [s, w, n, e] = feature.0;
    let radius = (n - s).hypot(e - w) * query_server::METRES_PER_DEGREE;
    if radius == 0. {
        return false;
    }
    geo.admin_geometry.edge_within(&poly, p, radius, |_, a, b| {
        let coords = [a, b].map(|q| {
            let (lat, lng) = q.degrees();
            NodeCoord { lat: lat as f32, lng: lng as f32 }
        });
        feature.segment(&coords) == 0.
    })
}
