//! PostcodeSearch uses the parsed and formatted code. A code in another
//! reading is normally a ranking preference (place_search and address_search).
use super::*;
use crate::build::streets::Envelope;
use crate::index::entities::{Entities, EntityRef};

fn bounds(b: BBox, growth: f64) -> Envelope {
    let dy = (b.max_lat - b.min_lat) * growth;
    let dx = (b.max_lon - b.min_lon) * growth;
    Envelope([b.min_lat - dy, b.min_lon - dx, b.max_lat + dy, b.max_lon + dx])
}

// Postal geometries may intersect the query box even when their centroids lie outside. A postal
// relation's geometry is every part of it (AddrRecords bounds it by them all).
fn distance(records: &CoreRecords, e: EntityRef, row: &EntityRecord, area: Envelope, max: f64) -> bool {
    let Some(b) = row.bbox else {
        return false;
    };
    if area.gap(bounds(b, 0.)) > max {
        return false;
    }
    if e.kind() != EntityKind::PostalArea {
        return true;
    }
    let geo = records.geo;
    records.object_parts(e.record()).filter_map(|slot| geo.admin_polygon(slot)).any(|p| {
        geo.admin_geometry.contains_once(&p, query_server::AdminPoint::new(area.0[0], area.0[1]))
            || geo
                .admin_geometry
                .rings(&p)
                .iter()
                .any(|ring| ring.windows(2).any(|s| area.edge((s[0][1], s[0][0]), (s[1][1], s[1][0])) <= max))
    })
}

fn view_cost(v: &Vectors, req: &SearchRequest, e: EntityRef, row: &EntityRecord) -> Option<f64> {
    let records = &v.engine.records;
    if v.plan.near.is_some_and(|n| !distance(records, e, row, Envelope::point((n.lat, n.lon)), n.radius)) {
        return None;
    }
    match req.viewbox {
        Some(Viewbox::Bounded(b)) => distance(records, e, row, bounds(b, 0.), 0.).then_some(0.),
        Some(Viewbox::Preferred(b)) if !distance(records, e, row, bounds(b, 0.), 0.) => {
            Some(if distance(records, e, row, bounds(b, VIEWBOX_EXTENSION), 0.) {
                VIEWBOX_EXTENDED_PENALTY
            } else {
                VIEWBOX_OUTSIDE_PENALTY
            })
        }
        _ => Some(0.),
    }
}

pub(super) struct Codes<'a>(Vec<(u32, EntityRef, EntityRecord<'a>, f64)>);

impl<'a> Codes<'a> {
    pub(super) fn new(v: &Vectors<'a, '_, '_>, data: &SearchData) -> Self {
        let (full, records) = v.engine.full.as_ref().unwrap();
        let mut rows = Vec::new();
        for (code, penalty) in &data.postcodes.0 {
            for term in full.addr.terms.exact(TermKind::Postcode, code) {
                for list in term.postings.into_iter().filter_map(|p| full.addr.terms.posting(p)) {
                    for id in list.ids() {
                        if let Some((e, row)) = full.addr.entities.get(id).and_then(|e| Some((e, records.read(e)?))) {
                            rows.push((id, e, row, *penalty));
                        }
                    }
                }
            }
        }
        // Nominatim fills gaps in the postal boundaries with estimated centroids.
        let boundaries: std::collections::HashSet<_> = rows
            .iter()
            .filter(|(_, e, _, _)| e.kind() == EntityKind::PostalArea)
            .map(|(_, _, r, _)| (r.country_code, r.name.clone()))
            .collect();
        rows.retain(|(_, e, r, _)| {
            e.kind() == EntityKind::PostalArea || !boundaries.contains(&(r.country_code, r.name.clone()))
        });
        Self(rows)
    }

    pub(super) fn cost(
        &self,
        records: &CoreRecords,
        row: &EntityRecord,
        target: Target,
        reading: address::Reading,
    ) -> Option<f64> {
        let address::Reading { data, expected, context, .. } = reading;
        let house = !data.housenumbers.0.is_empty();
        if data.postcodes.0.is_empty() {
            return Some(0.);
        }
        if !house && row.rank_address < POSTCODE_MIN_PLACE_RANK {
            return None;
        }
        let geo = records.geo;
        let codes = || self.0.iter().filter(|(_, _, pc, _)| !house || row.country_code == pc.country_code);
        if expected > POSTCODE_FILTER_THRESHOLD
            && !codes().any(|(_, e, pc, _)| {
                pc.bbox.is_some_and(|b| inside(b, row.point, 0.))
                    && (e.kind() != EntityKind::PostalArea
                        || records.object_parts(e.record()).filter_map(|slot| geo.admin_polygon(slot)).any(|p| {
                            geo.admin_geometry
                                .contains_once(&p, query_server::AdminPoint::new(row.point.0, row.point.1))
                        }))
            })
        {
            return None;
        }
        let cc = row.country_code.unwrap_or_default();
        let cc = std::str::from_utf8(&cc).unwrap_or("");
        let entity = target.entity();
        let stored = row
            .tags
            .as_ref()
            .and_then(|tags| tags.get("addr:postcode"))
            .map(str::to_owned)
            .or_else(|| records.poi_address(entity?).and_then(|tags| tags.get("addr:postcode").map(str::to_owned)))
            .or_else(|| {
                let country = row.country_code?.map(|b| b.to_ascii_uppercase());
                if let Some(e) = entity.filter(|e| e.kind() == EntityKind::Area) {
                    // Nominatim reads an area's whole geometry, every part of its object.
                    let parts: Vec<_> = records.object_parts(e.record()).filter_map(|s| geo.admin_polygon(s)).collect();
                    if !codes().any(|(_, _, pc, _)| {
                        let at = query_server::AdminPoint::new(pc.point.0, pc.point.1);
                        pc.country_code == row.country_code
                            && parts.iter().any(|p| geo.admin_geometry.contains_once(p, at))
                    }) {
                        return None;
                    }
                    return Some(geo.sole_area_postcode(&parts, country)?.into_owned());
                }
                let way = target.way().and_then(|i| Some((i as usize, geo.streets.as_ref()?.row(i)?)));
                let addr = entity
                    .filter(|e| e.kind() == EntityKind::Address)
                    .and_then(|e| Some((e.record() as usize, geo.addrs.as_ref()?.record(e.record())?)));
                let poi = entity.filter(|e| e.kind() == EntityKind::Poi).and_then(|e| geo.poi_record(e.record()));
                if way.is_none()
                    && addr.is_none()
                    && poi.is_none()
                    && entity.is_none_or(|e| e.kind() != EntityKind::Place)
                {
                    return None;
                }
                geo.resolve_postcode(
                    row.point.0,
                    row.point.1,
                    way.as_ref().map(|(i, w)| (*i, w)),
                    addr.as_ref().map(|(i, a)| (*i, a)),
                    poi.as_ref(),
                    None,
                    None,
                    Some(country),
                )
                .map(|s| s.into_owned())
            })
            .and_then(|s| crate::text::postcode::PostcodeFormats::get().formatted(cc, &s));
        if stored.is_some_and(|code| data.postcodes.penalty_of(&code).is_some()) {
            return Some(0.);
        }
        if !house && !context {
            return Some(MISMATCH_POSTCODE_PENALTY);
        }
        Some(
            codes()
                .map(|(_, _, pc, _)| {
                    let d = (pc.point.0 - row.point.0).hypot(pc.point.1 - row.point.1);
                    if house {
                        d * f64::from(pc.rank_search.saturating_sub(POSTCODE_DISTANCE_RANK_OFFSET))
                    } else {
                        d
                    }
                })
                .min_by(f64::total_cmp)
                .unwrap_or(UNKNOWN_POSTCODE_PENALTY),
        )
    }
}

impl<'a> Vectors<'a, '_, '_> {
    pub(super) fn postcodes(
        &self,
        core: &Vectors,
        req: &SearchRequest,
        data: &SearchData,
        penalty: f64,
    ) -> Vec<SearchResult<'a>> {
        if !req.categories.is_empty() {
            return Vec::new();
        }
        let final_partial = (req.mode == MatchMode::Photon)
            .then(|| self.plan.tokens.iter().rfind(|t| t.ttype == crate::query::lookup::TokenType::Partial))
            .flatten()
            .map(|t| t.term);
        let mut results = Vec::new();
        for (_, e, mut row, extra) in Codes::new(self, data).0 {
            if !data.countries.0.is_empty()
                && row.country_code.is_none_or(|cc| data.countries.penalty_of(&cc).is_none())
            {
                continue;
            }
            let Some(spatial) = view_cost(self, req, e, &row) else { continue };

            if !data.lookups.is_empty() {
                let Some(id) = self.engine.full.as_ref().and_then(|(full, _)| full.addr.postcode_parent(e)) else {
                    continue;
                };
                let projection = std::cell::OnceCell::new();
                let parent =
                    || projection.get_or_init(|| core.engine.core.candidate(id, &core.engine.records)).as_ref();
                let has = |field, t| core.has(id, &parent, field, t);
                let matches = |t| {
                    if core.field_cost(&has, &|_, _, _, _| None, Field::NameAndAddress, t, false).is_some() {
                        return true;
                    }
                    if Some(t) != final_partial || !self.plan.partial_matches.contains_key(&t) {
                        return false;
                    }
                    // The postcode identifies its parent even when its spelling falls beyond the global prefix limit.
                    let term = &self.plan.terms[t.0 as usize];
                    let numeric = term.token.chars().all(|c| crate::text::normalize::decimal_digit(c).is_some());
                    core.engine.prefix_keys(id, false).is_some_and(|keys| {
                        CoreSearch::candidate_prefix_cost(&keys, &term.token, &term.lookup_word, numeric, false)
                            .is_some()
                    })
                };
                if !data.lookups.iter().flat_map(|l| &l.terms).all(|&t| matches(t)) {
                    continue;
                }
            }
            row.rank_address = POSTCODE_ADDRESS_RANK;
            results.push(self.resolved(req, row, Target::Entity(e), ResultKind::Postcode, penalty + extra + spatial));
        }
        results.sort_by(|a, b| {
            if self.plan.near.is_some() { b.importance.total_cmp(&a.importance) } else { std::cmp::Ordering::Equal }
                .then(a.accuracy.total_cmp(&b.accuracy))
        });
        results.truncate(req.fetch_limit());
        results
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fixture::{Geo, TempDir},
        index::entities::Category,
        query::plan::Weighted,
    };

    /// place_area's place type of a city.
    const CITY_AREA: u8 = 1;
    /// Nominatim's ranks of a village (address-levels.json).
    const VILLAGE_SEARCH_RANK: u8 = 19;
    const VILLAGE_ADDRESS_RANK: u8 = 16;

    #[test]
    fn code_geometry_restricts_only_frequent_readings_and_distance_uses_the_code_rank() {
        let tmp = TempDir::new("postcode-costs");
        let mut f = Geo::default();
        let area = f.boundary("12345", query_server::POSTCODE_AREA_LEVEL, [0., 0., 1., 1.]);
        let locality = f.place_area("Village", CITY_AREA, [0.2, 0.2, 0.8, 0.8]);
        f.postcode_centroid("12345", *b"US", 0.5, 0.5);
        f.postcode_centroid("12346", *b"US", 0.9, 0.9);
        let geo = f.load(&tmp.0);
        let records = CoreRecords::open(&geo, &tmp.0).unwrap();
        let entity = EntityRef::new(EntityKind::PostalArea, area).unwrap();
        let code = EntityRecord {
            point: (0.5, 0.5),
            bbox: Some(BBox { min_lat: 0., min_lon: 0., max_lat: 1., max_lon: 1. }),
            category: Category { class: "boundary".into(), typ: "postal_code".into() },
            rank_search: 23,
            rank_address: 5,
            name: "12345".into(),
            importance: 0.,
            country_code: Some(*b"us"),
            tags: None,
            osm: None,
        };
        let mut row = EntityRecord { point: (0.5, 1.5), rank_address: 26, ..code.clone() };
        let codes = Codes(vec![(0, entity, code, 0.)]);
        let data = SearchData { postcodes: Weighted(vec![("12345".into(), 0.)]), ..Default::default() };
        let t = Target::Way { street: EntityRef::new(EntityKind::Street, 0).unwrap(), way: 0 };
        let house_data = SearchData { housenumbers: Weighted(vec![("1".into(), 0.)]), ..data.clone() };
        let req = SearchRequest::new("", Profile::Full);
        let price = |r: &EntityRecord, t, expected, house, context| {
            codes.cost(
                &records,
                r,
                t,
                address::Reading {
                    req: &req,
                    data: if house { &house_data } else { &data },
                    penalty: 0.,
                    expected,
                    context,
                    country_found: false,
                },
            )
        };
        let cost = |r: &EntityRecord, n, house, ctx| price(r, t, n, house, ctx);
        assert_eq!(cost(&row, 10000, true, true), Some(4.));
        assert_eq!(cost(&row, 10000, false, true), Some(1.));
        assert_eq!(cost(&row, 10001, true, true), None);
        assert_eq!(cost(&row, 10001, false, false), None);
        row.point = (0.25, 0.5);
        assert_eq!(cost(&row, 10001, true, true), Some(1.));
        assert_eq!(cost(&row, 10001, false, true), Some(0.25));
        assert_eq!(cost(&row, 10001, false, false), Some(1.));
        row.country_code = Some(*b"de");
        assert_eq!(cost(&row, 10001, true, true), None);
        assert_eq!(cost(&row, 10000, true, true), Some(2.));
        assert_eq!(cost(&row, 10001, false, true), Some(0.25));
        let locality_target = Target::Entity(EntityRef::new(EntityKind::Area, locality).unwrap());
        row.country_code = Some(*b"us");
        row.bbox = Some(BBox { min_lat: 0.2, min_lon: 0.2, max_lat: 0.8, max_lon: 0.8 });
        assert_eq!(price(&row, locality_target, 0, false, false), Some(0.));
        let multi = Target::Entity(EntityRef::new(EntityKind::Area, area).unwrap());
        row.bbox = Some(BBox { min_lat: 0., min_lon: 0., max_lat: 1., max_lon: 1. });
        assert_eq!(price(&row, multi, 0, false, false), Some(1.));
        row.tags = crate::tags::TagBundle::parse("addr:postcode\u{1f}12345");
        assert_eq!(cost(&row, 0, false, false), Some(0.));
        row.rank_address = 9;
        assert_eq!(cost(&row, 0, false, false), None);
        row.rank_address = 10;
        assert_eq!(cost(&row, 0, false, false), Some(0.));
    }

    #[test]
    fn an_area_takes_the_one_code_of_its_whole_object() {
        // Each village keeps its western part; the builder flags its eastern one. Nominatim gives
        // an area the one postcode inside its whole geometry, every part of its object
        // (get_nearest_postcode), and none where its parts hold two.
        let tmp = TempDir::new("postcode-object-parts");
        let mut f = Geo::default();
        let one = f.place_area("One Village", CITY_AREA, [0.2, 0.2, 0.4, 0.4]);
        let part = f.boundary_part(one, [0.2, 0.6, 0.4, 0.8]);
        f.secondary_part(part, one);
        f.postcode_centroid("12345", *b"US", 0.3, 0.7);
        let two = f.place_area("Two Village", CITY_AREA, [0.6, 0.2, 0.8, 0.4]);
        let part = f.boundary_part(two, [0.6, 0.6, 0.8, 0.8]);
        f.secondary_part(part, two);
        f.postcode_centroid("12346", *b"US", 0.7, 0.3);
        f.postcode_centroid("12347", *b"US", 0.7, 0.7);
        let geo = f.load(&tmp.0);
        let records = CoreRecords::open(&geo, &tmp.0).unwrap();
        let req = SearchRequest::new("", Profile::Full);
        let price = |village: u32, code: &str, at: (f64, f64)| {
            let record = |point: (f64, f64), bbox| EntityRecord {
                point,
                bbox: Some(bbox),
                category: Category { class: "place".into(), typ: "village".into() },
                rank_search: VILLAGE_SEARCH_RANK,
                rank_address: VILLAGE_ADDRESS_RANK,
                name: code.to_owned().into(),
                importance: 0.,
                country_code: Some(*b"us"),
                tags: None,
                osm: None,
            };
            let centre = BBox { min_lat: at.0, min_lon: at.1, max_lat: at.0, max_lon: at.1 };
            let codes = Codes(vec![(0, EntityRef::new(EntityKind::Postcode, 0).unwrap(), record(at, centre), 0.)]);
            let (south, north) = if village == one { (0.2, 0.4) } else { (0.6, 0.8) };
            let whole = BBox { min_lat: south, min_lon: 0.2, max_lat: north, max_lon: 0.8 };
            let data = SearchData { postcodes: Weighted(vec![(code.to_owned(), 0.)]), ..Default::default() };
            let reading = address::Reading {
                req: &req,
                data: &data,
                penalty: 0.,
                expected: 0,
                context: false,
                country_found: false,
            };
            let target = Target::Entity(EntityRef::new(EntityKind::Area, village).unwrap());
            codes.cost(&records, &record((south + 0.1, 0.3), whole), target, reading)
        };
        assert_eq!(price(one, "12345", (0.3, 0.7)), Some(0.));
        assert_eq!(price(two, "12346", (0.7, 0.3)), Some(MISMATCH_POSTCODE_PENALTY));
    }

    #[test]
    fn an_area_across_the_antimeridian_reads_the_postcodes_of_its_parts_alone() {
        // The island keeps its part west of the antimeridian; the builder flags the one east of
        // it, so the box round its whole object spans every longitude of its band. Its postcode is
        // read where its parts lie: the centroids of its country elsewhere in the band are not
        // read, though none of them is in the island.
        let tmp = TempDir::new("postcode-across-the-antimeridian");
        let mut f = Geo::default();
        let island = f.place_area("Atka", CITY_AREA, [51.2, 179., 51.6, 179.8]);
        let part = f.boundary_part(island, [51.2, -179.8, 51.6, -179.]);
        f.secondary_part(part, island);
        f.postcode_centroid("99547", *b"US", 51.4, 179.4);
        f.postcode_centroid("99548", *b"US", 51.4, 0.);
        let geo = f.load(&tmp.0);
        let records = CoreRecords::open(&geo, &tmp.0).unwrap();
        let req = SearchRequest::new("", Profile::Full);
        let record = |point: (f64, f64), bbox| EntityRecord {
            point,
            bbox: Some(bbox),
            category: Category { class: "place".into(), typ: "village".into() },
            rank_search: VILLAGE_SEARCH_RANK,
            rank_address: VILLAGE_ADDRESS_RANK,
            name: "99547".into(),
            importance: 0.,
            country_code: Some(*b"us"),
            tags: None,
            osm: None,
        };
        let code = (51.4, 179.4);
        let centre = BBox { min_lat: code.0, min_lon: code.1, max_lat: code.0, max_lon: code.1 };
        let codes = Codes(vec![(0, EntityRef::new(EntityKind::Postcode, 0).unwrap(), record(code, centre), 0.)]);
        let whole = BBox { min_lat: 51.2, min_lon: -179.8, max_lat: 51.6, max_lon: 179.8 };
        let data = SearchData { postcodes: Weighted(vec![("99547".into(), 0.)]), ..Default::default() };
        let reading =
            address::Reading { req: &req, data: &data, penalty: 0., expected: 0, context: false, country_found: false };
        let target = Target::Entity(EntityRef::new(EntityKind::Area, island).unwrap());
        let reads = || query_server::postcode_files::BLOCK_READS.with(std::cell::Cell::get);
        let before = reads();
        assert_eq!(codes.cost(&records, &record((51.4, 179.2), whole), target, reading), Some(0.));
        assert_eq!(reads() - before, 1, "centroid blocks decoded");
    }

    #[test]
    fn a_frequent_reading_s_code_holds_a_house_in_any_part_of_its_postal_relation() {
        // 12345's relation keeps its southern part; the builder flags its northern one, which is no
        // result of its own. Nominatim tests a frequent reading's houses against the relation's
        // whole geometry, so a house in either part keeps the code, and one between them doesn't.
        let tmp = TempDir::new("postcode-filter-parts");
        let set = tmp.0.join("data");
        let mut f = Geo::default();
        let kept = f.boundary("12345", query_server::POSTCODE_AREA_LEVEL, [0., 0., 1., 1.]);
        f.country(kept, *b"US");
        let part = f.boundary_part(kept, [2., 0., 3., 1.]);
        f.secondary_part(part, kept);
        let full = crate::index::street_tests::filed_fixture(&tmp.0, f, &[], &[]);
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let records = CoreRecords::open(&geo, &set).unwrap();
        let rows = crate::index::streets::AddrRecords::open(&geo, &set, &full.addr).unwrap();
        let relation = EntityRef::new(EntityKind::PostalArea, kept).unwrap();
        let codes = Codes(vec![(0, relation, rows.read(relation).unwrap(), 0.)]);
        let data = SearchData {
            postcodes: Weighted(vec![("12345".into(), 0.)]),
            housenumbers: Weighted(vec![("1".into(), 0.)]),
            ..Default::default()
        };
        let req = SearchRequest::new("", Profile::Full);
        let reading = address::Reading {
            req: &req,
            data: &data,
            penalty: 0.,
            expected: POSTCODE_FILTER_THRESHOLD + 1,
            context: true,
            country_found: false,
        };
        let way = Target::Way { street: EntityRef::new(EntityKind::Street, 0).unwrap(), way: 0 };
        let house = |point: (f64, f64)| EntityRecord {
            point,
            bbox: None,
            category: Category { class: "place".into(), typ: "house".into() },
            rank_search: POI_SEARCH_RANK,
            rank_address: POI_SEARCH_RANK,
            name: "1".into(),
            importance: 0.,
            country_code: Some(*b"us"),
            tags: None,
            osm: None,
        };
        let kept_codes = [(0.5, 0.5), (2.5, 0.5), (1.5, 0.5)].map(|at| codes.cost(&records, &house(at), way, reading).is_some());
        assert_eq!(kept_codes, [true, true, false]);
    }
}
