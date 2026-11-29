//! Geographic category lookups, following Nominatim's PoiSearch and NearSearch.
use super::{inside, output, Vectors};
use crate::{
    constants::*,
    index::{
        areas::AreaRanges,
        entities::{BBox, Category, EntityKind, OsmRef},
        streets::StreetIndex,
        terms::{TermKind, TermSource},
        PostingCursor,
    },
    profile::{Layer, MatchMode, OsmTagFilter, SearchRequest, Viewbox},
    query::plan::{Field, LookupKind, Search, SearchData, TermId, Weighted},
    result::{SearchResult, Target},
};
use query_server::{AdminPoint, AdminPolygon, NodeCoord};
use std::{
    collections::{BTreeSet, BinaryHeap, HashMap},
    ops::Range,
};

struct Anchor {
    point: (f64, f64),
    bounds: BBox,
    geometry: Geometry,
    accuracy: f64,
    search_rank: u8,
    address_rank: u8,
    members: Vec<Range<u32>>,
}

struct AreaPart {
    slot: u32,
    polygon: AdminPolygon,
    bounds: BBox,
}

enum Geometry {
    Box,
    Area { osm: Option<OsmRef>, polygons: Vec<AreaPart> },
    Poi(Vec<NodeCoord>),
}

impl Anchor {
    fn distance(&self, geo: &query_server::Index, poi: Option<u32>, point: (f64, f64)) -> Option<f64> {
        if !inside(self.bounds, point, 0.) {
            return None;
        }
        let (lat, lon) = point;
        let covered = match &self.geometry {
            Geometry::Box => true,
            Geometry::Area { polygons, .. } => {
                // Address ranges for POIs come from their point chain. Other
                // entities can enter a range by an outline vertex, or be
                // absent because of their rank, so check those points directly.
                poi.is_some_and(|id| {
                    self.members.get(self.members.partition_point(|r| r.end <= id)).is_some_and(|r| r.contains(&id))
                }) || polygons.iter().any(|part| {
                    inside(part.bounds, point, 0.)
                        && geo.admin_geometry.contains_once(&part.polygon, AdminPoint::new(lat, lon))
                })
            }
            Geometry::Poi(vertices) => query_server::point_in_polygon(lat as f32, lon as f32, vertices),
        };
        covered.then(|| (lat - self.point.0).hypot(lon - self.point.1))
    }

    fn join_area(&mut self, part: Self) {
        let (Geometry::Area { polygons, .. }, Geometry::Area { polygons: incoming, .. }) =
            (&mut self.geometry, part.geometry)
        else {
            unreachable!("only area anchors share polygon parts");
        };
        let first = polygons.len();
        if incoming[0].polygon.area > polygons[0].polygon.area {
            self.point = part.point;
            polygons.extend(incoming);
            polygons.swap(0, first);
        } else {
            polygons.extend(incoming);
        }
        self.accuracy = self.accuracy.min(part.accuracy);
        let bounds = &mut self.bounds;
        bounds.min_lat = bounds.min_lat.min(part.bounds.min_lat);
        bounds.min_lon = bounds.min_lon.min(part.bounds.min_lon);
        bounds.max_lat = bounds.max_lat.max(part.bounds.max_lat);
        bounds.max_lon = bounds.max_lon.max(part.bounds.max_lon);
    }

    fn prepare(&mut self, areas: &AreaRanges) {
        if matches!(self.geometry, Geometry::Box) || self.address_rank < CATEGORY_POLYGON_MIN_RANK {
            let (lat, lon) = self.point;
            let side = CATEGORY_BOX_HALF_SIDE;
            self.bounds = BBox { min_lat: lat - side, min_lon: lon - side, max_lat: lat + side, max_lon: lon + side };
            self.geometry = Geometry::Box;
        } else if let Geometry::Area { polygons, .. } = &self.geometry {
            self.members = polygons.iter().flat_map(|part| areas.ranges(part.slot)).collect();
            self.members.sort_unstable_by_key(|r| r.start);
            self.members.dedup_by(|next, prev| {
                if next.start > prev.end {
                    return false;
                }
                prev.end = prev.end.max(next.end);
                true
            });
        }
    }

    fn boxes(&self) -> impl Iterator<Item = BBox> + '_ {
        let parts = match &self.geometry {
            Geometry::Area { polygons, .. } => polygons.as_slice(),
            _ => &[],
        };
        parts.iter().map(|part| part.bounds).chain(parts.is_empty().then_some(self.bounds))
    }
}

struct Scope<'a> {
    boxes: &'a [BBox],
    distance_order: bool,
}

struct StreetTerm<'a> {
    names: Vec<PostingCursor<'a>>,
    addresses: Vec<Range<u32>>,
}

impl StreetTerm<'_> {
    fn advance(&mut self, target: u32) -> Option<u32> {
        let address = self.addresses.get(self.addresses.partition_point(|r| r.end <= target));
        self.names
            .iter_mut()
            .filter_map(|cursor| cursor.advance_to(target))
            .chain(address.map(|r| target.max(r.start)))
            .min()
    }
}

fn join_area_parts(anchors: Vec<Anchor>) -> Vec<Anchor> {
    let mut by_osm = HashMap::<_, usize>::new();
    let mut objects: Vec<Anchor> = Vec::with_capacity(anchors.len());
    for anchor in anchors {
        if let Geometry::Area { osm: Some(osm), .. } = &anchor.geometry {
            let pos = *by_osm.entry(*osm).or_insert(objects.len());
            if let Some(area) = objects.get_mut(pos) {
                area.join_area(anchor);
                continue;
            }
        }
        objects.push(anchor);
    }
    objects
}

fn select_anchors(anchors: &mut Vec<Anchor>) {
    anchors.sort_by(|a, b| a.accuracy.total_cmp(&b.accuracy).then(a.search_rank.cmp(&b.search_rank)));
    let Some(best) = anchors.first() else { return };
    let ranks = match best.address_rank {
        0 => 0..=0,
        r if r < STREET_RANK => 1..=(r + CATEGORY_BASE_RANK_WINDOW).min(MAX_ADDRESS_RANK),
        _ => STREET_RANK..=POI_SEARCH_RANK,
    };
    let accuracy = best.accuracy + CATEGORY_BASE_ACCURACY_WINDOW;
    anchors.retain(|a| {
        a.accuracy <= accuracy
            && ranks.contains(&a.address_rank)
            && output::area(Some(a.bounds)) < CATEGORY_BASE_BBOX_AREA_MAX
    });
    anchors.truncate(CATEGORY_BASE_LIMIT);
}

impl<'a> Vectors<'a, '_, '_> {
    pub(super) fn poi(
        &self,
        req: &SearchRequest,
        qualifiers: &Weighted<Category<'static>>,
        countries: &Weighted<[u8; 2]>,
        penalty: f64,
    ) -> Vec<SearchResult<'a>> {
        let bounded = match req.viewbox {
            Some(Viewbox::Bounded(b)) => Some(b),
            _ => None,
        };
        let near = self.plan.near;
        let search_box = match near {
            Some(n) => {
                let mut b = BBox {
                    min_lat: n.lat - n.radius,
                    max_lat: n.lat + n.radius,
                    min_lon: n.lon - n.radius,
                    max_lon: n.lon + n.radius,
                };
                if let Some(limit) = bounded {
                    b.min_lat = b.min_lat.max(limit.min_lat);
                    b.max_lat = b.max_lat.min(limit.max_lat);
                    b.min_lon = b.min_lon.max(limit.min_lon);
                    b.max_lon = b.max_lon.min(limit.max_lon);
                }
                if b.min_lat > b.max_lat || b.min_lon > b.max_lon {
                    return Vec::new();
                }
                Some(b)
            }
            None => bounded,
        };
        // PoiSearch applies the category and countries directly, without the free-text layer filter.
        let unrestricted;
        let req = if req.mode == MatchMode::Nominatim && req.layers.is_some() {
            unrestricted = SearchRequest { layers: None, ..req.clone() };
            &unrestricted
        } else {
            req
        };
        let mut found = Vec::new();
        for (category, extra) in &qualifiers.0 {
            let scope = Scope { boxes: search_box.as_slice(), distance_order: near.is_some() };
            found.extend(self.category(req, category, penalty + extra, countries, scope, |_, point| {
                if bounded.is_some_and(|b| !inside(b, point, 0.)) {
                    return None;
                }
                if let Some(n) = near {
                    let d = (point.0 - n.lat).hypot(point.1 - n.lon);
                    return (d <= n.radius).then_some(d);
                }
                Some(0.)
            }));
        }
        if near.is_some() {
            found.sort_by(|a, b| b.importance.total_cmp(&a.importance));
        }
        found.truncate(req.fetch_limit());
        found
    }

    pub(super) fn near(
        &self,
        req: &SearchRequest,
        categories: &Weighted<Category<'static>>,
        base: &Search,
        penalty: f64,
    ) -> Vec<SearchResult<'a>> {
        let Some((full, _)) = &self.engine.full else { return Vec::new() };
        if !categories.0.iter().any(|(c, _)| full.addr.category_points.has(&c.key())) {
            return Vec::new();
        }
        let anchors: Vec<_> = match base {
            Search::Place { data, .. } => self
                .places(req, base.penalty(), data, false)
                .into_iter()
                .filter_map(|r| self.anchor(r))
                .chain(self.street_anchors(req, data, base.penalty()))
                .collect(),
            Search::Country { countries, penalty } => {
                self.countries(req, countries, *penalty).into_iter().filter_map(|r| self.anchor(r)).collect()
            }
            Search::Poi { qualifiers, countries, penalty } => {
                self.poi(req, qualifiers, countries, *penalty).into_iter().filter_map(|r| self.anchor(r)).collect()
            }
            Search::Near { categories, base, penalty } => {
                self.near(req, categories, base, *penalty).into_iter().filter_map(|r| self.anchor(r)).collect()
            }
            _ => Vec::new(),
        };

        let mut anchors = join_area_parts(anchors);
        for anchor in &mut anchors {
            self.complete_boundary(anchor);
        }
        select_anchors(&mut anchors);
        if anchors.is_empty() {
            return Vec::new();
        }
        anchors.iter_mut().for_each(|a| a.prepare(&full.core.areas));
        let boxes: Vec<_> = anchors.iter().flat_map(Anchor::boxes).collect();
        let geo = self.engine.records.geo;
        let mut found = Vec::new();
        for (category, extra) in &categories.0 {
            let scope = Scope { boxes: &boxes, distance_order: true };
            found.extend(self.category(req, category, penalty + extra, &Weighted::default(), scope, |id, point| {
                let poi = (full.core.entities.kind(id) == Some(EntityKind::Poi)).then_some(id);
                anchors.iter().filter_map(|a| a.distance(geo, poi, point)).min_by(f64::total_cmp)
            }));
            if found.len() >= req.fetch_limit() {
                break;
            }
        }
        found
    }

    fn category(
        &self,
        req: &SearchRequest,
        category: &Category<'_>,
        accuracy: f64,
        countries: &Weighted<[u8; 2]>,
        scope: Scope<'_>,
        locate: impl Fn(u32, (f64, f64)) -> Option<f64>,
    ) -> Vec<SearchResult<'a>> {
        let Some((full, _)) = &self.engine.full else {
            return Vec::new();
        };
        let core = &full.core;
        let records = &self.engine.records;
        let allowed = |id| {
            let row = core.candidate(id, records)?;
            self.filter_attributes(req, &row)?;
            if !countries.0.is_empty() {
                countries.penalty_of(&row.country(records)?)?;
            }
            Some(())
        };
        let limit = req.fetch_limit();
        let token = category.key();
        let selected: Vec<(u64, u32)> = if scope.boxes.is_empty() {
            let dict = &full.addr.cross;
            dict.exact(TermKind::Category, &token)
                .into_iter()
                .flat_map(|t| t.postings)
                .filter_map(|p| dict.posting(p))
                .flat_map(|list| list.ids().filter(|&id| allowed(id).is_some()).take(limit).collect::<Vec<_>>())
                .take(limit)
                .map(|id| (0, id))
                .collect()
        } else {
            let mut nearest = BinaryHeap::new();
            for &bounds in scope.boxes {
                full.addr.category_points.visit(&token, bounds, |id, point| {
                    let point = if core.entities.kind(id) == Some(EntityKind::Area) {
                        let Some(entity) = core.entities.get(id) else { return };
                        let Some(point) = core.areas.label(entity.record()).map(|label| label.point).or_else(|| {
                            let geo = records.geo;
                            geo.admin_polygon(entity.record()).and_then(|poly| geo.area_centre(&poly))
                        }) else {
                            return;
                        };
                        point
                    } else {
                        point
                    };
                    let Some(distance) = locate(id, point) else { return };
                    let score = (distance.to_bits(), id);
                    if nearest.len() == limit && nearest.peek().is_some_and(|&last| score >= last)
                        || nearest.iter().any(|&v| v == score)
                        || allowed(id).is_none()
                    {
                        return;
                    }
                    nearest.push(score);
                    if nearest.len() > limit {
                        nearest.pop();
                    }
                });
            }
            nearest.into_sorted_vec()
        };
        selected
            .into_iter()
            .filter_map(|(distance, id)| {
                let row = self.result_record(req, id)?;
                let mut result = self.result(req, id, row, accuracy);
                if scope.distance_order {
                    result.importance = -f64::from_bits(distance);
                    result.ranking = accuracy - result.importance;
                }
                Some(result)
            })
            .collect()
    }

    fn anchor(&self, result: SearchResult<'a>) -> Option<Anchor> {
        let geo = self.engine.records.geo;
        let Target::Entity(entity) = result.target else {
            return None;
        };
        let mut bounds = result.bbox;
        let geometry = match entity.kind() {
            EntityKind::Area => {
                bounds = bounds.or_else(|| self.engine.boxes.get(geo, entity.record()));
                Geometry::Area {
                    osm: result.osm,
                    polygons: vec![AreaPart {
                        slot: entity.record(),
                        polygon: geo.admin_polygon(entity.record())?,
                        bounds: bounds?,
                    }],
                }
            }
            EntityKind::Place => Geometry::Box,
            EntityKind::Poi => {
                let poi = geo.poi_record(entity.record())?;
                if let Some(vertices) = geo.poi_verts(&poi) {
                    bounds = output::outline(&vertices);
                    if poi.flags & query_server::POI_FLAG_LINE == 0 {
                        Geometry::Poi(vertices.into_owned())
                    } else {
                        Geometry::Box
                    }
                } else {
                    Geometry::Box
                }
            }
            _ => return None,
        };
        let (lat, lon) = result.point;
        Some(Anchor {
            point: result.point,
            bounds: bounds.unwrap_or(BBox { min_lat: lat, min_lon: lon, max_lat: lat, max_lon: lon }),
            geometry,
            accuracy: result.accuracy,
            search_rank: result.rank_search,
            address_rank: result.rank_address,
            members: Vec::new(),
        })
    }

    fn complete_boundary(&self, anchor: &mut Anchor) {
        let Geometry::Area { osm: Some(osm), polygons } = &anchor.geometry else { return };
        let parts = self.engine.records.boundary_parts(*osm);
        if parts.len() <= polygons.len() {
            return;
        }
        let osm = *osm;
        let level = polygons[0].polygon.admin_level;
        let present: BTreeSet<_> = polygons.iter().map(|p| p.slot).collect();
        let geo = self.engine.records.geo;
        for &slot in parts {
            let Some(poly) = geo
                .admin_polygon(slot)
                .filter(|p| p.admin_level == level && !present.contains(&slot) && geo.admin_geometry.has_rings(p))
            else {
                continue;
            };
            let areas = &self.engine.core.areas;
            let Some(bounds) = areas.bbox(slot).or_else(|| self.engine.boxes.get(geo, slot)) else { continue };
            let Some(point) = areas.label(slot).map(|label| label.point).or_else(|| geo.area_centre(&poly)) else {
                continue;
            };
            anchor.join_area(Anchor {
                point,
                bounds,
                geometry: Geometry::Area { osm: Some(osm), polygons: vec![AreaPart { slot, polygon: poly, bounds }] },
                accuracy: anchor.accuracy,
                search_rank: anchor.search_rank,
                address_rank: anchor.address_rank,
                members: Vec::new(),
            });
        }
    }

    fn street_anchors(&self, req: &SearchRequest, data: &SearchData, penalty: f64) -> Vec<Anchor> {
        let Some((full, records)) = &self.engine.full else {
            return Vec::new();
        };
        if req.layers.as_ref().is_some_and(|layers| !layers.contains(&Layer::Address)) {
            return Vec::new();
        }
        if data.lookups.is_empty() {
            return Vec::new();
        }
        let addr = &full.addr;
        let variants = |id: TermId| {
            self.plan
                .partial_matches
                .get(&id)
                .map_or_else(|| vec![id], |matches| matches.iter().map(|m| m.term).collect())
        };
        let mut terms = HashMap::new();
        for (field, id) in data
            .lookups
            .iter()
            .map(|l| (l.field, l.terms.as_slice()))
            .chain(data.rankings.iter().flat_map(|r| r.rankings.iter().map(|t| (r.field, t.terms.as_slice()))))
            .flat_map(|(f, terms)| terms.iter().map(move |&id| (f, id)))
        {
            terms.entry((field, id)).or_insert_with(|| {
                let mut m = StreetTerm { names: Vec::new(), addresses: Vec::new() };
                for t in variants(id) {
                    let term = &self.plan.terms[t.0 as usize];
                    if field != Field::Address {
                        m.names.extend(term.postings.iter().filter_map(|&p| addr.terms.posting(p)).map(|p| p.cursor()));
                    }
                    if field != Field::Name {
                        // Explicit A postings in addr refer to address records, never street groups.
                        let lists = full
                            .core
                            .terms
                            .exact(TermKind::Partial, &term.token)
                            .into_iter()
                            .flat_map(|t| t.postings)
                            .filter_map(|p| full.core.terms.posting(p));
                        m.addresses.extend(full.core.address_ranges(&addr.areas, lists, Vec::new(), |_| {}));
                    }
                }
                m.addresses.sort_unstable_by_key(|r| r.start);
                m.addresses.dedup_by(|next, prev| {
                    if next.start > prev.end {
                        return false;
                    }
                    prev.end = prev.end.max(next.end);
                    true
                });
                m
            });
        }

        let mut found = Vec::new();
        let mut spellings = HashMap::new();
        // The street records available here are scored by the default importance
        // for their rank. Ordinary roads therefore fill the limit before minor ways.
        'ranks: for rank in [STREET_RANK, MINOR_STREET_RANK] {
            let mut target = 0;
            'groups: while target < addr.entities.len() {
                for l in &data.lookups {
                    let mut matches = l.terms.iter().map(|&t| terms.get_mut(&(l.field, t)).unwrap().advance(target));
                    let next = match l.kind {
                        LookupKind::Any => matches.flatten().min(),
                        LookupKind::All | LookupKind::Restrict => matches.try_fold(target, |n, m| Some(n.max(m?))),
                    };
                    let Some(next) = next else { break 'groups };
                    if next > target {
                        target = next;
                        continue 'groups;
                    }
                }
                let id = target;
                target += 1;
                let Some(group) = addr.entities.get(id).filter(|e| e.kind() == EntityKind::Street) else { continue };
                let ways = addr.ways(group);
                for way in ways.iter().filter(|w| w.rank_search == rank) {
                    if (!data.qualifiers.0.is_empty() && data.qualifiers.penalty_of(&way.category).is_none())
                        || (!req.categories.is_empty() && !req.categories.contains(&way.category))
                        || !OsmTagFilter::allows(&req.osm_tags, &way.category)
                        || (!req.photon_layers.is_empty()
                            && !req.photon_layers.contains(&output::photon_layer(rank, None)))
                    {
                        continue;
                    }
                    let Some(row) = records.way(way.way) else { continue };
                    let Some(location_cost) = self.filter_location(req, || Some(row.point)) else { continue };
                    if (!data.countries.0.is_empty()
                        && row.country_code.is_none_or(|cc| data.countries.penalty_of(&cc).is_none()))
                        || (!req.countries.is_empty() && row.country_code.is_none_or(|cc| !req.countries.contains(&cc)))
                    {
                        continue;
                    }
                    let keys = (ways.len() > 1).then(|| {
                        let cc = row.country_code.unwrap_or_default();
                        let tags = row.tags.as_ref().expect("street records have tags");
                        let key = (tags.as_str().to_owned(), row.name.to_string(), cc);
                        &*spellings.entry(key).or_insert_with(|| crate::build::streets::way_keys(tags, &row.name, cc))
                    });
                    let mut matches = |field, t| {
                        if field == Field::Name {
                            if let Some(keys) = keys {
                                return variants(t).into_iter().any(|t| {
                                    let t = &self.plan.terms[t.0 as usize];
                                    keys.iter().any(|key| {
                                        key[0] == t.kind as u8 && crate::build::streets::token(key) == t.token
                                    })
                                });
                            }
                        }
                        terms.get_mut(&(field, t)).unwrap().advance(id) == Some(id)
                    };
                    if keys.is_some()
                        && !data.lookups.iter().all(|l| {
                            let mut terms = l.terms.iter().map(|&t| matches(l.field, t));
                            match l.kind {
                                LookupKind::Any => terms.any(|ok| ok),
                                LookupKind::All | LookupKind::Restrict => terms.all(|ok| ok),
                            }
                        })
                    {
                        continue;
                    }
                    let cost: f64 = data
                        .rankings
                        .iter()
                        .map(|r| {
                            r.rankings
                                .iter()
                                .find(|t| t.terms.iter().all(|&t| matches(r.field, t)))
                                .map_or(r.default, |t| t.penalty)
                        })
                        .sum();
                    found.push(Anchor {
                        point: row.point,
                        bounds: way.bbox,
                        geometry: Geometry::Box,
                        accuracy: penalty + cost + location_cost,
                        search_rank: row.rank_search,
                        address_rank: row.rank_address,
                        members: Vec::new(),
                    });
                    if found.len() == CATEGORY_STREET_WAY_LIMIT {
                        break 'ranks;
                    }
                }
            }
        }
        found.sort_by(|a, b| a.accuracy.total_cmp(&b.accuracy).then(a.search_rank.cmp(&b.search_rank)));
        found.truncate(req.fetch_limit());
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn street_bases_obey_country_class_layer_and_osm_tag_filters() {
        use crate::query::{
            exec::CoreSearch,
            plan::{self, Pass},
        };
        use crate::{
            index::street_tests::category_tests::check_dataset,
            profile::{PhotonLayer, Profile},
        };
        check_dataset(false, 0, |set, full, _| {
            let geo = query_server::Index::load(
                set.to_str().unwrap(),
                query_server::DEFAULT_STREET_CELL_LEVEL,
                query_server::DEFAULT_ADMIN_CELL_LEVEL,
                query_server::DEFAULT_SEARCH_DISTANCE,
            )
            .unwrap();
            let engine = CoreSearch::full(full, &geo, set).unwrap();
            let req =
                SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Liberty Park Drive", Profile::Full) };
            let plan = plan::read(&req, full, Pass::First).unwrap();
            let Search::Place { data, .. } = &plan.searches[0] else { panic!("street name reading") };
            let vectors = Vectors::new(&engine, &plan);
            let ask = |req: &SearchRequest, data: &SearchData| vectors.street_anchors(req, data, 0.).len();
            assert_eq!(ask(&req, data), 1);
            for (name, request) in [
                ("layer", SearchRequest { layers: Some([Layer::Poi].into()), ..req.clone() }),
                ("request country", SearchRequest { countries: [*b"nl"].into(), ..req.clone() }),
                (
                    "request category",
                    SearchRequest {
                        categories: [Category { class: "amenity".into(), typ: "cafe".into() }].into(),
                        ..req.clone()
                    },
                ),
                (
                    "osm_tag",
                    SearchRequest {
                        osm_tags: vec![OsmTagFilter::Exclude {
                            key: Some("highway".into()),
                            value: Some("residential".into()),
                        }],
                        ..req.clone()
                    },
                ),
                ("photon layer", SearchRequest { photon_layers: [PhotonLayer::City].into(), ..req.clone() }),
            ] {
                assert_eq!(ask(&request, data), 0, "{name}");
            }
            assert_eq!(
                ask(&req, &SearchData { countries: Weighted(vec![(*b"nl", 0.)]), ..data.clone() }),
                0,
                "country"
            );
            let cafe = Category { class: "amenity".into(), typ: "cafe".into() };
            assert_eq!(
                ask(&req, &SearchData { qualifiers: Weighted(vec![(cafe, 0.)]), ..data.clone() }),
                0,
                "qualifier"
            );
        });
    }

    #[test]
    fn base_anchors_use_accuracy_rank_extent_then_the_first_five() {
        let make = |accuracy, search_rank, address_rank, width| Anchor {
            point: (0., 0.),
            accuracy,
            search_rank,
            address_rank,
            members: Vec::new(),
            geometry: Geometry::Box,
            bounds: BBox { min_lat: 0., min_lon: 0., max_lat: 1., max_lon: width },
        };
        let mut anchors = vec![
            make(0.51, 16, 16, 2.),
            make(0.1, 21, 21, 2.),
            make(0.1, 0, 0, 2.),
            make(0.1, 16, 16, 20.),
            make(0.5, 20, 20, 2.),
            make(0.4, 8, 8, 2.),
            make(0., 17, 23, 2.),
            make(0., 16, 16, 2.),
        ];
        select_anchors(&mut anchors);
        assert_eq!(anchors.iter().map(|a| a.search_rank).collect::<Vec<_>>(), [16, 8, 20]);
        anchors.extend((1..=6).map(|rank| make(0.25, rank, rank, 2.)));
        select_anchors(&mut anchors);
        assert_eq!(anchors.iter().map(|a| a.search_rank).collect::<Vec<_>>(), [16, 1, 2, 3, 4]);
    }
}
