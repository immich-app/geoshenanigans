//! Geographic category lookups, following Nominatim's PoiSearch and NearSearch.
use super::{inside, output, Vectors};
use crate::{
    constants::*,
    index::{
        entities::{BBox, Category, EntityKind, OsmRef},
        streets::StreetIndex,
        terms::{TermKind, TermSource},
        Sub,
    },
    profile::{Layer, MatchMode, OsmTagFilter, SearchRequest, Viewbox},
    query::plan::{Field, LookupKind, Search, SearchData, TermId, Weighted},
    result::{SearchResult, Target},
};
use query_server::{AdminPoint, AdminPolygon, NodeCoord};
use std::collections::{BTreeSet, HashMap};

struct Anchor {
    point: (f64, f64),
    bounds: BBox,
    geometry: Geometry,
    accuracy: f64,
    search_rank: u8,
    address_rank: u8,
}

enum Geometry {
    Box,
    Area { osm: Option<OsmRef>, polygons: Vec<AdminPolygon> },
    Poi(Vec<NodeCoord>),
}

impl Anchor {
    fn distance(&self, geo: &query_server::Index, point: (f64, f64)) -> Option<f64> {
        if !inside(self.bounds, point, 0.) {
            return None;
        }
        let (lat, lon) = point;
        let covered = match &self.geometry {
            Geometry::Box => true,
            Geometry::Area { polygons, .. } => {
                let point = AdminPoint::new(lat, lon);
                polygons.iter().any(|poly| geo.admin_geometry.contains_once(poly, point))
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
        if incoming[0].area > polygons[0].area {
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

    fn prepare(&mut self) {
        if matches!(self.geometry, Geometry::Box) || self.address_rank < CATEGORY_POLYGON_MIN_RANK {
            let (lat, lon) = self.point;
            let side = CATEGORY_BOX_HALF_SIDE;
            self.bounds = BBox { min_lat: lat - side, min_lon: lon - side, max_lat: lat + side, max_lon: lon + side };
            self.geometry = Geometry::Box;
        }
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
            found.extend(self.category(req, category, penalty + extra, countries, near.is_some(), |point| {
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
        if self.engine.full.is_none() {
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
        anchors.iter_mut().for_each(Anchor::prepare);
        let geo = self.engine.records.geo;
        let mut found = Vec::new();
        for (category, extra) in &categories.0 {
            found.extend(self.category(req, category, penalty + extra, &Weighted::default(), true, |point| {
                anchors.iter().filter_map(|a| a.distance(geo, point)).min_by(f64::total_cmp)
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
        distance_order: bool,
        locate: impl Fn((f64, f64)) -> Option<f64>,
    ) -> Vec<SearchResult<'a>> {
        let Some((full, _)) = &self.engine.full else {
            return Vec::new();
        };
        let core = &full.core;
        let records = &self.engine.records;
        let dict = &full.addr.cross;
        let range = 0..core.entities.len();
        let ranges = std::slice::from_ref(&range);
        dict.exact(TermKind::Category, &category.key())
            .into_iter()
            .flat_map(|t| t.postings)
            .filter_map(|p| dict.posting(p))
            .flat_map(|list| {
                // The posting's importance head has no bound on distance.
                list.select(req.fetch_limit(), ranges, Some(ranges), None, |id| {
                    let row = core.candidate(id, records)?;
                    let distance = locate(row.point(records)?)?;
                    self.filter_attributes(req, &row)?;
                    if !countries.0.is_empty() && countries.penalty_of(&row.country(records)?).is_none() {
                        return None;
                    }
                    Some((!distance.to_bits(), distance.to_bits()))
                })
            })
            .filter_map(|(id, distance)| {
                let row = core.record(id, records)?;
                let mut result = self.result(req, id, row, accuracy);
                if distance_order {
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
                Geometry::Area { osm: result.osm, polygons: vec![geo.admin_polygon(entity.record())?] }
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
        })
    }

    fn complete_boundary(&self, anchor: &mut Anchor) {
        let Geometry::Area { osm: Some(osm), polygons } = &anchor.geometry else { return };
        let parts = self.engine.records.boundary_parts(*osm);
        if parts.len() <= polygons.len() {
            return;
        }
        let osm = *osm;
        let level = polygons[0].admin_level;
        let present: BTreeSet<_> = polygons.iter().map(|p| p.ring_offset).collect();
        let geo = self.engine.records.geo;
        for &slot in parts {
            let Some(poly) = geo.admin_polygon(slot).filter(|p| {
                p.admin_level == level && !present.contains(&p.ring_offset) && geo.admin_geometry.has_rings(p)
            }) else {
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
                geometry: Geometry::Area { osm: Some(osm), polygons: vec![poly] },
                accuracy: anchor.accuracy,
                search_rank: anchor.search_rank,
                address_rank: anchor.address_rank,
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
        let addr = &full.addr;
        let terms = |t: TermId| {
            self.plan
                .partial_matches
                .get(&t)
                .map_or_else(|| vec![t], |members| members.iter().map(|m| m.term).collect())
        };
        let lists = |t| {
            terms(t)
                .into_iter()
                .flat_map(|t| &self.plan.terms[t.0 as usize].postings)
                .filter_map(|&p| addr.terms.posting(p))
        };
        let drivers = data
            .lookups
            .iter()
            .filter(|l| l.field == Field::Name)
            .map(|l| {
                let mut sources: Vec<_> = l.terms.iter().map(|&t| lists(t).collect::<Vec<_>>()).collect();
                if l.kind != LookupKind::Any {
                    sources.sort_by_key(|lists| lists.iter().map(|list| u64::from(list.df)).sum::<u64>());
                    sources.truncate(1);
                }
                sources.into_iter().flatten().collect::<Vec<_>>()
            })
            .min_by_key(|lists| lists.iter().map(|list| u64::from(list.df)).sum::<u64>());
        let mut ids = BTreeSet::new();
        for list in drivers.into_iter().flatten() {
            ids.extend(list.ids());
        }
        let mut words = full.address_words(Sub::Addr);
        let mut found = Vec::new();
        for id in ids {
            let Some(group) = addr.entities.get(id).filter(|e| e.kind() == EntityKind::Street) else {
                continue;
            };
            for way in addr.ways(group) {
                let Some(row) = records.way(way.way) else { continue };
                let Some(location_cost) = self.filter_location(req, || Some(row.point)) else { continue };
                if (!data.countries.0.is_empty()
                    && row.country_code.is_none_or(|cc| data.countries.penalty_of(&cc).is_none()))
                    || (!data.qualifiers.0.is_empty() && data.qualifiers.penalty_of(&row.category).is_none())
                    || !OsmTagFilter::allows(&req.osm_tags, &row.category)
                    || (!req.photon_layers.is_empty()
                        && !req.photon_layers.contains(&output::photon_layer(row.rank_address, None)))
                {
                    continue;
                }
                let spellings = row.tags.as_ref().map_or_else(Vec::new, |tags| {
                    crate::build::streets::way_keys(tags, &row.name, row.country_code.unwrap_or_default())
                });
                let mut matches = |field, t| {
                    terms(t).into_iter().any(|t| {
                        let t = &self.plan.terms[t.0 as usize];
                        if field == Field::Address {
                            let r = words.ranges(&t.token);
                            r.get(r.partition_point(|r| r.end <= id)).is_some_and(|r| r.contains(&id))
                        } else {
                            spellings
                                .iter()
                                .any(|key| key[0] == t.kind as u8 && crate::build::streets::token(key) == t.token)
                        }
                    })
                };
                if !data.lookups.iter().all(|l| {
                    let mut terms = l.terms.iter().map(|&t| matches(l.field, t));
                    match l.kind {
                        LookupKind::Any => terms.any(|ok| ok),
                        LookupKind::All | LookupKind::Restrict => terms.all(|ok| ok),
                    }
                }) {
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
                });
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
    fn base_anchors_use_accuracy_rank_extent_then_the_first_five() {
        let make = |accuracy, search_rank, address_rank, width| Anchor {
            point: (0., 0.),
            accuracy,
            search_rank,
            address_rank,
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
