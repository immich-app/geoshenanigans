//! Address readings expand a street posting to its ways before applying the
//! inner candidate limit. House-number precedence belongs to each parent.
use super::*;
use crate::index::streets::spatial::SpatialBlocks;
use crate::index::{
    entities::{Entities, EntityCursor, EntityRef},
    streets::{HouseMatches, InterpolationRow, NumberTarget, RangeSource, StreetIndex, StreetWay},
};
use std::{cell::OnceCell, sync::Arc};

#[cfg(test)]
thread_local! { static EMPTY_WAY_RANKINGS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

struct IdUnion<'a> {
    lists: crate::index::PostingUnion<'a>,
    ranges: Vec<Range<u32>>,
    size: u64,
    spatial: Option<SpatialSeek<'a>>,
}

struct SpatialSeek<'a> {
    blocks: &'a SpatialBlocks,
    areas: Vec<Arc<FuzzyAreas>>,
    accepted: bool,
    end: u32,
}

impl SpatialSeek<'_> {
    // The intersection seeks again before emitting an id. An entire disjoint
    // block can advance its driver even when the next block also misses.
    fn seek(&mut self, target: u32) -> Option<u32> {
        if target >= self.end {
            (self.accepted, self.end) =
                self.blocks.range_at(target, |b| self.areas.iter().any(|area| area.intersects(b)))?;
        }
        Some(if self.accepted { target } else { self.end })
    }
}

impl<'a> IdUnion<'a> {
    fn new(
        lists: Vec<PostingCursor<'a>>,
        ranges: Vec<Range<u32>>,
        cache: Option<&'a crate::index::UnionCache>,
    ) -> Self {
        let size = lists.iter().map(|p| u64::from(p.list().df)).sum::<u64>()
            + ranges.iter().map(|r| u64::from(r.end - r.start)).sum::<u64>();
        let lists = match cache {
            Some(cache) => crate::index::PostingUnion::with_cache(lists, cache),
            None => crate::index::PostingUnion::new(lists),
        };
        Self { lists, ranges, size, spatial: None }
    }

    fn seek(&mut self, target: u32) -> Option<u32> {
        let mut next = self.ranges.get(self.ranges.partition_point(|r| r.end <= target)).map(|r| r.start.max(target));
        if next == Some(target) {
            return next;
        }
        if let Some(id) = self.lists.seek(target) {
            next = Some(next.map_or(id, |n| n.min(id)));
        }
        if next != Some(target) {
            if let Some(hint) = self.spatial.as_mut().and_then(|s| s.seek(target)) {
                return Some(next.map_or(hint, |n| n.min(hint)));
            }
        }
        next
    }
}

impl<'a> Vectors<'a, '_, '_> {
    fn housenumber(&self, r: &mut SearchResult<'a>) {
        if r.rank_address != POI_SEARCH_RANK {
            return;
        }
        let Some(e) = r.target.entity() else { return };
        let (_, records) = self.engine.full.as_ref().unwrap();
        r.housenumber = records.display_number(NumberTarget::Entity(e)).or_else(|| {
            let tags = self.engine.records.poi_address(e)?;
            ["addr:housenumber", "addr:conscriptionnumber", "addr:streetnumber"]
                .iter()
                .find_map(|k| tags.get(k).map(|n| n.to_owned().into()))
        });
    }

    fn name_has(&self, id: u32, term: TermId) -> bool {
        let mut cursors = self.cursors.borrow_mut();
        self.by_term[term.0 as usize].iter().any(|&i| cursors[i].advance_to(id) == Some(id))
    }

    fn address_lists<'m>(&'m self, term: TermId, m: &'m Members<'a>) -> impl Iterator<Item = PostingList<'a>> + 'm {
        let filed = self
            .plan
            .partial_matches
            .get(&term)
            .into_iter()
            .flatten()
            .map(|member| member.term)
            .filter(move |&t| t != term && self.plan.terms[t.0 as usize].kind == TermKind::Word)
            .filter_map(|t| self.address_members(t).parent_word.map(|p| p.list()));
        m.direct.iter().chain(&m.parent_word).map(|p| p.list()).chain(filed)
    }

    fn address_union(&self, terms: &[TermId], blocks: &'a SpatialBlocks) -> IdUnion<'a> {
        let mut lists = Vec::new();
        let mut ranges = Vec::new();
        let mut areas = Vec::new();
        for &t in terms {
            let m = self.address_members(t);
            lists.extend(self.address_lists(t, &m).map(|p| p.cursor()));
            ranges.extend_from_slice(&m.geography.ranges);
            areas.extend(m.geography.covers());
        }
        if terms.len() > 1 {
            crate::index::areas::merge_ranges(&mut ranges);
        }
        let mut union = IdUnion::new(lists, ranges, self.engine.full.as_ref().map(|(f, _)| &f.unions));
        if !areas.is_empty() {
            union.spatial = Some(SpatialSeek { blocks, areas, accepted: false, end: 0 });
        }
        union
    }

    pub(super) fn candidate_ids(&self, data: &SearchData) -> impl Iterator<Item = u32> + use<'a> {
        let mut constraints = Vec::new();
        let name_indices = |terms: &[TermId], driver: bool| {
            let mut indices = Vec::new();
            for &t in terms {
                if let Some(members) = self.plan.partial_matches.get(&t).filter(|_| !driver) {
                    for m in members {
                        indices.extend_from_slice(&self.by_term[m.term.0 as usize]);
                    }
                } else {
                    indices.extend_from_slice(&self.by_term[t.0 as usize]);
                }
            }
            indices.sort_unstable();
            indices.dedup();
            indices
        };
        let cache = self.engine.full.as_ref().map(|(f, _)| &f.unions);
        let name_union = |indices: &[usize]| {
            IdUnion::new(indices.iter().map(|&i| self.lists[i].cursor()).collect(), Vec::new(), cache)
        };
        let names = name_indices(&self.drivers(data).unwrap_or_default(), true);
        let mut size = names.iter().map(|&i| u64::from(self.lists[i].df)).sum::<u64>();
        let mut address_driver = None;
        for l in data.lookups.iter().filter(|l| l.field == Field::Address && l.kind != LookupKind::Any) {
            for &t in &l.terms {
                if size < u64::from(SKIP_EVERY) {
                    break;
                }
                let m = self.address_members(t);
                if !m.geography.has_nodes() {
                    let count = m.geography.ranges.iter().map(|r| u64::from(r.end - r.start)).sum::<u64>()
                        + self.address_lists(t, &m).map(|p| u64::from(p.df)).sum::<u64>();
                    if count < size {
                        address_driver = Some(t);
                        size = count;
                    }
                }
            }
        }
        let mut require_name = |terms: &[TermId]| {
            let indices = name_indices(terms, false);
            if address_driver.is_some() || indices != names {
                constraints.push(name_union(&indices));
            }
        };
        for l in data.lookups.iter().filter(|l| l.field == Field::Name) {
            if l.kind == LookupKind::Any {
                require_name(&l.terms);
            } else {
                for t in &l.terms {
                    require_name(std::slice::from_ref(t));
                }
            }
        }
        if size >= u64::from(SKIP_EVERY) {
            if let Some((full, _)) = self.engine.full.as_ref() {
                let blocks = if self.sub == Sub::Core { &full.addr.core_blocks } else { &full.addr.blocks };
                for l in data.lookups.iter().filter(|l| l.field == Field::Address) {
                    if l.kind == LookupKind::Any {
                        constraints.push(self.address_union(&l.terms, blocks));
                    } else {
                        for t in l.terms.iter().filter(|&&t| Some(t) != address_driver) {
                            constraints.push(self.address_union(std::slice::from_ref(t), blocks));
                        }
                    }
                }
            }
        }
        constraints.push(if let Some(t) = address_driver {
            let m = self.address_members(t);
            IdUnion::new(self.address_lists(t, &m).map(|p| p.cursor()).collect(), m.geography.ranges.clone(), cache)
        } else {
            name_union(&names)
        });
        // Only an exact posting or range establishes a candidate. A disjoint
        // geographic block can point to its end without matching that id.
        constraints.sort_by_key(|u| (u.spatial.is_some(), u.size));
        let mut driver = constraints.remove(0);
        let mut next = Some(0);
        std::iter::from_fn(move || {
            let mut target = next?;
            'seek: loop {
                let id = driver.seek(target)?;
                for u in &mut constraints {
                    let found = u.seek(id)?;
                    if found > id {
                        target = found;
                        continue 'seek;
                    }
                }
                next = id.checked_add(1);
                return Some(id);
            }
        })
        .fuse()
    }

    pub(super) fn full_has(
        &self,
        id: u32,
        field: Field,
        term: TermId,
        near: &impl Fn(geography::NodeSets) -> bool,
        way: Option<(&StreetWay, &[u32])>,
        name_matches: &impl Fn(TermKind, &str) -> bool,
    ) -> bool {
        let t = &self.plan.terms[term.0 as usize];
        if field != Field::Address && self.name_has(id, term) && name_matches(t.kind, &t.token) {
            return true;
        }
        if field == Field::Name {
            return false;
        }
        let mut m = self.address_members(term);
        #[cfg(test)]
        if way.is_some() && m.geography.ranges.is_empty() && !m.geography.has_nodes() {
            EMPTY_WAY_RANKINGS.with(|n| n.set(n.get() + 1));
        }
        if m.within_area(id) {
            if let Some((way, chain)) = way {
                let geo = self.engine.records.geo;
                if chain.iter().chain(&way.exceptions).any(|&s| m.geography.holds_part(geo, s)) {
                    return true;
                }
            } else {
                return true;
            }
        }
        // Only points and POIs have explicit address words and a filing parent.
        if way.is_none() && self.explicit_has(id, term, &mut m) {
            return true;
        }
        m.geography.has_nodes() && near(m.geography.node_sets())
    }

    fn prune_street_rankings(&self, rankings: &mut [plan::FieldRanking]) {
        for field in rankings.iter_mut().filter(|r| r.field == Field::Address) {
            // Only areas and visible place nodes can supply a street's address.
            // Keep untested alternatives lazy even when their postings are large.
            field.rankings.retain(|choice| choice.terms.iter().all(|&t| self.possible_street_address(t)));
        }
    }

    pub(super) fn resolved(
        &self,
        req: &SearchRequest,
        row: EntityRecord<'a>,
        target: Target,
        kind: ResultKind,
        accuracy: f64,
    ) -> SearchResult<'a> {
        let importance = self.plan.near.filter(|_| !self.plan.reverse).map_or_else(
            || rank::biased_importance(row.importance, row.point, req.bias.filter(|_| req.mode == MatchMode::Photon)),
            |n| -(row.point.0 - n.lat).hypot(row.point.1 - n.lon),
        );
        SearchResult {
            target,
            kind,
            name: output::name(req, &row),
            unlocalized_name: output::unlocalized_name(req, &row),
            point: row.point,
            category: row.category,
            country_code: row.country_code,
            rank_address: row.rank_address,
            rank_search: row.rank_search,
            bbox: row.bbox,
            osm: row.osm,
            importance,
            accuracy,
            ranking: accuracy - importance,
            housenumber: None,
        }
    }
}

fn kind(e: EntityRef) -> ResultKind {
    match e.kind() {
        EntityKind::Place => ResultKind::Place,
        EntityKind::Area => ResultKind::Area,
        EntityKind::Poi => ResultKind::Poi,
        EntityKind::Address => ResultKind::NamedAddress,
        EntityKind::PostalArea | EntityKind::Postcode => ResultKind::Postcode,
        EntityKind::Street => ResultKind::Street,
    }
}

fn allowed(req: &SearchRequest, data: &SearchData, r: &SearchResult, numbered: bool) -> bool {
    req.layers.as_ref().is_none_or(|l| {
        l.contains(&layer(r.rank_address, &r.category.class)) || numbered && l.contains(&Layer::Address)
    }) && (req.categories.is_empty() || req.categories.iter().any(|c| *c == r.category))
        && (data.qualifiers.0.is_empty() || data.qualifiers.0.iter().any(|(c, _)| *c == r.category))
}

#[derive(Clone, Copy)]
pub(super) struct Reading<'a> {
    pub req: &'a SearchRequest,
    pub data: &'a SearchData,
    pub penalty: f64,
    pub expected: u64,
    pub context: bool,
    pub country_found: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Source {
    Point,
    OsmLine,
    Tiger,
    Parent,
}

pub(super) fn search<'a>(
    core: &Vectors<'a, '_, '_>,
    addr: &Vectors<'a, '_, '_>,
    reading: Reading,
) -> Vec<SearchResult<'a>> {
    let Reading { req, data, penalty, country_found, .. } = reading;
    let house = !data.housenumbers.0.is_empty();
    if !house
        && data.postcodes.0.is_empty()
        && !data
            .lookups
            .iter()
            .any(|l| l.terms.iter().any(|t| addr.plan.terms[t.0 as usize].kind == TermKind::HouseNumber))
        && addr.drivers(data).into_iter().flatten().all(|t| addr.postings(t).all(|p| p.df == 0))
    {
        let mut hits = core.places(req, penalty, data, country_found, |_, _| {});
        for hit in &mut hits {
            core.housenumber(hit);
        }
        return hits;
    }
    let allow_ranges = req.categories.is_empty()
        && (data.qualifiers.0.is_empty()
            || data.qualifiers.0.iter().any(|(c, _)| c.class == "place" && c.typ == "house"));
    let number_keys = OnceCell::new();
    let numbers = |&street: &EntityRef| {
        let (full, records) = addr.engine.full.as_ref().unwrap();
        let mut by_way = BTreeMap::<u32, Vec<HouseMatches>>::new();
        let eligible = |target| {
            data.qualifiers.0.is_empty()
                || point_record(&core.engine.records, records, target)
                    .is_some_and(|r| data.qualifiers.0.iter().any(|(q, _)| *q == r.category))
        };
        let keys = number_keys.get_or_init(|| {
            data.housenumbers.0.iter().map(|(n, _)| full.addr.house_number(n, allow_ranges)).collect::<Vec<_>>()
        });
        for &number in keys {
            for (w, found) in full.addr.house_matches_where(street, number, eligible) {
                by_way.entry(w).or_default().push(found);
            }
        }
        by_way
    };
    let floor = (data.name_prefix.is_none()
        && req.bias.is_none()
        && core.plan.near.is_none()
        && req.viewbox.is_none()
        && data.postcodes.0.is_empty())
    .then(|| {
        penalty
            + data
                .rankings
                .iter()
                .map(|r| r.rankings.iter().fold(r.default, |p, choice| p.min(choice.penalty)))
                .sum::<f64>()
    });
    let mut groups = HashMap::new();
    let mut at_floor = 0;
    let mut candidates = parents(core, addr, reading, |target, accuracy, valid| {
        if Some(accuracy) != floor {
            return false;
        }
        if house {
            let Target::Way { street, way } = target else { return false };
            let group = groups.entry(street).or_insert_with_key(&numbers);
            if !group.get(&way).is_some_and(|rows| rows.iter().any(|m| matches!(m, HouseMatches::Points(_)))) {
                return false;
            }
        } else if !valid() {
            return false;
        }
        // With the minimum accuracy (and first house source), a later parent
        // cannot outrank a verified result already visited in importance order.
        at_floor += 1;
        at_floor == req.fetch_limit()
    });
    if house {
        candidates.sort_by(|a, b| a.accuracy.total_cmp(&b.accuracy).then(b.importance.total_cmp(&a.importance)));
    }
    let mut confirmed_points = 0;
    let mut batches = Vec::new();
    for mut parent in candidates {
        let mut matches = Vec::new();
        if house {
            if let Target::Way { street, way } = parent.target {
                let group = groups.entry(street).or_insert_with_key(&numbers);
                matches = group.remove(&way).unwrap_or_default();
            }
            if let Some(hit) = parent.record.as_mut().filter(|r| r.rank_address == POI_SEARCH_RANK) {
                let v = if parent.target.entity().is_some_and(|e| e.kind() == EntityKind::Poi) { core } else { addr };
                if !own_number(v, parent.id, hit, data) {
                    continue;
                }
                hit.kind = ResultKind::House;
            }
        }
        let source = matches.iter().map(source).min().unwrap_or(Source::Parent);
        let score = if house {
            parent.accuracy + if source == Source::Parent { MISSING_NUMBER_PENALTY } else { 0. }
        } else {
            parent.accuracy - parent.importance
        };
        batches.push((score, source, parent, matches));
        if source == Source::Point {
            confirmed_points += 1;
            // No remaining parent can precede these points at the outer LIMIT.
            if confirmed_points == req.fetch_limit() {
                break;
            }
        }
    }
    batches.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(b.2.importance.total_cmp(&a.2.importance)));
    let mut out = Vec::new();
    let mut taken = 0;
    for (_, best, parent, matches) in batches {
        let Some(mut parent) = parent.resolve(addr, req) else { continue };
        taken += 1;
        for m in matches.into_iter().filter(|m| source(m) == best) {
            children(addr, reading, &parent, m, &mut out);
        }
        if house && parent.rank_address < POI_SEARCH_RANK {
            parent.accuracy += MISSING_NUMBER_PENALTY;
            parent.ranking += MISSING_NUMBER_PENALTY;
        }
        if allowed(req, data, &parent, parent.housenumber.is_some()) {
            out.push(parent);
        }
        if taken == req.fetch_limit() {
            break;
        }
    }
    out
}

fn source(m: &HouseMatches) -> Source {
    match m {
        HouseMatches::Points(_) => Source::Point,
        HouseMatches::Ranges { rows, .. } if rows[0].source == RangeSource::Osm => Source::OsmLine,
        HouseMatches::Ranges { .. } => Source::Tiger,
    }
}

fn own_number(v: &Vectors, id: u32, parent: &SearchResult, data: &SearchData) -> bool {
    data.housenumbers.0.iter().any(|(number, _)| {
        parent.housenumber.as_deref().is_some_and(|raw| {
            raw.split([';', ',']).any(|n| {
                crate::text::housenumber::canonical(n).is_some_and(|n| {
                    crate::text::housenumber::variants(&n)
                        .iter()
                        .any(|s| s == number || s.split_whitespace().any(|w| w == number))
                })
            })
        }) || v.plan.terms.iter().enumerate().any(|(i, t)| {
            t.kind == TermKind::HouseNumber && t.lookup_word == *number && v.name_has(id, TermId(i as u32))
        })
    })
}

fn point_record<'a>(core: &'a CoreRecords, records: &'a AddrRecords, target: NumberTarget) -> Option<EntityRecord<'a>> {
    match target {
        NumberTarget::Entity(e) if e.kind() == EntityKind::Poi => core.read(e),
        NumberTarget::Entity(e) => records.read(e),
        NumberTarget::Address(i) => records.address(i),
    }
}

fn children<'a>(
    v: &Vectors<'a, '_, '_>,
    reading: Reading,
    parent: &SearchResult,
    m: HouseMatches<'a>,
    out: &mut Vec<SearchResult<'a>>,
) {
    let Target::Way { street, way } = parent.target else { return };
    let (_, records) = v.engine.full.as_ref().unwrap();
    let Reading { req, data, .. } = reading;
    match m {
        HouseMatches::Points(rows) => {
            for n in rows {
                let Some(row) = point_record(&v.engine.records, records, n.target) else { continue };
                let mut hit =
                    v.resolved(req, row, Target::house(street, &n), ResultKind::House, parent.accuracy + n.penalty());
                hit.housenumber = Some(records.display_number(n.target).unwrap_or(n.number));
                if allowed(req, data, &hit, true) {
                    out.push(hit);
                }
            }
        }
        HouseMatches::Ranges { number, rows } => {
            for r in rows {
                let tiger = r.source == RangeSource::Tiger;
                let Some(row) = range_record(v.engine.records.geo, records, r, number, parent.country_code, parent.osm)
                else {
                    continue;
                };
                let mut hit = v.resolved(
                    req,
                    row,
                    Target::Interpolated { street, way, interpolation: r.interpolation, number },
                    if tiger { ResultKind::Tiger } else { ResultKind::Interpolation },
                    parent.accuracy,
                );
                hit.housenumber = Some(number.to_string().into());
                if allowed(req, data, &hit, true) {
                    out.push(hit);
                }
            }
        }
    }
}

/// The record of number `number` of range `r` on a street way of `country` whose OSM object is
/// `way_osm`: a TIGER number is a house of the street's object, an OSM line's one of the line's.
pub(super) fn range_record<'a>(
    geo: &query_server::Index,
    records: &AddrRecords,
    r: InterpolationRow,
    number: u32,
    country: Option<[u8; 2]>,
    way_osm: Option<crate::index::entities::OsmRef>,
) -> Option<EntityRecord<'a>> {
    Some(EntityRecord {
        point: r.position(geo, number)?,
        country_code: country,
        bbox: None,
        tags: None,
        name: "".into(),
        rank_address: POI_SEARCH_RANK,
        rank_search: POI_SEARCH_RANK,
        osm: if r.source == RangeSource::Tiger { way_osm } else { records.interpolation_osm(r) },
        importance: f64::from(crate::model::default_importance_units(POI_SEARCH_RANK)) * IMP_UNIT,
        category: crate::index::entities::Category { class: "place".into(), typ: "house".into() },
    })
}

#[cfg(test)]
thread_local! { static COVER_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { static COVER_TESTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

struct LatitudeBand {
    first_lat: f64,
    last_lat: f64,
    east: f64,
    max_width: f64,
}

pub(super) struct FuzzyAreas {
    bands: Vec<LatitudeBand>,
    bounds: Vec<BBox>,
}

impl FuzzyAreas {
    pub(super) fn storage(nodes: usize) -> usize {
        nodes * size_of::<BBox>() + nodes.div_ceil(PLACE_ENVELOPES_PER_BAND) * size_of::<LatitudeBand>()
    }

    pub(super) fn new(nodes: &[PlaceNode]) -> Self {
        #[cfg(test)]
        COVER_BUILDS.with(|n| n.set(n.get() + 1));
        let mut bands = Vec::with_capacity(nodes.len().div_ceil(PLACE_ENVELOPES_PER_BAND));
        let mut bounds = Vec::with_capacity(nodes.len());
        for group in nodes.chunks(PLACE_ENVELOPES_PER_BAND) {
            let first = bounds.len();
            let mut east = f64::NEG_INFINITY;
            let mut max_width = 0f64;
            for n in group {
                let (lat, lon) = (f64::from(n.lat), f64::from(n.lng));
                let half = query_server::place_fuzzy_half_side_m(n.place_type as usize);
                let dy = (half / query_server::METRES_PER_DEGREE).next_up();
                let dx = (dy / lat.to_radians().cos().abs()).next_up();
                let b = BBox {
                    min_lat: (lat - dy).next_down(),
                    max_lat: (lat + dy).next_up(),
                    min_lon: (lon - dx).next_down(),
                    max_lon: (lon + dx).next_up(),
                };
                east = east.max(b.max_lon);
                max_width = max_width.max((b.max_lon - b.min_lon).next_up());
                bounds.push(b);
            }
            bounds[first..].sort_unstable_by(|a, b| a.min_lon.total_cmp(&b.min_lon));
            bands.push(LatitudeBand {
                first_lat: group[0].lat.into(),
                last_lat: group.last().unwrap().lat.into(),
                east,
                max_width,
            });
        }
        Self { bands, bounds }
    }

    fn intersects(&self, b: BBox) -> bool {
        let reach = query_server::MAX_PLACE_FUZZY_HALF_SIDE_M / query_server::METRES_PER_DEGREE;
        let start = self.bands.partition_point(|band| band.last_lat < (b.min_lat - reach).next_down());
        let north = (b.max_lat + reach).next_up();
        for (i, band) in self.bands.iter().enumerate().skip(start).take_while(|(_, band)| band.first_lat <= north) {
            if band.east < b.min_lon {
                continue;
            }
            let first = i * PLACE_ENVELOPES_PER_BAND;
            let rows = &self.bounds[first..self.bounds.len().min(first + PLACE_ENVELOPES_PER_BAND)];
            let west = (b.min_lon - band.max_width).next_down();
            let from = rows.partition_point(|n| n.min_lon < west);
            if rows[from..].iter().take_while(|n| n.min_lon <= b.max_lon).any(|n| {
                #[cfg(test)]
                COVER_TESTS.with(|c| c.set(c.get() + 1));
                n.max_lon >= b.min_lon && n.max_lat >= b.min_lat && n.min_lat <= b.max_lat
            }) {
                return true;
            }
        }
        false
    }
}

fn node_near_box(nodes: &[PlaceNode], b: BBox, rank: u8) -> bool {
    if !(b.min_lat <= b.max_lat && b.min_lon <= b.max_lon) {
        return !nodes.is_empty();
    }
    let reach = query_server::MAX_PLACE_FUZZY_HALF_SIDE_M / query_server::METRES_PER_DEGREE;
    let south = nodes.partition_point(|n| f64::from(n.lat) < b.min_lat - reach);
    let north = nodes.partition_point(|n| f64::from(n.lat) <= b.max_lat + reach);
    nodes[south..north].iter().any(|n| {
        let closest = PlaceFeature::Point(
            f64::from(n.lat).clamp(b.min_lat, b.max_lat),
            f64::from(n.lng).clamp(b.min_lon, b.max_lon),
        );
        n.rank_address < rank && query_server::place_node_covering(n, closest).is_some()
    })
}

impl Reading<'_> {
    fn allows_rank_and_country(&self, address: u8, search: u8, country: Option<[u8; 2]>) -> bool {
        let house = !self.data.housenumbers.0.is_empty();
        if house {
            let last = if self.context { POI_SEARCH_RANK } else { MINOR_STREET_RANK };
            if !(ADDRESS_PARENT_MIN_RANK..=last).contains(&address) {
                return false;
            }
        } else if self.country_found
            && (address.max(search) <= COUNTRY_ADDRESS_RANK || address.min(search) > MAX_ADDRESS_RANK)
        {
            return false;
        }
        self.data.countries.0.is_empty()
            || (house || address != COUNTRY_ADDRESS_RANK)
                && country.is_some_and(|cc| self.data.countries.penalty_of(&cc).is_some())
    }
}

struct Parent<'a> {
    id: u32,
    target: Target,
    country: Option<[u8; 2]>,
    accuracy: f64,
    importance: f64,
    record: Option<SearchResult<'a>>,
}

impl<'a> Parent<'a> {
    fn resolve(self, addr: &Vectors<'a, '_, '_>, req: &SearchRequest) -> Option<SearchResult<'a>> {
        if let Some(hit) = self.record {
            return Some(hit);
        }
        let (_, records) = addr.engine.full.as_ref()?;
        if let Target::Entity(e) = self.target {
            let row = addr.engine.records.read_in_chain(e, addr.engine.core.chains.outer_slot(self.id))?;
            let mut hit = addr.resolved(req, row, self.target, kind(e), self.accuracy);
            addr.housenumber(&mut hit);
            return Some(hit);
        }
        let row = records.way_with_country(self.target.way()?, self.country)?;
        Some(addr.resolved(req, row, self.target, ResultKind::Street, self.accuracy))
    }
}

struct WayGroup {
    chain: Vec<u32>,
    country: Option<[u8; 2]>,
    name_cost: OnceCell<Option<f64>>,
}

enum CandidateRow<'a> {
    Place(PlaceScore),
    RankedWay(u32),
    Entity { rank_address: u8, rank_search: u8 },
    Way(StreetWay<'a>, std::rc::Rc<WayGroup>),
}

struct ParentWalk<'a> {
    id: u32,
    entity: EntityRef,
    raw: f64,
    upper: f64,
    row: CandidateRow<'a>,
}

type Tie = (Sub, u32, u32);

enum Step<'a> {
    Parent(ParentWalk<'a>),
    Block(Vec<u32>),
}
struct Pending<'a> {
    upper: f64,
    tie: Tie,
    step: Step<'a>,
}
impl Eq for Pending<'_> {}
impl PartialEq for Pending<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl PartialOrd for Pending<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Pending<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.upper.total_cmp(&other.upper).then(other.tie.cmp(&self.tie))
    }
}
impl<'a> Pending<'a> {
    fn parent(sub: Sub, parent: ParentWalk<'a>) -> Self {
        let way = match &parent.row {
            CandidateRow::Way(w, _) => w.way,
            CandidateRow::RankedWay(w) => *w,
            _ => 0,
        };
        Self { upper: parent.upper, tie: (sub, parent.id, way), step: Step::Parent(parent) }
    }
}

fn expand_parent<'a>(
    v: &Vectors<'a, '_, '_>,
    entities: &mut EntityCursor,
    id: u32,
    reading: Reading,
    need_chain: bool,
    upper: &impl Fn(f64, Option<BBox>) -> f64,
    mut emit: impl FnMut(ParentWalk<'a>),
) {
    let (full, records) = v.engine.full.as_ref().unwrap();
    let house = !reading.data.housenumbers.0.is_empty();
    let context = reading.context;
    let Some(e) = entities.get(id) else { return };
    match e.kind() {
        EntityKind::Postcode | EntityKind::PostalArea => {}
        EntityKind::Street => {
            // A group or posting block can span a place node while a sibling way misses it entirely.
            let mut required = Vec::new();
            for &t in reading
                .data
                .lookups
                .iter()
                .filter(|l| l.field == Field::Address && l.kind != LookupKind::Any)
                .flat_map(|l| &l.terms)
            {
                let Some(m) = v.address[t.0 as usize].get() else { continue };
                let m = m.borrow();
                if m.within_area(id) {
                    continue;
                }
                if !m.geography.has_nodes() {
                    return;
                }
                if let Some(covers) = m.geography.built_covers() {
                    required.push(covers);
                }
            }
            let chain = if need_chain { full.addr.chains.of_entity(id).unwrap_or_default() } else { Vec::new() };
            let country =
                v.engine.records.chain_country(chain.first().copied()).map(|cc| cc.map(|c| c.to_ascii_lowercase()));
            let group = std::rc::Rc::new(WayGroup { chain, country, name_cost: OnceCell::new() });
            for w in full.addr.ways(e) {
                if w.bbox.min_lat <= w.bbox.max_lat
                    && w.bbox.min_lon <= w.bbox.max_lon
                    && required.iter().any(|covers| !covers.iter().any(|cover| cover.intersects(w.bbox)))
                {
                    continue;
                }
                let raw = records.way_importance(w.way, w.rank_search);
                emit(ParentWalk {
                    id,
                    entity: e,
                    raw,
                    upper: upper(raw, Some(w.bbox)),
                    row: CandidateRow::Way(w, group.clone()),
                });
            }
        }
        EntityKind::Address if house && !context => {}
        _ => {
            let (raw, rank_address, rank_search) = if v.sub == Sub::Core {
                let Some(candidate) = v.engine.records.candidate(e, full.core.chains.outer_slot(id)) else {
                    return;
                };
                if house && !context && e.kind() == EntityKind::Poi && candidate.rank_address > MINOR_STREET_RANK {
                    return;
                }
                (f64::from(candidate.importance) * IMP_UNIT, candidate.rank_address, candidate.rank_search)
            } else {
                (records.address_importance(e.record()), POI_SEARCH_RANK, POI_SEARCH_RANK)
            };
            emit(ParentWalk {
                id,
                entity: e,
                raw,
                upper: upper(raw, None),
                row: CandidateRow::Entity { rank_address, rank_search },
            });
        }
    }
}

fn ranked_streets(v: &Vectors, reading: Reading, name_only: bool) -> Option<Vec<crate::index::streets::RankedWay>> {
    let Reading { req, data, context, .. } = reading;
    if data.housenumbers.0.is_empty()
        || context
        || !name_only
        || !data.postcodes.0.is_empty()
        || !req.countries.is_empty()
        || !data.countries.0.is_empty()
        || req.viewbox.is_some()
        || req.bias.is_some()
        || v.plan.near.is_some()
    {
        return None;
    }
    let [lookup] = &data.lookups[..] else { return None };
    let [t] = &lookup.terms[..] else { return None };
    let term = &v.plan.terms[t.0 as usize];
    if term.kind != TermKind::Partial || v.plan.partial_matches.contains_key(t) {
        return None;
    }
    v.engine.full.as_ref()?.0.addr.ranked_ways(&term.token)
}

pub(super) fn street_bases<'a>(addr: &Vectors<'a, '_, '_>, reading: Reading) -> Vec<SearchResult<'a>> {
    if reading.req.layers.as_ref().is_some_and(|l| !l.contains(&Layer::Address)) || reading.data.lookups.is_empty() {
        return Vec::new();
    }
    let (full, _) = addr.engine.full.as_ref().unwrap();
    let codes = postcode::Codes::new(addr, reading.data);
    let mut rows = full.addr.entities.cursor();
    let groups: Vec<_> = addr
        .candidate_ids(reading.data)
        .filter_map(|id| Some((id, rows.get(id).filter(|e| e.kind() == EntityKind::Street)?)))
        .collect();
    let mut found = Vec::new();
    // Nominatim fills this LIMIT in importance order. Without a wiki value a
    // way scores its rank's default plus at most 1e-4 of raster, so every
    // ordinary road comes before any minor way. Within a rank, ids decide.
    for rank in [STREET_RANK, MINOR_STREET_RANK] {
        for &(id, entity) in &groups {
            let ways = full.addr.ways(entity);
            if !ways.iter().any(|w| w.rank_search == rank) {
                continue;
            }
            let chain = full.addr.chains.of_entity(id).unwrap_or_default();
            let country = addr.engine.records.chain_country(chain.first().copied());
            for way in ways.iter().filter(|w| w.rank_search == rank) {
                if let Some(hit) = street_base(addr, reading, &codes, (id, entity), way, &chain, country) {
                    found.push(hit);
                    if found.len() == ADDRESS_CANDIDATES {
                        return found;
                    }
                }
            }
        }
    }
    found
}

fn street_base<'a>(
    v: &Vectors<'a, '_, '_>,
    reading: Reading,
    codes: &postcode::Codes,
    (id, entity): (u32, EntityRef),
    way: &StreetWay,
    chain: &[u32],
    country: Option<[u8; 2]>,
) -> Option<SearchResult<'a>> {
    let Reading { req, data, penalty, .. } = reading;
    let (full, records) = v.engine.full.as_ref()?;
    let row = records.way_with_country(way.way, country)?;
    if !reading.allows_rank_and_country(way.rank_search, way.rank_search, row.country_code)
        || !req.countries.is_empty() && !row.country_code.is_some_and(|cc| req.countries.contains(&cc))
    {
        return None;
    }
    let near = |sets: geography::NodeSets| {
        sets.iter().any(|nodes| node_near_box(nodes, way.bbox, way.rank_search))
            && v.near_node(sets, row.point, way.rank_search, || row.country_code)
    };
    let matches = |k, t: &str| full.addr.way_has_group_word(entity, way.way, k, t);
    let has = |field, t| v.full_has(id, field, t, &near, Some((way, chain)), &matches);
    let cost = v.cost_by(data, &data.rankings, true, &has, &|_, _, _, _| None)?;
    let spatial = v.filter_location(req, || Some(row.point))?;
    let target = Target::Way { street: entity, way: way.way };
    let pc = if data.postcodes.0.is_empty() { 0. } else { codes.cost(&v.engine.records, &row, target, reading)? };
    let hit = v.resolved(req, row, target, ResultKind::Street, penalty + cost + spatial + pc);
    allowed(req, data, &hit, false).then_some(hit)
}

fn parents<'a>(
    core: &Vectors<'a, '_, '_>,
    addr: &Vectors<'a, '_, '_>,
    reading: Reading,
    mut outer_limit: impl FnMut(Target, f64, &dyn Fn() -> bool) -> bool,
) -> Vec<Parent<'a>> {
    let Reading { req, data, penalty, .. } = reading;
    let (full, records) = addr.engine.full.as_ref().unwrap();
    let house = !data.housenumbers.0.is_empty();
    let cap = if house {
        ADDRESS_CANDIDATES
    } else if data.qualifiers.0.is_empty() {
        PLACE_CANDIDATES
    } else {
        QUALIFIED_CANDIDATES
    };
    let codes = postcode::Codes::new(addr, data);
    let bias = req.bias.filter(|b| req.mode == MatchMode::Photon && b.zoom >= BIAS_MIN_ZOOM);
    let upper = |raw, bbox: Option<BBox>| {
        if let Some(b) = bias {
            if core.plan.near.is_some() {
                return 0.;
            }
            bbox.map_or_else(
                || rank::biased_importance(raw, (b.lat, b.lon), Some(b)),
                |bb| rank::box_importance(raw, b, bb),
            )
        } else {
            raw
        }
    };
    let name_only =
        data.lookups.iter().all(|l| l.field == Field::Name) && data.rankings.iter().all(|r| r.field == Field::Name);
    let need_chain =
        !name_only || !req.countries.is_empty() || !data.countries.0.is_empty() || !data.postcodes.0.is_empty();
    let mut walk = Vec::new();
    let mut core_rows = full.core.entities.cursor();
    let mut addr_rows = full.addr.entities.cursor();
    for (v, rows) in [(core, &mut core_rows), (addr, &mut addr_rows)] {
        if v.sub == Sub::Core
            && !house
            && data.postcodes.0.is_empty()
            && !data
                .lookups
                .iter()
                .flat_map(|l| &l.terms)
                .any(|t| v.plan.terms[t.0 as usize].kind == TermKind::HouseNumber)
            && !(req.bias.is_some() && core.plan.near.is_some())
        {
            for score in v.place_scores(req, penalty, data, reading.country_found, true) {
                if let Some(entity) = rows.get(score.id) {
                    walk.push(Pending::parent(
                        Sub::Core,
                        ParentWalk {
                            id: score.id,
                            entity,
                            raw: score.walk_importance,
                            upper: score.walk_importance,
                            row: CandidateRow::Place(score),
                        },
                    ));
                }
            }
            continue;
        }
        if v.sub == Sub::Addr {
            if let Some(rows) = ranked_streets(v, reading, name_only) {
                for r in rows {
                    let raw = f64::from(r.importance) * IMP_UNIT;
                    walk.push(Pending::parent(
                        Sub::Addr,
                        ParentWalk { id: r.id, entity: r.group, raw, upper: raw, row: CandidateRow::RankedWay(r.way) },
                    ));
                }
                continue;
            }
        }
        let broad = v.sub == Sub::Addr
            && v.drivers(data).into_iter().flatten().flat_map(|t| v.postings(t)).map(|p| u64::from(p.df)).sum::<u64>()
                >= u64::from(TOPK_MIN_DF);
        if broad {
            let mut ids = Vec::new();
            let mut block = None;
            let mut queue_block = |ids: Vec<u32>| {
                let id = ids[0];
                let (bbox, units) = full.addr.blocks.upper(id);
                if bbox.min_lat <= bbox.max_lat {
                    walk.push(Pending {
                        upper: upper(f64::from(units) * IMP_UNIT, Some(bbox)),
                        tie: (Sub::Addr, id, 0),
                        step: Step::Block(ids),
                    });
                }
            };
            for id in v.candidate_ids(data) {
                let next = id / SPATIAL_BLOCK_ROWS;
                if block.is_some_and(|prior| prior != next) {
                    queue_block(std::mem::take(&mut ids));
                }
                ids.push(id);
                block = Some(next);
            }
            if !ids.is_empty() {
                queue_block(ids);
            }
        } else {
            for id in v.candidate_ids(data) {
                expand_parent(v, rows, id, reading, need_chain, &upper, |parent| {
                    walk.push(Pending::parent(v.sub, parent))
                });
            }
        }
    }
    let mut walk = std::collections::BinaryHeap::from(walk);
    let mut found = Vec::new();
    let mut best = std::collections::BinaryHeap::new();
    let share_address_rankings = data.rankings.iter().any(|r| r.field == Field::Address && r.rankings.len() > 1);
    let mut street_rankings = None;
    let mut known_empty_terms = 0;
    let compare_bound = !(req.mode == MatchMode::Photon && req.bias.is_some() && core.plan.near.is_some());
    while let Some(Pending { upper: ceiling, tie: sequence, step }) = walk.pop() {
        let bound = (ceiling.to_bits(), std::cmp::Reverse(sequence));
        if compare_bound && best.len() == cap && best.peek().is_some_and(|&std::cmp::Reverse(worst)| bound <= worst) {
            break;
        }
        let candidate = match step {
            Step::Block(ids) => {
                for id in ids {
                    expand_parent(addr, &mut addr_rows, id, reading, need_chain, &upper, |p| {
                        walk.push(Pending::parent(Sub::Addr, p))
                    });
                }
                continue;
            }
            Step::Parent(p) => p,
        };
        let ParentWalk { id, entity, raw, row, .. } = candidate;
        #[cfg(test)]
        if house && entity.kind() == EntityKind::Street {
            HOUSE_PARENT_SCORES.with(|n| n.set(n.get() + 1));
        }
        #[cfg(test)]
        if !house && entity.kind() == EntityKind::Street {
            PLACE_WAY_SCORES.with(|n| n.set(n.get() + 1));
        }
        let target = match &row {
            CandidateRow::Entity { .. } | CandidateRow::Place(_) => Target::Entity(entity),
            CandidateRow::RankedWay(w) => Target::Way { street: entity, way: *w },
            CandidateRow::Way(w, _) => Target::Way { street: entity, way: w.way },
        };
        let v =
            if matches!(entity.kind(), EntityKind::Area | EntityKind::Place | EntityKind::Poi) { core } else { addr };
        if let CandidateRow::RankedWay(w) = row {
            let has = |_, t: TermId| {
                let term = &v.plan.terms[t.0 as usize];
                v.name_has(id, t) && full.addr.way_has_group_word(entity, w, term.kind, &term.token)
            };
            if let Some(cost) = v.cost_by(data, &data.rankings, true, &has, &|_, _, _, _| None) {
                found.push((
                    raw,
                    sequence,
                    Parent { id, target, country: None, accuracy: penalty + cost, importance: raw, record: None },
                ));
                if found.len() == cap || outer_limit(target, penalty + cost, &|| true) {
                    break;
                }
            }
            continue;
        }
        if let CandidateRow::Place(score) = row {
            found.push((
                raw,
                sequence,
                Parent {
                    id,
                    target,
                    country: None,
                    accuracy: score.accuracy,
                    importance: score.importance,
                    record: None,
                },
            ));
            if bias.is_none()
                && (found.len() == cap
                    || outer_limit(target, score.accuracy, &|| {
                        core.engine.records.read_in_chain(entity, full.core.chains.outer_slot(id)).is_some()
                    }))
            {
                break;
            }
            best.push(std::cmp::Reverse((raw.to_bits(), std::cmp::Reverse(sequence))));
            if best.len() > cap {
                best.pop();
            }
            continue;
        }
        let core_candidate = OnceCell::new();
        let projection = || {
            core_candidate
                .get_or_init(|| core.engine.records.candidate(entity, full.core.chains.outer_slot(id)))
                .as_ref()
        };
        let full_row = OnceCell::new();
        let row_record = || {
            full_row
                .get_or_init(|| match &row {
                    CandidateRow::Way(w, g) => records.way_with_country(w.way, g.country),
                    CandidateRow::Entity { .. } if v.sub == Sub::Core => {
                        v.engine.records.read_candidate(projection()?, true)
                    }
                    CandidateRow::Entity { .. } => {
                        let country = core.engine.records.chain_country(full.addr.chains.outer_slot(id));
                        records.address_with_country(entity.record(), country)
                    }
                    CandidateRow::Place(_) | CandidateRow::RankedWay(_) => unreachable!(),
                })
                .as_ref()
        };
        let way = match &row {
            CandidateRow::Way(w, g) => Some((w, g.as_ref())),
            _ => None,
        };
        let point = OnceCell::new();
        let position = || {
            *point.get_or_init(|| match &row {
                CandidateRow::Way(w, _) => records.way_point(w.way),
                CandidateRow::Entity { .. } if entity.kind() == EntityKind::Address => {
                    records.address_point(entity.record())
                }
                CandidateRow::Entity { .. } => projection()?.point(&core.engine.records),
                CandidateRow::Place(_) | CandidateRow::RankedWay(_) => unreachable!(),
            })
        };
        let needs_country = !req.countries.is_empty() || !data.countries.0.is_empty();
        let (ra, rs, country) = match &row {
            CandidateRow::Way(w, g) => (w.rank_search, w.rank_search, g.country),
            CandidateRow::Entity { rank_address, rank_search } => (*rank_address, *rank_search, None),
            CandidateRow::Place(_) | CandidateRow::RankedWay(_) => unreachable!(),
        };
        let country_code = || {
            country.or_else(|| {
                if v.sub == Sub::Core {
                    projection()?.country(&core.engine.records)
                } else {
                    row_record()?.country_code
                }
            })
        };
        let cc = if needs_country { country_code() } else { country };
        if !reading.allows_rank_and_country(ra, rs, cc)
            || !req.countries.is_empty() && !cc.is_some_and(|cc| req.countries.contains(&cc))
        {
            continue;
        }
        let near = |sets: geography::NodeSets| {
            if way.is_some_and(|(w, _)| !sets.iter().any(|nodes| node_near_box(nodes, w.bbox, rs))) {
                return false;
            }
            position().is_some_and(|p| v.near_node(sets, p, if ra == 0 { rs } else { ra }, || cc.or_else(country_code)))
        };
        let matches = |k, t: &str| way.is_none_or(|(w, _)| full.addr.way_has_group_word(entity, w.way, k, t));
        let has = |field, t| v.full_has(id, field, t, &near, way.map(|(w, g)| (w, g.chain.as_slice())), &matches);
        let rankings = way.and(street_rankings.as_deref()).unwrap_or(data.rankings.as_slice());
        let score = || v.cost_by(data, rankings, way.is_some(), &has, &|_, _, _, _| None);
        let cost = match way {
            Some((_, g)) if name_only && !full.addr.mixed_spellings(entity) => *g.name_cost.get_or_init(score),
            _ => score(),
        };
        if way.is_some() && share_address_rankings && known_empty_terms != v.empty_street_terms.get() {
            known_empty_terms = v.empty_street_terms.get();
            v.prune_street_rankings(street_rankings.get_or_insert_with(|| data.rankings.clone()));
        }
        let Some(cost) = cost else { continue };
        let Some(spatial) = v.filter_location(req, position) else { continue };
        let pc = if data.postcodes.0.is_empty() {
            0.
        } else {
            let Some(pc) = row_record().and_then(|r| codes.cost(&v.engine.records, r, target, reading)) else {
                continue;
            };
            pc
        };
        let accuracy = penalty + cost + spatial + pc;
        let need_result = way.is_none()
            || !house && (req.layers.is_some() || !req.categories.is_empty() || !data.qualifiers.0.is_empty());
        let record = if need_result || full_row.get().is_some() {
            let Some(r) = row_record() else { continue };
            let mut hit = v.resolved(req, r.clone(), target, kind(entity), accuracy);
            v.housenumber(&mut hit);
            if !house
                && hit.housenumber.is_some()
                && data
                    .lookups
                    .iter()
                    .filter(|l| l.field == Field::Name)
                    .flat_map(|l| &l.terms)
                    .any(|&t| v.plan.terms[t.0 as usize].kind == TermKind::HouseNumber && v.name_has(id, t))
            {
                hit.kind = ResultKind::House;
            }
            if !house && !allowed(req, data, &hit, hit.housenumber.is_some()) {
                continue;
            }
            Some(hit)
        } else {
            None
        };
        let importance = if let Some(r) = &record {
            r.importance
        } else if let Some(n) = core.plan.near {
            let Some((lat, lon)) = position() else { continue };
            -(lat - n.lat).hypot(lon - n.lon)
        } else if bias.is_some() {
            let Some(p) = position() else { continue };
            rank::biased_importance(raw, p, bias)
        } else {
            raw
        };
        let order = if req.mode == MatchMode::Photon && req.bias.is_some() { importance } else { raw };
        found.push((order, sequence, Parent { id, target, country: cc, accuracy, importance, record }));
        if bias.is_none()
            && compare_bound
            && (found.len() == cap || outer_limit(target, accuracy, &|| row_record().is_some()))
        {
            break;
        }
        if compare_bound {
            best.push(std::cmp::Reverse((order.to_bits(), std::cmp::Reverse(sequence))));
            if best.len() > cap {
                best.pop();
            }
        }
    }
    found.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    found.into_iter().take(cap).map(|(_, _, p)| p).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn streets_share_the_rejection_of_non_geographic_address_rankings() {
        use crate::{
            fixture::{Geo, TempDir},
            index::street_tests::filed_fixture,
        };
        use plan::{FieldLookup, FieldRanking, RankedTerms};
        let tmp = TempDir::new("street-address-rankings");
        let mut f = Geo::default();
        f.place_area("Harbor", 1, [0.01, 0.01, 0.5, 0.5]);
        let cove = f.place_area("Cove", 5, [0.10, 0.10, 0.13, 0.13]);
        let first = f.street("Lane", &[(0.11, 0.11), (0.12, 0.12)]);
        f.way_parent(first, cove);
        for _ in 1..16 {
            f.street("Lane", &[(0.41, 0.41), (0.42, 0.42)]);
        }
        for name in ["Lantern", "Lanterns"] {
            f.street(name, &[(0.21, 0.21), (0.22, 0.22)]);
        }
        let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 18], &[]);
        let set = tmp.0.join("data");
        let mut importance = [0; 18];
        importance[first as usize] = 500_000_000;
        std::fs::write(set.join("street_imp.host"), query_server::side_blocks::encode(&importance)).unwrap();
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let engine = CoreSearch::full(&full, &geo, &set).unwrap();
        let plan = SearchPlan {
            terms: ["lane", "cove", "lantern", "lanterns", "harbor"]
                .iter()
                .map(|w| full.exact(TermKind::Word, w).remove(0))
                .collect(),
            ..Default::default()
        };
        let req = SearchRequest::new("Lane, Harbor", Profile::Full);
        let data = SearchData {
            lookups: vec![FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![TermId(0)] }],
            rankings: vec![FieldRanking {
                field: Field::Address,
                default: 1.,
                rankings: (1..=4).map(|i| RankedTerms { terms: vec![TermId(i)], penalty: f64::from(i) / 8. }).collect(),
            }],
            ..Default::default()
        };
        EMPTY_WAY_RANKINGS.with(|n| n.set(0));
        let core = Vectors::new(&engine, &plan);
        let addr = Vectors::for_sub(&engine, &plan, Sub::Addr);
        let found = parents(
            &core,
            &addr,
            Reading { req: &req, data: &data, penalty: 0., expected: 16, context: true, country_found: false },
            |_, _, _| false,
        );
        assert_eq!(found.len(), 16);
        assert_eq!(found.iter().filter(|p| p.accuracy == 0.125).count(), 1);
        assert_eq!(found.iter().filter(|p| p.accuracy == 0.5).count(), 15);
        assert!(
            EMPTY_WAY_RANKINGS.with(|n| n.get()) <= 2,
            "{} empty street address probes",
            EMPTY_WAY_RANKINGS.with(|n| n.get())
        );

        let mut plan = plan;
        let widened = TermId(plan.terms.len() as u32);
        plan.terms.push(plan.terms[4].clone());
        plan.partial_matches.insert(
            widened,
            (2..=4).map(|i| crate::query::lookup::Token { term: TermId(i), penalty: f64::from(i) / 8. }).collect(),
        );
        let mut data = data;
        data.rankings.clear();
        data.lookups.push(FieldLookup { field: Field::Address, terms: vec![widened], kind: LookupKind::Restrict });
        EMPTY_WAY_RANKINGS.with(|n| n.set(0));
        let found = parents(
            &Vectors::new(&engine, &plan),
            &Vectors::for_sub(&engine, &plan, Sub::Addr),
            Reading { req: &req, data: &data, penalty: 0., expected: 16, context: true, country_found: false },
            |_, _, _| false,
        );
        assert_eq!(found.len(), 16);
        assert!(found.iter().all(|p| p.accuracy == 0.5));
        assert!(
            EMPTY_WAY_RANKINGS.with(|n| n.get()) <= 2,
            "{} empty address lookup probes",
            EMPTY_WAY_RANKINGS.with(|n| n.get())
        );
    }

    #[test]
    fn an_empty_any_lookup_spends_its_round_without_reading_parent_rows() {
        use crate::fixture::{Geo, TempDir};
        use crate::index::{entities::ROW_LOOKUPS, street_tests::filed_fixture};
        let tmp = TempDir::new("empty-address-lookup");
        let mut f = Geo::default();
        f.street("Mill Road", &[(0., 0.), (0., 0.01)]);
        let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")]], &[]);
        let set = tmp.0.join("data");
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let engine = CoreSearch::full(&full, &geo, &set).unwrap();
        let data = SearchData {
            lookups: vec![
                plan::FieldLookup { field: Field::Name, kind: LookupKind::Any, terms: vec![TermId(0)] },
                plan::FieldLookup { field: Field::Address, kind: LookupKind::Any, terms: Vec::new() },
            ],
            ..Default::default()
        };
        let plan = SearchPlan {
            terms: full.exact(TermKind::Partial, "mill"),
            searches: vec![
                Search::Place { penalty: 0., expected_count: 1, has_address_terms: true, data: data.clone() },
                Search::Address { penalty: 0., expected_count: 1, has_address_terms: true, data },
            ],
            ..Default::default()
        };
        ROW_LOOKUPS.with(|n| n.set(0));
        let (rows, rounds, searches, _) = engine.execute(&SearchRequest::new("Mill", Profile::Full), &[plan], 0);
        assert!(rows.is_empty());
        assert_eq!((rounds, searches), (2, 2));
        assert_eq!(ROW_LOOKUPS.with(|n| n.get()), 0);
    }

    fn two_places_engine(tmp: &std::path::Path) -> (crate::index::FullIndex, query_server::Index) {
        use crate::{fixture::Geo, index::street_tests::filed_fixture};
        let mut f = Geo::default();
        f.place("Kinder", 1, 0.11, 0.11);
        f.place("Kender", 1, 0.51, 0.51);
        f.street("Quay Lane", &[(0.11, 0.11), (0.11, 0.111)]);
        let full = filed_fixture(tmp, f, &[&[("highway", "residential")][..]], &[]);
        let set = tmp.join("data");
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        (full, geo)
    }

    #[test]
    fn both_entity_spaces_and_later_readings_share_a_words_place_nodes() {
        let tmp = crate::fixture::TempDir::new("shared-places");
        let (full, geo) = two_places_engine(&tmp.0);
        let engine = CoreSearch::full(&full, &geo, &tmp.0.join("data")).unwrap();
        let plan = SearchPlan { terms: vec![full.exact(TermKind::Partial, "kinder").remove(0)], ..Default::default() };
        CONTEXT_NODE_READS.with(|n| n.set(0));
        for sub in [Sub::Core, Sub::Addr, Sub::Core] {
            let v = Vectors::for_sub(&engine, &plan, sub);
            assert_eq!(v.address_members(TermId(0)).geography.node_count(), 1);
        }
        assert_eq!(CONTEXT_NODE_READS.with(|n| n.get()), 1, "read the same posting again for another entity space");
    }

    #[test]
    fn a_spelling_union_reuses_the_place_nodes_of_each_spelling() {
        let tmp = crate::fixture::TempDir::new("union-places");
        let (full, geo) = two_places_engine(&tmp.0);
        let engine = CoreSearch::full(&full, &geo, &tmp.0.join("data")).unwrap();
        let mut plan = SearchPlan {
            terms: vec![
                full.exact(TermKind::Partial, "kinder").remove(0),
                full.exact(TermKind::Partial, "kender").remove(0),
            ],
            ..Default::default()
        };
        plan.partial_matches
            .insert(TermId(0), (0..2).map(|t| crate::query::lookup::Token { term: TermId(t), penalty: 0. }).collect());
        CONTEXT_NODE_READS.with(|n| n.set(0));
        let v = Vectors::for_sub(&engine, &plan, Sub::Core);
        assert_eq!(v.address_members(TermId(0)).geography.node_count(), 2);
        assert_eq!(v.address_members(TermId(1)).geography.node_count(), 1);
        assert_eq!(CONTEXT_NODE_READS.with(|n| n.get()), 2, "read a spelling's posting again outside its union");
    }

    #[test]
    fn a_required_place_node_rejects_distant_sibling_ways_before_the_parent_walk() {
        use crate::{
            fixture::{Geo, TempDir},
            index::street_tests::filed_fixture,
        };
        let tmp = TempDir::new("street-way-cover");
        let mut f = Geo::default();
        f.place("Harbor", 1, 0.11, 0.11);
        let groups = SKIP_EVERY as usize + 1;
        for i in 0..groups {
            let name = format!("Lane {i}");
            for x in [0.11, 1.11] {
                f.street(&name, &[(x, x), (x, x + 0.001)]);
            }
        }
        let full = filed_fixture(&tmp.0, f, &vec![&[("highway", "residential")][..]; 2 * groups], &[]);
        let set = tmp.0.join("data");
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let engine = CoreSearch::full(&full, &geo, &set).unwrap();
        let plan = SearchPlan {
            terms: vec![
                full.exact(TermKind::Partial, "lane").remove(0),
                full.exact(TermKind::Word, "harbor").remove(0),
            ],
            ..Default::default()
        };
        CONTEXT_NODE_READS.with(|n| n.set(0));
        COVER_BUILDS.with(|n| n.set(0));
        for _ in 0..2 {
            let v = Vectors::for_sub(&engine, &plan, Sub::Addr);
            assert_eq!(v.address_members(TermId(1)).geography.node_count(), 1);
            assert!(v.address_union(&[TermId(1)], &full.addr.blocks).spatial.is_some());
        }
        assert_eq!(CONTEXT_NODE_READS.with(|n| n.get()), 1, "decoded a shared geographic posting twice");
        assert_eq!(COVER_BUILDS.with(|n| n.get()), 1, "rebuilt the same place envelopes");
        let req = SearchRequest::new("1 Lane Harbor", Profile::Full);
        let data = SearchData {
            lookups: vec![
                plan::FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![TermId(0)] },
                plan::FieldLookup { field: Field::Address, kind: LookupKind::Restrict, terms: vec![TermId(1)] },
            ],
            housenumbers: plan::Weighted(vec![("1".into(), 0.)]),
            ..Default::default()
        };
        use crate::index::entities::ROW_DELTAS;
        ROW_DELTAS.with(|n| n.set(0));
        HOUSE_PARENT_SCORES.with(|n| n.set(0));
        let found = parents(
            &Vectors::new(&engine, &plan),
            &Vectors::for_sub(&engine, &plan, Sub::Addr),
            Reading {
                req: &req,
                data: &data,
                penalty: 0.,
                expected: groups as u64,
                context: true,
                country_found: false,
            },
            |_, _, _| false,
        );
        let deltas = ROW_DELTAS.with(|n| n.get());
        assert!(deltas <= groups * 3, "decoded {deltas} deltas for {groups} street groups");
        assert_eq!(found.len(), groups);
        assert!(found.iter().all(|p| p.target.way().is_some_and(|w| w % 2 == 0)));
        assert_eq!(HOUSE_PARENT_SCORES.with(|n| n.get()), groups, "scored distant sibling ways");

        let table = &full.addr.entities;
        let mut rows = table.cursor();
        for id in [0, 1, 1, ENTITY_BLOCK_ROWS - 1, ENTITY_BLOCK_ROWS, 3, 0, table.len(), 2] {
            assert_eq!(rows.get(id), table.get(id));
        }
    }

    #[test]
    fn fuzzy_envelopes_retain_exact_matches_near_the_poles_and_edges() {
        let node = PlaceNode {
            lat: 89.9,
            lng: -60.,
            place_type: 0,
            rank_address: 16,
            name_id: 0,
            _pad1: 0,
            parent_poly_id: query_server::NO_DATA,
        };
        let covers = FuzzyAreas::new(&[node]);
        for y in [-0.14, -0.01, 0., 0.13, 0.14] {
            for x in [-80., -60., -1., 0., 50., 80.] {
                let (lat, lon) = (f64::from(node.lat) + y, f64::from(node.lng) + x);
                let b = BBox { min_lat: lat, max_lat: lat, min_lon: lon, max_lon: lon };
                assert_eq!(covers.intersects(b), node_near_box(&[node], b, u8::MAX));
            }
        }
    }

    #[test]
    fn place_envelopes_reject_disjoint_longitudes_without_visiting_each_node() {
        let nodes: Vec<_> = (0..1024)
            .map(|i| PlaceNode {
                lat: 0.,
                lng: -160. + i as f32 * 0.25,
                place_type: 0,
                rank_address: 16,
                name_id: i,
                _pad1: 0,
                parent_poly_id: query_server::NO_DATA,
            })
            .collect();
        let covers = FuzzyAreas::new(&nodes);
        let at = |lon| BBox { min_lat: 0., max_lat: 0., min_lon: lon, max_lon: lon };
        assert!(covers.intersects(at(f64::from(nodes.last().unwrap().lng))));
        COVER_TESTS.with(|n| n.set(0));
        assert!(!covers.intersects(at(179.)));
        assert_eq!(COVER_TESTS.with(|n| n.get()), 0);

        let mut mixed = nodes;
        for (i, n) in mixed.iter_mut().enumerate() {
            n.lat = -80. + (i / 17) as f32 * 2.;
            n.lng = ((i * 79) % 359) as f32 - 179.;
        }
        let all = FuzzyAreas::new(&mixed);
        let single: Vec<_> = mixed.iter().map(|p| FuzzyAreas::new(std::slice::from_ref(p))).collect();
        for lat in (-90..90).step_by(11) {
            for lon in (-180..180).step_by(9) {
                let b = BBox {
                    min_lat: lat as f64,
                    max_lat: lat as f64 + 3.,
                    min_lon: lon as f64,
                    max_lon: lon as f64 + 5.,
                };
                assert_eq!(all.intersects(b), single.iter().any(|one| one.intersects(b)));
            }
        }
    }

    #[test]
    fn ranked_point_parents_decode_each_entity_id_once() {
        use crate::{
            fixture::{Geo, TempDir},
            index::{entities::ROW_LOOKUPS, street_tests::filed_fixture},
        };
        let tmp = TempDir::new("ranked-point-rows");
        let mut f = Geo::default();
        f.place("Harbor", 1, 2., 2.);
        for i in 0..16 {
            f.poi("Cafe", 0.10, 0.01 * i as f32, 0);
        }
        let set = tmp.0.join("data");
        std::fs::create_dir_all(&set).unwrap();
        crate::index::street_tests::string_blob(&set.join("poi_addr.host"), &[""; 16]);
        crate::index::street_tests::osm(&set.join("poi_rows.osm_ids"), &(1..=16).map(|i| (1, i)).collect::<Vec<_>>());
        let full = filed_fixture(&tmp.0, f, &[], &[]);
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let engine = CoreSearch::full(&full, &geo, &set).unwrap();
        let mut terms = full.exact(TermKind::Word, "cafe");
        terms.extend(full.exact(TermKind::Word, "harbor"));
        let plan = SearchPlan { terms, ..Default::default() };
        let data = SearchData {
            lookups: vec![plan::FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![TermId(0)] }],
            housenumbers: plan::Weighted(vec![("1".into(), 0.)]),
            ..Default::default()
        };
        let req = SearchRequest::new("Cafe 1", Profile::Full);
        let core = Vectors::new(&engine, &plan);
        let addr = Vectors::for_sub(&engine, &plan, Sub::Addr);
        for context in [true, false] {
            ROW_LOOKUPS.with(|n| n.set(0));
            let hits = parents(
                &core,
                &addr,
                Reading { req: &req, data: &data, penalty: 0., expected: 16, context, country_found: false },
                |_, _, _| false,
            );
            assert_eq!(hits.len(), if context { 16 } else { 0 });
            assert_eq!(ROW_LOOKUPS.with(|n| n.get()), 16);
        }
        let mut rejected = data;
        rejected.lookups.push(plan::FieldLookup {
            field: Field::Address,
            kind: LookupKind::Restrict,
            terms: vec![TermId(0)],
        });
        crate::index::FULL_READS.with(|n| n.set(0));
        let hits = parents(
            &core,
            &addr,
            Reading { req: &req, data: &rejected, penalty: 0., expected: 16, context: true, country_found: false },
            |_, _, _| false,
        );
        assert!(hits.is_empty());
        assert_eq!(crate::index::FULL_READS.with(|n| n.get()), 0, "read display records for rejected points");
        rejected.lookups[1].terms = vec![TermId(1)];
        crate::index::FULL_READS.with(|n| n.set(0));
        let hits = parents(
            &core,
            &addr,
            Reading { req: &req, data: &rejected, penalty: 0., expected: 16, context: true, country_found: false },
            |_, _, _| false,
        );
        assert!(hits.is_empty());
        assert_eq!(crate::index::FULL_READS.with(|n| n.get()), 0, "read display records just to locate distant points");
    }

    #[test]
    fn widened_address_words_keep_children_filed_under_a_complete_street_name() {
        use crate::{
            fixture::{Geo, TempDir},
            index::street_tests::filed_fixture,
        };
        let tmp = TempDir::new("widened-filed-name");
        let mut f = Geo::default();
        let park = f.street("Park Lane", &[(0., 0.), (0., 0.02)]);
        let hill = f.street("Hill Road", &[(1., 0.), (1., 0.02)]);
        let first = f.address("1", 0., 0.01, Some("Park Lane"), Some(park));
        for i in 0..SKIP_EVERY {
            f.address(&(i + 2).to_string(), 1., 0.01, Some("Hill Road"), Some(hill));
        }
        let elm = f.street("Elm Way", &[(2., 2.), (2., 2.02)]);
        let last = f.address("9", 2., 2.01, Some("Elm Way"), Some(elm));
        let rows = (SKIP_EVERY + 2) as usize;
        let full =
            filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 3], &vec![&[("name", "Cafe")][..]; rows]);
        let set = tmp.0.join("data");
        let geo = query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
        .unwrap();
        let engine = CoreSearch::full(&full, &geo, &set).unwrap();
        let mut plan = SearchPlan {
            terms: vec![
                full.exact(TermKind::Word, "cafe").remove(0),
                full.exact(TermKind::Word, "park lane").remove(0),
                full.exact(TermKind::Partial, "park").remove(0),
                full.exact(TermKind::Partial, "hill").remove(0),
                full.exact(TermKind::Partial, "elm").remove(0),
            ],
            ..Default::default()
        };
        plan.partial_matches.insert(TermId(2), vec![crate::query::lookup::Token { term: TermId(1), penalty: 0.25 }]);
        let v = Vectors::for_sub(&engine, &plan, Sub::Addr);
        let data = SearchData {
            lookups: vec![
                plan::FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![TermId(0)] },
                plan::FieldLookup { field: Field::Address, kind: LookupKind::Restrict, terms: vec![TermId(2)] },
            ],
            ..Default::default()
        };
        let named: Vec<_> = v.postings(TermId(0)).flat_map(|p| p.ids().collect::<Vec<_>>()).collect();
        assert_eq!(named.len(), rows);
        let expected: Vec<_> = named
            .into_iter()
            .filter(|&id| v.full_has(id, Field::Address, TermId(1), &|_| false, None, &|_, _| false))
            .collect();
        assert_eq!(expected.len(), 1);
        assert_eq!(full.addr.entities.get(expected[0]), EntityRef::new(EntityKind::Address, first));
        assert_eq!(v.candidate_ids(&data).collect::<Vec<_>>(), expected);
        let mut hill = data;
        hill.lookups[1].terms = vec![TermId(3)];
        let ids = v.candidate_ids(&hill).collect::<Vec<_>>();
        assert_eq!(ids.len(), SKIP_EVERY as usize);
        assert!(!ids.contains(&expected[0]));
        let req = SearchRequest { limit: 1, ..SearchRequest::new("Cafe Hill", Profile::Full) };
        let reading =
            Reading { req: &req, data: &hill, penalty: 0., expected: rows as u64, context: true, country_found: false };
        crate::index::streets::ADDRESS_READS.with(|n| n.set(0));
        let hits = search(&Vectors::new(&engine, &plan), &v, reading);
        assert_eq!(hits.len(), req.fetch_limit());
        assert!(hits.iter().all(|r| r.name == "Cafe"));
        assert_eq!(
            crate::index::streets::ADDRESS_READS.with(|n| n.get()),
            req.fetch_limit(),
            "resolved named addresses below the outer limit"
        );
        let mut either = hill;
        either.lookups[1].kind = LookupKind::Any;
        either.lookups[1].terms = vec![TermId(2), TermId(4)];
        let ids: Vec<_> = v.candidate_ids(&either).collect();
        let mut entities: Vec<_> = ids.iter().map(|&id| full.addr.entities.get(id).unwrap().record()).collect();
        entities.sort_unstable();
        assert_eq!(entities, [first, last], "unrelated points reached the parent heap");
    }

    #[test]
    fn a_joined_device_lookup_keeps_a_tied_city_at_both_candidate_cuts() {
        use crate::{
            build::{build_core, BuildOpts},
            dataset::core_stamps,
            fixture::{Geo, TempDir},
            index::{NAME_READS, SOURCE_ROWS},
            profile::Bias,
        };
        use plan::FieldLookup;
        let tmp = TempDir::new("joined-settlement-cut");
        let set = tmp.0.join("set");
        let mut f = Geo::default();
        for _ in 0..PLACE_CANDIDATES {
            f.place("Maple Elm", 3, 1., 1.);
        }
        f.place("Maple Elm", 0, 1., 1.);
        f.place("Maple Elm", 3, 1., 1.);
        f.poi("Maple Elm", 2., 2., 0);
        let geo = f.load(&set);
        let mut wiki = vec![400_000_001; PLACE_CANDIDATES - 1];
        wiki.extend([400_000_000, 400_000_000, 399_999_999]);
        std::fs::write(set.join("place_imp.bin"), query_server::side_blocks::encode(&wiki)).unwrap();
        std::fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&[400_000_002])).unwrap();
        let profile = Profile::Immich;
        let opts = BuildOpts::new(tmp.0.join("runs"));
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &opts).unwrap();
        let index = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&index, &geo, &set).unwrap();
        let mut req = SearchRequest::new("Maple Elm", profile);
        let plan = plan::read(&req, &engine, Pass::First).unwrap();
        let terms = ["maple", "elm"].map(|word| {
            TermId(plan.terms.iter().position(|t| t.kind == TermKind::Partial && t.token == word).unwrap() as u32)
        });
        let data = SearchData {
            lookups: vec![FieldLookup { field: Field::Name, kind: LookupKind::All, terms: terms.to_vec() }],
            ..Default::default()
        };
        // Rejecting the higher-ranked POI moves the last slot into the suburb/city tie.
        let bounds = Viewbox::Bounded(BBox { min_lat: 0., min_lon: 0., max_lat: 1.5, max_lon: 1.5 });
        let cases = [(None, None), (Some(bounds), None), (Some(bounds), Some(Bias::at(1., 1.)))];
        let kept = cases.map(|(viewbox, bias)| {
            req.viewbox = viewbox;
            req.bias = bias;
            let vectors = Vectors::new(&engine, &plan);
            SOURCE_ROWS.with(|n| n.set(0));
            NAME_READS.with(|n| n.set(0));
            let scores = vectors.place_scores(&req, 0., &data, false, true);
            assert_eq!(scores.len(), PLACE_CANDIDATES);
            if bias.is_none() {
                // Importance validation reads one name per source row on each ranking thread.
                let scored_reads = SOURCE_ROWS.with(|n| n.get()) - NAME_READS.with(|n| n.get());
                if viewbox.is_some() {
                    assert_eq!(scored_reads, PLACE_CANDIDATES + 2, "one rejected POI and one extra tied row");
                } else {
                    assert!(scored_reads <= PLACE_CANDIDATES, "read past a cutoff with no tie: {scored_reads}");
                }
            }
            scores.iter().any(|row| row.settlement)
        });
        assert_eq!(kept, [false, true, true]);
    }

    #[test]
    fn candidate_ids_intersect_required_words_before_decoding_rows() {
        use super::plan::FieldLookup;
        use crate::{
            build::{build_core, BuildOpts},
            dataset::core_stamps,
            fixture::{Geo, TempDir},
        };
        let tmp = TempDir::new("intersect-names");
        let set = tmp.0.join("set");
        let mut f = Geo::default();
        for name in ["Maple Elm", "Maple Pine", "Elm Ash"] {
            f.place(name, 1, 1., 1.);
        }
        let geo = f.load(&set);
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, Profile::Full, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let index = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&index, &geo, &set).unwrap();
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Maple Elm", Profile::Full) };
        let p = plan::read(&req, &engine, Pass::First).unwrap();
        let terms = ["maple", "elm"].map(|word| {
            TermId(p.terms.iter().position(|t| t.kind == TermKind::Partial && t.token == word).unwrap() as u32)
        });
        let data = SearchData {
            lookups: vec![FieldLookup { field: Field::Name, kind: LookupKind::All, terms: terms.to_vec() }],
            ..Default::default()
        };
        let v = Vectors::new(&engine, &p);
        assert_eq!(v.candidate_ids(&data).collect::<Vec<_>>(), [0]);

        let one_name = SearchData {
            lookups: vec![FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![terms[0]] }],
            ..Default::default()
        };
        crate::index::CURSOR_SEEKS.with(|n| n.set(0));
        assert_eq!(v.candidate_ids(&one_name).collect::<Vec<_>>(), [0, 1]);
        assert_eq!(crate::index::CURSOR_SEEKS.with(|n| n.get()), 3);
        let sparse = SearchData {
            lookups: vec![FieldLookup { field: Field::Name, kind: LookupKind::All, terms: vec![terms[1]] }],
            ..Default::default()
        };
        crate::index::CURSOR_SEEKS.with(|n| n.set(0));
        assert_eq!(v.candidate_ids(&sparse).collect::<Vec<_>>(), [0, 2]);
        assert_eq!(crate::index::CURSOR_SEEKS.with(|n| n.get()), 3);

        let mut p = p;
        let widened = TermId(p.terms.len() as u32);
        p.terms.push(p.terms[terms[0].0 as usize].clone());
        p.partial_matches
            .insert(widened, terms.iter().map(|&term| crate::query::lookup::Token { term, penalty: 0.25 }).collect());
        let v = Vectors::new(&engine, &p);
        let data = SearchData {
            lookups: vec![
                FieldLookup { field: Field::Address, kind: LookupKind::All, terms: vec![terms[1]] },
                FieldLookup { field: Field::Name, kind: LookupKind::Restrict, terms: vec![widened] },
            ],
            ..Default::default()
        };
        let probes = RefCell::new(Vec::new());
        let score = |address_matches| {
            v.cost_by(
                &data,
                &[],
                false,
                &|field, _| {
                    probes.borrow_mut().push(field);
                    field == Field::Name || address_matches
                },
                &|_, _, _, _| None,
            )
        };
        assert_eq!(score(false), None);
        assert_eq!(*probes.borrow(), [Field::Address], "a rejected address drove the widened name");
        probes.borrow_mut().clear();
        assert_eq!(score(true), Some(0.25));
        assert_eq!(probes.borrow().iter().filter(|&&f| f == Field::Address).count(), 1);
        assert_eq!(probes.borrow().iter().filter(|&&f| f == Field::Name).count(), 1);
    }

    #[test]
    fn a_node_may_cover_a_way_end_but_cannot_supply_a_distant_or_higher_ranked_way() {
        let node = PlaceNode {
            lat: 30.,
            lng: 20.,
            name_id: 0,
            place_type: 1,
            _pad1: 0,
            rank_address: 16,
            parent_poly_id: query_server::NO_DATA,
        };
        let way = BBox { min_lat: 29., max_lat: 30., min_lon: 19., max_lon: 20. };
        assert!(node_near_box(&[node], BBox { max_lat: 10., ..way }, 26));
        assert!(node_near_box(&[node], way, 26));
        assert!(!node_near_box(&[node], way, 16));
        assert!(!node_near_box(&[PlaceNode { lng: 25., ..node }], way, 26));
        assert!(!node_near_box(&[PlaceNode { lat: 25., ..node }], way, 26));
    }
}
