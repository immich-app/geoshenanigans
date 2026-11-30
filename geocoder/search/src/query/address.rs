//! Address readings expand a street posting to its ways before applying the
//! inner candidate limit. House-number precedence belongs to each parent.
use super::*;
use crate::index::{
    entities::{Entities, EntityRef},
    streets::{HouseMatches, NumberTarget, RangeSource, StreetIndex, StreetWay},
};
use std::cell::OnceCell;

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

    // A selective address lookup can be cheaper than opening a common name posting.
    fn candidate_ids(&self, data: &SearchData) -> Vec<u32> {
        let names: Vec<_> = self.drivers(data).into_iter().flatten().flat_map(|t| self.postings(t)).collect();
        let mut size: u64 = names.iter().map(|p| u64::from(p.df)).sum();
        let mut driver = None;
        for l in data.lookups.iter().filter(|l| l.field == Field::Address && l.kind != LookupKind::Any) {
            for t in &l.terms {
                if size < u64::from(SKIP_EVERY) {
                    break;
                }
                let mut cache = self.address.borrow_mut();
                let m = cache.entry(*t).or_insert_with(|| self.members(*t));
                if m.nodes.is_empty() {
                    let n = m.ranges.iter().map(|r| u64::from(r.end - r.start)).sum::<u64>()
                        + m.direct.iter().chain(m.parent_word.iter()).map(|p| u64::from(p.list().df)).sum::<u64>();
                    if n < size {
                        driver = Some(*t);
                        size = n;
                    }
                }
            }
        }
        let mut ids = Vec::new();
        if let Some(t) = driver {
            let cache = self.address.borrow();
            let m = &cache[&t];
            for range in &m.ranges {
                ids.extend(range.clone());
            }
            for p in m.direct.iter().chain(m.parent_word.iter()) {
                ids.extend(p.list().ids());
            }
        } else {
            for p in names {
                ids.extend(p.ids());
            }
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    pub(super) fn full_has(
        &self,
        id: u32,
        field: Field,
        term: TermId,
        row: &EntityRecord,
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
        let mut cache = self.address.borrow_mut();
        let m = cache.entry(term).or_insert_with(|| self.members(term));
        let idx = m.ranges.partition_point(|r| r.end <= id);
        if m.ranges.get(idx).is_some_and(|r| r.contains(&id)) {
            if let Some((way, chain)) = way {
                if chain.iter().chain(&way.exceptions).any(|s| m.areas.contains(s)) {
                    return true;
                }
            } else {
                return true;
            }
        }
        if m.direct.iter_mut().any(|p| p.advance_to(id) == Some(id)) || self.filed_has(id, term, m) {
            return true;
        }
        !m.nodes.is_empty()
            && self.near_node(
                &m.nodes,
                row.point,
                if row.rank_address == 0 { row.rank_search } else { row.rank_address },
                || row.country_code,
            )
    }

    pub(super) fn spatial_cost(&self, req: &SearchRequest, row: &EntityRecord) -> Option<f64> {
        if !req.countries.is_empty() && !row.country_code.is_some_and(|cc| req.countries.contains(&cc)) {
            return None;
        }
        if self.plan.near.is_some_and(|n| (row.point.0 - n.lat).hypot(row.point.1 - n.lon) >= n.radius) {
            return None;
        }
        match req.viewbox {
            Some(Viewbox::Bounded(b)) => inside(b, row.point, 0.).then_some(0.),
            Some(Viewbox::Preferred(b)) if !inside(b, row.point, 0.) => {
                Some(if inside(b, row.point, VIEWBOX_EXTENSION) {
                    VIEWBOX_EXTENDED_PENALTY
                } else {
                    VIEWBOX_OUTSIDE_PENALTY
                })
            }
            _ => Some(0.),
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
        let importance = self.plan.near.map_or_else(
            || rank::biased_importance(row.importance, row.point, req.bias.filter(|_| req.mode == MatchMode::Photon)),
            |n| -(row.point.0 - n.lat).hypot(row.point.1 - n.lon),
        );
        SearchResult {
            target,
            kind,
            name: output::name(req, &row),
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

pub(super) fn photon_allows(records: &CoreRecords, req: &SearchRequest, r: &SearchResult) -> bool {
    if req.photon_layers.is_empty() && req.osm_tags.is_empty() {
        return true;
    }
    let label = r.target.entity().filter(|e| e.kind() == EntityKind::Area).and_then(|e| records.label(e.record()));
    (req.photon_layers.is_empty() || req.photon_layers.contains(&output::photon_layer(r.rank_address, label)))
        && (req.osm_tags.is_empty()
            || OsmTagFilter::allows(&req.osm_tags, &output::photon_category(r.category.clone(), label)))
}

fn allowed(records: &CoreRecords, req: &SearchRequest, data: &SearchData, r: &SearchResult, numbered: bool) -> bool {
    req.layers.as_ref().is_none_or(|l| {
        l.contains(&layer(r.rank_address, &r.category.class)) || numbered && l.contains(&Layer::Address)
    }) && (req.categories.is_empty() || req.categories.iter().any(|c| *c == r.category))
        && (data.qualifiers.0.is_empty() || data.qualifiers.0.iter().any(|(c, _)| *c == r.category))
        && photon_allows(records, req, r)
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
        let mut hits = core.places(req, penalty, data, country_found);
        for hit in &mut hits {
            core.housenumber(hit);
        }
        return hits;
    }
    let candidates = parents(core, addr, reading);
    let mut groups = HashMap::new();
    let mut batches = Vec::new();
    let allow_ranges = req.categories.is_empty()
        && (data.qualifiers.0.is_empty()
            || data.qualifiers.0.iter().any(|(c, _)| c.class == "place" && c.typ == "house"));
    for (id, mut parent) in candidates {
        let mut matches = Vec::new();
        if house {
            if let Target::Way { street, way } = parent.target {
                let group = groups.entry(street).or_insert_with(|| {
                    let (full, records) = addr.engine.full.as_ref().unwrap();
                    let mut by_way = BTreeMap::<u32, Vec<HouseMatches>>::new();
                    let eligible = |target| {
                        data.qualifiers.0.is_empty()
                            || point_record(&core.engine.records, records, target)
                                .is_some_and(|r| data.qualifiers.0.iter().any(|(q, _)| *q == r.category))
                    };
                    for (number, _) in &data.housenumbers.0 {
                        for (w, found) in full.addr.house_matches_where(street, number, eligible, allow_ranges) {
                            by_way.entry(w).or_default().push(found);
                        }
                    }
                    by_way
                });
                matches = group.remove(&way).unwrap_or_default();
            }
            if parent.rank_address == POI_SEARCH_RANK {
                let v = if parent.target.entity().is_some_and(|e| e.kind() == EntityKind::Poi) { core } else { addr };
                if !own_number(v, id, &parent, data) {
                    continue;
                }
                parent.kind = ResultKind::House;
            }
        }
        let source = matches.iter().map(source).min().unwrap_or(Source::Parent);
        let score = if house {
            parent.accuracy + if source == Source::Parent { MISSING_NUMBER_PENALTY } else { 0. }
        } else {
            parent.ranking
        };
        batches.push((score, source, parent, matches));
    }
    batches.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)).then(b.2.importance.total_cmp(&a.2.importance)));
    let mut out = Vec::new();
    for (_, best, mut parent, matches) in batches.into_iter().take(req.fetch_limit()) {
        for m in matches.into_iter().filter(|m| source(m) == best) {
            children(addr, reading, &parent, m, &mut out);
        }
        if house && parent.rank_address < POI_SEARCH_RANK {
            parent.accuracy += MISSING_NUMBER_PENALTY;
            parent.ranking += MISSING_NUMBER_PENALTY;
        }
        if allowed(&addr.engine.records, req, data, &parent, parent.housenumber.is_some()) {
            out.push(parent);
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
                if allowed(&v.engine.records, req, data, &hit, true) {
                    out.push(hit);
                }
            }
        }
        HouseMatches::Ranges { number, rows } => {
            for r in rows {
                let Some(point) = r.position(v.engine.records.geo, number) else { continue };
                let tiger = r.source == RangeSource::Tiger;
                let row = EntityRecord {
                    point,
                    country_code: parent.country_code,
                    bbox: None,
                    tags: None,
                    name: "".into(),
                    rank_address: POI_SEARCH_RANK,
                    rank_search: POI_SEARCH_RANK,
                    osm: if tiger { parent.osm } else { records.interpolation_osm(r) },
                    importance: f64::from(crate::model::default_importance_units(POI_SEARCH_RANK)) * IMP_UNIT,
                    category: crate::index::entities::Category { class: "place".into(), typ: "house".into() },
                };
                let mut hit = v.resolved(
                    req,
                    row,
                    Target::Interpolated { street, way, interpolation: r.interpolation, number },
                    if tiger { ResultKind::Tiger } else { ResultKind::Interpolation },
                    parent.accuracy,
                );
                hit.housenumber = Some(number.to_string().into());
                if allowed(&v.engine.records, req, data, &hit, true) {
                    out.push(hit);
                }
            }
        }
    }
}

// A way's middle lies in its stored box. If the closest point in that box
// misses a named node's fuzzy area, reading the way cannot make it match.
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

impl Vectors<'_, '_, '_> {
    fn next_street_group(&self, data: &SearchData, mut id: u32) -> Option<u32> {
        let next = |field, term: TermId, id| {
            let names = (field != Field::Address)
                .then(|| {
                    let mut cursors = self.cursors.borrow_mut();
                    self.by_term[term.0 as usize].iter().filter_map(|&i| cursors[i].advance_to(id)).min()
                })
                .flatten();
            if field == Field::Name || names == Some(id) {
                return names;
            }
            let mut members = self.address.borrow_mut();
            let m = members.entry(term).or_insert_with(|| self.members(term));
            if !m.nodes.is_empty() {
                return Some(id);
            }
            let range = m.ranges.get(m.ranges.partition_point(|r| r.end <= id));
            names
                .into_iter()
                .chain(range.map(|r| r.start.max(id)))
                .chain(m.direct.iter_mut().chain(m.parent_word.iter_mut()).filter_map(|p| p.advance_to(id)))
                .min()
        };
        'seek: loop {
            for l in &data.lookups {
                let mut hits = l.terms.iter().map(|&t| {
                    if let Some(variants) = self.plan.partial_matches.get(&t) {
                        variants.iter().filter_map(|m| next(l.field, m.term, id)).min()
                    } else {
                        next(l.field, t, id)
                    }
                });
                let hit = if l.kind == LookupKind::Any {
                    hits.flatten().min()?
                } else {
                    hits.try_fold(id, |max, n| Some(max.max(n?)))?
                };
                if hit > id {
                    id = hit;
                    continue 'seek;
                }
            }
            return Some(id);
        }
    }

    fn group_matches(&self, id: u32, data: &SearchData, way: Option<(&StreetWay, &[u32])>) -> bool {
        let possible = |field, term| {
            if field != Field::Address && self.name_has(id, term) {
                return true;
            }
            if field == Field::Name {
                return false;
            }
            let mut members = self.address.borrow_mut();
            let m = members.entry(term).or_insert_with(|| self.members(term));
            let i = m.ranges.partition_point(|r| r.end <= id);
            let in_area = m.ranges.get(i).is_some_and(|r| r.contains(&id));
            if let Some((way, chain)) = way {
                return in_area && chain.iter().chain(&way.exceptions).any(|s| m.areas.contains(s))
                    || m.direct.iter_mut().any(|p| p.advance_to(id) == Some(id))
                    || node_near_box(&m.nodes, way.bbox, way.rank_search);
            }
            in_area
                || !m.nodes.is_empty()
                || m.direct.iter_mut().chain(m.parent_word.iter_mut()).any(|p| p.advance_to(id) == Some(id))
        };
        data.lookups.iter().all(|l| {
            let mut matches =
                l.terms.iter().map(|&t| self.field_cost(&possible, &|_, _, _, _| None, l.field, t).is_some());
            if l.kind == LookupKind::Any {
                matches.any(|m| m)
            } else {
                matches.all(|m| m)
            }
        })
    }
}

impl Reading<'_> {
    fn allows_rank_and_country(&self, row: &EntityRecord) -> bool {
        let house = !self.data.housenumbers.0.is_empty();
        if house {
            let last = if self.context { POI_SEARCH_RANK } else { MINOR_STREET_RANK };
            if !(ADDRESS_PARENT_MIN_RANK..=last).contains(&row.rank_address) {
                return false;
            }
        } else if self.country_found
            && (row.rank_address.max(row.rank_search) <= COUNTRY_ADDRESS_RANK
                || row.rank_address.min(row.rank_search) > MAX_ADDRESS_RANK)
        {
            return false;
        }
        self.data.countries.0.is_empty()
            || (house || row.rank_address != COUNTRY_ADDRESS_RANK)
                && row.country_code.is_some_and(|cc| self.data.countries.penalty_of(&cc).is_some())
    }
}

#[derive(Default)]
struct WaySpellings {
    entries: HashMap<Vec<u8>, std::rc::Rc<[Vec<u8>]>>,
    key: Vec<u8>,
}
impl WaySpellings {
    fn keys(&mut self, row: &EntityRecord) -> std::rc::Rc<[Vec<u8>]> {
        use crate::build::streets::{cc_string, name_keys, way_name_key, way_name_tags};
        let Some(tags) = &row.tags else { return Default::default() };
        let cc = row.country_code.unwrap_or_default();
        let tags = way_name_tags(tags, &row.name);
        way_name_key(&mut self.key, cc, &tags);
        if let Some(keys) = self.entries.get(&self.key) {
            return keys.clone();
        }
        let place = crate::text::sanitize::Place::from_tags(tags).sanitized(&cc_string(cc));
        let keys: std::rc::Rc<[Vec<u8>]> = name_keys(&place).into();
        if self.entries.len() >= STREET_SPELLINGS_CACHE {
            self.entries.clear();
        }
        self.entries.insert(self.key.clone(), keys.clone());
        keys
    }
}

struct ParentMatcher<'a, 'r> {
    reading: Reading<'r>,
    codes: postcode::Codes<'a>,
    spellings: RefCell<WaySpellings>,
    address_filter: bool,
}

struct StreetGroup {
    id: u32,
    entity: EntityRef,
    chain: Vec<u32>,
    country: Option<[u8; 2]>,
    siblings: bool,
}

impl<'a, 'r> ParentMatcher<'a, 'r> {
    fn new(addr: &Vectors<'a, '_, '_>, reading: Reading<'r>) -> Self {
        Self {
            reading,
            codes: postcode::Codes::new(addr, reading.data),
            spellings: RefCell::default(),
            address_filter: reading.data.lookups.iter().any(|l| l.field != Field::Name),
        }
    }

    fn way(&self, v: &Vectors<'a, '_, '_>, group: &StreetGroup, way: &StreetWay) -> Option<(f64, SearchResult<'a>)> {
        if self.address_filter && !v.group_matches(group.id, self.reading.data, Some((way, &group.chain))) {
            return None;
        }
        let (_, records) = v.engine.full.as_ref().unwrap();
        let row = records.way_with_country(way.way, group.country)?;
        self.resolve(
            v,
            group.id,
            row,
            Target::Way { street: group.entity, way: way.way },
            group.entity,
            Some((way, &group.chain, group.siblings)),
        )
    }

    fn resolve(
        &self,
        v: &Vectors<'a, '_, '_>,
        id: u32,
        row: EntityRecord<'a>,
        target: Target,
        entity: EntityRef,
        way: Option<(&StreetWay, &[u32], bool)>,
    ) -> Option<(f64, SearchResult<'a>)> {
        let Reading { req, data, penalty, .. } = self.reading;
        if !self.reading.allows_rank_and_country(&row) {
            return None;
        }
        let spatial = v.spatial_cost(req, &row)?;
        let keys = OnceCell::new();
        let matches = |k, t: &str| {
            way.is_none_or(|(_, _, siblings)| !siblings)
                || keys
                    .get_or_init(|| self.spellings.borrow_mut().keys(&row))
                    .iter()
                    .any(|key| key[0] == k as u8 && crate::build::streets::token(key) == t)
        };
        let cost = v.cost_by(
            data,
            &|field, t| v.full_has(id, field, t, &row, way.map(|(w, c, _)| (w, c)), &matches),
            &|_, _, _, _| None,
        )?;
        let pc = self.codes.cost(&v.engine.records, &row, target, self.reading)?;
        let base = row.importance;
        let mut r = v.resolved(req, row, target, kind(entity), penalty + cost + spatial + pc);
        v.housenumber(&mut r);
        let house = !data.housenumbers.0.is_empty();
        if !house
            && r.housenumber.is_some()
            && data
                .lookups
                .iter()
                .filter(|l| l.field == Field::Name)
                .flat_map(|l| &l.terms)
                .any(|t| v.plan.terms[t.0 as usize].kind == TermKind::HouseNumber && v.name_has(id, *t))
        {
            r.kind = ResultKind::House;
        }
        if !house && !allowed(&v.engine.records, req, data, &r, r.housenumber.is_some()) {
            return None;
        }
        let order = if req.mode == MatchMode::Photon && req.bias.is_some() { r.importance } else { base };
        Some((order, r))
    }
}

impl StreetGroup {
    fn new(addr: &Vectors, id: u32, entity: EntityRef, way_count: usize) -> Self {
        let (full, _) = addr.engine.full.as_ref().unwrap();
        let chain = full.addr.chains.of_entity(id).unwrap_or_default();
        let country = addr.engine.records.chain_country(chain.first().copied());
        Self { id, entity, chain, country, siblings: way_count > 1 }
    }
}

pub(super) fn street_bases<'a>(addr: &Vectors<'a, '_, '_>, reading: Reading) -> Vec<SearchResult<'a>> {
    if reading.req.layers.as_ref().is_some_and(|l| !l.contains(&Layer::Address)) || reading.data.lookups.is_empty() {
        return Vec::new();
    }
    let (full, _) = addr.engine.full.as_ref().unwrap();
    let matcher = ParentMatcher::new(addr, reading);
    let mut found = Vec::new();
    // Nominatim fills this LIMIT in importance order. Without a wiki value a
    // way scores its rank's default plus at most 1e-4 of raster, so every
    // ordinary road comes before any minor way. Within a rank, ids decide.
    for rank in [STREET_RANK, MINOR_STREET_RANK] {
        let mut next = 0;
        while let Some(id) = addr.next_street_group(reading.data, next).filter(|&id| id < full.addr.entities.len()) {
            next = id + 1;
            let Some(group) = full.addr.entities.get(id).filter(|e| e.kind() == EntityKind::Street) else { continue };
            let ways = full.addr.ways(group);
            let group = StreetGroup::new(addr, id, group, ways.len());
            for way in ways.iter().filter(|w| w.rank_search == rank) {
                if let Some((_, hit)) = matcher.way(addr, &group, way) {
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

fn parents<'a>(
    core: &Vectors<'a, '_, '_>,
    addr: &Vectors<'a, '_, '_>,
    reading: Reading,
) -> Vec<(u32, SearchResult<'a>)> {
    let Reading { req, data, context, .. } = reading;
    let (full, records) = addr.engine.full.as_ref().unwrap();
    let house = !data.housenumbers.0.is_empty();
    let cap = if house {
        ADDRESS_CANDIDATES
    } else if data.qualifiers.0.is_empty() {
        PLACE_CANDIDATES
    } else {
        QUALIFIED_CANDIDATES
    };
    let matcher = ParentMatcher::new(addr, reading);
    let mut candidates: Vec<(f64, u32, SearchResult)> = Vec::new();
    let cutoff = std::cell::Cell::new(f64::NEG_INFINITY);
    let fixed_importance = req.bias.is_none() && core.plan.near.is_none();
    for v in [core, addr] {
        for id in v.candidate_ids(data) {
            let e = if v.sub == Sub::Core { full.core.entities.get(id) } else { full.addr.entities.get(id) };
            let Some(e) = e else { continue };
            if matches!(e.kind(), EntityKind::Postcode | EntityKind::PostalArea) {
                continue;
            }
            if house
                && !context
                && (e.kind() == EntityKind::Address
                    || e.kind() == EntityKind::Poi
                        && full
                            .core
                            .candidate(id, &v.engine.records)
                            .is_none_or(|c| c.rank_address > MINOR_STREET_RANK))
            {
                continue;
            }
            if !v.group_matches(id, data, None) {
                continue;
            }
            if fixed_importance
                && e.kind() == EntityKind::Poi
                && v.engine
                    .records
                    .poi_posting_importance(e)
                    .is_some_and(|raw| f64::from(raw) * IMP_UNIT <= cutoff.get())
            {
                continue;
            }
            let mut admit = |candidate| {
                if let Some((order, r)) = candidate {
                    if order <= cutoff.get() {
                        return;
                    }
                    candidates.push((order, id, r));
                    if candidates.len() == 2 * cap {
                        candidates.sort_by(|a, b| b.0.total_cmp(&a.0));
                        candidates.truncate(cap);
                        cutoff.set(candidates[cap - 1].0);
                    }
                }
            };
            if e.kind() == EntityKind::Street {
                let ways = full.addr.ways(e);
                let group = StreetGroup::new(addr, id, e, ways.len());
                for w in &ways {
                    if fixed_importance && records.way_importance(w.way, w.rank_search) <= cutoff.get() {
                        continue;
                    }
                    admit(matcher.way(v, &group, w));
                }
            } else if let Some(row) =
                if v.sub == Sub::Core { full.core.record(id, &v.engine.records) } else { records.read(e) }
            {
                admit(matcher.resolve(v, id, row, Target::Entity(e), e, None));
            }
        }
    }
    candidates.sort_by(|a, b| b.0.total_cmp(&a.0));
    candidates.truncate(cap);
    candidates.into_iter().map(|(_, id, r)| (id, r)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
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

    #[test]
    fn way_spellings_share_road_members_but_preserve_local_aliases() {
        let row = EntityRecord {
            point: (0., 0.),
            bbox: None,
            rank_search: 26,
            rank_address: 26,
            category: crate::index::entities::Category { class: "highway".into(), typ: "residential".into() },
            importance: 0.,
            country_code: Some(*b"us"),
            osm: None,
            name: "Main Road".into(),
            tags: None,
        };
        let mut names = WaySpellings::default();
        for member in ["5", "6"] {
            let tags = crate::tags::encode([
                ("_road_members", member),
                ("alt_name", "Front Street"),
                ("highway", "residential"),
                ("name", "Main Road"),
            ])
            .unwrap();
            let row = EntityRecord { tags: crate::tags::TagBundle::parse(tags), ..row.clone() };
            assert!(names.keys(&row).iter().any(|k| crate::build::streets::token(k) == "front street"));
        }
        assert_eq!(names.entries.len(), 1);
        let row = EntityRecord { tags: crate::tags::TagBundle::parse("highway\x1fresidential"), ..row };
        assert!(!names.keys(&row).iter().any(|k| crate::build::streets::token(k) == "front street"));
    }
}
