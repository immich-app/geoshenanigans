//! Executes the cheapest readings against the mapped core (Nominatim search/geocoder.py).
use crate::constants::*;

struct Rounds {
    available: usize,
    count: usize,
    previous: f64,
    ceiling: f64,
}
impl Rounds {
    fn after(first: f64, spent: usize) -> Self {
        Self {
            available: SEARCHES_MAX.saturating_sub(spent),
            count: 0,
            previous: 0.,
            ceiling: first + SEARCH_INITIAL_MARGIN,
        }
    }
    fn start(&mut self, cost: f64) -> bool {
        if self.count >= self.available
            || (cost > self.previous && (cost > self.ceiling || self.count > SEARCH_LAST_RISING_ROUND))
        {
            return false;
        }
        self.count += 1;
        self.previous = cost;
        true
    }
    fn found(&mut self, accuracy: f64) {
        self.ceiling = self.ceiling.min(self.previous + SEARCH_FOUND_MARGIN).min(accuracy + RESULT_FOUND_MARGIN);
    }
}

use super::{
    output::{self, PlaceMatch},
    plan::{self, Field, LookupKind, Pass, Search, SearchData, SearchPlan, TermId},
    rank,
};
use crate::{
    index::{
        entities::{BBox, EntityKind, EntityRecord},
        terms::{Fuzz, PostingRef, Term, TermInfo, TermKind, TermSource},
        CoreIndex, CoreRecords, Dictionary, PostingCursor, PostingList,
    },
    profile::{Layer, MatchMode, Profile, SearchRequest, Viewbox},
    result::{ResultKind, SearchResult, Target},
};
use query_server::{AdminScan, Index, PlaceFeature, PlaceNode};
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap},
    io,
    ops::Range,
    path::Path,
    sync::{Arc, Mutex},
};

pub struct CoreSearch<'a> {
    core: &'a CoreIndex,
    records: CoreRecords<'a>,
    boxes: output::AreaBoxes,
    prefix_keys: Mutex<PrefixKeys>,
}

pub struct Answer<'a> {
    pub results: Vec<PlaceMatch<'a>>,
    pub plan: SearchPlan,
    pub rounds: usize,
    pub searches: usize,
}

#[derive(Default)]
struct PrefixKeys {
    entities: HashMap<u32, Arc<[u8]>>,
    bytes: usize,
}

impl CoreSearch<'_> {
    fn prefix_keys(&self, id: u32) -> Option<Arc<[u8]>> {
        if let Some(keys) = self.prefix_keys.lock().unwrap().entities.get(&id) {
            return Some(Arc::clone(keys));
        }
        let entity = self.core.entities.get(id)?;
        let mut bytes = Vec::new();
        for key in self.records.entity_keys(entity, self.core.chains.outer_slot(id)) {
            crate::varint::put(&mut bytes, key.len() as u64);
            bytes.extend_from_slice(&key);
        }
        let keys: Arc<[u8]> = bytes.into();
        if keys.len() <= PREFIX_KEY_CACHE_BYTES {
            let mut cache = self.prefix_keys.lock().unwrap();
            if cache.bytes + keys.len() > PREFIX_KEY_CACHE_BYTES {
                cache.entities.clear();
                cache.bytes = 0;
            }
            if cache.entities.insert(id, Arc::clone(&keys)).is_none() {
                cache.bytes += keys.len() + size_of::<(u32, Arc<[u8]>)>();
            }
        }
        Some(keys)
    }
}

impl TermSource for CoreSearch<'_> {
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term> {
        self.core.terms.exact(kind, token)
    }
    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        self.core.terms.prefix(kind, prefix, max)
    }
    fn fuzzy(&self, kind: TermKind, word: &str, fuzz: Fuzz, max: usize) -> Vec<Term> {
        self.core.terms.fuzzy(kind, word, fuzz, max)
    }
    fn short_prefix(&self, prefix: &str, ngrams: &[&str]) -> Option<Vec<Term>> {
        let mut matched = BTreeMap::<Vec<u8>, Vec<PostingRef>>::new();
        let numeric = prefix.chars().all(|c| crate::text::normalize::decimal_digit(c).is_some());
        let accepts = |word: &[u8], query: &str| {
            word.strip_prefix(query.as_bytes()).is_some_and(|suffix| {
                !numeric || std::str::from_utf8(suffix).ok().and_then(|s| s.chars().next())
                    .is_none_or(|c| crate::text::normalize::decimal_digit(c).is_none())
            })
        };
        for id in self.core.prefix.get(prefix) {
            let Some(keys) = self.prefix_keys(id) else { continue };
            let mut pos = 0;
            while pos < keys.len() {
                let len = crate::varint::try_get(&keys, &mut pos)? as usize;
                let key = &keys[pos..pos + len];
                pos += len;
                let word = key[1..].split(|&b| b == 0).next().unwrap_or_default();
                let matches = if key[0] == TermKind::Partial as u8 {
                    accepts(word, prefix)
                } else {
                    ngrams.iter().any(|q| accepts(word, q) && word != q.as_bytes())
                };
                if matches {
                    matched.entry(key.to_vec()).or_default().push(PostingRef {
                        sub: crate::index::Sub::Core, offset: (u64::from(id) << 1) | INLINE_POSTING,
                    });
                }
            }
        }
        Some(matched.into_iter().filter_map(|(key, postings)| {
            let mut term = Dictionary::term(&key, postings.len() as u32, 0, postings)?;
            if term.info == TermInfo::None { term.info = TermInfo::Prefix; }
            Some(term)
        }).collect())
    }
}

impl<'a> CoreSearch<'a> {
    pub fn new(core: &'a CoreIndex, geo: &'a Index, set: &Path) -> io::Result<Self> {
        Ok(Self { core, records: CoreRecords::for_index(geo, set, core)?, boxes: Default::default(), prefix_keys: Default::default() })
    }

    pub fn search(&self, req: &SearchRequest) -> Result<Answer<'_>, String> {
        let expanded;
        let req = if req
            .langs
            .iter()
            .any(|l| l.split_once('-').is_some_and(|(base, _)| !req.langs.iter().any(|v| v == base)))
        {
            expanded = SearchRequest {
                langs: crate::request_params::languages(
                    &req.langs.join(","),
                    crate::request_params::LanguageInput::Explicit,
                )?,
                ..req.clone()
            };
            &expanded
        } else {
            req
        };
        req.require_limit().map_err(|e| e.to_string())?;
        if req.profile != self.core.areas.profile {
            return Err(format!("Profile not built: {}", req.profile.as_str()));
        }
        let mut answer = self.pass(req, Pass::First, 0)?;
        if req.mode == MatchMode::Photon && answer.results.is_empty() && answer.rounds < SEARCHES_MAX {
            let mut retry = self.pass(req, Pass::Typo, answer.rounds)?;
            retry.rounds += answer.rounds;
            retry.searches += answer.searches;
            answer = retry;
            if answer.results.is_empty() && req.policy().lenient_retry && answer.rounds < SEARCHES_MAX {
                let plans = self.lenient(req)?;
                if !plans.is_empty() {
                    let (results, rounds, searches) = self.execute(req, &plans, answer.rounds);
                    answer.results = results;
                    answer.rounds += rounds;
                    answer.searches += searches;
                    for r in &mut answer.results {
                        r.result.accuracy += LENIENT_PENALTY;
                        r.result.ranking += LENIENT_PENALTY;
                    }
                }
            }
        }
        Ok(answer)
    }

    fn pass(&self, req: &SearchRequest, pass: Pass, spent: usize) -> Result<Answer<'_>, String> {
        let plan = plan::read(req, self, pass).map_err(|e| e.to_string())?;
        let (results, rounds, searches) = self.execute(req, std::slice::from_ref(&plan), spent);
        Ok(Answer { results, plan, rounds, searches })
    }

    fn execute(&self, req: &SearchRequest, plans: &[SearchPlan], spent: usize) -> (Vec<PlaceMatch<'_>>, usize, usize) {
        let vectors: Vec<_> = plans
            .iter()
            .map(|plan| Vectors::new(self.core, &self.records, plan))
            .collect();
        let mut searches: Vec<_> =
            plans.iter().enumerate().flat_map(|(i, p)| p.searches.iter().map(move |s| (i, s))).collect();
        if plans.len() > 1 {
            searches.sort_by(|(_, a), (_, b)| a.penalty().total_cmp(&b.penalty()).then(a.prio().cmp(&b.prio())));
        }
        let mut rounds = Rounds::after(searches.first().map_or(0., |(_, s)| s.penalty()), spent);
        let count = searches.len();
        if let Some(v) = vectors.first().filter(|v| v.plan.reverse) {
            let results =
                v.reverse(req).map(|r| output::describe(&self.records, &self.boxes, req, r)).into_iter().collect();
            return (results, 0, 0);
        }
        let mut merged = Vec::<SearchResult>::new();
        let mut positions = HashMap::<_, usize>::new();
        let mut country_found = false;
        for (i, search) in searches {
            let vectors = &vectors[i];
            if !rounds.start(search.penalty()) {
                break;
            }
            let found = match search {
                Search::Place { data, .. } => vectors.places(req, search.penalty(), data, country_found),
                Search::Country { countries, penalty } => {
                    let found = vectors.countries(req, countries, *penalty);
                    country_found |= !found.is_empty();
                    found
                }
                // These searches use the street, postcode or category postings of the address sub-index.
                Search::Address { .. } | Search::Postcode { .. } | Search::Near { .. } | Search::Poi { .. } => {
                    Vec::new()
                }
            };
            for r in found {
                rounds.found(r.accuracy);
                let key = (r.target, r.housenumber.clone(), r.country_code);
                if let Some(&i) = positions.get(&key) {
                    let prev = &mut merged[i];
                    if r.accuracy < prev.accuracy {
                        prev.accuracy = r.accuracy;
                        prev.ranking = prev.accuracy - prev.importance;
                    }
                } else {
                    positions.insert(key, merged.len());
                    merged.push(r);
                }
            }
        }
        rank::pre_cut(&mut merged);
        let mut results: Vec<_> =
            merged.into_iter().map(|r| output::describe(&self.records, &self.boxes, req, r)).collect();
        output::finish(req, &mut results);
        (results, rounds.count, count)
    }

    fn lenient(&self, req: &SearchRequest) -> Result<Vec<SearchPlan>, String> {
        use crate::index::terms::{TermKind, TermSource};
        use crate::text::normalize::{normalized, transliterated};
        let phrases: Vec<Vec<_>> = req.q.split(',').map(|p| p.split_whitespace().collect()).collect();
        let total: usize = phrases.iter().map(Vec::len).sum();
        if !(LENIENT_MIN_WORDS..=QUERY_MAX_SLOTS).contains(&total) || req.q.chars().count() >= PHRASE_MAX_CHARS {
            return Ok(Vec::new());
        }
        let geographic = |word: &str| {
            let term = transliterated(&normalized(word));
            !self.core.terms.exact(TermKind::Country, &term).is_empty()
                || self.core.terms.exact(TermKind::Partial, &term).iter().any(|t| {
                    t.addr_count > 0
                        || t.postings.iter().filter_map(|p| self.core.terms.posting(*p)).any(|p| {
                            p.ids().any(|id| {
                                self.core
                                    .entities
                                    .get(id)
                                    .is_some_and(|e| matches!(e.kind(), EntityKind::Area | EntityKind::Place))
                            })
                        })
                })
        };
        let mut optional = Vec::new();
        for (i, phrase) in phrases.iter().enumerate() {
            // An explicit context phrase always keeps at least one geographic word.
            if i > 0 && !phrase.iter().any(|w| geographic(w)) {
                continue;
            }
            for (j, w) in phrase.iter().enumerate() {
                if !w.chars().any(char::is_numeric) && !geographic(w) {
                    optional.push((i, j));
                }
            }
        }
        let mut plans = Vec::new();
        let mut try_without = |a, b| -> Result<(), String> {
            let mut kept = Vec::new();
            for (i, phrase) in phrases.iter().enumerate() {
                let words = phrase
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| (i, *j) != a && Some((i, *j)) != b)
                    .map(|(_, w)| *w)
                    .collect::<Vec<_>>();
                if words.is_empty() {
                    return Ok(());
                }
                kept.push(words.join(" "));
            }
            let q = kept.join(", ");
            let p = plan::read(&SearchRequest { q, ..req.clone() }, self, Pass::Typo)
                .map_err(|e| e.to_string())?;
            if !p.searches.is_empty() {
                plans.push(p);
            }
            Ok(())
        };
        for (n, &a) in optional.iter().enumerate() {
            try_without(a, None)?;
            if total >= LENIENT_TWO_WORDS {
                for &b in &optional[..n] {
                    try_without(a, Some(b))?;
                }
            }
        }
        Ok(plans)
    }
}

#[derive(Default)]
struct Members {
    ranges: Vec<Range<u32>>,
    nodes: Vec<PlaceNode>,
}

struct Vectors<'a, 'g, 'p> {
    core: &'a CoreIndex,
    records: &'a CoreRecords<'g>,
    plan: &'p SearchPlan,
    address: RefCell<HashMap<TermId, Members>>,
    lists: Vec<PostingList<'a>>,
    by_term: Vec<Vec<usize>>,
    cursors: RefCell<Vec<PostingCursor<'a>>>,
}

impl<'a, 'g, 'p> Vectors<'a, 'g, 'p> {
    fn new(core: &'a CoreIndex, records: &'a CoreRecords<'g>, plan: &'p SearchPlan) -> Self {
        let mut lists = Vec::new();
        let mut indices = HashMap::<PostingRef, Option<usize>>::new();
        let by_term = plan.terms.iter().map(|term| term.postings.iter().filter_map(|p| {
            *indices.entry(*p).or_insert_with(|| {
                let list = core.terms.posting(*p)?;
                lists.push(list);
                Some(lists.len() - 1)
            })
        }).collect()).collect();
        let cursors = RefCell::new(lists.iter().map(|p| p.cursor()).collect());
        Self { core, records, plan, address: Default::default(), lists, by_term, cursors }
    }

    fn postings(&self, t: TermId) -> impl Iterator<Item = PostingList<'a>> + '_ {
        self.by_term[t.0 as usize].iter().map(|&i| self.lists[i])
    }

    fn members(&self, t: TermId) -> Members {
        let mut m = Members::default();
        let terms: Vec<_> = self.plan.partial_matches.get(&t)
            .map_or_else(|| vec![t], |members| members.iter().map(|m| m.term).collect());
        for list in terms.into_iter().flat_map(|t| self.postings(t)) {
            let mut cursor = list.cursor();
            let mut target = 0;
            while let Some(id) = cursor.advance_to(target) {
                target = id + 1;
                let Some(e) = self.core.entities.get(id) else { continue };
                // Within a chain the core orders rows by (kind, record). Once a
                // frequent word reaches POIs, the rest of that chain has no areas or nodes.
                if e.kind() == EntityKind::Poi && list.df >= SKIP_EVERY {
                    target = self.core.chains.end_of_chain(id).unwrap_or(target).max(target);
                    continue;
                }
                match e.kind() {
                    EntityKind::Area => m.ranges.extend(self.core.areas.ranges(e.record())),
                    EntityKind::Place => {
                        if let Some(n) = self.records.geo.place_node_record(e.record()).filter(|n| n.is_visible()) {
                            m.nodes.push(n);
                        }
                    }
                    _ => {}
                }
            }
        }
        m.ranges.sort_unstable_by_key(|r| r.start);
        let mut union = Vec::<Range<u32>>::new();
        for r in m.ranges {
            if let Some(prev) = union.last_mut().filter(|p| p.end >= r.start) {
                prev.end = prev.end.max(r.end);
            } else {
                union.push(r);
            }
        }
        m.nodes.sort_unstable_by(|a, b| a.lat.total_cmp(&b.lat));
        m.ranges = union;
        m
    }

    fn has(&self, id: u32, row: &EntityRecord, field: Field, term: TermId) -> bool {
        if field != Field::Address {
            let mut cursors = self.cursors.borrow_mut();
            if self.by_term[term.0 as usize].iter().any(|&i| cursors[i].advance_to(id) == Some(id)) {
                return true;
            }
        }
        if field == Field::Name {
            return false;
        }
        let mut cache = self.address.borrow_mut();
        let m = cache.entry(term).or_insert_with(|| self.members(term));
        let idx = m.ranges.partition_point(|r| r.end <= id);
        if m.ranges.get(idx).is_some_and(|r| r.contains(&id)) {
            return true;
        }
        let geo = self.records.geo;
        let (lat, lon) = row.point;
        let feature = PlaceFeature::Point(lat, lon);
        let mut boundaries = None;
        let reach = query_server::MAX_PLACE_FUZZY_HALF_SIDE_M / query_server::METRES_PER_DEGREE;
        let south = m.nodes.partition_point(|n| f64::from(n.lat) < lat - reach);
        let north = m.nodes.partition_point(|n| f64::from(n.lat) <= lat + reach);
        for node in &m.nodes[south..north] {
            if node.rank_address >= if row.rank_address == 0 { row.rank_search } else { row.rank_address }
                || query_server::place_node_covering(node, feature).is_none()
            {
                continue;
            }
            let gates = boundaries.get_or_insert_with(|| {
                geo.find_current_boundaries(&mut AdminScan::new(geo, lat, lon), row.country_code, feature)
            });
            if geo
                .find_places(feature, gates, gates.accepted_ranks, Some(node.name_id))
                .named_rows
                .iter()
                .any(|r| r.node.lat == node.lat && r.node.lng == node.lng && r.node.place_type == node.place_type)
            {
                return true;
            }
        }
        false
    }

    fn ranges(&self, data: &SearchData) -> Vec<Range<u32>> {
        let mut best = Vec::from_iter(std::iter::once(0..self.core.entities.len()));
        let mut size = self.core.entities.len();
        for lookup in &data.lookups {
            if lookup.field != Field::Address || lookup.kind == LookupKind::Any {
                continue;
            }
            for &t in &lookup.terms {
                let mut cache = self.address.borrow_mut();
                let m = cache.entry(t).or_insert_with(|| self.members(t));
                if m.nodes.is_empty() {
                    let n = m.ranges.iter().map(|r| r.end - r.start).sum();
                    if n < size {
                        best.clone_from(&m.ranges);
                        size = n;
                    }
                }
            }
        }
        best
    }

    fn field_cost(&self, id: u32, row: &EntityRecord, field: Field, t: TermId) -> Option<f64> {
        if let Some(members) = self.plan.partial_matches.get(&t) {
            return members
                .iter()
                .filter(|m| self.has(id, row, field, m.term))
                .map(|m| m.penalty)
                .min_by(f64::total_cmp);
        }
        self.has(id, row, field, t).then_some(0.)
    }

    fn match_cost(&self, id: u32, row: &EntityRecord, data: &SearchData) -> Option<f64> {
        let mut cost = 0.;
        for l in &data.lookups {
            let values = l.terms.iter().map(|&t| self.field_cost(id, row, l.field, t));
            cost += match l.kind {
                LookupKind::Any => values.flatten().min_by(f64::total_cmp)?,
                LookupKind::All | LookupKind::Restrict => values.sum::<Option<f64>>()?,
            };
        }
        for ranking in &data.rankings {
            cost += ranking
                .rankings
                .iter()
                .find(|r| r.terms.iter().all(|&t| self.has(id, row, ranking.field, t)))
                .map_or(ranking.default, |r| r.penalty);
        }
        Some(cost)
    }

    fn places(
        &self,
        req: &SearchRequest,
        penalty: f64,
        data: &SearchData,
        country_found: bool,
    ) -> Vec<SearchResult<'a>> {
        if !data.postcodes.0.is_empty() || (req.profile == Profile::Immich && !data.qualifiers.0.is_empty()) {
            return vec![];
        }
        // Every place reading has a name constraint, also when the address was estimated cheaper.
        let drivers = data
            .lookups
            .iter()
            .filter(|l| l.field == Field::Name)
            .map(|l| {
                if l.kind == LookupKind::Any {
                    l.terms.clone()
                } else {
                    l.terms.iter().min_by_key(|t| self.plan.terms[t.0 as usize].count).copied().into_iter().collect()
                }
            })
            .min_by_key(|terms: &Vec<TermId>| {
                terms.iter().map(|t| u64::from(self.plan.terms[t.0 as usize].count)).sum::<u64>()
            });
        let Some(drivers) = drivers else {
            return vec![];
        };
        let cap = if data.qualifiers.0.is_empty() { PLACE_CANDIDATES } else { QUALIFIED_CANDIDATES };
        let score = |id, row: &EntityRecord| {
            if country_found
                && (row.rank_address.min(row.rank_search) > MAX_ADDRESS_RANK
                    || row.rank_address.max(row.rank_search) <= COUNTRY_ADDRESS_RANK)
            {
                return None;
            }
            if !data.countries.0.is_empty()
                && (row.rank_address == COUNTRY_ADDRESS_RANK
                    || !data.countries.0.iter().any(|(cc, _)| Some(*cc) == row.country_code))
            {
                return None;
            }
            if !data.qualifiers.0.is_empty() && !data.qualifiers.0.iter().any(|(c, _)| *c == row.category) {
                return None;
            }
            let geographic = self.filter(req, id, row)?;
            Some(penalty + self.match_cost(id, row, data)? + geographic)
        };
        let ranges = self.ranges(data);
        let bias = req.bias.filter(|b| req.mode == MatchMode::Photon && b.zoom >= BIAS_MIN_ZOOM);
        let walk = bias.map(|b| {
            let mut ranked = self.records.geo.find_admin(b.lat, b.lon).ranked;
            ranked.sort_by_key(|p| std::cmp::Reverse(p.rank_address));
            bias_order(ranges.clone(), ranked.iter().map(|p| self.core.areas.ranges(p.slot).collect()))
        });
        let mut selected = BTreeMap::new();
        for t in drivers {
            for list in self.postings(t) {
                let tail_ceiling = bias.and_then(|b| {
                    // An entity outside a rank's membership can still be at the bias
                    // point. Its locality is at most one and its raw importance is
                    // bounded by the last stored head entry.
                    let last = list.head().last()?;
                    let raw = self.core.record(last, self.records)?.importance;
                    Some(rank::biased_importance(raw, (b.lat, b.lon), Some(b)).to_bits())
                });
                let ids = list.select(cap, &ranges, walk.as_deref(), tail_ceiling, |id| {
                    let row = self.core.record(id, self.records)?;
                    let cost = score(id, &row)?;
                    Some((rank::biased_importance(row.importance, row.point, bias).to_bits(), cost.to_bits()))
                });
                for (id, cost) in ids {
                    if selected.contains_key(&id) {
                        continue;
                    }
                    if let Some(row) = self.core.record(id, self.records) {
                        selected.insert(id, (rank::biased_importance(row.importance, row.point, bias),
                            self.result(req, id, row, f64::from_bits(cost))));
                    }
                }
            }
        }
        let mut selected: Vec<_> = selected.into_values().collect();
        selected.sort_by(|a, b| b.0.total_cmp(&a.0));
        selected.truncate(cap);
        let mut results: Vec<_> = selected.into_iter().map(|(_, r)| r).collect();
        if matches!(req.viewbox, None | Some(Viewbox::Preferred(_)))
            && self.plan.near.is_none()
            && data.qualifiers.0.is_empty()
        {
            rank::pre_cut(&mut results);
        }
        results.sort_by(|a, b| {
            let ordering = if self.plan.near.is_some() {
                b.importance.total_cmp(&a.importance)
            } else {
                a.ranking.total_cmp(&b.ranking)
            };
            ordering.then(a.accuracy.total_cmp(&b.accuracy))
        });
        results.truncate(req.fetch_limit());
        results
    }

    fn filter(&self, req: &SearchRequest, id: u32, row: &EntityRecord) -> Option<f64> {
        if req.layers.as_ref().is_some_and(|layers| !self.in_layers(id, row, layers))
            || (!req.categories.is_empty() && !req.categories.iter().any(|c| *c == row.category))
            || (!req.countries.is_empty() && !row.country_code.is_some_and(|cc| req.countries.contains(&cc)))
        {
            return None;
        }
        if !self.plan.reverse
            && self.plan.near.is_some_and(|n| (row.point.0 - n.lat).hypot(row.point.1 - n.lon) >= n.radius)
        {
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

    fn in_layers(&self, id: u32, row: &EntityRecord, layers: &std::collections::BTreeSet<Layer>) -> bool {
        if row.rank_address != POI_SEARCH_RANK {
            return layers.contains(&layer(row));
        }
        let address = layers.contains(&Layer::Address);
        let poi = layers.contains(&Layer::Poi);
        if poi && (address || !matches!(row.category.class.as_ref(), "place" | "building")) {
            return true;
        }
        address
            && self.core.entities.get(id).and_then(|e| self.records.poi_address(e)).is_some_and(|tags| {
                ["addr:housenumber", "addr:streetnumber", "addr:conscriptionnumber", "addr:housename"]
                    .iter()
                    .any(|k| tags.get(k).is_some())
            })
    }

    fn result(&self, req: &SearchRequest, id: u32, row: EntityRecord<'a>, accuracy: f64) -> SearchResult<'a> {
        let e = self.core.entities.get(id).expect("readable entity");
        let importance = match self.plan.near.filter(|_| !self.plan.reverse) {
            Some(n) => -(row.point.0 - n.lat).hypot(row.point.1 - n.lon),
            None => {
                rank::biased_importance(row.importance, row.point, req.bias.filter(|_| req.mode == MatchMode::Photon))
            }
        };
        SearchResult {
            kind: match e.kind() {
                EntityKind::Place => ResultKind::Place,
                EntityKind::Area => ResultKind::Area,
                _ => ResultKind::Poi,
            },
            target: Target::Entity(e),
            name: output::name(req, &row),
            point: row.point,
            category: row.category,
            country_code: row.country_code,
            rank_search: row.rank_search,
            rank_address: row.rank_address,
            importance,
            accuracy,
            ranking: accuracy - importance,
            bbox: row.bbox,
            osm: row.osm,
            housenumber: None,
        }
    }

    fn reverse(&self, req: &SearchRequest) -> Option<SearchResult<'a>> {
        use crate::{
            index::terms::{TermKind, TermSource},
            text::normalize::{name_normalized, transliterated},
        };
        let near = self.plan.near?;
        let geo = self.records.geo;
        let address = geo.query(near.lat, near.lon).address;
        let landmark = address.landmark.as_deref();
        if landmark.is_none() && (address.road.is_some() || address.house_number.is_some()) {
            return None;
        }
        let (name, rank) = match landmark {
            Some(name) => (name, None),
            None => {
                let row = address.rows.first()?;
                (row.name.as_ref(), Some(row.rank))
            }
        };
        let polygons = geo.find_admin(near.lat, near.lon).ranked;
        let term = transliterated(&name_normalized(name));
        let mut best = None;
        let mut distance = f64::INFINITY;
        for t in self.core.terms.exact(TermKind::Word, &term) {
            for list in t.postings.iter().filter_map(|p| self.core.terms.posting(*p)) {
                for id in list.ids() {
                    let Some(e) = self.core.entities.get(id) else { continue };
                    match e.kind() {
                        EntityKind::Poi if landmark.is_some() => {}
                        EntityKind::Place
                            if rank.is_some()
                                && geo.place_node_record(e.record()).is_some_and(|pn| {
                                    query_server::place_node_covering(&pn, PlaceFeature::Point(near.lat, near.lon))
                                        .is_some()
                                }) => {}
                        EntityKind::Area if rank.is_some() && polygons.iter().any(|p| p.slot == e.record()) => {}
                        _ => continue,
                    }
                    let Some(row) = self.core.record(id, self.records) else { continue };
                    let d = (row.point.0 - near.lat).hypot(row.point.1 - near.lon);
                    if rank.is_none_or(|r| r == row.rank_address)
                        && d < distance
                        && self.filter(req, id, &row).is_some()
                    {
                        distance = d;
                        best = Some(self.result(req, id, row, 0.));
                    }
                }
            }
        }
        best
    }

    fn countries(&self, req: &SearchRequest, countries: &plan::Weighted<[u8; 2]>, cost: f64) -> Vec<SearchResult<'a>> {
        let mut rows = BTreeMap::new();
        for (i, term) in self.plan.terms.iter().enumerate() {
            let TermInfo::Country(cc) = term.info else { continue };
            let Some(extra) = countries.penalty_of(&cc) else { continue };
            for list in self.postings(TermId(i as u32)) {
                for id in list.ids() {
                    let Some(row) = self.core.record(id, self.records) else { continue };
                    if row.rank_address == COUNTRY_ADDRESS_RANK && self.filter(req, id, &row).is_some() {
                        rows.insert(id, self.result(req, id, row, cost + extra));
                    }
                }
            }
        }
        rows.into_values().collect()
    }
}

// Area membership can overlap and excludes some ranks. Carry every unvisited
// part forward, including the final band outside the bias point's country.
fn bias_order(mut remaining: Vec<Range<u32>>, areas: impl IntoIterator<Item = Vec<Range<u32>>>) -> Vec<Range<u32>> {
    let mut visit = Vec::new();
    for area in areas {
        let mut rest = Vec::new();
        for r in remaining {
            let mut pos = r.start;
            let first = area.partition_point(|a| a.end <= pos);
            for a in area[first..].iter().take_while(|a| a.start < r.end) {
                let end = a.end.min(r.end);
                let start = a.start.max(pos);
                if start > pos {
                    rest.push(pos..start);
                }
                visit.push(start..end);
                pos = end;
            }
            if pos < r.end {
                rest.push(pos..r.end);
            }
        }
        remaining = rest;
    }
    visit.extend(remaining);
    visit
}

fn inside(b: BBox, (lat, lon): (f64, f64), growth: f64) -> bool {
    let (dy, dx) = ((b.max_lat - b.min_lat) * growth, (b.max_lon - b.min_lon) * growth);
    (b.min_lat - dy..=b.max_lat + dy).contains(&lat) && (b.min_lon - dx..=b.max_lon + dx).contains(&lon)
}

fn layer(row: &EntityRecord) -> Layer {
    match (row.rank_address, row.category.class.as_ref()) {
        (0, "railway") => Layer::Railway,
        (0, "natural" | "water" | "waterway") => Layer::Natural,
        (0, _) => Layer::Manmade,
        (POI_SEARCH_RANK, class) if class != "place" && class != "building" => Layer::Poi,
        _ => Layer::Address,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_cost_rounds_continue_after_round_fifteen_until_the_hard_cap() {
        let prices = [0.2; 51];
        let mut rounds = Rounds::after(prices[0], 0);
        let count = prices.into_iter().take_while(|&p| rounds.start(p)).count();
        assert_eq!(count, 50);
        let mut rounds = Rounds::after(0., 0);
        for _ in 0..16 {
            assert!(rounds.start(0.));
        }
        assert!(!rounds.start(0.1));
    }

    #[test]
    fn retries_only_spend_the_remaining_search_rounds() {
        let mut rounds = Rounds::after(0., SEARCHES_MAX - 2);
        assert!(rounds.start(0.));
        assert!(rounds.start(0.));
        assert!(!rounds.start(0.));
    }

    #[test]
    fn round_thresholds_are_inclusive_and_tighten_only_on_a_result() {
        for (result, ceiling) in [(None, 1.5), (Some(0.), 0.1), (Some(1.), 0.4)] {
            let mut rounds = Rounds::after(0., 0);
            assert!(rounds.start(0.));
            if let Some(accuracy) = result {
                rounds.found(accuracy);
            }
            assert!(rounds.start(ceiling));
            assert!(rounds.start(ceiling));
            assert!(!rounds.start(ceiling + 0.001));
        }
    }
}
#[cfg(test)]
mod bias_order_tests {
    use super::*;

    #[test]
    fn overlapping_bias_areas_visit_each_eligible_id_once_from_the_leaf_out() {
        let ranges = vec![0..10, 20..24];
        let ordered = bias_order(ranges, [vec![3..6, 21..22], vec![2..8, 9..12], vec![0..4, 8..11, 17..23]]);
        assert_eq!(ordered, [3..6, 21..22, 2..3, 6..8, 9..10, 0..2, 8..9, 20..21, 22..23, 23..24]);
    }
}
