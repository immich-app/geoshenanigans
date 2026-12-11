//! Executes the cheapest readings against the mapped core (Nominatim search/geocoder.py).
use crate::constants::*;
use super::lookup::PhraseLookups;

pub(super) mod cache;
mod prefix;
mod geography;
mod category;
mod lenient;
#[path = "address.rs"]
mod address;
#[path = "postcode.rs"]
mod postcode;
use crate::index::terms::{TermKind, TermSource};
#[cfg(test)]
pub(super) use prefix::{KEY_BUILDS, KEY_CACHE_LIMIT};

#[cfg(test)]
thread_local! { pub(super) static SUBSETS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(crate) static WAY_ADDRESS_SEEKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(crate) static HOUSE_PARENT_SCORES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { static CONTEXT_NODE_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static PLACE_WAY_SCORES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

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
    build::sources::Candidate,
    index::{
        entities::{BBox, EntityKind, EntityRecord, EntityRef},
        streets::AddrRecords,
        terms::{PostingRef, TermInfo},
        CoreIndex, CoreRecords, FullIndex, PostingCursor, PostingList, Sub,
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
};

pub struct CoreSearch<'a> {
    core: &'a CoreIndex,
    full: Option<(&'a FullIndex, AddrRecords<'a>)>,
    records: CoreRecords<'a>,
    boxes: output::AreaBoxes,
    descriptions: output::Descriptions,
    device_geography: cache::Cache<Vec<PostingRef>, geography::Geography, DEVICE_GEOGRAPHY_CACHE_SLOTS>,
    dictionary: prefix::DeviceTerms,
    prefix_keys: std::sync::Mutex<prefix::PrefixKeys>,
    geography: geography::Cache,
}

/// What `execute` gives: the results, the rounds and searches it ran, and whether a result
/// ended the searches past it (`ends_searches`).
type Executed<'a> = (Vec<PlaceMatch<'a>>, usize, usize, bool);

pub struct Answer<'a> {
    pub results: Vec<PlaceMatch<'a>>,
    pub plan: SearchPlan,
    pub rounds: usize,
    pub searches: usize,
    /// Whether a result of it ended the searches past it (`ends_searches`).
    pub settled: bool,
}

impl<'a> CoreSearch<'a> {
    pub fn new(core: &'a CoreIndex, geo: &'a Index, set: &Path) -> io::Result<Self> {
        // Every reading consults the special phrases; parsing them would delay the first request.
        super::phrases::Phrases::get();
        Ok(Self {
            core,
            full: None,
            records: CoreRecords::for_index(geo, set, core)?,
            boxes: Default::default(),
            descriptions: Default::default(),
            device_geography: Default::default(),
            dictionary: Default::default(),
            prefix_keys: Default::default(),
            geography: Default::default(),
        })
    }

    pub fn full(full: &'a FullIndex, geo: &'a Index, set: &Path) -> io::Result<Self> {
        let mut search = Self::new(&full.core, geo, set)?;
        search.full = Some((full, AddrRecords::open(geo, set, &full.addr)?));
        Ok(search)
    }

    fn describe<'s>(&'s self, req: &SearchRequest, r: SearchResult<'s>, id: Option<u32>) -> PlaceMatch<'s> {
        if req.profile == Profile::Immich && req.langs.is_empty() {
            let chain = id.map(|id| (&self.core.chains, id));
            return self.descriptions.describe(&self.records, &self.boxes, req, r, chain);
        }
        output::describe(&self.records, self.full.as_ref().map(|(f, ways)| (&f.addr, ways)), &self.boxes, req, r, None)
    }

    /// describe, knowing the result by the names the request without its languages (`unlocalized`,
    /// where `req` asks for some) shows it by too, which the rerank matches.
    fn describe_ranked<'s>(
        &'s self,
        req: &SearchRequest,
        unlocalized: Option<&SearchRequest>,
        r: SearchResult<'s>,
        id: Option<u32>,
    ) -> PlaceMatch<'s> {
        let plain = unlocalized
            .zip(r.unlocalized_name.clone())
            .map(|(plain, name)| self.describe(plain, SearchResult { name, unlocalized_name: None, ..r.clone() }, id));
        let mut described = self.describe(req, r, id);
        if let Some(plain) = plain {
            described.know_unlocalized(plain);
        }
        described
    }

    /// The street group of street way `way`: the first holding it of the postings of the way's
    /// names, the rarest first.
    fn street_of_way(&self, way: u32) -> Option<crate::index::entities::EntityRef> {
        use crate::index::streets::StreetIndex;
        let (full, records) = self.full.as_ref()?;
        let mut words: Vec<_> = records
            .way_name_keys(way)?
            .iter()
            .filter(|k| k[0] == TermKind::Word as u8)
            .flat_map(|k| full.addr.terms.exact(TermKind::Word, crate::build::streets::token(k)))
            .flat_map(|t| t.postings)
            .filter_map(|p| full.posting(p))
            .collect();
        // A token's postings split by the word it was made from: a rarer one can be another
        // country's spelling of the name, without this way's group.
        words.sort_by_key(|p| p.df);
        words.into_iter().find_map(|list| {
            list.ids()
                .filter_map(|id| full.addr.entities.get(id))
                .find(|&e| full.addr.ways(e).iter().any(|w| w.way == way))
        })
    }

    fn terms(&self) -> &dyn TermSource {
        self.full.as_ref().map_or(self as &dyn TermSource, |(full, _)| *full)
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
        let mut phrases = PhraseLookups::default();
        let mut answer = self.pass(req, Pass::First, 0, &mut phrases)?;
        if req.mode == MatchMode::Photon && !answer.settled && answer.rounds < SEARCHES_MAX {
            let mut retry = self.pass(req, Pass::Typo, answer.rounds, &mut phrases)?;
            retry.rounds += answer.rounds;
            retry.searches += answer.searches;
            answer = retry;
            if answer.results.is_empty() && answer.rounds < SEARCHES_MAX {
                self.lenient(req, &mut phrases, &mut answer)?;
            }
        }
        Ok(answer)
    }

    /// Whether `r`, which `search` found, ends the searches past it: any result but a small place
    /// (SMALL_PLACE_TYPES) found by its name alone, which ends none where the request's profile
    /// ranks it among what they find. Named with its area, a small place ends them as any result.
    fn ends_searches(&self, req: &SearchRequest, search: &Search, r: &SearchResult) -> bool {
        req.policy().small_places_end_searches
            || matches!(
                search,
                Search::Place { has_address_terms: true, .. } | Search::Address { has_address_terms: true, .. }
            )
            || !r
                .target
                .entity()
                .filter(|e| e.kind() == EntityKind::Place)
                .and_then(|e| self.records.geo.place_node_record(e.record()))
                .is_some_and(|p| SMALL_PLACE_TYPES.contains(&p.place_type))
    }

    fn pass(
        &self,
        req: &SearchRequest,
        pass: Pass,
        spent: usize,
        phrases: &mut PhraseLookups,
    ) -> Result<Answer<'_>, String> {
        let plan = plan::read_with_phrases(req, self.terms(), pass, phrases).map_err(|e| e.to_string())?;
        let (results, rounds, searches, settled) = self.execute(req, std::slice::from_ref(&plan), spent);
        Ok(Answer { results, plan, rounds, searches, settled })
    }

    fn execute(&self, req: &SearchRequest, plans: &[SearchPlan], spent: usize) -> Executed<'_> {
        self.execute_where(req, plans, spent, |_| true)
    }

    /// `execute` of the results `keep` takes: one it leaves out is no answer, but ends its round as
    /// any result does, so that no costlier search runs past it.
    fn execute_where(
        &self,
        req: &SearchRequest,
        plans: &[SearchPlan],
        spent: usize,
        keep: impl Fn(&SearchResult) -> bool,
    ) -> Executed<'_> {
        let vectors: Vec<_> = plans.iter().map(|_| std::cell::OnceCell::new()).collect();
        let addresses: Vec<_> = plans.iter().map(|_| std::cell::OnceCell::new()).collect();
        let address = |i: usize| addresses[i].get_or_init(|| Vectors::for_sub(self, &plans[i], Sub::Addr));
        let mut searches: Vec<_> =
            plans.iter().enumerate().flat_map(|(i, p)| p.searches.iter().map(move |s| (i, s))).collect();
        if plans.len() > 1 {
            searches.sort_by(|(_, a), (_, b)| a.penalty().total_cmp(&b.penalty()).then(a.prio().cmp(&b.prio())));
        }
        let mut rounds = Rounds::after(searches.first().map_or(0., |(_, s)| s.penalty()), spent);
        let count = searches.len();
        if let Some(plan) = plans.first().filter(|p| p.reverse) {
            let results: Vec<_> = Vectors::new(self, plan)
                .reverse(req)
                .filter(|r| keep(r))
                .map(|r| self.describe(req, r, None))
                .into_iter()
                .collect();
            let settled = !results.is_empty();
            return (results, 0, 0, settled);
        }
        let mut merged = Vec::<SearchResult>::new();
        let mut positions = HashMap::<_, usize>::new();
        let mut core_rows = HashMap::new();
        let mut country_found = false;
        let mut settled = false;
        for (i, search) in searches {
            if !rounds.start(search.penalty()) {
                break;
            }
            let vectors = vectors[i].get_or_init(|| Vectors::new(self, &plans[i]));
            let found = match search {
                Search::Place { data, .. } | Search::Address { data, .. }
                    if data.lookups.iter().any(|l| l.kind == LookupKind::Any && l.terms.is_empty()) =>
                {
                    continue;
                }
                Search::Address { data, expected_count, has_address_terms, .. }
                | Search::Place { data, expected_count, has_address_terms, .. }
                    if self.full.is_some() =>
                {
                    address::search(
                        vectors,
                        address(i),
                        address::Reading {
                            req,
                            data,
                            penalty: search.penalty(),
                            expected: *expected_count,
                            context: *has_address_terms,
                            country_found,
                        },
                    )
                }
                Search::Postcode { data, penalty } if self.full.is_some() => {
                    address(i).postcodes(vectors, req, data, *penalty)
                }
                Search::Place { data, .. } => vectors.places(req, search.penalty(), data, country_found, |id, e| {
                    core_rows.insert(e, id);
                }),
                Search::Country { countries, penalty } => {
                    let found = vectors.countries(req, countries, *penalty);
                    country_found |= !found.is_empty();
                    found
                }
                Search::Poi { qualifiers, countries, penalty } => vectors.poi(req, qualifiers, countries, *penalty),
                Search::Near { categories, base, penalty } if self.full.is_some() => {
                    vectors.near(address(i), req, categories, base, *penalty)
                }
                Search::Near { .. } | Search::Address { .. } | Search::Postcode { .. } => Vec::new(),
            };
            for r in found {
                let ends = self.ends_searches(req, search, &r);
                if ends {
                    rounds.found(r.accuracy);
                }
                if !keep(&r) {
                    continue;
                }
                settled |= ends;
                let key = (r.target.place_id(), r.housenumber.clone(), r.country_code);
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
        let unlocalized = (!req.langs.is_empty()).then(|| SearchRequest { langs: Vec::new(), ..req.clone() });
        let mut results: Vec<_> = merged
            .into_iter()
            .map(|r| {
                let id = r.target.entity().and_then(|e| core_rows.get(&e).copied());
                self.describe_ranked(req, unlocalized.as_ref(), r, id)
            })
            .collect();
        output::finish(req, &mut results);
        (results, rounds.count, count, settled)
    }
}

#[derive(Default)]
struct Members<'a> {
    geography: std::sync::Arc<geography::Geography>,
    parent_word: Option<PostingCursor<'a>>,
    way_matches: HashMap<u32, bool>,
    direct: Vec<PostingCursor<'a>>,
    last_block: Option<(u32, bool)>,
}

impl Members<'_> {
    fn within_area(&self, id: u32) -> bool {
        let i = self.geography.ranges.partition_point(|r| r.end <= id);
        self.geography.ranges.get(i).is_some_and(|r| r.contains(&id))
    }
}

struct PlaceScore {
    id: u32,
    walk_importance: f64,
    settlement: bool,
    deferred_base: Option<f64>,
    accuracy: f64,
    importance: f64,
}

impl PlaceScore {
    fn ranking(&self) -> f64 {
        self.accuracy - self.importance
    }
}

struct Vectors<'a, 'g, 'p> {
    engine: &'a CoreSearch<'g>,
    sub: Sub,
    plan: &'p SearchPlan,
    address: Vec<std::cell::OnceCell<RefCell<Members<'a>>>>,
    empty_street_terms: std::cell::Cell<usize>,
    street_spellings: Vec<std::cell::OnceCell<Vec<super::lookup::Token>>>,
    lists: Vec<PostingList<'a>>,
    by_term: Vec<Vec<usize>>,
    prefix_members: std::cell::OnceCell<Option<Vec<u32>>>,
    #[cfg(test)]
    ordinary_name_ranges: bool,
    cursors: RefCell<Vec<PostingCursor<'a>>>,
}
#[cfg(test)]
thread_local! { static VECTOR_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(super) static MATCH_COSTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl<'a, 'g, 'p> Vectors<'a, 'g, 'p> {
    fn new(engine: &'a CoreSearch<'g>, plan: &'p SearchPlan) -> Self {
        Self::for_sub(engine, plan, Sub::Core)
    }

    fn for_sub(engine: &'a CoreSearch<'g>, plan: &'p SearchPlan, sub: Sub) -> Self {
        #[cfg(test)]
        VECTOR_BUILDS.with(|n| n.set(n.get() + 1));
        let core = engine.core;
        let mut lists = Vec::new();
        let mut indices = HashMap::<PostingRef, Option<usize>>::new();
        let by_term = plan
            .terms
            .iter()
            .map(|term| {
                term.postings
                    .iter()
                    .filter_map(|p| {
                        *indices.entry(*p).or_insert_with(|| {
                            let list = match (sub, p.sub) {
                                (Sub::Core, Sub::Core) => core.terms.posting(*p)?,
                                (Sub::Core, Sub::AddrX) | (Sub::Addr, Sub::Addr) => {
                                    engine.full.as_ref()?.0.posting(*p)?
                                }
                                _ => return None,
                            };
                            lists.push(list);
                            Some(lists.len() - 1)
                        })
                    })
                    .collect()
            })
            .collect();
        let cursors = RefCell::new(lists.iter().map(|p| p.cursor()).collect());
        Self {
            engine,
            sub,
            plan,
            address: (0..plan.terms.len()).map(|_| Default::default()).collect(),
            empty_street_terms: Default::default(),
            street_spellings: if sub == Sub::Addr && !plan.partial_matches.is_empty() {
                (0..plan.terms.len()).map(|_| Default::default()).collect()
            } else {
                Vec::new()
            },
            lists,
            by_term,
            cursors,
            prefix_members: Default::default(),
            #[cfg(test)]
            ordinary_name_ranges: false,
        }
    }

    fn postings(&self, t: TermId) -> impl Iterator<Item = PostingList<'a>> + '_ {
        self.by_term[t.0 as usize].iter().map(|&i| self.lists[i])
    }

    fn address_members(&self, term: TermId) -> std::cell::RefMut<'_, Members<'a>> {
        self.address[term.0 as usize].get_or_init(|| RefCell::new(self.members(term))).borrow_mut()
    }

    fn members(&self, t: TermId) -> Members<'a> {
        let mut m = Members::default();
        let terms: Vec<_> = self
            .plan
            .partial_matches
            .get(&t)
            .map_or_else(|| vec![t], |members| members.iter().map(|m| m.term).collect());
        let areas = if let Some((full, _)) = &self.engine.full {
            let dict = if self.sub == Sub::Core { &full.addr.cross } else { &full.addr.terms };
            for t in &terms {
                let term = &self.plan.terms[t.0 as usize];
                if term.kind == TermKind::Partial {
                    for posting in dict.exact(TermKind::AddressWord, &term.token).into_iter().flat_map(|t| t.postings) {
                        if let Some(list) = dict.posting(posting) {
                            m.direct.push(list.cursor());
                        }
                    }
                }
            }
            let term = &self.plan.terms[t.0 as usize];
            if term.kind == TermKind::Word {
                // The explicit address postings hold partials. A filed parent's complete name
                // must contain each of its words; the rarest one bounds verification.
                m.parent_word = term
                    .token
                    .split_whitespace()
                    .flat_map(|word| dict.exact(TermKind::AddressWord, word))
                    .flat_map(|t| t.postings)
                    .filter_map(|p| dict.posting(p))
                    .min_by_key(|p| p.df)
                    .map(|p| p.cursor());
            }
            if self.sub == Sub::Core {
                &full.core.areas
            } else {
                &full.addr.areas
            }
        } else {
            &self.engine.core.areas
        };
        let mut offsets: Vec<_> = terms
            .iter()
            .flat_map(|t| &self.plan.terms[t.0 as usize].postings)
            .filter(|p| p.sub == Sub::Core)
            .map(|p| p.offset)
            .collect();
        offsets.sort_unstable();
        offsets.dedup();
        let filed = m.parent_word.is_some();
        let (core, geo) = (self.engine.core, self.engine.records.geo);
        let ranges = |slots: &mut dyn Iterator<Item = u32>| areas.union(slots);
        m.geography = if self.engine.full.is_some() {
            let parts = offsets
                .iter()
                .map(|&offset| {
                    self.engine
                        .geography
                        .get((offset, filed), |offset, filed| geography::Places::read(core, geo, &[offset], filed))
                })
                .collect();
            std::sync::Arc::new(geography::Geography::compose(parts, ranges))
        } else {
            let key: Vec<_> = offsets.iter().map(|&offset| PostingRef { sub: Sub::Core, offset }).collect();
            if let Some(hit) = self.engine.device_geography.get(&key) {
                hit
            } else {
                let geography =
                    geography::Geography::single(geography::Places::read(core, geo, &offsets, filed), ranges);
                let bytes = geography.device_bytes() + key.capacity() * size_of::<PostingRef>();
                if bytes <= DEVICE_GEOGRAPHY_ENTRY_BYTES {
                    self.engine.device_geography.put(key, geography)
                } else {
                    std::sync::Arc::new(geography)
                }
            }
        };
        if self.sub == Sub::Addr && m.geography.ranges.is_empty() && !m.geography.has_nodes() {
            self.empty_street_terms.set(self.empty_street_terms.get() + 1);
        }
        m
    }

    fn explicit_has(&self, id: u32, term: TermId, m: &mut Members) -> bool {
        #[cfg(test)]
        if self.sub == Sub::Addr
            && (!m.direct.is_empty() || m.parent_word.is_some())
            && self.engine.full.as_ref().is_some_and(|(f, _)| f.addr.entities.kind(id) == Some(EntityKind::Street))
        {
            WAY_ADDRESS_SEEKS.with(|n| n.set(n.get() + 1));
        }
        m.direct.iter_mut().any(|p| p.advance_to(id) == Some(id)) || self.filed_has(id, term, m)
    }

    fn filed_has(&self, id: u32, term: TermId, m: &mut Members) -> bool {
        if m.parent_word.as_mut().is_none_or(|p| p.advance_to(id) != Some(id)) {
            return false;
        }
        let Some((full, _)) = &self.engine.full else { return false };
        let entities = if self.sub == Sub::Core { &full.core.entities } else { &full.addr.entities };
        let parent = entities.get(id).and_then(|e| full.addr.filing(e)?.parent);
        match parent {
            Some(crate::index::streets::FiledParent::Way(way)) => *m.way_matches.entry(way).or_insert_with(|| {
                let t = &self.plan.terms[term.0 as usize];
                self.engine.filed_way_matches(way, t.kind, &t.token)
            }),
            Some(crate::index::streets::FiledParent::Place(e)) => m.geography.holds_parent(e),
            None => false,
        }
    }

    fn has<'c>(&self, id: u32, candidate: &impl Fn() -> Option<&'c Candidate>, field: Field, term: TermId) -> bool {
        if field != Field::Address {
            let mut cursors = self.cursors.borrow_mut();
            if self.by_term[term.0 as usize].iter().any(|&i| cursors[i].advance_to(id) == Some(id)) {
                return true;
            }
        }
        if field == Field::Name {
            return false;
        }
        let mut m = self.address_members(term);
        if m.within_area(id) {
            return true;
        }
        if self.explicit_has(id, term, &mut m) {
            return true;
        }
        if !m.geography.has_nodes() {
            return false;
        }
        if let Some(bounds) = &self.engine.core.point_bounds {
            let block = id / POINT_BLOCK_ROWS;
            if m.last_block.is_none_or(|(last, _)| last != block) {
                let possible = bounds
                    .get(block)
                    .is_none_or(|b| m.geography.node_sets().iter().any(|nodes| node_can_reach(nodes, b)));
                m.last_block = Some((block, possible));
            }
            if m.last_block == Some((block, false)) {
                return false;
            }
        }
        let Some(row) = candidate() else { return false };
        let Some((lat, lon)) = row.point(&self.engine.records) else { return false };
        self.near_node(
            m.geography.node_sets(),
            (lat, lon),
            if row.rank_address == 0 { row.rank_search } else { row.rank_address },
            || row.country(&self.engine.records),
        )
    }

    fn near_node(
        &self,
        sets: geography::NodeSets,
        (lat, lon): (f64, f64),
        rank: u8,
        country: impl Fn() -> Option<[u8; 2]>,
    ) -> bool {
        let geo = self.engine.records.geo;
        let feature = PlaceFeature::Point(lat, lon);
        let mut boundaries = None;
        let reach = query_server::MAX_PLACE_FUZZY_HALF_SIDE_M / query_server::METRES_PER_DEGREE;
        for nodes in sets.iter() {
            let south = nodes.partition_point(|n| f64::from(n.lat) < lat - reach);
            let north = nodes.partition_point(|n| f64::from(n.lat) <= lat + reach);
            for node in &nodes[south..north] {
                if node.rank_address >= rank || query_server::place_node_covering(node, feature).is_none() {
                    continue;
                }
                let gates = boundaries.get_or_insert_with(|| {
                    geo.find_current_boundaries(&mut AdminScan::new(geo, lat, lon), country(), feature)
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
        }
        false
    }

    fn ranges(&self, data: &SearchData) -> Vec<Range<u32>> {
        let mut best = Vec::from_iter(std::iter::once(0..self.engine.core.entities.len()));
        let mut size = self.engine.core.entities.len();
        for lookup in &data.lookups {
            if lookup.field != Field::Address || lookup.kind == LookupKind::Any {
                continue;
            }
            for &t in &lookup.terms {
                let m = self.address_members(t);
                if !m.geography.has_nodes() && m.direct.is_empty() && m.parent_word.is_none() {
                    let n = m.geography.ranges.iter().map(|r| r.end - r.start).sum();
                    if n < size {
                        best.clone_from(&m.geography.ranges);
                        size = n;
                    }
                }
            }
        }
        best
    }

    fn possible_street_address(&self, term: TermId) -> bool {
        self.address[term.0 as usize].get().is_none_or(|known| {
            let m = known.borrow();
            !m.geography.ranges.is_empty() || m.geography.has_nodes()
        })
    }

    fn field_cost(
        &self,
        has: &impl Fn(Field, TermId) -> bool,
        prefix_cost: &impl Fn(&str, &str, bool, bool) -> Option<f64>,
        field: Field,
        t: TermId,
        street: bool,
    ) -> Option<f64> {
        if let Some(members) = self.plan.partial_matches.get(&t) {
            let cache = (street && field == Field::Address).then(|| &self.street_spellings[t.0 as usize]);
            let stored =
                cache.and_then(|c| c.get()).unwrap_or(members).iter().find(|m| has(field, m.term)).map(|m| m.penalty);
            if stored == Some(0.) {
                return stored;
            }
            if let Some(cache) = cache {
                // Untested geographic alternatives stay eligible on later ways.
                cache
                    .get_or_init(|| members.iter().copied().filter(|m| self.possible_street_address(m.term)).collect());
            }
            let term = &self.plan.terms[t.0 as usize];
            if field != Field::Address && term.info == TermInfo::CandidatePrefix {
                let numeric = term.token.chars().all(|c| crate::text::normalize::decimal_digit(c).is_some());
                return stored
                    .into_iter()
                    .chain(prefix_cost(&term.token, &term.lookup_word, numeric, false))
                    .min_by(f64::total_cmp);
            }
            return stored;
        }
        has(field, t).then_some(0.)
    }

    fn match_cost<'c>(
        &self,
        id: u32,
        row: &impl Fn() -> Option<&'c Candidate>,
        data: &SearchData,
        prefix_cost: &impl Fn(&str, &str, bool, bool) -> Option<f64>,
    ) -> Option<f64> {
        #[cfg(test)]
        MATCH_COSTS.with(|n| n.set(n.get() + 1));
        self.cost_by(data, &data.rankings, false, &|field, t| self.has(id, row, field, t), prefix_cost)
    }

    fn cost_by(
        &self,
        data: &SearchData,
        rankings: &[plan::FieldRanking],
        street: bool,
        has: &impl Fn(Field, TermId) -> bool,
        prefix_cost: &impl Fn(&str, &str, bool, bool) -> Option<f64>,
    ) -> Option<f64> {
        let lookup_cost = |l: &plan::FieldLookup| {
            let values = l.terms.iter().map(|&t| self.field_cost(has, prefix_cost, l.field, t, street));
            match l.kind {
                LookupKind::Any => values.flatten().min_by(f64::total_cmp),
                LookupKind::All | LookupKind::Restrict => values.sum::<Option<f64>>(),
            }
        };
        // A selective address driver can reject the row before expanding a restricted name.
        let mut address_cost = None;
        if !self.plan.partial_matches.is_empty() {
            if let Some(first) = data.lookups.first().filter(|l| l.field == Field::Address) {
                if data.lookups.iter().any(|l| {
                    l.field == Field::Name
                        && l.kind == LookupKind::Restrict
                        && l.terms.iter().any(|t| self.plan.partial_matches.contains_key(t))
                }) {
                    address_cost = Some(lookup_cost(first)?);
                }
            }
        }
        let mut cost = 0.;
        let mut name_cost = 0.;
        for l in data
            .lookups
            .iter()
            .filter(|l| l.field == Field::Name)
            .chain(data.lookups.iter().filter(|l| l.field != Field::Name))
        {
            let extra = if l.field == Field::Name {
                lookup_cost(l)?
            } else {
                address_cost.take().or_else(|| lookup_cost(l))?
            };
            if l.field == Field::Name && data.name_prefix.is_some() {
                name_cost += extra;
            } else {
                cost += extra;
            }
        }
        for ranking in rankings {
            let matched = ranking.rankings.iter().find(|r| r.terms.iter().all(|&t| has(ranking.field, t)));
            if let Some(prefix) = data.name_prefix.as_ref().filter(|_| ranking.field == Field::Name) {
                // A complete matching spelling replaces the partial-name fallback and all its spelling costs.
                let known = matched.map_or(ranking.default + name_cost, |r| r.penalty);
                cost += if known <= prefix.in_word {
                    known
                } else {
                    prefix_cost(&prefix.token, &prefix.lookup, prefix.numeric, true)
                        .map_or(known, |p| known.min(p + prefix.in_word))
                };
            } else {
                cost += matched.map_or(ranking.default, |r| r.penalty);
            }
        }
        Some(cost)
    }

    fn drivers(&self, data: &SearchData) -> Option<Vec<TermId>> {
        data.lookups
            .iter()
            .filter(|l| l.field == Field::Name)
            .map(|l| {
                if l.kind == LookupKind::Any {
                    l.terms.clone()
                } else {
                    l.terms
                        .iter()
                        .min_by_key(|t| {
                            let term = &self.plan.terms[t.0 as usize];
                            (term.info == TermInfo::CandidatePrefix, term.count)
                        })
                        .copied()
                        .into_iter()
                        .collect()
                }
            })
            .min_by_key(|terms: &Vec<TermId>| {
                (
                    terms.iter().any(|t| self.plan.terms[t.0 as usize].info == TermInfo::CandidatePrefix),
                    terms.iter().map(|t| u64::from(self.plan.terms[t.0 as usize].count)).sum::<u64>(),
                )
            })
    }

    /// A narrow intersection lets the posting walk seek directly to possible rows,
    /// retaining its usual head order, scoring and candidate limits.
    fn required_name_ranges(&self, data: &SearchData, drivers: &[TermId]) -> Option<Vec<Range<u32>>> {
        #[cfg(test)]
        if self.ordinary_name_ranges {
            return None;
        }
        let &[driver] = drivers else { return None };
        if data.lookups.iter().any(|l| l.field != Field::Name || l.kind == LookupKind::Any) {
            return None;
        }
        let terms = || data.lookups.iter().flat_map(|l| l.terms.iter().copied());
        if terms().count() < 2 {
            return None;
        }
        let rows: usize = self.postings(driver).map(|p| p.df as usize).sum();
        if rows < PREFIX_FILTER_DRIVER_MIN as usize {
            return None;
        }
        let limit = (rows / PREFIX_FILTER_DRIVER_PER_KEY).min(PREFIX_FILTER_ROWS);
        let ranges = |ids: &[u32]| {
            ids.chunk_by(|a, b| a.checked_add(1) == Some(*b))
                .map(|run| run[0]..run.last().unwrap() + 1)
                .collect()
        };
        if let Some(t) = terms().find(|t| self.plan.terms[t.0 as usize].info == TermInfo::CandidatePrefix) {
            let term = &self.plan.terms[t.0 as usize];
            // Typo alternatives can match outside the final word's literal prefix.
            if t == driver
                || self.by_term[driver.0 as usize].len() != 1
                || self.plan.partial_matches.get(&t)?.iter().any(|m| {
                    !self.plan.terms[m.term.0 as usize].token.starts_with(&term.token)
                })
            {
                return None;
            }
            let ids = self.possible_prefix_members(&term.token, rows)?;
            return (ids.len() <= limit).then(|| ranges(ids));
        }
        // Each spelling walks its own posting. A shared intersection can span
        // several candidate windows while still saving work across those walks.
        let lists = self.by_term[driver.0 as usize].len();
        let budget = if lists > 1 { PLACE_CANDIDATES.max(limit / lists) } else { PLACE_CANDIDATES };
        let limit = limit.min(budget);
        let ids: Vec<_> = self.candidate_ids(data).take(limit + 1).collect();
        (ids.len() <= limit).then(|| ranges(&ids))
    }

    fn possible_prefix_members(&self, token: &str, rows: usize) -> Option<&[u32]> {
        self.prefix_members
            .get_or_init(|| {
                self.engine.core.terms.prefix_members(
                    token,
                    PREFIX_FILTER_KEYS.min(rows / PREFIX_FILTER_DRIVER_PER_KEY),
                    PREFIX_FILTER_ROWS,
                )
            })
            .as_deref()
    }

    fn places(
        &self,
        req: &SearchRequest,
        penalty: f64,
        data: &SearchData,
        country_found: bool,
        mut remember: impl FnMut(u32, EntityRef),
    ) -> Vec<SearchResult<'a>> {
        let mut selected = self.place_scores(req, penalty, data, country_found, false);
        let window = matches!(req.viewbox, None | Some(Viewbox::Preferred(_)))
            && self.plan.near.is_none()
            && data.qualifiers.0.is_empty();
        let order = |a: &PlaceScore, b: &PlaceScore| {
            let cmp = if self.plan.near.is_some() {
                b.importance.total_cmp(&a.importance)
            } else {
                a.ranking().total_cmp(&b.ranking())
            };
            cmp.then(a.accuracy.total_cmp(&b.accuracy))
                .then(b.walk_importance.total_cmp(&a.walk_importance))
                .then(b.settlement.cmp(&a.settlement))
                .then(a.id.cmp(&b.id))
        };
        selected.sort_by(order);
        let limit = req.fetch_limit();
        let mut checks_left = limit.saturating_add(PREFIX_CHECK_MARGIN);
        let mut confirmed = Vec::<(PlaceScore, EntityRecord<'a>)>::new();
        for mut r in selected {
            if confirmed.first().is_some_and(|(best, _)| window && r.ranking() >= best.ranking() + RESULT_WINDOW)
                || (confirmed.len() == limit && !order(&r, &confirmed.last().unwrap().0).is_lt())
            {
                break;
            }
            if let Some(base) = r.deferred_base {
                if checks_left == 0 {
                    break;
                }
                checks_left -= 1;
                let projection = std::cell::OnceCell::new();
                let candidate =
                    || projection.get_or_init(|| self.engine.core.candidate(r.id, &self.engine.records)).as_ref();
                let keys = std::cell::OnceCell::new();
                let Some(cost) = self.match_cost(r.id, &candidate, data, &|token, lookup, numeric, whole| {
                    let bytes = keys.get_or_init(|| self.engine.prefix_keys(r.id, false)).as_deref()?;
                    CoreSearch::candidate_prefix_cost(bytes, token, lookup, numeric, whole)
                }) else {
                    continue;
                };
                r.accuracy = base + cost;
            }
            let pos = confirmed.partition_point(|(v, _)| !order(v, &r).is_gt());
            if pos < limit {
                let Some(record) = self.result_record(req, r.id) else { continue };
                confirmed.insert(pos, (r, record));
                confirmed.truncate(limit);
            }
        }
        if window {
            if let Some((best, _)) = confirmed.first() {
                let end = best.ranking() + RESULT_WINDOW;
                confirmed.retain(|(r, _)| r.ranking() < end);
            }
        }
        confirmed
            .into_iter()
            .map(|(r, record)| {
                let result = self.result(req, r.id, record, r.accuracy);
                if let Target::Entity(e) = result.target {
                    remember(r.id, e);
                }
                result
            })
            .collect()
    }

    fn place_scores(
        &self,
        req: &SearchRequest,
        penalty: f64,
        data: &SearchData,
        country_found: bool,
        joined: bool,
    ) -> Vec<PlaceScore> {
        if !data.postcodes.0.is_empty() || (req.profile == Profile::Immich && !data.qualifiers.0.is_empty()) {
            return vec![];
        }
        // Every place reading has a name constraint, also when the address was estimated cheaper.
        let drivers = self.drivers(data);
        let Some(drivers) = drivers else {
            return vec![];
        };
        let cap = if data.qualifiers.0.is_empty() { PLACE_CANDIDATES } else { QUALIFIED_CANDIDATES };
        let bias = req.bias.filter(|b| req.mode == MatchMode::Photon && b.zoom >= BIAS_MIN_ZOOM);
        let request_filters = req.layers.is_some()
            || !req.categories.is_empty()
            || !req.countries.is_empty()
            || req.viewbox.is_some()
            || self.plan.near.is_some();
        let prefix = data
            .lookups
            .iter()
            .filter(|l| l.field == Field::Name)
            .flat_map(|l| &l.terms)
            .map(|t| &self.plan.terms[t.0 as usize])
            .find(|t| t.info == TermInfo::CandidatePrefix);
        let score = |id, members: Option<&[u32]>, confirm: bool| {
            let projection = std::cell::OnceCell::new();
            let candidate = || projection.get_or_init(|| self.engine.core.candidate(id, &self.engine.records)).as_ref();
            let prefix_possible = members.is_none_or(|ids| ids.binary_search(&id).is_ok());
            let deferred = std::cell::Cell::new(false);
            let cost = self.match_cost(id, &candidate, data, &|_, _, _, _| {
                if confirm && prefix_possible {
                    deferred.set(true);
                    Some(0.)
                } else {
                    None
                }
            })?;
            if country_found {
                let row = candidate()?;
                if row.rank_address.min(row.rank_search) > MAX_ADDRESS_RANK
                    || row.rank_address.max(row.rank_search) <= COUNTRY_ADDRESS_RANK
                {
                    return None;
                }
            }
            if !data.countries.0.is_empty() {
                let row = candidate()?;
                if row.rank_address == COUNTRY_ADDRESS_RANK
                    || !data.countries.0.iter().any(|(cc, _)| Some(*cc) == row.country(&self.engine.records))
                {
                    return None;
                }
            }
            if !data.qualifiers.0.is_empty() {
                let row = candidate()?;
                if !row
                    .categories(&self.engine.records)
                    .any(|c| data.qualifiers.0.iter().any(|(wanted, _)| *wanted == c))
                {
                    return None;
                }
            }
            let base = if request_filters { penalty + self.filter(req, candidate()?)? } else { penalty };
            let accuracy = base + cost;
            let poi_only = projection.get().is_none() && self.engine.core.entities.kind(id) == Some(EntityKind::Poi);
            let (units, settlement) = if poi_only {
                (self.engine.records.poi_posting_importance(self.engine.core.entities.get(id)?)?, false)
            } else {
                let row = candidate()?;
                (row.importance, req.profile == Profile::Immich && row.settlement(&self.engine.core.areas))
            };
            let raw = f64::from(units) * IMP_UNIT;
            let importance = match bias {
                Some(b) => rank::biased_importance(raw, candidate()?.point(&self.engine.records)?, Some(b)),
                None => raw,
            };
            let result_imp = match self.plan.near {
                Some(n) => {
                    let (lat, lon) = candidate()?.point(&self.engine.records)?;
                    -(lat - n.lat).hypot(lon - n.lon)
                }
                None => importance,
            };
            let priority = (importance.to_bits(), settlement);
            Some((
                priority,
                (
                    priority,
                    accuracy.to_bits(),
                    result_imp.to_bits(),
                    deferred.get().then(|| base.to_bits()),
                ),
            ))
        };
        let single_name = matches!(data.lookups.as_slice(), [lookup]
            if lookup.field == Field::Name && (lookup.terms.len() == 1 || lookup.kind == LookupKind::Any));
        if joined && !single_name {
            let ids: Vec<_> = self.candidate_ids(data).collect();
            let mut scored = Vec::new();
            let score_id = |id| {
                let (_, ((walk, settlement), accuracy, importance, _)) = score(id, None, false)?;
                Some(PlaceScore {
                    id,
                    walk_importance: f64::from_bits(walk),
                    settlement,
                    accuracy: f64::from_bits(accuracy),
                    importance: f64::from_bits(importance),
                    deferred_base: None,
                })
            };
            if bias.is_none() && ids.len() > cap {
                let mut ranked = Vec::with_capacity(ids.len());
                self.engine.core.rank_candidates(&ids, &self.engine.records, |id, units| {
                    ranked.push((std::cmp::Reverse(units), id))
                });
                ranked.sort_unstable();
                for group in ranked.chunk_by(|a, b| a.0 == b.0) {
                    let start = scored.len();
                    let room = cap - start;
                    let mut matches = group.iter().filter_map(|&(_, id)| score_id(id));
                    scored.extend(matches.by_ref().take(room));
                    if scored.len() < cap {
                        continue;
                    }
                    if req.profile == Profile::Immich && group.len() > room {
                        // Only later settlements at the last admitted importance can displace a row.
                        let replaceable = scored[start..].iter().filter(|r| !r.settlement).count();
                        scored.extend(matches.filter(|r| r.settlement).take(replaceable));
                        scored[start..].sort_unstable_by_key(|r| (!r.settlement, r.id));
                        scored.truncate(cap);
                    }
                    break;
                }
            } else {
                scored.extend(ids.into_iter().filter_map(score_id));
                if scored.len() > cap {
                    scored.select_nth_unstable_by(cap, |a, b| {
                        b.walk_importance.total_cmp(&a.walk_importance)
                            .then(b.settlement.cmp(&a.settlement))
                            .then(a.id.cmp(&b.id))
                    });
                    scored.truncate(cap);
                }
            }
            return scored;
        }
        let ranges = if req.profile == Profile::Immich && bias.is_none() {
            self.required_name_ranges(data, &drivers)
        } else {
            None
        }
        .unwrap_or_else(|| self.ranges(data));
        let walk = bias.map(|b| {
            let mut ranked = self.engine.records.geo.find_admin(b.lat, b.lon).ranked;
            ranked.sort_by_key(|p| std::cmp::Reverse(p.rank_address));
            bias_order(ranges.clone(), ranked.iter().map(|p| self.engine.core.areas.ranges(p.slot).collect()))
        });
        let single = drivers.len() == 1 && self.by_term[drivers[0].0 as usize].len() == 1;
        let ordered_head = req.profile == Profile::Immich && single && bias.is_none() && self.plan.near.is_none();
        let mut selected = BTreeMap::new();
        for t in drivers {
            for list in self.postings(t) {
                let members = prefix
                    .filter(|_| {
                        list.df >= PREFIX_FILTER_DRIVER_MIN
                            && self.plan.terms[t.0 as usize].info != TermInfo::CandidatePrefix
                    })
                    .and_then(|term| self.possible_prefix_members(&term.token, list.df as usize));
                let tail_ceiling = bias.and_then(|b| {
                    // An entity outside a rank's membership can still be at the bias
                    // point. Its locality is at most one and its raw importance is
                    // bounded by the last stored head entry.
                    let last = list.head().last()?;
                    let raw = f64::from(self.engine.core.candidate_importance(last, &self.engine.records)?) * IMP_UNIT;
                    Some((rank::biased_importance(raw, (b.lat, b.lon), Some(b)).to_bits(), true))
                });
                // No tail row can have lower accuracy than the reading penalty.
                // At that floor, the stored posting order breaks every tie.
                let mut proven = std::collections::HashSet::new();
                let complete = |id: u32, &(_, accuracy, _, deferred): &((u64, bool), u64, u64, Option<u64>)| {
                    ordered_head
                        && accuracy == penalty.to_bits()
                        && deferred.is_none()
                        && self.engine.core.candidate_importance(id, &self.engine.records).is_some()
                        && proven.insert(id)
                        && proven.len() == req.fetch_limit()
                };
                let ids = list
                    .select(cap, &ranges, walk.as_deref(), tail_ceiling, complete, |id| score(id, members, !joined));
                for (id, ((importance, settlement), accuracy, result_imp, deferred_base)) in ids {
                    selected.entry(id).or_insert(PlaceScore {
                        id,
                        walk_importance: f64::from_bits(importance),
                        settlement,
                        deferred_base: deferred_base.map(f64::from_bits),
                        accuracy: f64::from_bits(accuracy),
                        importance: f64::from_bits(result_imp),
                    });
                }
            }
        }
        let mut selected: Vec<_> = selected.into_values().collect();
        selected.sort_by(|a, b| b.walk_importance.total_cmp(&a.walk_importance).then(b.settlement.cmp(&a.settlement)));
        selected.truncate(cap);
        selected
    }

    fn filter(&self, req: &SearchRequest, row: &Candidate) -> Option<f64> {
        self.filter_attributes(req, row)?;
        self.filter_location(req, || row.point(&self.engine.records))
    }

    fn filter_location(&self, req: &SearchRequest, point: impl FnOnce() -> Option<(f64, f64)>) -> Option<f64> {
        let near = self.plan.near.filter(|_| !self.plan.reverse);
        if near.is_none() && req.viewbox.is_none() {
            return Some(0.);
        }
        let point = point()?;
        if near.is_some_and(|n| (point.0 - n.lat).hypot(point.1 - n.lon) >= n.radius) {
            return None;
        }
        let Some(viewbox) = req.viewbox else { return Some(0.) };
        match viewbox {
            Viewbox::Bounded(b) => inside(b, point, 0.).then_some(0.),
            Viewbox::Preferred(b) if !inside(b, point, 0.) => Some(if inside(b, point, VIEWBOX_EXTENSION) {
                VIEWBOX_EXTENDED_PENALTY
            } else {
                VIEWBOX_OUTSIDE_PENALTY
            }),
            _ => Some(0.),
        }
    }

    fn filter_attributes(&self, req: &SearchRequest, row: &Candidate) -> Option<()> {
        if req.layers.as_ref().is_some_and(|layers| !self.in_layers(row, layers))
            || (!req.categories.is_empty() && !row.categories(&self.engine.records).any(|c| req.categories.contains(&c)))
            || (!req.countries.is_empty()
                && !row.country(&self.engine.records).is_some_and(|cc| req.countries.contains(&cc)))
        {
            return None;
        }
        Some(())
    }

    fn in_layers(&self, row: &Candidate, layers: &std::collections::BTreeSet<Layer>) -> bool {
        let category = row.category(&self.engine.records);
        if row.rank_address != POI_SEARCH_RANK {
            return layers.contains(&layer(row.rank_address, &category.class));
        }
        let address = layers.contains(&Layer::Address);
        let poi = layers.contains(&Layer::Poi);
        if poi && (address || !matches!(category.class.as_ref(), "place" | "building")) {
            return true;
        }
        address
            && self.engine.records.poi_address(row.entity).is_some_and(|tags| {
                ["addr:housenumber", "addr:streetnumber", "addr:conscriptionnumber", "addr:housename"]
                    .iter()
                    .any(|k| tags.get(k).is_some())
            })
    }

    fn result_record(&self, req: &SearchRequest, id: u32) -> Option<EntityRecord<'a>> {
        let core = self.engine.core;
        let tags = !req.langs.is_empty() || req.policy().default_name != crate::profile::DefaultName::Stored;
        self.engine.records.display_record(core.entities.get(id)?, core.chains.outer_slot(id), tags)
    }

    fn result(&self, req: &SearchRequest, id: u32, row: EntityRecord<'a>, accuracy: f64) -> SearchResult<'a> {
        let e = self.engine.core.entities.get(id).expect("readable entity");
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
            unlocalized_name: output::unlocalized_name(req, &row),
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
        let geo = self.engine.records.geo;
        let answer = geo.query(near.lat, near.lon);
        if let Some(found) = answer.feature.and_then(|f| self.reverse_object(req, f)) {
            return Some(found);
        }
        // The landmark is a POI record round the point (an outline holding it, else a point within
        // 25 m), a ring search leaves out of its object too: that record answers, as the landmark
        // it is, where a lookup of its name finds the nearest namesake (another POI, or the
        // object's kept ring elsewhere).
        if let Some(found) = answer.landmark_poi.and_then(|poi| self.reverse_landmark(req, poi.record)) {
            return Some(found);
        }
        let address = answer.address;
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
        for t in self.engine.core.terms.exact(TermKind::Word, &term) {
            for list in t.postings.iter().filter_map(|p| self.engine.core.terms.posting(*p)) {
                for id in list.ids() {
                    let Some(e) = self.engine.core.entities.get(id) else { continue };
                    match e.kind() {
                        EntityKind::Poi if landmark.is_some() => {}
                        EntityKind::Place
                            if rank.is_some()
                                && geo.place_node_record(e.record()).is_some_and(|pn| {
                                    query_server::place_node_covering(&pn, PlaceFeature::Point(near.lat, near.lon))
                                        .is_some()
                                }) => {}
                        // No entity stands for a part search leaves out: its object's kept part,
                        // which may lie elsewhere, answers for it.
                        EntityKind::Area
                            if rank.is_some()
                                && polygons
                                    .iter()
                                    .any(|p| p.slot == e.record() || geo.kept_part(p.slot) == Some(e.record())) => {}
                        _ => continue,
                    }
                    let Some(row) = self.engine.core.candidate(id, &self.engine.records) else { continue };
                    let Some((lat, lon)) = row.point(&self.engine.records) else { continue };
                    let d = (lat - near.lat).hypot(lon - near.lon);
                    if rank.is_none_or(|r| r == row.rank_address) && d < distance && self.filter(req, &row).is_some() {
                        let Some(row) = self.result_record(req, id) else { continue };
                        distance = d;
                        best = Some(self.result(req, id, row, 0.));
                    }
                }
            }
        }
        best
    }

    /// POI record `poi`, the landmark reverse geocoding names round the point, as the answer; None
    /// where the request filters it out.
    fn reverse_landmark(&self, req: &SearchRequest, poi: u32) -> Option<SearchResult<'a>> {
        let records = &self.engine.records;
        let row = records.landmark_candidate(poi)?;
        self.filter(req, &row)?;
        let tags = !req.langs.is_empty() || req.policy().default_name != crate::profile::DefaultName::Stored;
        let record = records.read_candidate(&row, tags)?;
        Some(self.resolved(req, record, Target::Entity(row.entity), ResultKind::Poi, 0.))
    }

    /// The object the reverse lookup answers the point with (server_glue.py:316-325): the POI, a
    /// house, street way or numbered line of the full index. None for one this index cannot show
    /// (no address sub) or the request filters out.
    fn reverse_object(&self, req: &SearchRequest, feature: query_server::ReverseFeature) -> Option<SearchResult<'a>> {
        use crate::index::{
            entities::EntityRef,
            streets::{NumberTarget, RangeSource, StreetIndex},
        };
        use query_server::ReverseFeature as F;
        if let F::Poi(row) = feature {
            let e = EntityRef::new(EntityKind::Poi, row)?;
            self.filter_attributes(req, &self.engine.records.candidate(e, None)?)?;
            let tags = !req.langs.is_empty() || req.policy().default_name != crate::profile::DefaultName::Stored;
            let record = self.engine.records.display_record(e, None, tags)?;
            return Some(self.resolved(req, record, Target::Entity(e), ResultKind::Poi, 0.));
        }
        let (full, records) = self.engine.full.as_ref()?;
        if req.layers.as_ref().is_some_and(|l| !l.contains(&Layer::Address)) {
            return None;
        }
        let way = match feature {
            F::Poi(_) => return None,
            F::House(i) => self.engine.records.geo.addrs.as_ref()?.record(i)?.parent_way_id,
            F::Street(way) | F::Tiger { way, .. } | F::Interpolation { way: Some(way), .. } => way,
            F::Interpolation { way: None, .. } => return None,
        };
        let street = (way != query_server::NO_DATA).then(|| self.engine.street_of_way(way)).flatten();
        // reverse.py:365-376 numbers a street from a TIGER range of that street alone.
        let range = match (feature, street) {
            (F::Interpolation { line, .. } | F::Tiger { line, .. }, Some(street)) => full
                .addr
                .interpolations(street)
                .into_iter()
                .find(|r| r.interpolation == line && (r.way == way || r.source == RangeSource::Osm)),
            _ => None,
        };
        let hit = match (feature, street) {
            (F::House(i), None) => {
                let e = EntityRef::new(EntityKind::Address, i)?;
                let mut hit = self.resolved(req, records.address(i)?, Target::Entity(e), ResultKind::House, 0.);
                hit.housenumber = records.display_number(NumberTarget::Address(i));
                hit
            }
            (_, None) => return None,
            (F::House(i), Some(street)) => {
                let target = NumberTarget::Address(i);
                let mut hit = self.resolved(
                    req,
                    records.address(i)?,
                    Target::House { street, way, target },
                    ResultKind::House,
                    0.,
                );
                hit.housenumber = records.display_number(target);
                hit
            }
            (F::Interpolation { line, number, .. } | F::Tiger { line, number, .. }, Some(street))
                if range.is_some() =>
            {
                let range = range?;
                let street_row = records.way(way)?;
                let geo = self.engine.records.geo;
                let row = address::range_record(geo, records, range, number, street_row.country_code, street_row.osm)?;
                let kind =
                    if range.source == RangeSource::Tiger { ResultKind::Tiger } else { ResultKind::Interpolation };
                let target = Target::Interpolated { street, way, interpolation: line, number };
                let mut hit = self.resolved(req, row, target, kind, 0.);
                hit.housenumber = Some(number.to_string().into());
                hit
            }
            (F::Street(_) | F::Tiger { .. }, Some(street)) => {
                // A line answers at its point nearest the query (reverse.py:45-46).
                let mut row = records.way(way)?;
                let (near, mut line) = (self.plan.near?, Vec::new());
                if self.engine.records.geo.streets.as_ref().is_some_and(|s| s.way(way, &mut line)) {
                    row.point = query_server::closest_point_on_line(&line, near.lat, near.lon).unwrap_or(row.point);
                }
                self.resolved(req, row, Target::Way { street, way }, ResultKind::Street, 0.)
            }
            (F::Poi(_) | F::Interpolation { .. }, Some(_)) => return None,
        };
        (req.countries.is_empty() || hit.country_code.is_some_and(|cc| req.countries.contains(&cc))).then_some(hit)
    }

    fn countries(&self, req: &SearchRequest, countries: &plan::Weighted<[u8; 2]>, cost: f64) -> Vec<SearchResult<'a>> {
        let mut rows = BTreeMap::new();
        for (i, term) in self.plan.terms.iter().enumerate() {
            let TermInfo::Country(cc) = term.info else { continue };
            let Some(extra) = countries.penalty_of(&cc) else { continue };
            for list in self.postings(TermId(i as u32)) {
                for id in list.ids() {
                    rows.insert(id, cost + extra);
                }
            }
        }
        rows.into_iter()
            .filter_map(|(id, cost)| {
                let c = self.engine.core.candidate(id, &self.engine.records)?;
                if c.rank_address != COUNTRY_ADDRESS_RANK || self.filter(req, &c).is_none() {
                    return None;
                }
                Some(self.result(req, id, self.result_record(req, id)?, cost))
            })
            .collect()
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

fn node_can_reach(nodes: &[PlaceNode], bounds: BBox) -> bool {
    let reach = query_server::MAX_PLACE_FUZZY_HALF_SIDE_M / query_server::METRES_PER_DEGREE;
    let start = nodes.partition_point(|n| f64::from(n.lat) < bounds.min_lat - reach);
    nodes[start..].iter().take_while(|n| f64::from(n.lat) <= bounds.max_lat + reach).any(|n| {
        let lat = f64::from(n.lat).clamp(bounds.min_lat, bounds.max_lat);
        let lon = f64::from(n.lng).clamp(bounds.min_lon, bounds.max_lon);
        query_server::fuzzy_area_holds(n.lat, n.lng, query_server::place_fuzzy_half_side_m(n.place_type.into()), lat, lon)
    })
}

fn inside(b: BBox, (lat, lon): (f64, f64), growth: f64) -> bool {
    let (dy, dx) = ((b.max_lat - b.min_lat) * growth, (b.max_lon - b.min_lon) * growth);
    (b.min_lat - dy..=b.max_lat + dy).contains(&lat) && (b.min_lon - dx..=b.max_lon + dx).contains(&lon)
}

fn layer(address_rank: u8, class: &str) -> Layer {
    match (address_rank, class) {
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
    fn broad_required_names_score_only_their_common_rows() {
        let count = TOPK_MIN_DF as usize * 2;
        let mut names = vec!["Cedar"; count];
        names.extend(std::iter::repeat_n("Grove", count));
        names.push("Grove Cedar");
        crate::query::exec_tests::query_fixture(&names, |engine| {
            let terms = ["cedar", "grove"].map(|s| engine.exact(TermKind::Partial, s).remove(0));
            let plan = SearchPlan { terms: terms.into(), ..Default::default() };
            let data = SearchData {
                lookups: vec![plan::FieldLookup {
                    field: Field::Name,
                    kind: LookupKind::All,
                    terms: vec![TermId(0), TermId(1)],
                }],
                ..Default::default()
            };
            MATCH_COSTS.with(|n| n.set(0));
            let req = SearchRequest::new("Cedar Grove", Profile::Immich);
            let rows = Vectors::new(engine, &plan).places(&req, 0., &data, false, |_, _| {});
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].name, "Grove Cedar");
            assert_eq!(MATCH_COSTS.with(|n| n.get()), 1);
        });
    }

    #[test]
    fn prefix_ranges_keep_every_spelling_answer() {
        use super::super::lookup::Token;
        let n = PREFIX_FILTER_DRIVER_MIN as usize;
        let mut names = vec!["Grove Cedar", "Groves"];
        names.extend(std::iter::repeat_n("Grove", n));
        names.extend(std::iter::repeat_n("Cellar", n));
        crate::query::exec_tests::query_fixture(&names, |engine| {
            for (prefix, prefix_drives, multi_list, narrow) in [
                ("ceda", false, false, true),
                ("ceder", false, false, false),
                ("ceda", true, false, false),
                ("ceda", false, true, false),
                ("ce", false, false, false),
            ] {
                let partial = |word| engine.exact(TermKind::Partial, word).remove(0);
                let mut grove = partial("grove");
                let mut last = grove.clone();
                last.info = TermInfo::CandidatePrefix;
                last.token = prefix.into();
                last.lookup_word = prefix.into();
                if multi_list {
                    let other = partial("groves");
                    grove.count += other.count;
                    grove.postings.extend(other.postings);
                }
                let plan = SearchPlan {
                    terms: vec![grove, last, partial("cedar")],
                    partial_matches: [(TermId(1), vec![Token { term: TermId(2), penalty: 0.1 }])].into(),
                    ..Default::default()
                };
                let first = if prefix_drives { TermId(1) } else { TermId(0) };
                let data = SearchData {
                    lookups: vec![plan::FieldLookup {
                        field: Field::Name,
                        kind: LookupKind::All,
                        terms: vec![first, TermId(1)],
                    }],
                    ..Default::default()
                };
                let v = Vectors::new(engine, &plan);
                let drivers = v.drivers(&data).unwrap();
                assert_eq!(drivers, [first]);
                let rows: usize = v.postings(first).map(|p| p.df as usize).sum();
                let members = v.possible_prefix_members(prefix, rows).unwrap();
                if prefix == "ce" {
                    assert!(members.len() > rows / PREFIX_FILTER_DRIVER_PER_KEY);
                } else {
                    assert!(members.len() <= rows / PREFIX_FILTER_DRIVER_PER_KEY);
                }
                assert_eq!(v.required_name_ranges(&data, &drivers).is_some(), narrow, "{prefix} {prefix_drives} {multi_list}");
                let query = format!("Grove {prefix}");
                let req = SearchRequest::new(&query, Profile::Immich);
                let results = v.places(&req, 0., &data, false, |_, _| {});
                assert!(results.iter().any(|r| r.name == "Grove Cedar"));
                let mut ordinary = Vectors::new(engine, &plan);
                ordinary.ordinary_name_ranges = true;
                assert!(ordinary.required_name_ranges(&data, &drivers).is_none());
                assert_eq!(results, ordinary.places(&req, 0., &data, false, |_, _| {}), "{prefix} {prefix_drives} {multi_list}");
            }
            let req = SearchRequest::new("Grove Ceder", Profile::Immich);
            assert!(engine.search(&req).unwrap().results.iter().any(|r| r.immich.name == "Grove Cedar"));
        });
    }

    #[test]
    fn a_spelling_union_can_share_an_intersection_larger_than_one_posting_window() {
        let common = PLACE_CANDIDATES + 1;
        let mut names = vec!["Cedar"; 5 * PLACE_CANDIDATES];
        names.extend(std::iter::repeat_n("Cedar Grove", common / 2));
        names.extend(std::iter::repeat_n("Cider Grove", common - common / 2));
        names.extend(std::iter::repeat_n("Grove", 6 * PLACE_CANDIDATES));
        crate::query::exec_tests::query_fixture(&names, |engine| {
            let mut cedar = engine.exact(TermKind::Partial, "cedar").remove(0);
            let cider = engine.exact(TermKind::Partial, "cider").remove(0);
            cedar.count += cider.count;
            cedar.postings.extend(cider.postings);
            let grove = engine.exact(TermKind::Partial, "grove").remove(0);
            let plan = SearchPlan { terms: vec![cedar, grove], ..Default::default() };
            let data = SearchData {
                lookups: vec![plan::FieldLookup {
                    field: Field::Name,
                    kind: LookupKind::All,
                    terms: vec![TermId(0), TermId(1)],
                }],
                ..Default::default()
            };
            let v = Vectors::new(engine, &plan);
            let ranges = v.required_name_ranges(&data, &v.drivers(&data).unwrap()).expect("narrow common rows");
            assert_eq!(ranges.iter().map(|r| r.len()).sum::<usize>(), common);
        });
    }

    #[test]
    fn a_context_posting_decodes_only_geographic_entity_rows() {
        use crate::{
            fixture::{Geo, TempDir},
            build::{BuildOpts, build_core},
            dataset::core_stamps,
            index::entities::ROW_LOOKUPS,
            index::terms::TermKind,
        };
        let tmp = TempDir::new("context-kinds");
        let set = tmp.0.join("set");
        let mut f = Geo::default();
        f.place("Maple", 1, 1., 1.);
        f.boundary("Maple", 8, [0., 0., 2., 2.]);
        for _ in 0..70 {
            f.poi("Maple", 1., 1., 0);
        }
        let geo = f.load(&set);
        let profile = Profile::Immich;
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let core = CoreIndex::open(&tmp.0).unwrap();
        let s = CoreSearch::new(&core, &geo, &set).unwrap();
        let p = plan::read(
            &SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Maple", profile) },
            &s,
            Pass::First,
        )
        .unwrap();
        let id = p.terms.iter().position(|t| t.kind == TermKind::Partial && t.token == "maple").unwrap();
        let req = SearchRequest::new("Maple", profile);
        VECTOR_BUILDS.with(|n| n.set(0));
        let (hits, rounds, count, _) = s.execute(&req, std::slice::from_ref(&p), SEARCHES_MAX);
        assert!(hits.is_empty() && rounds == 0 && count > 0);
        assert_eq!(VECTOR_BUILDS.with(|n| n.get()), 0);
        let v = Vectors::new(&s, &p);
        ROW_LOOKUPS.with(|v| v.set(0));
        let m = v.members(TermId(id as u32));
        assert_eq!(m.geography.node_count(), 1);
        assert!(!m.geography.ranges.is_empty());
        assert_eq!(ROW_LOOKUPS.with(|v| v.get()), 2);
    }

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
