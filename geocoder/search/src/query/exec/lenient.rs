//! Photon's retry with words left out (SearchQueryBuilder.java:99-101), over the words the
//! profile's lenience allows.
use super::{plan, Answer, CoreSearch, PhraseLookups, Vectors};
use crate::{
    constants::*,
    index::{
        areas::merge_ranges,
        entities::{EntityKind, EntityRef},
        terms::{TermKind, TermSource},
    },
    profile::{Lenience, SearchRequest},
    query::output::PlaceMatch,
    result::{ResultKind, SearchResult},
    text::normalize::{normalized, transliterated},
};
use query_server::{cell_id_at_level, AdminPoint, Index, ID_MASK, INTERIOR_FLAG};
use std::{cmp::Reverse, collections::HashMap, ops::Range};

/// A word of the query: its phrase and its position in it.
type Slot = (usize, usize);

/// Words of a place or area name, as the query writes them.
struct PlaceName {
    phrase: usize,
    words: Range<usize>,
    term: String,
}

impl PlaceName {
    fn overlaps(&self, other: &PlaceName) -> bool {
        self.phrase == other.phrase && self.words.start < other.words.end && other.words.start < self.words.end
    }
}

/// The geographic entities a name holds, the entity ranges their areas hold, and how many entities
/// hold the name in their address.
struct Places {
    ids: Vec<u32>,
    ranges: Vec<Range<u32>>,
    /// The admin polygon slots of the areas among them, sorted.
    areas: Vec<u32>,
    addr_count: u64,
}

impl Places {
    fn holds(&self, id: u32) -> bool {
        let i = self.ranges.partition_point(|r| r.end <= id);
        self.ranges.get(i).is_some_and(|r| r.contains(&id))
    }

    /// Whether one name's place is the other's, or lies inside one of its areas.
    fn nests(&self, other: &Places) -> bool {
        self.ids.iter().any(|&id| other.holds(id) || other.ids.binary_search(&id).is_ok())
            || other.ids.iter().any(|&id| self.holds(id))
    }
}

/// Where a "place, area" query's lenient retry may answer (CoreSearch::area_frame): the admin
/// polygon slots of its areas, sorted, and the best ranked area its area words find that the
/// request's filters admit, which answers when the retry finds nothing inside them.
struct AreaFrame<'s> {
    slots: Vec<u32>,
    area: Option<PlaceMatch<'s>>,
}

/// Whether an area of `slots` (sorted) holds `point`, as the core's memberships hold an entity's
/// point (build/members.rs): an entry its cell flags interior, else one whose rings hold the
/// point. A part the builder leaves out of search holds it for its object's kept part
/// (Index::kept_part), the slot the area's entity has.
fn inside(geo: &Index, (lat, lon): (f64, f64), slots: &[u32]) -> bool {
    let point = AdminPoint::new(lat, lon);
    let (lat, lon) = point.degrees();
    geo.admin_index.with_ids(cell_id_at_level(lat, lon, geo.admin_cell_level), |ids| {
        ids.iter().map(|&id| (id & ID_MASK, id & INTERIOR_FLAG != 0)).any(|(slot, interior)| {
            slots.binary_search(&geo.kept_part(slot).unwrap_or(slot)).is_ok()
                && (interior || geo.admin_polygon(slot).is_some_and(|p| geo.admin_geometry.contains_once(&p, point)))
        })
    })
}

struct Words<'q> {
    phrases: &'q [Vec<&'q str>],
    places: Vec<Vec<bool>>,
    names: Vec<PlaceName>,
}

#[derive(Default)]
struct Budget {
    reads: usize,
    searches: usize,
}

impl<'g> CoreSearch<'g> {
    /// Retries a search that found nothing with one optional word left out (two from
    /// LENIENT_TWO_WORDS words on): first a word in no place or area name, then where the profile
    /// allows and that found nothing one place word outside the query's frame. Where the words
    /// after the first phrase name an area (`AreaFrame`), a retry answer counts only inside it,
    /// and with none there the area answers, as Photon answers a place it lacks with its area.
    pub(super) fn lenient<'s>(
        &'s self,
        req: &SearchRequest,
        lookups: &mut PhraseLookups,
        answer: &mut Answer<'s>,
    ) -> Result<(), String> {
        let phrases: Vec<Vec<_>> = req.q.split(',').map(|p| p.split_whitespace().collect()).collect();
        let total: usize = phrases.iter().map(Vec::len).sum();
        if !(LENIENT_MIN_WORDS..=QUERY_MAX_SLOTS).contains(&total) || req.q.chars().count() >= PHRASE_MAX_CHARS {
            return Ok(());
        }
        let words = self.words(&phrases);
        let lenience = req.policy().lenience;
        let mut budget = Budget::default();
        let frame = self.area_frame(req, &words, lookups, answer)?;
        let geo = self.records.geo;
        let in_frame = |r: &SearchResult| frame.as_ref().is_none_or(|f| inside(geo, r.point, &f.slots));
        for group in 0.. {
            let (optional, pairs) = match (lenience, group) {
                (_, 0) => (words.outside(&words.places), true),
                (Lenience::StrayWords, 1) => {
                    let mut kept = self.frame(&words);
                    for (kept, places) in kept.iter_mut().zip(&words.places) {
                        for (k, &place) in kept.iter_mut().zip(places) {
                            *k |= !place;
                        }
                    }
                    (words.outside(&kept), false)
                }
                _ => break,
            };
            let plans = self.omissions(req, &phrases, &optional, pairs, lookups, &mut budget)?;
            if plans.is_empty() {
                continue;
            }
            let (mut results, rounds, searches, _) = self.execute_where(req, &plans, answer.rounds, in_frame);
            answer.rounds += rounds;
            answer.searches += searches;
            if !results.is_empty() {
                for r in &mut results {
                    r.result.accuracy += LENIENT_PENALTY;
                    r.result.ranking += LENIENT_PENALTY;
                }
                answer.results = results;
                break;
            }
        }
        if let Some(mut area) = frame.and_then(|f| f.area).filter(|_| answer.results.is_empty()) {
            area.result.accuracy += LENIENT_PENALTY;
            area.result.ranking += LENIENT_PENALTY;
            answer.results.push(area);
        }
        Ok(())
    }

    /// The frame of a query of several phrases: the areas a search of every phrase but the first
    /// finds, on a first reading (no near spellings, which could take the words for another
    /// area), and every area a name in those phrases names. A search reads some words as context
    /// and may answer other areas than the one a name holds: "Alba County", where no area has
    /// that name, finds villages named Alba in a county, not the county named Alba; a word naming
    /// an area round another ("Texas holiday", Holiday in Texas) names Texas. None where the
    /// search finds no area.
    fn area_frame<'s>(
        &'s self,
        req: &SearchRequest,
        words: &Words,
        lookups: &mut PhraseLookups,
        answer: &mut Answer<'s>,
    ) -> Result<Option<AreaFrame<'s>>, String> {
        let named: Vec<_> = words.phrases.iter().skip(1).filter(|p| !p.is_empty()).map(|p| p.join(" ")).collect();
        if named.is_empty() {
            return Ok(None);
        }
        // The areas frame the retry whatever results the request asks for: one for POIs alone, by
        // layer or category, would find none of them itself.
        let search = SearchRequest {
            q: named.join(", "),
            dedupe: false,
            layers: None,
            categories: Default::default(),
            ..req.clone()
        };
        let Answer { results, plan, rounds, searches, .. } =
            self.pass(&search, plan::Pass::First, answer.rounds, lookups)?;
        answer.rounds += rounds;
        answer.searches += searches;
        let mut areas: Vec<_> = results.into_iter().filter(|r| r.result.kind == ResultKind::Area).collect();
        if areas.is_empty() {
            return Ok(None);
        }
        let named = words.names.iter().filter(|n| n.phrase > 0).flat_map(|n| self.places(&n.term).areas);
        let found = areas.iter().filter_map(|r| r.result.target.entity()).map(|e| e.record());
        let mut slots: Vec<_> = found.chain(named).collect();
        slots.sort_unstable();
        slots.dedup();
        let vectors = Vectors::new(self, &plan);
        let admitted = |r: &PlaceMatch| {
            let row = r.result.target.entity().and_then(|e| self.records.candidate(e, None));
            row.is_some_and(|row| vectors.filter_attributes(req, &row).is_some())
        };
        let area = areas.iter().position(admitted).map(|i| areas.swap_remove(i));
        Ok(Some(AreaFrame { slots, area }))
    }

    /// The query's n-grams that name a place or area, and the words they cover.
    fn words<'q>(&self, phrases: &'q [Vec<&'q str>]) -> Words<'q> {
        let geographic = |term: &str| {
            !self.core.terms.exact(TermKind::Country, term).is_empty()
                || self
                    .core
                    .terms
                    .exact(TermKind::Word, term)
                    .into_iter()
                    .flat_map(|t| t.postings)
                    .filter_map(|p| self.core.terms.posting(p))
                    .any(|p| self.core.geographic_entities(p).any(|e| self.is_place(e)))
        };
        let mut cache = HashMap::new();
        let mut places = Vec::new();
        let mut names = Vec::new();
        for (i, phrase) in phrases.iter().enumerate() {
            let mut covered = vec![false; phrase.len()];
            for start in 0..phrase.len() {
                for end in start + 1..=phrase.len().min(start + NGRAM_MAX_NODES) {
                    let span = &mut covered[start..end];
                    if span.iter().all(|&p| p) {
                        continue;
                    }
                    let term = transliterated(&normalized(&phrase[start..end].join(" ")));
                    if term.chars().count() > NGRAM_MAX_CHARS {
                        break;
                    }
                    if *cache.entry(term.clone()).or_insert_with(|| geographic(&term)) {
                        span.fill(true);
                        names.push(PlaceName { phrase: i, words: start..end, term });
                    }
                }
            }
            places.push(covered);
        }
        Words { phrases, places, names }
    }

    fn is_place(&self, e: EntityRef) -> bool {
        e.kind() == EntityKind::Area || self.records.geo.place_node_record(e.record()).is_some_and(|p| p.is_visible())
    }

    /// The words of the query's frame. From each place name in turn, longest and earliest first,
    /// a frame takes every other name that nests with all it holds, in the same order. The frame
    /// that covers the most words wins; among equals the one whose names more entities hold in
    /// their address, then the earliest.
    fn frame(&self, words: &Words) -> Vec<Vec<bool>> {
        let names = &words.names;
        let mut known = HashMap::new();
        for n in names {
            known.entry(n.term.as_str()).or_insert_with(|| self.places(&n.term));
        }
        let fits: Vec<Vec<bool>> = names
            .iter()
            .map(|a| {
                let places = &known[a.term.as_str()];
                names.iter().map(|b| !a.overlaps(b) && places.nests(&known[b.term.as_str()])).collect()
            })
            .collect();
        let mut order: Vec<_> = (0..names.len()).collect();
        order.sort_by_key(|&i| (Reverse(names[i].words.len()), names[i].phrase, names[i].words.start));
        let mut best: ((usize, u64), Vec<usize>) = ((0, 0), Vec::new());
        for &seed in &order {
            let mut frame = vec![seed];
            for &i in &order {
                if frame.iter().all(|&k| fits[k][i]) {
                    frame.push(i);
                }
            }
            let covered = frame.iter().map(|&i| names[i].words.len()).sum();
            let addr_count = frame.iter().map(|&i| known[names[i].term.as_str()].addr_count).sum();
            if (covered, addr_count) > best.0 {
                best = ((covered, addr_count), frame);
            }
        }
        let mut kept: Vec<Vec<bool>> = words.phrases.iter().map(|p| vec![false; p.len()]).collect();
        for i in best.1 {
            kept[names[i].phrase][names[i].words.clone()].fill(true);
        }
        kept
    }

    fn places(&self, term: &str) -> Places {
        let (mut ids, mut ranges, mut areas, mut addr_count) = (Vec::new(), Vec::new(), Vec::new(), 0);
        for kind in [TermKind::Word, TermKind::Country] {
            let lists = self.core.terms.exact(kind, term).into_iter().flat_map(|t| t.postings);
            for list in lists.filter_map(|p| self.core.terms.posting(p)) {
                addr_count += u64::from(list.addr_count);
                for (id, e) in self.core.geographic_rows(list) {
                    if !self.is_place(e) {
                        continue;
                    }
                    ids.push(id);
                    if e.kind() == EntityKind::Area {
                        ranges.extend(self.core.areas.ranges(e.record()));
                        areas.push(e.record());
                    }
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        merge_ranges(&mut ranges);
        areas.sort_unstable();
        areas.dedup();
        Places { ids, ranges, areas, addr_count }
    }

    /// The readings of the query with one optional word left out, then (from LENIENT_TWO_WORDS
    /// words on, where `pairs`) two, each keeping a word in every phrase.
    fn omissions(
        &self,
        req: &SearchRequest,
        phrases: &[Vec<&str>],
        optional: &[Slot],
        pairs: bool,
        lookups: &mut PhraseLookups,
        budget: &mut Budget,
    ) -> Result<Vec<plan::SearchPlan>, String> {
        let total: usize = phrases.iter().map(Vec::len).sum();
        // Try one omission first, starting at the end where appended context words occur.
        let optional: Vec<_> = optional.iter().rev().copied().collect();
        let singles = optional.iter().copied().map(|a| (a, None));
        let two = pairs && total >= LENIENT_TWO_WORDS;
        let pairs = optional.iter().enumerate().flat_map(|(i, &a)| optional[..i].iter().map(move |&b| (a, Some(b))));
        let mut plans = Vec::new();
        for (a, b) in singles.chain(pairs.take_while(|_| two)) {
            if budget.reads == LENIENT_SUBSETS_MAX || budget.searches >= SEARCHES_MAX {
                break;
            }
            let mut kept = Vec::new();
            for (i, phrase) in phrases.iter().enumerate() {
                let words: Vec<_> = phrase
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| (i, *j) != a && Some((i, *j)) != b)
                    .map(|(_, w)| *w)
                    .collect();
                if words.is_empty() {
                    break;
                }
                kept.push(words.join(" "));
            }
            if kept.len() != phrases.len() {
                continue;
            }
            budget.reads += 1;
            #[cfg(test)]
            super::SUBSETS_READ.with(|n| n.set(n.get() + 1));
            let mut p = plan::read_with_phrases(
                &SearchRequest { q: kept.join(", "), ..req.clone() },
                self.terms(),
                plan::Pass::Typo,
                lookups,
            )
            .map_err(|e| e.to_string())?;
            p.searches.truncate(SEARCHES_MAX - budget.searches);
            budget.searches += p.searches.len();
            if !p.searches.is_empty() {
                plans.push(p);
            }
        }
        Ok(plans)
    }
}

impl Words<'_> {
    /// The words a mask leaves out, in query order.
    fn outside(&self, mask: &[Vec<bool>]) -> Vec<Slot> {
        mask.iter()
            .enumerate()
            .flat_map(|(i, m)| m.iter().enumerate().filter(|(_, &k)| !k).map(move |(j, _)| (i, j)))
            .collect()
    }
}

#[cfg(test)]
#[path = "lenient_tests.rs"]
mod tests;
