//! Photon's retry with words left out (SearchQueryBuilder.java:99-101), over the words the
//! profile's lenience allows.
use super::{plan, Answer, CoreSearch, PhraseLookups};
use crate::{
    constants::*,
    index::{
        areas::merge_ranges,
        entities::{EntityKind, EntityRef},
        terms::{TermKind, TermSource},
    },
    profile::{Lenience, SearchRequest},
    text::normalize::{normalized, transliterated},
};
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
    /// allows and that found nothing one place word outside the query's frame.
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
            let (mut results, rounds, searches) = self.execute(req, &plans, answer.rounds);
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
        Ok(())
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
        let (mut ids, mut ranges, mut addr_count) = (Vec::new(), Vec::new(), 0);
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
                    }
                }
            }
        }
        ids.sort_unstable();
        ids.dedup();
        merge_ranges(&mut ranges);
        Places { ids, ranges, addr_count }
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
