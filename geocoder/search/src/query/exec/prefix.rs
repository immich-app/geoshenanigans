//! Resolves table entries to the indexed spelling that completes a query.
use super::CoreSearch;
use crate::{
    constants::{INLINE_POSTING, PREFIX_KEY_CACHE_BYTES},
    index::{
        terms::{Fuzz, PostingRef, Term, TermInfo, TermKind, TermSource},
        Dictionary, Sub,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

#[cfg(test)]
thread_local! { pub(crate) static KEY_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static KEY_CACHE_LIMIT: std::cell::Cell<usize> = const { std::cell::Cell::new(PREFIX_KEY_CACHE_BYTES) }; }

struct Entry {
    keys: Arc<[u8]>,
    age: (bool, u64, u32),
}

impl Entry {
    fn bytes(keys: &[u8]) -> usize {
        keys.len() + size_of::<(u32, Self)>() + size_of::<(bool, u64, u32)>()
    }
}

#[derive(Default)]
pub(super) struct PrefixKeys {
    // Non-table keys sort first, then keys least recently used within each class.
    order: BTreeSet<(bool, u64, u32)>,
    entities: HashMap<u32, Entry>,
    bytes: usize,
    clock: u64,
}

impl PrefixKeys {
    fn get(&mut self, id: u32, table: bool) -> Option<Arc<[u8]>> {
        let entry = self.entities.get_mut(&id)?;
        self.order.remove(&entry.age);
        self.clock += 1;
        entry.age = (entry.age.0 || table, self.clock, id);
        self.order.insert(entry.age);
        Some(entry.keys.clone())
    }

    fn insert(&mut self, id: u32, keys: Arc<[u8]>, table: bool) {
        #[cfg(test)]
        let capacity = KEY_CACHE_LIMIT.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let capacity = PREFIX_KEY_CACHE_BYTES;
        let size = Entry::bytes(&keys);
        if size > capacity || self.get(id, table).is_some() {
            return;
        }
        while self.bytes + size > capacity {
            let &oldest = self.order.first().expect("occupied cache");
            if !table && oldest.0 {
                return;
            }
            self.order.remove(&oldest);
            let entry = self.entities.remove(&oldest.2).expect("occupied entry");
            self.bytes -= Entry::bytes(&entry.keys);
        }
        self.clock += 1;
        let age = (table, self.clock, id);
        self.order.insert(age);
        self.entities.insert(id, Entry { keys, age });
        self.bytes += size;
    }
}

impl CoreSearch<'_> {
    pub(super) fn prefix_keys(&self, id: u32, table: bool) -> Option<Arc<[u8]>> {
        if let Some(keys) = self.prefix_keys.lock().unwrap().get(id, table) {
            return Some(keys);
        }
        #[cfg(test)]
        KEY_BUILDS.with(|n| n.set(n.get() + 1));
        let entity = self.core.entities.get(id)?;
        let mut bytes = Vec::new();
        for key in self.records.entity_keys(entity, self.core.chains.outer_slot(id)) {
            crate::varint::put(&mut bytes, key.len() as u64);
            bytes.extend_from_slice(&key);
        }
        let keys: Arc<[u8]> = bytes.into();
        self.prefix_keys.lock().unwrap().insert(id, keys.clone(), table);
        Some(keys)
    }
    pub(super) fn candidate_prefix_cost(
        keys: &[u8],
        token: &str,
        lookup: &str,
        numeric: bool,
        whole: bool,
    ) -> Option<f64> {
        use crate::query::lookup::{completes, match_penalty};
        packed_keys(keys)
            .filter(|key| key[0] == TermKind::Word as u8 || (!whole && key[0] == TermKind::Partial as u8))
            .filter(|key| key[1..].starts_with(token.as_bytes()))
            .filter_map(|key| Dictionary::term(key, 1, 0, Vec::new()))
            .filter(|key| completes(&key.token, token, numeric))
            .map(|key| match_penalty(&key.lookup_word, lookup))
            .min_by(f64::total_cmp)
    }
}

fn packed_keys(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut pos = 0;
    std::iter::from_fn(move || {
        let len = crate::varint::try_get(bytes, &mut pos)? as usize;
        let key = bytes.get(pos..pos.checked_add(len)?)?;
        pos += len;
        Some(key)
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Lookup {
    Exact,
    Prefix(usize),
    Fuzzy(u8, usize, usize),
}

pub(super) type DeviceTerms =
    super::cache::Cache<(Lookup, TermKind, String), Vec<Term>, { crate::constants::DEVICE_TERM_CACHE_SLOTS }>;

impl CoreSearch<'_> {
    fn cached_terms(&self, op: Lookup, kind: TermKind, word: &str, lookup: impl FnOnce() -> Vec<Term>) -> Vec<Term> {
        let key = (op, kind, word.to_owned());
        if let Some(terms) = self.dictionary.get(&key) {
            return terms.as_ref().clone();
        }
        let terms = lookup();
        let bytes = word.len()
            + terms
                .iter()
                .map(|t| {
                    size_of::<Term>()
                        + t.token.len()
                        + t.word.len()
                        + t.lookup_word.len()
                        + t.postings.len() * size_of::<PostingRef>()
                })
                .sum::<usize>();
        if bytes <= crate::constants::DEVICE_TERM_ENTRY_BYTES {
            self.dictionary.put(key, terms.clone());
        }
        terms
    }
}

impl TermSource for CoreSearch<'_> {
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term> {
        self.cached_terms(Lookup::Exact, kind, token, || self.core.terms.exact(kind, token))
    }
    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        self.cached_terms(Lookup::Prefix(max), kind, prefix, || self.core.terms.prefix(kind, prefix, max))
    }
    fn fuzzy_phrase(&self, words: &[crate::index::terms::FuzzyWord<'_>], max: usize) -> Vec<Term> {
        self.core.terms.fuzzy_phrase(words, max)
    }
    fn fuzzy(&self, kind: TermKind, word: &str, fuzz: Fuzz, max: usize) -> Vec<Term> {
        self.cached_terms(Lookup::Fuzzy(fuzz.edits, fuzz.anchor, max), kind, word, || {
            self.core.terms.fuzzy(kind, word, fuzz, max)
        })
    }
    fn short_prefix(&self, prefix: &str, ngrams: &[&str]) -> Option<Vec<Term>> {
        let mut matched = BTreeMap::<Vec<u8>, Vec<PostingRef>>::new();
        for id in self.core.prefix.get(prefix) {
            let Some(keys) = self.prefix_keys(id, true) else { continue };
            for key in packed_keys(&keys) {
                let word = key[1..].split(|&b| b == 0).next().unwrap_or_default();
                let matches = if key[0] == TermKind::Partial as u8 {
                    word.starts_with(prefix.as_bytes())
                } else {
                    ngrams.iter().any(|q| word.starts_with(q.as_bytes()) && word != q.as_bytes())
                };
                if matches {
                    matched
                        .entry(key.to_vec())
                        .or_default()
                        .push(PostingRef { sub: Sub::Core, offset: (u64::from(id) << 1) | INLINE_POSTING });
                }
            }
        }
        Some(
            matched
                .into_iter()
                .filter_map(|(key, postings)| {
                    let mut term = Dictionary::term(&key, postings.len() as u32, 0, postings)?;
                    if term.info == TermInfo::None {
                        term.info = TermInfo::Prefix;
                    }
                    Some(term)
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_eviction_keeps_the_more_recent_hit() {
        let mut cache = PrefixKeys::default();
        let keys: Arc<[u8]> = Arc::from([1, 2, 3]);
        let before = KEY_CACHE_LIMIT.with(|limit| limit.replace(2 * Entry::bytes(&keys)));
        cache.insert(1, keys.clone(), true);
        cache.insert(2, keys.clone(), true);
        assert!(cache.get(1, true).is_some());
        cache.insert(3, keys, true);
        assert!(cache.get(2, true).is_none());
        assert!(cache.get(1, true).is_some());
        assert!(cache.get(3, true).is_some());
        KEY_CACHE_LIMIT.with(|limit| limit.set(before));
    }
}
