//! Resolves table entries to the indexed spelling that completes a query.
use super::CoreSearch;
use crate::{
    constants::{INLINE_POSTING, PREFIX_KEY_CACHE_BYTES},
    index::{
        terms::{FuzzyWord, PostingRef, Term, TermInfo, TermKind, TermSource},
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

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum NameRow {
    Core(u32),
    Way(u32),
}

struct Entry {
    keys: Arc<[u8]>,
    age: (bool, u64, NameRow),
}

impl Entry {
    fn bytes(keys: &[u8]) -> usize {
        keys.len() + size_of::<(NameRow, Self)>() + size_of::<(bool, u64, NameRow)>()
    }
}

#[derive(Default)]
pub(super) struct PrefixKeys {
    // Non-table keys sort first, then keys least recently used within each class.
    order: BTreeSet<(bool, u64, NameRow)>,
    entities: HashMap<NameRow, Entry>,
    bytes: usize,
    clock: u64,
}

impl PrefixKeys {
    fn get(&mut self, id: NameRow, table: bool) -> Option<Arc<[u8]>> {
        let entry = self.entities.get_mut(&id)?;
        self.order.remove(&entry.age);
        self.clock += 1;
        entry.age = (entry.age.0 || table, self.clock, id);
        self.order.insert(entry.age);
        Some(entry.keys.clone())
    }

    fn insert(&mut self, id: NameRow, keys: Arc<[u8]>, table: bool) {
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

pub(super) enum SpellingKeys<'a> {
    Indexed(&'a [u8]),
    Cached(Arc<[u8]>),
}

impl std::ops::Deref for SpellingKeys<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        match self {
            Self::Indexed(bytes) => bytes,
            Self::Cached(bytes) => bytes,
        }
    }
}

impl CoreSearch<'_> {
    pub(super) fn prefix_keys(&self, id: u32, table: bool) -> Option<SpellingKeys<'_>> {
        if self.core.areas.profile == crate::profile::Profile::Immich {
            if let Some(bytes) = self.core.prefix.spellings(id) {
                return Some(SpellingKeys::Indexed(bytes));
            }
        }
        self.cached_keys(NameRow::Core(id), table).map(SpellingKeys::Cached)
    }

    pub(super) fn filed_way_matches(&self, way: u32, kind: TermKind, word: &str) -> bool {
        self.cached_keys(NameRow::Way(way), false).is_some_and(|keys| {
            packed_keys(&keys).any(|k| k[0] == kind as u8 && crate::build::streets::token(k) == word)
        })
    }

    fn cached_keys(&self, row: NameRow, table: bool) -> Option<Arc<[u8]>> {
        if let Some(keys) = self.prefix_keys.lock().unwrap().get(row, table) {
            return Some(keys);
        }
        let names = match row {
            NameRow::Core(id) => {
                #[cfg(test)]
                KEY_BUILDS.with(|n| n.set(n.get() + 1));
                self.records.entity_keys(self.core.entities.get(id)?, self.core.chains.outer_slot(id), &self.core.areas)
            }
            NameRow::Way(way) => self.full.as_ref()?.1.way_name_keys(way)?,
        };
        let keys: Arc<[u8]> = crate::index::prefix::pack_spellings(names).into();
        self.prefix_keys.lock().unwrap().insert(row, keys.clone(), table);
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
    std::iter::from_fn(move || loop {
        let len = usize::try_from(crate::varint::try_get(bytes, &mut pos)?).ok()?;
        if len == 0 {
            continue;
        }
        let key = bytes.get(pos..pos.checked_add(len)?)?;
        pos += len;
        return Some(key);
    })
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Lookup {
    Exact,
    Prefix(usize),
    Fuzzy(u8, usize, usize),
    FuzzyNames(u8, usize, usize),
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
    fn fuzzy_phrase(&self, words: &[&FuzzyWord], max: usize) -> Vec<Term> {
        self.core.terms.fuzzy_phrase(words, max)
    }
    fn fuzzy_name_terms(&self, word: &FuzzyWord, max: usize) -> (Vec<Term>, Vec<Term>) {
        if self.core.areas.profile != crate::profile::Profile::Immich {
            return (self.fuzzy_compiled(TermKind::Word, word, max), self.fuzzy_compiled(TermKind::Partial, word, max));
        }
        self.cached_terms(Lookup::FuzzyNames(word.edits, word.anchor.len(), max), TermKind::Word, &word.text, || {
            self.core.terms.fuzzy_name_terms(word, max)
        }).into_iter().partition(|term| term.kind == TermKind::Word)
    }
    fn fuzzy_compiled(&self, kind: TermKind, word: &FuzzyWord, max: usize) -> Vec<Term> {
        // The anchor is a prefix of the word, so its byte length identifies it.
        self.cached_terms(Lookup::Fuzzy(word.edits, word.anchor.len(), max), kind, &word.text, || {
            self.core.terms.fuzzy_compiled(kind, word, max)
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
    fn an_empty_packed_key_does_not_hide_the_next_spelling() {
        assert_eq!(packed_keys(b"\x03Wab\x00\x03Wcd").collect::<Vec<_>>(), [b"Wab", b"Wcd"]);
    }

    #[test]
    fn table_eviction_keeps_the_more_recent_hit() {
        let mut cache = PrefixKeys::default();
        let keys: Arc<[u8]> = Arc::from([1, 2, 3]);
        let before = KEY_CACHE_LIMIT.with(|limit| limit.replace(2 * Entry::bytes(&keys)));
        cache.insert(NameRow::Core(1), keys.clone(), true);
        cache.insert(NameRow::Core(2), keys.clone(), true);
        assert!(cache.get(NameRow::Core(1), true).is_some());
        cache.insert(NameRow::Core(3), keys, true);
        assert!(cache.get(NameRow::Core(2), true).is_none());
        assert!(cache.get(NameRow::Core(1), true).is_some());
        assert!(cache.get(NameRow::Core(3), true).is_some());
        KEY_CACHE_LIMIT.with(|limit| limit.set(before));
    }
}
