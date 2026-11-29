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
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
};

#[cfg(test)]
thread_local! { pub(crate) static KEY_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static KEY_CACHE_LIMIT: std::cell::Cell<usize> = const { std::cell::Cell::new(PREFIX_KEY_CACHE_BYTES) }; }

#[derive(Default)]
pub(super) struct PrefixKeys {
    order: VecDeque<u32>,
    entities: HashMap<u32, Arc<[u8]>>,
    bytes: usize,
}

impl CoreSearch<'_> {
    fn prefix_keys(&self, id: u32) -> Option<Arc<[u8]>> {
        if let Some(keys) = self.prefix_keys.lock().unwrap().entities.get(&id) {
            return Some(Arc::clone(keys));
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
        let size = keys.len() + size_of::<(u32, Arc<[u8]>)>() + size_of::<u32>();
        #[cfg(test)]
        let capacity = KEY_CACHE_LIMIT.with(|c| c.get());
        #[cfg(not(test))]
        let capacity = PREFIX_KEY_CACHE_BYTES;
        if size <= capacity {
            let mut cache = self.prefix_keys.lock().unwrap();
            if !cache.entities.contains_key(&id) {
                while cache.bytes + size > capacity {
                    let oldest = cache.order.pop_front().expect("occupied prefix cache");
                    let removed = cache.entities.remove(&oldest).expect("cached entity");
                    cache.bytes -= removed.len() + size_of::<(u32, Arc<[u8]>)>() + size_of::<u32>();
                }
                cache.entities.insert(id, Arc::clone(&keys));
                cache.bytes += size;
                cache.order.push_back(id);
            }
        }
        Some(keys)
    }
    pub(super) fn candidate_prefix_cost(
        &self,
        id: u32,
        token: &str,
        lookup: &str,
        numeric: bool,
        whole: bool,
    ) -> Option<f64> {
        use crate::query::lookup::{completes, match_penalty};
        let keys = self.prefix_keys(id)?;
        packed_keys(&keys)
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

impl TermSource for CoreSearch<'_> {
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term> {
        self.core.terms.exact(kind, token)
    }
    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        self.core.terms.prefix(kind, prefix, max)
    }
    fn fuzzy_phrase(&self, words: &[crate::index::terms::FuzzyWord<'_>], max: usize) -> Vec<Term> {
        self.core.terms.fuzzy_phrase(words, max)
    }
    fn fuzzy(&self, kind: TermKind, word: &str, fuzz: Fuzz, max: usize) -> Vec<Term> {
        self.core.terms.fuzzy(kind, word, fuzz, max)
    }
    fn short_prefix(&self, prefix: &str, ngrams: &[&str]) -> Option<Vec<Term>> {
        let mut matched = BTreeMap::<Vec<u8>, Vec<PostingRef>>::new();
        for id in self.core.prefix.get(prefix) {
            let Some(keys) = self.prefix_keys(id) else { continue };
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
