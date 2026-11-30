use super::terms::{FuzzyWord, Term, TermInfo, TermKind};
use crate::constants::{SPELLING_CACHE_BYTES, SPELLING_CACHE_ENTRIES};

#[derive(Hash, PartialEq, Eq)]
pub(super) enum Expansion {
    Prefix(TermKind, Box<str>),
    Range(TermKind, Box<str>),
    Word(TermKind, Spelling),
    Phrase(Box<[Spelling]>),
}

#[derive(Hash, PartialEq, Eq)]
pub(super) struct Spelling {
    text: Box<str>,
    edits: u8,
    anchor: usize,
}
impl From<&FuzzyWord> for Spelling {
    fn from(w: &FuzzyWord) -> Self {
        Self { text: w.text.clone(), edits: w.edits, anchor: w.anchor.len() }
    }
}

pub(super) struct Expansions(super::cache::ReadCache<(Expansion, usize), Vec<Term>>);
impl Default for Expansions {
    fn default() -> Self {
        Self(super::cache::ReadCache::new(SPELLING_CACHE_BYTES, SPELLING_CACHE_ENTRIES))
    }
}
impl Expansions {
    pub(super) fn read(&self, key: Expansion, limit: usize, read: impl FnOnce() -> Vec<Term>) -> Vec<Term> {
        let result = self.0.get(
            (key, limit),
            |_| read(),
            |(key, _), terms| {
                let key_bytes = match key {
                    Expansion::Prefix(_, s) | Expansion::Range(_, s) => s.len(),
                    Expansion::Word(_, w) => w.text.len(),
                    Expansion::Phrase(words) => {
                        size_of_val(words.as_ref()) + words.iter().map(|w| w.text.len()).sum::<usize>()
                    }
                };
                key_bytes
                    + terms.capacity() * size_of::<Term>()
                    + terms
                        .iter()
                        .map(|t| {
                            t.token.capacity()
                                + t.word.capacity()
                                + t.lookup_word.capacity()
                                + t.postings.capacity() * size_of::<super::terms::PostingRef>()
                                + match &t.info {
                                    TermInfo::Category(c) => c.class.len() + c.typ.len(),
                                    _ => 0,
                                }
                        })
                        .sum::<usize>()
            },
        );
        result.as_ref().clone()
    }
}
