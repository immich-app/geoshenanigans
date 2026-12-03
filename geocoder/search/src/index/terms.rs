//! The terms of an index, as a search looks them up: Nominatim's tokens (its `word` rows), each
//! with its lookup word, its counts and a posting list in each sub-index that holds it.
use crate::index::entities::Category;
use crate::index::Sub;

/// What a term is, Nominatim's token type (search/query.py:52-67); its number is the first byte
/// of the term's key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TermKind {
    /// `W`: a full name, of one word or more.
    Word = 1,
    /// `w`: one word of a name.
    Partial = 2,
    /// `P`: a postcode, by country and normalised code.
    Postcode = 3,
    /// `C`: a country's name or code.
    Country = 4,
    /// `Q`: a category, `class=type`.
    Category = 5,
    /// `H`: a house number.
    HouseNumber = 6,
    /// `A`: a word of a rank-30 entity's address (its filed street's words, its own `addr:*`).
    AddressWord = 7,
}

impl TermKind {
    pub const ALL: [TermKind; 7] = [
        TermKind::Word,
        TermKind::Partial,
        TermKind::Postcode,
        TermKind::Country,
        TermKind::Category,
        TermKind::HouseNumber,
        TermKind::AddressWord,
    ];

    /// The device routes both name kinds under W. A full name always has its
    /// source ordering tag after the token. A partial has no source field.
    pub(crate) fn stored(key: &[u8], shared_names: bool) -> Option<Self> {
        let kind = Self::from_byte(*key.first()?)?;
        if shared_names && kind == Self::Word {
            let end = key.iter().position(|&b| b == 0)?;
            if key.get(end + 1).is_none_or(|&next| next == 0) { return Some(Self::Partial); }
        }
        Some(kind)
    }

    /// Nominatim's letter for it, ours for `A`.
    pub fn letter(self) -> char {
        match self {
            TermKind::Word => 'W',
            TermKind::Partial => 'w',
            TermKind::Postcode => 'P',
            TermKind::Country => 'C',
            TermKind::Category => 'Q',
            TermKind::HouseNumber => 'H',
            TermKind::AddressWord => 'A',
        }
    }

    /// The kind whose number is `byte`; None for a byte of no kind.
    pub fn from_byte(byte: u8) -> Option<TermKind> {
        TermKind::ALL.into_iter().find(|&k| k as u8 == byte)
    }
}

/// The lookup word a key leaves out: a house number's all-spaces spelling, which is the lookup
/// word of each of its spellings; for other kinds the word without its language.
pub(crate) fn default_lookup(kind: TermKind, word: &str) -> std::borrow::Cow<'_, str> {
    if kind == TermKind::HouseNumber {
        word.replace(crate::text::housenumber::OPTIONAL_SPACE, " ").into()
    } else {
        word.split(crate::constants::TERM_WORD_LANGUAGE_MARK).next().unwrap_or(word).into()
    }
}

/// What a term stands for beyond its words, as Nominatim's `word.info` holds it
/// (icu_tokenizer.py:45-51).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TermInfo {
    None,
    /// Query-only partial backed by the core's bounded entity table.
    Prefix,
    /// A last-word prefix that another required name term can drive.
    CandidatePrefix,
    /// A full-name completion driven by its dictionary posting.
    WholePrefix,
    /// A query-only spelling found by the Photon edit automaton.
    Fuzzy,
    /// A country term's country, lower-case ISO 3166-1 alpha-2.
    Country([u8; 2]),
    /// A category term's main tag.
    Category(Category<'static>),
}

/// A sub-index's reference to a posting list. In the core, an odd value carries a
/// singleton entity id and an even value carries a file offset, each shifted left by one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PostingRef {
    pub sub: Sub,
    pub offset: u64,
}

/// A term a lookup found. Its kind, token, word and info make it one term: a variant spelt as
/// another name is (Nominatim's `word` rows, lib-sql/tokenizer/icu_tokenizer.sql:167-193).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Term {
    pub kind: TermKind,
    pub token: String,
    /// The normalised name the term was made from, Nominatim's `word`: for a variant its source
    /// name, with the language that varied it after TERM_WORD_LANGUAGE_MARK; the token for a term
    /// made from no name.
    pub word: String,
    /// The text a query's words are matched against (Nominatim's `info.lookup`): a variant's own
    /// normalised spelling, else the word without its language.
    pub lookup_word: String,
    /// Entities with it in their names, Nominatim's `count` (tokenizer.py:85-118), summed over
    /// the sub-indexes the search reads; 1 for a term without statistics.
    pub count: u32,
    /// Entities with it in their address, Nominatim's `addr_count`, summed likewise.
    pub addr_count: u32,
    /// Part of its identity: one name can stand for two countries.
    pub info: TermInfo,
    /// Its posting list in each sub-index that holds one.
    pub postings: Vec<PostingRef>,
}

/// How far a fuzzy lookup reaches: `edits` (Damerau-Levenshtein) from the word, its first
/// `anchor` characters as typed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fuzz {
    pub edits: u8,
    pub anchor: usize,
}

/// Compiled once per typed word, shared by overlapping phrase lookups.
pub struct FuzzyWord {
    pub(crate) text: Box<str>,
    pub(crate) edits: u8,
    pub(crate) dfa: levenshtein_automata::DFA,
    pub(crate) anchor: Box<[u8]>,
}

#[cfg(test)]
thread_local! { pub(crate) static COMPILED_WORDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl FuzzyWord {
    pub(crate) fn new(word: &str, fuzz: Fuzz) -> Option<Self> {
        #[cfg(test)]
        COMPILED_WORDS.with(|n| n.set(n.get() + 1));
        let dfa = super::dictionary::edit_builder(fuzz.edits)?.build_dfa(word);
        let end = word.char_indices().nth(fuzz.anchor).map_or(word.len(), |(i, _)| i);
        Some(Self { dfa, text: word.into(), edits: fuzz.edits, anchor: word.as_bytes()[..end].into() })
    }
}

/// What a search looks terms up in: an index's term dictionaries, or an in-memory table. Each
/// lookup answers in (token, word, info) order. Capped expansions keep the
/// most frequent terms, breaking count ties in dictionary order.
pub trait TermSource {
    /// The terms of `kind` whose token is `token`, one a word.
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term>;
    /// Bounded completions from the entities in a short prefix table. Full names
    /// may complete any of the query's n-grams ending at that prefix.
    fn short_prefix(&self, _prefix: &str, _ngrams: &[&str]) -> Option<Vec<Term>> {
        None
    }
    /// The terms of `kind` whose token starts with `prefix`.
    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term>;
    /// `prefix` over the first PREFIX_RANGE_SCAN_KEYS keys of the prefix range, more than
    /// PREFIX_SCAN_KEYS, where a source bounds its scan of a prefix.
    fn prefix_range(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        self.prefix(kind, prefix, max)
    }
    /// Complete names with one independently anchored edit budget per word.
    fn fuzzy_phrase(&self, words: &[&FuzzyWord], max: usize) -> Vec<Term>;
    fn fuzzy_compiled(&self, kind: TermKind, word: &FuzzyWord, max: usize) -> Vec<Term>;
    fn fuzzy_name_terms(&self, word: &FuzzyWord, max: usize) -> (Vec<Term>, Vec<Term>) {
        (self.fuzzy_compiled(TermKind::Word, word, max), self.fuzzy_compiled(TermKind::Partial, word, max))
    }
    /// The terms of `kind` whose token is within `fuzz` of `word`.
    fn fuzzy(&self, kind: TermKind, word: &str, fuzz: Fuzz, max: usize) -> Vec<Term> {
        if max == 0 {
            return Vec::new();
        }
        let Some(word) = FuzzyWord::new(word, fuzz) else { return Vec::new() };
        self.fuzzy_compiled(kind, &word, max)
    }
}

/// Terms held in memory with their counts and no postings: what the tests of a query's reading
/// look terms up in.
#[cfg(test)]
#[derive(Default)]
pub struct MemTerms(std::collections::BTreeMap<(TermKind, String, String, TermInfo), Term>);

#[cfg(test)]
impl MemTerms {
    /// Term `token` of `kind` made from `word` (the token for ""), matched against `lookup_word`
    /// (the word without its language for ""), with Nominatim's counts and `info`.
    pub fn insert(&mut self, kind: TermKind, token: &str, (word, lookup_word): (&str, &str), (count, addr_count): (u32, u32), info: TermInfo) {
        let word = if word.is_empty() { token } else { word };
        let lookup_word = if lookup_word.is_empty() { word.split(crate::constants::TERM_WORD_LANGUAGE_MARK).next().unwrap_or(word) } else { lookup_word };
        let term = Term {
            kind,
            token: token.into(),
            word: word.into(),
            lookup_word: lookup_word.into(),
            count,
            addr_count,
            info: info.clone(),
            postings: Vec::new(),
        };
        self.0.insert((kind, token.into(), word.into(), info), term);
    }

    /// The terms of `kind` whose token `matches`, at most `max`.
    fn matching(&self, kind: TermKind, max: usize, matches: impl Fn(&str) -> bool) -> Vec<Term> {
        let mut terms: Vec<_> = self.0.values().filter(|t| t.kind == kind && matches(&t.token)).enumerate().collect();
        if terms.len() > max {
            terms.sort_by_key(|(_, term)| std::cmp::Reverse(term.count));
            terms.truncate(max);
            terms.sort_by_key(|(position, _)| *position);
        }
        terms.into_iter().map(|(_, term)| term.clone()).collect()
    }
}

#[cfg(test)]
impl TermSource for MemTerms {
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term> {
        self.matching(kind, usize::MAX, |t| t == token)
    }

    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        self.matching(kind, max, |t| t.starts_with(prefix))
    }

    fn fuzzy_phrase(&self, words: &[&FuzzyWord], max: usize) -> Vec<Term> {
        self.matching(TermKind::Word, max, |token| {
            let mut parts = token.split(' ');
            words.iter().all(|w| {
                parts.next().is_some_and(|p| {
                    p.as_bytes().starts_with(&w.anchor)
                        && matches!(w.dfa.eval(p), levenshtein_automata::Distance::Exact(_))
                })
            }) && parts.next().is_none()
        })
    }

    fn fuzzy_compiled(&self, kind: TermKind, word: &FuzzyWord, max: usize) -> Vec<Term> {
        self.matching(kind, max, |t| {
            t.as_bytes().starts_with(&word.anchor)
                && matches!(word.dfa.eval(t), levenshtein_automata::Distance::Exact(_))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_kind_has_its_letter_and_its_number() {
        let named: Vec<(char, u8)> = TermKind::ALL.iter().map(|&k| (k.letter(), k as u8)).collect();

        assert_eq!(named, [('W', 1), ('w', 2), ('P', 3), ('C', 4), ('Q', 5), ('H', 6), ('A', 7)]);
        for k in TermKind::ALL {
            assert_eq!(TermKind::from_byte(k as u8), Some(k));
        }
        assert_eq!((TermKind::from_byte(0), TermKind::from_byte(8)), (None, None));
    }

    /// Terms of "Liberty Park Drive" (the oracle's `word` rows for it) and "Austin", a road named
    /// "Liberty Park Dr", and some terms near them.
    fn liberty() -> MemTerms {
        let mut terms = MemTerms::default();
        terms.insert(TermKind::Partial, "park", ("", ""), (41_502, 120_334), TermInfo::None);
        terms.insert(TermKind::Partial, "parkway", ("", ""), (9_001, 3_012), TermInfo::None);
        terms.insert(TermKind::Partial, "spark", ("", ""), (120, 7), TermInfo::None);
        terms.insert(TermKind::Partial, "austin", ("", ""), (3_500, 280_000), TermInfo::None);
        terms.insert(TermKind::Word, "liberty park drive", ("liberty park drive", ""), (5, 2), TermInfo::None);
        terms.insert(TermKind::Word, "liberty park dr", ("liberty park drive@en", "liberty park dr"), (5, 2), TermInfo::None);
        terms.insert(TermKind::Word, "liberty park dr", ("liberty park dr", ""), (1, 0), TermInfo::None);
        terms.insert(TermKind::Word, "park", ("", ""), (300, 0), TermInfo::None);
        terms
    }

    #[test]
    fn an_exact_lookup_finds_the_terms_of_its_kind_and_token_alone() {
        let terms = liberty();

        let found = terms.exact(TermKind::Word, "liberty park drive");

        assert_eq!(found.iter().map(|t| (t.word.as_str(), t.lookup_word.as_str(), t.count)).collect::<Vec<_>>(), [("liberty park drive", "liberty park drive", 5)]);
        assert_eq!(terms.exact(TermKind::Partial, "park").iter().map(|t| (t.word.as_str(), t.lookup_word.as_str(), t.count, t.addr_count)).collect::<Vec<_>>(), [("park", "park", 41_502, 120_334)]);
        assert!(terms.exact(TermKind::Partial, "liberty park drive").is_empty());
    }

    #[test]
    fn a_variant_and_a_name_spelt_as_it_is_are_two_terms() {
        let terms = liberty();

        let found = terms.exact(TermKind::Word, "liberty park dr");

        let written: Vec<(&str, &str, u32)> = found.iter().map(|t| (t.word.as_str(), t.lookup_word.as_str(), t.count)).collect();
        assert_eq!(written, [("liberty park dr", "liberty park dr", 1), ("liberty park drive@en", "liberty park dr", 5)]);
    }

    #[test]
    fn a_prefix_lookup_finds_the_tokens_it_starts_up_to_its_most() {
        let terms = liberty();

        let tokens = |max| terms.prefix(TermKind::Partial, "par", max).into_iter().map(|t| t.token).collect::<Vec<_>>();

        assert_eq!(tokens(10), ["park", "parkway"]);
        assert_eq!(tokens(1), ["park"]);
    }

    #[test]
    fn capped_memory_expansions_select_the_same_frequent_spelling_as_the_mapped_core() {
        let mut terms = MemTerms::default();
        for (name, count) in [("parka", 1), ("parks", 10)] {
            terms.insert(TermKind::Partial, name, ("", ""), (count, 0), TermInfo::None);
        }
        let prefix = terms.prefix(TermKind::Partial, "par", 1);
        let fuzzy = terms.fuzzy(TermKind::Partial, "park", Fuzz { edits: 1, anchor: 1 }, 1);
        for found in [prefix, fuzzy] {
            assert_eq!(found[0].token, "parks");
        }
    }

    #[test]
    fn a_fuzzy_lookup_finds_the_tokens_within_its_edits_that_keep_its_anchor() {
        let terms = liberty();
        let tokens = |word, edits, anchor| {
            terms.fuzzy(TermKind::Partial, word, Fuzz { edits, anchor }, 10).into_iter().map(|t| t.token).collect::<Vec<_>>()
        };

        assert_eq!(tokens("austn", 1, 1), ["austin"]);
        assert_eq!(tokens("asutin", 1, 1), ["austin"]);
        assert!(tokens("austn", 0, 1).is_empty());
        assert!(tokens("bustin", 1, 1).is_empty());
        assert_eq!(tokens("bustin", 1, 0), ["austin"]);
    }

    #[test]
    fn a_name_stands_for_each_country_and_category_it_names() {
        let mut terms = MemTerms::default();
        terms.insert(TermKind::Country, "congo", ("", ""), (1, 1), TermInfo::Country(*b"cd"));
        terms.insert(TermKind::Country, "congo", ("", ""), (1, 1), TermInfo::Country(*b"cg"));
        let cafe = Category { class: "amenity".into(), typ: "cafe".into() };
        terms.insert(TermKind::Category, "cafe", ("", ""), (1, 1), TermInfo::Category(cafe.clone()));

        let countries: Vec<TermInfo> = terms.exact(TermKind::Country, "congo").into_iter().map(|t| t.info).collect();

        assert_eq!(countries, [TermInfo::Country(*b"cd"), TermInfo::Country(*b"cg")]);
        assert_eq!(terms.exact(TermKind::Category, "cafe").into_iter().map(|t| t.info).collect::<Vec<_>>(), [TermInfo::Category(cafe)]);
    }
}
