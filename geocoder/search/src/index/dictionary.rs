use super::{invalid, map_paged, terms::*, PostingList, Sub};
use crate::{
    constants::{INLINE_POSTING, MAX_KEY_BYTES, TERM_BLOCK, TERM_BLOCK_ROWS},
    keys::Keys,
};
use crate::profile::Profile;
use fst::Automaton;
use levenshtein_automata::{Distance, LevenshteinAutomatonBuilder, SINK_STATE};
use memmap2::Mmap;
use std::{io, path::Path};

#[cfg(test)]
thread_local! { pub(crate) static HEADER_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static BLOCK_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub struct Dictionary {
    fst: Keys<Mmap>,
    post: Mmap,
    entities: u32,
    sub: Sub,
    head_rows: usize,
    shared_names: bool,
}
impl Dictionary {
    pub(crate) fn open(dir: &Path, entities: u32, profile: Profile) -> io::Result<Self> {
        Self::for_sub(dir, entities, Sub::Core, profile)
    }
    pub(crate) fn for_sub(dir: &Path, entities: u32, sub: Sub, profile: Profile) -> io::Result<Self> {
        let policy = profile.policy();
        Ok(Self {
            head_rows: policy.posting_head,
            shared_names: profile == Profile::Immich,
            sub,
            fst: Keys::new(map_paged(&dir.join(format!("{}.fst", sub.as_str())), policy.paging)?).map_err(invalid)?,
            post: map_paged(&dir.join(format!("{}.post", sub.as_str())), policy.paging)?,
            entities,
        })
    }
    pub fn posting(&self, reference: PostingRef) -> Option<PostingList<'_>> {
        #[cfg(test)]
        HEADER_READS.with(|n| n.set(n.get() + 1));
        if reference.sub != self.sub {
            return None;
        }
        PostingList::read(&self.post, reference, self.entities, self.head_rows)
    }
    fn decode(&self, key: &[u8], value: u64) -> Option<Term> {
        let posting = PostingRef { sub: self.sub, offset: value };
        let list = self.posting(posting)?;
        Self::term(key, list.count, list.addr_count, vec![posting])
    }
    pub(crate) fn term(key: &[u8], count: u32, addr_count: u32, postings: Vec<PostingRef>) -> Option<Term> {
        let (&byte, tail) = key.split_first()?;
        let kind = TermKind::from_byte(byte)?;
        let sep = tail.iter().position(|&b| b == 0)?;
        let token = std::str::from_utf8(&tail[..sep]).ok()?;
        let mut suffix = &tail[sep + 1..];
        let mut word = token.to_string();
        if matches!(kind, TermKind::Word | TermKind::Country | TermKind::HouseNumber) {
            let (&order, rest) = suffix.split_first()?;
            suffix = rest;
            if order != crate::constants::WORD_SAME {
                let (length, rest) = suffix.split_at_checked(2)?;
                let length = u16::from_be_bytes(length.try_into().ok()?);
                let shared = match order {
                    crate::constants::WORD_BEFORE => length,
                    crate::constants::WORD_AFTER => u16::MAX - length,
                    _ => return None,
                };
                let n = rest.iter().position(|&b| b == 0).unwrap_or(rest.len());
                let mut bytes = token.as_bytes().get(..usize::from(shared))?.to_vec();
                bytes.extend_from_slice(&rest[..n]);
                word = String::from_utf8(bytes).ok()?;
                suffix = &rest[n..];
            }
        }
        let mut fields = suffix.split(|&b| b == 0);
        if !fields.next()?.is_empty() {
            return None;
        }
        let lookup = match fields.next() {
            None | Some([]) => default_lookup(kind, &word).into_owned(),
            Some([crate::constants::LOOKUP_IS_TOKEN]) => token.to_owned(),
            Some(s) => std::str::from_utf8(s).ok()?.to_owned(),
        };
        let info = if matches!(kind, TermKind::Country | TermKind::Postcode) {
            TermInfo::Country(fields.next()?.try_into().ok()?)
        } else {
            TermInfo::None
        };
        if fields.next().is_some() {
            return None;
        }
        Some(Term { kind, token: token.into(), word, lookup_word: lookup, count, addr_count, info, postings })
    }
    fn route_kind(&self, kind: TermKind) -> u8 {
        if self.shared_names && kind == TermKind::Partial { TermKind::Word as u8 } else { kind as u8 }
    }

    fn visit_kind<A: Automaton>(&self, kind: TermKind, aut: A, anchor: &[u8], mut visit: impl FnMut(&[u8], u64) -> bool) -> bool {
        if !self.shared_names || !matches!(kind, TermKind::Word | TermKind::Partial) {
            return self.visit(aut, anchor, visit);
        }
        let mut logical = Vec::new();
        self.visit(aut, anchor, |key, offset| {
            if TermKind::stored(key, self.shared_names) != Some(kind) { return true; }
            if kind == TermKind::Word { return visit(key, offset); }
            logical.clear();
            logical.push(kind as u8);
            logical.extend_from_slice(&key[1..]);
            visit(&logical, offset)
        })
    }

    /// A complete, bounded set of possible matches for a candidate's last word.
    /// Every W spelling contributes a w key for its first word. Absence from a
    /// complete w union therefore rules out both matches without reading names.
    pub(crate) fn prefix_members(&self, prefix: &str, max_keys: usize, max_rows: usize) -> Option<Vec<u32>> {
        let start = format!("{}{prefix}", self.route_kind(TermKind::Partial) as char);
        let mut lists = Vec::new();
        let mut rows = 0;
        let complete = self.visit_kind(TermKind::Partial, Prefix(start.as_bytes()), start.as_bytes(), |_, offset| {
            if lists.len() >= max_keys {
                return false;
            }
            let Some(list) = self.posting(PostingRef { sub: self.sub, offset }) else { return false };
            rows += list.df as usize;
            if rows > max_rows {
                return false;
            }
            lists.push(list);
            true
        });
        if !complete {
            return None;
        }
        let mut ids = Vec::with_capacity(rows);
        for list in lists {
            let first = ids.len();
            ids.extend(list.ids());
            if ids.len() - first != list.df as usize {
                return None;
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Some(ids)
    }

    fn common<A: Automaton>(&self, kind: TermKind, aut: A, anchor: &[u8], max: usize, scan_limit: usize) -> Vec<Term> {
        self.common_by(kind, aut, anchor, max, scan_limit, |count, _| count)
    }

    /// The `max` terms of the first `scan_limit` keys `aut` accepts that weigh most by `weight`
    /// of their counts (count, addr_count).
    fn common_by<A: Automaton>(
        &self,
        kind: TermKind,
        aut: A,
        anchor: &[u8],
        max: usize,
        scan_limit: usize,
        weight: impl Fn(u32, u32) -> u32,
    ) -> Vec<Term> {
        if max == 0 { return Vec::new(); }
        let mut best = BestTerms::default();
        let mut scanned = 0;
        self.visit_kind(kind, aut, anchor, |key, value| {
            scanned += 1;
            if let Some(list) = self.posting(PostingRef { sub: self.sub, offset: value }) {
                best.keep(max, key, kind, value, list, weight(list.count, list.addr_count));
            }
            scanned < scan_limit
        });
        best.finish(self.sub)
    }

    pub(super) fn fuzzy_words(&self, kind: TermKind, words: &[&FuzzyWord], max: usize) -> Vec<Term> {
        let mut anchor = vec![self.route_kind(kind)];
        if let Some(first) = words.first() {
            anchor.extend_from_slice(&first.anchor);
        }
        self.common(kind, Fuzzy { kind: self.route_kind(kind), words }, &anchor, max, usize::MAX)
    }

    pub(crate) fn fuzzy_name_terms(&self, word: &FuzzyWord, max: usize) -> Vec<Term> {
        if !self.shared_names {
            let mut names = self.fuzzy_words(TermKind::Word, &[word], max);
            names.extend(self.fuzzy_words(TermKind::Partial, &[word], max));
            return names;
        }
        if max == 0 { return Vec::new(); }
        let mut anchor = vec![TermKind::Word as u8];
        anchor.extend_from_slice(&word.anchor);
        let words = [word];
        let mut names = BestTerms::default();
        let mut partials = BestTerms::default();
        self.visit(Fuzzy { kind: TermKind::Word as u8, words: &words }, &anchor, |key, offset| {
            let Some(kind) = TermKind::stored(key, self.shared_names) else { return true };
            if let Some(list) = self.posting(PostingRef { sub: self.sub, offset }) {
                let best = if kind == TermKind::Partial { &mut partials } else { &mut names };
                best.keep(max, key, kind, offset, list, list.count);
            }
            true
        });
        let mut out = names.finish(self.sub);
        out.extend(partials.finish(self.sub));
        out
    }

    fn visit<A: Automaton>(&self, aut: A, anchor: &[u8], mut visit: impl FnMut(&[u8], u64) -> bool) -> bool {
        let mut complete = true;
        let mut stream = self.fst.search_anchored(Routes(&aut), anchor);
        let mut key = Vec::new();
        while let Some((route, value, state)) = stream.next_ref() {
            if value & TERM_BLOCK == 0 {
                if aut.is_match(state) && !visit(route, value >> 1) {
                    return false;
                }
                continue;
            }
            #[cfg(test)]
            BLOCK_READS.with(|n| n.set(n.get() + 1));
            let offset = value >> 1;
            let Some(mut at) = usize::try_from(offset).ok() else {
                complete = false;
                continue;
            };
            let Some(n) = super::small(&self.post, &mut at).filter(|&n| n as usize <= TERM_BLOCK_ROWS) else {
                complete = false;
                continue;
            };
            key.clear();
            key.extend_from_slice(route);
            for _ in 0..n {
                let Some(posting) = self.block_entry(route.len(), &mut key, offset, &mut at) else {
                    complete = false;
                    break;
                };
                if accepts(&aut, state, &key[route.len()..]) && !visit(&key, posting) {
                    return false;
                }
            }
        }
        complete
    }
    fn block_entry(&self, prefix: usize, key: &mut Vec<u8>, block: u64, at: &mut usize) -> Option<u64> {
        let shared = prefix.checked_add(super::small(&self.post, at)? as usize)?;
        let length = super::small(&self.post, at)? as usize;
        if shared > key.len() || shared.checked_add(length)? > MAX_KEY_BYTES {
            return None;
        }
        let suffix = self.post.get(*at..)?.get(..length)?;
        key.truncate(shared);
        key.extend_from_slice(suffix);
        *at += length;
        let value = crate::varint::try_get(&self.post, at)?;
        if value & INLINE_POSTING != 0 {
            Some(value)
        } else {
            Some(block.checked_sub(value >> 1)? << 1)
        }
    }
}

/// Each name kind has its own quota. At equal weight the earlier key wins.
#[derive(Default)]
struct BestTerms(std::collections::BinaryHeap<(std::cmp::Reverse<u32>, Vec<u8>, u64, u32, u32)>);
impl BestTerms {
    fn keep(&mut self, max: usize, key: &[u8], kind: TermKind, offset: u64, list: PostingList, weight: u32) {
        use std::cmp::Reverse;
        if self.0.len() == max {
            if self.0.peek().is_some_and(|(Reverse(cut), ..)| weight <= *cut) { return; }
            self.0.pop();
        }
        let mut logical = key.to_vec();
        logical[0] = kind as u8;
        self.0.push((Reverse(weight), logical, offset, list.count, list.addr_count));
    }

    fn finish(self, sub: Sub) -> Vec<Term> {
        let mut kept = self.0.into_vec();
        kept.sort_unstable_by(|a, b| a.1.cmp(&b.1));
        kept.into_iter().filter_map(|(_, key, offset, count, addr_count)| {
            Dictionary::term(&key, count, addr_count, vec![PostingRef { sub, offset }])
        }).collect()
    }
}

struct Prefix<'a>(&'a [u8]);

impl Automaton for Prefix<'_> {
    type State = Option<usize>;
    fn start(&self) -> Self::State {
        Some(0)
    }
    fn is_match(&self, state: &Self::State) -> bool {
        *state == Some(self.0.len())
    }
    fn can_match(&self, state: &Self::State) -> bool {
        state.is_some()
    }
    fn will_always_match(&self, state: &Self::State) -> bool {
        self.is_match(state)
    }
    fn accept(&self, state: &Self::State, byte: u8) -> Self::State {
        let pos = (*state)?;
        match self.0.get(pos) {
            Some(&expected) => (expected == byte).then_some(pos + 1),
            None => Some(pos),
        }
    }
}

// A route may end before the automaton has consumed the query. Its block
// supplies the rest of each key, including its source-word identity.
struct Routes<'a, A>(&'a A);
impl<A: Automaton> Automaton for Routes<'_, A> {
    type State = A::State;
    fn start(&self) -> A::State {
        self.0.start()
    }
    fn is_match(&self, s: &A::State) -> bool {
        self.0.can_match(s)
    }
    fn can_match(&self, s: &A::State) -> bool {
        self.0.can_match(s)
    }
    fn accept(&self, s: &A::State, b: u8) -> A::State {
        self.0.accept(s, b)
    }
}

fn accepts<A: Automaton>(aut: &A, route: &A::State, suffix: &[u8]) -> bool {
    if aut.will_always_match(route) {
        return true;
    }
    let Some((&first, rest)) = suffix.split_first() else { return aut.is_match(route) };
    let mut state = aut.accept(route, first);
    for &byte in rest {
        if aut.will_always_match(&state) {
            return true;
        }
        state = aut.accept(&state, byte);
        if !aut.can_match(&state) {
            return false;
        }
    }
    aut.is_match(&state)
}
// The matcher consumes only the token. A successful token then accepts its identity suffix.
struct Fuzzy<'a> {
    kind: u8,
    words: &'a [&'a FuzzyWord],
}
#[derive(Clone, Copy)]
enum State {
    Kind,
    Token(usize, u32, usize),
    Suffix,
    Dead,
}
impl Automaton for Fuzzy<'_> {
    type State = State;
    fn start(&self) -> State {
        State::Kind
    }
    fn is_match(&self, s: &State) -> bool {
        matches!(s, State::Suffix)
    }
    fn will_always_match(&self, s: &State) -> bool {
        matches!(s, State::Suffix)
    }
    fn can_match(&self, s: &State) -> bool {
        !matches!(s, State::Dead)
    }
    fn accept(&self, s: &State, b: u8) -> State {
        match *s {
            State::Kind if b == self.kind && !self.words.is_empty() => {
                State::Token(0, self.words[0].dfa.initial_state(), 0)
            }
            State::Token(i, q, pos) => {
                let word = &self.words[i];
                if b == 0 || (b == b' ' && self.words.len() > 1) {
                    if pos < word.anchor.len() || !matches!(word.dfa.distance(q), Distance::Exact(_)) {
                        return State::Dead;
                    }
                    return match (b, self.words.get(i + 1)) {
                        (0, None) => State::Suffix,
                        (b' ', Some(next)) => State::Token(i + 1, next.dfa.initial_state(), 0),
                        _ => State::Dead,
                    };
                }
                let next = word.dfa.transition(q, b);
                if next == SINK_STATE || word.anchor.get(pos).is_some_and(|&a| a != b) {
                    State::Dead
                } else {
                    State::Token(i, next, pos + 1)
                }
            }
            State::Suffix => State::Suffix,
            _ => State::Dead,
        }
    }
}
pub(super) fn edit_builder(edits: u8) -> Option<&'static LevenshteinAutomatonBuilder> {
    use crate::constants::PHOTON_MAX_EDITS;
    use std::sync::OnceLock;
    static BUILDERS: [OnceLock<LevenshteinAutomatonBuilder>; PHOTON_MAX_EDITS as usize + 1] =
        [const { OnceLock::new() }; PHOTON_MAX_EDITS as usize + 1];
    Some(BUILDERS.get(usize::from(edits))?.get_or_init(|| LevenshteinAutomatonBuilder::new(edits, true)))
}

impl TermSource for Dictionary {
    fn exact(&self, kind: TermKind, token: &str) -> Vec<Term> {
        if token.contains('\0') {
            return Vec::new();
        }
        let key = format!("{}{token}\0", self.route_kind(kind) as char);
        let mut terms = Vec::new();
        self.visit_kind(kind, Prefix(key.as_bytes()), key.as_bytes(), |key, value| {
            terms.extend(self.decode(key, value));
            true
        });
        terms
    }
    fn prefix(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        if prefix.contains('\0') {
            return Vec::new();
        }
        let key = format!("{}{prefix}", self.route_kind(kind) as char);
        self.common(kind, Prefix(key.as_bytes()), key.as_bytes(), max, crate::constants::PREFIX_SCAN_KEYS)
    }
    fn prefix_range(&self, kind: TermKind, prefix: &str, max: usize) -> Vec<Term> {
        if prefix.contains('\0') {
            return Vec::new();
        }
        // The word only restricts: as a name or as an address word, as often as either.
        let key = format!("{}{prefix}", self.route_kind(kind) as char);
        let range = crate::constants::PREFIX_RANGE_SCAN_KEYS;
        self.common_by(kind, Prefix(key.as_bytes()), key.as_bytes(), max, range, |count, addr| count.max(addr))
    }
    fn fuzzy_compiled(&self, kind: TermKind, word: &FuzzyWord, max: usize) -> Vec<Term> {
        self.fuzzy_words(kind, &[word], max)
    }

    fn fuzzy_phrase(&self, words: &[&FuzzyWord], max: usize) -> Vec<Term> {
        self.fuzzy_words(TermKind::Word, words, max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_term_block_continues_its_automaton_from_the_shared_route() {
        use std::cell::Cell;
        struct Count(Cell<usize>);
        impl Automaton for Count {
            type State = bool;
            fn start(&self) -> bool {
                false
            }
            fn is_match(&self, state: &bool) -> bool {
                *state
            }
            fn accept(&self, state: &bool, byte: u8) -> bool {
                if byte == b'@' {
                    self.0.set(self.0.get() + 1);
                }
                *state || byte == b'@'
            }
        }
        let dir = crate::fixture::TempDir::new("dictionary-shared-route");
        let route = b"@name";
        let mut fst = fst::MapBuilder::memory();
        fst.insert(route, TERM_BLOCK).unwrap();
        std::fs::write(dir.0.join("core.fst"), fst.into_inner().unwrap()).unwrap();
        std::fs::write(dir.0.join("core.post"), [2, 0, 2, b'x', 0, 1, 0, 2, b'y', 0, 1]).unwrap();
        let dictionary = Dictionary::open(&dir.0, 1, Profile::Full).unwrap();
        let count = Count(Cell::new(0));
        let mut keys = Vec::new();
        assert!(dictionary.visit(&count, b"@", |key, _| {
            keys.push(key.to_vec());
            true
        }));
        assert_eq!(keys, [b"@namex\0", b"@namey\0"]);
        assert_eq!(count.0.get(), 1, "the route was replayed for block entries");
    }

    #[test]
    fn invalid_block_entries_do_not_hide_the_next_route() {
        let dir = crate::fixture::TempDir::new("dictionary-damage");
        let mut fst = fst::MapBuilder::memory();
        let word = TermKind::Word as u8;
        fst.insert([word, b'a'], TERM_BLOCK).unwrap();
        fst.insert([word, b'z', 0, crate::constants::WORD_SAME], INLINE_POSTING << 1).unwrap();
        std::fs::write(dir.0.join("core.fst"), fst.into_inner().unwrap()).unwrap();
        let same = crate::constants::WORD_SAME;
        for (block, matches) in [
            (vec![2, 0, 2, 0, same, 1, 0, 3, b'b', 0, same, 1], 2),
            (vec![TERM_BLOCK_ROWS as u8 + 1], 0),
            (vec![1, 1, 0, 1], 0),
            (vec![1, 0, 5, 0], 0),
            (vec![1, 0, 2, 0, same, 2], 0),
            (vec![2, 0, 2, 0, same, 1], 1),
        ] {
            std::fs::write(dir.0.join("core.post"), block).unwrap();
            let dictionary = Dictionary::open(&dir.0, 1, Profile::Full).unwrap();
            assert_eq!(dictionary.prefix(TermKind::Word, "a", 4).len(), matches);
            assert_eq!(dictionary.exact(TermKind::Word, "z").len(), 1);
        }
    }

    #[test]
    fn fuzzy_lookups_share_the_tables_for_each_supported_distance() {
        for edits in 0..=crate::constants::PHOTON_MAX_EDITS {
            let builder = edit_builder(edits).unwrap();
            assert!(std::ptr::eq(builder, edit_builder(edits).unwrap()));
        }
        assert!(edit_builder(crate::constants::PHOTON_MAX_EDITS + 1).is_none());
    }
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn sparse_dictionary_queries_do_not_read_ahead_on_disk() {
    let dir = crate::fixture::TempDir::new("random-dictionary");
    let mut fst = fst::MapBuilder::memory();
    fst.insert("a", 1).unwrap();
    std::fs::write(dir.0.join("core.fst"), fst.into_inner().unwrap()).unwrap();
    std::fs::write(dir.0.join("core.post"), [0]).unwrap();
    let _dictionary = Dictionary::open(&dir.0, 1, Profile::Immich).unwrap();
    let maps = std::fs::read_to_string("/proc/self/smaps").unwrap();
    for name in ["core.fst", "core.post"] {
        let path = dir.0.join(name);
        let mut lines = maps.lines().skip_while(|l| !l.ends_with(path.to_str().unwrap()));
        assert!(lines.next().is_some());
        let flags = lines.find(|l| l.starts_with("VmFlags:")).unwrap();
        assert!(flags.split_whitespace().any(|flag| flag == "rr"), "{name}: {flags}");
    }
}

#[cfg(test)]
#[test]
fn term_blocks_consume_their_shared_route_once() {
    struct Count<'a>(&'a std::cell::Cell<usize>);
    impl Automaton for Count<'_> {
        type State = ();
        fn start(&self) {}
        fn is_match(&self, _: &()) -> bool {
            true
        }
        fn accept(&self, _: &(), _: u8) {
            self.0.set(self.0.get() + 1);
        }
    }
    let dir = crate::fixture::TempDir::new("shared-route");
    let route = b"long common prefix";
    let suffixes = b"abcdef";
    let mut fst = fst::MapBuilder::memory();
    fst.insert(route, TERM_BLOCK).unwrap();
    std::fs::write(dir.0.join("core.fst"), fst.into_inner().unwrap()).unwrap();
    let mut block = vec![suffixes.len() as u8];
    for &b in suffixes {
        block.extend([0, 1, b, 1]);
    }
    std::fs::write(dir.0.join("core.post"), block).unwrap();
    let dict = Dictionary::open(&dir.0, 1, Profile::Full).unwrap();
    let bytes = std::cell::Cell::new(0);
    let mut seen = Vec::new();
    assert!(dict.visit(Count(&bytes), b"", |key, _| {
        seen.push(*key.last().unwrap());
        true
    }));
    assert_eq!(seen, suffixes);
    assert_eq!(bytes.get(), route.len() + suffixes.len());
}
