//! What a core index holds, as the search reads it: its entities and the records they are, its
//! terms, and its streets.
pub mod entities;
pub mod streets;
pub mod terms;

/// The sub-indexes of an index, and the posting set over the core's entities that only the full
/// profile reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Sub {
    /// Places, areas and POIs: what the shipped index holds.
    Core,
    /// Streets, named addresses and postcodes.
    Addr,
    /// The address words and categories of the core's entities.
    AddrX,
}

impl Sub {
    /// Its files' stem: `<stem>.fst`, `<stem>.post`, ...
    pub fn as_str(self) -> &'static str {
        match self {
            Sub::Core => "core",
            Sub::Addr => "addr",
            Sub::AddrX => "addr.x",
        }
    }
}

#[cfg(test)]
mod core_tests;

pub mod areas;
pub(crate) mod cache;
pub(crate) mod category_points;
pub mod chains;
mod dictionary;
mod expansions;
pub(crate) mod point_bounds;
mod posting;
pub mod prefix;
pub use crate::build::sources::CoreRecords;
#[cfg(test)]
pub(crate) use crate::build::sources::{AREA_CENTRES, COUNTRY_SCANS, FULL_READS, NAME_READS, SOURCE_ROWS};
pub use dictionary::Dictionary;
#[cfg(test)]
pub(crate) use dictionary::{BLOCK_READS, HEADER_READS};
use crate::profile::Paging;
use memmap2::Mmap;
pub use posting::PostingList;
#[cfg(test)]
pub(crate) use posting::CURSOR_SEEKS;
pub(crate) use posting::{PostingCursor, PostingUnion, UnionCache};
use std::{fs::File, io, path::Path};

pub(crate) fn map(path: &Path) -> io::Result<Mmap> {
    // Published files are replaced by rename. Their backing inodes stay immutable.
    unsafe { Mmap::map(&File::open(path)?) }
}
pub(crate) fn map_paged(path: &Path, paging: Paging) -> io::Result<Mmap> {
    let bytes = map(path)?;
    #[cfg(unix)]
    if paging == Paging::Sparse {
        let _ = bytes.advise(memmap2::Advice::Random);
    }
    Ok(bytes)
}
pub(crate) fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}
pub(crate) fn number(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_le_bytes(bytes.get(at..)?.get(..4)?.try_into().ok()?))
}
pub(crate) fn small(bytes: &[u8], at: &mut usize) -> Option<u32> {
    use crate::constants::{VARINT_CONTINUATION, VARINT_PAYLOAD_BITS};
    let first = *bytes.get(*at)?;
    if first < VARINT_CONTINUATION {
        *at += 1;
        return Some(u32::from(first));
    }
    if let Some(&second) = bytes.get(*at + 1).filter(|&&b| b < VARINT_CONTINUATION) {
        *at += 2;
        return Some(u32::from(first & !VARINT_CONTINUATION) | (u32::from(second) << VARINT_PAYLOAD_BITS));
    }
    #[cfg(test)]
    WIDE_VARINT_READS.with(|n| n.set(n.get() + 1));
    crate::varint::try_get(bytes, at)?.try_into().ok()
}
#[cfg(test)]
thread_local! { static WIDE_VARINT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// The mapped core of a published index. The directory lock spans every map.
pub struct CoreIndex {
    geographic_postings: std::sync::Mutex<areas::GeographicPostings>,
    pub entities: entities::EntityTable,
    pub chains: chains::ChainTable,
    pub areas: areas::AreaRanges,
    pub(crate) members: Option<(BlobTable, query_server::SideBlocks)>,
    pub(crate) ranks: Option<query_server::SideBlocks>,
    pub(crate) point_bounds: Option<point_bounds::PointBounds>,
    pub terms: Dictionary,
    pub prefix: prefix::PrefixTable,
}
impl CoreIndex {
    pub fn open(dir: &Path) -> io::Result<Self> {
        use crate::build::{Contended, HeldIndexDir};
        let held = HeldIndexDir::take(dir, Contended::Wait).map_err(invalid)?;
        Self::open_held(dir, &held)
    }

    pub(crate) fn open_held(dir: &Path, _held: &crate::build::HeldIndexDir) -> io::Result<Self> {
        use crate::{build::has_unfinished_publish, constants::*};
        if has_unfinished_publish(dir) {
            return Err(invalid("unfinished index publish"));
        }
        let meta: serde_json::Value = serde_json::from_reader(File::open(dir.join(META_FILE))?)?;
        if meta[META_FORMAT_KEY] != INDEX_FORMAT {
            return Err(invalid(format!("expected a format {INDEX_FORMAT} index")));
        }
        let profile =
            meta["profile"].as_str().and_then(|s| s.parse().ok()).ok_or_else(|| invalid("unknown core profile"))?;
        let entities = entities::EntityTable::open(dir)?;
        Ok(Self {
            geographic_postings: Default::default(),
            members: (profile == crate::profile::Profile::Immich).then(|| {
                let file = crate::constants::MEMBER_IDS_FILE;
                let ids = query_server::SideBlocks::open(query_server::FileBytes::Mmap(map_paged(&dir.join(file), Paging::Sparse)?), file).map_err(invalid)?;
                Ok::<_, io::Error>((BlobTable::open(&dir.join(crate::constants::MEMBERS_FILE), size_of::<u32>())?, ids))
            }).transpose()?,
            ranks: (profile == crate::profile::Profile::Immich).then(|| {
                let file = crate::constants::RANK_FILE;
                query_server::SideBlocks::open(query_server::FileBytes::Mmap(map_paged(&dir.join(file), Paging::Sparse)?), file).map_err(invalid)
            }).transpose()?,
            point_bounds: (profile == crate::profile::Profile::Immich)
                .then(|| point_bounds::PointBounds::open(dir, entities.len()))
                .transpose()?,
            chains: chains::ChainTable::open(dir, entities.len())?,
            areas: areas::AreaRanges::open(dir, entities.len(), profile)?,
            terms: Dictionary::open(dir, entities.len(), profile)?,
            prefix: prefix::PrefixTable::open(dir, entities.len(), profile.policy().paging)?,
            entities,
        })
    }

    pub fn record<'a>(&self, id: u32, records: &'a impl entities::Entities) -> Option<entities::EntityRecord<'a>> {
        records.read_in_chain(self.entities.get(id)?, self.chains.outer_slot(id))
    }

    /// The score for an ID that passed posting and range filters. Validate the row,
    /// point and name as a full read would, without fetching display tags or OSM IDs.
    pub fn candidate_importance(&self, id: u32, records: &CoreRecords<'_>) -> Option<u32> {
        let e = self.entities.get(id)?;
        if let Some((score, _)) = records.posting_rank(e) { return Some(score); }
        records.candidate_importance(e, self.chains.outer_slot(id))
    }

    pub(crate) fn candidate(&self, id: u32, records: &CoreRecords<'_>) -> Option<crate::build::sources::Candidate> {
        records.candidate(self.entities.get(id)?, self.chains.outer_slot(id))
    }

    /// Scores candidates that already passed posting and range filters. Independent
    /// readers overlap cold faults. Results retain the caller's order and tie breaks.
    pub fn rank_candidates(&self, ids: &[u32], records: &CoreRecords<'_>, mut ranked: impl FnMut(u32, u32)) {
        use crate::constants::{SCORE_BATCH_ROWS, SCORE_MIN_ROWS_PER_READER, SCORE_READERS};
        // Concurrent queries already overlap their reads. Only one borrows extra readers.
        static READERS: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let readers = (ids.len() >= SCORE_MIN_ROWS_PER_READER * 2).then(|| READERS.try_lock().ok()).flatten();
        let mut scores = [None; SCORE_BATCH_ROWS];
        for batch in ids.chunks(SCORE_BATCH_ROWS) {
            let slots = &mut scores[..batch.len()];
            let resolve = |ids: &[u32], slots: &mut [Option<u32>]| {
                for (&id, dst) in ids.iter().zip(slots) {
                    *dst = self.candidate_importance(id, records);
                }
            };
            let width = batch.len().div_ceil(SCORE_READERS).max(SCORE_MIN_ROWS_PER_READER);
            let parallel = readers.is_some()
                && batch.len() > width
                && std::thread::scope(|scope| {
                    let mut chunks = batch.chunks(width).zip(slots.chunks_mut(width));
                    let (ids, main) = chunks.next().unwrap();
                    let mut started = true;
                    for (group, outputs) in chunks {
                        started &=
                            std::thread::Builder::new().spawn_scoped(scope, move || resolve(group, outputs)).is_ok();
                    }
                    resolve(ids, main);
                    started
                });
            if !parallel {
                resolve(batch, slots);
            }
            for (&id, &score) in batch.iter().zip(slots.iter()) {
                if let Some(score) = score {
                    ranked(id, score);
                }
            }
        }
    }

    /// The most important readable matches of a posting after the caller's filters.
    pub fn best(
        &self,
        posting: terms::PostingRef,
        records: &impl entities::Entities,
        limit: usize,
        mut accept: impl FnMut(u32, &entities::EntityRecord<'_>) -> bool,
    ) -> Vec<u32> {
        let Some(list) = self.terms.posting(posting) else { return Vec::new() };
        list.best(limit, |id| {
            let row = self.record(id, records)?;
            accept(id, &row).then(|| (row.importance / crate::constants::IMP_UNIT).round() as u32)
        })
    }
}

/// A counted table of offsets followed by their blob. The terminal row bounds the last slice.
pub(crate) struct BlobTable {
    bytes: Mmap,
    rows: usize,
    stride: usize,
    blob: usize,
}
impl BlobTable {
    fn open(path: &Path, stride: usize) -> io::Result<Self> {
        let bytes = map(path)?;
        let rows = number(&bytes, 0).ok_or_else(|| invalid("missing row count"))? as usize;
        let blob = rows
            .checked_add(1)
            .and_then(|n| n.checked_mul(stride))
            .and_then(|n| n.checked_add(4))
            .ok_or_else(|| invalid("table size overflow"))?;
        if blob > bytes.len() || number(&bytes, blob - 4).map(|n| n as usize) != Some(bytes.len() - blob) {
            return Err(invalid("bad blob length"));
        }
        Ok(Self { bytes, rows, stride, blob })
    }
    fn field(&self, row: usize, col: usize) -> Option<u32> {
        if row > self.rows {
            return None;
        }
        number(&self.bytes, 4 + row * self.stride + col)
    }
    pub(crate) fn slice(&self, row: usize) -> Option<&[u8]> {
        if row >= self.rows {
            return None;
        }
        let col = self.stride - 4;
        let blob = &self.bytes[self.blob..];
        blob.get(self.field(row, col)? as usize..self.field(row + 1, col)? as usize)
    }
}

#[cfg(test)]
pub(crate) mod street_tests;

#[cfg(test)]
thread_local! { static TERM_MERGES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub struct FullIndex {
    expansions: expansions::Expansions,
    pub(crate) unions: UnionCache,
    pub core: CoreIndex,
    pub addr: streets::AddrIndex,
}
impl FullIndex {
    pub fn open(dir: &Path) -> io::Result<Self> {
        let held = crate::build::HeldIndexDir::take(dir, crate::build::Contended::Wait).map_err(invalid)?;
        Self::open_held(dir, &held)
    }
    pub(crate) fn open_held(dir: &Path, held: &crate::build::HeldIndexDir) -> io::Result<Self> {
        let meta: serde_json::Value = serde_json::from_reader(File::open(dir.join(crate::constants::META_FILE))?)?;
        if !meta["addr"]["category_postings"].is_u64() {
            return Err(invalid("missing address generation with category postings"));
        }
        let core = CoreIndex::open_held(dir, held)?;
        if core.areas.profile != crate::profile::Profile::Full {
            return Err(invalid("expected a full-profile index"));
        }
        let addr = streets::AddrIndex::open(dir, core.entities.len())?;
        Ok(Self {
            core,
            addr,
            expansions: Default::default(),
            unions: UnionCache::new(
                crate::constants::POSTING_UNION_CACHE_BYTES,
                crate::constants::POSTING_UNION_CACHE_ENTRIES,
            ),
        })
    }
    pub fn posting(&self, r: terms::PostingRef) -> Option<PostingList<'_>> {
        match r.sub {
            Sub::Core => self.core.terms.posting(r),
            Sub::Addr => self.addr.terms.posting(r),
            Sub::AddrX => self.addr.cross.posting(r),
        }
    }
    fn terms_from(&self, mut lookup: impl FnMut(&Dictionary) -> Vec<terms::Term>, max: usize) -> Vec<terms::Term> {
        #[cfg(test)]
        TERM_MERGES.with(|n| n.set(n.get() + 1));
        let mut terms = std::collections::BTreeMap::new();
        for dictionary in [&self.core.terms, &self.addr.terms, &self.addr.cross] {
            for t in lookup(dictionary) {
                let key = (t.token.clone(), t.word.clone(), t.lookup_word.clone(), t.info.clone());
                terms
                    .entry(key)
                    .and_modify(|a: &mut terms::Term| {
                        a.count = a.count.saturating_add(t.count);
                        a.addr_count = a.addr_count.saturating_add(t.addr_count);
                        a.postings.extend(&t.postings);
                    })
                    .or_insert(t);
            }
        }
        terms.into_values().take(max).collect()
    }
}
impl terms::TermSource for FullIndex {
    fn exact(&self, k: terms::TermKind, s: &str) -> Vec<terms::Term> {
        use terms::{Term, TermInfo, TermKind};
        let mut result = self.terms_from(|d| d.exact(k, s), usize::MAX);
        if matches!(k, TermKind::Partial | TermKind::Word)
            && s.len() == crate::constants::US_ZIP_DIGITS
            && s.bytes().all(|c| c.is_ascii_digit())
        {
            let mut key = [0; crate::constants::US_ZIP_DIGITS + 1];
            key[0] = k as u8;
            key[1..].copy_from_slice(s.as_bytes());
            if let Some(count) = self.addr.numeric_refs.get(key).and_then(|n| u32::try_from(n).ok()) {
                if let Some(term) = result.iter_mut().find(|t| t.word == s) {
                    term.count = term.count.saturating_add(count);
                } else {
                    result.push(Term {
                        kind: k,
                        token: s.into(),
                        word: s.into(),
                        lookup_word: s.into(),
                        count,
                        addr_count: 0,
                        info: TermInfo::None,
                        postings: Vec::new(),
                    });
                }
            }
        }
        result
    }
    fn prefix(&self, k: terms::TermKind, s: &str, max: usize) -> Vec<terms::Term> {
        self.expansions
            .read(expansions::Expansion::Prefix(k, s.into()), max, || self.terms_from(|d| d.prefix(k, s, max), max))
    }
    fn prefix_range(&self, k: terms::TermKind, s: &str, max: usize) -> Vec<terms::Term> {
        self.expansions.read(expansions::Expansion::Range(k, s.into()), max, || {
            // The dictionaries' completions merged, the most frequent as a name or address word kept.
            let mut terms = self.terms_from(|d| d.prefix_range(k, s, max), usize::MAX);
            if terms.len() > max {
                let weight = |t: &terms::Term| std::cmp::Reverse(t.count.max(t.addr_count));
                let mut order: Vec<usize> = (0..terms.len()).collect();
                order.sort_by_key(|&i| (weight(&terms[i]), i));
                let mut keep = vec![false; terms.len()];
                for &i in &order[..max] {
                    keep[i] = true;
                }
                let mut flags = keep.into_iter();
                terms.retain(|_| flags.next().unwrap_or(false));
            }
            // A dictionary that cut a kept token from its own range still holds its postings.
            let tokens: std::collections::BTreeSet<String> = terms.into_iter().map(|t| t.token).collect();
            tokens.iter().flat_map(|t| self.terms_from(|d| d.exact(k, t), usize::MAX)).collect()
        })
    }
    fn fuzzy_phrase(&self, words: &[&terms::FuzzyWord], max: usize) -> Vec<terms::Term> {
        self.expansions.read(
            expansions::Expansion::Phrase(words.iter().copied().map(Into::into).collect()),
            max,
            || self.terms_from(|d| d.fuzzy_phrase(words, max), max),
        )
    }
    fn fuzzy_compiled(&self, k: terms::TermKind, word: &terms::FuzzyWord, max: usize) -> Vec<terms::Term> {
        self.expansions.read(expansions::Expansion::Word(k, word.into()), max, || {
            self.terms_from(|d| d.fuzzy_compiled(k, word, max), max)
        })
    }
}
