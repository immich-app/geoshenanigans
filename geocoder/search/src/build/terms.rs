use super::{
    counts::Coverage,
    dictionary::TermBlocks,
    fst_writer::FstWriter,
    sources::{CoreRecords, SourceRow},
    write::{invalid_size, writer},
    BuildOpts,
};
use crate::{
    constants::*,
    index::{
        areas::AreaRanges,
        entities::{EntityKind, EntityRef},
        invalid, map, number,
        terms::TermKind,
    },
    sort::{ExternalSort, SortRecord, SortedRuns},
    text::{
        normalize::{name_normalized, transliterated},
        sanitize::Place,
        variants::{Spelling, Variants},
    },
    varint,
};
use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap},
    fs::File,
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, BufReader, BufWriter, Seek, Write},
    path::{Path, PathBuf},
    time::Instant,
};

pub(super) fn key(kind: TermKind, token: &str, word: &str, lookup: &str, cc: Option<&str>) -> Vec<u8> {
    let mut b = vec![kind as u8];
    b.extend_from_slice(token.as_bytes());
    b.push(0);
    if matches!(kind, TermKind::Word | TermKind::Country | TermKind::HouseNumber) {
        // The middle tag elides the overwhelmingly common word identical to its token,
        // without moving it ahead of alphabetically earlier variant sources.
        b.push(match word.cmp(token) {
            std::cmp::Ordering::Less => WORD_BEFORE,
            std::cmp::Ordering::Equal => WORD_SAME,
            std::cmp::Ordering::Greater => WORD_AFTER,
        });
        if word != token {
            let shared = word.bytes().zip(token.bytes()).take_while(|(a, b)| a == b).count().min(u16::MAX as usize);
            let length = if word < token { shared as u16 } else { u16::MAX - shared as u16 };
            b.extend_from_slice(&length.to_be_bytes());
            b.extend_from_slice(&word.as_bytes()[shared..]);
        }
    }
    let default = crate::index::terms::default_lookup(kind, word);
    if lookup != default || cc.is_some() {
        b.push(0);
        if lookup != default {
            if lookup == token {
                b.push(LOOKUP_IS_TOKEN)
            } else {
                b.extend_from_slice(lookup.as_bytes())
            }
        }
    }
    if let Some(cc) = cc {
        b.push(0);
        b.extend_from_slice(cc.as_bytes())
    }
    b
}

struct CachedName {
    name: String,
    language: Option<&'static str>,
    spellings: Vec<Spelling>,
}

/// Most repeated brands reuse a small set of names and analyses. Each slot has a
/// byte ceiling, so one multilingual name cannot evict the sort's memory budget.
struct SpellingCache {
    slots: Vec<Option<CachedName>>,
}
impl SpellingCache {
    fn new(slots: usize) -> Self {
        Self { slots: (0..slots).map(|_| None).collect() }
    }
    fn with(&mut self, name: &str, language: Option<&'static str>, mut use_spelling: impl FnMut(&Spelling)) {
        let mut h = DefaultHasher::new();
        (name, language).hash(&mut h);
        let Some(i) = (h.finish() as usize).checked_rem(self.slots.len()) else {
            Variants::get().spellings(&name_normalized(name), language).iter().for_each(use_spelling);
            return;
        };
        if let Some(hit) = self.slots[i].as_ref().filter(|c| c.language == language && c.name == name) {
            hit.spellings.iter().for_each(use_spelling);
            return;
        }
        let values = Variants::get().spellings(&name_normalized(name), language);
        values.iter().for_each(&mut use_spelling);
        let bytes = size_of::<CachedName>()
            + name.len()
            + values.capacity() * size_of::<Spelling>()
            + values.iter().map(|s| s.token.capacity() + s.word.capacity() + s.lookup.capacity()).sum::<usize>();
        if bytes <= SPELLING_SLOT_BYTES {
            self.slots[i] = Some(CachedName { name: name.into(), language, spellings: values });
        }
    }
}

#[derive(Copy, Clone, Hash, PartialEq, Eq)]
struct NameInput {
    name: u32,
    own: Option<u32>,
    bundle: Option<u32>,
    poi: bool,
    country_term: bool,
    country: [u8; 2],
}

impl NameInput {
    fn new(records: &CoreRecords, e: EntityRef, row: SourceRow, country: [u8; 2]) -> Self {
        Self {
            name: row.name_id(),
            own: matches!(row, SourceRow::Area(_)).then(|| records.geo.admin_own_name(e.record())).flatten(),
            bundle: records.bundle_id(e),
            poi: e.kind() == EntityKind::Poi,
            country_term: row.is_country(),
            country,
        }
    }

    // Keep a window of display names hot while walking its tag bundles in offset order.
    fn sort_row(self, entity: EntityRef, id: u32, importance: u32) -> [u32; 8] {
        let country = u32::from(u16::from_be_bytes(self.country));
        let scope = country | (u32::from(self.country_term) << u16::BITS);
        [
            self.name / NAME_WINDOW_BYTES,
            self.bundle.unwrap_or(query_server::NO_DATA),
            self.name,
            self.own.unwrap_or(query_server::NO_DATA),
            scope,
            entity.packed(),
            id,
            importance,
        ]
    }

    fn from_row([_, bundle, name, own, scope, packed, id, importance]: [u32; 8]) -> (Self, EntityRef, u32, u32) {
        let entity = EntityRef::unpack(packed).unwrap();
        let input = Self {
            name,
            own: (own != query_server::NO_DATA).then_some(own),
            bundle: (bundle != query_server::NO_DATA).then_some(bundle),
            poi: entity.kind() == EntityKind::Poi,
            country_term: scope >> u16::BITS != 0,
            country: (scope as u16).to_be_bytes(),
        };
        (input, entity, id, importance)
    }
}

/// Bundle and display-name offsets identify every language tag before opening a string page.
struct KeyCache {
    slots: Vec<Option<(NameInput, Vec<Vec<u8>>)>>,
}
impl KeyCache {
    fn new(n: usize) -> Self {
        Self { slots: vec![None; n] }
    }

    fn with<R>(
        &mut self,
        input: NameInput,
        make: impl FnOnce() -> Vec<Vec<u8>>,
        use_keys: impl FnOnce(&[Vec<u8>]) -> R,
    ) -> R {
        let mut hash = DefaultHasher::new();
        input.hash(&mut hash);
        let Some(i) = (hash.finish() as usize).checked_rem(self.slots.len()) else {
            return use_keys(&make());
        };
        if let Some((_, keys)) = self.slots[i].as_ref().filter(|(key, _)| *key == input) {
            return use_keys(keys);
        }
        let keys = make();
        let result = use_keys(&keys);
        let bytes = size_of_val(&self.slots[i])
            + keys.capacity() * size_of::<Vec<u8>>()
            + keys.iter().map(Vec::capacity).sum::<usize>();
        if bytes <= SPELLING_SLOT_BYTES {
            self.slots[i] = Some((input, keys));
        }
        result
    }
}

fn name_keys(records: &CoreRecords, input: NameInput, country: &str, cache: &mut SpellingCache) -> Vec<Vec<u8>> {
    let bundle = input.bundle.and_then(|offset| records.bundle_at(input.poi, offset));
    let name = records.geo.get_string(input.name);
    let own = input.own.map(|id| records.geo.get_string(id));
    let mut tags: Vec<_> = bundle.iter().flat_map(|b| b.iter()).collect();
    for s in std::iter::once(&*name).chain(own.as_deref()) {
        if !s.is_empty() && !tags.iter().any(|&(_, v)| v == s) {
            tags.push(("name", s))
        }
    }
    let mut keys = Vec::new();
    for n in Place::from_tags(tags).sanitized(country).names {
        cache.with(&n.name, n.language, |s| {
            keys.push(key(TermKind::Word, &s.token, &s.word, &s.lookup, None));
            for w in s.token.split_whitespace() {
                keys.push(key(TermKind::Partial, w, w, w, None));
            }
        });
        if input.country_term && !country.is_empty() {
            let word = name_normalized(&n.name);
            let token = transliterated(&word);
            if !word.is_empty() && !token.is_empty() {
                keys.push(key(TermKind::Country, &token, &word, &word, Some(country)));
            }
        }
    }
    if input.country_term && !country.is_empty() {
        keys.push(key(TermKind::Country, country, country, country, Some(country)))
    }
    keys.sort_unstable();
    keys.dedup();
    keys
}

impl CoreRecords<'_> {
    fn spelling_country(&self, e: EntityRef, row: SourceRow, outer: Option<u32>, areas: &AreaRanges) -> [u8; 2] {
        let cc = if e.kind() == EntityKind::Area {
            self.indexed_area(e, row, outer, areas).1
        } else {
            outer.and_then(|slot| self.geo.admin_polygon(slot))
                .filter(|p| p.admin_level == COUNTRY_LEVEL)
                .and_then(|p| query_server::country_code_bytes(p.country_code))
        };
        cc.unwrap_or(*b"  ").map(|c| c.to_ascii_lowercase())
    }

    /// Recreate the dictionary keys behind a prefix table entity.
    pub(crate) fn entity_keys(&self, e: EntityRef, outer: Option<u32>, areas: &AreaRanges) -> Vec<Vec<u8>> {
        let Some(row) = self.row(e) else { return Vec::new() };
        let cc = self.spelling_country(e, row, outer, areas);
        let country = std::str::from_utf8(&cc).unwrap_or("").trim();
        name_keys(self, NameInput::new(self, e, row, cc), country, &mut SpellingCache::new(0))
    }
}

// A name posting and an address interval are interleaved by start, so both statistics
// are final when the last row of a key leaves the merge.
#[derive(Clone, Copy, Default)]
pub(super) struct Occurrence([u32; 2]);
impl SortRecord for Occurrence {
    const BYTES: usize = size_of::<Self>();
    const PREFIX_KEYS: bool = true;
    fn put(&self, dst: &mut [u8]) {
        self.0.put(dst);
    }
    fn get(src: &[u8]) -> Self {
        Self(<[u32; 2]>::get(src))
    }
    fn order(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

pub(super) fn occurrence(id: u32, kind: u32, value: u32) -> Occurrence {
    // The three core families each have at most 2^29 records, leaving a tag bit.
    Occurrence([id * 2 + kind, value])
}

pub(super) fn statistic(event: u32, count: u32) -> Occurrence {
    Occurrence([event, count])
}

/// The string and label directories stay resident during emission. Leave file pages
/// available for the display-name window as well as the fixed merge-read buffers.
fn worker_buffers(per_worker: usize, threads: usize, resident: usize) -> (usize, usize) {
    let budget = per_worker.saturating_sub(resident.div_ceil(threads)).max(MIN_RUN_BUDGET_BYTES);
    let window = (budget / NAME_WINDOW_BUDGET_DIVISOR).min(NAME_WINDOW_BYTES as usize);
    let budget = budget.saturating_sub(window).max(MIN_RUN_BUDGET_BYTES);
    let cache_bytes = (budget / SPELLING_BUDGET_DIVISOR).min(budget - MIN_RUN_BUDGET_BYTES);
    let slots = (cache_bytes / SPELLING_SLOT_BYTES).min(MAX_SPELLING_SLOTS);
    (budget - slots * SPELLING_SLOT_BYTES, slots)
}

fn table_bytes<T>(table: &std::sync::OnceLock<Vec<T>>) -> usize {
    table.get().map_or(0, |rows| rows.capacity() * size_of::<T>())
}

fn posting_key<'a>(profile: crate::profile::Profile, key: &'a [u8], scratch: &'a mut Vec<u8>) -> &'a [u8] {
    if profile == crate::profile::Profile::Immich && key[0] == TermKind::Partial as u8 {
        scratch.clear();
        scratch.push(TermKind::Word as u8);
        scratch.extend_from_slice(&key[1..]);
        scratch
    } else { key }
}

fn emit(
    records: &CoreRecords,
    areas: &AreaRanges,
    named: &super::counts::NamedRows,
    rows: &[u8],
    buffers: (usize, usize),
    tmp: &Path,
    worker: usize,
) -> io::Result<SortedRuns<Occurrence>> {
    let (budget, slots) = buffers;
    let spelling_slots = slots / 2;
    let mut cache = SpellingCache::new(spelling_slots);
    let mut keys = KeyCache::new(slots - spelling_slots);
    let mut order = ExternalSort::fixed(budget, tmp, format!("string-offsets-{worker}"))?;
    let mut ranks = (areas.profile == crate::profile::Profile::Immich)
        .then(|| writer(&tmp.join(format!("ranks-{worker}")))).transpose()?;
    for b in rows.chunks_exact(CORE_RECORD_BYTES) {
        let e = EntityRef::unpack(number(b, 0).unwrap()).unwrap();
        let id = number(b, 4).unwrap();
        let Some(row) = records.row(e).filter(|r| !r.is_unnamed_poi()) else {
            if let Some(out) = &mut ranks { out.write_all(&query_server::NO_DATA.to_le_bytes())?; }
            continue;
        };
        let outer = number(b, 8).filter(|&slot| slot != query_server::NO_DATA);
        let cc = records.spelling_country(e, row, outer, areas);
        let upper = cc.map(|b| b.to_ascii_uppercase());
        let country = std::str::from_utf8(&upper).unwrap_or("").trim();
        let imp = records.importance(e, row, country);
        // The device walks the head before the tail. A settlement tied with many
        // outer rings must already precede them when that head is written.
        let imp = if areas.profile == crate::profile::Profile::Immich {
            (imp << 1) | u32::from(row.settlement(e, areas))
        } else {
            imp
        };
        if let Some(out) = &mut ranks {
            // A term from an alternate name may have no readable display name. Such
            // a row cannot certify the end of an ordered posting walk.
            let value = if records.geo.get_string(row.name_id()).is_empty() { query_server::NO_DATA } else { imp };
            out.write_all(&value.to_le_bytes())?;
        }
        let input = NameInput::new(records, e, row, cc);
        order.push(&[], input.sort_row(e, id, imp))?;
    }
    if let Some(mut out) = ranks { out.flush()?; }
    let mut ordered = order.finish()?.merge(tmp, &format!("string-merge-{worker}"))?;
    let mut key = Vec::new();
    let mut sort = ExternalSort::new(
        budget.saturating_sub(MERGE_FAN_IN * RUN_READ_BUFFER).max(MIN_RUN_BUDGET_BYTES),
        tmp,
        format!("names-{worker}"),
    )?;
    let mut partial = Vec::new();
    while let Some(row) = ordered.next(&mut key)? {
        let (input, e, id, imp) = NameInput::from_row(row);
        keys.with(
            input,
            || name_keys(records, input, std::str::from_utf8(&input.country).unwrap_or("").trim(), &mut cache),
            |keys| -> io::Result<()> {
                for k in keys {
                    let k = posting_key(areas.profile, k, &mut partial);
                    sort.push(k, occurrence(id, NAME_OCCURRENCE, imp))?;
                    if e.kind() == EntityKind::Area && k[0] != TermKind::Country as u8 {
                        for r in areas.ranges(e.record()) {
                            let (start, end) = (named.ordinal(r.start), named.ordinal(r.end));
                            if start < end {
                                sort.push(k, occurrence(start, AREA_MEMBERS, end))?;
                            }
                        }
                    }
                }
                Ok(())
            },
        )?;
    }
    sort.finish()
}

/// Short lists never touch a scratch file. Each long list reuses the same file,
/// with a fixed-size buffer even for a term covering the whole planet.
struct Spool {
    buf: Vec<u8>,
    file: BufWriter<File>,
    path: PathBuf,
    len: u32,
    spilled: bool,
}
impl Spool {
    fn new(path: PathBuf) -> io::Result<Self> {
        Ok(Self { buf: Vec::new(), file: writer(&path)?, path, len: 0, spilled: false })
    }
    fn add(&mut self, b: &[u8]) -> io::Result<()> {
        self.len = self
            .len
            .checked_add(u32::try_from(b.len()).map_err(invalid_size)?)
            .ok_or_else(|| invalid("posting list exceeds 4 GiB"))?;
        if self.buf.len() + b.len() > POSTING_BUFFER_BYTES {
            self.file.write_all(&self.buf)?;
            self.buf.clear();
            self.spilled = true;
        }
        self.buf.extend_from_slice(b);
        Ok(())
    }
    fn drain(&mut self, out: &mut impl Write) -> io::Result<()> {
        if self.spilled {
            self.file.flush()?;
            io::copy(
                &mut std::io::Read::take(File::open(&self.path)?, u64::from(self.len) - self.buf.len() as u64),
                out,
            )?;
            self.file.rewind()?;
            self.spilled = false;
        }
        out.write_all(&self.buf)?;
        self.buf.clear();
        self.len = 0;
        Ok(())
    }
}

type Ranked = (u32, Reverse<u32>);
struct ListWriter {
    deltas: Spool,
    skips: Spool,
    head: BinaryHeap<Reverse<Ranked>>,
    head_rows: usize,
    df: u32,
    last: u32,
    coverage: Coverage,
    named: u32,
    addressed: u32,
    scratch: Vec<u8>,
}
impl ListWriter {
    fn new(tmp: &Path, head_rows: usize) -> io::Result<Self> {
        Ok(Self {
            head_rows,
            deltas: Spool::new(tmp.join("deltas"))?,
            skips: Spool::new(tmp.join("skips"))?,
            head: BinaryHeap::new(),
            df: 0,
            last: 0,
            coverage: Coverage::default(),
            named: 0,
            addressed: 0,
            scratch: Vec::new(),
        })
    }
    fn add(&mut self, Occurrence([tagged, v]): Occurrence) -> io::Result<()> {
        match tagged {
            NAME_COUNT_EVENT => {
                self.named = self.named.checked_add(v).ok_or_else(|| invalid("name count overflow"))?;
                return Ok(());
            }
            ADDRESS_COUNT_EVENT => {
                self.addressed = self.addressed.checked_add(v).ok_or_else(|| invalid("address count overflow"))?;
                return Ok(());
            }
            _ => {}
        }
        let id = tagged >> 1;
        if tagged & AREA_MEMBERS != 0 {
            self.coverage.include(id, v);
            return Ok(());
        }
        if self.df > 0 && self.last == id {
            return Ok(());
        }
        self.scratch.clear();
        varint::put(&mut self.scratch, u64::from(id - self.last));
        self.deltas.add(&self.scratch)?;
        self.df += 1;
        self.last = id;
        if self.df.is_multiple_of(SKIP_EVERY) {
            self.skips.add(&id.to_le_bytes())?;
            self.skips.add(&self.deltas.len.to_le_bytes())?;
        }
        let rank = Reverse((v, Reverse(id)));
        if self.head.len() < self.head_rows {
            self.head.push(rank)
        } else if let Some(mut worst) = self.head.peek_mut() {
            if rank < *worst {
                *worst = rank
            }
        }
        Ok(())
    }
    fn finish(
        &mut self,
        out: &mut impl Write,
        pos: &mut u64,
        top: &mut Vec<Ranked>,
        sub: crate::index::Sub,
    ) -> io::Result<u64> {
        top.clear();
        top.extend(self.head.drain().map(|Reverse(r)| r));
        top.sort_unstable_by(|a, b| b.cmp(a));
        let counted = sub != crate::index::Sub::Core;
        let count = if counted { self.named } else { self.df };
        let addr_count =
            self.coverage.count.checked_add(self.addressed).ok_or_else(|| invalid("address count overflow"))?;
        let value = if self.df == 1 && count == 1 && addr_count == 0 {
            self.deltas.drain(&mut io::sink())?;
            (u64::from(self.last) << 1) | INLINE_POSTING
        } else {
            let value = *pos << 1;
            self.scratch.clear();
            varint::put(&mut self.scratch, count.into());
            if counted {
                varint::put(&mut self.scratch, self.df.into());
            }
            for v in [addr_count, self.deltas.len] {
                varint::put(&mut self.scratch, v.into());
            }
            *pos += self.scratch.len() as u64 + u64::from(self.deltas.len) + u64::from(self.skips.len);
            out.write_all(&self.scratch)?;
            self.skips.drain(out)?;
            self.deltas.drain(out)?;
            if self.df >= TOPK_MIN_DF {
                for &(_, Reverse(id)) in top.iter() {
                    out.write_all(&id.to_le_bytes())?;
                }
                *pos += (4 * top.len()) as u64;
            }
            value
        };
        self.df = 0;
        self.named = 0;
        self.addressed = 0;
        self.last = 0;
        self.coverage = Coverage::default();
        Ok(value)
    }
}

struct Prefix {
    key: String,
    best: BTreeSet<Ranked>,
    file: BufWriter<File>,
    path: PathBuf,
}
impl Prefix {
    fn new(tmp: &Path, i: usize) -> io::Result<Self> {
        let path = tmp.join(format!("prefix-{i}"));
        Ok(Self { key: String::new(), best: BTreeSet::new(), file: writer(&path)?, path })
    }
    fn add(&mut self, rank: Ranked) {
        if self.best.len() == PREFIX_TABLE_TOP && self.best.first().is_some_and(|r| *r >= rank) {
            return;
        }
        self.best.insert(rank);
        if self.best.len() > PREFIX_TABLE_TOP {
            self.best.pop_first();
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.key.is_empty() {
            return Ok(());
        }
        self.file.write_all(&(self.key.len() as u16).to_le_bytes())?;
        self.file.write_all(self.key.as_bytes())?;
        self.file.write_all(&((self.best.len() * 8) as u32).to_le_bytes())?;
        for (imp, Reverse(id)) in std::mem::take(&mut self.best) {
            self.file.write_all(&imp.to_le_bytes())?;
            self.file.write_all(&id.to_le_bytes())?;
        }
        self.key.clear();
        Ok(())
    }
    fn reader(mut self) -> io::Result<BufReader<File>> {
        self.flush()?;
        self.file.flush()?;
        Ok(BufReader::new(File::open(self.path)?))
    }
}

pub(super) struct PrefixSpellings<'a> {
    geo: &'a query_server::Index,
    set: &'a Path,
    sort_bytes: usize,
}

fn spelling_sort_bytes(mem_mb: usize) -> usize {
    (mem_mb << 20) / PREFIX_SPELLING_SORT_DIVISOR
}

/// For each name kind and character length, prefixes left the term merge in byte order.
/// At most one row of each of these streams is needed beside the prefix FST builder.
fn prefix_files(
    prefixes: Vec<Prefix>,
    out: &Path,
    tmp: &Path,
    stem: &str,
    source: Option<PrefixSpellings<'_>>,
) -> io::Result<()> {
    let mut occurrences = source
        .as_ref()
        .map(|source| ExternalSort::fixed(source.sort_bytes, tmp, "prefix-uses".into()))
        .transpose()?;
    let mut readers = prefixes.into_iter().map(Prefix::reader).collect::<io::Result<Vec<_>>>()?;
    let mut heads = readers.iter_mut().map(super::read_prefix).collect::<io::Result<Vec<_>>>()?;
    let mut fst = FstWriter::new(writer(&out.join(format!("{stem}.pfx.fst")))?)?;
    let mut data = writer(&out.join(format!("{stem}.pfx")))?;
    let (mut best, mut buf, mut pos) = (Vec::new(), Vec::new(), 0u64);
    while let Some(first) = heads.iter().flatten().map(|(k, _)| k).min() {
        let key = first.clone();
        best.clear();
        for (head, reader) in heads.iter_mut().zip(&mut readers) {
            if let Some((_, bytes)) = head.as_ref().filter(|(k, _)| k == &key) {
                best.extend(bytes.chunks_exact(8).map(|b| (Reverse(number(b, 0).unwrap()), number(b, 4).unwrap())));
                *head = super::read_prefix(reader)?;
            }
        }
        best.sort_unstable();
        best.dedup();
        best.truncate(PREFIX_TABLE_TOP);
        if let Some(sort) = occurrences.as_mut().filter(|_| best.len() == PREFIX_TABLE_TOP) {
            for &(_, id) in &best {
                sort.push(&[], [id])?;
            }
        }
        buf.clear();
        varint::put(&mut buf, best.len() as u64);
        for &(_, id) in &best {
            varint::put(&mut buf, id.into());
        }
        fst.insert(key, pos)?;
        data.write_all(&buf)?;
        pos += buf.len() as u64;
    }
    if let (Some(occurrences), Some(PrefixSpellings { geo, set, .. })) = (occurrences, source) {
        let mut rows = occurrences.finish()?.merge(tmp, "prefix-uses")?;
        let entities = crate::index::entities::EntityTable::open(out)?;
        let chains = crate::index::chains::ChainTable::open(out, entities.len())?;
        let areas = AreaRanges::open(out, entities.len(), crate::profile::Profile::Immich)?;
        let records = CoreRecords::open(geo, set)?;
        let mut previous: Option<(Vec<u8>, u64)> = None;
        let mut last = None;
        let mut uses = 0;
        while let Some([id]) = rows.next(&mut buf)? {
            if last != Some(id) {
                last = Some(id);
                uses = 0;
            }
            uses += 1;
            if uses == PREFIX_SPELLING_MIN_USES {
                let entity = entities.get(id).ok_or_else(|| invalid("invalid prefix entity"))?;
                let packed = crate::index::prefix::pack_spellings(records.entity_keys(entity, chains.outer_slot(id), &areas));
                let offset = match &previous {
                    Some((bytes, offset)) if *bytes == packed => *offset,
                    _ => {
                        let offset = pos;
                        buf.clear();
                        varint::put(&mut buf, packed.len() as u64);
                        data.write_all(&buf)?;
                        data.write_all(&packed)?;
                        pos += (buf.len() + packed.len()) as u64;
                        previous = Some((packed, offset));
                        offset
                    }
                };
                fst.insert(crate::index::prefix::spelling_key(id), offset)?;
            }
        }
    }
    fst.finish()?;
    data.flush()
}
#[derive(Default)]
pub(super) struct TermStats {
    pub terms: u64,
    pub postings: u64,
    pub emit_s: f64,
    pub sort_s: f64,
    pub merge_s: f64,
    pub fst_s: f64,
    pub prefix_s: f64,
    pub spilled_bytes: u64,
    pub rewritten_bytes: u64,
    pub sort_runs: usize,
    pub merge_passes: usize,
}

pub(super) fn build(
    records: CoreRecords,
    set: &Path,
    out: &Path,
    tmp: &Path,
    opts: &BuildOpts,
    (n, named): (u32, super::counts::NamedRows),
    profile: crate::profile::Profile,
) -> io::Result<TermStats> {
    let start = Instant::now();
    let rows = map(&tmp.join("records"))?;
    let areas = AreaRanges::open(out, n, profile)?;
    let budget = crate::sort::run_budget(opts.mem_mb, opts.threads).map_err(invalid)?;
    let resident = records.string_directory_bytes()
        + table_bytes(&records.geo.linked_centres)
        + table_bytes(&records.geo.linked_names);
    let buffers = worker_buffers(budget, opts.threads, resident);
    let mut names = SortedRuns::default();
    let chunk = (n as usize).div_ceil(opts.threads).max(1) * CORE_RECORD_BYTES;
    std::thread::scope(|scope| -> io::Result<()> {
        let areas = &areas;
        let records = &records;
        let named = &named;
        let mut workers = Vec::new();
        for (worker, rows) in rows.chunks(chunk).enumerate() {
            workers.push(scope.spawn(move || emit(records, areas, named, rows, buffers, tmp, worker)));
        }
        for w in workers {
            names.append(w.join().map_err(|_| invalid("name worker failed"))??);
        }
        Ok(())
    })?;
    if profile == crate::profile::Profile::Immich {
        write_ranks(&records, &rows, rows.chunks(chunk).len(), tmp, out)?;
    }
    drop(rows);
    drop(areas);
    let geo = records.geo;
    drop(records);
    let emit_s = start.elapsed().as_secs_f64();
    let source = (profile == crate::profile::Profile::Immich).then(|| PrefixSpellings { geo, set, sort_bytes: spelling_sort_bytes(opts.mem_mb) });
    let mut stats = merge(names, out, tmp, crate::index::Sub::Core, profile, source)?;
    stats.emit_s = emit_s;
    Ok(stats)
}

/// Row workers already visit records in source-slot order. Fill holes between
/// their rows while concatenating the fragments into one compressed column.
fn write_ranks(records: &CoreRecords, rows: &[u8], workers: usize, tmp: &Path, out: &Path) -> io::Result<()> {
    use std::io::Read;
    let mut scores: Box<dyn Read> = Box::new(io::empty());
    for worker in 0..workers {
        scores = Box::new(scores.chain(BufReader::new(File::open(tmp.join(format!("ranks-{worker}")))?)));
    }
    let mut ids = rows.chunks_exact(CORE_RECORD_BYTES).filter_map(|b| {
        records.ordinal(EntityRef::unpack(number(b, 0)?)?)
    }).peekable();
    let count = records.sizes.iter().try_fold(0u32, |n, &len| n.checked_add(len)).ok_or_else(|| invalid("too many source rows"))?;
    let mut output = writer(&out.join(RANK_FILE))?;
    let mut offsets = File::options().read(true).write(true).create_new(true).open(tmp.join("rank-offsets"))?;
    query_server::side_blocks::write_dense(count, |row| {
        if ids.next_if_eq(&row).is_none() { return Ok(query_server::NO_DATA); }
        let mut value = [0; size_of::<u32>()];
        scores.read_exact(&mut value)?;
        Ok(u32::from_le_bytes(value))
    }, &mut output, &mut offsets)?;
    output.flush()
}

pub(super) fn merge(
    names: SortedRuns<Occurrence>,
    out: &Path,
    tmp: &Path,
    sub: crate::index::Sub,
    profile: crate::profile::Profile,
    source: Option<PrefixSpellings<'_>>,
) -> io::Result<TermStats> {
    let start = Instant::now();
    let mut stats = TermStats {
        spilled_bytes: names.spilled_bytes(),
        sort_runs: names.len(),
        sort_s: names.spill_time().as_secs_f64(),
        ..TermStats::default()
    };
    let mut rows = names.merge(tmp, "name-merge")?;
    stats.merge_s = start.elapsed().as_secs_f64();
    stats.merge_passes = rows.passes();
    stats.rewritten_bytes = rows.rewritten_bytes();
    // The final merge streams directly into the posting and FST writers.
    let start = Instant::now();
    let mut list = ListWriter::new(tmp, profile.policy().posting_head)?;
    let mut prefixes = (0..2 * PREFIX_TABLE_MAX_CHARS).map(|i| Prefix::new(tmp, i)).collect::<io::Result<Vec<_>>>()?;
    let min_route = if profile == crate::profile::Profile::Immich { DEVICE_TERM_ROUTE_BYTES } else { 0 };
    let mut dictionary = TermBlocks::new(out, sub.as_str(), min_route)?;
    let mut post = writer(&out.join(format!("{}.post", sub.as_str())))?;
    let (mut prev, mut top, mut pos, mut terms, mut postings) = (Vec::new(), Vec::new(), 0u64, 0u64, 0u64);
    let mut flush = |k: &[u8], list: &mut ListWriter| -> io::Result<()> {
        if k.is_empty() {
            return Ok(());
        }
        postings += u64::from(list.df);
        terms += 1;
        let value = list.finish(&mut post, &mut pos, &mut top, sub)?;
        dictionary.add(k, value, &mut post, &mut pos)?;
        let kind = TermKind::stored(k, profile == crate::profile::Profile::Immich);
        if matches!(kind, Some(TermKind::Word | TermKind::Partial)) {
            let token = std::str::from_utf8(k[1..].split(|&b| b == 0).next().unwrap()).map_err(io::Error::other)?;
            let first = if kind == Some(TermKind::Word) { 0 } else { PREFIX_TABLE_MAX_CHARS };
            for ((i, c), slot) in token.char_indices().zip(&mut prefixes[first..first + PREFIX_TABLE_MAX_CHARS]) {
                let prefix = &token[..i + c.len_utf8()];
                if slot.key != prefix {
                    slot.flush()?;
                    slot.key.push_str(prefix);
                }
                for &r in top.iter().take(PREFIX_TABLE_TOP) {
                    slot.add(r);
                }
            }
        }
        Ok(())
    };
    // A bounded batch separates the final merge time from the writer without reading
    // the clock for every occurrence or materializing another sorted run.
    let mut batch: [(Vec<u8>, Occurrence); TERM_MERGE_BATCH] = Default::default();
    let mut final_read = std::time::Duration::ZERO;
    loop {
        let read_start = Instant::now();
        let mut count = 0;
        for (key, occurrence) in &mut batch {
            let Some(row) = rows.next(key)? else { break };
            *occurrence = row;
            count += 1;
        }
        final_read += read_start.elapsed();
        for (key, row) in &batch[..count] {
            if *key != prev {
                flush(&prev, &mut list)?;
                prev.clone_from(key);
            }
            list.add(*row)?;
        }
        if count < batch.len() {
            break;
        }
    }
    flush(&prev, &mut list)?;
    dictionary.finish(&mut post, &mut pos)?;
    post.flush()?;
    drop(rows);
    stats.fst_s = (start.elapsed() - final_read).as_secs_f64();
    stats.merge_s += final_read.as_secs_f64();
    let start = Instant::now();
    if sub != crate::index::Sub::AddrX {
        prefix_files(prefixes, out, tmp, sub.as_str(), source)?;
    }
    stats.prefix_s = start.elapsed().as_secs_f64();
    stats.terms = terms;
    stats.postings = postings;
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        fixture::TempDir,
        index::{terms::TermSource, Dictionary},
    };
    #[test]
    fn prefix_sort_runs_scale_with_the_build_memory_limit() {
        assert_eq!(spelling_sort_bytes(16), 1 << 20);
        assert_eq!(spelling_sort_bytes(256), 16 << 20);
    }

    #[test]
    fn term_workers_share_the_budget_with_resident_tables_and_string_pages() {
        let mib = 1 << 20;
        let (run, slots) = worker_buffers(16 * mib, 1, 7 * mib);
        assert_eq!(run + slots * SPELLING_SLOT_BYTES, 9 * mib * 7 / 8);
        let (run, slots) = worker_buffers(4 * mib, 4, 7 * mib);
        assert_eq!(4 * (run + slots * SPELLING_SLOT_BYTES), 9 * mib * 7 / 8);
        assert_eq!(worker_buffers(mib, 1, 2 * mib), (MIN_RUN_BUDGET_BYTES, 0));
        let mut uncached = SpellingCache::new(0);
        let mut spellings = Vec::new();
        uncached.with("Airport", None, |s| spellings.push(s.token.clone()));
        assert_eq!(spellings, ["airport"]);
    }

    #[test]
    fn three_million_postings_share_one_term_in_the_device_budget() {
        const N: u32 = 3_000_000;
        let dir = TempDir::new("long-posting");
        let budget = DEFAULT_RUN_BUDGET_MB << 20;
        let mut sort = ExternalSort::new(budget, &dir.0, "input".into()).unwrap();
        let profile = crate::profile::Profile::Immich;
        let mut scratch = Vec::new();
        let k = key(TermKind::Partial, "de", "de", "de", None);
        let k = posting_key(profile, &k, &mut scratch);
        for i in (0..N).rev() {
            sort.push(k, occurrence(i, NAME_OCCURRENCE, i)).unwrap()
        }
        let empty = key(TermKind::Partial, "z", "z", "z", None);
        sort.push(posting_key(profile, &empty, &mut scratch), occurrence(2, AREA_MEMBERS, 19)).unwrap();
        let runs = sort.finish().unwrap();
        assert!(runs.spilled_bytes() < u64::from(N) * 11, "repeated keys occupied {} bytes", runs.spilled_bytes());
        let stats = merge(runs, &dir.0, &dir.0, crate::index::Sub::Core, crate::profile::Profile::Immich, None).unwrap();
        assert_eq!((stats.terms, stats.postings), (2, N.into()));
        let terms = Dictionary::open(&dir.0, N, crate::profile::Profile::Immich).unwrap();
        let term = &terms.exact(TermKind::Partial, "de")[0];
        let list = terms.posting(term.postings[0]).unwrap();
        assert_eq!(list.df, N);
        assert_eq!(list.seek(N - 2).collect::<Vec<_>>(), [N - 2, N - 1]);
        assert_eq!(list.head().next(), Some(N - 1));
        let zero = &terms.exact(TermKind::Partial, "z")[0];
        assert_eq!((zero.count, zero.addr_count), (0, 17));
        assert_eq!(terms.posting(zero.postings[0]).unwrap().ids().next(), None);
    }
}

#[cfg(test)]
mod encoding_tests {
    use super::*;

    #[test]
    fn ordinary_lists_store_each_statistic_once() {
        let dir = crate::fixture::TempDir::new("list-size");
        let mut list = ListWriter::new(&dir.0, TOPK_PER_TERM).unwrap();
        list.add(occurrence(2, NAME_OCCURRENCE, 5)).unwrap();
        list.add(occurrence(3, NAME_OCCURRENCE, 7)).unwrap();
        let mut out = Vec::new();
        list.finish(&mut out, &mut 0, &mut Vec::new(), crate::index::Sub::Core).unwrap();
        assert_eq!(out, [2, 0, 2, 2, 1]);
    }

    #[test]
    fn an_occurrence_fits_two_sort_words() {
        assert_eq!(size_of::<Occurrence>(), 2 * size_of::<u32>());
    }
}

#[cfg(test)]
mod cache_tests {
    use super::*;
    #[test]
    fn a_repeated_bundle_reuses_the_emitted_keys_only_in_its_country() {
        let mut cache = KeyCache::new(1);
        let mut input =
            NameInput { name: 0, own: None, bundle: Some(0), poi: true, country_term: false, country: *b"de" };
        let keys = || vec![b"aprt".to_vec()];
        cache.with(input, keys, |k| assert_eq!(k, &keys()));
        cache.with(input, || panic!("repeated analysis"), |k| assert_eq!(k, &keys()));
        input.country = *b"us";
        cache.with(input, || vec![vec![0; SPELLING_SLOT_BYTES]], |k| assert_eq!(k[0].len(), SPELLING_SLOT_BYTES));
        cache.with(input, keys, |k| assert_eq!(k, &keys()));
        KeyCache::new(0).with(input, keys, |k| assert_eq!(k, &keys()));
    }
}

#[cfg(test)]
mod name_order_tests {
    use super::*;

    #[test]
    fn sorting_names_preserves_the_analysis_context_and_entity() {
        use crate::index::entities::EntityKind;
        let e = EntityRef::new(EntityKind::Poi, 19).unwrap();
        let input =
            NameInput { name: 4, own: Some(3), bundle: Some(5), poi: true, country_term: false, country: *b"de" };
        let row = input.sort_row(e, 41, 87);
        let mut neighbours = [
            NameInput { name: 90, bundle: Some(1), ..input }.sort_row(e, 0, 0),
            NameInput { name: 7, bundle: Some(2), ..input }.sort_row(e, 0, 0),
        ];
        neighbours.sort_unstable();
        assert_eq!(NameInput::from_row(neighbours[0]).0.bundle, Some(1));
        let (restored, entity, id, imp) = NameInput::from_row(row);
        assert!(restored == input);
        assert_eq!((entity, id, imp), (e, 41, 87));
        let e = EntityRef::new(EntityKind::Area, 0).unwrap();
        let input = NameInput { country_term: true, poi: false, country: *b"  ", own: None, bundle: None, ..input };
        assert!(NameInput::from_row(input.sort_row(e, 0, 0)).0 == input);
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;
    use crate::index::Dictionary;

    #[test]
    fn a_house_number_key_leaves_out_its_all_spaces_lookup_word() {
        let canonical = "1\u{2423}ri\u{2423}2";
        for (token, lookup) in [("1ri2", "1 ri 2"), ("1 ri 2", "1 ri 2"), ("1 ri2", "1ri2")] {
            let key = key(TermKind::HouseNumber, token, canonical, lookup, None);
            let term = Dictionary::term(&key, 1, 0, Vec::new()).unwrap();
            assert_eq!((term.token.as_str(), term.word.as_str(), term.lookup_word.as_str()), (token, canonical, lookup));
            // The word sorts after each spelling and shares its leading "1".
            let mut bare = vec![TermKind::HouseNumber as u8];
            bare.extend(token.as_bytes());
            bare.extend([0, WORD_AFTER, 0xff, 0xfe]);
            bare.extend("\u{2423}ri\u{2423}2".as_bytes());
            assert_eq!(key == bare, lookup == "1 ri 2", "{key:?}");
        }
        // A name's word still leaves out only itself without its language.
        let key = key(TermKind::Word, "main st", "main street@en", "main street", None);
        assert!(!key.ends_with(b"main street"));
        assert_eq!(Dictionary::term(&key, 1, 0, Vec::new()).unwrap().lookup_word, "main street");
    }
}
