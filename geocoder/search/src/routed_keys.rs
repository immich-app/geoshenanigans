//! Experimental replacement for the two main format-2 key FSTs.
use crate::{constants::MAX_KEY_BYTES, keys::{Keys, Pairs}, varint};
use fst::{automaton::{AlwaysMatch, Str}, Automaton, MapBuilder, Streamer};
use memmap2::Mmap;
use std::{
    cell::RefCell,
    collections::VecDeque,
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::Path,
    sync::Arc,
};
use zstd::zstd_safe;

const BLOCK_ROWS: usize = 32;
const BLOCK_BYTES: usize = 64 * 1024;
pub const MIN_ROUTE_BYTES: usize = 4;
const LEVEL: i32 = 3;
const DICT_BYTES: usize = 16 * 1024;
const SAMPLE_STRIDE: usize = 17;
const MAX_VARINT_BYTES: usize = (u64::BITS as usize).div_ceil(7);
const BLOCK: u64 = 1;
pub(crate) const DICT_FILE: &str = "keys.dict";

#[derive(Clone, Copy)]
pub enum Storage {
    Zstd,
    Raw,
}

type Entry = (Vec<u8>, u64);

fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(a, b)| a == b).count()
}

struct Groups<'a> {
    source: Pairs<'a, AlwaysMatch>,
    pending: VecDeque<Entry>,
    previous: Vec<u8>,
    min_route: usize,
}

impl<'a> Groups<'a> {
    fn new(source: Pairs<'a, AlwaysMatch>, min_route: usize) -> Self {
        Self { source, pending: VecDeque::new(), previous: Vec::new(), min_route }
    }
}

impl Iterator for Groups<'_> {
    type Item = (Vec<u8>, Vec<Entry>);

    fn next(&mut self) -> Option<Self::Item> {
        while self.pending.len() <= BLOCK_ROWS {
            let Some((key, value)) = self.source.next() else { break };
            self.pending.push_back((key.to_vec(), value));
        }
        let first = &self.pending.front()?.0;
        // The adjacent keys outside the window distinguish neighboring routes.
        let next = self.pending.get(BLOCK_ROWS).map_or(&[][..], |(k, _)| k.as_slice());
        let len = (1 + shared_prefix(first, next).max(shared_prefix(first, &self.previous)))
            .max(self.min_route)
            .min(first.len());
        let mut bytes = 0;
        let n = self.pending.iter().take(BLOCK_ROWS).take_while(|(key, _)| {
            // Three varints per key, each at most the width of a u64 varint.
            bytes += key.len() + 3 * MAX_VARINT_BYTES;
            key.starts_with(&first[..len]) && bytes <= BLOCK_BYTES
        }).count().max(1);
        let last = &self.pending[n - 1].0;
        let route = first[..shared_prefix(first, last)].to_vec();
        self.previous.clone_from(last);
        Some((route, self.pending.drain(..n).collect()))
    }
}

fn encode(route: &[u8], entries: &[Entry], out: &mut Vec<u8>) {
    out.clear();
    let mut previous = route;
    let mut previous_value = 0;
    for (key, value) in entries {
        let shared = shared_prefix(previous, key);
        varint::put(out, (shared - route.len()) as u64);
        varint::put(out, (key.len() - shared) as u64);
        out.extend_from_slice(&key[shared..]);
        varint::put(out, value - previous_value);
        previous = key;
        previous_value = *value;
    }
}

fn read_entry(bytes: &[u8], at: &mut usize, key: &mut Vec<u8>, route: usize) -> Option<(usize, u64)> {
    let shared = usize::try_from(varint::try_get(bytes, at)?).ok()?;
    let suffix = usize::try_from(varint::try_get(bytes, at)?).ok()?;
    let end = at.checked_add(suffix)?;
    let tail = bytes.get(*at..end)?;
    let keep = route.checked_add(shared)?;
    if keep > key.len() || keep.checked_add(suffix)? > MAX_KEY_BYTES {
        return None;
    }
    *at = end;
    let delta = varint::try_get(bytes, at)?;
    key.truncate(keep);
    key.extend_from_slice(tail);
    Some((shared, delta))
}

fn io_other(error: impl std::fmt::Display) -> io::Error {
    io::Error::other(error.to_string())
}

fn open_map(path: &Path) -> io::Result<Mmap> {
    let map = unsafe { Mmap::map(&File::open(path)?) }?;
    let _ = map.advise(memmap2::Advice::Random);
    Ok(map)
}

fn original(dir: &Path, stem: &str) -> io::Result<Keys<Mmap>> {
    let keys = Keys::new(open_map(&dir.join(format!("{stem}.fst")))?).map_err(io_other)?;
    keys.verify().map_err(io_other)?;
    Ok(keys)
}

pub fn train(dir: &Path, dict: &Path) -> io::Result<()> {
    let mut samples = Vec::new();
    let mut sizes = Vec::new();
    let mut encoded = Vec::new();
    for stem in crate::constants::PLACES_SUB_INDEXES {
        let keys = original(dir, stem)?;
        for (route, entries) in Groups::new(keys.stream(), MIN_ROUTE_BYTES).step_by(SAMPLE_STRIDE) {
            if entries.len() > 1 {
                encode(&route, &entries, &mut encoded);
                samples.extend_from_slice(&encoded);
                sizes.push(encoded.len());
            }
        }
    }
    fs::write(dict, zstd::dict::from_continuous(&samples, &sizes, DICT_BYTES)?)
}

struct Pack<'a> {
    storage: Storage,
    compressor: zstd_safe::CCtx<'a>,
    dict: &'a zstd_safe::CDict<'static>,
    raw: Vec<u8>,
    frame: Vec<u8>,
    header: Vec<u8>,
    position: u64,
}

impl<'a> Pack<'a> {
    fn new(storage: Storage, dict: &'a zstd_safe::CDict<'static>) -> Self {
        Self {
            storage, compressor: zstd_safe::CCtx::default(), dict,
            raw: Vec::new(), frame: Vec::with_capacity(zstd_safe::compress_bound(BLOCK_BYTES)),
            header: Vec::new(), position: 0,
        }
    }

    fn write(
        &mut self, routes: &mut MapBuilder<impl Write>, blocks: &mut impl Write, route: &[u8], entries: &[Entry],
    ) -> io::Result<()> {
        if let [(_, value)] = entries {
            return routes.insert(route, value << 1).map_err(io_other);
        }
        routes.insert(route, (self.position << 1) | BLOCK).map_err(io_other)?;
        encode(route, entries, &mut self.raw);
        let frame = match self.storage {
            Storage::Zstd => {
                self.compressor.compress_using_cdict(&mut self.frame, &self.raw, self.dict)
                    .map_err(zstd_safe::get_error_name).map_err(io_other)?;
                &self.frame
            }
            Storage::Raw => &self.raw,
        };
        self.header.clear();
        varint::put(&mut self.header, frame.len() as u64);
        blocks.write_all(&self.header)?;
        blocks.write_all(frame)?;
        self.position += (self.header.len() + frame.len()) as u64;
        Ok(())
    }
}

pub fn pack(dir: &Path, out: &Path, dict: &Path, storage: Storage, min_route: usize) -> io::Result<()> {
    fs::create_dir(out)?;
    let bytes = fs::read(dict)?;
    if matches!(storage, Storage::Zstd) {
        fs::write(out.join(DICT_FILE), &bytes)?;
    }
    let dict = zstd_safe::CDict::create(&bytes, LEVEL);
    let active = crate::constants::PLACES_SUB_INDEXES.iter().filter(|&&stem| dir.join(format!("{stem}.fst")).exists());
    for stem in active {
        let keys = original(dir, stem)?;
        let routes = BufWriter::new(File::create(out.join(format!("{stem}.routes.fst")))?);
        let mut routes = MapBuilder::new(routes).map_err(io_other)?;
        let mut blocks = BufWriter::new(File::create(out.join(format!("{stem}.keys")))?);
        let mut pack = Pack::new(storage, &dict);
        for (route, group) in Groups::new(keys.stream(), min_route) {
            pack.write(&mut routes, &mut blocks, &route, &group)?;
        }
        routes.finish().map_err(io_other)?;
        blocks.flush()?;
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_file() && !crate::constants::PLACES_SUB_INDEXES.iter().any(|stem| {
            entry.file_name() == std::ffi::OsStr::new(&format!("{stem}.fst"))
        }) {
            fs::copy(entry.path(), out.join(entry.file_name()))?;
        }
    }
    Ok(())
}

pub(crate) struct Blocks {
    bytes: Mmap,
    storage: Storage,
    dict: Option<Arc<zstd_safe::DDict<'static>>>,
}

struct Decoder {
    context: zstd_safe::DCtx<'static>,
    raw: Vec<u8>,
}

thread_local! {
    static DECODER: RefCell<Decoder> = RefCell::new(Decoder {
        context: zstd_safe::DCtx::default(), raw: Vec::with_capacity(BLOCK_BYTES),
    });
}

impl Blocks {
    pub(crate) fn open(path: &Path, storage: Storage, dict: Option<Arc<zstd_safe::DDict<'static>>>) -> io::Result<Self> {
        Ok(Self { bytes: open_map(path)?, storage, dict })
    }

    pub(crate) fn get<D: AsRef<[u8]>>(&self, routes: &Keys<D>, key: &str) -> Option<u64> {
        let mut value = None;
        self.visit(routes, Str::new(key), key.as_bytes(), |_, v, _| {
            value = Some(v);
            false
        });
        value
    }

    pub(crate) fn visit<D: AsRef<[u8]>, A: Automaton>(
        &self, routes: &Keys<D>, aut: A, anchor: &[u8], mut visit: impl FnMut(&[u8], u64, &A::State) -> bool,
    ) {
        let mut stream = routes.search_anchored(Routes(&aut), anchor);
        let mut key = Vec::new();
        let mut states = Vec::new();
        while let Some((route, value, state)) = stream.next_ref() {
            let offset = value >> 1;
            if value & BLOCK == 0 {
                if end_match(&aut, state) && !visit(route, offset, state) {
                    break;
                }
                continue;
            }
            // A route can itself match an exact lookup while every extension is dead.
            if !aut.can_match(state) && !end_match(&aut, state) {
                continue;
            }
            let Some(frame) = self.frame(offset) else { continue };
            let mut scan = |raw: &[u8]| scan_block(raw, route, state, &aut, &mut key, &mut states, &mut visit);
            let more = match self.storage {
                Storage::Raw => scan(frame),
                Storage::Zstd => DECODER.with_borrow_mut(|decoder| {
                    let Some(dict) = self.dict.as_deref() else { return true };
                    decoder.context.decompress_using_ddict(&mut decoder.raw, frame, dict)
                        .is_err() || scan(&decoder.raw)
                }),
            };
            if !more {
                break;
            }
        }
    }

    fn frame(&self, offset: u64) -> Option<&[u8]> {
        let mut at = usize::try_from(offset).ok()?;
        let len = usize::try_from(varint::try_get(&self.bytes, &mut at)?).ok()?;
        self.bytes.get(at..at.checked_add(len)?)
    }
}

fn end_match<A: Automaton>(aut: &A, state: &A::State) -> bool {
    aut.accept_eof(state).as_ref().map_or_else(|| aut.is_match(state), |eof| aut.is_match(eof))
}

fn scan_block<A: Automaton>(
    raw: &[u8], route: &[u8], state: &A::State, aut: &A,
    key: &mut Vec<u8>, states: &mut Vec<A::State>, visit: &mut impl FnMut(&[u8], u64, &A::State) -> bool,
) -> bool {
    key.clear();
    key.extend_from_slice(route);
    states.clear();
    let mut at = 0;
    let mut value = 0u64;
    while let Some((shared, delta)) = read_entry(raw, &mut at, key, route.len()) {
        let Some(next) = value.checked_add(delta) else { break };
        value = next;
        // A front code beyond the saved states shares a prefix already rejected.
        if shared > states.len() {
            continue;
        }
        states.truncate(shared);
        for &byte in &key[route.len() + shared..] {
            let state = states.last().unwrap_or(state);
            if !aut.can_match(state) {
                break;
            }
            states.push(aut.accept(state, byte));
        }
        if route.len() + states.len() == key.len() {
            let state = states.last().unwrap_or(state);
            if end_match(aut, state) && !visit(key, value, state) {
                return false;
            }
        }
    }
    true
}

struct Routes<'a, A>(&'a A);

impl<A: Automaton> Automaton for Routes<'_, A> {
    type State = A::State;

    fn start(&self) -> Self::State { self.0.start() }
    fn is_match(&self, state: &Self::State) -> bool { self.0.can_match(state) || end_match(self.0, state) }
    fn can_match(&self, state: &Self::State) -> bool { self.0.can_match(state) }
    fn accept(&self, state: &Self::State, byte: u8) -> Self::State { self.0.accept(state, byte) }
}

#[cfg(test)]
mod tests;
