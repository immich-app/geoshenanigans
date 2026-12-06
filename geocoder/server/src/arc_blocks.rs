//! The blocks of the arc files, as the builder writes them (builder/src/arc_blocks.h).
//! Integers are little-endian, varints LEB128, and signed values go through zigzag.
//!
//! `arc_vertices.bin` holds one arc block per arc slot, at the offset `arc_index.bin` gives the
//! slot (a fixed index, fixed_index.rs, of each slot's offset and then the end of the file);
//! a block runs to the next slot's offset, and a dead slot's is empty. An arc block is a flags byte (bits 0-1 k, the index of its grid step in
//! GRID_STEPS: coordinates are in units of 1, 100, 1000 or 2000 e7; bit 2 second-order deltas;
//! bits 3-6 the base width b / 2; bit 7 a box follows), the first vertex, the box of its vertices
//! when bit 7 says so, then its deltas in bit-packed groups of up to ARC_GROUP vertices. The first
//! vertex is lat_u | lng_u << FIRST_LAT_BITS[k] in FIRST_BYTES[k] little-endian bytes, lat_u and
//! lng_u the latitude + 90 degrees and the longitude + 180 degrees in grid units. The box is a
//! byte W (1 to 4), then d0, d1 and d2, W bytes each: the box is [lng0 - 16 d0, lng0 + 16 d1,
//! lat0 + 16 d2] in grid units from the first vertex, rounded outward from its vertices' (a reader
//! only skips work by it). A delta is zz(Δ) of a vertex's coordinate and the one before
//! it, or with second-order deltas zz(Δ - the Δ before it) (0 before the first). A group is a
//! header byte dl << 4 | dg, then its ARC_GROUP (fewer in the last group) latitude deltas at b + dl
//! bits each and its longitude deltas at b + dg bits, LSB first, padded to a byte; a short last
//! group's widths sum to at least 8 bits, so its vertex count follows from its bytes.
//!
//! `admin_rings.bin` holds one ring block per polygon slot: its rings, the outer ring first, each
//! one or more chunks of refs to arc slots. A chunk is a head varint (refs << 2 | has_box << 1 |
//! last_in_ring); with a box, the box; then its first ref; with a box, a varint of the bytes of its
//! other refs; then those. A box is the extent in e7 units of its arcs' vertices as the dir's arc
//! blocks store them (min longitude, max longitude, max latitude) rounded outward to steps of
//! CHUNK_BOX_UNIT, each side a varint of zz(its steps - that side of the box of the boxed chunk
//! before it in the ring block, 0 for the first). The first ref is varint(zz(slot - the first slot
//! of the chunk before it in the ring block, 0 for the first) << 1 | reversed), each other ref
//! varint(zz(slot - the slot before it in the chunk) << 1 | reversed): a walk reads the first ref
//! of a chunk it skips too.
//!
//! Every read here is bounds-checked: a truncated or overlong varint, an offset past the end of
//! a file, a malformed head or a coordinate past i32 in e7 units (which the builder's decoder
//! rejects too) reads as None, never a panic.

use crate::exact_pip::{edge_crosses, PointE7};
use crate::fixed_index::FixedIndex;

/// The most refs a chunk holds (builder kRefChunkMax).
pub(crate) const REF_CHUNK_MAX: u64 = 16;
/// The e7 units a chunk's box side steps by (builder kChunkBoxUnit), and the steps a side may take:
/// those whose e7 value fits i32.
pub(crate) const CHUNK_BOX_UNIT: i64 = 1024;
pub(crate) const CHUNK_BOX_STEPS: std::ops::RangeInclusive<i64> = (i32::MIN as i64 / CHUNK_BOX_UNIT)..=(i32::MAX as i64 / CHUNK_BOX_UNIT);
/// An arc block's flags: the grid exponent k, second-order deltas, the base width b / 2 (bits
/// 3-6), and that a box follows the first vertex.
pub(crate) const GRID_MASK: u8 = 0x03;
pub(crate) const SECOND_ORDER: u8 = 0x04;
pub(crate) const BASE_WIDTH_SHIFT: u32 = 3;
pub(crate) const HAS_BOX: u8 = 0x80;
/// Vertices (deltas) per bit-packed group.
pub(crate) const ARC_GROUP: usize = 16;
/// The grid step, in e7 units, of each grid index k (builder kGridSteps), ascending.
pub(crate) const GRID_STEPS: [i64; 4] = [1, 100, 1000, 2000];
/// Per k, the bits of the first vertex's latitude, and its bytes (builder kFirstLatBits,
/// kFirstBytes).
pub(crate) const FIRST_LAT_BITS: [u32; 4] = [31, 25, 21, 20];
pub(crate) const FIRST_BYTES: [usize; 4] = [8, 7, 6, 6];
/// 90 and 180 degrees in e7 units, which the first vertex is offset by.
pub(crate) const LAT_OFFSET_E7: i64 = 900_000_000;
pub(crate) const LNG_OFFSET_E7: i64 = 1_800_000_000;
/// Per grid index k, 90 and 180 degrees in its grid units (a table: dividing by a step read from
/// the block costs more than the rest of the head).
const FIRST_OFFSETS: [(i64, i64); 4] = {
    let mut offsets = [(0, 0); 4];
    let mut k = 0;
    while k < 4 {
        offsets[k] = (LAT_OFFSET_E7 / GRID_STEPS[k], LNG_OFFSET_E7 / GRID_STEPS[k]);
        k += 1;
    }
    offsets
};
/// The grid units a box side's stored step stands for.
pub(crate) const BOX_UNIT: i64 = 16;
/// For each grid index k, the grid units whose e7 value fits i32.
const GRID_UNITS: [GridUnits; 4] = {
    let mut units = [GridUnits { lo: 0, span: 0 }; 4];
    let mut k = 0;
    while k < 4 {
        let lo = i32::MIN as i64 / GRID_STEPS[k];
        units[k] = GridUnits { lo, span: i32::MAX as i64 / GRID_STEPS[k] - lo };
        k += 1;
    }
    units
};

/// The LEB128 varint at `*at`, which it moves past it; None for one running past the end of
/// `bytes` or past 64 bits.
#[inline]
pub(crate) fn varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *bytes.get(*at)?;
        *at += 1;
        if shift == 63 && byte > 1 {
            return None;
        }
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(v);
        }
    }
    None
}

/// `varint`, a value under 128 (most of a ring block's) read without its loop.
#[inline(always)]
fn varint_short(bytes: &[u8], at: &mut usize) -> Option<u64> {
    match bytes.get(*at) {
        Some(&b) if b < 0x80 => {
            *at += 1;
            Some(u64::from(b))
        }
        _ => varint(bytes, at),
    }
}

#[inline]
pub(crate) fn unzigzag(z: u64) -> i64 {
    (z >> 1) as i64 ^ -((z & 1) as i64)
}

/// A chunk's box: the extent in e7 units of its arcs' vertices, as the dir's arc blocks store
/// them, rounded outward to steps of CHUNK_BOX_UNIT, along the three sides a north ray's skip
/// reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ChunkBox {
    pub min_lng: i32,
    pub max_lng: i32,
    pub max_lat: i32,
}

impl ChunkBox {
    /// Whether no edge of the chunk's arcs can cross the ray from `p` towards +lat: every stored
    /// vertex lies in the box, so west of it or at or east of its east side no edge straddles p,
    /// and at or north of its north side none passes north of p (arc_crossings_in's own box test).
    #[inline]
    pub fn excludes(&self, p: PointE7) -> bool {
        p.lng < self.min_lng as i64 || p.lng >= self.max_lng as i64 || p.lat >= self.max_lat as i64
    }

    /// Whether, besides `excludes`, `p` is on no edge of the chunk's arcs.
    #[inline]
    pub fn excludes_on_edge(&self, p: PointE7) -> bool {
        self.excludes_within(p, 0, 0)
    }

    /// Whether no edge of the chunk's arcs comes within `lat` e7 units of latitude and `lng` of
    /// longitude of `p`: the box, widened by those, misses `p`.
    #[inline]
    pub fn excludes_within(&self, p: PointE7, lat: i64, lng: i64) -> bool {
        p.lng < self.min_lng as i64 - lng || p.lng > self.max_lng as i64 + lng || p.lat > self.max_lat as i64 + lat
    }
}

/// A ring's ref to an arc slot; the ring walks the arc backwards when `reversed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ArcRef {
    pub slot: u32,
    pub reversed: bool,
}

/// What `walk_rings` does with a ring block's chunks and refs.
pub(crate) trait RingVisitor {
    /// Whether to read the refs of a chunk whose arcs `bbox` spans; a chunk without a box is
    /// always read.
    fn wants_chunk(&mut self, bbox: &ChunkBox) -> bool;
    /// The next ref, in ring order; None stops the walk as malformed.
    fn arc(&mut self, r: ArcRef) -> Option<()>;
    /// The ring of the refs since the last ring end ends here.
    fn ring_end(&mut self) -> Option<()> {
        Some(())
    }
}

/// Walks a ring block's chunks in order, handing `v` the refs of each chunk it wants. None for a
/// malformed block: a truncated or overlong varint, a chunk of no refs or of more than
/// REF_CHUNK_MAX, a box side past i32 in e7 units, a body whose byte count runs past the block or
/// disagrees with its refs, a slot outside u32, or a last chunk that ends no ring.
pub(crate) fn walk_rings(block: &[u8], v: &mut impl RingVisitor) -> Option<()> {
    let (mut at, mut ring_open) = (0, false);
    // The steps of the last box and the last first slot, which the next chunk's are coded against.
    let (mut steps, mut first) = ([0i64; 3], 0i64);
    while at < block.len() {
        let head = varint_short(block, &mut at)?;
        let refs = head >> 2;
        if refs == 0 || refs > REF_CHUNK_MAX {
            return None;
        }
        ring_open = true;
        let boxed = head & 2 != 0;
        if boxed {
            // Each side its steps, wrapping: a side outside CHUNK_BOX_STEPS after it is refused,
            // and none in range is any less a box (a reader only skips work by it).
            for side in &mut steps {
                *side = side.wrapping_add(unzigzag(varint_short(block, &mut at)?));
            }
            if !steps.iter().all(|s| CHUNK_BOX_STEPS.contains(s)) {
                return None;
            }
        }
        let z = varint_short(block, &mut at)?;
        let slot = slot_after(first, z)?;
        first = slot as i64;
        let r0 = ArcRef { slot, reversed: z & 1 != 0 };
        if boxed {
            let body = usize::try_from(varint_short(block, &mut at)?).ok()?;
            let end = at.checked_add(body).filter(|&end| end <= block.len())?;
            // Each side's steps times the unit fits i32 (CHUNK_BOX_STEPS).
            let [west, east, north] = steps.map(|s| (s * CHUNK_BOX_UNIT) as i32);
            if v.wants_chunk(&ChunkBox { min_lng: west, max_lng: east, max_lat: north }) {
                v.arc(r0)?;
                read_refs(&block[..end], &mut at, r0.slot, refs - 1, v)?;
                if at != end {
                    return None;
                }
            }
            at = end;
        } else {
            v.arc(r0)?;
            read_refs(block, &mut at, r0.slot, refs - 1, v)?;
        }
        if head & 1 != 0 {
            v.ring_end()?;
            ring_open = false;
        }
    }
    (!ring_open).then_some(())
}

/// The slot of a ref whose varint is `z` (zz(slot - before) << 1 | reversed); None outside u32.
#[inline]
fn slot_after(before: i64, z: u64) -> Option<u32> {
    // |the difference| < 2^62 and before < 2^32: the sum can't overflow.
    u32::try_from(before + unzigzag(z >> 1)).ok()
}

fn read_refs(bytes: &[u8], at: &mut usize, first: u32, refs: u64, v: &mut impl RingVisitor) -> Option<()> {
    let mut prev = first as i64;
    for _ in 0..refs {
        let z = varint_short(bytes, at)?;
        let slot = slot_after(prev, z)?;
        prev = slot as i64;
        v.arc(ArcRef { slot, reversed: z & 1 != 0 })?;
    }
    Some(())
}

/// The arc files a set of ring blocks refers to.
#[derive(Clone, Copy)]
pub(crate) struct ArcFiles<'a> {
    /// arc_index.bin: each arc slot's offset into `vertices`, then the end of the last block.
    pub index: FixedIndex<'a>,
    /// arc_vertices.bin: the arc blocks.
    pub vertices: &'a [u8],
}

impl<'a> ArcFiles<'a> {
    /// The arc files of these bytes: an arc_index.bin that is no fixed index holds no slot.
    #[cfg(test)]
    pub fn new(index: &'a [u8], vertices: &'a [u8]) -> Self {
        ArcFiles { index: FixedIndex::parse(index).unwrap_or(FixedIndex::EMPTY), vertices }
    }

    /// The arc files of an index parsed once (`FixedIndex::parts`).
    pub fn from_parts(index: &'a [u8], parts: (usize, usize), vertices: &'a [u8]) -> Self {
        ArcFiles { index: FixedIndex::from_parts(index, parts), vertices }
    }

    pub fn slots(&self) -> usize {
        self.index.len().saturating_sub(1)
    }

    /// Where arc slot `slot`'s block lies in `vertices`, from its offset to the next one; None
    /// for a slot past the index, and a block empty or past the end of the file.
    #[inline]
    fn span(&self, slot: u32) -> Option<(usize, usize)> {
        let (start, end) = self.index.pair(usize::try_from(slot).ok()?)?;
        let (start, end) = (start as usize, end as usize);
        (start < end && end <= self.vertices.len()).then_some((start, end))
    }

    /// Arc slot `slot`'s block; None for a slot past the index, a dead slot (an empty block) and
    /// a block past the end of the file.
    #[inline]
    pub fn block(&self, slot: u32) -> Option<&'a [u8]> {
        let (start, end) = self.span(slot)?;
        Some(&self.vertices[start..end])
    }

    /// Arc slot `slot`'s block as `block` gives it, with up to BIT_LOAD - 1 of the bytes after
    /// it, and its length (`arc_crossings_in`).
    #[inline]
    fn block_and_after(&self, slot: u32) -> Option<(&'a [u8], usize)> {
        let (start, end) = self.span(slot)?;
        Some((&self.vertices[start..(end + BIT_LOAD - 1).min(self.vertices.len())], end - start))
    }
}

/// An arc block's head: its grid step, its first vertex and its box (min lng, max lng, max lat)
/// in grid units, where its delta groups start, the grid units whose e7 value fits i32, whether
/// its deltas are second-order and their base width.
struct ArcHead {
    step: i64,
    lat: i64,
    lng: i64,
    bbox: Option<[i64; 3]>,
    deltas: usize,
    units: GridUnits,
    second_order: bool,
    base_width: u32,
}

/// The grid units, lo..=lo + span, whose e7 value fits i32 (GRID_UNITS, one per grid).
#[derive(Clone, Copy)]
struct GridUnits {
    lo: i64,
    span: i64,
}

impl GridUnits {
    #[inline(always)]
    fn hold(self, c: i64) -> bool {
        c.wrapping_sub(self.lo) as u64 <= self.span as u64
    }
}

/// The `n` (at most 8) little-endian bytes at `at` of `bytes`; None past its end.
#[inline(always)]
fn le_at(bytes: &[u8], at: usize, n: usize) -> Option<u64> {
    let mask = if n == 8 { u64::MAX } else { (1u64 << (8 * n)) - 1 };
    match bytes.get(at..at.checked_add(8)?) {
        Some(b) => Some(u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]) & mask),
        None => {
            let b = bytes.get(at..at.checked_add(n)?)?;
            let mut buf = [0u8; 8];
            buf[..n].copy_from_slice(b);
            Some(u64::from_le_bytes(buf))
        }
    }
}

/// An arc block's first vertex in grid units, at byte 1 of its block, for grid index k: None for
/// one off the globe.
#[inline(always)]
pub(crate) fn first_vertex(block: &[u8], k: usize) -> Option<(i64, i64)> {
    let packed = le_at(block, 1, FIRST_BYTES[k])?;
    let (lat_off, lng_off) = FIRST_OFFSETS[k];
    let lat_u = (packed & ((1u64 << FIRST_LAT_BITS[k]) - 1)) as i64;
    let lng_u = (packed >> FIRST_LAT_BITS[k]) as i64;
    (lat_u <= 2 * lat_off && lng_u <= 2 * lng_off).then_some((lat_u - lat_off, lng_u - lng_off))
}

#[inline(always)]
fn arc_head(block: &[u8]) -> Option<ArcHead> {
    arc_head_in(block, block.len())
}

/// `arc_head` of the block in the first `len` of `bytes`, which may go on past it (as
/// `arc_crossings_in`'s do), so that its fields load a word at a time.
#[inline(always)]
fn arc_head_in(bytes: &[u8], len: usize) -> Option<ArcHead> {
    let flags = *bytes.get(..len)?.first()?;
    let k = (flags & GRID_MASK) as usize;
    let (step, units) = (GRID_STEPS[k], GRID_UNITS[k]);
    let mut at = 1 + FIRST_BYTES[k];
    if at > len {
        return None;
    }
    let (lat, lng) = first_vertex(bytes, k)?;
    let bbox = if flags & HAS_BOX != 0 {
        let word = bytes.get(at..).and_then(<[u8]>::first_chunk::<8>).map(|b| u64::from_le_bytes(*b));
        let w = usize::from(*bytes.get(at)?);
        if !(1..=4).contains(&w) || at + 1 + 3 * w > len {
            return None;
        }
        let (d0, d1, d2) = match word {
            // The width byte and the three sides, at most 7 bytes, in one word (most boxes).
            Some(x) if w <= 2 => {
                let (bits, mask) = (8 * w as u32, (1u64 << (8 * w)) - 1);
                ((x >> 8 & mask) as i64, (x >> (8 + bits) & mask) as i64, (x >> (8 + 2 * bits) & mask) as i64)
            }
            _ => (le_at(bytes, at + 1, w)? as i64, le_at(bytes, at + 1 + w, w)? as i64, le_at(bytes, at + 1 + 2 * w, w)? as i64),
        };
        at += 1 + 3 * w;
        let side = [lng - BOX_UNIT * d0, lng + BOX_UNIT * d1, lat + BOX_UNIT * d2];
        if !side.iter().all(|&c| units.hold(c)) {
            return None;
        }
        Some(side)
    } else {
        None
    };
    let (second_order, base_width) = (flags & SECOND_ORDER != 0, 2 * u32::from(flags >> BASE_WIDTH_SHIFT & 15));
    Some(ArcHead { step, lat, lng, bbox, deltas: at, units, second_order, base_width })
}

/// The bytes `bits_at` loads at once.
const BIT_LOAD: usize = 8;

/// The `w` bits (w <= 45) at bit `pos` of `bytes`, LSB first; bits past the end of `bytes` read
/// as 0.
#[inline(always)]
fn bits_at(bytes: &[u8], pos: usize, w: u32) -> u64 {
    let byte = pos >> 3;
    let word = match bytes.get(byte..).and_then(<[u8]>::first_chunk::<BIT_LOAD>) {
        Some(b) => u64::from_le_bytes(*b),
        None => {
            let mut buf = [0u8; BIT_LOAD];
            let tail = bytes.get(byte..).unwrap_or(&[]);
            buf[..tail.len()].copy_from_slice(tail);
            u64::from_le_bytes(buf)
        }
    };
    (word >> (pos & 7)) & ((1u64 << w) - 1)
}

/// The delta group at `*at` of an arc block ending at `end` (`bytes` may go on past it): its
/// deltas into `dl` and `dg`, second-order ones summed carrying `prev`, and its vertex count; None
/// for a malformed group. A delta is at most 45 bits and every vertex before this group was in
/// range, so the sums can't overflow.
#[inline(always)]
fn bit_group(bytes: &[u8], at: &mut usize, end: usize, head: &ArcHead, prev: &mut (i64, i64), dl: &mut [i64; ARC_GROUP], dg: &mut [i64; ARC_GROUP]) -> Option<usize> {
    let h = u32::from(*bytes.get(*at)?);
    *at += 1;
    let (wl, wg) = (head.base_width + (h >> 4), head.base_width + (h & 15));
    let w = (wl + wg) as usize;
    let rem = end.checked_sub(*at)?;
    let c = if rem >= 2 * w {
        ARC_GROUP
    } else {
        // A short last group: its widths sum to 8 or more, and its bytes are the block's last.
        if w < 8 {
            return None;
        }
        rem * 8 / w
    };
    let used = (c * w).div_ceil(8);
    if c == 0 || (c < ARC_GROUP && used != rem) {
        return None;
    }
    let bit0 = *at * 8;
    for i in 0..c {
        dl[i] = unzigzag(bits_at(bytes, bit0 + i * wl as usize, wl));
    }
    let lng0 = bit0 + c * wl as usize;
    for i in 0..c {
        dg[i] = unzigzag(bits_at(bytes, lng0 + i * wg as usize, wg));
    }
    if head.second_order {
        let (mut a, mut b) = *prev;
        for i in 0..c {
            a += dl[i];
            b += dg[i];
            dl[i] = a;
            dg[i] = b;
        }
        *prev = (a, b);
    }
    *at += used;
    Some(c)
}

#[cfg(test)]
thread_local! {
    /// The arc blocks `arc_vertices` has decoded on this thread, for tests that count a walk's
    /// reads.
    pub(crate) static ARC_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Calls `f` with each vertex of an arc block in e7 units, in the order it stores them; their
/// count, or None for a malformed block.
pub(crate) fn arc_vertices(block: &[u8], mut f: impl FnMut(PointE7)) -> Option<u32> {
    #[cfg(test)]
    ARC_DECODES.with(|n| n.set(n.get() + 1));
    let head = arc_head(block)?;
    let e7 = |lat: i64, lng: i64| PointE7 { lat: lat * head.step, lng: lng * head.step };
    let (mut lat, mut lng) = (head.lat, head.lng);
    f(e7(lat, lng));
    let (mut at, mut n) = (head.deltas, 1u32);
    let (mut dl, mut dg, mut prev) = ([0i64; ARC_GROUP], [0i64; ARC_GROUP], (0i64, 0i64));
    while at < block.len() {
        let c = bit_group(block, &mut at, block.len(), &head, &mut prev, &mut dl, &mut dg)?;
        for i in 0..c {
            (lat, lng) = (lat + dl[i], lng + dg[i]);
            if !head.units.hold(lat) || !head.units.hold(lng) {
                return None;
            }
            f(e7(lat, lng));
            n = n.wrapping_add(1);
        }
    }
    Some(n)
}

/// The box of an arc block's vertices in e7 units, [min_lng, max_lng, max_lat]; None for a block
/// without a box, and a malformed one.
pub(crate) fn arc_box(block: &[u8]) -> Option<[i64; 3]> {
    let head = arc_head(block)?;
    head.bbox.map(|side| side.map(|c| c * head.step))
}

/// The box of an arc block's vertices as a chunk's box has it, in e7 units; None for a block
/// without a box, and a malformed one.
pub(crate) fn arc_chunk_box(block: &[u8]) -> Option<ChunkBox> {
    let head = arc_head(block)?;
    // Grid units whose e7 value fits i32 (arc_head), so each product does too.
    head.bbox.map(|[min_lng, max_lng, max_lat]| ChunkBox {
        min_lng: (min_lng * head.step) as i32,
        max_lng: (max_lng * head.step) as i32,
        max_lat: (max_lat * head.step) as i32,
    })
}

/// What the ray from a point towards +lat does at one arc.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArcCrossings {
    /// The arc's box shows the ray crosses none of its edges; no vertex was read.
    Boxed,
    /// The arc's vertices were read: whether the ray crosses its edges an odd number of times,
    /// and how many vertices it has.
    Read { odd: bool, vertices: u32 },
}

/// How the ray from `p` towards +lat crosses the edges of an arc block; None for a malformed
/// block.
#[cfg(test)]
fn arc_crossings(block: &[u8], p: PointE7) -> Option<ArcCrossings> {
    arc_crossings_in(block, block.len(), p)
}

/// `arc_crossings` of the block in the first `len` of `bytes`, which go on for up to
/// BIT_LOAD - 1 bytes where the file does, so that a group's bits load a word at a time.
///
/// The hot loop of an admin lookup, kept out of line so that its few values stay in registers.
/// Longitudes are relative to the first grid column east of p, so a sign change says an edge
/// straddles p, and only those edges are taken to e7 for `edge_crosses`. Every vertex is checked
/// against the grid's range.
#[inline(never)]
fn arc_crossings_in(bytes: &[u8], len: usize, p: PointE7) -> Option<ArcCrossings> {
    let head = arc_head_in(bytes, len)?;
    let step = head.step;
    if let Some([min_lng, max_lng, max_lat]) = head.bbox {
        if p.lng < min_lng * step || p.lng >= max_lng * step || p.lat >= max_lat * step {
            return Some(ArcCrossings::Boxed);
        }
    }
    let first_east = first_east_of(step, p);
    let (mut lat, mut lng) = (head.lat, head.lng - first_east);
    let (lo, hi) = (head.units.lo, head.units.lo + head.units.span);
    // The relative longitudes whose grid longitude is in range.
    let (rlo, rhi) = (lo - first_east, hi - first_east);
    let (mut odd, mut n) = (false, 1u32);
    let (mut dl, mut dg, mut prev) = ([0i64; ARC_GROUP], [0i64; ARC_GROUP], (0i64, 0i64));
    let mut at = head.deltas;
    while at < len {
        let c = bit_group(bytes, &mut at, len, &head, &mut prev, &mut dl, &mut dg)?;
        for i in 0..c {
            let (next_lat, next_lng) = (lat + dl[i], lng + dg[i]);
            if next_lat < lo || next_lat > hi || next_lng < rlo || next_lng > rhi {
                return None;
            }
            if (lng ^ next_lng) < 0 {
                odd ^= straddling_edge_crosses(step, first_east, (lat, lng), (next_lat, next_lng), p);
            }
            (lat, lng) = (next_lat, next_lng);
        }
        n = n.wrapping_add(c as u32);
    }
    Some(ArcCrossings::Read { odd, vertices: n })
}

/// The first grid column east of p's longitude, in grid units: a vertex is east of p exactly when
/// its grid longitude is this or more (each step a constant divisor, which the compiler turns into
/// a multiplication). Clamped past every vertex, so that sums with it can't overflow.
#[inline(always)]
fn first_east_of(step: i64, p: PointE7) -> i64 {
    let floored = match step {
        1 => p.lng,
        100 => p.lng.div_euclid(100),
        1000 => p.lng.div_euclid(1000),
        _ => p.lng.div_euclid(2000),
    };
    floored.clamp(-(1 << 40), 1 << 40) + 1
}

/// `edge_crosses` of an edge whose two vertices are given in `arc_crossings_in`'s terms.
#[cold]
#[inline(never)]
fn straddling_edge_crosses(step: i64, first_east: i64, (lat_a, lng_a): (i64, i64), (lat_b, lng_b): (i64, i64), p: PointE7) -> bool {
    let e7 = |lat: i64, lng: i64| PointE7 { lat: lat * step, lng: (lng + first_east) * step };
    edge_crosses(e7(lat_a, lng_a), e7(lat_b, lng_b), p)
}

/// The crossing parities of the arcs read at one point, so an arc several polygons share (a
/// border between levels) is read once per point: up to ARC_MEMO_CAPACITY arcs in a fixed table
/// of twice as many entries, open-addressed by slot, so that it is never more than half full and
/// a probe for an arc it doesn't hold ends at a free entry within a few steps. Once it holds
/// ARC_MEMO_CAPACITY arcs it remembers nothing more and later arcs are read again. It never
/// allocates.
pub struct ArcMemo {
    /// An arc slot per entry, FREE where none.
    slots: [u32; ARC_MEMO_ENTRIES],
    /// Bit i: the parity of the arc in slots[i].
    odd: u128,
    len: u32,
    arcs_read: u32,
    vertices_read: u64,
}

pub(crate) const ARC_MEMO_CAPACITY: usize = 64;
const ARC_MEMO_ENTRIES: usize = 2 * ARC_MEMO_CAPACITY;

impl Default for ArcMemo {
    fn default() -> Self {
        ArcMemo { slots: [ArcMemo::FREE; ARC_MEMO_ENTRIES], odd: 0, len: 0, arcs_read: 0, vertices_read: 0 }
    }
}

impl ArcMemo {
    /// Marks a free entry; no ring's ref names it (arc_index.bin's u32 count holds the slots and
    /// the end, so a slot is at most 2^32 - 3).
    const FREE: u32 = u32::MAX;

    /// How many arcs and vertices were read at this point.
    pub fn arcs_read(&self) -> u32 {
        self.arcs_read
    }

    pub fn vertices_read(&self) -> u64 {
        self.vertices_read
    }

    fn home(slot: u32) -> usize {
        // Fibonacci hashing; the top bits of the product mix every bit of the slot.
        (slot.wrapping_mul(0x9E37_79B9) >> (32 - ARC_MEMO_ENTRIES.trailing_zeros())) as usize
    }

    /// The parity remembered for `slot`.
    #[inline]
    pub(crate) fn get(&self, slot: u32) -> Option<bool> {
        if slot == Self::FREE || self.len == 0 {
            return None;
        }
        // At most half the entries are taken: the probe meets a free one.
        let mut i = Self::home(slot);
        loop {
            match self.slots[i] {
                s if s == slot => return Some(self.odd >> i & 1 != 0),
                Self::FREE => return None,
                _ => i = (i + 1) % ARC_MEMO_ENTRIES,
            }
        }
    }

    /// Counts an arc of `vertices` read at this point, and remembers its parity while there is
    /// room. `slot` must not be remembered already.
    pub(crate) fn arc_read(&mut self, slot: u32, odd: bool, vertices: u32) {
        self.arcs_read += 1;
        self.vertices_read += vertices as u64;
        if self.len as usize == ARC_MEMO_CAPACITY || slot == Self::FREE {
            return;
        }
        let mut i = Self::home(slot);
        while self.slots[i] != Self::FREE {
            i = (i + 1) % ARC_MEMO_ENTRIES;
        }
        self.slots[i] = slot;
        self.odd |= (odd as u128) << i;
        self.len += 1;
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }
}

/// The ray from one point towards +lat, crossing the arcs of the chunks it reaches.
struct Crossings<'a, 'm> {
    arcs: ArcFiles<'a>,
    p: PointE7,
    memo: Option<&'m mut ArcMemo>,
    odd: bool,
}

impl RingVisitor for Crossings<'_, '_> {
    fn wants_chunk(&mut self, bbox: &ChunkBox) -> bool {
        !bbox.excludes(self.p)
    }

    #[inline]
    fn arc(&mut self, r: ArcRef) -> Option<()> {
        let remembered = self.memo.as_deref().and_then(|memo| memo.get(r.slot));
        let odd = match remembered {
            Some(odd) => odd,
            None => match self.arcs.block_and_after(r.slot).and_then(|(bytes, len)| arc_crossings_in(bytes, len, self.p))? {
                ArcCrossings::Boxed => false,
                ArcCrossings::Read { odd, vertices } => {
                    if let Some(memo) = self.memo.as_deref_mut() {
                        memo.arc_read(r.slot, odd, vertices);
                    }
                    odd
                }
            },
        };
        self.odd ^= odd;
        Some(())
    }
}

/// Whether `p` is inside the polygon whose ring block is `block`: the ray from it towards +lat
/// crosses its rings' edges an odd number of times, so its holes are left out. The parity of
/// each arc is that of its stored edges, which a ring walking it backwards shares. None for a
/// malformed block or a ref to no arc. `memo`, when given, must only ever see `p` and `arcs`.
pub(crate) fn ring_block_contains(block: &[u8], arcs: ArcFiles<'_>, p: PointE7, memo: Option<&mut ArcMemo>) -> Option<bool> {
    let mut ray = Crossings { arcs, p, memo, odd: false };
    walk_rings(block, &mut ray)?;
    Some(ray.odd)
}

#[cfg(test)]
pub(crate) mod tests;
