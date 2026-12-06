//! The fixed index, as the builder writes it (builder/src/fixed_index.h): a non-decreasing sequence
//! of u32 values in blocks of residuals from a line at a fixed width, read at any index in O(1).
//! arc_index.bin holds each arc slot's block offset and then the end of arc_vertices.bin in it,
//! admin_ring_index.bin each polygon slot's ring offset and then the end of admin_rings.bin.
//! Integers are little-endian, bits LSB first.
//!
//! The blocks come first, back to back, each from a byte, BLOCK (256) values each and the last one
//! shorter. A block of m values v_0 <= ... <= v_{m-1}, of span s = v_{m-1} - v_0, holds each value's
//! residual from its line, line_k = (k s 257) >> 16: r_k = v_k - v_0 - line_k - lo, lo the least
//! v_k - v_0 - line_k, at w bits each (the bits of the largest r_k), filled to a byte. Then the
//! directory, an entry of ENTRY_BYTES a block: its origin (u32, v_0 + lo mod 2^32), s (u32), the
//! offset of its first byte (u32) and w (u8); and the footer: the count (u32) and "OFX2". Value k
//! is origin + line_k + r_k mod 2^32.
//!
//! `get` and `pair` read one directory entry (the directory is a small array, which stays cached)
//! and one word of a block's bits: every read is bounds-checked and a malformed file reads as None
//! or a wrong value, never a panic. The full checks (a block other than the one its values give,
//! filling bits, a decreasing value, a directory that disagrees with the blocks) are `decode`'s,
//! which the publisher's and the decoders' paths use.

use std::io::{self, Write};

pub(crate) const BLOCK: usize = 256;
pub(crate) const FOOTER_BYTES: usize = 8;
pub(crate) const ENTRY_BYTES: usize = 13;
const MAX_BLOCK_BYTES: usize = 32 * BLOCK / 8;
pub(crate) const MAGIC: [u8; 4] = *b"OFX2";

/// The bits of a value up to `max`.
#[inline]
pub(crate) fn width_of(max: u32) -> u32 {
    32 - max.leading_zeros()
}

fn block_bytes(m: usize, w: u32) -> usize {
    (m * w as usize).div_ceil(8)
}

/// A block's line at k (k < BLOCK) for its span s: k s 257 < 2^49.
#[inline(always)]
pub(crate) fn line(k: usize, s: u32) -> u32 {
    ((k as u64 * u64::from(s) * 257) >> 16) as u32
}

#[inline(always)]
fn u32_at(bytes: &[u8], at: usize) -> Option<u32> {
    let b = bytes.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

/// The `w` bits (w <= 32) at bit `pos` of `bytes`; bits past its end read as 0.
#[inline(always)]
fn field(bytes: &[u8], pos: usize, w: u32) -> u64 {
    if w == 0 {
        return 0;
    }
    let at = pos >> 3;
    let word = match bytes.get(at..).and_then(<[u8]>::first_chunk::<8>) {
        Some(b) => u64::from_le_bytes(*b),
        None => {
            let mut buf = [0u8; 8];
            let tail = bytes.get(at..).unwrap_or(&[]);
            buf[..tail.len().min(8)].copy_from_slice(&tail[..tail.len().min(8)]);
            u64::from_le_bytes(buf)
        }
    };
    (word >> (pos & 7)) & ((1u64 << w) - 1)
}

/// A block's directory entry.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Entry {
    pub origin: u32,
    pub span: u32,
    pub offset: u32,
    pub w: u32,
}

impl Entry {
    pub fn read(b: &[u8; ENTRY_BYTES]) -> Entry {
        let at = |i: usize| u32::from_le_bytes([b[i], b[i + 1], b[i + 2], b[i + 3]]);
        Entry { origin: at(0), span: at(4), offset: at(8), w: u32::from(b[12]) }
    }

    pub fn bytes(&self) -> [u8; ENTRY_BYTES] {
        let mut b = [0u8; ENTRY_BYTES];
        b[..4].copy_from_slice(&self.origin.to_le_bytes());
        b[4..8].copy_from_slice(&self.span.to_le_bytes());
        b[8..12].copy_from_slice(&self.offset.to_le_bytes());
        b[12] = self.w as u8;
        b
    }
}

/// A fixed index over a file's bytes (mapped).
#[derive(Clone, Copy)]
pub(crate) struct FixedIndex<'a> {
    bytes: &'a [u8],
    count: usize,
    dir_at: usize,
}

impl<'a> FixedIndex<'a> {
    /// An index of no values.
    #[cfg(test)]
    pub const EMPTY: FixedIndex<'static> = FixedIndex { bytes: &[], count: 0, dir_at: 0 };

    /// The index of a file, from its footer: None for a file shorter than its footer, without its
    /// magic, or whose directory or blocks can't be the count's.
    pub fn parse(bytes: &'a [u8]) -> Option<Self> {
        let tail = bytes.len().checked_sub(FOOTER_BYTES)?;
        if bytes[tail + 4..] != MAGIC {
            return None;
        }
        let count = u32_at(bytes, tail)? as usize;
        let blocks = count.div_ceil(BLOCK);
        let dir_at = tail.checked_sub(ENTRY_BYTES * blocks)?;
        if dir_at > blocks * MAX_BLOCK_BYTES {
            return None;
        }
        Some(FixedIndex { bytes, count, dir_at })
    }

    pub fn len(&self) -> usize {
        self.count
    }

    /// The count and where the directory starts, which `from_parts` takes back: a reader that
    /// holds the file parses it once.
    pub fn parts(&self) -> (usize, usize) {
        (self.count, self.dir_at)
    }

    /// The index `parts` gave of these bytes. Bytes of another file read wrong values, or None,
    /// but never past their end.
    pub fn from_parts(bytes: &'a [u8], (count, dir_at): (usize, usize)) -> Self {
        FixedIndex { bytes, count, dir_at }
    }

    /// Block b's entry: its origin, its span, where its bits start and its width; None for one
    /// past the file or of a width past 32 bits.
    #[inline(always)]
    fn entry(&self, b: usize) -> Option<(u32, u32, usize, u32)> {
        let e = self.bytes.get(self.dir_at.checked_add(ENTRY_BYTES * b)?..)?.first_chunk::<ENTRY_BYTES>()?;
        let at = |i: usize| u32::from_le_bytes([e[i], e[i + 1], e[i + 2], e[i + 3]]);
        let w = u32::from(e[12]);
        (w <= 32).then_some((at(0), at(4), at(8) as usize, w))
    }

    /// The 8 bytes at `at`, a byte before the directory: the directory and the footer, 21 bytes
    /// at least, follow the blocks, so they are in the file. None for a byte past the blocks.
    #[inline(always)]
    fn word_at(&self, at: usize) -> Option<u64> {
        if at >= self.dir_at {
            return None;
        }
        Some(u64::from_le_bytes(*self.bytes.get(at..)?.first_chunk::<8>()?))
    }

    /// Residual k's w bits in the block whose bits start at `bits`.
    #[inline(always)]
    fn residual(&self, bits: usize, k: usize, w: u32) -> Option<u32> {
        if w == 0 {
            return Some(0);
        }
        let bit = k * w as usize;
        Some((self.word_at(bits + (bit >> 3))? >> (bit & 7) & ((1u64 << w) - 1)) as u32)
    }

    /// Residuals k's and k + 1's w bits in the block whose bits start at `bits` (both in it), from
    /// one load when they fit it.
    #[inline(always)]
    fn residuals(&self, bits: usize, k: usize, w: u32) -> Option<(u32, u32)> {
        if w == 0 {
            return Some((0, 0));
        }
        if w > 28 {
            return Some((self.residual(bits, k, w)?, self.residual(bits, k + 1, w)?));
        }
        // The shift (at most 7) and 2w are at most 63 bits: both fields are in the word.
        let bit = k * w as usize;
        let (word, shift, mask) = (self.word_at(bits + (bit >> 3))?, (bit & 7) as u32, (1u64 << w) - 1);
        Some(((word >> shift & mask) as u32, (word >> (shift + w) & mask) as u32))
    }

    /// Value i; None past the count, and for a malformed file.
    #[inline]
    pub fn get(&self, i: usize) -> Option<u32> {
        if i >= self.count {
            return None;
        }
        let (origin, span, bits, w) = self.entry(i / BLOCK)?;
        let k = i % BLOCK;
        Some(origin.wrapping_add(line(k, span)).wrapping_add(self.residual(bits, k, w)?))
    }

    /// Values i and i + 1, from one block's entry when they share one.
    #[inline(always)]
    pub fn pair(&self, i: usize) -> Option<(u32, u32)> {
        if i.checked_add(1)? >= self.count {
            return None;
        }
        let k = i % BLOCK;
        if k + 1 == BLOCK {
            return Some((self.get(i)?, self.get(i + 1)?));
        }
        let (origin, span, bits, w) = self.entry(i / BLOCK)?;
        let (a, b) = self.residuals(bits, k, w)?;
        Some((origin.wrapping_add(line(k, span)).wrapping_add(a), origin.wrapping_add(line(k + 1, span)).wrapping_add(b)))
    }

    /// Asks for the cache line of value i's bits ahead of a read.
    #[inline(always)]
    pub fn prefetch(&self, i: usize) {
        if i >= self.count {
            return;
        }
        if let Some((_, _, bits, w)) = self.entry(i / BLOCK) {
            if let Some(byte) = self.bytes.get(bits + (((i % BLOCK) * w as usize) >> 3)) {
                #[cfg(target_arch = "x86_64")]
                // SAFETY: a prefetch reads nothing back and never faults.
                unsafe {
                    std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>((byte as *const u8).cast())
                };
                #[cfg(not(target_arch = "x86_64"))]
                let _ = byte;
            }
        }
    }
}

/// The block of the m values `v` (non-decreasing, 1 <= m <= BLOCK): its entry (offset 0), its bits
/// into `out` (replaced).
pub(crate) fn encode_block(v: &[u32], out: &mut Vec<u8>) -> Entry {
    let (first, m) = (v[0], v.len());
    let s = v[m - 1] - first;
    let d = |k: usize| i64::from(v[k]) - i64::from(first) - i64::from(line(k, s));
    let lo = (0..m).map(d).min().unwrap_or(0).min(0);
    // Every residual is at most s: v_k - v_0 - line_k lies within s of every other one.
    let top = (0..m).map(|k| (d(k) - lo) as u32).max().unwrap_or(0);
    let w = width_of(top);
    out.clear();
    out.resize(block_bytes(m, w), 0);
    for k in 0..m {
        let r = (d(k) - lo) as u32;
        for b in 0..w as usize {
            if r >> b & 1 != 0 {
                let at = k * w as usize + b;
                out[at / 8] |= 1 << (at % 8);
            }
        }
    }
    Entry { origin: (i64::from(first) + lo) as u32, span: s, offset: 0, w }
}

/// The values of the block of m values whose entry is `e` and whose bits are `bits` (exactly the
/// block's), after the value `prev`, checked as the encoder writes them.
fn decode_block(e: Entry, bits: &[u8], m: usize, prev: u32, emit: &mut impl FnMut(u32)) -> Result<u32, String> {
    if e.w > 32 {
        return Err(format!("a block of {} bits a value", e.w));
    }
    if bits.len() != block_bytes(m, e.w) {
        return Err(format!("a block of {} bytes, not its values'", bits.len()));
    }
    let used = m * e.w as usize;
    if used % 8 != 0 && bits[used / 8] >> (used % 8) != 0 {
        return Err("bits set past a block's last value".into());
    }
    let mut v = [0u32; BLOCK];
    for k in 0..m {
        v[k] = e.origin.wrapping_add(line(k, e.span)).wrapping_add(field(bits, k * e.w as usize, e.w) as u32);
        if v[k] < if k == 0 { prev } else { v[k - 1] } {
            return Err(if k == 0 { "a block whose first value is less than the value before it" } else { "a decreasing value" }.into());
        }
    }
    let mut again = Vec::with_capacity(MAX_BLOCK_BYTES);
    let want = encode_block(&v[..m], &mut again);
    if want.span != e.span {
        return Err("a block whose span is not its values'".into());
    }
    if want.origin != e.origin || want.w != e.w || again != bits {
        return Err("a block other than its values' (its origin, width or residuals)".into());
    }
    v[..m].iter().for_each(|&x| emit(x));
    Ok(v[m - 1])
}

/// Every value of a file in order, to `emit`, checked as the encoder writes it (the strict
/// decoder): what is wrong with a file it refuses.
pub(crate) fn decode(bytes: &[u8], mut emit: impl FnMut(u32)) -> Result<(), String> {
    let tail = bytes.len().checked_sub(FOOTER_BYTES).ok_or("a file shorter than its footer")?;
    if bytes[tail + 4..] != MAGIC {
        return Err("no OFX2 in its footer".into());
    }
    let count = u32_at(bytes, tail).ok_or("no count")? as usize;
    let blocks = count.div_ceil(BLOCK);
    let dir_at = tail.checked_sub(ENTRY_BYTES * blocks).ok_or("a directory past the start of the file")?;
    if dir_at > blocks * MAX_BLOCK_BYTES {
        return Err("blocks longer than their values can take".into());
    }
    let (mut at, mut prev) = (0usize, 0u32);
    for b in 0..blocks {
        let e = Entry::read(bytes[dir_at + ENTRY_BYTES * b..].first_chunk::<ENTRY_BYTES>().ok_or("no directory entry")?);
        if e.offset as usize != at {
            return Err(format!("block {b} is not where the blocks before it end"));
        }
        if e.w > 32 {
            return Err(format!("a block of {} bits a value", e.w));
        }
        let m = (count - b * BLOCK).min(BLOCK);
        let n = block_bytes(m, e.w);
        if at + n > dir_at {
            return Err(format!("block {b} runs past the directory"));
        }
        prev = decode_block(e, &bytes[at..at + n], m, prev, &mut emit)?;
        at += n;
    }
    if at != dir_at {
        return Err("bytes between the blocks and the directory".into());
    }
    Ok(())
}

fn invalid(msg: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("fixed index: {msg}"))
}

/// Writes a sequence's blocks to a writer as they fill, one block buffered; the directory's
/// entries wait in `directory` until the caller takes them, and go after the blocks
/// (`Entry::bytes`), then the footer.
pub(crate) struct Encoder {
    block: Vec<u32>,
    count: u32,
    last: u32,
    offset: u64,
    bytes: Vec<u8>,
    pub directory: Vec<Entry>,
}

impl Default for Encoder {
    fn default() -> Self {
        Encoder { block: Vec::with_capacity(BLOCK), count: 0, last: 0, offset: 0, bytes: Vec::new(), directory: Vec::new() }
    }
}

impl Encoder {
    pub fn add(&mut self, w: &mut impl Write, v: u32) -> io::Result<()> {
        if self.count > 0 && v < self.last {
            return Err(invalid("a decreasing value"));
        }
        if self.count == u32::MAX {
            return Err(invalid("more than 2^32 - 1 values"));
        }
        self.last = v;
        self.count += 1;
        self.block.push(v);
        if self.block.len() == BLOCK {
            self.flush(w)?;
        }
        Ok(())
    }

    fn flush(&mut self, w: &mut impl Write) -> io::Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }
        let at = u32::try_from(self.offset).map_err(|_| invalid("blocks past 4 GiB"))?;
        let mut e = encode_block(&self.block, &mut self.bytes);
        e.offset = at;
        self.directory.push(e);
        w.write_all(&self.bytes)?;
        self.offset += self.bytes.len() as u64;
        self.block.clear();
        Ok(())
    }

    /// Writes the last block; the directory's entries still held then go after it, and the
    /// footer last (`footer`).
    pub fn finish_blocks(&mut self, w: &mut impl Write) -> io::Result<()> {
        self.flush(w)
    }

    pub fn footer(&self) -> [u8; FOOTER_BYTES] {
        let mut f = [0u8; FOOTER_BYTES];
        f[..4].copy_from_slice(&self.count.to_le_bytes());
        f[4..].copy_from_slice(&MAGIC);
        f
    }
}

/// A whole file of `values` (the arc fixture's, and the tests').
#[cfg(any(test, feature = "fixtures"))]
pub(crate) fn encode(values: &[u32]) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut enc = Encoder::default();
    for &v in values {
        enc.add(&mut out, v)?;
    }
    enc.finish_blocks(&mut out)?;
    for e in &enc.directory {
        out.extend_from_slice(&e.bytes());
    }
    out.extend_from_slice(&enc.footer());
    Ok(out)
}

#[cfg(test)]
mod tests;
