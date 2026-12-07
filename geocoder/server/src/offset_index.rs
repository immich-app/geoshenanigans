//! The offset index, as the builder writes it (builder/src/offset_index.h): a non-decreasing
//! sequence of u32 values in block-wise Elias-Fano form. Integers are little-endian, bits LSB
//! first.
//!
//! The blocks come first, back to back, each from a byte, BLOCK (256) values each and the last
//! one shorter. A block of m values is its base (u32, its first value), l (u8: with span its last
//! value less its first, 0 when span >> 8 is 0, else floor(log2(span >> 8))), each value's low l
//! bits of (v - base) filled to a byte, then a 1 at bit ((v_i - base) >> l) + i for each value
//! filled to a byte. Then the directory, a u32 offset per block, and the footer: the count (u32)
//! and "OIX1".
//!
//! `get` and `pair` read one directory entry, one block's head and low bits and walk its high
//! bits: every read is bounds-checked and a malformed file reads as None, never a panic. The
//! full checks (an l the rule doesn't give, a decreasing value, filling bits, a directory that
//! disagrees with the blocks) are `decode`'s, which the publisher's and the decoders' paths use.

use std::io::{self, Write};

pub(crate) const BLOCK: usize = 256;
pub(crate) const FOOTER_BYTES: usize = 8;
const HEAD_BYTES: usize = 5;
/// A block's high bits: (span >> l) < 512, plus a bit a value.
const MAX_HIGH_BYTES: usize = (511 + BLOCK).div_ceil(8);
/// A block's bytes at most: its head, 23 low bits a value, its high bits.
const MAX_BLOCK_BYTES: usize = HEAD_BYTES + 23 * BLOCK / 8 + MAX_HIGH_BYTES;
pub(crate) const MAGIC: [u8; 4] = *b"OIX1";

/// The low bits of a block whose values span `span`.
#[inline]
pub(crate) fn low_bits(span: u32) -> u32 {
    let s = span >> 8;
    if s == 0 { 0 } else { 31 - s.leading_zeros() }
}

#[inline(always)]
fn u32_at(bytes: &[u8], at: usize) -> Option<u32> {
    let b = bytes.get(at..at.checked_add(4)?)?;
    Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

/// The 64 bits at byte `at` of `bytes`, bytes past its end as 0.
#[inline(always)]
fn word_at(bytes: &[u8], at: usize) -> u64 {
    match bytes.get(at..).and_then(<[u8]>::first_chunk::<8>) {
        Some(b) => u64::from_le_bytes(*b),
        None => {
            let mut buf = [0u8; 8];
            let tail = bytes.get(at..).unwrap_or(&[]);
            buf[..tail.len()].copy_from_slice(tail);
            u64::from_le_bytes(buf)
        }
    }
}

/// The `w` bits (w <= 23) at bit `pos` of `bytes`; bits past its end read as 0.
#[inline(always)]
fn bits_at(bytes: &[u8], pos: usize, w: u32) -> u64 {
    if w == 0 {
        return 0;
    }
    (word_at(bytes, pos >> 3) >> (pos & 7)) & ((1u64 << w) - 1)
}

/// The position of the k-th (from 0) set bit of `w`, which has more than k.
#[inline(always)]
fn select64(mut w: u64, mut k: u32) -> u32 {
    let mut pos = 0;
    let c = (w as u32).count_ones();
    if k >= c {
        k -= c;
        w >>= 32;
        pos += 32;
    }
    let c = (w as u16).count_ones();
    if k >= c {
        k -= c;
        w >>= 16;
        pos += 16;
    }
    let c = (w as u8).count_ones();
    if k >= c {
        k -= c;
        w >>= 8;
        pos += 8;
    }
    for _ in 0..k {
        w &= w - 1;
    }
    pos + w.trailing_zeros()
}

/// The bit position of the k-th set bit of `high` (from 0), and of the one after it when `next`;
/// None when it holds too few.
#[inline(always)]
fn select(high: &[u8], k: usize, next: bool) -> Option<(usize, usize)> {
    let mut k = k as u32;
    let mut at = 0;
    while at < high.len() {
        let w = word_at(high, at);
        let c = w.count_ones();
        if k < c {
            let p = select64(w, k);
            let first = at * 8 + p as usize;
            if !next {
                return Some((first, first));
            }
            // The next set bit: in this word past p, or in a later one.
            let rest = if p == 63 { 0 } else { w >> (p + 1) << (p + 1) };
            if rest != 0 {
                return Some((first, at * 8 + rest.trailing_zeros() as usize));
            }
            let mut more = at + 8;
            while more < high.len() {
                let w = word_at(high, more);
                if w != 0 {
                    return Some((first, more * 8 + w.trailing_zeros() as usize));
                }
                more += 8;
            }
            return None;
        }
        k -= c;
        at += 8;
    }
    None
}

/// The bit position of the k-th (from 0) zero bit of `high`; None when it holds too few.
#[inline(always)]
fn select0(high: &[u8], k: usize) -> Option<usize> {
    select0_from(high, 0, k)
}

/// The bit position of the k-th (from 0) zero bit of `high` at or past bit `from`; None when it
/// holds too few.
#[inline(always)]
fn select0_from(high: &[u8], from: usize, k: usize) -> Option<usize> {
    let mut k = k as u32;
    let mut at = from >> 3;
    // Bits before `from`, as ones, hold no zero.
    let mut before = !(u64::MAX << (from & 7));
    while at < high.len() {
        // Bits past the end are none of the block's: as ones, they hold no zero.
        let past = (high.len() - at).min(8);
        let fill = if past == 8 { 0 } else { u64::MAX << (8 * past) };
        let z = !(word_at(high, at) | fill | before);
        before = 0;
        let c = z.count_ones();
        if k < c {
            return Some(at * 8 + select64(z, k) as usize);
        }
        k -= c;
        at += 8;
    }
    None
}

/// Where OffsetIndex::find_ascending left off, for the next value: the first block whose base is
/// not below the value asked before, and the block, bucket and bucket's first high bit of that
/// value where it searched one. Default before the first value.
#[derive(Clone, Copy, Default)]
pub(crate) struct Ascending {
    lo: usize,
    bucket: Option<(usize, usize, usize)>,
}

/// An offset index over a file's bytes (mapped).
#[derive(Clone, Copy)]
pub(crate) struct OffsetIndex<'a> {
    bytes: &'a [u8],
    count: usize,
    dir_at: usize,
}

impl<'a> OffsetIndex<'a> {
    /// The index of a file, from its footer: None for a file shorter than its footer, without its
    /// magic, or whose directory or blocks can't be the count's.
    pub fn parse(bytes: &'a [u8]) -> Option<Self> {
        let size = bytes.len();
        let tail = size.checked_sub(FOOTER_BYTES)?;
        if bytes[tail + 4..] != MAGIC {
            return None;
        }
        let count = u32_at(bytes, tail)? as usize;
        let blocks = count.div_ceil(BLOCK);
        let dir_at = tail.checked_sub(4 * blocks)?;
        if dir_at < blocks * (HEAD_BYTES + 1) || dir_at > blocks * MAX_BLOCK_BYTES {
            return None;
        }
        Some(OffsetIndex { bytes, count, dir_at })
    }

    pub fn len(&self) -> usize {
        self.count
    }

    /// Block b's start, base, low bits l, its low bits' bytes and its high bits' bytes (up to
    /// the directory, at most MAX_HIGH_BYTES).
    #[inline(always)]
    fn block(&self, b: usize) -> Option<(u32, u32, &'a [u8], &'a [u8])> {
        let start = u32_at(self.bytes, self.dir_at + 4 * b)? as usize;
        let head = self.bytes.get(start..start.checked_add(HEAD_BYTES)?)?;
        let (base, l) = (u32::from_le_bytes([head[0], head[1], head[2], head[3]]), u32::from(head[4]));
        if l > 23 {
            return None;
        }
        let m = (self.count - b * BLOCK).min(BLOCK);
        let low_at = start + HEAD_BYTES;
        let high_at = low_at + (m * l as usize).div_ceil(8);
        if high_at > self.dir_at {
            return None;
        }
        let high_end = self.dir_at.min(high_at + MAX_HIGH_BYTES);
        Some((base, l, &self.bytes[low_at..high_at], &self.bytes[high_at..high_end]))
    }

    /// Value i; None past the count, and for a malformed file.
    #[inline]
    pub fn get(&self, i: usize) -> Option<u32> {
        if i >= self.count {
            return None;
        }
        let (b, k) = (i / BLOCK, i % BLOCK);
        let (base, l, low, high) = self.block(b)?;
        let lo = bits_at(low, k * l as usize, l);
        let (p, _) = select(high, k, false)?;
        u32::try_from(u64::from(base) + (((p - k) as u64) << l | lo)).ok()
    }

    /// The index of value `v` where the sequence holds it (the first of a run of equal ones):
    /// the last block whose base is below v, then the values whose high bits are v's, after as
    /// many zeros of the block's high bits; or the next block, where its base is v. None where it
    /// doesn't, and for a malformed file. For values asked in ascending order with one `at`
    /// (Default at first): the block search gallops up from the block the value before was found
    /// by, and in that block the bucket search goes on from the value before's bucket, so a value
    /// near the one before takes a probe or two and a short scan.
    #[inline]
    pub fn find_ascending(&self, v: u32, at: &mut Ascending) -> Option<usize> {
        let blocks = self.count.div_ceil(BLOCK);
        let base_of = |b: usize| u32_at(self.bytes, u32_at(self.bytes, self.dir_at + 4 * b)? as usize);
        // Every block before `a` has a base below v; the first whose base is not is in [a, z]:
        // z is one, or the end.
        let (mut a, mut step) = (at.lo.min(blocks), 1);
        let mut z = a;
        while z < blocks && base_of(z)? < v {
            a = z + 1;
            z = (a + step).min(blocks);
            step *= 2;
        }
        while a < z {
            let mid = a + (z - a) / 2;
            if base_of(mid)? < v { a = mid + 1 } else { z = mid }
        }
        at.lo = a;
        let next = || (a < blocks && base_of(a)? == v).then_some(a * BLOCK);
        let Some(b) = a.checked_sub(1) else { return next() };
        self.find_in(b, v, &mut at.bucket).or_else(next)
    }

    /// The index of v in block b, whose base is below v: its bucket's first high bit found from
    /// `bucket` (the block, bucket and bucket's first bit of a value searched before) where that
    /// is a bucket of b at or before v's, else from the block's first bit; left at v's.
    #[inline(always)]
    fn find_in(&self, b: usize, v: u32, bucket: &mut Option<(usize, usize, usize)>) -> Option<usize> {
        let (base, l, low, high) = self.block(b)?;
        let m = (self.count - b * BLOCK).min(BLOCK);
        let d = v.checked_sub(base)?;
        let (h, want) = ((d >> l) as usize, u64::from(d) & ((1u64 << l) - 1));
        // Bucket h starts past the first h zeros of the high bits, so past h - g more zeros than
        // a bucket g before it.
        let mut pos = match *bucket {
            Some((bb, g, at)) if bb == b && g == h => at,
            Some((bb, g, at)) if bb == b && g < h => select0_from(high, at, h - g - 1)? + 1,
            _ if h == 0 => 0,
            _ => select0(high, h - 1)? + 1,
        };
        *bucket = Some((b, h, pos));
        let mut i = pos - h;
        while i < m && high.get(pos >> 3)? >> (pos & 7) & 1 != 0 {
            let got = bits_at(low, i * l as usize, l);
            if got >= want {
                return (got == want).then_some(b * BLOCK + i);
            }
            pos += 1;
            i += 1;
        }
        None
    }

    /// Values i and i + 1, in one walk of their block when they share one.
    #[inline]
    pub fn pair(&self, i: usize) -> Option<(u32, u32)> {
        if i.checked_add(1)? >= self.count {
            return None;
        }
        let (b, k) = (i / BLOCK, i % BLOCK);
        if k + 1 == BLOCK {
            return Some((self.get(i)?, self.get(i + 1)?));
        }
        let (base, l, low, high) = self.block(b)?;
        let (lo0, lo1) = (bits_at(low, k * l as usize, l), bits_at(low, (k + 1) * l as usize, l));
        let (p0, p1) = select(high, k, true)?;
        let v0 = u64::from(base) + (((p0 - k) as u64) << l | lo0);
        let v1 = u64::from(base) + (((p1 - k - 1) as u64) << l | lo1);
        Some((u32::try_from(v0).ok()?, u32::try_from(v1).ok()?))
    }
}

/// Every value of a file in order, to `emit`, checked as the encoder writes it (the strict
/// decoder): what is wrong with a file it refuses.
pub(crate) fn decode(bytes: &[u8], mut emit: impl FnMut(u32)) -> Result<(), String> {
    let size = bytes.len();
    let tail = size.checked_sub(FOOTER_BYTES).ok_or("a file shorter than its footer")?;
    if bytes[tail + 4..] != MAGIC {
        return Err("no OIX1 in its footer".into());
    }
    let count = u32_at(bytes, tail).ok_or("no count")? as usize;
    let blocks = count.div_ceil(BLOCK);
    let dir_at = tail.checked_sub(4 * blocks).ok_or("a directory past the start of the file")?;
    if dir_at > blocks * MAX_BLOCK_BYTES {
        return Err("blocks longer than their values can take".into());
    }
    let mut v = [0u32; BLOCK];
    let (mut at, mut prev) = (0usize, 0u32);
    for b in 0..blocks {
        let start = u32_at(bytes, dir_at + 4 * b).ok_or("no directory entry")? as usize;
        let stop = if b + 1 < blocks { u32_at(bytes, dir_at + 4 * (b + 1)).ok_or("no directory entry")? as usize } else { dir_at };
        if start != at {
            return Err(format!("block {b} is not where the blocks before it end"));
        }
        if stop < start || stop > dir_at {
            return Err(format!("block {b} ends past the blocks or before it starts"));
        }
        let m = (count - b * BLOCK).min(BLOCK);
        let n = decode_block(&bytes[start..stop], m, prev, &mut v)?;
        if n != stop - start {
            return Err(format!("block {b} does not end where the next one starts"));
        }
        v[..m].iter().for_each(|&x| emit(x));
        prev = v[m - 1];
        at = stop;
    }
    if at != dir_at {
        return Err("bytes between the blocks and the directory".into());
    }
    Ok(())
}

/// The block in `p` of m values into v, after `prev`: its length; what is wrong with one the
/// encoder would not write.
fn decode_block(p: &[u8], m: usize, prev: u32, v: &mut [u32; BLOCK]) -> Result<usize, String> {
    if p.len() < HEAD_BYTES {
        return Err("a block shorter than its head".into());
    }
    let (base, l) = (u32::from_le_bytes([p[0], p[1], p[2], p[3]]), u32::from(p[4]));
    if base < prev {
        return Err("a block whose base is less than the value before it".into());
    }
    if l > 23 {
        return Err(format!("a block of {l} low bits"));
    }
    let low_bits_total = m * l as usize;
    let low_bytes = low_bits_total.div_ceil(8);
    if p.len() - HEAD_BYTES < low_bytes {
        return Err("a block shorter than its low bits".into());
    }
    let low = &p[HEAD_BYTES..HEAD_BYTES + low_bytes];
    if low_bits_total % 8 != 0 && low[low_bytes - 1] >> (low_bits_total % 8) != 0 {
        return Err("bits set past a block's low bits".into());
    }
    let high = &p[HEAD_BYTES + low_bytes..(HEAD_BYTES + low_bytes + MAX_HIGH_BYTES).min(p.len())];
    let (mut i, mut bit) = (0usize, 0usize);
    while i < m {
        if bit / 8 >= high.len() {
            return Err("a block whose high bits hold fewer ones than its values".into());
        }
        if high[bit / 8] >> (bit % 8) & 1 != 0 {
            let value = u64::from(base) + (((bit - i) as u64) << l | bits_at(low, i * l as usize, l));
            let value = u32::try_from(value).map_err(|_| "a value past 32 bits")?;
            if i == 0 && value != base {
                return Err("a block whose first value is not its base".into());
            }
            if i > 0 && value < v[i - 1] {
                return Err("a decreasing value".into());
            }
            v[i] = value;
            i += 1;
        }
        bit += 1;
    }
    let high_bytes = bit.div_ceil(8);
    if u32::from(high[high_bytes - 1]) >> ((bit - 1) % 8 + 1) != 0 {
        return Err("bits set past a block's last value".into());
    }
    if l != low_bits(v[m - 1] - base) {
        return Err(format!("a block of {l} low bits, which its values don't give"));
    }
    Ok(HEAD_BYTES + low_bytes + high_bytes)
}

/// The block of the m values `v` (non-decreasing, 1 <= m <= BLOCK) into `out` (replaced).
pub(crate) fn encode_block(v: &[u32], out: &mut Vec<u8>) {
    let m = v.len();
    let base = v[0];
    let span = v[m - 1] - base;
    let l = low_bits(span);
    let low_bytes = (m * l as usize).div_ceil(8);
    let high_bits = (span >> l) as usize + m;
    out.clear();
    out.resize(HEAD_BYTES + low_bytes + high_bits.div_ceil(8), 0);
    out[..4].copy_from_slice(&base.to_le_bytes());
    out[4] = l as u8;
    for (i, &x) in v.iter().enumerate() {
        let d = x - base;
        for b in 0..l as usize {
            if d >> b & 1 != 0 {
                let at = i * l as usize + b;
                out[HEAD_BYTES + at / 8] |= 1 << (at % 8);
            }
        }
        let at = (d >> l) as usize + i;
        out[HEAD_BYTES + low_bytes + at / 8] |= 1 << (at % 8);
    }
}

/// Writes a sequence's blocks to a writer as they fill, one block buffered; the directory's
/// entries wait in `directory` until the caller takes them, and go after the blocks, then the
/// footer (`finish`).
pub(crate) struct Encoder {
    block: Vec<u32>,
    count: u32,
    last: u32,
    offset: u64,
    bytes: Vec<u8>,
    pub directory: Vec<u32>,
}

impl Default for Encoder {
    fn default() -> Self {
        Encoder { block: Vec::with_capacity(BLOCK), count: 0, last: 0, offset: 0, bytes: Vec::new(), directory: Vec::new() }
    }
}

fn invalid(msg: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("offset index: {msg}"))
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
        encode_block(&self.block, &mut self.bytes);
        self.directory.push(at);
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

    /// The bytes of the blocks written so far.
    pub fn bytes(&self) -> u64 {
        self.offset
    }

    pub fn footer(&self) -> [u8; FOOTER_BYTES] {
        let mut f = [0u8; FOOTER_BYTES];
        f[..4].copy_from_slice(&self.count.to_le_bytes());
        f[4..].copy_from_slice(&MAGIC);
        f
    }

}

/// A whole file of `values`.
pub(crate) fn encode(values: &[u32]) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut enc = Encoder::default();
    for &v in values {
        enc.add(&mut out, v)?;
    }
    enc.finish_blocks(&mut out)?;
    for d in &enc.directory {
        out.extend_from_slice(&d.to_le_bytes());
    }
    out.extend_from_slice(&enc.footer());
    Ok(out)
}

#[cfg(test)]
mod tests;
