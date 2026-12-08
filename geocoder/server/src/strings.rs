//! The string tiers as they sit on disk: FCC4, front-coded buckets cut by content
//! (builder/src/string_files.h writes them and documents the format). A string id within its tier
//! is its rank: its index among the tier's strings. [`Tier::get`] finds the bucket that holds a
//! rank through the first ranks and body offsets of every 16th bucket, summed from the bucket table
//! once at open, and a jump table into them per 2^8 ranks, then walks that bucket to the string. A
//! string the bucket stores whole (its first, or one sharing nothing with the string before) is
//! borrowed from the file; any other is rebuilt into a `String`.

use std::borrow::Cow;

use crate::FileBytes;

const MAGIC: &[u8; 4] = b"FCC4";
const FOOTER: usize = 16;
const ENTRY: usize = 4;
/// Buckets per superblock: the reader keeps the first rank and body offset of every SB-th bucket.
const SB: usize = 16;
/// Ranks per jump entry: 2^JUMP, about a superblock's worth.
const JUMP: u32 = 8;
/// A bucket of two strings or more spans at most this, so each of its strings fits.
const MAX_SPAN: usize = 512;
/// The bytes walk copies at a time: at most the 16 a tier's file holds past its body.
const CHUNK: usize = 16;

/// One tier's file, read in place.
pub struct Tier {
    file: FileBytes,
    strings: u32,
    /// Where the bucket table starts: the body's length.
    body: usize,
    /// Per superblock, the rank of its first bucket's first string and that bucket's offset in the
    /// body.
    rank_starts: Vec<u32>,
    coded_starts: Vec<u32>,
    /// Per 2^JUMP ranks, the superblock its first rank is in; the one after the last.
    jump: Vec<u32>,
}

fn u16_at(f: &[u8], at: usize) -> usize {
    u16::from_le_bytes([f[at], f[at + 1]]) as usize
}

fn u32_at(f: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([f[at], f[at + 1], f[at + 2], f[at + 3]])
}

#[inline]
fn varint(d: &[u8], at: &mut usize) -> Option<usize> {
    let mut v = 0usize;
    for s in [0, 7, 14] {
        let b = *d.get(*at)?;
        *at += 1;
        v |= ((b & 0x7F) as usize) << s;
        if b & 0x80 == 0 {
            // A zero last byte after a continuation byte is a non-minimal escape, which
            // string_files.h::get_varint refuses too.
            return (b != 0 || s == 0).then_some(v);
        }
    }
    None
}

/// A string's header (string_files.h): (lcp, slen), each its nibble or 15 plus the varint after.
#[inline]
fn header(d: &[u8], at: &mut usize) -> Option<(usize, usize)> {
    let h = *d.get(*at)?;
    *at += 1;
    let (mut lcp, mut slen) = ((h >> 4) as usize, (h & 15) as usize);
    if lcp == 15 {
        lcp += varint(d, at)?;
    }
    if slen == 15 {
        slen += varint(d, at)?;
    }
    Some((lcp, slen))
}

fn borrowed(b: &[u8]) -> Option<Cow<'_, str>> {
    std::str::from_utf8(b).ok().map(Cow::Borrowed)
}

impl Tier {
    /// Checks the footer and sums the bucket table: refuses a file whose table doesn't add up to
    /// its body and strings.
    pub fn open(file: FileBytes) -> Result<Tier, String> {
        let f = file.as_slice();
        if f.len() < FOOTER {
            return Err(format!("a file of {} bytes, shorter than its footer", f.len()));
        }
        let ft = &f[f.len() - FOOTER..];
        if &ft[12..16] != MAGIC {
            return Err("no FCC4 footer".into());
        }
        let buckets = u32_at(ft, 0) as u64;
        let strings = u32_at(ft, 4);
        let table = buckets * ENTRY as u64;
        if table > (f.len() - FOOTER) as u64 {
            return Err(format!("a table of {buckets} buckets past the file's start"));
        }
        let body = f.len() - FOOTER - table as usize;
        if body > u32::MAX as usize {
            return Err(format!("a body of {body} bytes"));
        }
        let n = (buckets as usize).div_ceil(SB);
        let (mut rank_starts, mut coded_starts) = (Vec::with_capacity(n), Vec::with_capacity(n));
        let jumps = (strings >> JUMP) as usize + 2;
        let mut jump = Vec::with_capacity(jumps);
        let (mut rank, mut coded) = (0u64, 0u64);
        for (k, sb) in f[body..body + table as usize].chunks(SB * ENTRY).enumerate() {
            // Each jump entry whose first rank is in a superblock before this one has its index.
            while (jump.len() as u64) << JUMP < rank && jump.len() < jumps {
                jump.push(k as u32 - 1);
            }
            rank_starts.push(rank as u32);
            coded_starts.push(coded as u32);
            // A superblock's sums, with no branch per bucket; an empty bucket is found after.
            let (mut r, mut c, mut empty) = (0u32, 0u32, false);
            for e in sb.chunks_exact(ENTRY) {
                let (count, size) = (u16_at(e, 0) as u32, u16_at(e, 2) as u32);
                empty |= (count == 0) | (size == 0);
                r += count;
                c += size;
            }
            if empty {
                let j = sb.chunks_exact(ENTRY).position(|e| u16_at(e, 0) == 0 || u16_at(e, 2) == 0).unwrap_or(0);
                return Err(format!("bucket {} is empty", k * SB + j));
            }
            rank += r as u64;
            coded += c as u64;
        }
        if rank != strings as u64 || coded != body as u64 {
            return Err(format!(
                "buckets of {rank} strings in {coded} bytes where the footer gives {strings} in a body of {body}"
            ));
        }
        // Entries past the last superblock's first rank: its index (the last of them, one past the
        // last rank, is the "one after" of the last entry the ranks reach).
        let last = rank_starts.len().saturating_sub(1) as u32;
        jump.resize(jumps, last);
        Ok(Tier { file, strings, body, rank_starts, coded_starts, jump })
    }

    /// Heap bytes retained by the offset and jump tables, separate from the mapped file.
    pub fn directory_bytes(&self) -> usize {
        (self.rank_starts.capacity() + self.coded_starts.capacity() + self.jump.capacity()) * size_of::<u32>()
    }

    /// The tier's strings: one past its last rank.
    pub fn len(&self) -> u32 {
        self.strings
    }

    pub fn is_empty(&self) -> bool {
        self.strings == 0
    }

    /// The string of rank `rank`; "" past the tier's strings, and for a bucket that doesn't decode
    /// or a string that isn't UTF-8.
    #[inline]
    pub fn get(&self, rank: u32) -> Cow<'_, str> {
        self.find(rank).unwrap_or(Cow::Borrowed(""))
    }

    fn find(&self, rank: u32) -> Option<Cow<'_, str>> {
        if rank >= self.strings {
            return None;
        }
        let f = self.file.as_slice();
        // The superblock is between the ones of the jump entries around rank.
        let i = (rank >> JUMP) as usize;
        let (lo, hi) = (self.jump[i] as usize, self.jump[i + 1] as usize);
        let s = lo + self.rank_starts[lo + 1..=hi].partition_point(|&r| r <= rank);
        let (mut first, mut coded) = (self.rank_starts[s] as usize, self.coded_starts[s] as usize);
        // The superblock's entries, read as one slice (open checked that they add up, so the
        // bucket that holds `rank` is among them).
        let e = self.body + s * SB * ENTRY;
        let entries = f.get(e..(e + SB * ENTRY).min(f.len() - FOOTER))?;
        let rank = rank as usize;
        let mut size = 0;
        for en in entries.chunks_exact(ENTRY) {
            let count = u16::from_le_bytes([en[0], en[1]]) as usize;
            size = u16::from_le_bytes([en[2], en[3]]) as usize;
            if rank < first + count {
                break;
            }
            first += count;
            coded += size;
        }
        walk(f, coded, size, rank.checked_sub(first)?)
    }
}

/// The k-th string of the bucket at f[b..b + size]. Each string after the first goes into buf, its
/// suffix copied CHUNK bytes at a time: a tier's file runs at least CHUNK bytes past any byte of
/// its body (its table and footer), and every string after a bucket's first ends within MAX_SPAN.
fn walk(f: &[u8], b: usize, size: usize, k: usize) -> Option<Cow<'_, str>> {
    let d = f.get(b..b + size)?;
    let mut at = 0;
    let (shared, len) = header(d, &mut at)?;
    if shared != 0 {
        return None;
    }
    if k == 0 {
        return borrowed(d.get(at..at + len)?);
    }
    if len + 1 >= MAX_SPAN || len > d.len() - at {
        return None;
    }
    let mut buf = [0u8; MAX_SPAN + CHUNK];
    copy(&mut buf, 0, f, b + at, len);
    at += len;
    let (mut cur, mut pos) = (len, len + 1);
    for i in 1..=k {
        let (lcp, sl) = header(d, &mut at)?;
        let l = lcp + sl;
        if lcp > cur || sl > d.len() - at || pos + l >= MAX_SPAN {
            return None;
        }
        if i == k {
            // A string that shares nothing is borrowed from the file.
            if lcp == 0 {
                return borrowed(&d[at..at + sl]);
            }
            copy(&mut buf, lcp, f, b + at, sl);
            return std::str::from_utf8(&buf[..l]).ok().map(|s| Cow::Owned(s.to_owned()));
        }
        copy(&mut buf, lcp, f, b + at, sl);
        at += sl;
        cur = l;
        pos += l + 1;
    }
    None
}

/// buf[to..to + n] = f[from..from + n], CHUNK bytes at a time (so up to CHUNK - 1 past both).
#[inline(always)]
fn copy(buf: &mut [u8; MAX_SPAN + CHUNK], to: usize, f: &[u8], from: usize, n: usize) {
    let mut i = 0;
    while i < n {
        buf[to + i..to + i + CHUNK].copy_from_slice(&f[from + i..from + i + CHUNK]);
        i += CHUNK;
    }
}

pub(crate) const MAX_STRING: usize = u16::MAX as usize - 4;

fn fnv1a(s: &[u8]) -> u64 {
    s.iter().fold(1469598103934665603u64, |h, &b| (h ^ b as u64).wrapping_mul(1099511628211))
}
fn put_header(out: &mut [u8; 7], lcp: usize, slen: usize) -> usize {
    out[0] = (lcp.min(15) << 4 | slen.min(15)) as u8;
    let mut n = 1;
    for len in [lcp, slen] {
        if len >= 15 {
            let mut v = len - 15;
            while v >= 0x80 {
                out[n] = v as u8 | 0x80;
                n += 1;
                v >>= 7;
            }
            out[n] = v as u8;
            n += 1;
        }
    }
    n
}

/// Appends complete FCC4 buckets to the body and their entries to a separate writer.
#[derive(Default)]
pub(crate) struct Encoder {
    prev: Vec<u8>,
    span: usize,
    count: u16,
    size: u16,
    buckets: u32,
    raw: u32,
    strings: u32,
}

impl Encoder {
    pub(crate) fn previous(&self) -> Option<&[u8]> {
        (self.strings > 0).then_some(&self.prev)
    }

    fn flush(&mut self, table: &mut impl std::io::Write) -> std::io::Result<()> {
        if self.count > 0 {
            table.write_all(&self.count.to_le_bytes())?;
            table.write_all(&self.size.to_le_bytes())?;
            self.buckets += 1;
            self.span = 0;
            self.size = 0;
            self.count = 0;
        }
        Ok(())
    }

    pub(crate) fn add(&mut self, name: &[u8], body: &mut impl std::io::Write, table: &mut impl std::io::Write) -> std::io::Result<()> {
        use std::io::{Error, ErrorKind};
        if name.len() > MAX_STRING || name.contains(&0) {
            return Err(Error::new(ErrorKind::InvalidData, "invalid FCC4 string"));
        }
        self.raw = self.raw.checked_add(name.len() as u32 + 1).ok_or_else(|| Error::new(ErrorKind::InvalidData, "FCC4 pool exceeds 4 GiB"))?;
        if self.span + name.len() + 1 > MAX_SPAN || (self.span >= 128 && (fnv1a(name) >> 32) % 8 == 0) {
            self.flush(table)?;
        }
        let lcp = if self.count == 0 { 0 } else { self.prev.iter().zip(name).take_while(|(a,b)| a == b).count() };
        let mut header = [0; 7];
        let n = put_header(&mut header, lcp, name.len() - lcp);
        body.write_all(&header[..n])?;
        body.write_all(&name[lcp..])?;
        self.size += (n + name.len() - lcp) as u16;
        self.span += name.len() + 1;
        self.count += 1;
        self.strings += 1;
        self.prev.clear();
        self.prev.reserve_exact(name.len());
        self.prev.extend_from_slice(name);
        Ok(())
    }

    pub(crate) fn finish(mut self, table: &mut impl std::io::Write) -> std::io::Result<()> {
        self.flush(table)?;
        for v in [self.buckets, self.strings, self.raw] { table.write_all(&v.to_le_bytes())?; }
        table.write_all(MAGIC)
    }
}

/// Reads the pool as bytes. Place names can contain any non-NUL byte.
pub(crate) fn sorted_pool(f: &[u8]) -> Option<Vec<Vec<u8>>> {
    let footer = f.get(f.len().checked_sub(FOOTER)?..)?;
    if &footer[12..] != MAGIC { return None; }
    let table = f.len().checked_sub(FOOTER)?.checked_sub((u32_at(footer, 0) as usize).checked_mul(ENTRY)?)?;
    let mut names: Vec<Vec<u8>> = Vec::new();
    let mut pos = 0usize;
    let mut check = Encoder::default();
    let mut body = &f[..table];
    let mut entries = &f[table..];
    for entry in f[table..f.len()-FOOTER].chunks_exact(ENTRY) {
        let size = u16_at(entry, 2);
        let bucket = f.get(pos..pos.checked_add(size)?)?;
        let mut at = 0;
        for i in 0..u16_at(entry, 0) {
            let (prefix, suffix) = header(bucket, &mut at)?;
            if (i == 0 && prefix != 0) || prefix + suffix > MAX_STRING { return None; }
            let prev = names.last().map_or(&[][..], Vec::as_slice);
            let mut name = prev.get(..prefix)?.to_vec();
            name.extend_from_slice(bucket.get(at..at + suffix)?);
            if !names.is_empty() && prev >= name.as_slice() { return None; }
            check.add(&name, &mut Compare(&mut body), &mut Compare(&mut entries)).ok()?;
            at += suffix;
            names.push(name);
        }
        if at != size { return None; }
        pos += size;
    }
    check.finish(&mut Compare(&mut entries)).ok()?;
    (body.is_empty() && entries.is_empty()).then_some(names)
}

struct Compare<'a, 'b>(&'a mut &'b [u8]);
impl std::io::Write for Compare<'_, '_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        *self.0 = self.0.strip_prefix(bytes).ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "noncanonical FCC4 pool"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

/// A pool's FCC4 file for fixtures.
#[cfg(any(test, feature = "fixtures"))]
pub fn encode(pool: &[u8]) -> Vec<u8> {
    assert!(pool.is_empty() || pool.last() == Some(&0));
    let mut enc = Encoder::default();
    let (mut body, mut table) = (Vec::new(), Vec::new());
    for string in pool.split_inclusive(|&b| b == 0) {
        enc.add(&string[..string.len()-1], &mut body, &mut table).unwrap();
    }
    enc.finish(&mut table).unwrap();
    body.extend_from_slice(&table);
    body
}

/// The strings of a pool (its NULs): the rank the next string put on its end takes (fixtures).
#[cfg(any(test, feature = "fixtures"))]
pub fn count_of(pool: &[u8]) -> u32 {
    pool.iter().filter(|&&b| b == 0).count() as u32
}

#[cfg(any(test, feature = "fixtures"))]
impl Tier {
    /// A pool's tier, encoded in memory (fixtures).
    pub fn of_pool(pool: &[u8]) -> Tier {
        Tier::open(FileBytes::Owned(encode(pool))).expect("an encoded pool opens")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool_of(strings: &[&[u8]]) -> Vec<u8> {
        strings.iter().flat_map(|s| s.iter().copied().chain([0])).collect()
    }

    fn hex(h: &str) -> Vec<u8> {
        (0..h.len()).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap()).collect()
    }

    /// builder/tests/test_string_files.cpp's small pool, its strings and the bytes the format gives
    /// it.
    fn small_pool() -> (Vec<Vec<u8>>, Vec<u8>) {
        let mut strings: Vec<Vec<u8>> = vec![Vec::new()];
        strings.extend((0..32).map(|i| format!("name {i:02}").into_bytes()));
        strings.extend([b"Berlin".to_vec(), b"Paris".to_vec(), vec![b'x'; 520], b"b".to_vec()]);
        let mut file = hex(concat!(
            "00076e616d6520303061316132613361346135613661376138613952313061316132613361346135",
            "076e616d652031366137613861395232306131613261336134613561366137613861395233306131",
            "064265726c696e055061726973",
            "0ff903"
        ));
        file.extend([b'x'; 520]);
        file.extend(hex("0162110028001200350001000b020100020004000000250000001903000046434334"));
        (strings, file)
    }

    /// A string as the reader gives it: "" for invalid UTF-8.
    fn text(s: &[u8]) -> &str {
        std::str::from_utf8(s).unwrap_or("")
    }

    #[test]
    fn reads_the_small_pool_the_builder_writes() {
        let (strings, file) = small_pool();
        let pool = pool_of(&strings.iter().map(|s| s.as_slice()).collect::<Vec<_>>());
        assert_eq!(encode(&pool), file);
        let t = Tier::open(FileBytes::Owned(file)).unwrap();
        assert_eq!(t.len(), 37);
        assert_eq!(t.directory_bytes(), 4 * size_of::<u32>());
        for (rank, s) in strings.iter().enumerate() {
            assert_eq!(t.get(rank as u32), text(s), "rank {rank}");
        }
        assert_eq!(t.get(1), "name 00");
        assert_eq!(t.get(17), "name 16");
        assert!(matches!(t.get(17), Cow::Borrowed(_)), "a bucket's first string is borrowed");
        assert!(matches!(t.get(18), Cow::Owned(_)), "a front-coded string is built");
        assert_eq!(t.get(36), "b");
    }

    #[test]
    fn an_id_past_the_tiers_strings_reads_as_empty() {
        let (_, file) = small_pool();
        let t = Tier::open(FileBytes::Owned(file)).unwrap();
        for rank in [37, 38, 255, 256, 257, u32::MAX - 1, u32::MAX] {
            assert_eq!(t.get(rank), "", "rank {rank}");
        }
    }

    #[test]
    fn every_rank_reads_its_string() {
        // Random pools of names sharing prefixes, empty strings, UTF-8 and invalid bytes, long
        // strings alone in their buckets (in one round every string: a superblock of 16 ranks, so
        // a jump entry spans many), sorted or not: every rank reads its string, and the ranks past
        // the last read "".
        let mut x = 0x2545F4914F6CDD1Du64;
        let mut rng = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..40 {
            let n = if round < 3 { round } else if round == 3 { 1500 } else { 1 + rng() as usize % 3000 };
            let mut strings: Vec<Vec<u8>> = Vec::new();
            let mut stem = b"Rue".to_vec();
            for _ in 0..n {
                let r = if round == 3 { 6 } else { rng() % 100 };
                let s = if r < 5 {
                    Vec::new()
                } else if r < 7 {
                    vec![b'a' + (rng() % 26) as u8; if r == 5 { 65531 - rng() as usize % 3 } else { 400 + rng() as usize % 700 }]
                } else {
                    if rng() % 8 == 0 {
                        stem = format!("{}{}", (b'A' + (rng() % 26) as u8) as char, rng() % 1000).into_bytes();
                    }
                    let mut s = stem.clone();
                    s.extend(format!(" {}", rng() % if r < 50 { 10 } else { 100000 }).bytes());
                    match rng() % 32 {
                        0 => s.extend("é".bytes()),
                        1 => s.push(0xFF),
                        _ => {}
                    }
                    s
                };
                strings.push(s);
            }
            if round % 3 == 1 {
                strings.sort();
            }
            let t = Tier::of_pool(&pool_of(&strings.iter().map(|s| s.as_slice()).collect::<Vec<_>>()));
            assert_eq!(t.len() as usize, n);
            let mut wrong = 0;
            for (rank, s) in strings.iter().enumerate() {
                wrong += (t.get(rank as u32) != text(s)) as usize;
            }
            for rank in n..n + 300 {
                wrong += (t.get(rank as u32) != "") as usize;
            }
            assert_eq!(wrong, 0, "round {round}: {wrong} ranks of {n} read wrong");
        }
    }

    #[test]
    fn refuses_files_whose_table_does_not_add_up() {
        let open = |f: Vec<u8>| Tier::open(FileBytes::Owned(f)).err().unwrap_or_default();
        let good = encode(&pool_of(&[b"ab", b"abc"]));
        assert_eq!(good, hex("02616221630200050001000000020000000700000046434334"));
        assert_eq!(open(good.clone()), "");
        assert_eq!(open(good[..15].to_vec()), "a file of 15 bytes, shorter than its footer");
        let mut magic = good.clone();
        *magic.last_mut().unwrap() = b'3';
        assert_eq!(open(magic), "no FCC4 footer");
        let at = good.len() - FOOTER;
        let with = |k: usize, v: u32| {
            let mut f = good.clone();
            f[k..k + 4].copy_from_slice(&v.to_le_bytes());
            f
        };
        assert_eq!(open(with(at, 9)), "a table of 9 buckets past the file's start");
        assert_eq!(open(with(at + 4, 8)), "buckets of 2 strings in 5 bytes where the footer gives 8 in a body of 5");
        let mut empty = good.clone();
        empty[5..7].copy_from_slice(&[0, 0]);
        assert_eq!(open(empty), "bucket 0 is empty");
        let mut no_size = good.clone();
        no_size[7..9].copy_from_slice(&[0, 0]);
        assert_eq!(open(no_size), "bucket 0 is empty");
        // An empty bucket past the first superblock: 18 strings longer than MAX_SPAN, each alone
        // in its bucket, the last one's count or size 0.
        let long: Vec<Vec<u8>> = (0..18u8).map(|i| vec![b'a' + i; 600]).collect();
        let late = encode(&pool_of(&long.iter().map(|s| s.as_slice()).collect::<Vec<_>>()));
        assert_eq!(u32_at(&late, late.len() - FOOTER), 18, "18 buckets");
        let e = late.len() - FOOTER - ENTRY;
        for k in [e, e + 2] {
            let mut f = late.clone();
            f[k..k + 2].copy_from_slice(&[0, 0]);
            assert_eq!(open(f), "bucket 17 is empty");
        }
        let mut longer = good.clone();
        longer.insert(0, 1);
        assert_eq!(open(longer), "buckets of 2 strings in 5 bytes where the footer gives 2 in a body of 6");
        // An empty pool is its footer alone.
        let none = encode(b"");
        assert_eq!(none, hex("00000000000000000000000046434334"));
        let t = Tier::open(FileBytes::Owned(none)).unwrap();
        assert_eq!((t.len(), t.get(0)), (0, Cow::Borrowed("")));
    }

    /// A file of one bucket of `count` strings, its bytes as given.
    fn one_bucket(bucket: &[u8], count: u16, raw: u32) -> Tier {
        let mut f = bucket.to_vec();
        f.extend_from_slice(&count.to_le_bytes());
        f.extend_from_slice(&(bucket.len() as u16).to_le_bytes());
        f.extend_from_slice(&1u32.to_le_bytes());
        f.extend_from_slice(&(count as u32).to_le_bytes());
        f.extend_from_slice(&raw.to_le_bytes());
        f.extend_from_slice(MAGIC);
        Tier::open(FileBytes::Owned(f)).unwrap()
    }

    #[test]
    fn a_bucket_that_does_not_decode_reads_as_empty() {
        // The table adds up, but the bucket's bytes don't: an escape past its end, a suffix past
        // it, and an lcp past the string before. The bucket's first string reads; every rank past
        // it, which the walk reaches only through the bad bytes, reads as "".
        for (bucket, first) in [(&[0x02, b'a', b'b', 0xF0][..], "ab"), (&[0x01, b'a', 0x00, 0x05], "a"), (&[0x01, b'a', 0x30, 0x00], "a")] {
            let t = one_bucket(bucket, 3, 6);
            assert_eq!(t.get(0), first);
            for rank in 1..4 {
                assert_eq!(t.get(rank), "", "bucket {bucket:02x?}, rank {rank}");
            }
        }
    }

    #[test]
    fn a_non_minimal_escape_reads_as_empty() {
        // Each escape written minimally reads; the same bucket with the escape padded by a
        // continuation byte (0x80 0x00 for 0) reads as "" past its first string, as the C++
        // reader refuses it. Slen: "a", then 15 c's. Lcp: 16 a's, then 15 of them and "b".
        let c15 = [b'c'; 15];
        let a16 = [b'a'; 16];
        let lcp_string = format!("{}b", "a".repeat(15));
        for (minimal, padded, raw, first, second) in [
            (
                [&[0x01, b'a', 0x0F, 0x00][..], &c15].concat(),
                [&[0x01, b'a', 0x0F, 0x80, 0x00][..], &c15].concat(),
                16,
                "a",
                std::str::from_utf8(&c15).unwrap(),
            ),
            (
                [&[0x0F, 0x01][..], &a16, &[0xF1, 0x00, b'b']].concat(),
                [&[0x0F, 0x01][..], &a16, &[0xF1, 0x80, 0x00, b'b']].concat(),
                32,
                std::str::from_utf8(&a16).unwrap(),
                lcp_string.as_str(),
            ),
        ] {
            let t = one_bucket(&minimal, 2, raw);
            assert_eq!((t.get(0), t.get(1)), (Cow::Borrowed(first), Cow::Borrowed(second)), "minimal {minimal:02x?}");
            let t = one_bucket(&padded, 2, raw);
            assert_eq!((t.get(0), t.get(1)), (Cow::Borrowed(first), Cow::Borrowed("")), "padded {padded:02x?}");
        }
    }

    #[test]
    fn builds_each_string_on_the_one_before_and_borrows_one_that_shares_nothing() {
        // One bucket of strings each one byte longer than the string before and sharing all of it,
        // so each is built on the one before: the prefixes of the first 30 letters drawn that the
        // encoder cuts nowhere in.
        let buckets = |f: &[u8]| u32_at(f, f.len() - FOOTER);
        let mut x = 0x9E3779B97F4A7C15u64;
        let word = (0..1000)
            .map(|_| {
                (0..30)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        b'a' + (x % 26) as u8
                    })
                    .collect::<Vec<u8>>()
            })
            .find(|word| buckets(&encode(&pool_of(&(1..=30).map(|n| &word[..n]).collect::<Vec<_>>()))) == 1)
            .expect("a word of one bucket");
        let t = Tier::of_pool(&pool_of(&(1..=30).map(|n| &word[..n]).collect::<Vec<_>>()));
        assert_eq!(buckets(t.file.as_slice()), 1, "one bucket");
        for n in 1..=30 {
            assert_eq!(t.get(n as u32 - 1), text(&word[..n]), "rank {}", n - 1);
        }
        assert!(matches!(t.get(29), Cow::Owned(_)));
        // A string sharing nothing with the string before is borrowed from the file.
        let t = Tier::of_pool(&pool_of(&[b"ab", b"abc", b"xyz", b"xyzw"]));
        assert_eq!(buckets(t.file.as_slice()), 1, "one bucket");
        assert!(matches!(t.get(2), Cow::Borrowed("xyz")));
        assert!(matches!(t.get(3), Cow::Owned(ref s) if s == "xyzw"));
    }

    #[test]
    fn a_bucket_of_two_strings_past_its_span_reads_as_empty_past_the_first() {
        // Two buckets the encoder would have cut: "a", then a string sharing nothing that ends
        // past MAX_SPAN; and a first string of 600 bytes, longer than walk's buffer, then "c".
        // Only the first string reads: the second reads as "".
        let long = [b'b'; 600];
        for (bucket, first) in [
            ([&[0x01, b'a', 0x0F, 0xC9, 0x04][..], &long].concat(), "a"),
            ([&[0x0F, 0xC9, 0x04][..], &long, &[0x01, b'c']].concat(), std::str::from_utf8(&long).unwrap()),
        ] {
            let t = one_bucket(&bucket, 2, 603);
            assert_eq!(t.get(0), first);
            assert_eq!(t.get(1), "", "first {} bytes", first.len());
        }
    }
}
