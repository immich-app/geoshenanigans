//! The postcode grid as the builder writes it (builder/src/postcode_grid.h, which lays the format
//! out; builder/src/postcode_grid_build.h says what each cell holds): postcode_grid.bin, in the
//! countries it covers the postcode of each S2 cell at the grid's level, as runs of cells in cell
//! order, in blocks of BLOCK_ROWS rows with a table of each block's first cell, and a footer. A
//! cell's postcode is its run's: the last row whose cell is at or before it, none before the first
//! row or in a row of no postcode.
//!
//! A block's entries come as text or, where each is a five-digit code of one country but for the
//! one of no postcode, as numbers (postcode_grid.h's MODE_NUMERIC), so the reader gives a code
//! inline (Code), not borrowed from the file.
//!
//! The reader checks the footer and the table's size at open, and reads a block without trusting
//! it: a malformed block reads as no postcode or a wrong one, never a panic, and a query reads no
//! more than the bytes a block of its rows can have. A block that ends past the blocks or before
//! it starts, is longer than its rows can take, is of neither mode, names a code longer than
//! CODE_BYTES or a number past NUMERIC_MAX, or gives a parameter past RICE_K_MAX reads as none.

use crate::FileBytes;

pub const FILE: &str = "postcode_grid.bin";
const MAGIC: &[u8; 4] = b"PGR2";
pub const BLOCK_ROWS: usize = 128;
const ENTRY_BYTES: usize = 12;
const FOOTER_BYTES: usize = 12;
/// The longest code, and the finest level a grid can be at.
pub const CODE_BYTES: usize = 14;
pub const MAX_LEVEL: u64 = 20;
/// A Rice code's zero bits before its escape, the parameters a block may give, and the most bytes
/// of a varint.
const RICE_ESCAPE: u32 = 12;
const RICE_K_MAX: u32 = 63;
const VARINT_MAX_BYTES: usize = 10;
/// A block's modes of its entries, and a numeric code's digits, the bits of its number and the
/// largest number.
const MODE_TEXT: u8 = 0;
const MODE_NUMERIC: u8 = 1;
const NUMERIC_DIGITS: usize = 5;
const NUMERIC_CODE_BITS: u32 = 17;
const NUMERIC_MAX: u64 = 99_999;

/// The most bytes a block of `rows` rows (1 to BLOCK_ROWS) can have, postcode_grid.h's
/// max_block_bytes: a mode, a count, an entry of a country, CODE_BYTES and a 0 a row, a parameter,
/// and an index and an escaped step a row.
fn max_block_bytes(rows: usize) -> usize {
    1 + VARINT_MAX_BYTES + rows * (3 + CODE_BYTES) + 1 + (rows * (64 + RICE_ESCAPE as usize + 64)).div_ceil(8)
}

/// A postcode's code, inline: at most CODE_BYTES bytes of printable ASCII.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Code {
    bytes: [u8; CODE_BYTES],
    len: u8,
}

impl Code {
    /// The code of a block's entry.
    fn of(entry: EntryCode<'_>) -> Code {
        let mut c = Code { bytes: [0; CODE_BYTES], len: 0 };
        match entry {
            EntryCode::Text(t) => {
                c.bytes[..t.len()].copy_from_slice(t.as_bytes());
                c.len = t.len() as u8;
            }
            EntryCode::Number(mut v) => {
                for b in c.bytes[..NUMERIC_DIGITS].iter_mut().rev() {
                    *b = b'0' + (v % 10) as u8;
                    v /= 10;
                }
                c.len = NUMERIC_DIGITS as u8;
            }
        }
        c
    }

    pub fn as_str(&self) -> &str {
        // Text entries are checked as UTF-8, numbers are digits.
        std::str::from_utf8(&self.bytes[..self.len as usize]).unwrap_or_default()
    }
}

impl std::ops::Deref for Code {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl std::fmt::Debug for Code {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.as_str(), f)
    }
}

/// A block's entry's code as it sits: text in the block (at most CODE_BYTES bytes), or a numeric
/// code's number (at most NUMERIC_MAX).
#[derive(Clone, Copy)]
enum EntryCode<'a> {
    Text(&'a str),
    Number(u32),
}

impl EntryCode<'_> {
    fn is_empty(&self) -> bool {
        matches!(self, EntryCode::Text(""))
    }
}

/// A run as the patch tools diff it (postcode_grid.h's LogicalRow): its first cell, its country
/// (two upper-case letters, 0 for none) and its code (empty for none).
#[derive(Clone, Debug, PartialEq)]
pub struct LogicalRow {
    pub cell: u64,
    pub country_code: u16,
    pub code: String,
}

#[inline(always)]
fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline(always)]
fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// The bits a cell id's position at `level` starts past.
fn cell_shift(level: u64) -> u64 {
    2 * (30 - level) + 1
}

/// The fewest bits that hold an index below n.
fn index_bits(n: usize) -> u32 {
    if n <= 1 { 0 } else { 64 - ((n - 1) as u64).leading_zeros() }
}

/// Bits LSB first from a block's bytes; None once a read passes the end.
struct Bits<'a> {
    b: &'a [u8],
    bit: u64,
}

impl Bits<'_> {
    fn get(&mut self, w: u32) -> Option<u64> {
        let mut v = 0u64;
        for i in 0..w {
            let byte = *self.b.get((self.bit / 8) as usize)?;
            v |= ((byte >> (self.bit % 8)) as u64 & 1) << i;
            self.bit += 1;
        }
        Some(v)
    }

    fn rice(&mut self, k: u32) -> Option<u64> {
        let mut q = 0u64;
        while self.get(1)? == 0 {
            q += 1;
            if q == RICE_ESCAPE as u64 {
                return self.get(64);
            }
        }
        let low = self.get(k)?;
        Some(q.checked_shl(k).unwrap_or(0) | low)
    }
}

/// A block's entries as they sit: (country, code) each.
struct Entries<'a> {
    list: [(u16, EntryCode<'a>); BLOCK_ROWS],
    n: usize,
}

/// The file in place.
pub struct PostcodeGrid {
    file: FileBytes,
    rows: u32,
    level: u64,
    table_at: usize,
}

impl PostcodeGrid {
    /// The file of a dir, mapped; an error for one no builder writes (a bad footer, a level past
    /// the grid's, a table past the file), which a block's bytes are not checked for.
    pub fn open(file: FileBytes) -> Result<PostcodeGrid, String> {
        let b = file.as_slice();
        if b.len() < FOOTER_BYTES || &b[b.len() - 4..] != MAGIC {
            return Err(format!("{FILE} has no PGR2 footer"));
        }
        let f = &b[b.len() - FOOTER_BYTES..];
        let rows = u32_at(f, 0);
        let level = f[4] as u64;
        if f[5..8] != [0, 0, 0] || rows == u32::MAX || (rows > 0 && level > MAX_LEVEL) || (rows == 0 && level != 0) {
            return Err(format!("{FILE}'s footer is not one the builder writes"));
        }
        let blocks = (rows as usize).div_ceil(BLOCK_ROWS);
        let table_at = (b.len() - FOOTER_BYTES)
            .checked_sub(blocks * ENTRY_BYTES)
            .ok_or_else(|| format!("{FILE} is shorter than its block table"))?;
        Ok(PostcodeGrid { file, rows, level, table_at })
    }

    /// The runs: rows below this.
    pub fn rows(&self) -> u32 {
        self.rows
    }

    /// The level of the grid's cells (0 for a grid of no rows).
    pub fn level(&self) -> u64 {
        self.level
    }

    /// The blocks: rows below BLOCK_ROWS times this.
    pub fn blocks(&self) -> u32 {
        self.rows.div_ceil(BLOCK_ROWS as u32)
    }

    /// Block b's first cell and its bytes: None for a block that ends past the blocks or before
    /// it starts, or has more bytes than its rows can take.
    fn block(&self, b: u32) -> Option<(u64, &[u8])> {
        if b >= self.blocks() {
            return None;
        }
        let f = self.file.as_slice();
        let at = self.table_at + b as usize * ENTRY_BYTES;
        let start = u32_at(f, at + 8) as usize;
        let end = if b + 1 < self.blocks() { u32_at(f, at + ENTRY_BYTES + 8) as usize } else { self.table_at };
        let rows = (self.rows as usize - b as usize * BLOCK_ROWS).min(BLOCK_ROWS);
        if start > end || end > self.table_at || end - start > max_block_bytes(rows) {
            return None;
        }
        Some((u64_at(f, at), &f[start..end]))
    }

    /// Block b's entries, its parameter and its bits: None for a block of neither mode, or whose
    /// entries run past it or are more than its rows.
    fn parse(bytes: &[u8], rows: usize) -> Option<(Entries<'_>, u32, Bits<'_>)> {
        fn varint(bytes: &[u8], at: &mut usize) -> Option<u64> {
            let (mut n, mut shift) = (0u64, 0u32);
            loop {
                let c = *bytes.get(*at)?;
                *at += 1;
                n |= ((c & 0x7F) as u64).checked_shl(shift)?;
                if c & 0x80 == 0 {
                    return Some(n);
                }
                shift += 7;
            }
        }
        let mut entries = Entries { list: [(0, EntryCode::Text("")); BLOCK_ROWS], n: 0 };
        let mut at = 1usize;
        match *bytes.first()? {
            MODE_TEXT => {
                let n = varint(bytes, &mut at)?;
                if n == 0 || n as usize > rows {
                    return None;
                }
                entries.n = n as usize;
                for e in entries.list.iter_mut().take(entries.n) {
                    let country = u16::from_le_bytes(bytes.get(at..at + 2)?.try_into().ok()?);
                    at += 2;
                    let len = bytes.get(at..)?.iter().take(CODE_BYTES + 1).position(|&c| c == 0)?;
                    let code = std::str::from_utf8(&bytes[at..at + len]).ok()?;
                    at += len + 1;
                    *e = (country, EntryCode::Text(code));
                }
            }
            MODE_NUMERIC => {
                let empty = *bytes.get(at)? as usize;
                let country = u16::from_le_bytes(bytes.get(at + 1..at + 3)?.try_into().ok()?);
                at += 3;
                let codes = varint(bytes, &mut at)?;
                if empty > 1 || codes == 0 || codes > (rows - empty) as u64 {
                    return None;
                }
                let kc = *bytes.get(at)? as u32;
                if kc > RICE_K_MAX {
                    return None;
                }
                let mut bits = Bits { b: bytes.get(at + 1..)?, bit: 0 };
                entries.n = empty + codes as usize;
                let mut number = bits.get(NUMERIC_CODE_BITS)?;
                for i in 0..codes as usize {
                    if i > 0 {
                        number = number.checked_add(bits.rice(kc)?)?.checked_add(1)?;
                    }
                    if number > NUMERIC_MAX {
                        return None;
                    }
                    entries.list[empty + i] = (country, EntryCode::Number(number as u32));
                }
                at += 1 + bits.bit.div_ceil(8) as usize;
            }
            _ => return None,
        }
        let k = *bytes.get(at)? as u32;
        if k > RICE_K_MAX {
            return None;
        }
        Some((entries, k, Bits { b: &bytes[at + 1..], bit: 0 }))
    }

    /// Calls `f` with each row of block b in turn and its entry, until it returns false or the
    /// block ends; false where the block reads as malformed before that.
    fn walk<'a>(&'a self, b: u32, mut f: impl FnMut(u64, (u16, EntryCode<'a>)) -> bool) -> bool {
        let Some((first, bytes)) = self.block(b) else { return false };
        let rows = (self.rows as usize - b as usize * BLOCK_ROWS).min(BLOCK_ROWS);
        let Some((entries, k, mut bits)) = Self::parse(bytes, rows) else { return false };
        let (entry_bits, rank_bits) = (index_bits(entries.n), index_bits(entries.n - 1));
        let Some(mut index) = bits.get(entry_bits).map(|i| i as usize).filter(|&i| i < entries.n) else { return false };
        let mut cell = first;
        let shift = cell_shift(self.level);
        for i in 0..rows {
            if !f(cell, entries.list[index]) {
                return true;
            }
            if i + 1 == rows {
                break;
            }
            let (Some(step), Some(rank)) = (bits.rice(k), bits.get(rank_bits)) else { return false };
            let rank = rank as usize;
            if rank + 1 >= entries.n {
                return false;
            }
            index = if rank < index { rank } else { rank + 1 };
            let Some(next) = step.checked_add(1).and_then(|s| s.checked_mul(1u64 << shift)).and_then(|d| cell.checked_add(d)) else {
                return false;
            };
            cell = next;
        }
        true
    }

    /// The postcode of `cell`, an S2 cell id at the grid's level: its run's country and code, None
    /// in a run of no postcode or before the first, and in a block that reads as malformed before
    /// the row after the cell's.
    pub fn postcode_at(&self, cell: u64) -> Option<([u8; 2], Code)> {
        let blocks = self.blocks();
        if blocks == 0 {
            return None;
        }
        let f = self.file.as_slice();
        let first_of = |b: u32| u64_at(f, self.table_at + b as usize * ENTRY_BYTES);
        // The last block whose first cell is at or before the cell.
        let (mut lo, mut hi) = (0u32, blocks);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if first_of(mid) <= cell { lo = mid + 1 } else { hi = mid }
        }
        let b = lo.checked_sub(1)?;
        let mut found = None;
        // A block that reads as malformed before the walk passes the cell gives no run of it.
        let read = self.walk(b, |c, entry| {
            if c > cell {
                return false;
            }
            found = Some(entry);
            true
        });
        let (country, code) = found.filter(|_| read)?;
        (country != 0 && !code.is_empty()).then(|| (country.to_be_bytes(), Code::of(code)))
    }

    /// Calls `f` with each row in order, a block read whole; false where a block reads as
    /// malformed (its rows before that given).
    pub fn for_rows(&self, mut f: impl FnMut(LogicalRow)) -> bool {
        (0..self.blocks()).all(|b| {
            self.walk(b, |cell, (country, code)| {
                f(LogicalRow { cell, country_code: country, code: Code::of(code).as_str().to_string() });
                true
            })
        })
    }
}

/// The file the builder's encoder writes for `rows` (postcode_grid.h), for the fixtures.
#[cfg(any(test, feature = "fixtures"))]
pub fn encode(rows: &[LogicalRow]) -> Vec<u8> {
    fn rice_bits(z: u64, k: u32) -> u64 {
        if (z >> k) < RICE_ESCAPE as u64 { (z >> k) + 1 + k as u64 } else { RICE_ESCAPE as u64 + 64 }
    }
    struct Out {
        b: Vec<u8>,
        bit: u64,
    }
    impl Out {
        fn put(&mut self, v: u64, w: u32) {
            for i in 0..w {
                if self.bit / 8 >= self.b.len() as u64 {
                    self.b.push(0);
                }
                self.b[(self.bit / 8) as usize] |= ((v >> i & 1) as u8) << (self.bit % 8);
                self.bit += 1;
            }
        }
    }
    let level = rows.first().map_or(0, |r| 30 - r.cell.trailing_zeros() as u64 / 2);
    let shift = cell_shift(level);
    let (mut out, mut table) = (Vec::new(), Vec::new());
    for block in rows.chunks(BLOCK_ROWS) {
        table.extend_from_slice(&block[0].cell.to_le_bytes());
        table.extend_from_slice(&(out.len() as u32).to_le_bytes());
        let mut entries: Vec<(u16, &str)> = block.iter().map(|r| (r.country_code, r.code.as_str())).collect();
        entries.sort();
        entries.dedup();
        let varint = |out: &mut Vec<u8>, mut n: u64| {
            while n >= 0x80 {
                out.push(n as u8 | 0x80);
                n >>= 7;
            }
            out.push(n as u8);
        };
        let best_k = |z: &[u64]| (0..=63u32).min_by_key(|&k| (z.iter().map(|&z| rice_bits(z, k)).sum::<u64>(), k)).filter(|_| !z.is_empty()).unwrap_or(0);
        let rice = |bits: &mut Out, z: u64, k: u32| {
            let q = z >> k;
            if q >= RICE_ESCAPE as u64 {
                bits.put(0, RICE_ESCAPE);
                bits.put(z, 64);
            } else {
                bits.put(0, q as u32);
                bits.put(1, 1);
                bits.put(z, k);
            }
        };
        // postcode_grid.h's numeric_applies.
        let empty = usize::from(entries[0] == (0, ""));
        let codes = &entries[empty..];
        let numeric = !codes.is_empty()
            && codes[0].0 != 0
            && codes.iter().all(|&(c, code)| c == codes[0].0 && code.len() == NUMERIC_DIGITS && code.bytes().all(|b| b.is_ascii_digit()));
        if numeric {
            out.extend_from_slice(&[MODE_NUMERIC, empty as u8]);
            out.extend_from_slice(&codes[0].0.to_le_bytes());
            varint(&mut out, codes.len() as u64);
            let numbers: Vec<u64> = codes.iter().map(|(_, code)| code.parse().unwrap()).collect();
            let gaps: Vec<u64> = numbers.windows(2).map(|w| w[1] - w[0] - 1).collect();
            let kc = best_k(&gaps);
            out.push(kc as u8);
            let mut bits = Out { b: Vec::new(), bit: 0 };
            bits.put(numbers[0], NUMERIC_CODE_BITS);
            for &gap in &gaps {
                rice(&mut bits, gap, kc);
            }
            out.extend_from_slice(&bits.b);
        } else {
            out.push(MODE_TEXT);
            varint(&mut out, entries.len() as u64);
            for (country, code) in &entries {
                out.extend_from_slice(&country.to_le_bytes());
                out.extend_from_slice(code.as_bytes());
                out.push(0);
            }
        }
        let steps: Vec<u64> = block.windows(2).map(|w| ((w[1].cell - w[0].cell) >> shift) - 1).collect();
        let k = best_k(&steps);
        out.push(k as u8);
        let index = |r: &LogicalRow| entries.binary_search(&(r.country_code, r.code.as_str())).unwrap();
        let mut bits = Out { b: Vec::new(), bit: 0 };
        bits.put(index(&block[0]) as u64, index_bits(entries.len()));
        for (i, step) in steps.iter().enumerate() {
            rice(&mut bits, *step, k);
            let (prev, at) = (index(&block[i]), index(&block[i + 1]));
            bits.put(if at < prev { at } else { at - 1 } as u64, index_bits(entries.len() - 1));
        }
        out.extend_from_slice(&bits.b);
    }
    out.extend_from_slice(&table);
    out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    out.extend_from_slice(&[level as u8, 0, 0, 0]);
    out.extend_from_slice(MAGIC);
    out
}

#[cfg(test)]
mod tests;
