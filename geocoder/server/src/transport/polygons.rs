//! The polygons unit: admin_polygons.bin's records with their code table, and
//! admin_ring_index.bin, as rows of today's fields (lib.rs AdminRecords lays the files out). A
//! row a unit: the record's ring block length, its name, area, country code, level byte and rank.
//! Decode gives each triple (country code, level byte, rank) its code in the order the triples
//! are first seen, as the builder does, writes each record as its row comes and the code table
//! and count after the last; the ring index is the running sum of the lengths from 0, written
//! in its codec (lib.rs ring_codec) whose blocks go to the member as they fill and whose
//! directory waits in a scratch file, then the end and the footer.

use super::container::{col, invalid, read_tail, Chunk, ColSpec, Input, Out, ScratchTable, Section, Source, B, R, S};
use crate::{ring_codec, ADMIN_CODES_MAX, ADMIN_CODE_BYTES, ADMIN_POLYGON_RECORD_BYTES};
use std::io::{self, Read, Write};
use std::path::Path;

pub(super) const MEMBERS: [&str; 2] = ["admin_polygons.bin", crate::ADMIN_RING_INDEX_FILE];

/// A record's ring block length, name, area, country code, level byte and rank.
pub(super) const ROWS: [ColSpec; 6] = [col(4, B), col(4, S), col(4, B), col(2, R), col(1, R), col(1, R)];
const ROW_COLS: usize = 4 + 4 + 4 + 2 + 1 + 1;

/// The codes of the triples of a stream of records, first seen first: an open-addressed table over
/// the triples seen, grown as they come, at most ADMIN_CODES_MAX of them and 2^17 slots: 512 KiB
/// of decode's heap at the cap, bounded by the format (builder admin_polygon_files.h CodeMap).
#[derive(Default)]
pub(super) struct CodeMap {
    entries: Vec<u32>,
    slots: Vec<u16>,
}

impl CodeMap {
    const FREE: u16 = u16::MAX;

    fn home(t: u32, mask: usize) -> usize {
        ((u64::from(t).wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 40) as usize & mask
    }

    /// The code of triple t, the next one when t is new; None past ADMIN_CODES_MAX.
    pub fn code(&mut self, t: u32) -> Option<u16> {
        if self.entries.len() * 2 >= self.slots.len() {
            self.grow();
        }
        let mask = self.slots.len() - 1;
        let mut i = Self::home(t, mask);
        loop {
            match self.slots[i] {
                Self::FREE => {
                    if self.entries.len() == ADMIN_CODES_MAX {
                        return None;
                    }
                    let c = self.entries.len() as u16;
                    self.slots[i] = c;
                    self.entries.push(t);
                    return Some(c);
                }
                s if self.entries[s as usize] == t => return Some(s),
                _ => i = (i + 1) & mask,
            }
        }
    }

    fn grow(&mut self) {
        let n = if self.slots.is_empty() { 64 } else { self.slots.len() * 2 };
        self.slots = vec![Self::FREE; n];
        for (c, &t) in self.entries.iter().enumerate() {
            let mut i = Self::home(t, n - 1);
            while self.slots[i] != Self::FREE {
                i = (i + 1) & (n - 1);
            }
            self.slots[i] = c as u16;
        }
    }

    pub fn entries(&self) -> &[u32] {
        &self.entries
    }
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

pub(super) fn encode(w: &mut impl Write, polygons: &Source, index: &Source) -> io::Result<()> {
    let p = polygons.bytes();
    let len = p.len();
    // The records and their table (lib.rs AdminRecords::open's checks).
    let (records, table_at, codes) = if len == 0 {
        (0, 0, 0)
    } else {
        let codes = usize::from(u16::from_le_bytes([p[len.checked_sub(2).ok_or_else(|| polygons.refuse("shorter than its code count"))?], p[len - 1]]));
        let table_at = len.checked_sub(codes * ADMIN_CODE_BYTES as usize + 2).ok_or_else(|| polygons.refuse("a code table past its start"))?;
        if table_at % ADMIN_POLYGON_RECORD_BYTES as usize != 0 || table_at == 0 || codes == 0 {
            return Err(polygons.refuse(format!("{table_at} bytes of records and {codes} codes")));
        }
        (table_at / ADMIN_POLYGON_RECORD_BYTES as usize, table_at, codes)
    };
    let mut offsets = Vec::with_capacity(records + 1);
    ring_codec::decode(index.bytes(), |v| offsets.push(v)).map_err(|e| index.refuse(e))?;
    if offsets.len() != records + 1 {
        return Err(index.refuse(format!("{} values beside {records} records", offsets.len())));
    }
    if offsets[0] != 0 {
        return Err(index.refuse("a first ring block that starts past 0"));
    }
    // The codes as decode gives them, which the file's must be.
    let mut map = CodeMap::default();
    let mut sec = Section::new(&ROWS);
    for i in 0..records {
        let rec = &p[i * ADMIN_POLYGON_RECORD_BYTES as usize..(i + 1) * ADMIN_POLYGON_RECORD_BYTES as usize];
        let code = usize::from(u16::from_le_bytes([rec[8], rec[9]]));
        if code >= codes {
            return Err(polygons.refuse(format!("record {i}'s code {code}, past the table's {codes}")));
        }
        let t = &p[table_at + code * ADMIN_CODE_BYTES as usize..][..ADMIN_CODE_BYTES as usize];
        let triple = u32_at(t, 0);
        if map.code(triple) != Some(code as u16) {
            return Err(polygons.refuse(format!("record {i}'s code {code}, where the codes in the order the triples come give another")));
        }
        sec.unit(w, ROW_COLS)?;
        for (c, v) in [
            (0, u64::from(offsets[i + 1] - offsets[i])),
            (1, u64::from(u32_at(rec, 0))),
            (2, u64::from(u32_at(rec, 4))),
            (3, u64::from(u16::from_le_bytes([t[0], t[1]]))),
            (4, u64::from(t[2])),
            (5, u64::from(t[3])),
        ] {
            sec.push(c, v);
        }
    }
    if map.entries().len() != codes {
        return Err(polygons.refuse(format!("a table of {codes} codes, of which the records give {}", map.entries().len())));
    }
    sec.finish(w, &[])
}

pub(super) fn decode<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, outs: &mut [Out<W>], scratch: &Path) -> io::Result<()> {
    let [polygons, index] = outs else { return Err(invalid("a polygons unit without its two members")) };
    let mut ix = ring_codec::Encoder::default();
    let mut directory = ScratchTable::create(scratch, MEMBERS[1])?;
    let mut map = CodeMap::default();
    let (mut at, mut records) = (0u64, 0u64);
    while let Some(units) = chunk.read(r, &ROWS)? {
        for c in 0..ROWS.len() {
            chunk.expect(c, u64::from(units), "a polygon's field")?;
        }
        let buf = &chunk.buf;
        let mut cols: [_; 6] = std::array::from_fn(|c| chunk.col(c));
        for _ in 0..units {
            let [length, name, area, cc, level, rank] = cols.each_mut().map(|c| c.next(buf));
            let offset = u32::try_from(at).map_err(|_| invalid("admin_rings.bin past 4 GiB"))?;
            ix.add(index, offset)?;
            for d in ix.directory.drain(..) {
                directory.put(&d.bytes())?;
            }
            at += length;
            let triple = (cc as u32) | (level as u32) << 16 | (rank as u32) << 24;
            let code = map.code(triple).ok_or_else(|| invalid(format!("more than {ADMIN_CODES_MAX} (country code, level, rank) triples")))?;
            polygons.bytes(&(name as u32).to_le_bytes())?;
            polygons.bytes(&(area as u32).to_le_bytes())?;
            polygons.bytes(&code.to_le_bytes())?;
            records += 1;
        }
    }
    read_tail(r, polygons, &mut chunk.buf)?;
    if records > 0 {
        for &t in map.entries() {
            polygons.bytes(&t.to_le_bytes())?;
        }
        polygons.bytes(&(map.entries().len() as u16).to_le_bytes())?;
    }
    let end = u32::try_from(at).map_err(|_| invalid("admin_rings.bin past 4 GiB"))?;
    ix.add(index, end)?;
    ix.finish_blocks(index)?;
    for d in ix.directory.drain(..) {
        directory.put(&d.bytes())?;
    }
    let footer = ix.footer();
    directory.copy_into(index, &mut chunk.buf)?;
    index.bytes(&footer)
}
