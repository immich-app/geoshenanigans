//! The places unit rebuilds its FCC4 pool, then writes the cells, visible blocks
//! and hidden rows. Their names come from the rank table on disk.

use super::names;
use super::cols::{encode_rows, Layout};
use super::container::{bits_at, col, invalid, read_tail, Chunk, ColSpec, Input, Out, Pack, Packed, ScratchTable, Section, Source, B, D, R, S};
use crate::place_files::{
    decode_cells, decode_hidden, field_of_rank, rank_of_field, rank_width, refused_promotion, CellOuts, CellsEncoder, HiddenEncoder, HiddenRow,
    BLOCK_ROWS, CELLS_FILE, FOOTER_BYTES, HIDDEN_FILE, HIDDEN_FOOTER_BYTES, HIDDEN_POINT_BYTES, MAGIC, MASK_BYTES, NODES_FILE, TABLE_ENTRY_BYTES,
};
use std::io::{self, Read, Write};
use std::path::Path;

pub(super) const MEMBERS: [&str; 4] = [CELLS_FILE, NODES_FILE, HIDDEN_FILE, "strings_core.bin"];

/// A cell's key and first row.
const CELLS: [ColSpec; 2] = [col(4, S), col(4, D)];
const CELL_ROW_BYTES: usize = 8;
/// Hidden coordinates (f32 bits), parent + 1 and type.
const HIDDEN: [ColSpec; 4] = [col(4, D), col(4, B), col(4, D), col(1, R)];
const HIDDEN_ROW_COLS: usize = 4 + 4 + 4 + 1;
/// A block's entry (lat base, lng base, wl, wg, wn, k), then its rows' fields (lat and lng less
/// the bases and type field); the block's mask is its rows' type fields'.
const NODES: [ColSpec; 9] = [col(4, D), col(4, D), col(1, D), col(1, D), col(1, R), col(1, R), col(4, D), col(4, D), col(1, R)];
const LAT_BASE: usize = 0;
const LNG_BASE: usize = 1;
const WL: usize = 2;
const WG: usize = 3;
const WN: usize = 4;
const K: usize = 5;
const DL: usize = 6;
const DG: usize = 7;
const TYPE: usize = 8;
/// The bytes of columns a block's entry and a row take.
const ENTRY_COLS: usize = 4 + 4 + 1 + 1 + 1 + 1;
const ROW_COLS: usize = 4 + 4 + 1;

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

/// A block's mask, then its rows at widths wl, wg and wn and the mask's rank width, `row` giving
/// each row's lat and lng less the bases, type field (one of the mask's) and name.
fn pack_block(p: &mut impl Pack, rows: usize, (wl, wg, wn): (u32, u32, u32), mask: u32, mut row: impl FnMut() -> io::Result<[u64; 4]>) -> io::Result<()> {
    p.bytes(&mask.to_le_bytes())?;
    let wt = rank_width(mask);
    for _ in 0..rows {
        let [dl, dg, field, name] = row()?;
        p.bits(dl, wl)?;
        p.bits(dg, wg)?;
        p.bits(u64::from(rank_of_field(mask, field as u32)), wt)?;
        p.bits(name, wn)?;
    }
    p.pad()
}

pub(super) fn encode(w: &mut impl Write, cells: &Source, nodes: &Source, hidden: &Source, core: &Source) -> io::Result<()> {
    let mut geometry = Vec::new();
    let mut ranks = Vec::new();
    let (list, visible) = decode_cells(cells.bytes()).map_err(|e| cells.refuse(e))?;
    let mut rows = Vec::with_capacity(list.len() * CELL_ROW_BYTES);
    for (key, first) in &list {
        rows.extend_from_slice(&key.to_le_bytes());
        rows.extend_from_slice(&first.to_le_bytes());
    }
    encode_rows(&mut geometry, &rows, list.len(), &Layout::of(&CELLS), &visible.to_le_bytes())?;
    encode_nodes(&mut geometry, nodes, &mut ranks)?;
    let (hid, wp, wt) = decode_hidden(hidden.bytes()).map_err(|e| hidden.refuse(e))?;
    geometry.extend_from_slice(&[wp as u8, wt as u8]);
    let mut rows = Vec::with_capacity(hid.len() * HIDDEN_ROW_COLS);
    for r in &hid {
        for v in [r.lat, r.lng, r.parent] {
            rows.extend_from_slice(&v.to_le_bytes());
        }
        rows.push(r.place_type as u8);
        ranks.push(r.name);
    }
    encode_rows(&mut geometry, &rows, hid.len(), &Layout::of(&HIDDEN), &[])?;
    names::encode(w, core.bytes(), &ranks)?;
    w.write_all(&geometry)
}

fn encode_nodes(w: &mut impl Write, nodes: &Source, ranks: &mut Vec<u32>) -> io::Result<()> {
    let n = nodes.bytes();
    if n.len() < FOOTER_BYTES || &n[n.len() - 4..] != MAGIC {
        return Err(nodes.refuse("no PNL6 footer"));
    }
    let rows = u32_at(n, n.len() - FOOTER_BYTES) as usize;
    let blocks = rows.div_ceil(BLOCK_ROWS);
    let table_at = (n.len() - FOOTER_BYTES).checked_sub(blocks * TABLE_ENTRY_BYTES).ok_or_else(|| nodes.refuse("shorter than its block table"))?;
    let mut sec = Section::new(&NODES);
    let (mut at, mut packed, mut fields) = (0usize, Packed::default(), Vec::with_capacity(BLOCK_ROWS));
    for b in 0..blocks {
        let e = &n[table_at + b * TABLE_ENTRY_BYTES..table_at + (b + 1) * TABLE_ENTRY_BYTES];
        let (wl, wg, wn, k) = (u32::from(e[12]), u32::from(e[13]), u32::from(e[14]), u32::from(e[15]));
        if !crate::place_files::valid_grid_exponent(u64::from(k)) || wl > 32 || wg > 32 || wn > 32 {
            return Err(nodes.refuse(format!("block {b}'s table entry is out of range")));
        }
        if u32_at(e, 8) as usize != at {
            return Err(nodes.refuse(format!("block {b} is not where the blocks before it end")));
        }
        if MASK_BYTES > table_at - at {
            return Err(nodes.refuse(format!("block {b} runs into the block table")));
        }
        let mask = u32_at(n, at);
        if mask == 0 {
            return Err(nodes.refuse(format!("block {b} holds no type")));
        }
        let wt = rank_width(mask);
        let rows_b = BLOCK_ROWS.min(rows - b * BLOCK_ROWS);
        let bytes = MASK_BYTES + (rows_b * (wl + wg + wt + wn) as usize).div_ceil(8);
        if bytes > table_at - at {
            return Err(nodes.refuse(format!("block {b} runs into the block table")));
        }
        let block = &n[at..at + bytes];
        fields.clear();
        let (mut bit, mut seen) = (MASK_BYTES * 8, 0u32);
        for _ in 0..rows_b {
            let mut f = [0u64; 4];
            for (v, width) in f.iter_mut().zip([wl, wg, wt, wn]) {
                *v = bits_at(block, bit, width);
                bit += width as usize;
            }
            let field = field_of_rank(mask, f[2] as u32).ok_or_else(|| nodes.refuse(format!("block {b} has a type rank past its mask")))?;
            if let Some(rank) = refused_promotion(field) {
                return Err(nodes.refuse(format!("block {b} promotes a node of rank {rank}")));
            }
            seen |= 1 << field;
            f[2] = u64::from(field);
            fields.push(f);
        }
        if seen != mask {
            return Err(nodes.refuse(format!("block {b}'s mask holds a type none of its rows has")));
        }
        packed.clear();
        let mut next = fields.iter();
        pack_block(&mut packed, rows_b, (wl, wg, wn), mask, || Ok(*next.next().unwrap()))?;
        if packed.bytes != block {
            return Err(nodes.refuse(format!("block {b} has bits set past its last row")));
        }
        sec.unit(w, ENTRY_COLS + rows_b * ROW_COLS)?;
        for (c, v) in [(LAT_BASE, u32_at(e, 0)), (LNG_BASE, u32_at(e, 4)), (WL, wl), (WG, wg), (WN, wn), (K, k)] {
            sec.push(c, u64::from(v));
        }
        for f in &fields {
            ranks.push(f[3] as u32);
            for (c, &v) in [DL, DG, TYPE].into_iter().zip(f) {
                sec.push(c, v);
            }
        }
        at += bytes;
    }
    if at != table_at {
        return Err(nodes.refuse("bytes between its blocks and its table"));
    }
    sec.finish(w, &n[n.len() - FOOTER_BYTES..])
}

pub(super) fn decode<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, outs: &mut [Out<W>], scratch: &Path) -> io::Result<()> {
    let [cells, nodes, hidden, core] = outs else { return Err(invalid("a places unit without its four members")) };
    let blocks = nodes.size().saturating_sub(FOOTER_BYTES as u64) / (MASK_BYTES + TABLE_ENTRY_BYTES) as u64;
    let hidden_rows = hidden.size().saturating_sub(HIDDEN_FOOTER_BYTES as u64) / HIDDEN_POINT_BYTES as u64;
    let max_rows = blocks.saturating_mul(BLOCK_ROWS as u64).saturating_add(hidden_rows);
    let mut ranks = names::decode(r, scratch, core, max_rows)?;
    decode_cells_rows(r, chunk, cells, scratch)?;
    decode_nodes(r, chunk, nodes, scratch, &mut ranks)?;
    decode_hidden_rows(r, chunk, hidden, scratch, &mut ranks)?;
    ranks.end()
}

/// place_hidden.bin from its widths and rows: each row into `out` as it comes, the names into a
/// scratch file until the last row, then them and the footer.
fn decode_hidden_rows<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, out: &mut Out<W>, scratch: &Path, ranks: &mut names::Rows) -> io::Result<()> {
    let mut widths = [0u8; 2];
    r.exact(&mut widths)?;
    let mut enc = HiddenEncoder::new(u32::from(widths[0]), u32::from(widths[1]))?;
    let mut names = ScratchTable::create(scratch, "place_hidden.names")?;
    while let Some(units) = chunk.read(r, &HIDDEN)? {
        for c in 0..HIDDEN.len() {
            chunk.expect(c, u64::from(units), "a hidden place node's field")?;
        }
        let buf = &chunk.buf;
        let mut c: [_; 4] = std::array::from_fn(|i| chunk.col(i));
        for _ in 0..units {
            let [lat, lng, parent, place_type] = std::array::from_fn(|i| c[i].next(buf) as u32);
            enc.add(&mut *out, &mut names, HiddenRow { lat, lng, parent, place_type, name: ranks.next()? })?;
        }
    }
    if r.u32()? != 0 {
        return Err(invalid("hidden place nodes with bytes after them"));
    }
    enc.finish(&mut names)?;
    names.copy_into(out, &mut chunk.buf)
}

/// place_cells.bin from its rows: the keys into `out` as they come, the directory, counts and
/// samples into scratch files until the visible rows (the section's tail) end the last cell.
fn decode_cells_rows<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, out: &mut Out<W>, scratch: &Path) -> io::Result<()> {
    let (mut dir, mut counts, mut samples) =
        (ScratchTable::create(scratch, "place_cells.dir")?, ScratchTable::create(scratch, "place_cells.counts")?, ScratchTable::create(scratch, "place_cells.samples")?);
    let mut enc = CellsEncoder::default();
    while let Some(units) = chunk.read(r, &CELLS)? {
        chunk.expect(0, u64::from(units), "a place cell's key")?;
        chunk.expect(1, u64::from(units), "a place cell's first row")?;
        let buf = &chunk.buf;
        let (mut keys, mut firsts) = (chunk.col(0), chunk.col(1));
        let mut outs = CellOuts { keys: &mut *out, dir: &mut dir, counts: &mut counts, samples: &mut samples };
        for _ in 0..units {
            let key = u32::try_from(keys.next(buf)).map_err(|_| invalid("a place cell's key past 32 bits"))?;
            let first = u32::try_from(firsts.next(buf)).map_err(|_| invalid("a place cell's row past 32 bits"))?;
            enc.add(&mut outs, key, first)?;
        }
    }
    if r.u32()? != 4 {
        return Err(invalid("place cells whose tail is not their visible rows"));
    }
    let mut rows = [0u8; 4];
    r.exact(&mut rows)?;
    enc.finish(&mut CellOuts { keys: &mut *out, dir: &mut dir, counts: &mut counts, samples: &mut samples }, u32::from_le_bytes(rows))?;
    dir.copy_into(out, &mut chunk.buf)?;
    counts.copy_into(out, &mut chunk.buf)?;
    samples.copy_into(out, &mut chunk.buf)
}

fn decode_nodes<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, out: &mut Out<W>, scratch: &Path, ranks: &mut names::Rows) -> io::Result<()> {
    let mut table = ScratchTable::create(scratch, NODES_FILE)?;
    let mut ended = false;
    while let Some(units) = chunk.read(r, &NODES)? {
        if ended {
            return Err(invalid("place blocks after a short one"));
        }
        let blocks = u64::from(units);
        for c in [LAT_BASE, LNG_BASE, WL, WG, WN, K] {
            chunk.expect(c, blocks, "a place block's entry")?;
        }
        let rows = chunk.col(DL).len() as u64;
        for c in [DL, DG, TYPE] {
            chunk.expect(c, rows, "a place row's field")?;
        }
        let full = BLOCK_ROWS as u64;
        if rows > blocks * full || rows <= (blocks - 1) * full {
            return Err(invalid(format!("{rows} place rows in {blocks} blocks of {full}")));
        }
        ended = rows < blocks * full;
        let buf = &chunk.buf;
        let mut c: [_; 9] = std::array::from_fn(|i| chunk.col(i));
        for b in 0..blocks {
            let rows_b = if b + 1 < blocks { full } else { rows - b * full };
            let (lat_base, lng_base) = (c[LAT_BASE].next(buf), c[LNG_BASE].next(buf));
            let (wl, wg, wn, k) = (c[WL].next(buf), c[WG].next(buf), c[WN].next(buf), c[K].next(buf));
            if wl > 32 || wg > 32 || wn > 32 {
                return Err(invalid("a place block's width past 32 bits"));
            }
            if !crate::place_files::valid_grid_exponent(k) {
                return Err(invalid(format!("a place block's grid exponent of {k}")));
            }
            // The mask: the block's rows' type fields, read ahead of packing them.
            let (mut types, mut mask) = (c[TYPE], 0u32);
            for _ in 0..rows_b {
                let field = types.next(buf);
                if field >= 32 {
                    return Err(invalid("a place row's type field past 31"));
                }
                mask |= 1 << field;
            }
            let offset = u32::try_from(out.at()).map_err(|_| invalid("place_nodes.bin's blocks past 4 GiB"))?;
            let mut entry = [0u8; TABLE_ENTRY_BYTES];
            entry[0..4].copy_from_slice(&(lat_base as u32).to_le_bytes());
            entry[4..8].copy_from_slice(&(lng_base as u32).to_le_bytes());
            entry[8..12].copy_from_slice(&offset.to_le_bytes());
            entry[12..16].copy_from_slice(&[wl as u8, wg as u8, wn as u8, k as u8]);
            table.put(&entry)?;
            let [dl, dg, t] = c.get_disjoint_mut([DL, DG, TYPE]).map_err(|_| invalid("place row columns"))?;
            let mut refused = None;
            pack_block(out, rows_b as usize, (wl as u32, wg as u32, wn as u32), mask, || {
                let field = t.next(buf);
                refused = refused.or_else(|| refused_promotion(u32::try_from(field).unwrap_or(0)));
                Ok([dl.next(buf), dg.next(buf), field, u64::from(ranks.next()?)])
            })?;
            if let Some(rank) = refused {
                return Err(invalid(format!("a place block promotes a node of rank {rank}")));
            }
        }
    }
    table.copy_into(out, &mut chunk.buf)?;
    read_tail(r, out, &mut chunk.buf)
}

