//! The place node files as the builder writes them (builder/src/place_files.h, which lays the
//! format out): place_cells.bin, the admin cells holding visible nodes (their keys, the cell id
//! >> 32, shifted past the bits every key ends in as an offset index; each cell's rows as an
//! Elias-gamma code; a sample of the rows and the code's bit every SAMPLE_CELLS cells; a footer);
//! place_nodes.bin, the visible nodes in cell order, bit-packed in blocks of BLOCK_ROWS rows, each
//! with the mask of the type fields it holds, with a table of the blocks and a footer after them;
//! and place_hidden.bin, a row per node a boundary hides (its point, its parent + 1 and type at
//! the file's widths), the names of the nodes that name themselves and a footer: a label without
//! one carries its polygon's name, NO_DATA here, which Index reads from the polygon's record. A
//! node's id is its row: a visible node's, or a hidden one's after the visible rows. A visible row's type field holds the place
//! type in its low bits and, in PROMOTED_BIT, whether the node is promoted: its rank_address is
//! its type's, PLACE_NODE_PROMOTION more where it is, which only a type of a rank a relation
//! promotes (PROMOTABLE_RANKS) is: a row promoting another is none the builder writes, which the
//! reader leaves out and the transport codec refuses. A block of grid exponent k holds its
//! coordinates as 2^-k degree units from -90 and -180. An exponent of 0 holds f32 order keys.

use crate::offset_index::{self, OffsetIndex};
use crate::{FileBytes, PlaceNode, NO_DATA, PLACE_FLAG_HIDDEN, PLACE_FLAG_LABEL_OF, PLACE_NODE_PROMOTION, PLACE_NODE_RANK, PROMOTABLE_RANKS};
use std::io::{self, Write};
pub const CELLS_FILE: &str = "place_cells.bin";
pub const NODES_FILE: &str = "place_nodes.bin";
pub const HIDDEN_FILE: &str = "place_hidden.bin";
pub(crate) const MAGIC: &[u8; 4] = b"PNL6";
pub(crate) const CELLS_MAGIC: &[u8; 4] = b"PCL1";
pub const BLOCK_ROWS: usize = 64;
pub(crate) const TABLE_ENTRY_BYTES: usize = 16;
pub(crate) const FOOTER_BYTES: usize = 8;
pub(crate) const MASK_BYTES: usize = 4;
pub(crate) const HIDDEN_POINT_BYTES: usize = 8;
pub(crate) const NAME_BYTES: usize = 8;
pub(crate) const HIDDEN_FOOTER_BYTES: usize = 16;
pub(crate) const HIDDEN_MAGIC: &[u8; 4] = b"PHD1";
pub(crate) const SAMPLE_CELLS: usize = 64;
pub(crate) const SAMPLE_BYTES: usize = 8;
pub(crate) const CELLS_FOOTER_BYTES: usize = 20;
/// The most shift a cell key gives: a level 0 cell's key ends in a one and 28 zero bits.
pub(crate) const MAX_CELL_SHIFT: u32 = 29;
/// The grid exponent of a block whose coordinates are all on the place grid.
pub(crate) const GRID_K: u32 = 16;
pub(crate) const CITIES_GRID_K: u32 = 14;

pub(crate) fn valid_grid_exponent(k: u64) -> bool {
    k == 0 || k == u64::from(GRID_K) || k == u64::from(CITIES_GRID_K)
}
/// A place type's bits.
pub(crate) const HIDDEN_TYPE_BITS: u32 = 4;
/// The type field's bit of a promoted node.
const PROMOTED_BIT: u32 = 1 << HIDDEN_TYPE_BITS;

/// The rank_address of a place type, 0 for one no place node has.
fn base_rank(place_type: u8) -> u8 {
    PLACE_NODE_RANK.get(place_type as usize).copied().unwrap_or(0)
}

/// The rank of a node whose type field promotes it, though a relation promotes no node of that
/// rank; None for any other field.
pub(crate) fn refused_promotion(field: u32) -> Option<u8> {
    let rank = base_rank((field & (PROMOTED_BIT - 1)) as u8);
    (field & PROMOTED_BIT != 0 && !PROMOTABLE_RANKS.contains(&rank)).then_some(rank)
}

/// A visible row's place type and rank_address from its type field; None for one that promotes a
/// node of a rank no relation promotes.
fn type_and_rank(field: u32) -> Option<(u8, u8)> {
    if refused_promotion(field).is_some() {
        return None;
    }
    let place_type = (field & (PROMOTED_BIT - 1)) as u8;
    let promotion = if field & PROMOTED_BIT != 0 { PLACE_NODE_PROMOTION } else { 0 };
    Some((place_type, base_rank(place_type) + promotion))
}

#[inline(always)]
fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

#[inline(always)]
fn width(v: u32) -> u32 {
    32 - v.leading_zeros()
}

/// The width of a type rank in a block of mask `mask` (one with a bit set).
#[inline(always)]
pub(crate) fn rank_width(mask: u32) -> u32 {
    width(mask.count_ones() - 1)
}

/// The type field of rank r among the mask's bits; None past them.
#[inline(always)]
pub(crate) fn field_of_rank(mut mask: u32, r: u32) -> Option<u32> {
    if r >= mask.count_ones() {
        return None;
    }
    for _ in 0..r {
        mask &= mask - 1;
    }
    Some(mask.trailing_zeros())
}

/// A type field's rank among the mask's bits.
#[inline(always)]
pub(crate) fn rank_of_field(mask: u32, field: u32) -> u32 {
    (mask & ((1u32 << field) - 1)).count_ones()
}

/// An f32 bit pattern's place in the floats' order (-0 before +0), and back.
#[inline]
pub fn order_key(bits: u32) -> u32 {
    if bits & 0x8000_0000 != 0 { !bits } else { bits | 0x8000_0000 }
}
#[inline]
pub fn from_order_key(key: u32) -> u32 {
    if key & 0x8000_0000 != 0 { key & 0x7FFF_FFFF } else { !key }
}

/// A lat's and a lng's grid offset, and the most units each takes.
pub(crate) const LAT_OFFSET: u32 = 90;
pub(crate) const LNG_OFFSET: u32 = 180;
#[cfg(any(test, feature = "fixtures"))]
pub(crate) const fn grid_max(offset: u32) -> u32 {
    2 * offset << GRID_K
}

/// The coordinate `units` grid units from -offset: exact in f64 and as an f32.
#[inline(always)]
pub(crate) fn grid_coord(units: u32, offset: u32, k: u32) -> f32 {
    (f64::from(units) / f64::from(1u32 << k) - f64::from(offset)) as f32
}

/// A coordinate's grid units from -offset where it is on the grid (not -0.0, within
/// [-offset, offset], a multiple of 2^-GRID_K that the units give back).
#[cfg(any(test, feature = "fixtures"))]
pub(crate) fn grid_units(c: f32, offset: u32) -> Option<u32> {
    if c.to_bits() == 0x8000_0000 || !(c >= -(offset as f32) && c <= offset as f32) {
        return None;
    }
    let u = (f64::from(c) + f64::from(offset)) * f64::from(1u32 << GRID_K);
    if u != u.floor() || u > f64::from(grid_max(offset)) {
        return None;
    }
    let units = u as u32;
    (grid_coord(units, offset, GRID_K).to_bits() == c.to_bits()).then_some(units)
}

/// A block's table entry: its bases, where it starts, its widths and its grid exponent.
#[derive(Clone, Copy)]
struct Block {
    lat_base: u32,
    lng_base: u32,
    offset: usize,
    wl: u32,
    wg: u32,
    wn: u32,
    k: u32,
}

impl Block {
    #[inline(always)]
    fn coord(&self, base: u32, d: u32, offset: u32) -> f32 {
        let units = base.wrapping_add(d);
        if self.k == 0 { f32::from_bits(from_order_key(units)) } else { grid_coord(units, offset, self.k) }
    }
}

/// place_cells.bin's footer: its cells, the visible rows, its shift and where its sections start.
#[derive(Clone, Copy, Default)]
struct Cells {
    n: usize,
    shift: u32,
    counts_at: usize,
    samples_at: usize,
}

impl Cells {
    /// The footer of a file of `bytes`, checked against its sections and the visible rows.
    fn read(bytes: &[u8], visible: u32) -> Result<Cells, String> {
        let size = bytes.len();
        let at = size.checked_sub(CELLS_FOOTER_BYTES).ok_or_else(|| format!("{CELLS_FILE} has no footer"))?;
        let f = &bytes[at..];
        if &f[16..] != CELLS_MAGIC || f[13..16] != [0, 0, 0] {
            return Err(format!("{CELLS_FILE} has no PCL1 footer"));
        }
        let (n, rows, counts_at, shift) = (u32_at(f, 0) as usize, u32_at(f, 4), u32_at(f, 8) as usize, u32::from(f[12]));
        if rows != visible {
            return Err(format!("{CELLS_FILE} and {NODES_FILE} disagree on the visible rows"));
        }
        let shift_ok = if n == 0 { shift == 0 && rows == 0 } else { (1..=MAX_CELL_SHIFT).contains(&shift) && n <= rows as usize };
        let samples_at = at.checked_sub(n.div_ceil(SAMPLE_CELLS) * SAMPLE_BYTES);
        let keys = OffsetIndex::parse(bytes.get(..counts_at).unwrap_or(&[]));
        match (samples_at, keys) {
            (Some(samples_at), Some(keys)) if shift_ok && counts_at <= samples_at && keys.len() == n => {
                Ok(Cells { n, shift, counts_at, samples_at })
            }
            _ => Err(format!("{CELLS_FILE}'s footer is not one the builder writes")),
        }
    }
}

/// place_hidden.bin's footer: its rows, names and widths, and where the names start.
#[derive(Clone, Copy, Default)]
pub(crate) struct Hidden {
    pub rows: u32,
    pub names: usize,
    pub wp: u32,
    pub wt: u32,
    pub row_bytes: usize,
    pub names_at: usize,
}

impl Hidden {
    /// The footer of a file of `bytes`, checked against its size.
    pub fn read(bytes: &[u8]) -> Result<Hidden, String> {
        let at = bytes.len().checked_sub(HIDDEN_FOOTER_BYTES).ok_or_else(|| format!("{HIDDEN_FILE} has no footer"))?;
        let f = &bytes[at..];
        if &f[12..] != HIDDEN_MAGIC || f[10..12] != [0, 0] {
            return Err(format!("{HIDDEN_FILE} has no PHD1 footer"));
        }
        let (rows, names, wp, wt) = (u32_at(f, 0), u32_at(f, 4) as usize, u32::from(f[8]), u32::from(f[9]));
        if wp > 32 || wt > HIDDEN_TYPE_BITS || names > rows as usize {
            return Err(format!("{HIDDEN_FILE}'s footer is not one the builder writes"));
        }
        let row_bytes = HIDDEN_POINT_BYTES + (wp + wt).div_ceil(8) as usize;
        let names_at = (rows as usize).checked_mul(row_bytes).filter(|&n| n.checked_add(names * NAME_BYTES) == Some(at));
        let names_at = names_at.ok_or_else(|| format!("{HIDDEN_FILE} is not its rows, names and footer"))?;
        Ok(Hidden { rows, names, wp, wt, row_bytes, names_at })
    }

    /// Row k's point, parent + 1 and type; None past the rows.
    fn row(&self, bytes: &[u8], k: usize) -> Option<(u32, u32, u32, u32)> {
        let r = bytes.get(k * self.row_bytes..(k + 1) * self.row_bytes)?;
        let mut v = [0u8; 8];
        v[..self.row_bytes - HIDDEN_POINT_BYTES].copy_from_slice(&r[HIDDEN_POINT_BYTES..]);
        let v = u64::from_le_bytes(v);
        Some((u32_at(r, 0), u32_at(r, 4), (v & ((1u64 << self.wp) - 1)) as u32, (v >> self.wp) as u32))
    }

    /// Name entry j: its row and name; None past the names.
    fn name(&self, bytes: &[u8], j: usize) -> Option<(u32, u32)> {
        let e = bytes.get(self.names_at + j * NAME_BYTES..self.names_at + (j + 1) * NAME_BYTES)?;
        Some((u32_at(e, 0), u32_at(e, 4)))
    }

    /// The first name entry of a row at or past `k`.
    fn names_from(&self, bytes: &[u8], k: u32) -> usize {
        let (mut lo, mut hi) = (0, self.names);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.name(bytes, mid).is_some_and(|(row, _)| row < k) { lo = mid + 1 } else { hi = mid }
        }
        lo
    }
}

/// A hidden node from its row's fields and its name (NO_DATA for a label of its polygon's).
fn hidden_place(lat: u32, lng: u32, parent: u32, place_type: u32, name: u32) -> PlaceNode {
    PlaceNode {
        lat: f32::from_bits(lat),
        lng: f32::from_bits(lng),
        name_id: name,
        place_type: place_type as u8,
        _pad1: PLACE_FLAG_HIDDEN | u8::from(parent != 0) * PLACE_FLAG_LABEL_OF,
        rank_address: 0,
        parent_poly_id: parent.wrapping_sub(1),
    }
}

/// The Elias-gamma code at bit `bit` of `b`: its value and its bits; None for one past 32 bits.
#[inline(always)]
fn gamma_at(b: &[u8], bit: usize) -> Option<(u32, usize)> {
    let w = word_at(b, bit >> 3) >> (bit & 7);
    let n = w.trailing_zeros();
    if n > 31 {
        return None;
    }
    let bits = 2 * n as usize + 1;
    let low = if bits + (bit & 7) <= 64 {
        (w >> (n + 1)) & ((1u64 << n) - 1)
    } else {
        (word_at(b, (bit + n as usize + 1) >> 3) >> ((bit + n as usize + 1) & 7)) & ((1u64 << n) - 1)
    };
    Some(((1u64 << n | low) as u32, bits))
}

/// `first` plus the values of the `r` Elias-gamma codes from bit `bit` of `b`, and the bit past
/// them; None for a code past 32 bits. The codes a word read at the bit holds whole are taken
/// from it without reading again; one longer than that is read as gamma_at reads it.
#[inline]
fn skip_gammas(b: &[u8], mut bit: usize, mut r: usize, mut first: u64) -> Option<(u64, usize)> {
    while r > 0 {
        let mut w = word_at(b, bit >> 3) >> (bit & 7);
        let mut left = 64 - (bit & 7) as u32;
        let r0 = r;
        while r > 0 {
            let n = w.trailing_zeros();
            let bits = 2 * n + 1;
            if bits > left {
                break;
            }
            first += 1u64 << n | (w >> (n + 1)) & ((1u64 << n) - 1);
            w >>= bits;
            left -= bits;
            bit += bits as usize;
            r -= 1;
        }
        if r == r0 {
            let (v, bits) = gamma_at(b, bit)?;
            first += u64::from(v);
            bit += bits;
            r -= 1;
        }
    }
    Some((first, bit))
}

/// The 64 bits at byte `at` of `b`, bytes past its end as 0.
#[inline(always)]
fn word_at(b: &[u8], at: usize) -> u64 {
    match b.get(at..).and_then(<[u8]>::first_chunk::<8>) {
        Some(w) => u64::from_le_bytes(*w),
        None => {
            let mut buf = [0u8; 8];
            let tail = b.get(at..).unwrap_or(&[]);
            buf[..tail.len()].copy_from_slice(tail);
            u64::from_le_bytes(buf)
        }
    }
}

/// The three files in place: the cell table and the hidden rows read as they sit, a visible row
/// from its block.
pub struct PlaceFiles {
    cells: FileBytes,
    nodes: FileBytes,
    hidden: FileBytes,
    visible: u32,
    table_at: usize,
    cell: Cells,
    hid: Hidden,
}

impl PlaceFiles {
    /// The files of a dir, mapped; an error for files no builder writes (a bad footer, a table
    /// past the file, sections that don't fit, rows not whole), which a block's bytes and the
    /// cells' sections are not checked for.
    pub fn open(cells: FileBytes, nodes: FileBytes, hidden: FileBytes) -> Result<PlaceFiles, String> {
        let n = nodes.as_slice();
        if n.len() < FOOTER_BYTES || &n[n.len() - 4..] != MAGIC {
            return Err(format!("{NODES_FILE} has no PNL6 footer"));
        }
        let visible = u32_at(n, n.len() - FOOTER_BYTES);
        let blocks = (visible as usize).div_ceil(BLOCK_ROWS);
        let table_at = (n.len() - FOOTER_BYTES)
            .checked_sub(blocks * TABLE_ENTRY_BYTES)
            .ok_or_else(|| format!("{NODES_FILE} is shorter than its block table"))?;
        let cell = Cells::read(cells.as_slice(), visible)?;
        let hid = Hidden::read(hidden.as_slice())?;
        if hid.rows.checked_add(visible).is_none() {
            return Err("more than 2^32 - 1 place nodes".to_string());
        }
        Ok(PlaceFiles { cells, nodes, hidden, visible, table_at, cell, hid })
    }

    /// The visible nodes: ids below this.
    pub fn visible(&self) -> u32 {
        self.visible
    }

    /// Every node, visible and hidden.
    pub fn count(&self) -> u32 {
        self.visible + self.hid.rows
    }

    /// The visible rows of the admin cell `cell` (an id ending in 32 zero bits): [first, end),
    /// empty when it holds none.
    pub fn cell_rows(&self, cell: u64) -> (u32, u32) {
        let mut rows = (0, 0);
        self.cells_rows([cell], |first, end| rows = (first, end));
        rows
    }

    /// Calls `f` with the visible rows [first, end) of each of `cells` (admin cell ids) that holds
    /// any, once a cell, in row order: the cells' keys sorted and each found among the keys (the
    /// search going on from the key before's), then its sample's first row and the codes of the
    /// cells from the sample's to it, walked on from the cell before where that is in the same
    /// sample's cells.
    pub fn cells_rows(&self, cells: impl IntoIterator<Item = u64>, mut f: impl FnMut(u32, u32)) {
        let c = &self.cell;
        if c.n == 0 {
            return;
        }
        let s = c.shift;
        let mut keys: Vec<u32> = cells
            .into_iter()
            .filter_map(|cell| {
                let key = (cell >> 32) as u32;
                (cell & 0xFFFF_FFFF == 0 && key & ((1u32 << s) - 1) == 1 << (s - 1)).then_some(key >> s)
            })
            .collect();
        keys.sort_unstable();
        keys.dedup();
        let bytes = self.cells.as_slice();
        let Some(index) = OffsetIndex::parse(&bytes[..c.counts_at]) else { return };
        let counts = &bytes[c.counts_at..c.samples_at];
        // The walk so far: the next cell's index, first row and code's bit.
        let mut walk: Option<(usize, u64, usize)> = None;
        let mut ascending = offset_index::Ascending::default();
        for key in keys {
            let Some(i) = index.find_ascending(key, &mut ascending) else { continue };
            let start = i / SAMPLE_CELLS * SAMPLE_CELLS;
            let from = match walk {
                Some(w) if (start..=i).contains(&w.0) => Some(w),
                _ => {
                    let at = c.samples_at + i / SAMPLE_CELLS * SAMPLE_BYTES;
                    bytes.get(at..at + SAMPLE_BYTES).map(|b| (start, u64::from(u32_at(b, 0)), u32_at(b, 4) as usize))
                }
            };
            let rows = from.and_then(|(j, first, bit)| {
                let (first, bit) = skip_gammas(counts, bit, i - j, first)?;
                let (n, bits) = gamma_at(counts, bit)?;
                Some((first, first + u64::from(n), bit + bits))
            });
            walk = rows.map(|(_, end, bit)| (i + 1, end, bit));
            if let Some((first, end, _)) = rows {
                if first < end && end <= u64::from(self.visible) {
                    f(first as u32, end as u32);
                }
            }
        }
    }

    fn block(&self, b: usize) -> Option<Block> {
        let at = self.table_at + b * TABLE_ENTRY_BYTES;
        let e = self.nodes.as_slice().get(at..at + TABLE_ENTRY_BYTES)?;
        let block = Block {
            lat_base: u32_at(e, 0),
            lng_base: u32_at(e, 4),
            offset: u32_at(e, 8) as usize,
            wl: e[12] as u32,
            wg: e[13] as u32,
            wn: e[14] as u32,
            k: e[15] as u32,
        };
        let ok = block.wl <= 32 && block.wg <= 32 && block.wn <= 32 && valid_grid_exponent(u64::from(block.k));
        (ok && block.offset + MASK_BYTES <= self.table_at).then_some(block)
    }

    /// Calls `f` with each visible row in [first, end) and its node, each block's entry and mask
    /// read once; a row of a block the table can't place is left out, and so is one whose type
    /// rank is past its mask, or that promotes a node of a rank no relation promotes.
    pub fn for_rows(&self, first: u32, end: u32, mut f: impl FnMut(u32, PlaceNode)) {
        let n = self.nodes.as_slice();
        let end = end.min(self.visible);
        let mut row = first;
        while row < end {
            let b = row as usize / BLOCK_ROWS;
            let block_end = block_end(b, end);
            let Some(e) = self.block(b) else {
                row = block_end;
                continue;
            };
            let mask = u32_at(n, e.offset);
            if mask == 0 {
                row = block_end;
                continue;
            }
            let wt = rank_width(mask);
            let rec = (e.wl + e.wg + wt + e.wn) as usize;
            let bits = (e.offset + MASK_BYTES) * 8;
            // Each rank's type and rank_address, the mask's fields in order (field_of_rank), once a
            // block; None past them and for a refused promotion.
            let mut types = [None; 32];
            let mut fields = mask;
            for t in types.iter_mut() {
                if fields == 0 {
                    break;
                }
                *t = type_and_rank(fields.trailing_zeros());
                fields &= fields - 1;
            }
            while row < block_end {
                let mut bit = bits + (row as usize % BLOCK_ROWS) * rec;
                let mut take = |w: u32| -> Option<u32> {
                    let v = bits_at(n, bit, w, self.table_at)?;
                    bit += w as usize;
                    Some(v)
                };
                let (Some(dl), Some(dg), Some(r), Some(name)) = (take(e.wl), take(e.wg), take(wt), take(e.wn)) else {
                    break;
                };
                if let Some((place_type, rank_address)) = types.get(r as usize).copied().flatten() {
                    f(row, PlaceNode {
                        lat: e.coord(e.lat_base, dl, LAT_OFFSET),
                        lng: e.coord(e.lng_base, dg, LNG_OFFSET),
                        name_id: name,
                        place_type,
                        _pad1: 0,
                        rank_address,
                        parent_poly_id: NO_DATA,
                    });
                }
                row += 1;
            }
            row = block_end;
        }
    }

    /// Calls `f` with each node of ids [first, end) and its id, in id order: the visible rows,
    /// then the hidden ones. A label of its polygon's name reads NO_DATA.
    pub fn for_nodes(&self, first: u32, end: u32, mut f: impl FnMut(u32, PlaceNode)) {
        self.for_rows(first, end, &mut f);
        let (from, to) = (first.max(self.visible), end.min(self.count()));
        if from < to {
            self.for_hidden(from - self.visible, to - self.visible, |k, pn| f(self.visible + k, pn));
        }
    }

    /// Node `id`, visible or hidden; None past the last. A label of its polygon's name reads
    /// NO_DATA.
    pub fn node(&self, id: u32) -> Option<PlaceNode> {
        if id < self.visible {
            let mut out = None;
            self.for_rows(id, id + 1, |_, pn| out = Some(pn));
            return out;
        }
        let k = id - self.visible;
        let mut out = None;
        self.for_hidden(k, k.checked_add(1)?, |_, pn| out = Some(pn));
        out
    }

    /// Calls `f` with the polygon of each hidden node a polygon claims (PLACE_FLAG_LABEL_OF: the
    /// boundary that links it) and the node, in row order.
    pub fn for_each_label(&self, mut f: impl FnMut(u32, PlaceNode)) {
        self.for_hidden(0, self.hid.rows, |_, pn| {
            if pn._pad1 & PLACE_FLAG_LABEL_OF != 0 {
                f(pn.parent_poly_id, pn);
            }
        });
    }

    /// Calls `f` with each hidden row in [first, end) (rows of place_hidden.bin) and its node, its
    /// names walked beside the rows from the first at or past `first`.
    fn for_hidden(&self, first: u32, end: u32, mut f: impl FnMut(u32, PlaceNode)) {
        let (h, bytes) = (&self.hid, self.hidden.as_slice());
        let mut j = h.names_from(bytes, first);
        for k in first..end.min(h.rows) {
            let Some((lat, lng, parent, place_type)) = h.row(bytes, k as usize) else { return };
            let mut name = NO_DATA;
            while let Some((row, n)) = h.name(bytes, j).filter(|&(row, _)| row <= k) {
                j += 1;
                if row == k {
                    name = n;
                }
            }
            f(k, hidden_place(lat, lng, parent, place_type, name));
        }
    }
}

/// The row after block b's last that a read to `end` takes: the block's end, clamped to `end` before it
/// is narrowed (the last block of 2^32 - 1 rows ends at 2^32).
#[inline]
fn block_end(b: usize, end: u32) -> u32 {
    ((b as u64 + 1) * BLOCK_ROWS as u64).min(u64::from(end)) as u32
}

/// The w bits (at most 32) at bit `bit` of the blocks, which end at `blocks_end`: one 8-byte
/// load, which the footer after the blocks (and the table) always leaves room for. None past the
/// blocks.
#[inline]
fn bits_at(file: &[u8], bit: usize, w: u32, blocks_end: usize) -> Option<u32> {
    if w == 0 {
        return Some(0);
    }
    if bit + w as usize > blocks_end * 8 {
        return None;
    }
    let at = bit >> 3;
    let word = u64::from_le_bytes(file.get(at..at + 8)?.try_into().ok()?);
    Some(((word >> (bit & 7)) & ((1u64 << w) - 1)) as u32)
}

/// The three files' bytes for `nodes` (fixtures and tests), the builder's encoding: the visible
/// nodes stably sorted by their admin cell at `cell_level`, then the hidden ones in their order.
/// Returns the files and each given node's id.
#[cfg(any(test, feature = "fixtures"))]
pub fn encode(nodes: &[PlaceNode], cell_level: u64) -> (PlaceFileBytes, Vec<u32>) {
    let visible = |pn: &PlaceNode| pn._pad1 == 0 && pn.parent_poly_id == NO_DATA;
    let key = |pn: &PlaceNode| (crate::cell_id_at_level(pn.lat as f64, pn.lng as f64, cell_level) >> 32) as u32;
    let mut order: Vec<usize> = (0..nodes.len()).filter(|&i| visible(&nodes[i])).collect();
    order.sort_by_key(|&i| key(&nodes[i]));
    let n_visible = order.len();
    order.extend((0..nodes.len()).filter(|&i| !visible(&nodes[i])));
    let mut ids = vec![0u32; nodes.len()];
    for (id, &i) in order.iter().enumerate() {
        ids[i] = id as u32;
    }
    let rows: Vec<(PlaceNode, u32)> = order.iter().map(|&i| (nodes[i], if visible(&nodes[i]) { key(&nodes[i]) } else { NO_DATA })).collect();
    let files = encode_logical(&rows);
    assert_eq!(files.visible, n_visible as u32);
    (files, ids)
}

/// The three files of a place set.
#[cfg(any(test, feature = "fixtures"))]
pub struct PlaceFileBytes {
    pub cells: Vec<u8>,
    pub nodes: Vec<u8>,
    pub hidden: Vec<u8>,
    pub visible: u32,
}

/// Where place_cells.bin's sections go as CellsEncoder writes them: the keys' blocks, then the
/// keys' directory and footer, the counts, and the samples and footer, which the file holds in
/// that order.
pub(crate) struct CellOuts<'a> {
    pub keys: &'a mut dyn Write,
    pub dir: &'a mut dyn Write,
    pub counts: &'a mut dyn Write,
    pub samples: &'a mut dyn Write,
}

fn refuse(what: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("place files: {what}"))
}

/// place_cells.bin as the builder's encoder writes it (place_files.h CellsEncoder): the cells in
/// key order, each with its first row, then `finish` with the rows. Holds a block of keys.
#[derive(Default)]
pub(crate) struct CellsEncoder {
    keys: offset_index::Encoder,
    n: u32,
    shift: u32,
    last_key: u32,
    last_first: u32,
    acc: u64,
    have: u32,
    bit: u64,
    buf: Vec<u8>,
}

impl CellsEncoder {
    /// The next cell, of key `key`, its rows from `first`; refuses one out of key order, of a
    /// level the first's is not, or without rows.
    pub fn add(&mut self, out: &mut CellOuts, key: u32, first: u32) -> io::Result<()> {
        if self.n == 0 {
            if key == 0 || key.trailing_zeros() + 1 > MAX_CELL_SHIFT {
                return Err(refuse("a cell key of no cell of level 0 to 14"));
            }
            if first != 0 {
                return Err(refuse("the first cell's rows don't start at row 0"));
            }
            self.shift = key.trailing_zeros() + 1;
        } else {
            if key <= self.last_key {
                return Err(refuse("cells out of key order"));
            }
            if first <= self.last_first {
                return Err(refuse("a cell without rows"));
            }
            self.put_count(out, first - self.last_first)?;
        }
        let s = self.shift;
        if key & ((1u32 << s) - 1) != 1 << (s - 1) {
            return Err(refuse("cell keys of two levels"));
        }
        if self.n as usize % SAMPLE_CELLS == 0 {
            let bit = u32::try_from(self.bit).map_err(|_| refuse("place_cells.bin's counts past 2^32 bits"))?;
            out.samples.write_all(&first.to_le_bytes())?;
            out.samples.write_all(&bit.to_le_bytes())?;
        }
        self.keys.add(&mut out.keys, key >> s)?;
        for d in self.keys.directory.drain(..) {
            out.dir.write_all(&d.to_le_bytes())?;
        }
        self.last_key = key;
        self.last_first = first;
        self.n += 1;
        Ok(())
    }

    /// After the last cell, whose rows run to `rows`: the keys' last block, directory and footer,
    /// the counts' last byte and the footer.
    pub fn finish(&mut self, out: &mut CellOuts, rows: u32) -> io::Result<()> {
        if self.n > 0 {
            if rows <= self.last_first {
                return Err(refuse("a last cell without rows"));
            }
            self.put_count(out, rows - self.last_first)?;
        } else if rows > 0 {
            return Err(refuse("visible rows without a cell"));
        }
        if self.have > 0 {
            self.buf.push(self.acc as u8);
        }
        out.counts.write_all(&self.buf)?;
        self.buf.clear();
        self.keys.finish_blocks(&mut out.keys)?;
        for d in self.keys.directory.drain(..) {
            out.dir.write_all(&d.to_le_bytes())?;
        }
        out.dir.write_all(&self.keys.footer())?;
        let counts_at = self.keys.bytes() + 4 * (self.n as u64).div_ceil(offset_index::BLOCK as u64) + offset_index::FOOTER_BYTES as u64;
        let counts_at = u32::try_from(counts_at).map_err(|_| refuse("place_cells.bin's keys past 4 GiB"))?;
        let mut f = [0u8; CELLS_FOOTER_BYTES];
        f[..4].copy_from_slice(&self.n.to_le_bytes());
        f[4..8].copy_from_slice(&rows.to_le_bytes());
        f[8..12].copy_from_slice(&counts_at.to_le_bytes());
        f[12] = self.shift as u8;
        f[16..].copy_from_slice(CELLS_MAGIC);
        out.samples.write_all(&f)
    }

    fn put_bits(&mut self, v: u64, w: u32) {
        self.acc |= v << self.have;
        self.have += w;
        self.bit += u64::from(w);
        while self.have >= 8 {
            self.buf.push(self.acc as u8);
            self.acc >>= 8;
            self.have -= 8;
        }
    }

    fn put_count(&mut self, out: &mut CellOuts, c: u32) -> io::Result<()> {
        let n = 31 - c.leading_zeros();
        self.put_bits(0, n);
        self.put_bits(1, 1);
        self.put_bits(u64::from(c) & ((1u64 << n) - 1), n);
        if self.buf.len() >= 64 {
            out.counts.write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }
}

/// A whole place_cells.bin of cells (key, first row) and `rows` visible rows.
pub(crate) fn encode_cells(cells: &[(u32, u32)], rows: u32) -> io::Result<Vec<u8>> {
    let (mut keys, mut dir, mut counts, mut samples) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let mut enc = CellsEncoder::default();
    {
        let mut out = CellOuts { keys: &mut keys, dir: &mut dir, counts: &mut counts, samples: &mut samples };
        for &(key, first) in cells {
            enc.add(&mut out, key, first)?;
        }
        enc.finish(&mut out, rows)?;
    }
    keys.extend_from_slice(&dir);
    keys.extend_from_slice(&counts);
    keys.extend_from_slice(&samples);
    Ok(keys)
}

/// The cells of a place_cells.bin (each key and first row) and its visible rows, refusing a file
/// the builder's encoder would not write: the strict decoder, which writes the cells again and
/// compares.
pub(crate) fn decode_cells(bytes: &[u8]) -> Result<(Vec<(u32, u32)>, u32), String> {
    let at = bytes.len().checked_sub(CELLS_FOOTER_BYTES).ok_or("shorter than its footer")?;
    let f = &bytes[at..];
    if &f[16..] != CELLS_MAGIC {
        return Err("no PCL1 footer".into());
    }
    let (n, rows, counts_at, shift) = (u32_at(f, 0) as usize, u32_at(f, 4), u32_at(f, 8) as usize, u32::from(f[12]));
    if n > rows as usize || (n > 0 && !(1..=MAX_CELL_SHIFT).contains(&shift)) {
        return Err("a footer the builder doesn't write".into());
    }
    let samples_at = at.checked_sub(n.div_ceil(SAMPLE_CELLS) * SAMPLE_BYTES).ok_or("shorter than its samples")?;
    if counts_at > samples_at {
        return Err("counts past its samples".into());
    }
    let mut keys = Vec::with_capacity(n);
    offset_index::decode(&bytes[..counts_at], |v| keys.push(v))?;
    if keys.len() != n {
        return Err("keys that don't count its cells".into());
    }
    let counts = &bytes[counts_at..samples_at];
    let (mut cells, mut first, mut bit) = (Vec::with_capacity(n), 0u64, 0usize);
    for &v in &keys {
        let key = u64::from(v) << shift | 1 << (shift - 1);
        let key = u32::try_from(key).map_err(|_| "a key past 32 bits")?;
        cells.push((key, u32::try_from(first).map_err(|_| "rows past 2^32")?));
        let (count, bits) = gamma_at(counts, bit).ok_or("a count past 32 bits")?;
        if bit + bits > counts.len() * 8 {
            return Err("counts that end before its cells".into());
        }
        first += u64::from(count);
        bit += bits;
    }
    if first != u64::from(rows) {
        return Err("cells whose rows are not its visible rows".into());
    }
    if encode_cells(&cells, rows).map_err(|e| e.to_string())? != bytes {
        return Err("not the builder's encoding of its cells".into());
    }
    Ok((cells, rows))
}

/// A hidden node as place_hidden.bin holds it: its point's bits, its parent + 1 (0 for a node
/// that labels none), its type and its name (NO_DATA for a label of its polygon's).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HiddenRow {
    pub lat: u32,
    pub lng: u32,
    pub parent: u32,
    pub place_type: u32,
    pub name: u32,
}

/// place_hidden.bin as the builder's encoder writes it (place_files.h HiddenEncoder), given its
/// widths up front: each row in order to `rows`, and the names and the footer, which follow the
/// rows in the file, to `names`. Holds nothing but counts.
pub(crate) struct HiddenEncoder {
    wp: u32,
    wt: u32,
    rows: u32,
    names: u32,
    parent_max: u32,
    type_max: u32,
}

impl HiddenEncoder {
    pub fn new(wp: u32, wt: u32) -> io::Result<HiddenEncoder> {
        if wp > 32 || wt > HIDDEN_TYPE_BITS {
            return Err(refuse("place_hidden.bin's widths past a parent's or a type's"));
        }
        Ok(HiddenEncoder { wp, wt, rows: 0, names: 0, parent_max: 0, type_max: 0 })
    }

    pub fn add(&mut self, rows: &mut dyn Write, names: &mut dyn Write, r: HiddenRow) -> io::Result<()> {
        if width(r.parent) > self.wp || width(r.place_type) > self.wt {
            return Err(refuse("a hidden node past its file's widths"));
        }
        if r.parent == 0 && r.name == NO_DATA {
            return Err(refuse("a hidden node without a name that labels no polygon"));
        }
        if self.rows == u32::MAX {
            return Err(refuse("more than 2^32 - 1 hidden place nodes"));
        }
        let mut row = [0u8; HIDDEN_POINT_BYTES + 8];
        row[..4].copy_from_slice(&r.lat.to_le_bytes());
        row[4..8].copy_from_slice(&r.lng.to_le_bytes());
        row[8..].copy_from_slice(&(u64::from(r.parent) | u64::from(r.place_type) << self.wp).to_le_bytes());
        rows.write_all(&row[..HIDDEN_POINT_BYTES + (self.wp + self.wt).div_ceil(8) as usize])?;
        if r.name != NO_DATA {
            names.write_all(&self.rows.to_le_bytes())?;
            names.write_all(&r.name.to_le_bytes())?;
            self.names += 1;
        }
        self.parent_max = self.parent_max.max(r.parent);
        self.type_max = self.type_max.max(r.place_type);
        self.rows += 1;
        Ok(())
    }

    /// The footer, after the names; refuses widths the rows didn't take.
    pub fn finish(&mut self, names: &mut dyn Write) -> io::Result<()> {
        if width(self.parent_max) != self.wp || width(self.type_max) != self.wt {
            return Err(refuse("place_hidden.bin's widths are not its nodes' largest"));
        }
        let mut f = [0u8; HIDDEN_FOOTER_BYTES];
        f[..4].copy_from_slice(&self.rows.to_le_bytes());
        f[4..8].copy_from_slice(&self.names.to_le_bytes());
        f[8] = self.wp as u8;
        f[9] = self.wt as u8;
        f[12..].copy_from_slice(HIDDEN_MAGIC);
        names.write_all(&f)
    }
}

/// The widths of place_hidden.bin of `rows`: of the largest parent + 1 and type.
pub(crate) fn hidden_widths(rows: &[HiddenRow]) -> (u32, u32) {
    (width(rows.iter().map(|r| r.parent).max().unwrap_or(0)), width(rows.iter().map(|r| r.place_type).max().unwrap_or(0)))
}

/// A whole place_hidden.bin of `rows`.
pub(crate) fn encode_hidden(rows: &[HiddenRow]) -> io::Result<Vec<u8>> {
    let (wp, wt) = hidden_widths(rows);
    let (mut out, mut names) = (Vec::new(), Vec::new());
    let mut enc = HiddenEncoder::new(wp, wt)?;
    for &r in rows {
        enc.add(&mut out, &mut names, r)?;
    }
    enc.finish(&mut names)?;
    out.extend_from_slice(&names);
    Ok(out)
}

/// The rows of a place_hidden.bin and its widths, refusing a file the builder's encoder would not
/// write: the strict decoder, which writes the rows again and compares.
pub(crate) fn decode_hidden(bytes: &[u8]) -> Result<(Vec<HiddenRow>, u32, u32), String> {
    let h = Hidden::read(bytes)?;
    let mut rows = Vec::with_capacity(h.rows as usize);
    let mut j = 0;
    for k in 0..h.rows {
        let (lat, lng, parent, place_type) = h.row(bytes, k as usize).ok_or("a row past the file")?;
        let mut name = NO_DATA;
        if let Some((row, n)) = h.name(bytes, j).filter(|&(row, _)| row == k) {
            (j, name) = (j + 1, n);
            if n == NO_DATA || row != k {
                return Err("a name the builder doesn't write".into());
            }
        }
        rows.push(HiddenRow { lat, lng, parent, place_type, name });
    }
    if j != h.names || hidden_widths(&rows) != (h.wp, h.wt) {
        return Err("names or widths the builder doesn't write".into());
    }
    if encode_hidden(&rows).map_err(|e| e.to_string())? != bytes {
        return Err("not the builder's encoding of its rows".into());
    }
    Ok((rows, h.wp, h.wt))
}

/// The files of nodes in their logical order with their cell keys (NO_DATA for a hidden node), as
/// the builder's encoder writes them. Panics on a set it refuses.
#[cfg(any(test, feature = "fixtures"))]
pub fn encode_logical(rows: &[(PlaceNode, u32)]) -> PlaceFileBytes {
    let (mut cells, mut blocks, mut table) = (Vec::new(), Vec::new(), Vec::new());
    let vis: Vec<&(PlaceNode, u32)> = rows.iter().filter(|(pn, _)| pn._pad1 == 0 && pn.parent_poly_id == NO_DATA).collect();
    assert!(rows[..vis.len()].iter().all(|(pn, _)| pn._pad1 == 0 && pn.parent_poly_id == NO_DATA), "visible nodes first");
    for (row, (_, key)) in vis.iter().enumerate() {
        assert_ne!(*key, NO_DATA);
        if row == 0 || vis[row - 1].1 != *key {
            assert!(row == 0 || vis[row - 1].1 < *key, "cell order");
            cells.push((*key, row as u32));
        }
    }
    for chunk in vis.chunks(BLOCK_ROWS) {
        let grid: Option<Vec<(u32, u32)>> = chunk.iter().map(|(pn, _)| Some((grid_units(pn.lat, LAT_OFFSET)?, grid_units(pn.lng, LNG_OFFSET)?))).collect();
        let (lk, gk): (Vec<u32>, Vec<u32>) = match &grid {
            Some(units) => units.iter().copied().unzip(),
            None => chunk.iter().map(|(pn, _)| (order_key(pn.lat.to_bits()), order_key(pn.lng.to_bits()))).unzip(),
        };
        let (lb, gb) = (*lk.iter().min().unwrap(), *gk.iter().min().unwrap());
        let wl = width(lk.iter().max().unwrap() - lb);
        let wg = width(gk.iter().max().unwrap() - gb);
        let wn = width(chunk.iter().map(|(pn, _)| pn.name_id).max().unwrap());
        let fields: Vec<u32> = chunk
            .iter()
            .map(|(pn, _)| {
                assert!(pn.place_type < 1 << HIDDEN_TYPE_BITS);
                let base = base_rank(pn.place_type);
                let promoted = pn.rank_address != base;
                assert!(!promoted || (pn.rank_address == base + PLACE_NODE_PROMOTION && PROMOTABLE_RANKS.contains(&base)),
                        "a node of rank {} and type {}", pn.rank_address, pn.place_type);
                pn.place_type as u32 | if promoted { PROMOTED_BIT } else { 0 }
            })
            .collect();
        let mask = fields.iter().fold(0u32, |m, &t| m | 1 << t);
        let wt = rank_width(mask);
        table.extend_from_slice(&lb.to_le_bytes());
        table.extend_from_slice(&gb.to_le_bytes());
        table.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
        table.extend_from_slice(&[wl as u8, wg as u8, wn as u8, if grid.is_some() { GRID_K as u8 } else { 0 }]);
        blocks.extend_from_slice(&mask.to_le_bytes());
        let (mut acc, mut n) = (0u64, 0u32);
        let mut put = |v: u32, w: u32| {
            if w == 0 {
                return;
            }
            acc |= (v as u64) << n;
            n += w;
            while n >= 8 {
                blocks.push(acc as u8);
                acc >>= 8;
                n -= 8;
            }
        };
        for (j, (pn, _)) in chunk.iter().enumerate() {
            put(lk[j] - lb, wl);
            put(gk[j] - gb, wg);
            put(rank_of_field(mask, fields[j]), wt);
            put(pn.name_id, wn);
        }
        if n > 0 {
            blocks.push(acc as u8);
        }
    }
    let mut hid = Vec::new();
    for (pn, key) in &rows[vis.len()..] {
        assert_eq!(*key, NO_DATA);
        assert!(pn._pad1 & PLACE_FLAG_HIDDEN != 0 && pn.place_type < 1 << HIDDEN_TYPE_BITS);
        assert_eq!(pn.rank_address, 0, "a hidden node with a rank");
        let label = pn._pad1 & PLACE_FLAG_LABEL_OF != 0;
        assert_eq!(label, pn.parent_poly_id != NO_DATA);
        assert!(label || pn.name_id != NO_DATA, "a hidden node without a name that labels no polygon");
        hid.push(HiddenRow { lat: pn.lat.to_bits(), lng: pn.lng.to_bits(), parent: pn.parent_poly_id.wrapping_add(1), place_type: pn.place_type.into(), name: pn.name_id });
    }
    let hidden = encode_hidden(&hid).expect("hidden nodes the encoder takes");
    let visible = vis.len() as u32;
    blocks.extend_from_slice(&table);
    blocks.extend_from_slice(&visible.to_le_bytes());
    blocks.extend_from_slice(MAGIC);
    PlaceFileBytes { cells: encode_cells(&cells, visible).expect("cells the encoder takes"), nodes: blocks, hidden, visible }
}

#[cfg(test)]
mod tests;
