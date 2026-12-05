//! The arcs unit: arc_vertices.bin's arc blocks unpacked, a slot a unit, and arc_index.bin
//! computed (arc_blocks.rs lays the files out). Decode rebuilds each arc's vertices from its first
//! vertex and its deltas, as an arc block's reader does, to write its box (the extent of those
//! vertices, rounded outward from the first vertex in steps of 16 grid units, in the fewest bytes)
//! when its flags say it has one, and packs each group of deltas at the widths its header byte
//! gives. A slot's offset is where the blocks before it end; arc_index.bin is those offsets and
//! the end of the last block as a fixed index (fixed_index.rs), its blocks written as they
//! fill and its directory, kept in a scratch file meanwhile, after them.
//!
//! Most arcs start where an arc before them ends or starts (rings share their junctions), so an
//! arc's first vertex goes as a ref to one of the endpoints (in e7) of the last WINDOW arcs of
//! its chunk when one is the same point: 0 for none, else 1 + ((gap - 1) << 1 | side), the arc
//! gap arcs back and its first (side 0) or last (side 1) vertex; the encoder takes the least such
//! ref. Only an arc of ref 0 sends its first vertex. The window starts empty with each chunk, so
//! a chunk still decodes alone, and holds WINDOW arcs' endpoints: 64 KiB of decode's heap,
//! bounded by the format. A group's header byte is the one put_arc_groups (arc_blocks.h) gives
//! its deltas at the arc's base width, the short last group's padding to 8 bits included, which
//! decode works out itself; a header the rule doesn't give goes in the chunk's exceptions, by the
//! group's place among the chunk's groups. The device applies the fixed rule and takes the
//! exceptions the host sends (PATCHING.md, "Transport units").

use super::container::{
    bits_at, col, invalid, read_tail, unzigzag, zigzag, Chunk, ColSpec, Input, Out, Pack, Packed, ScratchTable, Section, Source, B, D,
    MAX_CHUNK_BYTES, R,
};
use crate::arc_blocks::{
    first_vertex, ARC_GROUP, BASE_WIDTH_SHIFT, BOX_UNIT, FIRST_BYTES, FIRST_LAT_BITS, GRID_MASK, GRID_STEPS, HAS_BOX, LAT_OFFSET_E7, LNG_OFFSET_E7,
    SECOND_ORDER,
};
use crate::fixed_index;
use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::Path;

pub(super) const MEMBERS: [&str; 2] = ["arc_index.bin", "arc_vertices.bin"];

/// The arcs whose endpoints a first vertex's ref may name: the last WINDOW of its chunk.
pub(super) const WINDOW: usize = 4096;

/// A slot's vertex count; an arc's flags, its first vertex's ref, and its first vertex when the
/// ref is 0; the arcs' deltas; the chunk's header exceptions (each its group's place among the
/// chunk's groups, and its header byte).
pub(super) const SLOTS: [ColSpec; 9] = [col(4, B), col(1, R), col(2, B), col(8, B), col(8, B), col(8, B), col(8, B), col(4, D), col(1, R)];
const COUNT: usize = 0;
const FLAGS: usize = 1;
pub(super) const REF: usize = 2;
const FIRST_LAT: usize = 3;
const FIRST_LNG: usize = 4;
const ZL: usize = 5;
const ZG: usize = 6;
pub(super) const EXC_AT: usize = 7;
const EXC_H: usize = 8;
const SLOT_COLS: usize = 4;
const ARC_COLS: usize = 1 + 2;
const FIRST_COLS: usize = 8 + 8;
const DELTA_COLS: usize = 8 + 8;
const EXC_COLS: usize = 4 + 1;

fn base_width(flags: u8) -> u32 {
    2 * u32::from(flags >> BASE_WIDTH_SHIFT & 15)
}

/// An arc's box (min lng, max lng, max lat) and last vertex, in grid units, from its first vertex
/// and its m zz deltas (first or second order as its flags say), as the readers sum them: mod 2^64,
/// which no block a reader accepts reaches.
fn walk(flags: u8, first: (i64, i64), deltas: impl Iterator<Item = (u64, u64)>) -> ([i64; 3], (i64, i64)) {
    let second = flags & SECOND_ORDER != 0;
    let ((mut lat, mut lng), mut step) = (first, (0i64, 0i64));
    let mut bx = [lng, lng, lat];
    for (zl, zg) in deltas {
        let (dl, dg) = (unzigzag(zl), unzigzag(zg));
        step = if second { (step.0.wrapping_add(dl), step.1.wrapping_add(dg)) } else { (dl, dg) };
        lat = lat.wrapping_add(step.0);
        lng = lng.wrapping_add(step.1);
        bx = [bx[0].min(lng), bx[1].max(lng), bx[2].max(lat)];
    }
    (bx, (lat, lng))
}

/// The bytes of a box's sides of up to `widest`: the fewest of 1 to 4 that hold it.
fn box_width(widest: u64) -> usize {
    (1..4).find(|&w| widest >> (8 * w) == 0).unwrap_or(4)
}

fn bit_width(v: u64) -> u32 {
    64 - v.leading_zeros()
}

/// The header byte put_arc_groups (arc_blocks.h) gives a group of these zz deltas at base width
/// b: each axis at the width of its widest delta and at least b, a short group's two widths
/// padded to 8 bits or more (latitude first, up to b + 15); None when a delta is past b + 15.
fn rule_header(group: &[(u64, u64)], b: u32) -> Option<u8> {
    let (mut wl, mut wg) = (b, b);
    for &(zl, zg) in group {
        wl = wl.max(bit_width(zl));
        wg = wg.max(bit_width(zg));
    }
    if group.len() < ARC_GROUP {
        while wl + wg < 8 {
            if wl - b < 15 {
                wl += 1;
            } else {
                wg += 1;
            }
        }
    }
    (wl - b <= 15 && wg - b <= 15).then(|| ((wl - b) << 4 | (wg - b)) as u8)
}

/// An arc block: its flags, first vertex (grid units), its box when the flags say so (from
/// `walk`, over `deltas`), then its m deltas (`deltas_again`, the same) in groups of ARC_GROUP,
/// each at the widths of the header byte `header` gives for the group's deltas. Its last vertex.
fn pack_arc(
    p: &mut impl Pack,
    flags: u8,
    first: (i32, i32),
    m: u64,
    deltas: impl Iterator<Item = (u64, u64)>,
    mut deltas_again: impl Iterator<Item = (u64, u64)>,
    mut header: impl FnMut(&[(u64, u64)]) -> io::Result<u8>,
) -> io::Result<(i64, i64)> {
    p.byte(flags)?;
    let k = (flags & GRID_MASK) as usize;
    let step = GRID_STEPS[k];
    let (lat0, lng0) = (i64::from(first.0), i64::from(first.1));
    let (lat_u, lng_u) = (lat0 + LAT_OFFSET_E7 / step, lng0 + LNG_OFFSET_E7 / step);
    if !(0..=2 * LAT_OFFSET_E7 / step).contains(&lat_u) || !(0..=2 * LNG_OFFSET_E7 / step).contains(&lng_u) {
        return Err(invalid("an arc's first vertex off the globe"));
    }
    let packed = lat_u as u64 | (lng_u as u64) << FIRST_LAT_BITS[k];
    p.bytes(&packed.to_le_bytes()[..FIRST_BYTES[k]])?;
    let (bx, last) = walk(flags, (lat0, lng0), deltas.take(m as usize));
    if flags & HAS_BOX != 0 {
        // The sides from the first vertex, rounded outward: min <= lng0 <= max and lat0 <= max,
        // so none is negative; i128 as walk's sums wrap.
        let mut d = [0u64; 3];
        for (side, span) in d.iter_mut().zip([lng0 as i128 - bx[0] as i128, bx[1] as i128 - lng0 as i128, bx[2] as i128 - lat0 as i128]) {
            let up = (span + BOX_UNIT as i128 - 1) / BOX_UNIT as i128;
            *side = u32::try_from(up).map_err(|_| invalid("an arc's box past 32 bits"))? as u64;
        }
        let w = box_width(d[0].max(d[1]).max(d[2]));
        p.byte(w as u8)?;
        for side in d {
            p.bytes(&side.to_le_bytes()[..w])?;
        }
    }
    let b = base_width(flags);
    let (mut left, mut group) = (m, [(0u64, 0u64); ARC_GROUP]);
    while left > 0 {
        let c = left.min(ARC_GROUP as u64) as usize;
        for d in group.iter_mut().take(c) {
            *d = deltas_again.next().unwrap_or((0, 0));
        }
        let h = header(&group[..c])?;
        p.byte(h)?;
        let (wl, wg) = (b + u32::from(h >> 4), b + u32::from(h & 15));
        for d in &group[..c] {
            p.bits(d.0, wl)?;
        }
        for d in &group[..c] {
            p.bits(d.1, wg)?;
        }
        p.pad()?;
        left -= c as u64;
    }
    Ok(last)
}

/// An arc block's flags, first vertex, group header bytes and zz deltas, read as the readers read
/// it (arc_blocks.rs arc_head and bit_group); what is wrong with a block they refuse, or with one
/// of more deltas than a chunk holds.
struct Arc {
    flags: u8,
    first: (i32, i32),
    headers: Vec<u8>,
    deltas: Vec<(u64, u64)>,
}

fn unpack(block: &[u8], arc: &mut Arc) -> Result<(), &'static str> {
    let short = "shorter than its head";
    let flags = *block.first().ok_or(short)?;
    let k = (flags & GRID_MASK) as usize;
    arc.flags = flags;
    // On the globe, so in i32 grid units.
    let first = first_vertex(block, k).ok_or("a first vertex off the globe, or a block shorter than its head")?;
    arc.first = (first.0 as i32, first.1 as i32);
    let mut at = 1 + FIRST_BYTES[k];
    if flags & HAS_BOX != 0 {
        let w = usize::from(*block.get(at).ok_or(short)?);
        if !(1..=4).contains(&w) {
            return Err("a box of no width of 1 to 4 bytes");
        }
        at += 1 + 3 * w;
    }
    if at > block.len() {
        return Err(short);
    }
    arc.headers.clear();
    arc.deltas.clear();
    let b = base_width(flags);
    while at < block.len() {
        let h = block[at];
        at += 1;
        let (wl, wg) = (b + u32::from(h >> 4), b + u32::from(h & 15));
        let w = (wl + wg) as usize;
        let rem = block.len() - at;
        let c = if rem >= 2 * w {
            ARC_GROUP
        } else if w < 8 {
            return Err("a short group of fewer than 8 bits a delta");
        } else {
            rem * 8 / w
        };
        let used = (c * w).div_ceil(8);
        if c == 0 || (c < ARC_GROUP && used != rem) {
            return Err("a group its bytes don't hold");
        }
        // Bounded as they are unpacked: deltas of no bits take no bytes of the file.
        if (arc.deltas.len() + c) * DELTA_COLS + (arc.headers.len() + 1) * EXC_COLS > MAX_CHUNK_BYTES - SLOT_COLS - ARC_COLS - FIRST_COLS {
            return Err("more deltas than a chunk holds");
        }
        let g = &block[at..at + used];
        arc.headers.push(h);
        let lng0 = c * wl as usize;
        for i in 0..c {
            arc.deltas.push((bits_at(g, i * wl as usize, wl), bits_at(g, lng0 + i * wg as usize, wg)));
        }
        at += used;
    }
    Ok(())
}

/// The endpoints of the arcs of a chunk so far, as the encoder looks a first vertex up among
/// them: by point (e7), the last arc that starts there and the last that ends there.
#[derive(Default)]
struct Endpoints {
    arcs: u64,
    last_at: HashMap<(i64, i64), [u64; 2]>,
}

impl Endpoints {
    fn clear(&mut self) {
        self.arcs = 0;
        self.last_at.clear();
    }

    /// The least ref to an endpoint at p of the last WINDOW arcs; 0 for none.
    fn find(&self, p: (i64, i64)) -> u64 {
        let Some(seen) = self.last_at.get(&p) else { return 0 };
        let mut best = 0;
        for (side, &arc) in seen.iter().enumerate() {
            if arc == 0 {
                continue;
            }
            let gap = self.arcs - (arc - 1);
            if gap as usize > WINDOW {
                continue;
            }
            let r = 1 + ((gap - 1) << 1 | side as u64);
            if best == 0 || r < best {
                best = r;
            }
        }
        best
    }

    fn push(&mut self, first: (i64, i64), last: (i64, i64)) {
        self.arcs += 1;
        self.last_at.entry(first).or_default()[0] = self.arcs;
        self.last_at.entry(last).or_default()[1] = self.arcs;
    }
}

pub(super) fn encode(w: &mut impl Write, index: &Source, vertices: &Source) -> io::Result<()> {
    let v = vertices.bytes();
    // Each slot's offset, then the end: the fixed index decoded whole on the host.
    let mut offsets = Vec::new();
    fixed_index::decode(index.bytes(), |x| offsets.push(x)).map_err(|e| index.refuse(e))?;
    let Some(&end) = offsets.last() else { return Err(index.refuse("no values, not even the end")) };
    if end as usize != v.len() {
        return Err(index.refuse(format!("ends at {end}, arc_vertices.bin holds {} bytes", v.len())));
    }
    let slots = offsets.len() - 1;
    let offset = |s: usize| offsets[s] as usize;
    let mut sec = Section::new(&SLOTS);
    let (mut at, mut last, mut packed) = (0usize, (0i64, 0i64), Packed::default());
    let mut arc = Arc { flags: 0, first: (0, 0), headers: Vec::new(), deltas: Vec::new() };
    let (mut ends, mut groups, mut exceptions) = (Endpoints::default(), 0u64, Vec::new());
    for s in 0..slots {
        if offset(s) != at {
            return Err(index.refuse(format!("slot {s}'s offset is not where the blocks before it end")));
        }
        let end = offset(s + 1);
        if end < at || end > v.len() {
            return Err(index.refuse(format!("slot {s}'s block ends before it starts or past arc_vertices.bin")));
        }
        let block = &v[at..end];
        if block.is_empty() {
            if sec.unit(w, SLOT_COLS)? {
                (last, groups) = ((0, 0), 0);
                ends.clear();
            }
            sec.push(COUNT, 0);
            continue;
        }
        unpack(block, &mut arc).map_err(|what| vertices.refuse(format!("slot {s}'s block: {what}")))?;
        let m = arc.deltas.len() as u64;
        packed.clear();
        let mut hs = arc.headers.iter().copied();
        let end_vertex = pack_arc(&mut packed, arc.flags, arc.first, m, arc.deltas.iter().copied(), arc.deltas.iter().copied(), |_| Ok(hs.next().unwrap_or(0)))?;
        if packed.bytes != block {
            return Err(vertices.refuse(format!("slot {s}'s block is not as decode writes it back (a box that is not its vertices', or bits set past its deltas)")));
        }
        // The groups whose header the rule doesn't give.
        let b = base_width(arc.flags);
        exceptions.clear();
        for (g, (&h, group)) in arc.headers.iter().zip(arc.deltas.chunks(ARC_GROUP)).enumerate() {
            if rule_header(group, b) != Some(h) {
                exceptions.push((g as u64, h));
            }
        }
        let raw = SLOT_COLS + ARC_COLS + arc.deltas.len() * DELTA_COLS + exceptions.len() * EXC_COLS;
        if sec.unit_up_to(w, raw, raw + FIRST_COLS)? {
            (last, groups) = ((0, 0), 0);
            ends.clear();
        }
        let step = GRID_STEPS[(arc.flags & GRID_MASK) as usize];
        let first = (i64::from(arc.first.0) * step, i64::from(arc.first.1) * step);
        let r = ends.find(first);
        sec.push(COUNT, m + 1);
        sec.push(FLAGS, u64::from(arc.flags));
        sec.push(REF, r);
        if r == 0 {
            sec.grow(FIRST_COLS);
            sec.push(FIRST_LAT, zigzag(i64::from(arc.first.0).wrapping_sub(last.0)));
            sec.push(FIRST_LNG, zigzag(i64::from(arc.first.1).wrapping_sub(last.1)));
        }
        for &(zl, zg) in &arc.deltas {
            sec.push(ZL, zl);
            sec.push(ZG, zg);
        }
        for &(g, h) in &exceptions {
            sec.push(EXC_AT, groups + g);
            sec.push(EXC_H, u64::from(h));
        }
        groups += arc.headers.len() as u64;
        ends.push(first, (end_vertex.0.wrapping_mul(step), end_vertex.1.wrapping_mul(step)));
        last = end_vertex;
        at = end;
    }
    sec.finish(w, &[])
}

/// arc_index.bin being written: a fixed index whose blocks go to the member as they fill and
/// whose directory waits in a scratch file.
struct IndexOut {
    enc: fixed_index::Encoder,
    directory: ScratchTable,
}

impl IndexOut {
    fn add<W: Write>(&mut self, out: &mut Out<W>, v: u32) -> io::Result<()> {
        self.enc.add(out, v)?;
        for d in self.enc.directory.drain(..) {
            self.directory.put(&d.bytes())?;
        }
        Ok(())
    }

    /// The end, the last block, the directory and the footer.
    fn finish<W: Write>(mut self, out: &mut Out<W>, end: u32, buf: &mut Vec<u8>) -> io::Result<()> {
        self.add(out, end)?;
        self.enc.finish_blocks(out)?;
        for d in self.enc.directory.drain(..) {
            self.directory.put(&d.bytes())?;
        }
        let footer = self.enc.footer();
        self.directory.copy_into(out, buf)?;
        out.bytes(&footer)
    }
}

pub(super) fn decode<R: Read, W: Write>(r: &mut Input<R>, chunk: &mut Chunk, outs: &mut [Out<W>], scratch: &Path) -> io::Result<()> {
    let [index, vertices] = outs else { return Err(invalid("an arcs unit without its two members")) };
    let mut ix = IndexOut { enc: fixed_index::Encoder::default(), directory: ScratchTable::create(scratch, MEMBERS[0])? };
    // Each arc of the window's first and last vertex (e7), by its place in the chunk mod WINDOW.
    let mut window = vec![[(0i32, 0i32); 2]; WINDOW];
    while let Some(units) = chunk.read(r, &SLOTS)? {
        let slots = u64::from(units);
        chunk.expect(COUNT, slots, "an arc slot's vertex count")?;
        let buf = &chunk.buf;
        let (mut counts, mut arcs, mut groups, mut deltas) = (chunk.col(COUNT), 0u64, 0u64, 0u64);
        for _ in 0..slots {
            let n = counts.next(buf);
            if n > 0 {
                arcs += 1;
                groups += (n - 1).div_ceil(ARC_GROUP as u64);
                deltas += n - 1;
            }
        }
        for (c, n, what) in [(FLAGS, arcs, "an arc's flags"), (REF, arcs, "an arc's first vertex ref"), (ZL, deltas, "the arcs' deltas"), (ZG, deltas, "the arcs' deltas")] {
            chunk.expect(c, n, what)?;
        }
        let (mut refs, mut misses) = (chunk.col(REF), 0u64);
        for _ in 0..arcs {
            misses += u64::from(refs.next(buf) == 0);
        }
        chunk.expect(FIRST_LAT, misses, "an arc's first vertex")?;
        chunk.expect(FIRST_LNG, misses, "an arc's first vertex")?;
        let n_exc = chunk.col(EXC_AT).len() as u64;
        chunk.expect(EXC_H, n_exc, "a header exception")?;
        if n_exc > groups {
            return Err(invalid(format!("{n_exc} header exceptions for {groups} groups")));
        }
        let (mut counts, mut flags, mut refs, mut first_lat, mut first_lng) = (chunk.col(COUNT), chunk.col(FLAGS), chunk.col(REF), chunk.col(FIRST_LAT), chunk.col(FIRST_LNG));
        let (mut zl, mut zg, mut exc_at, mut exc_h) = (chunk.col(ZL), chunk.col(ZG), chunk.col(EXC_AT), chunk.col(EXC_H));
        // The next exception's group, past every group once there are no more.
        let (mut exc_left, mut group) = (n_exc, 0u64);
        let mut next_exc = if exc_left > 0 { exc_at.next(buf) } else { u64::MAX };
        let (mut last, mut arc_no) = ((0i64, 0i64), 0usize);
        for _ in 0..slots {
            let offset = u32::try_from(vertices.at()).map_err(|_| invalid("arc_vertices.bin past 4 GiB"))?;
            ix.add(index, offset)?;
            let n = counts.next(buf);
            if n == 0 {
                continue;
            }
            let f = flags.next(buf) as u8;
            let step = GRID_STEPS[(f & GRID_MASK) as usize];
            let rf = refs.next(buf);
            let first = if rf == 0 {
                (last.0.wrapping_add(unzigzag(first_lat.next(buf))), last.1.wrapping_add(unzigzag(first_lng.next(buf))))
            } else {
                let (gap, side) = (((rf - 1) >> 1) as usize + 1, ((rf - 1) & 1) as usize);
                if gap > arc_no.min(WINDOW) {
                    return Err(invalid(format!("a first vertex's ref {gap} arcs back, past the {} of its window", arc_no.min(WINDOW))));
                }
                let (lat, lng) = window[(arc_no - gap) % WINDOW][side];
                let (lat, lng) = (i64::from(lat), i64::from(lng));
                if lat % step != 0 || lng % step != 0 {
                    return Err(invalid("a first vertex's ref to an endpoint off the arc's grid"));
                }
                (lat / step, lng / step)
            };
            let first = match (i32::try_from(first.0), i32::try_from(first.1)) {
                (Ok(lat), Ok(lng)) => (lat, lng),
                _ => return Err(invalid("an arc's first vertex past 32 bits")),
            };
            let b = base_width(f);
            let header = |g: &[(u64, u64)]| -> io::Result<u8> {
                let rule = rule_header(g, b);
                let at = group;
                group += 1;
                if at != next_exc {
                    return rule.ok_or_else(|| invalid("a group's delta wider than its arc's base width allows"));
                }
                let h = exc_h.next(buf) as u8;
                if rule == Some(h) {
                    return Err(invalid(format!("a header exception at group {at} that the rule gives")));
                }
                exc_left -= 1;
                next_exc = if exc_left > 0 { exc_at.next(buf) } else { u64::MAX };
                if next_exc <= at {
                    return Err(invalid("header exceptions out of order"));
                }
                Ok(h)
            };
            let (mut zl1, mut zg1) = (zl, zg);
            let ahead = std::iter::from_fn(|| Some((zl1.next(buf), zg1.next(buf))));
            let again = std::iter::from_fn(|| Some((zl.next(buf), zg.next(buf))));
            last = pack_arc(vertices, f, first, n - 1, ahead, again, header)?;
            let e7 = |c: i64| c.wrapping_mul(step) as i32;
            window[arc_no % WINDOW] = [(e7(i64::from(first.0)), e7(i64::from(first.1))), (e7(last.0), e7(last.1))];
            arc_no += 1;
        }
        if exc_left > 0 {
            return Err(invalid(format!("header exceptions past the chunk's {groups} groups")));
        }
    }
    read_tail(r, vertices, &mut chunk.buf)?;
    let end = u32::try_from(vertices.at()).map_err(|_| invalid("arc_vertices.bin past 4 GiB"))?;
    ix.finish(index, end, &mut chunk.buf)
}
