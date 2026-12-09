//! Arc files as the builder writes them (builder/src/arc_blocks.h), for the tests here and, with
//! the `fixtures` feature, for the crates that read them: arcs given as e7 vertices, admin polygon
//! records whose rings are refs to those arcs, and the four files they make.

use crate::arc_blocks::{ARC_GROUP, BASE_WIDTH_SHIFT, BOX_UNIT, FIRST_BYTES, FIRST_LAT_BITS, GRID_STEPS, HAS_BOX, LAT_OFFSET_E7, LNG_OFFSET_E7, SECOND_ORDER};
use crate::exact_pip::{to_e7, PointE7};
use crate::{AdminPolygon, NO_DATA};

/// Runs once on this thread, after the next dataset has been mapped and before its file stamps
/// are checked.
pub fn after_next_index_mapping(hook: impl FnOnce() + 'static) {
    crate::AFTER_INDEX_MAPPING.set(Some(Box::new(hook)));
}

/// An arc block of this many vertices or more carries its box (builder kArcBboxMinVertices).
pub const ARC_BBOX_MIN_VERTICES: usize = 16;
/// A ring of at most this many refs is one chunk without a box (builder kChunkBoxMinRefs).
pub const CHUNK_BOX_MIN_REFS: usize = 8;
/// A longer ring is cut after a ref whose slot's mix64 has REF_CHUNK_CUT_MASK's bits all set once
/// the chunk holds REF_CHUNK_MIN refs, after REF_CHUNK_MAX, and at its end (builder
/// kRefChunkMin, kRefChunkMax, kRefChunkCutMask).
pub const REF_CHUNK_MIN: usize = 4;
pub const REF_CHUNK_MAX: usize = 16;
pub const REF_CHUNK_CUT_MASK: u64 = 7;

/// splitmix64's finalizer, which the builder's chunk cuts hash a slot with.
pub fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    x
}

pub fn zigzag(v: i64) -> u64 {
    ((v as u64) << 1) ^ ((v >> 63) as u64)
}

pub fn put_varint(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// The point (lat, lng) in degrees on the e7 grid.
pub fn e7(lat: f64, lng: f64) -> PointE7 {
    PointE7 { lat: to_e7(lat), lng: to_e7(lng) }
}

/// A ring's ref to an arc slot, the arc walked backwards when `reversed`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ref {
    pub slot: u32,
    pub reversed: bool,
}

impl Ref {
    pub fn fwd(slot: u32) -> Self {
        Ref { slot, reversed: false }
    }

    pub fn rev(slot: u32) -> Self {
        Ref { slot, reversed: true }
    }
}

/// The extent in e7 units of an arc's vertices as its block stores them, along the three sides a
/// chunk's box keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArcExtent {
    pub min_lng: i32,
    pub max_lng: i32,
    pub max_lat: i32,
}

impl ArcExtent {
    pub const EMPTY: ArcExtent = ArcExtent { min_lng: i32::MAX, max_lng: i32::MIN, max_lat: i32::MIN };

    pub fn of(vertices: &[PointE7]) -> ArcExtent {
        let mut b = ArcExtent::EMPTY;
        for v in vertices {
            b.add(ArcExtent { min_lng: v.lng as i32, max_lng: v.lng as i32, max_lat: v.lat as i32 });
        }
        b
    }

    pub fn add(&mut self, o: ArcExtent) {
        self.min_lng = self.min_lng.min(o.min_lng);
        self.max_lng = self.max_lng.max(o.max_lng);
        self.max_lat = self.max_lat.max(o.max_lat);
    }
}

fn bit_width(v: u64) -> u32 {
    64 - v.leading_zeros()
}

/// The deltas of `units` (grid units) as zz values, first-order (Δ) or second-order (Δ minus the Δ
/// before it, 0 before the first), as the builder's arc_deltas.
fn arc_deltas(units: &[(i64, i64)], second_order: bool) -> (Vec<u64>, Vec<u64>) {
    let (mut zl, mut zg, mut prev) = (Vec::new(), Vec::new(), (0i64, 0i64));
    for e in units.windows(2) {
        let (dl, dg) = (e[1].0 - e[0].0, e[1].1 - e[0].1);
        zl.push(zigzag(if second_order { dl - prev.0 } else { dl }));
        zg.push(zigzag(if second_order { dg - prev.1 } else { dg }));
        prev = (dl, dg);
    }
    (zl, zg)
}

/// The base width (even, at most 30) of zz deltas, as the builder's arc_base_width.
pub fn base_width(zl: &[u64], zg: &[u64]) -> u32 {
    let widest = zl.iter().chain(zg).map(|&z| bit_width(z)).max().unwrap_or(0);
    assert!(widest <= 45, "a delta past 45 bits");
    2 * ((widest.saturating_sub(15) + 1) / 2)
}

/// An arc's delta groups at base width `b`, as the builder's put_arc_groups packs them.
pub fn pack_groups(zl: &[u64], zg: &[u64], b: u32) -> Vec<u8> {
    let mut out = Vec::new();
    for (gl, gg) in zl.chunks(ARC_GROUP).zip(zg.chunks(ARC_GROUP)) {
        let mut wl = gl.iter().map(|&z| bit_width(z)).max().unwrap_or(0).max(b);
        let mut wg = gg.iter().map(|&z| bit_width(z)).max().unwrap_or(0).max(b);
        if gl.len() < ARC_GROUP {
            while wl + wg < 8 {
                if wl - b < 15 {
                    wl += 1;
                } else {
                    wg += 1;
                }
            }
        }
        out.push(((wl - b) << 4 | (wg - b)) as u8);
        let (mut acc, mut n) = (0u128, 0u32);
        for (&z, w) in gl.iter().map(|z| (z, wl)).chain(gg.iter().map(|z| (z, wg))) {
            acc |= u128::from(z & ((1u64 << w) - 1)) << n;
            n += w;
            while n >= 8 {
                out.push(acc as u8);
                acc >>= 8;
                n -= 8;
            }
        }
        if n > 0 {
            out.push(acc as u8);
        }
    }
    out
}

/// The grid step, in e7 units, of grid index k (builder kGridSteps: 1, 100, 1000, 2000).
pub fn grid_step(k: u8) -> i64 {
    GRID_STEPS[k as usize]
}

/// An arc block's flags byte and first vertex (grid units, on the globe) as the builder writes
/// them: the flags, then lat + 90 degrees | (lng + 180 degrees) << FIRST_LAT_BITS[k] in
/// FIRST_BYTES[k] bytes.
pub fn head_bytes(flags: u8, lat: i64, lng: i64) -> Vec<u8> {
    let k = (flags & 3) as usize;
    let step = GRID_STEPS[k];
    let (lat_u, lng_u) = (lat + LAT_OFFSET_E7 / step, lng + LNG_OFFSET_E7 / step);
    assert!((0..=2 * LAT_OFFSET_E7 / step).contains(&lat_u) && (0..=2 * LNG_OFFSET_E7 / step).contains(&lng_u), "a first vertex off the globe");
    let packed = lat_u as u64 | (lng_u as u64) << FIRST_LAT_BITS[k];
    let mut out = vec![flags];
    out.extend(&packed.to_le_bytes()[..FIRST_BYTES[k]]);
    out
}

/// A box's bytes as the builder writes them: the width W (the fewest of 1 to 4 bytes that hold
/// the sides) and the sides d0, d1, d2 (`sides`), W bytes each.
pub fn box_bytes(sides: [u64; 3]) -> Vec<u8> {
    let widest = sides[0].max(sides[1]).max(sides[2]);
    let w = (1..4).find(|&w| widest >> (8 * w) == 0).unwrap_or(4);
    let mut out = vec![w as u8];
    for d in sides {
        out.extend(&d.to_le_bytes()[..w]);
    }
    out
}

/// The arc block of `vertices` (e7 units, each a multiple of grid_step(k), on the globe, at least
/// one), with the box of its vertices when `boxed`, its deltas first- or second-order whichever
/// takes fewer bytes (first on a tie), as the builder's encode_arc.
pub fn encode_arc(k: u8, vertices: &[PointE7], boxed: bool) -> Vec<u8> {
    assert!(k <= 3 && !vertices.is_empty());
    let step = grid_step(k);
    let unit = |c: i64| {
        assert_eq!(c % step, 0, "a vertex off the grid of {step} e7");
        i32::try_from(c / step).expect("a coordinate past i32 grid units")
    };
    let units: Vec<(i64, i64)> = vertices.iter().map(|v| (unit(v.lat) as i64, unit(v.lng) as i64)).collect();
    let pick = |second: bool| {
        let (zl, zg) = arc_deltas(&units, second);
        let b = base_width(&zl, &zg);
        (pack_groups(&zl, &zg, b), b)
    };
    let ((first, b1), (second, b2)) = (pick(false), pick(true));
    let second_order = second.len() < first.len();
    let (groups, b) = if second_order { (second, b2) } else { (first, b1) };
    let flags = k | if second_order { SECOND_ORDER } else { 0 } | ((b / 2) as u8) << BASE_WIDTH_SHIFT | if boxed { HAS_BOX } else { 0 };
    let (lat0, lng0) = units[0];
    let mut out = head_bytes(flags, lat0, lng0);
    if boxed {
        let pts: Vec<PointE7> = units.iter().map(|&(lat, lng)| PointE7 { lat, lng }).collect();
        let bx = ArcExtent::of(&pts);
        let up = |span: i64| (span as u64).div_ceil(BOX_UNIT as u64);
        out.extend(box_bytes([up(lng0 - bx.min_lng as i64), up(bx.max_lng as i64 - lng0), up(bx.max_lat as i64 - lat0)]));
    }
    out.extend(groups);
    out
}

/// An arc block of grid index `k`, first vertex `first` (grid units, on the globe) and
/// first-order `deltas` (grid units), packed at the narrowest base width as given: no range check
/// of the vertices after the first, for blocks a decoder must refuse.
pub fn arc_block_of_deltas(k: u8, first: (i64, i64), deltas: &[(i64, i64)]) -> Vec<u8> {
    let zl: Vec<u64> = deltas.iter().map(|d| zigzag(d.0)).collect();
    let zg: Vec<u64> = deltas.iter().map(|d| zigzag(d.1)).collect();
    let b = base_width(&zl, &zg);
    let mut out = head_bytes(k | ((b / 2) as u8) << BASE_WIDTH_SHIFT, first.0, first.1);
    out.extend(pack_groups(&zl, &zg, b));
    out
}

/// A ring block's chunks as they are written, one after another: what the next chunk's box (in
/// steps of 1024 e7) and first ref are coded against (builder RingBlockWriter).
#[derive(Default)]
pub struct RingBlockWriter {
    steps: [i64; 3],
    first: i64,
}

impl RingBlockWriter {
    /// One chunk of `refs`, boxed by `bbox` (e7, rounded outward to steps of 1024 as it is written)
    /// when `boxed`, the last of its ring when `last`.
    pub fn chunk(&mut self, refs: &[Ref], boxed: bool, bbox: ArcExtent, last: bool, out: &mut Vec<u8>) {
        put_varint((refs.len() as u64) << 2 | (boxed as u64) << 1 | last as u64, out);
        if boxed {
            let unit = crate::arc_blocks::CHUNK_BOX_UNIT;
            let steps = [(bbox.min_lng as i64).div_euclid(unit), (bbox.max_lng as i64 + unit - 1).div_euclid(unit), (bbox.max_lat as i64 + unit - 1).div_euclid(unit)];
            for (s, was) in steps.iter().zip(self.steps) {
                put_varint(zigzag(s - was), out);
            }
            self.steps = steps;
        }
        put_varint(zigzag(refs[0].slot as i64 - self.first) << 1 | refs[0].reversed as u64, out);
        self.first = refs[0].slot as i64;
        let mut body = Vec::new();
        for w in refs.windows(2) {
            put_varint(zigzag(w[1].slot as i64 - w[0].slot as i64) << 1 | w[1].reversed as u64, &mut body);
        }
        if boxed {
            put_varint(body.len() as u64, out);
        }
        out.extend(body);
    }

    /// One ring's chunks as the builder cuts them, a boxed chunk spanning `box_of` each of its arcs
    /// (the builder's: the extent of the arc's vertices as the dir stores them).
    pub fn ring(&mut self, refs: &[Ref], box_of: &impl Fn(u32) -> ArcExtent, out: &mut Vec<u8>) {
        let mut chunk = |w: &mut Self, refs: &[Ref], boxed: bool, last: bool| {
            let mut b = ArcExtent::EMPTY;
            refs.iter().for_each(|r| b.add(box_of(r.slot)));
            w.chunk(refs, boxed, b, last, out);
        };
        if refs.len() <= CHUNK_BOX_MIN_REFS {
            chunk(self, refs, false, true);
            return;
        }
        let mut first = 0;
        for i in 0..refs.len() {
            let count = i - first + 1;
            let cut = count == REF_CHUNK_MAX || (count >= REF_CHUNK_MIN && mix64(refs[i].slot as u64) & REF_CHUNK_CUT_MASK == REF_CHUNK_CUT_MASK);
            if i + 1 == refs.len() || cut {
                chunk(self, &refs[first..=i], true, i + 1 == refs.len());
                first = i + 1;
            }
        }
    }
}

/// A ring block of one ring.
pub fn encode_ring(refs: &[Ref], box_of: impl Fn(u32) -> ArcExtent) -> Vec<u8> {
    encode_ring_block(&[refs.to_vec()], box_of)
}

/// A ring block of these rings, the outer first: each chunk coded against the one before it.
pub fn encode_ring_block(rings: &[Vec<Ref>], box_of: impl Fn(u32) -> ArcExtent) -> Vec<u8> {
    let (mut w, mut out) = (RingBlockWriter::default(), Vec::new());
    for r in rings {
        w.ring(r, &box_of, &mut out);
    }
    out
}

/// A record's 16 bytes as admin_polygons.bin stores it.
pub fn record_bytes(p: &AdminPolygon) -> Vec<u8> {
    p.record_bytes().to_vec()
}

/// A record with every field but the name, level, area and rank at 0, for `ArcFixture::polygon`
/// to give its rings; its rank is `default_rank`'s.
pub fn record(name_id: u32, admin_level: u8, area: f32) -> AdminPolygon {
    AdminPolygon {
        ring_offset: 0, ring_bytes: 0, name_id, admin_level, place_type_override: 0, rank_address: default_rank(admin_level, 0),
        area, country_code: 0, secondary_part: false,
    }
}

/// The rank_address the builder gives a polygon that nothing nests, contains or links, outside
/// any country's own ranks (address-levels.json): a boundary its level's, a place area (level 15)
/// its place type's, a postal area (POSTCODE_AREA_LEVEL) 0.
pub fn default_rank(admin_level: u8, place_type_override: u8) -> u8 {
    match (admin_level, place_type_override) {
        (2..=12, _) => 2 * admin_level,
        (15, 1..=3) => 16,
        (15, 4 | 13) => 20,
        (15, 5) => 24,
        (15, 6) => 22,
        (15, 10 | 11) => 12,
        (15, 12) => 18,
        (15, 14) => 14,
        (15, 15) => 25,
        _ => 0,
    }
}

/// The area the builder stores for a polygon's rings (the outer, then its holes): each ring's
/// exact shoelace, the holes taken off (none below 0), in square degrees.
pub fn exact_area(rings: &[Vec<PointE7>]) -> f32 {
    let twice = |r: &Vec<PointE7>| -> i128 {
        let n = r.len();
        (0..n).map(|a| {
            let b = (a + n - 1) % n;
            r[b].lat as i128 * r[a].lng as i128 - r[a].lat as i128 * r[b].lng as i128
        }).sum::<i128>().abs()
    };
    let mut area2 = rings.first().map_or(0, twice);
    for r in rings.iter().skip(1) {
        area2 -= twice(r);
    }
    (area2.max(0) as f64 * 0.5e-14) as f32
}

/// Admin polygons and the arcs their rings are made of, in slot order.
#[derive(Default)]
pub struct ArcFixture {
    arcs: Vec<Vec<u8>>,
    polygons: Vec<(AdminPolygon, Vec<Vec<Ref>>)>,
}

impl ArcFixture {
    pub fn new() -> Self {
        Self::default()
    }

    /// An arc of `vertices`, boxed from ARC_BBOX_MIN_VERTICES on as the builder boxes one; its
    /// slot.
    pub fn arc(&mut self, k: u8, vertices: &[PointE7]) -> u32 {
        self.arc_block(encode_arc(k, vertices, vertices.len() >= ARC_BBOX_MIN_VERTICES))
    }

    /// An arc slot holding `block` as given; its slot.
    pub fn arc_block(&mut self, block: Vec<u8>) -> u32 {
        self.arcs.push(block);
        self.arcs.len() as u32 - 1
    }

    /// A dead arc slot: an empty block.
    pub fn dead_arc(&mut self) -> u32 {
        self.arc_block(Vec::new())
    }

    /// The extent of slot `slot`'s stored vertices; empty for a dead slot and a block that
    /// doesn't decode.
    pub fn extent(&self, slot: u32) -> ArcExtent {
        let block = self.arcs.get(slot as usize).map_or(&[][..], |b| &b[..]);
        let mut e = ArcExtent::EMPTY;
        match crate::arc_blocks::arc_vertices(block, |v| e.add(ArcExtent::of(&[v]))) {
            Some(_) => e,
            None => ArcExtent::EMPTY,
        }
    }

    /// A polygon whose rings, outer first, are the refs given (none: a polygon without rings).
    /// The record's ring_offset and ring_bytes are set from them; its slot.
    pub fn polygon(&mut self, record: AdminPolygon, rings: &[Vec<Ref>]) -> u32 {
        self.polygons.push((record, rings.to_vec()));
        self.polygons.len() as u32 - 1
    }

    /// A polygon whose closed rings (outer first) are each one arc at grid k; its slot.
    pub fn ring_polygon(&mut self, record: AdminPolygon, k: u8, rings: &[Vec<PointE7>]) -> u32 {
        let refs: Vec<Vec<Ref>> = rings.iter().map(|r| vec![Ref::fwd(self.arc(k, r))]).collect();
        self.polygon(record, &refs)
    }

    /// A polygon slot's tombstone: no rings and no name.
    pub fn tombstone(&mut self) -> u32 {
        self.polygon(AdminPolygon { name_id: NO_DATA, ..record(0, 0, 0.0) }, &[])
    }

    /// The arc slots, dead ones included.
    pub fn arc_slots(&self) -> usize {
        self.arcs.len()
    }

    /// arc_index.bin: each slot's block offset, then the end, as a fixed index.
    pub fn arc_index(&self) -> Vec<u8> {
        let mut offset = 0u32;
        let mut offsets = Vec::with_capacity(self.arcs.len() + 1);
        for block in &self.arcs {
            offsets.push(offset);
            offset += block.len() as u32;
        }
        offsets.push(offset);
        crate::fixed_index::encode(&offsets).expect("offsets ascend")
    }

    pub fn arc_vertices(&self) -> Vec<u8> {
        self.arcs.iter().flat_map(|block| block.iter().copied()).collect()
    }

    /// The ring block of each polygon, in slot order, each chunk boxed by its arcs' extents.
    pub fn ring_blocks(&self) -> Vec<Vec<u8>> {
        self.polygons.iter().map(|(_, rings)| encode_ring_block(rings, |slot| self.extent(slot))).collect()
    }

    /// Each polygon's record as written: its ring block's offset and length in admin_rings.bin
    /// (a tombstone's empty block at the running offset).
    pub fn records(&self) -> Vec<AdminPolygon> {
        let mut offset = 0u32;
        self.polygons.iter().zip(self.ring_blocks()).map(|((record, _), block)| {
            let written = AdminPolygon { ring_offset: offset, ring_bytes: block.len() as u32, ..*record };
            offset += block.len() as u32;
            written
        }).collect()
    }

    /// admin_polygons.bin and admin_ring_index.bin of the records (lib.rs admin_polygon_files).
    pub fn polygon_files(&self) -> (Vec<u8>, Vec<u8>) {
        let rings: usize = self.ring_blocks().iter().map(Vec::len).sum();
        crate::admin_polygon_files(&self.records(), rings as u64)
    }

    /// admin_polygons.bin, admin_ring_index.bin, admin_rings.bin, arc_index.bin and
    /// arc_vertices.bin, by name.
    pub fn files(&self) -> [(&'static str, Vec<u8>); 5] {
        let (polygons, ring_index) = self.polygon_files();
        [
            ("admin_polygons.bin", polygons),
            (crate::ADMIN_RING_INDEX_FILE, ring_index),
            ("admin_rings.bin", self.ring_blocks().concat()),
            ("arc_index.bin", self.arc_index()),
            ("arc_vertices.bin", self.arc_vertices()),
        ]
    }
}
