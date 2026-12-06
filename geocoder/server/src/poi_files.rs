//! The POI files as the builder writes them (builder/src/poi_files.h, which lays the format out):
//! poi_records.bin as R2, a 27-byte row per record whose combo (category, tier, flags, importance,
//! polygon) and postcode are indexes into two dictionaries after the rows, and poi_vertices.bin as
//! V2, each polygon's block of bit-packed vertices. A record reads from its row and the
//! dictionaries, which load holds; a polygon decodes from its block alone.

use crate::{vertex_scale, FileBytes, NodeCoord, PoiRecord, NO_DATA};

pub(crate) const RECORDS_FILE: &str = "poi_records.bin";
pub(crate) const VERTICES_FILE: &str = "poi_vertices.bin";
pub(crate) const MAGIC: &[u8; 4] = b"POR2";
pub(crate) const ROW_BYTES: usize = 27;
const COMBO_BYTES: usize = 5;
const POSTCODE_BYTES: usize = 4;
pub(crate) const FOOTER_BYTES: usize = 24;
const DICT_MAX: usize = 0xFFFF;
const NO_POLY: u32 = 0xFF_FFFF;
const NO_POSTCODE: usize = 0xFFFF;
/// The zero bytes after the last block, for the decoder's 8-byte loads.
pub(crate) const VERTEX_PAD: usize = 8;
/// The encoding of f32 places (builder/src/types.h F32_EXACT): each coordinate's place among the
/// f32s less the bbox minimum's, the exact outlines no grid keeps.
pub(crate) const F32_EXACT: u8 = 4;
/// The block tag bit of F32_EXACT, on encoding 3's bits: its vertices are u32 as 3's are.
const TAG_F32: u8 = 8;
/// The place of f32::MAX: a block's bounds stop there.
const MAX_PLACE: i64 = 0x7F7F_FFFF;

/// An f32's place among the f32s in order, -0 and 0 alike (builder/src/vertex_pack.h f32_place).
#[inline(always)]
pub(crate) fn f32_place(f: f32) -> i64 {
    let b = f.to_bits();
    if b & 0x8000_0000 != 0 { -i64::from(b & 0x7FFF_FFFF) } else { i64::from(b) }
}

/// The f32 at a place (f32_at_place).
#[inline(always)]
fn f32_at_place(place: i64) -> f32 {
    f32::from_bits(if place < 0 { 0x8000_0000 | (place.unsigned_abs() as u32) } else { place as u32 })
}

#[inline(always)]
fn u16_at(b: &[u8], at: usize) -> u16 {
    u16::from_le_bytes([b[at], b[at + 1]])
}
#[inline(always)]
fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

/// poi_records.bin: its rows in place, its dictionaries held.
pub struct PoiRecords {
    file: FileBytes,
    rows: u32,
    combos: Vec<[u8; COMBO_BYTES]>,
    postcodes: Vec<u32>,
    /// The footer's logical vertex stream: the bytes every polygon's header and vertices take as
    /// the builder holds them, which bounds any one block's vertices.
    logical_vertex_bytes: u64,
}

impl PoiRecords {
    pub fn open(file: FileBytes) -> Result<PoiRecords, String> {
        let b = file.as_slice();
        if b.len() < FOOTER_BYTES {
            return Err("not R2 (shorter than its footer)".into());
        }
        let f = &b[b.len() - FOOTER_BYTES..];
        if &f[20..24] != MAGIC {
            return Err("not R2".into());
        }
        let (rows, combos, postcodes) = (u32_at(f, 0), u32_at(f, 4) as usize, u32_at(f, 8) as usize);
        let logical_vertex_bytes = u64::from_le_bytes(f[12..20].try_into().unwrap());
        if combos > DICT_MAX || postcodes > DICT_MAX {
            return Err("a dictionary of more than 65535 entries".into());
        }
        let rows_end = rows as usize * ROW_BYTES;
        let size = rows_end + combos * COMBO_BYTES + postcodes * POSTCODE_BYTES + FOOTER_BYTES;
        if size != b.len() {
            return Err(format!("{} bytes, its footer gives {size}", b.len()));
        }
        let c = &b[rows_end..rows_end + combos * COMBO_BYTES];
        let p = &b[rows_end + combos * COMBO_BYTES..b.len() - FOOTER_BYTES];
        let combos = c.chunks_exact(COMBO_BYTES).map(|e| e.try_into().unwrap()).collect();
        let postcodes = p.chunks_exact(POSTCODE_BYTES).map(|e| u32::from_le_bytes(e.try_into().unwrap())).collect();
        Ok(PoiRecords { file, rows, combos, postcodes, logical_vertex_bytes })
    }

    /// The records, tombstones included.
    pub fn len(&self) -> u32 {
        self.rows
    }

    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Record idx, a tombstone included (name_id NO_DATA); None past the last, or where its row
    /// names a dictionary entry the file lacks.
    #[inline]
    pub fn record(&self, idx: u32) -> Option<PoiRecord> {
        if idx >= self.rows {
            return None;
        }
        let at = idx as usize * ROW_BYTES;
        let b: &[u8; ROW_BYTES] = self.file.as_slice()[at..at + ROW_BYTES].try_into().unwrap();
        let c = self.combos.get(u16_at(b, 25) as usize)?;
        let postcode = u16_at(b, 23) as usize;
        let parent_postcode_id = if postcode == NO_POSTCODE { NO_DATA } else { *self.postcodes.get(postcode)? };
        let poly = b[20] as u32 | (b[21] as u32) << 8 | (b[22] as u32) << 16;
        Some(PoiRecord {
            lat: f32::from_le_bytes(b[0..4].try_into().unwrap()),
            lng: f32::from_le_bytes(b[4..8].try_into().unwrap()),
            vertex_offset: if c[4] != 0 { u32_at(b, 8) } else { NO_DATA },
            name_id: u32_at(b, 12),
            category: c[0],
            tier: c[1],
            flags: c[2],
            importance: c[3],
            parent_street_id: u32_at(b, 16),
            parent_postcode_id,
            parent_poly_id: if poly == NO_POLY { NO_DATA } else { poly },
        })
    }
}

/// A V2 block's header.
struct Block {
    encoding: u8,
    closed: bool,
    m: usize,
    bmin_lat: f64,
    bmin_lng: f64,
    wl: u32,
    wg: u32,
    /// Where its vertices start, and their bytes.
    at: usize,
    payload: usize,
}

fn varint(v: &[u8], at: &mut usize) -> Option<u64> {
    let mut x = 0u64;
    for i in 0..5 {
        let c = *v.get(*at)?;
        *at += 1;
        x |= ((c & 0x7f) as u64) << (7 * i);
        if c & 0x80 == 0 {
            return Some(x);
        }
    }
    None
}

fn unzigzag(z: u64) -> i64 {
    (z >> 1) as i64 ^ -((z & 1) as i64)
}

/// The block of polygon record rec, or None: a point, a block whose vertices run past the file's
/// pad, or one whose logical bytes (its header and vertices as the builder holds them) run past
/// the footer's whole vertex stream, `logical` bytes. The builder's blocks never do, and vertices
/// of no bits take no bytes of the file, so only the stream bounds a corrupt count of them.
fn block(v: &[u8], rec: &PoiRecord, logical: u64) -> Option<Block> {
    if !rec.is_polygon() {
        return None;
    }
    let start = rec.vertex_offset as usize;
    block_from(v.get(start..)?, start as u64, v.len() as u64, rec, logical)
}

/// block() from the block's first bytes, `head` (to the file's end, or HEAD_BYTES of them, as many
/// as its header can take), `start` bytes into a file of `file_len` bytes.
fn block_from(head: &[u8], start: u64, file_len: u64, rec: &PoiRecord, logical: u64) -> Option<Block> {
    let mut at = 0;
    let tag = *head.get(at)?;
    at += 1;
    let m = varint(head, &mut at)? as usize;
    let bits = |rec_bits: u32, d: u64| -> Option<f64> {
        let b = i32::try_from(rec_bits as i32 as i64 + unzigzag(d)).ok()?;
        Some(f32::from_bits(b as u32) as f64)
    };
    let bmin_lat = bits(rec.lat.to_bits(), varint(head, &mut at)?)?;
    let bmin_lng = bits(rec.lng.to_bits(), varint(head, &mut at)?)?;
    let (wl, wg) = (*head.get(at)? as u32, *head.get(at + 1)? as u32);
    at += 2;
    let wide = tag & 3 == 3;
    let encoding = if tag & TAG_F32 != 0 { F32_EXACT } else { tag & 3 };
    let max = if wide { 32 } else { 16 };
    let vertices = m as u64 + (tag & 4 != 0) as u64;
    let vertex_bytes = if wide { 8 } else { 4 };
    if tag > 15 || (tag & TAG_F32 != 0 && !wide) || m == 0 || wl > max || wg > max || vertices > u32::MAX as u64
        || 10 + vertices * vertex_bytes > logical
    {
        return None;
    }
    let payload = (m as u64 * (wl + wg) as u64).div_ceil(8);
    let at = start + at as u64;
    if at + payload + VERTEX_PAD as u64 > file_len {
        return None;
    }
    Some(Block { encoding, closed: tag & 4 != 0, m, bmin_lat, bmin_lng, wl, wg, at: usize::try_from(at).ok()?, payload: payload as usize })
}

/// The most bytes a block's header takes: its tag, three varints of up to 5 bytes and the widths.
const HEAD_BYTES: usize = 18;
/// The bytes of a block the first read of it from a VertexFile takes: its header and, for most
/// POIs, every vertex (a footprint or a park of up to about 190 vertices).
const FIRST_READ_BYTES: usize = 512;
/// The bytes of a block's vertices each later read takes.
const WINDOW_BYTES: usize = 64 * 1024;
/// The bytes from the first byte of a vertex's bits that its decoding reads (two 8-byte loads,
/// the second from the byte its longitude starts in, at most 4 bytes on).
const VERTEX_READ_BYTES: usize = 16;
// The first read takes a header and the first vertex.
const _: () = assert!(FIRST_READ_BYTES >= HEAD_BYTES + VERTEX_READ_BYTES);

/// poi_vertices.bin open for reads at an offset (pread), beside its mapping. Under a tight memory
/// cap the reverse lookup reads POI outlines this way (PoiRecords::polygon_block_in), so the
/// process holds no page tables for the file however much of it its lookups read: a lookup set
/// spread over the planet reads all of the max preset's exact outlines, a GiB of them, which read
/// through the mapping cost 2 MiB of page tables. A read a block costs time a mapping doesn't:
/// a lookup of max reads some 850 blocks.
pub struct VertexFile {
    file: std::fs::File,
    len: u64,
    /// The reads made of it.
    #[cfg(test)]
    reads: std::sync::atomic::AtomicUsize,
}

impl VertexFile {
    pub fn open(path: &str) -> std::io::Result<VertexFile> {
        let file = std::fs::File::open(path)?;
        let len = file.metadata()?.len();
        Ok(VertexFile {
            file,
            len,
            #[cfg(test)]
            reads: Default::default(),
        })
    }

    /// Fills `buf` from `at` on, the bytes past the file's end zero: false on a read error, or
    /// where the file ends short of its length at open.
    fn read(&self, buf: &mut [u8], at: u64) -> bool {
        #[cfg(test)]
        self.reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut done = 0;
        while done < buf.len() {
            match read_at(&self.file, &mut buf[done..], at + done as u64) {
                Ok(0) if at + (done as u64) < self.len => return false,
                Ok(0) => break,
                Ok(n) => done += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return false,
            }
        }
        buf[done..].fill(0);
        true
    }
}

#[cfg(unix)]
fn read_at(file: &std::fs::File, buf: &mut [u8], at: u64) -> std::io::Result<usize> {
    std::os::unix::fs::FileExt::read_at(file, buf, at)
}

#[cfg(windows)]
fn read_at(file: &std::fs::File, buf: &mut [u8], at: u64) -> std::io::Result<usize> {
    std::os::windows::fs::FileExt::seek_read(file, buf, at)
}

impl PoiRecords {
    /// The polygon of record rec, decoded from its block in poi_vertices.bin: None for a point or
    /// a block that can't be read (block()).
    pub fn polygon(&self, vertices: &FileBytes, rec: &PoiRecord) -> Option<Vec<NodeCoord>> {
        self.polygon_block(vertices, rec)?.read(|v| v.collect())
    }

    /// The polygon of record rec as its block in poi_vertices.bin holds it, each vertex decoded
    /// where it is read: None for a point or a block that can't be read (block()). A reader of a
    /// whole outline this way holds none of it (an exact outline runs to a million vertices).
    pub fn polygon_block<'a>(&self, vertices: &'a FileBytes, rec: &PoiRecord) -> Option<PolygonBlock<'a>> {
        let b = block(vertices.as_slice(), rec, self.logical_vertex_bytes)?;
        Some(PolygonBlock::new(&b, Source::InPlace(&vertices.as_slice()[b.at..])))
    }

    /// polygon_block from the file itself (VertexFile) rather than the mapping, a read at a time:
    /// one for the header and the vertices of most blocks, a window at a time for the rest. None
    /// too where a read fails.
    pub fn polygon_block_in<'a>(&self, file: &'a VertexFile, rec: &PoiRecord) -> Option<PolygonBlock<'a>> {
        if !rec.is_polygon() {
            return None;
        }
        let start = u64::from(rec.vertex_offset);
        let mut first = [0u8; FIRST_READ_BYTES];
        if start >= file.len || !file.read(&mut first, start) {
            return None;
        }
        let head = &first[..FIRST_READ_BYTES.min((file.len - start) as usize)];
        let b = block_from(head, start, file.len, rec, self.logical_vertex_bytes)?;
        let skip = (b.at as u64 - start) as usize;
        Some(PolygonBlock::new(&b, Source::File { file, at: b.at as u64, first, skip }))
    }

    /// The vertex count of record rec's polygon: 0 for a point, None for a block that can't be
    /// read (block()).
    pub fn vertex_count(&self, vertices: &FileBytes, rec: &PoiRecord) -> Option<u32> {
        if !rec.is_polygon() {
            return Some(0);
        }
        let b = block(vertices.as_slice(), rec, self.logical_vertex_bytes)?;
        Some((b.m + b.closed as usize) as u32)
    }
}

/// Where a polygon block's vertex bytes are read from.
enum Source<'a> {
    /// In place: the file's bytes from the block's first vertex byte (a mapping, or bytes in
    /// memory), which block() checked run at least 8 bytes past its last (its pad).
    InPlace(&'a [u8]),
    /// From the file, its vertices starting `at` bytes in: `first` holds the file's bytes from the
    /// block's start, the first read of it (zero past the file's end), its vertices from `skip`.
    File { file: &'a VertexFile, at: u64, first: [u8; FIRST_READ_BYTES], skip: usize },
}

/// How a block's vertices decode: their count, widths and grid.
#[derive(Clone, Copy)]
struct Grid {
    m: usize,
    closed: bool,
    w: usize,
    wl: usize,
    ml: u64,
    mg: u64,
    bmin_lat: f64,
    bmin_lng: f64,
    scale: f64,
    /// F32_EXACT's: its vertices f32 places on from the bbox minimum's, place_lat and place_lng.
    f32: bool,
    place_lat: i64,
    place_lng: i64,
    /// Their bytes.
    payload: usize,
}

impl Grid {
    /// The vertex whose bits start at bit `bit`, through `load(bit)`: the 8 bytes from the one
    /// holding `bit`, shifted to it, which the vertex's bits and 8 bytes past the byte its
    /// longitude starts in must be readable for.
    #[inline(always)]
    fn decode(&self, bit: usize, load: impl Fn(usize) -> u64) -> NodeCoord {
        let (ql, qg) = if self.w <= 57 {
            let x = load(bit);
            (x & self.ml, (x >> self.wl) & self.mg)
        } else {
            (load(bit) & self.ml, load(bit + self.wl) & self.mg)
        };
        if self.f32 {
            return NodeCoord { lat: f32_at_place(self.place_lat + ql as i64), lng: f32_at_place(self.place_lng + qg as i64) };
        }
        // A quantized offset is below 2^32, so it converts through i64 (one instruction) to the
        // same f64 as through u64.
        NodeCoord {
            lat: (self.bmin_lat + ql as i64 as f64 * self.scale) as f32,
            lng: (self.bmin_lng + qg as i64 as f64 * self.scale) as f32,
        }
    }
}

/// The 8 bytes of `bytes` from the one holding bit `bit`, shifted to it.
#[inline(always)]
fn load_checked(bytes: &[u8], bit: usize) -> u64 {
    u64::from_le_bytes(bytes[bit >> 3..(bit >> 3) + 8].try_into().unwrap()) >> (bit & 7)
}

/// A polygon's block in poi_vertices.bin: its vertices decode one at a time (vertices()), the
/// first again after the last of a closed polygon, from the bytes in place or read from the file.
pub struct PolygonBlock<'a> {
    source: Source<'a>,
    grid: Grid,
    /// Whether a read of the file for its vertices failed.
    failed: std::cell::Cell<bool>,
}

impl<'a> PolygonBlock<'a> {
    fn new(b: &Block, source: Source<'a>) -> PolygonBlock<'a> {
        let grid = Grid {
            m: b.m,
            closed: b.closed,
            w: (b.wl + b.wg) as usize,
            wl: b.wl as usize,
            ml: mask(b.wl),
            mg: mask(b.wg),
            bmin_lat: b.bmin_lat,
            bmin_lng: b.bmin_lng,
            scale: vertex_scale(b.encoding),
            f32: b.encoding == F32_EXACT,
            place_lat: f32_place(b.bmin_lat as f32),
            place_lng: f32_place(b.bmin_lng as f32),
            payload: b.payload,
        };
        PolygonBlock { source, grid, failed: Default::default() }
    }

    /// Its vertex count, the closing vertex of a closed polygon included.
    pub fn len(&self) -> usize {
        self.grid.m + self.grid.closed as usize
    }

    /// Never: a block holds a vertex at least (block()).
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// A box every vertex lies in, from its header alone: (min lat, min lng, max lat, max lng),
    /// each `margin` degrees past what the block's widths allow a vertex before its rounding to
    /// f32, which a margin of 1e-4 degrees covers many times over.
    pub fn bounds(&self, margin: f64) -> (f64, f64, f64, f64) {
        let g = &self.grid;
        let top = |bmin: f64, place: i64, m: u64| {
            if g.f32 { f64::from(f32_at_place((place + m as i64).min(MAX_PLACE))) } else { bmin + m as f64 * g.scale }
        };
        (
            g.bmin_lat - margin,
            g.bmin_lng - margin,
            top(g.bmin_lat, g.place_lat, g.ml) + margin,
            top(g.bmin_lng, g.place_lng, g.mg) + margin,
        )
    }

    /// Its vertices in order, each decoded as it is read. A read of the file that fails ends them
    /// short of len(), which read() reports.
    pub fn vertices(&self) -> PolygonVertices<'_> {
        let (bytes, file) = match &self.source {
            Source::InPlace(payload) => (*payload, None),
            Source::File { file, at, first, skip } => (&first[*skip..], Some((*file, *at))),
        };
        PolygonVertices { grid: self.grid, bytes, file, failed: &self.failed, at: 0, end: self.len(), window: Window::default() }
    }

    /// What `f` makes of its vertices (vertices()), or None where a read of the file for them
    /// failed, while `f` read them or before: `f` saw them only up to the failure, and the
    /// containment, area or edges of part of an outline are none of the outline's.
    pub fn read<T>(&self, f: impl FnOnce(PolygonVertices<'_>) -> T) -> Option<T> {
        let out = f(self.vertices());
        (!self.failed.get()).then_some(out)
    }
}

/// The bytes of a block's vertices a PolygonVertices read from the file last, past its first read:
/// from vertex byte `from` on.
#[derive(Default)]
struct Window {
    bytes: Vec<u8>,
    from: usize,
}

/// A polygon block's vertices, decoded one at a time (PolygonBlock::vertices). Over a block read
/// from the file, those past its first read come a window at a time, and a read that fails ends
/// them, and every later one of the block's: its len() is the block's vertices, which
/// PolygonBlock::read holds an answer to.
pub struct PolygonVertices<'b> {
    grid: Grid,
    /// The vertex bytes in place, or those of the block's first read from the file.
    bytes: &'b [u8],
    /// The file and where the vertices start in it, for a block read from it.
    file: Option<(&'b VertexFile, u64)>,
    /// The block's: whether a read of the file for its vertices failed.
    failed: &'b std::cell::Cell<bool>,
    at: usize,
    end: usize,
    window: Window,
}

impl Clone for PolygonVertices<'_> {
    /// The same vertices left, its window read again where it needs one.
    fn clone(&self) -> Self {
        PolygonVertices { window: Window::default(), ..*self }
    }
}

impl PolygonVertices<'_> {
    /// Vertex k, below the block's len(): vertex 0 again for the closing one. None where a read of
    /// the file fails.
    #[inline(always)]
    fn vertex(&mut self, k: usize) -> Option<NodeCoord> {
        let g = self.grid;
        debug_assert!(k < g.m + g.closed as usize);
        let k = if k == g.m { 0 } else { k };
        let bit = k * g.w;
        let bytes = self.bytes;
        if self.file.is_none() {
            // In place: every bit a vertex below m has is in the block's vertex bytes, and
            // block() checked that 8 bytes past their end stay in the file (its pad), so no load
            // leaves `bytes`.
            return Some(g.decode(bit, |bit| {
                debug_assert!((bit >> 3) + 8 <= bytes.len());
                // SAFETY: in bounds, as above; read_unaligned takes any alignment.
                u64::from_le(unsafe { std::ptr::read_unaligned(bytes.as_ptr().add(bit >> 3) as *const u64) }) >> (bit & 7)
            }));
        }
        if (bit >> 3) + VERTEX_READ_BYTES <= bytes.len() {
            return Some(g.decode(bit, |bit| load_checked(bytes, bit)));
        }
        self.window_vertex(bit)
    }

    /// The vertex whose bits start at `bit`, past the block's first read from the file: from the
    /// window, read again where it lacks the vertex: from the vertex on, or, for one before the
    /// window (vertices read last first), up to the vertex's bytes. Out of line: the loops over a
    /// block in place never take it.
    #[inline(never)]
    fn window_vertex(&mut self, bit: usize) -> Option<NodeCoord> {
        let (file, at) = self.file?;
        let byte = bit >> 3;
        let w = &mut self.window;
        if self.failed.get() {
            return None;
        }
        if byte < w.from || byte + VERTEX_READ_BYTES > w.from + w.bytes.len() {
            let from = if byte < w.from { (byte + VERTEX_READ_BYTES).saturating_sub(WINDOW_BYTES) } else { byte };
            w.bytes.resize(WINDOW_BYTES.min(self.grid.payload + VERTEX_READ_BYTES - from), 0);
            if !file.read(&mut w.bytes, at + from as u64) {
                self.failed.set(true);
                return None;
            }
            w.from = from;
        }
        let (bytes, from) = (&w.bytes[..], w.from);
        Some(self.grid.decode(bit - from * 8, |bit| load_checked(bytes, bit)))
    }
}

impl Iterator for PolygonVertices<'_> {
    type Item = NodeCoord;

    // Inlined into the reverse lookup's loops over an outline, as a decode from the bytes in place
    // is the most of their work.
    #[inline(always)]
    fn next(&mut self) -> Option<NodeCoord> {
        if self.at == self.end {
            return None;
        }
        let Some(v) = self.vertex(self.at) else {
            self.at = self.end;
            return None;
        };
        self.at += 1;
        Some(v)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.end - self.at, Some(self.end - self.at))
    }
}

impl DoubleEndedIterator for PolygonVertices<'_> {
    #[inline(always)]
    fn next_back(&mut self) -> Option<NodeCoord> {
        if self.at == self.end {
            return None;
        }
        let Some(v) = self.vertex(self.end - 1) else {
            self.at = self.end;
            return None;
        };
        self.end -= 1;
        Some(v)
    }
}

impl ExactSizeIterator for PolygonVertices<'_> {}

fn mask(w: u32) -> u64 {
    (1u64 << w) - 1
}

/// A polygon as the builder holds it: its encoding (0 to 2: u16 vertices, 3: u32 on the 1e-7 grid,
/// 4: u32 f32 places), its bbox minimum and its vertices' quantized offsets from it.
#[cfg(any(test, feature = "fixtures"))]
#[derive(Clone, Debug)]
pub struct PoiPolygon {
    pub encoding: u8,
    pub bmin_lat: f32,
    pub bmin_lng: f32,
    pub q: Vec<(u32, u32)>,
}

/// The POI files of pois, each record with its polygon (its vertex_offset not read), as the
/// builder writes them: (poi_records.bin, poi_vertices.bin).
#[cfg(any(test, feature = "fixtures"))]
pub fn encode(pois: &[(PoiRecord, Option<PoiPolygon>)]) -> (Vec<u8>, Vec<u8>) {
    let (mut rows, mut verts) = (Vec::new(), Vec::new());
    let (mut combos, mut postcodes): (Vec<[u8; COMBO_BYTES]>, Vec<u32>) = (Vec::new(), Vec::new());
    let mut logical = 0u64;
    fn index_of<T: PartialEq + Copy>(dict: &mut Vec<T>, v: T) -> u16 {
        let i = dict.iter().position(|&e| e == v).unwrap_or_else(|| {
            dict.push(v);
            dict.len() - 1
        });
        assert!(i < DICT_MAX, "more than 65535 distinct dictionary values");
        i as u16
    }
    fn varint_into(o: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            o.push(v as u8 | 0x80);
            v >>= 7;
        }
        o.push(v as u8);
    }
    for (r, poly) in pois {
        let combo = [r.category, r.tier, r.flags, r.importance, poly.is_some() as u8];
        let ci = index_of(&mut combos, combo);
        let pi = if r.parent_postcode_id == NO_DATA { NO_POSTCODE as u16 } else { index_of(&mut postcodes, r.parent_postcode_id) };
        let poly_id = if r.parent_poly_id == NO_DATA { NO_POLY } else { r.parent_poly_id };
        assert!(poly_id <= NO_POLY && (poly_id < NO_POLY || r.parent_poly_id == NO_DATA), "parent_poly_id past 24 bits");
        rows.extend_from_slice(&r.lat.to_le_bytes());
        rows.extend_from_slice(&r.lng.to_le_bytes());
        rows.extend_from_slice(&(verts.len() as u32).to_le_bytes());
        rows.extend_from_slice(&r.name_id.to_le_bytes());
        rows.extend_from_slice(&r.parent_street_id.to_le_bytes());
        rows.extend_from_slice(&poly_id.to_le_bytes()[..3]);
        rows.extend_from_slice(&pi.to_le_bytes());
        rows.extend_from_slice(&ci.to_le_bytes());
        let Some(p) = poly else { continue };
        assert!(p.encoding <= F32_EXACT && !p.q.is_empty());
        let n = p.q.len();
        let closed = n >= 2 && p.q[0] == p.q[n - 1];
        let m = n - closed as usize;
        let width = |f: fn(&(u32, u32)) -> u32| 32 - p.q[..m].iter().map(f).max().unwrap().leading_zeros();
        let (wl, wg) = (width(|q| q.0), width(|q| q.1));
        verts.push(if p.encoding == F32_EXACT { 3 | TAG_F32 } else { p.encoding } | (closed as u8) << 2);
        varint_into(&mut verts, m as u64);
        for (bmin, at) in [(p.bmin_lat, r.lat), (p.bmin_lng, r.lng)] {
            let d = bmin.to_bits() as i32 as i64 - at.to_bits() as i32 as i64;
            varint_into(&mut verts, ((d << 1) ^ (d >> 63)) as u64);
        }
        verts.extend_from_slice(&[wl as u8, wg as u8]);
        let (mut acc, mut held) = (0u128, 0u32);
        for &(ql, qg) in &p.q[..m] {
            acc |= ((ql as u128) | (qg as u128) << wl) << held;
            held += wl + wg;
            while held >= 8 {
                verts.push(acc as u8);
                acc >>= 8;
                held -= 8;
            }
        }
        if held > 0 {
            verts.push(acc as u8);
        }
        logical += 10 + n as u64 * if p.encoding >= 3 { 8 } else { 4 };
    }
    let mut records = rows;
    combos.iter().for_each(|c| records.extend_from_slice(c));
    postcodes.iter().for_each(|p| records.extend_from_slice(&p.to_le_bytes()));
    for v in [pois.len() as u32, combos.len() as u32, postcodes.len() as u32] {
        records.extend_from_slice(&v.to_le_bytes());
    }
    records.extend_from_slice(&logical.to_le_bytes());
    records.extend_from_slice(MAGIC);
    verts.extend_from_slice(&[0; VERTEX_PAD]);
    (records, verts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(h: &str) -> Vec<u8> {
        let h: String = h.chars().filter(|c| !c.is_whitespace()).collect();
        (0..h.len()).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16).unwrap()).collect()
    }

    // The small set of builder/tests/test_poi_files.cpp (a point and a closed triangle) and its
    // files as the builder writes them.
    const SMALL_R2: &str = "0000c03f 000010c0 00000000 64000000 ffffffff ffffff 0000 0000
        0000803f 00000040 00000000 65000000 2c010000 563412 0000 0100
        07 01 02 c8 00  07 01 02 c8 01
        f4010000
        02000000 02000000 01000000 1a00000000000000 504f5232";
    const SMALL_V2: &str = "04 03 00 ffffff03 02 03 7474  0000000000000000";

    fn small_set() -> Vec<(PoiRecord, Option<PoiPolygon>)> {
        let a = PoiRecord {
            lat: 1.5, lng: -2.25, vertex_offset: NO_DATA, name_id: 100, category: 7, tier: 1, flags: 2, importance: 200,
            parent_street_id: NO_DATA, parent_postcode_id: 500, parent_poly_id: NO_DATA,
        };
        let b = PoiRecord { lat: 1.0, lng: 2.0, vertex_offset: 0, name_id: 101, parent_street_id: 300, parent_poly_id: 0x123456, ..a };
        let tri = PoiPolygon { encoding: 0, bmin_lat: 1.0, bmin_lng: 1.5, q: vec![(0, 5), (3, 0), (1, 7), (0, 5)] };
        vec![(a, None), (b, Some(tri))]
    }

    #[test]
    fn reads_a_small_set_as_the_builder_writes_it() {
        let (r, v) = encode(&small_set());
        assert_eq!(r, hex(SMALL_R2));
        assert_eq!(v, hex(SMALL_V2));
        let records = PoiRecords::open(FileBytes::Owned(r)).unwrap();
        let vertices = FileBytes::Owned(v);
        assert_eq!(records.len(), 2);
        let (a, b) = (records.record(0).unwrap(), records.record(1).unwrap());
        assert!(records.record(2).is_none());
        let want = small_set();
        for (got, (w, _)) in [a, b].iter().zip(&want) {
            assert_eq!(
                (got.lat, got.lng, got.name_id, got.category, got.tier, got.flags, got.importance),
                (w.lat, w.lng, w.name_id, w.category, w.tier, w.flags, w.importance)
            );
            assert_eq!((got.parent_street_id, got.parent_postcode_id, got.parent_poly_id), (w.parent_street_id, w.parent_postcode_id, w.parent_poly_id));
        }
        assert!(!a.is_polygon() && b.is_polygon() && b.vertex_offset == 0);
        assert!(records.polygon(&vertices, &a).is_none());
        assert_eq!(records.vertex_count(&vertices, &a), Some(0));
        assert_eq!(records.vertex_count(&vertices, &b), Some(4));
        let got: Vec<(f32, f32)> = records.polygon(&vertices, &b).unwrap().iter().map(|c| (c.lat, c.lng)).collect();
        let want: Vec<(f32, f32)> = [(0, 5), (3, 0), (1, 7), (0, 5)]
            .iter()
            .map(|&(ql, qg)| ((1.0f64 + ql as f64 * 1e-5) as f32, (1.5f32 as f64 + qg as f64 * 1e-5) as f32))
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn decodes_vertices_at_every_width() {
        // u16 and u32 vertices from no bits to 64 a vertex (two loads past 57), open and closed.
        let rec = PoiRecord {
            lat: 47.0, lng: 8.0, vertex_offset: 0, name_id: 1, category: 1, tier: 1, flags: 0, importance: 0,
            parent_street_id: NO_DATA, parent_postcode_id: NO_DATA, parent_poly_id: NO_DATA,
        };
        let polys = [
            (0u8, vec![(0u32, 0u32), (0, 0)]),
            (1, vec![(65535, 3), (7, 65535), (12, 400), (65535, 3)]),
            (3, vec![(u32::MAX, u32::MAX), (0, 1), (0x8000_0000, 0x7FFF_FFFF)]),
            (3, vec![(u32::MAX, 0x7FFF_FFFF), (1, 2), (3, 4), (5, 0x7FFF_FFFF), (u32::MAX, 0x7FFF_FFFF)]),
        ];
        for (encoding, q) in polys {
            let p = PoiPolygon { encoding, bmin_lat: 46.5, bmin_lng: 7.5, q: q.clone() };
            let (r, v) = encode(&[(rec, Some(p))]);
            let records = PoiRecords::open(FileBytes::Owned(r)).unwrap();
            let got = records.polygon(&FileBytes::Owned(v), &records.record(0).unwrap()).unwrap();
            let scale = vertex_scale(encoding);
            let want: Vec<(f32, f32)> =
                q.iter().map(|&(a, b)| ((46.5f64 + a as f64 * scale) as f32, (7.5f64 + b as f64 * scale) as f32)).collect();
            assert_eq!(got.iter().map(|c| (c.lat, c.lng)).collect::<Vec<_>>(), want, "encoding {encoding}");
        }
        // F32_EXACT: the f32s themselves, a step apart where the 1e-7 grid moves them, and across 0.
        let want = [(52.0f32, 0.100_000_2f32), (52.001, 0.100_000_4), (-1e-4, -3e-7), (0.0, 0.0), (52.0, 0.100_000_2)];
        let (lo_lat, lo_lng) = (-1e-4f32, -3e-7f32);
        let q = want.iter().map(|&(a, b)| ((f32_place(a) - f32_place(lo_lat)) as u32, (f32_place(b) - f32_place(lo_lng)) as u32));
        let p = PoiPolygon { encoding: F32_EXACT, bmin_lat: lo_lat, bmin_lng: lo_lng, q: q.collect() };
        let (r, v) = encode(&[(rec, Some(p))]);
        assert_eq!(v[0], 3 | TAG_F32 | 4);
        let records = PoiRecords::open(FileBytes::Owned(r)).unwrap();
        let bytes = FileBytes::Owned(v);
        let block = records.polygon_block(&bytes, &records.record(0).unwrap()).unwrap();
        let got: Vec<_> = block.vertices().map(|c| (c.lat.to_bits(), c.lng.to_bits())).collect();
        assert_eq!(got, want.iter().map(|&(a, b)| (a.to_bits(), b.to_bits())).collect::<Vec<_>>());
        let (lo, lo_g, hi, hi_g) = block.bounds(0.0);
        assert!(lo == f64::from(lo_lat) && lo_g == f64::from(lo_lng) && hi >= 52.001 && hi_g >= 0.100_000_4);
    }

    // Under a tight memory cap the reverse lookup reads blocks from the file (polygon_block_in): one
    // read for most, windows for the rest, vertices of every width; the same vertices as in place,
    // either way round.
    #[test]
    fn reads_blocks_from_the_file_as_they_are_in_place() {
        let dir = crate::scratch_dir::ScratchDir::new();
        let mut rng = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |m: u64| {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng % m
        };
        let rec = PoiRecord {
            lat: 47.0, lng: 8.0, vertex_offset: 0, name_id: 1, category: 1, tier: 1, flags: 0, importance: 0,
            parent_street_id: NO_DATA, parent_postcode_id: NO_DATA, parent_poly_id: NO_DATA,
        };
        // Within the first read, just past it, over many windows at 64 bits a vertex (two loads),
        // and over a few at 20.
        let mut pois = vec![(PoiRecord { vertex_offset: NO_DATA, ..rec }, None)];
        for (encoding, n, closed, max) in [
            (2u8, 5usize, true, 1u64 << 16),
            (0, 300, true, 1 << 16),
            (3, 2000, false, 1 << 32),
            (3, 30000, true, 1 << 32),
            (1, 9000, true, 1 << 10),
            (F32_EXACT, 3000, true, 1 << 24),
        ] {
            let mut q: Vec<(u32, u32)> = (0..n).map(|_| (next(max) as u32, next(max) as u32)).collect();
            if closed {
                q.push(q[0]);
            }
            pois.push((rec, Some(PoiPolygon { encoding, bmin_lat: 46.5, bmin_lng: 7.5, q })));
        }
        let (r, v) = encode(&pois);
        let path = dir.path().join(VERTICES_FILE);
        std::fs::write(&path, &v).unwrap();
        let records = PoiRecords::open(FileBytes::Owned(r)).unwrap();
        let file = VertexFile::open(path.to_str().unwrap()).unwrap();
        let bytes = FileBytes::Owned(v.clone());
        let bits = |c: NodeCoord| (c.lat.to_bits(), c.lng.to_bits());
        assert!(records.polygon_block_in(&file, &records.record(0).unwrap()).is_none());
        for i in 1..records.len() {
            let r = records.record(i).unwrap();
            let whole: Vec<_> = records.polygon(&bytes, &r).unwrap().into_iter().map(bits).collect();
            let block = records.polygon_block_in(&file, &r).unwrap();
            assert_eq!(block.len(), whole.len());
            assert_eq!(block.bounds(0.0), records.polygon_block(&bytes, &r).unwrap().bounds(0.0));
            // A read for the first bytes, then each way round one a window at most, and one for
            // the last vertex before the windows backwards.
            let windows = (block.grid.payload / (WINDOW_BYTES - VERTEX_READ_BYTES)) as usize + 2;
            let reads = || file.reads.load(std::sync::atomic::Ordering::Relaxed);
            let before = reads();
            assert_eq!(block.vertices().map(bits).collect::<Vec<_>>(), whole, "block {i}");
            assert!(reads() - before <= windows, "block {i}: {} reads", reads() - before);
            let before = reads();
            let back: Vec<_> = block.vertices().rev().map(bits).collect();
            assert!(back.iter().eq(whole.iter().rev()), "block {i} backwards");
            assert!(reads() - before <= windows + 1, "block {i} backwards: {} reads", reads() - before);
            // A copy part way through reads on from there.
            let mut it = block.vertices();
            it.by_ref().take(whole.len() / 2).for_each(drop);
            assert!(it.clone().map(bits).eq(whole[whole.len() / 2..].iter().copied()), "block {i} copied");
        }
        // A read that fails ends the vertices: the file cut short after it was opened.
        let short = dir.path().join("short.bin");
        std::fs::write(&short, &v).unwrap();
        let cut = VertexFile::open(short.to_str().unwrap()).unwrap();
        std::fs::OpenOptions::new().write(true).open(&short).unwrap().set_len(1000).unwrap();
        assert!(records.polygon_block_in(&cut, &records.record(4).unwrap()).is_none());
        // Block 2's 1.2 KB from about byte 20 on: its first read whole, its next past the cut.
        let block = records.polygon_block_in(&cut, &records.record(2).unwrap()).expect("block 2 starts before the cut");
        // Its vertices up to the cut, and the vertices of its first read.
        let (lat, lng) = (46.6, 7.6);
        assert_eq!(block.read(|v| v.take(5).count()), Some(5));
        assert!(block.vertices().count() < block.len());
        // No geometry of part of it holds, nor any read of it once one failed.
        assert_eq!(block.read(|v| crate::point_in_ring(lat, lng, v)), None);
        assert_eq!(block.read(|v| crate::ring_contains_and_area2(lat, lng, v)), None);
        assert_eq!(block.read(|v| crate::ring_area2(v)), None);
        assert_eq!(block.read(|v| crate::poi_edge_distance(lat.into(), lng.into(), v, 0, 0.7)), None);
        assert_eq!(block.read(|v| v.take(5).count()), None);
        let block = records.polygon_block_in(&cut, &records.record(2).unwrap()).unwrap();
        assert_eq!(block.read(|v| v.rev().count()), None);
    }

    #[test]
    fn refuses_files_that_are_not_r2_and_blocks_past_the_end() {
        let r = hex(SMALL_R2);
        for (bad, err) in [
            (r[..23].to_vec(), "not R2 (shorter than its footer)"),
            ([&r[..r.len() - 1], b"3"].concat(), "not R2"),
            ([&r[..27], &r[..]].concat(), "119 bytes, its footer gives 92"),
        ] {
            assert_eq!(PoiRecords::open(FileBytes::Owned(bad)).err().as_deref(), Some(err));
        }
        let records = PoiRecords::open(FileBytes::Owned(r)).unwrap();
        let b = records.record(1).unwrap();
        // The block's last vertex byte without the pad after it.
        let v = hex(SMALL_V2);
        assert!(records.polygon(&FileBytes::Owned(v[..11].to_vec()), &b).is_none());
        assert!(records.polygon(&FileBytes::Owned(v), &b).is_some());
        // 2^32 - 1 vertices of no bits each in a block of 7 bytes.
        let zero_width = FileBytes::Owned(hex("00 ffffffff0f 00 ffffff03 00 00  0000000000000000"));
        assert_eq!(records.vertex_count(&zero_width, &b), None);
        assert!(records.polygon(&zero_width, &b).is_none());
    }

    #[test]
    fn bounds_a_blocks_vertices_by_the_footers_vertex_stream() {
        // A closed block of 201 equal vertices, 200 stored at no bits each: 7 bytes and the pad,
        // fewer bits than it has vertices. The builder writes it and it reads, whole. Its footer
        // giving a vertex stream a byte short of the block's 814 logical bytes, it doesn't.
        let rec = PoiRecord {
            lat: 47.0, lng: 8.0, vertex_offset: 0, name_id: 1, category: 1, tier: 1, flags: 0, importance: 0,
            parent_street_id: NO_DATA, parent_postcode_id: NO_DATA, parent_poly_id: NO_DATA,
        };
        let p = PoiPolygon { encoding: 0, bmin_lat: 47.0, bmin_lng: 8.0, q: vec![(0, 0); 201] };
        let (r, v) = encode(&[(rec, Some(p))]);
        assert_eq!(v, hex("04 c801 00 00 00 00  0000000000000000"));
        let vertices = FileBytes::Owned(v);
        let records = PoiRecords::open(FileBytes::Owned(r.clone())).unwrap();
        let got = records.record(0).unwrap();
        assert_eq!(records.vertex_count(&vertices, &got), Some(201));
        let polygon = records.polygon(&vertices, &got).map(|p| p.iter().map(|c| (c.lat, c.lng)).collect::<Vec<_>>());
        assert_eq!(polygon, Some(vec![(47.0, 8.0); 201]));
        let mut short = r;
        let at = short.len() - 12;
        assert_eq!(u64::from_le_bytes(short[at..at + 8].try_into().unwrap()), 814);
        short[at..at + 8].copy_from_slice(&813u64.to_le_bytes());
        let records = PoiRecords::open(FileBytes::Owned(short)).unwrap();
        assert_eq!(records.vertex_count(&vertices, &got), None);
        assert!(records.polygon(&vertices, &got).is_none());
    }
}
