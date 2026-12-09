use super::container::{self, col, unit_col, Chunk, ColSpec, Input, B, D, P, R, RAW_D, RAW_P, RAW_S, S};
use super::*;
use crate::arc_blocks::{arc_vertices, ArcFiles};
use crate::arc_fixture::{arc_block_of_deltas, ArcFixture};
use crate::exact_pip::tests::testdata_rows;
use crate::poi_files::{PoiPolygon, PoiRecords};
use crate::scratch_dir::ScratchDir;
use crate::test_heap as heap;
use crate::test_rng::Rng;
use crate::{AdminPolygon, FileBytes, PlaceNode, PoiRecord, PointE7, NO_DATA, PLACE_FLAG_HIDDEN, PLACE_FLAG_LABEL_OF};
use std::cell::RefCell;
use std::io::{self, Read, Write};
use std::ops::Range;
use std::path::Path;
use std::rc::Rc;

fn hex(s: &str) -> Vec<u8> {
    if s == "-" {
        return Vec::new();
    }
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}

fn to_hex(b: &[u8]) -> String {
    if b.is_empty() {
        return "-".into();
    }
    b.iter().map(|x| format!("{x:02x}")).collect()
}

type Files = Vec<(&'static str, Vec<u8>)>;

/// A scratch dir holding `files`.
fn dir_of(files: &[(&str, Vec<u8>)]) -> ScratchDir {
    let d = ScratchDir::new();
    for (name, bytes) in files {
        std::fs::write(d.path().join(name), bytes).unwrap();
    }
    d
}

fn unit_of(kind: Kind, dir: &Path, file: Option<&str>) -> Vec<u8> {
    let mut unit = Vec::new();
    encode(kind, dir, file, &mut unit).unwrap_or_else(|e| panic!("encode {}: {e}", kind.name()));
    unit
}

/// A writer whose bytes the test keeps once decode has dropped it.
#[derive(Clone, Default)]
struct Shared(Rc<RefCell<Vec<u8>>>);

impl Write for Shared {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.0.borrow_mut().extend_from_slice(b);
        Ok(b.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

type Decode = Result<(Kind, Vec<(String, Vec<u8>)>), (io::Error, Vec<Vec<u8>>)>;

/// `unit` decoded in memory: its kind and members, or its error and what each member got before
/// it. Decode leaves nothing in its scratch dir either way.
fn decoded(unit: &[u8]) -> Decode {
    let scratch = ScratchDir::new();
    let mut got: Vec<Shared> = Vec::new();
    let r = decode(unit, scratch.path(), |_| {
        let s = Shared::default();
        got.push(s.clone());
        Ok(s)
    });
    assert!(std::fs::read_dir(scratch.path()).unwrap().next().is_none(), "decode left a file in its scratch dir");
    match r {
        Ok(d) => Ok((d.kind, d.members.into_iter().map(|(m, s)| (m.name, s.0.take())).collect())),
        Err(e) => Err((e, got.iter().map(|s| s.0.borrow().clone()).collect())),
    }
}

fn refusal(unit: &[u8]) -> String {
    match decoded(unit) {
        Ok(_) => panic!("decoded a unit it should refuse"),
        Err((e, _)) => e.to_string(),
    }
}

/// The files of `files` a unit of `kind` holds: all of them for cols, else the kind's members
/// (an arcs unit's dir holds admin_ring_index.bin beside them, which the encoder reads).
fn members_in<'a>(kind: Kind, files: &'a [(&str, Vec<u8>)]) -> Vec<&'a (&'a str, Vec<u8>)> {
    files.iter().filter(|(n, _)| kind == Kind::Cols || kind.members().contains(n)).collect()
}

/// The unit of kind (of `file`, for cols) holding `files`, whose members decode as they went.
fn round_trip(kind: Kind, file: Option<&str>, files: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let dir = dir_of(files);
    let unit = unit_of(kind, dir.path(), file);
    let (k, members) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("decode {}: {e}", kind.name()));
    assert_eq!(k, kind);
    let names: Vec<&str> = members.iter().map(|(n, _)| n.as_str()).collect();
    let files = members_in(kind, files);
    assert_eq!(names, files.iter().map(|(n, _)| *n).collect::<Vec<_>>());
    for ((name, got), (_, want)) in members.iter().zip(files) {
        let first = got.iter().zip(want).position(|(a, b)| a != b);
        assert!(got == want, "{name}: {} bytes back for {}, the first differing at {first:?}", got.len(), want.len());
    }
    unit
}

fn members_of(kind: Kind, bytes: Vec<Vec<u8>>) -> Files {
    kind.members().iter().copied().zip(bytes).collect()
}

fn test_pool(count: u32) -> Vec<u8> {
    let names: Vec<u8> = (0..count).flat_map(|rank| format!("{rank:04}\0").into_bytes()).collect();
    crate::strings::encode(&names)
}

fn place_members(cells: Vec<u8>, nodes: Vec<u8>, hidden: Vec<u8>, count: u32) -> Files {
    members_of(Kind::Places, vec![cells, nodes, hidden, test_pool(count)])
}

/// An arcs unit's members of the fixture and, beside them, its admin_ring_index.bin, whose ring
/// offsets say where its ring blocks start.
fn arc_files(fx: &ArcFixture) -> Files {
    let mut files = members_of(Kind::Arcs, vec![fx.arc_index(), fx.arc_vertices(), fx.ring_blocks().concat()]);
    files.push(("admin_ring_index.bin", fx.polygon_files().1));
    files
}

/// A polygons unit's members of the fixture.
fn polygon_files(fx: &ArcFixture) -> Files {
    let (polygons, ring_index) = fx.polygon_files();
    members_of(Kind::Polygons, vec![polygons, ring_index])
}

/// A unit's sections: each one's chunks, as the units they hold and the bytes their columns take
/// and where they lie in the unit, and where its tail lies.
struct Sections(Vec<(Vec<(u32, usize, Range<usize>)>, Range<usize>)>);

fn sections_of(unit: &[u8]) -> Sections {
    let mut r = Input::new(unit);
    let head = container::read_head(&mut r).unwrap();
    let at = |r: &Input<&[u8]>| r.pos() as usize;
    let columns: Vec<usize> = match head.kind {
        Kind::Places => {
            let scratch = ScratchDir::new();
            names::decode(&mut r, scratch.path(), &mut io::sink(), u64::MAX).unwrap();
            vec![2, 9, 4]
        }
        Kind::Pois => vec![10, 10],
        Kind::Arcs => vec![arcs::SLOTS.len(), arcs::RINGS.len()],
        Kind::Cols => vec![head.fields.unwrap().iter().map(|f| f.1 as usize + 1).max().unwrap()],
        Kind::Polygons => vec![polygons::ROWS.len()],
    };
    let mut out = Vec::new();
    for (i, n) in columns.into_iter().enumerate() {
        // place_hidden.bin's widths come before its section.
        if head.kind == Kind::Places && i == 2 {
            r.exact(&mut [0; 2]).unwrap();
        }
        let mut chunks = Vec::new();
        loop {
            let start = at(&r);
            let units = r.u32().unwrap();
            if units == 0 {
                break;
            }
            let mut bytes = 0;
            for _ in 0..n {
                r.u8().unwrap();
                bytes += r.u32().unwrap() as usize;
            }
            r.exact(&mut vec![0; bytes]).unwrap();
            chunks.push((units, bytes, start..at(&r)));
        }
        let tail = r.u32().unwrap() as usize;
        let start = at(&r);
        r.exact(&mut vec![0; tail]).unwrap();
        out.push((chunks, start..start + tail));
    }
    Sections(out)
}

/// A stream written by hand, for units no encoder writes.
struct Stream(Vec<u8>);

impl Stream {
    fn head(kind: Kind, members: &[(&str, u64)], fields: Option<&[(u8, u16)]>) -> Stream {
        let members: Vec<Member> = members.iter().map(|&(n, size)| Member { name: n.into(), size }).collect();
        let mut s = Vec::new();
        container::write_head(&mut s, kind, &members, fields).unwrap();
        Stream(s)
    }

    /// A chunk of `units` and these columns, each its encoding and its bytes.
    fn chunk(mut self, units: u32, cols: &[(u8, Vec<u8>)]) -> Stream {
        self.0.extend(units.to_le_bytes());
        for (enc, bytes) in cols {
            self.0.push(*enc);
            self.0.extend((bytes.len() as u32).to_le_bytes());
        }
        for (_, bytes) in cols {
            self.0.extend(bytes);
        }
        self
    }

    fn end(mut self, tail: &[u8]) -> Stream {
        self.0.extend(0u32.to_le_bytes());
        self.0.extend((tail.len() as u32).to_le_bytes());
        self.0.extend(tail);
        self
    }
}

/// A column of `w`-byte values as they are (R).
fn raw(w: usize, vals: &[u64]) -> (u8, Vec<u8>) {
    (R, vals.iter().flat_map(|v| v.to_le_bytes()[..w].to_vec()).collect())
}

// ------------------------------------------------------------------ the column encodings

/// `vals` as a column of one chunk under `spec`, read back: the encoding written and the values.
fn column_back(vals: &[u64], spec: ColSpec, starts: &[usize]) -> (u8, Vec<u64>) {
    let mut bytes = Vec::new();
    let enc = container::encode_column(vals, spec, starts, &mut bytes);
    let s = Stream(Vec::new()).chunk(1, &[(enc, bytes)]);
    let mut chunk = Chunk::default();
    assert_eq!(chunk.read(&mut Input::new(&s.0[..]), &[spec]).unwrap(), Some(1));
    let mut c = chunk.col(0);
    let mut next = starts.iter().peekable();
    let back = (0..vals.len())
        .map(|i| {
            while next.peek().is_some_and(|&&s| s <= i) {
                next.next();
                c.unit_start();
            }
            c.next(&chunk.buf)
        })
        .collect();
    (enc, back)
}

#[test]
fn every_encoding_gives_back_its_values_at_every_width() {
    let mut rng = Rng::new(17);
    for w in [1usize, 2, 4, 8] {
        let m = if w == 8 { u64::MAX } else { (1u64 << (8 * w)) - 1 };
        // Both ends, all-ones values among them, runs, wraps past 0 and past the top, and a step
        // of all ones (5 to 4).
        let mut vals = vec![0, 1, m, m - 1, 2, 0, m, 5, 5, 4, 7, m / 2, m / 2 + 1, 3];
        vals.extend((0..300).map(|_| rng.next() & m));
        let starts = [0, 4, 4, 9, 200];
        for enc in [R, B, D, RAW_D, S, RAW_S, P, RAW_P] {
            let spec = if matches!(enc, P | RAW_P) { unit_col(w, enc) } else { col(w, enc) };
            let (used, back) = column_back(&vals, spec, &starts);
            assert_eq!(back, vals, "width {w}, encoding {}", enc as char);
            // The step of all ones makes S a delta.
            let want = match enc {
                S => D,
                RAW_S => RAW_D,
                e => e,
            };
            assert_eq!(used as char, want as char, "width {w}");
        }
        // Without a step of all ones S stays S.
        let steps: Vec<u64> = (0..60u64).map(|i| if i % 9 == 0 { m } else { i * 3 }).collect();
        assert_eq!(column_back(&steps, col(w, S), &[]), (S, steps.clone()));
    }
}

// ------------------------------------------------------------------ the shared vectors

#[test]
fn place_files_of_the_shared_vectors_come_back_byte_for_byte() {
    let rows = testdata_rows("place_files.tsv");
    for r in &rows {
        let max = r[1].split(';').filter(|r| !r.is_empty()).map(|r| r.split(',').nth(2).unwrap().parse::<u32>().unwrap())
            .filter(|&rank| rank != NO_DATA).max().unwrap_or(0);
        let files = place_members(hex(&r[2]), hex(&r[3]), hex(&r[4]), (max + 1).min(32));
        if max < 32 {
            round_trip(Kind::Places, None, &files);
        } else {
            let dir = dir_of(&files);
            assert!(encode(Kind::Places, dir.path(), None, io::sink()).unwrap_err().to_string().contains("rank past"));
        }
    }
    assert!(rows.len() >= 9);
}

#[test]
fn a_place_block_without_a_type_is_refused_by_the_encoder() {
    let row = testdata_rows("place_files.tsv").into_iter().find(|r| r[0] == "one visible node").unwrap();
    let mut nodes = hex(&row[3]);
    nodes[..crate::place_files::MASK_BYTES].fill(0);
    let dir = dir_of(&place_members(hex(&row[2]), nodes, hex(&row[4]), 32));
    let err = encode(Kind::Places, dir.path(), None, &mut Vec::new()).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(err.to_string().contains("block 0 holds no type"));
}

// Length-prefixed groups of names end before the places' geometry. The most recent
// first use is distance zero. NO_DATA consumes no first-use index.
#[test]
fn names_resolve_new_repeated_unused_and_inherited_rows() {
    let mut stream = Vec::new();
    let pool = crate::strings::encode(b"Alpha\0Beta\0Delta\0Unused\0");
    super::names::encode(&mut stream, &pool, &[2, 0, 2, NO_DATA, 1, 0, 1]).unwrap();
    let scratch = ScratchDir::new();
    let mut rebuilt = Vec::new();
    let mut rows = super::names::decode(&mut Input::new(stream.as_slice()), scratch.path(), &mut rebuilt, u64::MAX).unwrap();
    assert_eq!(rebuilt, pool);
    for rank in [2, 0, 2, NO_DATA, 1, 0, 1] {
        assert_eq!(rows.next().unwrap(), rank);
    }
    rows.end().unwrap();
    drop(rows);
    assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
}

#[test]
fn unused_names_follow_the_row_references_on_the_wire() {
    let pool = crate::strings::encode(b"a\0b\0c\0d\0");
    let mut stream = Vec::new();
    names::encode(&mut stream, &pool, &[2, 0, 2]).unwrap();
    let expected = [
        &2u32.to_le_bytes()[..], &3u32.to_le_bytes(), &4u32.to_le_bytes(), b"c\0a\0",
        &[0b011], &1u32.to_le_bytes(),
        &4u32.to_le_bytes(), b"b\0d\0",
    ].concat();
    assert_eq!(stream, expected);
}

#[test]
fn a_name_reference_must_reach_an_earlier_first_use() {
    let pool = crate::strings::encode(b"a\0b\0");
    for (rows, bad_distance) in [(vec![0, 0], 1u32), (vec![0, 1, 0], 2), (vec![0, 0, 1], 1)] {
        let mut stream = Vec::new();
        super::names::encode(&mut stream, &pool, &rows).unwrap();
        let pool_bytes = u32::from_le_bytes(stream[8..12].try_into().unwrap()) as usize;
        let distance = 12 + pool_bytes + 1; // past the pool, row count and flags
        stream[distance..distance + 4].copy_from_slice(&bad_distance.to_le_bytes());
        let scratch = ScratchDir::new();
        assert!(super::names::decode(&mut Input::new(stream.as_slice()), scratch.path(), &mut io::sink(), u64::MAX)
            .err().unwrap().to_string().contains("back-reference"));
        assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    }
}

#[test]
fn the_last_distance_plane_must_be_complete() {
    let mut stream = Vec::new();
    names::encode(&mut stream, &test_pool(1), &[0, 0, 0]).unwrap();
    let plane_start = stream.len() - size_of::<u32>() - 2 * size_of::<u32>();
    // Drop the empty unused-pool length and one of the last plane's two distances.
    stream.truncate(stream.len() - size_of::<u32>() - 1);
    let dir = ScratchDir::new();
    let e = names::decode(&mut Input::new(&stream[..]), dir.path(), &mut io::sink(), 3).err().unwrap();
    assert_eq!(e.to_string(), format!("transport: the unit ends early, past byte {plane_start}"));
}

#[test]
fn a_readable_pool_must_reencode_with_the_same_footer_bytes() {
    let mut pool = crate::strings::encode(b"alpha\0alpine\0");
    let raw_bytes = pool.len() - 8;
    pool[raw_bytes] += 1;
    let tier = crate::strings::Tier::open(FileBytes::Owned(pool.clone())).unwrap();
    assert_eq!(tier.get(0), "alpha");
    assert_eq!(tier.get(1), "alpine");
    assert!(names::encode(&mut io::sink(), &pool, &[1, 0]).is_err());
}

#[test]
fn incomplete_name_streams_and_noncanonical_pools_are_refused() {
    fn wire(used: u32, names: &[u8], rows: u32, codes: &[u8], unused: &[u8]) -> Vec<u8> {
        [&used.to_le_bytes()[..], &rows.to_le_bytes(), &(names.len() as u32).to_le_bytes(), names, codes,
         &(unused.len() as u32).to_le_bytes(), unused].concat()
    }
    let large = vec![b'x'; crate::strings::MAX_STRING + 1];
    for (stream, why) in [
        (wire(1, b"x", 1, &[], b""), "unterminated"),
        (wire(0, b"", 0, &[], &large), "oversized"),
        (wire(1, b"", 1, &[], b""), "fewer names"),
        (wire(0, b"a\0", 0, &[], b""), "too many first-use names"),
        (wire(0, b"", 0, &[], b"b\0a\0"), "out of order"),
        (wire(1, b"a\0", 1, &[1], b"a\0"), "duplicate"),
        (wire(1, b"a\0", 1, &[3], b""), "unused name flag bits"),
        (wire(0, b"", 1, &[1], b""), "more first-use"),
        (wire(1, b"a\0", 0, &[], b""), "more first-use names than rows"),
        (wire(1, b"a\0", 1, &[0, 255, 255, 255, 255], b""), "unconsumed"),
    ] {
        let scratch = ScratchDir::new();
        let e = names::decode(&mut Input::new(&stream[..]), scratch.path(), &mut io::sink(), u64::MAX).err().unwrap();
        assert!(e.to_string().contains(why), "{e}");
        assert_eq!(std::fs::read_dir(scratch.path()).unwrap().count(), 0);
    }
    for pool in [Vec::new(), crate::strings::encode(b"b\0a\0"), crate::strings::encode(b"x\0x\0")] {
        assert!(names::encode(&mut io::sink(), &pool, &[]).is_err());
    }
    let pool = crate::strings::encode(b"\0");
    assert!(names::encode(&mut io::sink(), &pool, &[1]).is_err());
    let mut stream = Vec::new();
    names::encode(&mut stream, &pool, &[0]).unwrap();
    let scratch = ScratchDir::new();
    let mut rows = names::decode(&mut Input::new(stream.as_slice()), scratch.path(), &mut io::sink(), u64::MAX).unwrap();
    assert!(rows.end().is_err());
    assert_eq!(rows.next().unwrap(), 0);
    assert!(rows.next().is_err());
}

#[test]
fn names_cross_input_blocks_and_preserve_non_utf8_bytes() {
    let mut pool = vec![b'x'; crate::strings::MAX_STRING];
    pool.extend_from_slice(b"\0\xff\0");
    let pool = crate::strings::encode(&pool);
    let mut stream = Vec::new();
    names::encode(&mut stream, &pool, &[1, 0, 1]).unwrap();
    let mut rebuilt = Vec::new();
    let scratch = ScratchDir::new();
    let mut rows = names::decode(&mut Input::new(stream.as_slice()), scratch.path(), &mut rebuilt, u64::MAX).unwrap();
    for rank in [1, 0, 1] { assert_eq!(rows.next().unwrap(), rank); }
    assert_eq!(rebuilt, pool);
}

#[test]
fn a_pool_larger_than_the_sort_workspace_round_trips_under_the_heap_bound() {
    let count = 150_000u32;
    let plain: Vec<u8> = (0..count).flat_map(|i| format!("name-{i:06}\0").into_bytes()).collect();
    let pool = crate::strings::encode(&plain);
    let order: Vec<u32> = (0..count).map(|i| (i * 37) % count).collect();
    let mut stream = Vec::new();
    super::names::encode(&mut stream, &pool, &order).unwrap();
    let scratch = ScratchDir::new();
    let mut rebuilt = Vec::with_capacity(pool.len());
    let held = heap::held();
    heap::reset_peak();
    let mut rows = super::names::decode(&mut Input::new(stream.as_slice()), scratch.path(), &mut rebuilt, u64::MAX).unwrap();
    for rank in order { assert_eq!(rows.next().unwrap(), rank); }
    rows.end().unwrap();
    let peak = heap::peak_since(held);
    assert!(peak <= DECODE_OVERHEAD as i64, "{peak} bytes of name decode heap");
    assert_eq!(rebuilt, pool);
}

#[test]
fn old_and_recent_references_cross_string_prefixes() {
    const COUNT: u32 = 100_000;
    let mut plain = Vec::new();
    for rank in 0..COUNT {
        let prefix = if rank < 70_000 { b'A' } else { 128 + ((rank - 70_000) / 256) as u8 };
        plain.push(prefix);
        plain.extend_from_slice(format!("{rank:06}\0").as_bytes());
    }
    let pool = crate::strings::encode(&plain);
    let mut rows: Vec<u32> = (0..COUNT).step_by(2).chain((1..COUNT).step_by(2)).collect();
    rows.extend([0, 75_000, COUNT - 1, NO_DATA, 0, 75_000]);
    let mut wire = Vec::new();
    names::encode(&mut wire, &pool, &rows).unwrap();
    let scratch = ScratchDir::new();
    let mut rebuilt = Vec::with_capacity(pool.len());
    let held = heap::held();
    heap::reset_peak();
    let mut decoded = names::decode(&mut Input::new(wire.as_slice()), scratch.path(), &mut rebuilt, u64::MAX).unwrap();
    for rank in rows { assert_eq!(decoded.next().unwrap(), rank); }
    decoded.end().unwrap();
    let peak = heap::peak_since(held);
    assert!(peak <= DECODE_OVERHEAD as i64, "{peak} bytes of name decode heap");
    assert_eq!(rebuilt, pool);
}

#[test]
fn merging_long_unused_names_stays_within_the_decode_overhead() {
    let mut names: Vec<u8> = (0..32).flat_map(|i| format!("{i:04}\0").into_bytes()).collect();
    // Encountering a large name before a maximum-sized one makes the buffers grow twice.
    for i in 0..8 {
        let len = if i == 0 { 60_000 } else { crate::strings::MAX_STRING };
        let start = names.len();
        names.extend_from_slice(format!("z{i:05}").as_bytes());
        names.resize(start + len, b'x');
        names.push(0);
    }
    let (places, _) = crate::place_files::encode(&[], crate::DEFAULT_ADMIN_CELL_LEVEL);
    let files = members_of(Kind::Places, vec![places.cells, places.nodes, places.hidden, crate::strings::encode(&names)]);
    let dir = dir_of(&files);
    let stream = unit_of(Kind::Places, dir.path(), None);
    let held = heap::held();
    heap::reset_peak();
    decode(&stream[..], dir.path(), |_| Ok(io::sink())).unwrap();
    let peak = heap::peak_since(held);
    assert!(peak <= DECODE_OVERHEAD as i64, "{peak} bytes of place decode heap");
}

#[test]
fn spilling_after_a_partition_of_long_names_stays_within_the_decode_overhead() {
    let mut raw = Vec::new();
    for prefix in [b'a', b'd'] {
        for len in [crate::strings::MAX_STRING - 1, crate::strings::MAX_STRING] {
            raw.resize(raw.len() + len, prefix);
            raw.push(0);
        }
    }
    // 'd' and 'e' share a partition. Fill both the byte arena and its offset table.
    for rank in 0..16_384 {
        raw.extend_from_slice(format!("e{rank:024}\0").as_bytes());
    }
    let (places, _) = crate::place_files::encode(&[], crate::DEFAULT_ADMIN_CELL_LEVEL);
    let files = members_of(Kind::Places, vec![places.cells, places.nodes, places.hidden, crate::strings::encode(&raw)]);
    let dir = dir_of(&files);
    let stream = unit_of(Kind::Places, dir.path(), None);
    let held = heap::held();
    heap::reset_peak();
    decode(&stream[..], dir.path(), |_| Ok(io::sink())).unwrap();
    let peak = heap::peak_since(held);
    assert!(peak <= DECODE_OVERHEAD as i64, "{peak} bytes of place decode heap");
}

/// The bits of the widest zz delta of `k`-grid vertices, first- or second-order.
fn widest_delta(k: u8, v: &[(i64, i64)], second: bool) -> u32 {
    let step = crate::arc_fixture::grid_step(k);
    let mut prev = (0i64, 0i64);
    let mut widest = 0;
    for e in v.windows(2) {
        let d = ((e[1].0 - e[0].0) / step, (e[1].1 - e[0].1) / step);
        for (x, p) in [(d.0, prev.0), (d.1, prev.1)] {
            let z = container::zigzag(if second { x - p } else { x });
            widest = widest.max(64 - z.leading_zeros());
        }
        prev = d;
    }
    widest
}

#[test]
fn arc_blocks_of_the_shared_vectors_come_back_byte_for_byte() {
    let rows = testdata_rows("arc_blocks.tsv");
    let (mut fx, mut widest) = (ArcFixture::new(), [0u32; 2]);
    for (i, r) in rows.iter().enumerate() {
        let block = hex(&r[3]);
        let mut one = ArcFixture::new();
        one.arc_block(block.clone());
        round_trip(Kind::Arcs, None, &arc_files(&one));
        if i % 7 == 3 {
            fx.dead_arc();
        }
        fx.arc_block(block.clone());
        let k: u8 = r[0].parse().unwrap();
        let v: Vec<(i64, i64)> = r[2].split(';').map(|p| p.split_once(',').unwrap()).map(|(a, b)| (a.parse().unwrap(), b.parse().unwrap())).collect();
        let second = block[0] & crate::arc_blocks::SECOND_ORDER != 0;
        let w = &mut widest[second as usize];
        *w = (*w).max(widest_delta(k, &v, second));
    }
    round_trip(Kind::Arcs, None, &arc_files(&fx));
    // Deltas no u32 holds: a first-order one of 33 bits, a second-order one of 34.
    assert_eq!(widest, [33, 34]);
}

#[test]
fn a_45_bit_delta_comes_back() {
    // The widest delta a group holds, at base width 30 and 15 more: out to 2^44 - 1 and back. No
    // reader takes its vertices, which leave i32, but its block packs as any other.
    let big = (1i64 << 44) - 1;
    let block = arc_block_of_deltas(0, (5, -5), &[(big, 3), (-big, -3), (1, 1)]);
    assert_eq!((block[0] >> 3 & 15, block[9] >> 4), (15, 15));
    let mut fx = ArcFixture::new();
    fx.arc_block(block);
    fx.arc(0, &[PointE7 { lat: 7, lng: 8 }, PointE7 { lat: 9, lng: 10 }]);
    round_trip(Kind::Arcs, None, &arc_files(&fx));
}

#[test]
fn poi_files_of_the_shared_vectors_come_back_byte_for_byte() {
    let rows = testdata_rows("poi_files.tsv");
    let mut alone = 0;
    for r in &rows {
        let unit = round_trip(Kind::Pois, None, &members_of(Kind::Pois, vec![hex(&r[3]), hex(&r[4])]));
        let s = sections_of(&unit);
        for &(units, bytes, _) in &s.0[1].0 {
            assert!(bytes <= CHUNK_BYTES || units == 1, "{}: a chunk of {units} polygons in {bytes} bytes", r[0]);
            alone += (bytes > CHUNK_BYTES) as usize;
        }
    }
    assert!(rows.len() >= 6);
    // The polygon of 140,000 vertices.
    assert_eq!(alone, 1);
}

#[test]
fn way_rows_and_address_indexes_of_the_shared_vectors_come_back_byte_for_byte() {
    let rows = testdata_rows("way_files.tsv");
    for r in &rows {
        let file = if r[1] == "street" { "street_ways.bin" } else { "interp_ways.bin" };
        round_trip(Kind::Cols, Some(file), &[(file, hex(&r[3]))]);
    }
    assert!(rows.len() > 20);
    let files: Vec<_> = testdata_rows("addr_files.tsv").into_iter().filter(|r| r[0] == "files").collect();
    for r in &files {
        round_trip(Kind::Cols, Some("addr_index.bin"), &[("addr_index.bin", hex(&r[6]))]);
    }
    assert!(files.len() > 10);
}

// ------------------------------------------------------------------ fixture datasets

fn grid_walk(rng: &mut Rng, k: u8, n: usize, reach: u64) -> Vec<PointE7> {
    let step = crate::arc_fixture::grid_step(k);
    let on_grid = |c: i64, lim: i64| c.clamp(-lim, lim) / step * step;
    let (mut lat, mut lng) = (on_grid((rng.next() % 1_600_000_000) as i64 - 800_000_000, 900_000_000), on_grid((rng.next() % 3_400_000_000) as i64 - 1_700_000_000, 1_800_000_000));
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        v.push(PointE7 { lat, lng });
        lat = on_grid(lat + ((rng.next() % (2 * reach + 1)) as i64 - reach as i64) * step, 900_000_000);
        lng = on_grid(lng + ((rng.next() % (2 * reach + 1)) as i64 - reach as i64) * step, 1_800_000_000);
    }
    v
}

fn poi(rng: &mut Rng, name_id: u32) -> PoiRecord {
    PoiRecord {
        lat: rng.range(-80.0, 80.0) as f32,
        lng: rng.range(-179.0, 179.0) as f32,
        vertex_offset: NO_DATA,
        name_id,
        category: (rng.next() % 40) as u8,
        tier: 1 + (rng.next() % 3) as u8,
        flags: (rng.next() % 4) as u8,
        importance: (rng.next() % 256) as u8,
        parent_street_id: if rng.next() % 3 == 0 { NO_DATA } else { (rng.next() % 1_000_000) as u32 },
        parent_postcode_id: if rng.next() % 4 == 0 { NO_DATA } else { (rng.next() % 300) as u32 * 11 },
        parent_poly_id: if rng.next() % 5 == 0 { NO_DATA } else { (rng.next() % 0xFF_FFFF) as u32 },
    }
}

/// A polygon of `n` vertices of `encoding` whose offsets are below 2^bits, closed if it says.
fn polygon(rng: &mut Rng, encoding: u8, n: usize, bits: u32, closed: bool) -> PoiPolygon {
    let mut q: Vec<(u32, u32)> = (0..n).map(|_| ((rng.next() % (1u64 << bits)) as u32, (rng.next() % (1u64 << bits)) as u32)).collect();
    if closed {
        q.push(q[0]);
    }
    PoiPolygon { encoding, bmin_lat: rng.range(-60.0, 60.0) as f32, bmin_lng: rng.range(-170.0, 170.0) as f32, q }
}

#[test]
fn fixture_datasets_come_back_and_the_readers_read_them_as_before() {
    let mut rng = Rng::new(20261117);
    // Places: visible nodes over the globe, hidden ones and labels.
    let nodes: Vec<PlaceNode> = (0..3000u32)
        .map(|i| {
            let (lat, lng) = (rng.range(-85.0, 85.0) as f32, rng.range(-180.0, 180.0) as f32);
            let hidden = i % 9 == 4;
            let label = hidden && i % 2 == 0;
            let place_type = (rng.next() % 7) as u8;
            let rank = crate::PLACE_NODE_RANK[place_type as usize];
            let promoted = i % 5 == 1 && crate::PROMOTABLE_RANKS.contains(&rank);
            PlaceNode {
                lat,
                lng,
                name_id: (rng.next() % 4096) as u32 >> (i % 20),
                place_type,
                _pad1: if hidden { PLACE_FLAG_HIDDEN | if label { PLACE_FLAG_LABEL_OF } else { 0 } } else { 0 },
                rank_address: if hidden { 0 } else if promoted { rank + crate::PLACE_NODE_PROMOTION } else { rank },
                parent_poly_id: if label { i * 3 } else { NO_DATA },
            }
        })
        .collect();
    let (files, ids) = crate::place_files::encode(&nodes, crate::DEFAULT_ADMIN_CELL_LEVEL);
    let unit = round_trip(Kind::Places, None, &place_members(files.cells, files.nodes, files.hidden, 4096));
    let (_, back) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
    let mut back = back.into_iter().map(|(_, b)| FileBytes::Owned(b));
    let places = crate::PlaceFiles::open(back.next().unwrap(), back.next().unwrap(), back.next().unwrap()).unwrap();
    for (n, &id) in nodes.iter().zip(&ids) {
        let got = places.node(id).unwrap();
        let fields = |p: &PlaceNode| (p.lat.to_bits(), p.lng.to_bits(), p.name_id, p.place_type, p._pad1, p.rank_address, p.parent_poly_id);
        assert_eq!(fields(&got), fields(n), "node {id}");
    }
    // POIs: points and polygons of every encoding, open and closed.
    let pois: Vec<(PoiRecord, Option<PoiPolygon>)> = (0..2000u32)
        .map(|i| {
            let r = poi(&mut rng, i * 7);
            let p = (i % 3 == 1).then(|| {
                let encoding = (i / 3 % 4) as u8;
                let bits = if encoding == 3 { 1 + (i % 32) } else { 1 + (i % 16) };
                polygon(&mut rng, encoding, 1 + (i % 50) as usize, bits, i % 2 == 0)
            });
            (r, p)
        })
        .collect();
    let (r2, v2) = crate::poi_files::encode(&pois);
    let unit = round_trip(Kind::Pois, None, &members_of(Kind::Pois, vec![r2.clone(), v2.clone()]));
    let (_, back) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
    let (was, now) = (PoiRecords::open(FileBytes::Owned(r2)).unwrap(), PoiRecords::open(FileBytes::Owned(back[0].1.clone())).unwrap());
    let (v_was, v_now) = (FileBytes::Owned(v2), FileBytes::Owned(back[1].1.clone()));
    let coords = |p: Option<Vec<crate::NodeCoord>>| p.map(|v| v.iter().map(|c| (c.lat, c.lng)).collect::<Vec<_>>());
    for i in 0..pois.len() as u32 {
        let (a, b) = (was.record(i).unwrap(), now.record(i).unwrap());
        assert_eq!(a, b);
        assert_eq!(coords(now.polygon(&v_now, &b)), coords(was.polygon(&v_was, &a)), "record {i}");
        assert_eq!(a.is_polygon(), i % 3 == 1);
    }
    // Arcs at every grid, boxed from 16 vertices, dead slots among them; the polygons of their
    // rings as a cols unit.
    let mut fx = ArcFixture::new();
    let mut arcs = Vec::new();
    for i in 0..400usize {
        if i % 37 == 5 {
            fx.dead_arc();
            arcs.push(None);
            continue;
        }
        let k = (i % 4) as u8;
        let v = grid_walk(&mut rng, k, 1 + i % 60, [5, 2_000, 2_000_000][i % 3 / 2 + i % 2]);
        fx.arc(k, &v);
        arcs.push(Some(v));
    }
    for i in 0..40u32 {
        let refs = [crate::arc_fixture::Ref::fwd(i * 3), crate::arc_fixture::Ref::rev(i * 3 + 1)];
        fx.polygon(crate::arc_fixture::record(i, 8, 1.5), &[refs.to_vec()]);
    }
    fx.tombstone();
    let unit = round_trip(Kind::Arcs, None, &arc_files(&fx));
    let (_, back) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
    let files = ArcFiles::new(&back[0].1, &back[1].1);
    for (slot, want) in arcs.iter().enumerate() {
        let got = files.block(slot as u32).map(|b| {
            let mut v = Vec::new();
            arc_vertices(b, |p| v.push(p)).unwrap();
            v
        });
        assert_eq!(got.as_ref(), want.as_ref(), "slot {slot}");
    }
    round_trip(Kind::Polygons, None, &polygon_files(&fx));
}

#[test]
fn a_place_area_s_rank_comes_back() {
    // A record's last byte is a column of its own: a place area (admin_level 15) labelled town
    // (2) by the node it links, of the rank of its own place=suburb, 20 (rank_address).
    let record = AdminPolygon { place_type_override: 2, rank_address: 20, ..crate::arc_fixture::record(3, 15, 0.25) };
    let bytes = record.record_bytes().to_vec();
    assert_eq!((bytes[14], bytes[15]), (15 << 4 | 2, 20));
    let (polygons, ring_index) = crate::admin_polygon_files(&[record], 0);
    let unit = round_trip(Kind::Polygons, None, &members_of(Kind::Polygons, vec![polygons, ring_index]));
    let (_, m) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
    let records = crate::AdminRecords::open(FileBytes::Owned(m[0].1.clone()), FileBytes::Owned(m[1].1.clone()), "unit").unwrap();
    assert_eq!(records.record(0), Some(record));
}

#[test]
fn empty_members_of_every_kind_come_back() {
    let (places, _) = crate::place_files::encode(&[], crate::DEFAULT_ADMIN_CELL_LEVEL);
    round_trip(Kind::Places, None, &place_members(places.cells, places.nodes, places.hidden, 0));
    let (r2, v2) = crate::poi_files::encode(&[]);
    round_trip(Kind::Pois, None, &members_of(Kind::Pois, vec![r2, v2]));
    round_trip(Kind::Arcs, None, &members_of(Kind::Arcs, vec![crate::fixed_index::encode(&[0]).unwrap(), Vec::new(), Vec::new()]));
    // No records: an empty admin_polygons.bin (no code table) and a ring index of the end alone.
    let (polygons, ring_index) = crate::admin_polygon_files(&[], 0);
    assert!(polygons.is_empty());
    round_trip(Kind::Polygons, None, &members_of(Kind::Polygons, vec![polygons, ring_index]));
    for f in COLS_FILES {
        round_trip(Kind::Cols, Some(f), &[(f, Vec::new())]);
    }
    // A cols file of part of a row: all tail.
    round_trip(Kind::Cols, Some("addr_index.bin"), &[("addr_index.bin", vec![7; 399])]);
}

#[test]
fn a_polygon_and_an_arc_past_chunk_bytes_each_go_alone_in_a_chunk() {
    let mut rng = Rng::new(5);
    // 150,000 u32 vertices: 1,200,023 bytes of columns, between POIs that share chunks.
    let mut pois: Vec<(PoiRecord, Option<PoiPolygon>)> = (0..40_000).map(|i| (poi(&mut rng, i), Some(polygon(&mut rng, (i % 3) as u8, 3, 12, false)))).collect();
    pois[20_000].1 = Some(polygon(&mut rng, 3, 150_000, 18, true));
    let (r2, v2) = crate::poi_files::encode(&pois);
    let unit = round_trip(Kind::Pois, None, &members_of(Kind::Pois, vec![r2, v2]));
    // 80,000 deltas: 1,280,023 bytes of columns (the arc alone in its chunk, so its first vertex
    // goes whole).
    let mut fx = ArcFixture::new();
    for i in 0..3000 {
        let n = if i == 1500 { 80_001 } else { 2 + i % 40 };
        fx.arc(0, &grid_walk(&mut rng, 0, n, 3_000));
    }
    let arcs = round_trip(Kind::Arcs, None, &arc_files(&fx));
    for (unit, section) in [(&unit, 1), (&arcs, 0)] {
        let chunks = &sections_of(unit).0[section].0;
        let alone: Vec<_> = chunks.iter().filter(|c| c.1 > CHUNK_BYTES).collect();
        assert_eq!(alone.len(), 1);
        assert_eq!(alone[0].0, 1);
        assert!(chunks.len() >= 3 && chunks.iter().all(|c| c.1 <= CHUNK_BYTES || c.0 == 1));
    }
}

#[test]
fn a_dictionary_of_65535_entries_and_a_block_past_256_kib_come_back() {
    let mut rng = Rng::new(65535);
    let mut pois: Vec<(PoiRecord, Option<PoiPolygon>)> = (0..65_535u32)
        .map(|i| {
            let r = PoiRecord { importance: i as u8, flags: (i >> 8) as u8, parent_postcode_id: i * 4, ..poi(&mut rng, i) };
            (r, None)
        })
        .collect();
    // 70,000 vertices of 32 bits each: a block of 280,009 bytes.
    pois[100].1 = Some(polygon(&mut rng, 1, 70_000, 16, false));
    let (r2, v2) = crate::poi_files::encode(&pois);
    assert!(v2.len() > 256 << 10);
    let unit = round_trip(Kind::Pois, None, &members_of(Kind::Pois, vec![r2, v2]));
    // The dictionaries and the footer: R2's tail.
    let tail = sections_of(&unit).0[0].1.len();
    assert_eq!(tail, 65_535 * 5 + 65_535 * 4 + 24);
}

// ------------------------------------------------------------------ the golden units

/// The sets the golden units hold: a case, its kind, its cols file, its members.
fn golden_sets() -> Vec<(&'static str, Kind, Option<&'static str>, Files)> {
    let place = testdata_rows("place_files.tsv").into_iter().find(|r| r[0] == "promoted nodes of every promotable type").unwrap();
    let pois = testdata_rows("poi_files.tsv").into_iter().find(|r| r[0] == "the widths' and varints' edges").unwrap();
    let mut fx = ArcFixture::new();
    fx.arc(0, &[PointE7 { lat: 10, lng: -20 }, PointE7 { lat: 13, lng: -18 }, PointE7 { lat: -7, lng: 2 }]);
    fx.dead_arc();
    let line: Vec<PointE7> = (0..17).map(|i| PointE7 { lat: 450_000_000 + 300 * i, lng: 80_000_000 - 500 * i + 100 * (i % 3) }).collect();
    fx.arc(1, &line);
    fx.arc(2, &[PointE7 { lat: -1000, lng: 2000 }]);
    // A ring of nine refs (one boxed chunk) and one of two (no box).
    use crate::arc_fixture::{record, Ref};
    fx.polygon(record(1, 2, 1.0), &[[0, 2, 3, 0, 2, 3, 0, 2, 3].map(Ref::fwd).to_vec()]);
    fx.tombstone();
    fx.polygon(record(2, 4, 1.0), &[vec![Ref::rev(3), Ref::fwd(0)]]);
    // Four records, two of one triple, a tombstone among them, their ring blocks 96, 64 and 0 bytes
    // long and the last's to 200.
    let mut rows = Vec::new();
    for (ring_offset, name_id, area, country_code, admin_level) in [(0, 7, 0.5f32, 528u16, 2u8), (96, 11, 0.0625, 528, 8), (160, 12, 3.25, 528, 8), (160, NO_DATA, 0.0, 0, 0)] {
        rows.push(AdminPolygon {
            ring_offset, ring_bytes: 0, name_id, admin_level, place_type_override: (admin_level == 8) as u8, rank_address: 2 * admin_level, area,
            country_code, secondary_part: false,
        });
    }
    let (polygons, ring_index) = crate::admin_polygon_files(&rows, 200);
    // A street way group's row (140 bytes) and part of another.
    let ways: Vec<u8> = (0..145u32).map(|i| (i * 7 % 251) as u8).collect();
    vec![
        ("promoted nodes and their names", Kind::Places, None, place_members(hex(&place[2]), hex(&place[3]), hex(&place[4]), 32)),
        ("the widths' and varints' edges", Kind::Pois, None, members_of(Kind::Pois, vec![hex(&pois[3]), hex(&pois[4])])),
        ("three arcs, a dead slot, a box and two rings", Kind::Arcs, None, arc_files(&fx)),
        ("a street way group and part of a row", Kind::Cols, Some("street_ways.bin"), vec![("street_ways.bin", ways)]),
        ("four polygons of three triples, a tombstone", Kind::Polygons, None, members_of(Kind::Polygons, vec![polygons, ring_index])),
    ]
}

const GOLDEN: &str = "transport_units.tsv";

/// Writes geocoder/testdata/transport_units.tsv: cargo test --release write_golden_units -- --ignored.
#[test]
#[ignore]
fn write_golden_units() {
    let mut out = String::from(
        "# Transport units of a few hundred bytes, a kind each: what the case covers, its kind, its cols\n\
         # file (- for the other kinds), its members (name:hex, joined by ;), the unit as hex (the\n\
         # stream before zstd, transport.rs) and the files beside the members the encoder reads (an\n\
         # arcs unit's admin_ring_index.bin; - for none). The server's transport tests decode each unit\n\
         # to its members and encode the members back to it, which pins the stream: a change to these\n\
         # is a change of TRANSPORT_VERSION. Written by the transport tests' write_golden_units.\n\
         case\tkind\tfile\tmembers\tunit\tbeside\n",
    );
    for (case, kind, file, files) in golden_sets() {
        let dir = dir_of(&files);
        let unit = unit_of(kind, dir.path(), file);
        let hexes = |want: bool| -> Vec<String> {
            let held = members_in(kind, &files);
            files.iter().filter(|f| held.iter().any(|h| h.0 == f.0) == want).map(|(n, b)| format!("{n}:{}", to_hex(b))).collect()
        };
        let beside = hexes(false);
        let beside = if beside.is_empty() { "-".to_string() } else { beside.join(";") };
        out += &format!("{case}\t{}\t{}\t{}\t{}\t{beside}\n", kind.name(), file.unwrap_or("-"), hexes(true).join(";"), to_hex(&unit));
    }
    std::fs::write(format!("{}/../testdata/{GOLDEN}", env!("CARGO_MANIFEST_DIR")), out).unwrap();
}

/// The golden units, as (kind, file, members, unit, the files beside the members).
fn golden_units() -> Vec<(Kind, Option<String>, Files, Vec<u8>, Files)> {
    let files = |list: &str| -> Files {
        if list == "-" {
            return Vec::new();
        }
        list.split(';')
            .map(|m| {
                let (name, bytes) = m.split_once(':').unwrap();
                let name = Kind::ALL.iter().flat_map(|k| k.members()).chain(&COLS_FILES).find(|&&n| n == name).unwrap();
                (*name, hex(bytes))
            })
            .collect()
    };
    testdata_rows(GOLDEN)
        .into_iter()
        .map(|r| {
            let kind = Kind::from_name(&r[1]).unwrap();
            let file = (r[2] != "-").then(|| r[2].clone());
            (kind, file, files(&r[3]), hex(&r[4]), files(&r[5]))
        })
        .collect()
}

#[test]
fn the_golden_units_decode_to_their_members_and_encode_back() {
    let units = golden_units();
    assert_eq!(units.iter().map(|u| u.0).collect::<Vec<_>>(), Kind::ALL);
    for (kind, file, members, unit, beside) in &units {
        assert!(unit.len() < 1024, "{}: {} bytes", kind.name(), unit.len());
        let (k, got) = decoded(unit).unwrap_or_else(|(e, _)| panic!("{e}"));
        assert_eq!(k, *kind);
        assert_eq!(got, members.iter().map(|(n, b)| (n.to_string(), b.clone())).collect::<Vec<_>>());
        let dir = dir_of(&[members.clone(), beside.clone()].concat());
        assert!(unit_of(*kind, dir.path(), file.as_deref()) == *unit, "{} encodes to another unit", kind.name());
    }
    // The sets they hold are the sets the golden writer takes.
    let sets = golden_sets();
    for ((_, _, members, _, beside), (case, _, _, want)) in units.iter().zip(&sets) {
        assert!([members.clone(), beside.clone()].concat() == *want, "{case}");
    }
}

// ------------------------------------------------------------------ refusals

#[test]
fn a_truncated_unit_is_refused_and_its_members_get_only_what_came_before() {
    for (kind, _, members, unit, _) in golden_units() {
        for len in 0..unit.len() {
            let (e, got) = decoded(&unit[..len]).err().unwrap_or_else(|| panic!("{} decoded from {len} bytes", kind.name()));
            assert!(e.to_string().contains("ends early"), "{}: {e}", kind.name());
            for (g, (name, want)) in got.iter().zip(&members) {
                assert!(want.starts_with(g), "{name} from {len} bytes of the unit");
            }
        }
    }
}

#[test]
fn a_unit_with_bytes_past_its_end_or_another_version_or_kind_is_refused() {
    let units = golden_units();
    let unit = &units[0].3;
    assert!(refusal(&[unit.as_slice(), &[0]].concat()).contains("bytes after the last section"));
    let mut next = unit.clone();
    next[4] = TRANSPORT_VERSION as u8 + 1;
    assert_eq!(refusal(&next), format!("transport: a unit of transport version {}: this build reads version {TRANSPORT_VERSION} only", TRANSPORT_VERSION + 1));
    let mut v1 = unit.clone();
    v1[4] = 1;
    assert_eq!(refusal(&v1), format!("transport: a unit of transport version 1: this build reads version {TRANSPORT_VERSION} only"));
    let mut k9 = unit.clone();
    k9[8] = 9;
    assert_eq!(refusal(&k9), "transport: a unit of kind 9, which this build doesn't know");
    assert_eq!(refusal(b"GTT2\x01\x00\x00\x00"), "transport: not a transport unit (no GTT1)");
    // A places unit naming its members out of order, a cols file named as a path.
    let out_of_order = Stream::head(Kind::Places, &[("place_nodes.bin", 8), ("place_cells.bin", 0), ("place_hidden.bin", 0), ("strings_core.bin", 16)], None);
    assert!(refusal(&out_of_order.0).contains("member place_nodes.bin where place_cells.bin goes"));
    let path = Stream::head(Kind::Cols, &[("../x.bin", 0)], Some(&[(4, 0)]));
    assert!(refusal(&path.0).contains("no plain file name"));
    let width = Stream::head(Kind::Cols, &[("x.bin", 0)], Some(&[(3, 0)]));
    assert!(refusal(&width.0).contains("a field of 3 bytes"));
    let mixed = Stream::head(Kind::Cols, &[("x.bin", 0)], Some(&[(4, 0), (2, 0)]));
    assert!(refusal(&mixed.0).contains("a field of 2 bytes in a column of 4-byte values"));
    let skipped = Stream::head(Kind::Cols, &[("x.bin", 0)], Some(&[(4, 0), (4, 2)]));
    assert!(refusal(&skipped.0).contains("a field in column 2 where the next is 1"));
}

#[test]
fn an_encoding_a_column_cant_hold_is_refused() {
    let cols = |enc: u8| Stream::head(Kind::Cols, &[("x.bin", 4)], Some(&[(4, 0)])).chunk(1, &[(enc, 7u32.to_le_bytes().to_vec())]).end(&[]).0;
    assert_eq!(decoded(&cols(R)).map(|d| d.1).ok(), Some(vec![("x.bin".to_string(), 7u32.to_le_bytes().to_vec())]));
    assert!(refusal(&cols(b'X')).contains("a column encoded 'X'"));
    // P restarts at a polygon's first vertex: a row's field has none.
    assert!(refusal(&cols(P)).contains("a column encoded 'P'"));
    let part = Stream::head(Kind::Cols, &[("x.bin", 4)], Some(&[(4, 0)])).chunk(1, &[(R, vec![1, 2, 3])]).end(&[]);
    assert!(refusal(&part.0).contains("a column of 3 bytes of 4-byte values"));
}

/// A reader counting what it hands out.
struct Counted<'a>(&'a [u8], Rc<RefCell<usize>>);

impl Read for Counted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        *self.1.borrow_mut() += n;
        Ok(n)
    }
}

#[test]
fn a_chunk_past_chunk_bytes_is_refused_before_its_bytes_are_read() {
    let head = || Stream::head(Kind::Cols, &[("x.bin", 1 << 30)], Some(&[(1, 0)]));
    // Two rows that claim a column of CHUNK_BYTES + 1, one that claims MAX_CHUNK_BYTES + 1.
    for (units, len) in [(2u32, CHUNK_BYTES + 1), (1, MAX_CHUNK_BYTES + 1)] {
        let mut s = head().0;
        s.extend(units.to_le_bytes());
        s.push(R);
        s.extend((len as u32).to_le_bytes());
        s.extend(vec![0; 64]);
        let read = Rc::new(RefCell::new(0));
        let scratch = ScratchDir::new();
        let e = decode(Counted(&s, read.clone()), scratch.path(), |_| Ok(io::sink())).err().unwrap();
        assert!(e.to_string().contains(&format!("a chunk of {units} units past")), "{e}");
        assert_eq!(*read.borrow(), s.len() - 64);
    }
}

#[test]
fn declared_place_sizes_bound_name_rows_before_scratch_is_opened() {
    use crate::place_files::{BLOCK_ROWS, FOOTER_BYTES, HIDDEN_FOOTER_BYTES, HIDDEN_POINT_BYTES, MASK_BYTES, TABLE_ENTRY_BYTES};
    let block = MASK_BYTES + TABLE_ENTRY_BYTES;
    for (node_bytes, hidden_bytes, max_rows) in [
        (block - 1, HIDDEN_POINT_BYTES - 1, 0),
        (2 * block - 1, HIDDEN_POINT_BYTES - 1, BLOCK_ROWS),
        (0, 2 * HIDDEN_POINT_BYTES - 1, 1),
        (block, HIDDEN_POINT_BYTES, BLOCK_ROWS + 1),
    ] {
        let mut stream = Stream::head(Kind::Places, &[
            ("place_cells.bin", 0), ("place_nodes.bin", (FOOTER_BYTES + node_bytes) as u64),
            ("place_hidden.bin", (HIDDEN_FOOTER_BYTES + hidden_bytes) as u64), ("strings_core.bin", 16),
        ], None).0;
        stream.extend_from_slice(&1u32.to_le_bytes());
        stream.extend_from_slice(&(max_rows as u32 + 1).to_le_bytes());
        let dir = ScratchDir::new();
        let err = decode(&stream[..], &dir.path().join("missing"), |_| Ok(io::sink())).err().unwrap();
        assert_eq!(err.to_string(), "transport: more place name rows than the declared members can hold");
    }
}

#[test]
fn name_rows_match_the_total_of_visible_and_hidden_rows() {
    let visible = PlaceNode { lat: 1.0, lng: 2.0, name_id: 0, place_type: 1, _pad1: 0, rank_address: 16, parent_poly_id: NO_DATA };
    let hidden = PlaceNode { _pad1: PLACE_FLAG_HIDDEN, rank_address: 0, ..visible };
    let (places, _) = crate::place_files::encode(&[visible, hidden], crate::DEFAULT_ADMIN_CELL_LEVEL);
    let files = place_members(places.cells, places.nodes, places.hidden, 1);
    let original = round_trip(Kind::Places, None, &files);
    let mut r = Input::new(original.as_slice());
    container::read_head(&mut r).unwrap();
    let header = r.pos() as usize;
    let scratch = ScratchDir::new();
    names::decode(&mut r, scratch.path(), &mut io::sink(), u64::MAX).unwrap();
    let geometry = &original[r.pos() as usize..];
    for (rows, why) in [(1, "missing place name row"), (3, "extra place name rows")] {
        let mut stream = original[..header].to_vec();
        names::encode(&mut stream, &test_pool(1), &vec![0; rows]).unwrap();
        stream.extend_from_slice(geometry);
        assert_eq!(refusal(&stream), format!("transport: {why}"));
    }
}

/// A places unit of one cell holding the rows of its one block, of entry `entry` (lat base, lng
/// base, wl, wg, wn, k) and rows `rows` (lat and lng less the bases, type field, name), and no
/// hidden nodes.
fn place_block(entry: [u64; 6], rows: &[[u64; 4]], nodes_size: u64) -> Vec<u8> {
    let field = |i: usize, w: usize| raw(w, &rows.iter().map(|r| r[i]).collect::<Vec<_>>());
    let cols = [raw(4, &[entry[0]]), raw(4, &[entry[1]]), raw(1, &[entry[2]]), raw(1, &[entry[3]]), raw(1, &[entry[4]]), raw(1, &[entry[5]]), field(0, 4), field(1, 4), field(2, 1)];
    let n = rows.len() as u32;
    let cells = crate::place_files::encode_cells(&[(0x100, 0)], n).unwrap();
    let pool = test_pool(8);
    let mut s = Stream::head(Kind::Places, &[("place_cells.bin", cells.len() as u64), ("place_nodes.bin", nodes_size), ("place_hidden.bin", 16), ("strings_core.bin", pool.len() as u64)], None);
    names::encode(&mut s.0, &pool, &rows.iter().map(|r| r[3] as u32).collect::<Vec<_>>()).unwrap();
    s = s.chunk(1, &[raw(4, &[0x100]), raw(4, &[0])])
        .end(&n.to_le_bytes())
        .chunk(1, &cols)
        .end(&[&n.to_le_bytes()[..], b"PNL6"].concat());
    // No hidden nodes: widths 0 and 0, no rows.
    s.0.extend([0, 0]);
    s.end(&[]).0
}

/// A places unit of no visible nodes and these hidden rows (lat, lng, parent + 1, type, name) at
/// widths `widths`, its hidden section's tail `tail`.
fn hidden_unit(widths: [u8; 2], rows: &[[u64; 5]], hidden_size: u64, tail: &[u8]) -> Vec<u8> {
    let cells = crate::place_files::encode_cells(&[], 0).unwrap();
    let field = |i: usize, w: usize| raw(w, &rows.iter().map(|r| r[i]).collect::<Vec<_>>());
    let pool = test_pool(8);
    let mut s = Stream::head(Kind::Places, &[("place_cells.bin", cells.len() as u64), ("place_nodes.bin", 8), ("place_hidden.bin", hidden_size), ("strings_core.bin", pool.len() as u64)], None);
    names::encode(&mut s.0, &pool, &rows.iter().map(|r| r[4] as u32).collect::<Vec<_>>()).unwrap();
    s = s.end(&0u32.to_le_bytes())
        .end(&[&0u32.to_le_bytes()[..], b"PNL6"].concat());
    s.0.extend(widths);
    if !rows.is_empty() {
        s = s.chunk(rows.len() as u32, &[field(0, 4), field(1, 4), field(2, 4), field(3, 1)]);
    }
    s.end(tail).0
}

#[test]
fn hidden_rows_pack_at_the_widths_the_stream_gives_which_must_be_their_largest() {
    let no = u64::from(NO_DATA);
    let rows = [[1, 2, 6, 3, no], [3, 4, 0, 2, 4]];
    let (_, m) = decoded(&hidden_unit([3, 2], &rows, 2 * 9 + 8 + 16, &[])).unwrap_or_else(|(e, _)| panic!("{e}"));
    let want: Vec<crate::place_files::HiddenRow> = rows
        .iter()
        .map(|r| crate::place_files::HiddenRow { lat: r[0] as u32, lng: r[1] as u32, parent: r[2] as u32, place_type: r[3] as u32, name: r[4] as u32 })
        .collect();
    assert_eq!(m[2].1, crate::place_files::encode_hidden(&want).unwrap());
    assert_eq!(refusal(&hidden_unit([2, 2], &rows, 42, &[])), "place files: a hidden node past its file's widths");
    assert_eq!(refusal(&hidden_unit([4, 2], &rows, 42, &[])), "place files: place_hidden.bin's widths are not its nodes' largest");
    assert_eq!(refusal(&hidden_unit([3, 5], &rows, 42, &[])), "place files: place_hidden.bin's widths past a parent's or a type's");
    assert_eq!(refusal(&hidden_unit([3, 2], &[[1, 2, 0, 3, no]], 42, &[])), "place files: a hidden node without a name that labels no polygon");
    assert_eq!(refusal(&hidden_unit([3, 2], &rows, 42, &[1])), "transport: hidden place nodes with bytes after them");
    // None: the footer alone.
    let (_, m) = decoded(&hidden_unit([0, 0], &[], 16, &[])).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[2].1, crate::place_files::encode_hidden(&[]).unwrap());
}

#[test]
fn cities_place_coordinates_round_trip_through_transport_and_the_reader() {
    use crate::place_files::{encode_cells, encode_hidden, CITIES_GRID_K};

    let scale = 1u32 << CITIES_GRID_K;
    let lat_base = 90 * scale + 5;
    let lng_base = 180 * scale - 9;
    // Both rows have type 2 and name rank 0. The delta widths are 2 and 1.
    // The rows have deltas (0, 0) and (3, 1) from the bases.
    let nodes = [
        &[4, 0, 0, 0, 0b0011_1000][..],
        &lat_base.to_le_bytes(),
        &lng_base.to_le_bytes(),
        &[0, 0, 0, 0, 2, 1, 0, CITIES_GRID_K as u8],
        &2u32.to_le_bytes(),
        b"PNL6",
    ].concat();
    let files = place_members(encode_cells(&[(0x100, 0)], 2).unwrap(), nodes, encode_hidden(&[]).unwrap(), 1);
    let dir = dir_of(&files);
    let unit = unit_of(Kind::Places, dir.path(), None);
    let (kind, members) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(kind, Kind::Places);
    assert_eq!(members.len(), files.len());
    let mut bytes = members.into_iter().zip(files).map(|((name, bytes), (want_name, want))| {
        assert_eq!(name, want_name);
        assert_eq!(bytes, want);
        FileBytes::Owned(bytes)
    });
    let [cells, nodes, hidden, _core] = std::array::from_fn(|_| bytes.next().unwrap());
    let places = crate::PlaceFiles::open(cells, nodes, hidden).unwrap();
    assert_eq!(places.visible(), 2);
    for (row, (lat, lng)) in [(5, -9), (8, -8)].into_iter().enumerate() {
        let node = places.node(row as u32).unwrap();
        assert_eq!((node.lat, node.lng), (lat as f32 / scale as f32, lng as f32 / scale as f32));
        assert_eq!(node.name_id, 0);
    }
}

#[test]
fn a_width_past_its_familys_most_or_a_value_past_its_width_is_refused() {
    // One row of a 7-bit name: the block's mask (its one type, so no rank bits), a byte of bits,
    // the 16-byte table entry, the footer.
    let ok = place_block([5, 6, 0, 0, 3, 0], &[[0, 0, 2, 7]], 4 + 1 + 16 + 8);
    let (_, m) = decoded(&ok).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[1].1, [&[4, 0, 0, 0, 7][..], &5u32.to_le_bytes(), &6u32.to_le_bytes(), &[0, 0, 0, 0, 0, 0, 3, 0], &[1, 0, 0, 0], b"PNL6"].concat());
    assert_eq!(m[0].1, crate::place_files::encode_cells(&[(0x100, 0)], 1).unwrap());
    // A block on the place grid keeps its k; the rank among a mask of two types takes a bit.
    let grid = place_block([5, 6, 1, 0, 3, 16], &[[0, 0, 2, 7], [1, 0, 6, 1]], 4 + 2 + 16 + 8);
    let (_, m) = decoded(&grid).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[1].1, [&[0x44, 0, 0, 0, 0xFC, 0][..], &5u32.to_le_bytes(), &6u32.to_le_bytes(), &[0, 0, 0, 0, 1, 0, 3, 16], &[2, 0, 0, 0], b"PNL6"].concat());
    assert_eq!(refusal(&place_block([5, 6, 33, 0, 3, 0], &[[0, 0, 2, 7]], 29)), "transport: a place block's width past 32 bits");
    assert_eq!(refusal(&place_block([5, 6, 0, 0, 3, 15], &[[0, 0, 2, 7]], 29)), "transport: a place block's grid exponent of 15");
    assert_eq!(refusal(&place_block([5, 6, 0, 0, 2, 0], &[[0, 0, 2, 7]], 29)), "transport: a value of 7 in a field of 2 bits");
    assert_eq!(refusal(&place_block([5, 6, 0, 0, 3, 0], &[[0, 0, 32, 7]], 29)), "transport: a place row's type field past 31");
    // A polygon of encoding 0 at 17 bits a latitude: u16 vertices are 16 bits at most.
    // One vertex (1, 1): a 6-byte header, its bits, the pad.
    let polygon = |tag: u64, wl: u64| {
        let narrow = if tag & 3 == 3 { vec![] } else { vec![1] };
        let wide = if tag & 3 == 3 { vec![1] } else { vec![] };
        let cols = [raw(1, &[tag]), raw(4, &[1]), raw(8, &[0]), raw(8, &[0]), raw(1, &[wl]), raw(1, &[1]), raw(2, &narrow), raw(2, &narrow), raw(4, &wide), raw(4, &wide)];
        let size = 6 + (wl + 1).div_ceil(8) + 8;
        Stream::head(Kind::Pois, &[("poi_records.bin", 0), ("poi_vertices.bin", size)], None).end(&[]).chunk(1, &cols).end(&[0; 8]).0
    };
    assert!(decoded(&polygon(0, 16)).is_ok());
    assert_eq!(refusal(&polygon(0, 17)), "transport: a polygon's vertex width past its encoding's 16 bits");
    assert!(decoded(&polygon(3, 32)).is_ok());
    assert_eq!(refusal(&polygon(3, 33)), "transport: a polygon's vertex width past its encoding's 32 bits");
}

/// An arcs unit of one chunk of these slots' vertex counts, the arcs' flags, first vertex refs and
/// first vertices (zigzagged, for refs of 0), their deltas, and the chunk's header exceptions.
struct ArcChunk<'a> {
    counts: &'a [u64],
    flags: &'a [u64],
    refs: &'a [u64],
    firsts: &'a [(u64, u64)],
    deltas: &'a [(u64, u64)],
    exceptions: &'a [(u64, u64)],
}

impl ArcChunk<'_> {
    fn unit(&self, vertices: u64) -> Vec<u8> {
        let cols = [
            raw(4, self.counts),
            raw(1, self.flags),
            raw(2, self.refs),
            raw(8, &self.firsts.iter().map(|d| d.0).collect::<Vec<_>>()),
            raw(8, &self.firsts.iter().map(|d| d.1).collect::<Vec<_>>()),
            raw(8, &self.deltas.iter().map(|d| d.0).collect::<Vec<_>>()),
            raw(8, &self.deltas.iter().map(|d| d.1).collect::<Vec<_>>()),
            raw(4, &self.exceptions.iter().map(|e| e.0).collect::<Vec<_>>()),
            raw(1, &self.exceptions.iter().map(|e| e.1).collect::<Vec<_>>()),
        ];
        // The index of the first slot's block running over every byte, the others empty after it.
        let offsets: Vec<u32> = std::iter::once(0).chain(std::iter::repeat_n(vertices as u32, self.counts.len())).collect();
        let index = crate::fixed_index::encode(&offsets).unwrap().len() as u64;
        Stream::head(Kind::Arcs, &[("arc_index.bin", index), ("arc_vertices.bin", vertices), ("admin_rings.bin", 0)], None)
            .chunk(self.counts.len() as u32, &cols)
            .end(&[])
            .end(&[])
            .0
    }
}

#[test]
fn an_arc_whose_groups_or_deltas_overrun_its_count_is_refused() {
    // Three vertices at grid 0 from (0, 0): flags, the first vertex (8 bytes), one short group of
    // two deltas whose header the rule gives (zz deltas (1, 2) and (3, 4): widths 2 and 3, the
    // latitude's padded to 5 for 8 bits a delta).
    let ok = ArcChunk { counts: &[3, 0], flags: &[0], refs: &[0], firsts: &[(0, 0)], deltas: &[(1, 2), (3, 4)], exceptions: &[] };
    let want = crate::arc_fixture::arc_block_of_deltas(0, (0, 0), &[(-1, 1), (-2, 2)]);
    assert_eq!(want.len(), 9 + 3);
    assert_eq!(want[9], 0x53);
    let (_, m) = decoded(&ok.unit(12)).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[0].1, crate::fixed_index::encode(&[0, 12, 12]).unwrap());
    assert_eq!(m[1].1, want);
    assert!(refusal(&ArcChunk { deltas: &[(1, 2), (3, 4), (5, 6)], ..ok }.unit(12)).contains("the arcs' deltas: 3 values where the chunk's units have 2"));
    assert!(refusal(&ArcChunk { counts: &[3, 2], ..ok }.unit(12)).contains("an arc's flags: 1 values where the chunk's units have 2"));
    assert!(refusal(&ArcChunk { refs: &[0, 0], ..ok }.unit(12)).contains("an arc's first vertex ref: 2 values where the chunk's units have 1"));
    assert!(refusal(&ArcChunk { firsts: &[], ..ok }.unit(12)).contains("an arc's first vertex: 0 values where the chunk's units have 1"));
    // A delta past the base width's 15 bits more.
    assert_eq!(refusal(&ArcChunk { deltas: &[(1 << 16, 2), (3, 4)], ..ok }.unit(12)), "transport: a group's delta wider than its arc's base width allows");
    // A header exception: widths 4 and 4 where the rule gives 5 and 3, which the stream holds and
    // decode packs; one the rule gives, one past the chunk's groups, more than its groups.
    let wide = ArcChunk { exceptions: &[(0, 0x44)], ..ok };
    let (_, m) = decoded(&wide.unit(12)).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[1].1, [crate::arc_fixture::head_bytes(0, 0, 0), vec![0x44, 0x31, 0x42]].concat());
    assert_eq!(refusal(&ArcChunk { exceptions: &[(0, 0x53)], ..ok }.unit(12)), "transport: a header exception at group 0 that the rule gives");
    assert_eq!(refusal(&ArcChunk { exceptions: &[(5, 0x44)], ..ok }.unit(12)), "transport: header exceptions past the chunk's 1 groups");
    assert_eq!(refusal(&ArcChunk { exceptions: &[(0, 0x44), (0, 0x44)], ..ok }.unit(12)), "transport: 2 header exceptions for 1 groups");
    // A first vertex past i32.
    let far = ArcChunk { counts: &[1], firsts: &[(container::zigzag(1 << 31), 0)], deltas: &[], ..ok };
    assert_eq!(refusal(&far.unit(9)), "transport: an arc's first vertex past 32 bits");
}

#[test]
fn a_first_vertex_ref_names_an_endpoint_of_the_window_or_is_refused() {
    // Two arcs, the second starting where the first ends (side 1, gap 1: ref 2) or starts (side
    // 0: ref 1); the first arc ends at (-2, 2) in grid units.
    let first = crate::arc_fixture::arc_block_of_deltas(0, (0, 0), &[(-1, 1), (-1, 1)]);
    let from_end = crate::arc_fixture::arc_block_of_deltas(0, (-2, 2), &[(5, 5)]);
    let from_start = crate::arc_fixture::arc_block_of_deltas(0, (0, 0), &[(5, 5)]);
    let two = |r: u64| ArcChunk {
        counts: &[3, 2],
        flags: &[0, 0],
        refs: if r == 0 { &[0, 0] } else if r == 1 { &[0, 1] } else { &[0, 2] },
        firsts: if r == 0 { &[(0, 0), (0, 0)] } else { &[(0, 0)] },
        deltas: &[(1, 2), (1, 2), (10, 10)],
        exceptions: &[],
    };
    for (r, second) in [(1, &from_start), (2, &from_end)] {
        let size = (first.len() + second.len()) as u64;
        let (_, m) = decoded(&two(r).unit(size)).unwrap_or_else(|(e, _)| panic!("{e}"));
        assert_eq!(m[1].1, [first.clone(), second.clone()].concat(), "ref {r}");
    }
    // The first arc of a chunk has no window; a ref two arcs back from the second, one.
    let alone = ArcChunk { counts: &[2], flags: &[0], refs: &[1], firsts: &[], deltas: &[(10, 10)], exceptions: &[] };
    assert_eq!(refusal(&alone.unit(11)), "transport: a first vertex's ref 1 arcs back, past the 0 of its window");
    let back2 = ArcChunk { refs: &[0, 3], firsts: &[(0, 0)], ..two(1) };
    assert_eq!(refusal(&back2.unit(30)), "transport: a first vertex's ref 2 arcs back, past the 1 of its window");
    // An endpoint off the grid of the arc that names it: the first arc at grid 0 ends at (-2, 2),
    // which a grid-1 arc (100 e7) can't start at.
    let off = ArcChunk { flags: &[0, 1], refs: &[0, 2], ..two(2) };
    assert_eq!(refusal(&off.unit(30)), "transport: a first vertex's ref to an endpoint off the arc's grid");
}

/// The columns of an arcs unit's chunks: arcs whose first vertex goes as a ref, arcs whose first
/// vertex goes whole, header exceptions.
fn arc_unit_columns(unit: &[u8]) -> (u64, u64, u64) {
    let mut input = Input::new(unit);
    let head = container::read_head(&mut input).unwrap();
    assert_eq!(head.kind, Kind::Arcs);
    let (mut refs, mut misses, mut exceptions) = (0, 0, 0);
    let mut chunk = Chunk::default();
    while chunk.read(&mut input, &arcs::SLOTS).unwrap().is_some() {
        let mut c = chunk.col(arcs::REF);
        for _ in 0..c.len() {
            if c.next(&chunk.buf) == 0 {
                misses += 1;
            } else {
                refs += 1;
            }
        }
        exceptions += chunk.col(arcs::EXC_AT).len() as u64;
    }
    (refs, misses, exceptions)
}

#[test]
fn arcs_that_share_their_junctions_send_refs_and_canonical_blocks_no_header_exceptions() {
    // The lattice of the arc fixtures: 400 arcs at every grid, rings of arcs end to end.
    let mut rng = Rng::new(20261205);
    let mut fx = ArcFixture::new();
    let mut at = PointE7 { lat: 470_000_000, lng: 80_000_000 };
    for i in 0..400usize {
        let k = (i % 4) as u8;
        let step = crate::arc_fixture::grid_step(k);
        let start = PointE7 { lat: at.lat / 2000 * 2000, lng: at.lng / 2000 * 2000 };
        let mut v = vec![start];
        for _ in 0..1 + i % 30 {
            let p = *v.last().unwrap();
            v.push(PointE7 { lat: p.lat + ((rng.next() % 41) as i64 - 20) * step, lng: p.lng + ((rng.next() % 41) as i64 - 20) * step });
        }
        // The next arc starts where this one ends, on the coarsest grid.
        let end = PointE7 { lat: v.last().unwrap().lat / 2000 * 2000, lng: v.last().unwrap().lng / 2000 * 2000 };
        *v.last_mut().unwrap() = end;
        at = end;
        fx.arc(k, &v);
    }
    let unit = round_trip(Kind::Arcs, None, &arc_files(&fx));
    let (refs, misses, exceptions) = arc_unit_columns(&unit);
    assert_eq!((refs, misses, exceptions), (399, 1, 0));
    // Blocks of the shared vectors, canonical too.
    let mut vectors = ArcFixture::new();
    for r in testdata_rows("arc_blocks.tsv") {
        vectors.arc_block(hex(&r[3]));
    }
    assert_eq!(arc_unit_columns(&round_trip(Kind::Arcs, None, &arc_files(&vectors))).2, 0);
}

/// A fixture of `arcs` arcs of one vertex each (some dead) and `polygons` polygons, each a ring of
/// 1 to 40 refs to random live slots (some reversed), with tombstones among them.
fn ring_fixture(rng: &mut Rng, arcs: u32, polygons: u32) -> ArcFixture {
    use crate::arc_fixture::{record, Ref};
    let mut fx = ArcFixture::new();
    let mut live = Vec::new();
    for i in 0..arcs {
        if i % 13 == 7 {
            fx.dead_arc();
            continue;
        }
        let p = PointE7 { lat: (rng.next() % 1_000_000) as i64 - 500_000, lng: (rng.next() % 2_000_000) as i64 - 1_000_000 };
        live.push(fx.arc(0, &[p, PointE7 { lat: p.lat + 7, lng: p.lng - 3 }]));
    }
    for i in 0..polygons {
        if i % 11 == 4 {
            fx.tombstone();
            continue;
        }
        let n = 1 + (rng.next() % 40) as usize;
        let ring: Vec<Ref> = (0..n).map(|_| Ref { slot: live[(rng.next() % live.len() as u64) as usize], reversed: rng.next() % 3 == 0 }).collect();
        fx.polygon(record(i, 8, 1.0), &[ring]);
    }
    fx
}

#[test]
fn ring_chunks_come_back_boxed_by_their_arcs_over_chunks_and_pages() {
    let mut rng = Rng::new(20261206);
    // Few: one transport chunk. Many: 40,000 slots over many pages of extents, and rings enough
    // for several transport chunks, each starting its first refs from 0 again.
    for (arcs, polygons) in [(30, 20), (40_000, 25_000)] {
        let fx = ring_fixture(&mut rng, arcs, polygons);
        let files = arc_files(&fx);
        assert!(files[2].1.len() > 100);
        let unit = round_trip(Kind::Arcs, None, &files);
        let chunks = sections_of(&unit).0[1].0.len();
        assert!(if arcs > 1000 { chunks >= 3 } else { chunks == 1 }, "{chunks} chunks of rings");
        // The readers take the rings as before.
        let (_, back) = decoded(&unit).unwrap_or_else(|(e, _)| panic!("{e}"));
        assert!(back[2].1 == files[2].1);
    }
}

#[test]
fn rings_whose_boxes_or_lengths_are_not_their_arcs_are_refused_by_encode() {
    use crate::arc_fixture::{record, Ref};
    let refused = |files: &[(&str, Vec<u8>)]| {
        let dir = dir_of(files);
        encode(Kind::Arcs, dir.path(), None, io::sink()).err().unwrap_or_else(|| panic!("encoded")).to_string()
    };
    let mut fx = ArcFixture::new();
    for i in 0..12 {
        fx.arc(1, &[PointE7 { lat: 100 * i, lng: -200 * i }, PointE7 { lat: 100 * i + 300, lng: 0 }]);
    }
    fx.polygon(record(1, 2, 1.0), &[(0..12).map(Ref::fwd).collect()]);
    let files = arc_files(&fx);
    round_trip(Kind::Arcs, None, &files);
    let rings = files[2].1.clone();
    // The first chunk is boxed: its head, its box's three varints, its first ref, its body length.
    assert_eq!(rings[0] & 2, 2);
    let mut at = 1;
    for _ in 0..4 {
        crate::arc_blocks::varint(&rings, &mut at).unwrap();
    }
    let body_at = at;
    // One block at byte 0: one slot's offset, and the end.
    let index_of = |offsets: &[u32]| crate::ring_codec::encode(offsets).unwrap();
    let one_block = |rings: &[u8]| index_of(&[0, rings.len() as u32]);
    let with = |rings: Vec<u8>, ring_index: Vec<u8>| -> Files {
        vec![("arc_index.bin", files[0].1.clone()), ("arc_vertices.bin", files[1].1.clone()), ("admin_rings.bin", rings), ("admin_ring_index.bin", ring_index)]
    };
    let widened = {
        let mut r = rings.clone();
        r[1] ^= 2;
        r
    };
    assert!(refused(&with(widened.clone(), one_block(&widened))).contains("admin_rings.bin: the chunk at byte 0: not as decode writes it back"));
    let mut long = rings.clone();
    long[body_at] += 1;
    assert!(refused(&with(long.clone(), one_block(&long))).starts_with("transport: admin_rings.bin: the chunk at byte 0: "));
    // A ref past the slots, a chunk of no refs, one cut short.
    let mut past = Vec::new();
    crate::arc_fixture::put_varint(1 << 2 | 1, &mut past);
    crate::arc_fixture::put_varint(crate::arc_fixture::zigzag(12) << 1, &mut past);
    assert_eq!(refused(&with(past.clone(), one_block(&past))), "transport: admin_rings.bin: the chunk at byte 0: a ref to slot 12, past the 12 arc slots");
    assert_eq!(refused(&with(vec![1], one_block(&[1]))), "transport: admin_rings.bin: the chunk at byte 0: 0 refs");
    assert_eq!(refused(&with(vec![2 << 2 | 1, 0], one_block(&[0, 0]))), "transport: admin_rings.bin: the chunk at byte 0: a ref cut short or past 64 bits");
    // Ring offsets that start a block inside a chunk, that end elsewhere than the file or are no
    // offset index; and rings without the ring index beside them.
    let n = rings.len() as u32;
    assert_eq!(refused(&with(rings.clone(), index_of(&[0, 3, n]))), "transport: admin_rings.bin: the chunk at byte 0: a ring block starts inside it");
    assert!(refused(&with(rings.clone(), index_of(&[0, n + 1]))).starts_with("transport: admin_ring_index.bin: ends at Some("));
    assert!(refused(&with(rings.clone(), vec![1, 2, 3])).starts_with("transport: admin_ring_index.bin: "));
    assert!(refused(&members_of(Kind::Arcs, vec![files[0].1.clone(), files[1].1.clone(), rings.clone()])).contains("admin_ring_index.bin"));
}

#[test]
fn a_chunks_box_and_first_ref_are_coded_against_its_ring_blocks_chunks_only() {
    // Polygons of several rings each, the second ring's chunks going on from the first's, every
    // polygon's block starting afresh: decode marks each block's first chunk as the file says.
    use crate::arc_fixture::{record, Ref};
    let mut rng = Rng::new(7);
    let mut fx = ring_fixture(&mut rng, 300, 0);
    for p in 0..60u32 {
        let ring = |n: u32| -> Vec<Ref> { (0..n).map(|i| Ref { slot: (p * 13 + i * 7) % 290 / 13 * 13, reversed: i % 2 == 0 }).collect() };
        fx.polygon(record(p, 6, 1.0), &[ring(10 + p % 30), ring(3), ring(20)]);
    }
    let files = arc_files(&fx);
    let unit = round_trip(Kind::Arcs, None, &files);
    // A block's first chunk is marked: as many marks as polygons with rings.
    let mut input = Input::new(&unit[..]);
    container::read_head(&mut input).unwrap();
    let mut chunk = Chunk::default();
    while chunk.read(&mut input, &arcs::SLOTS).unwrap().is_some() {}
    input.u32().unwrap();
    let (mut marks, mut chunks) = (0, 0);
    while let Some(units) = chunk.read(&mut input, &arcs::RINGS).unwrap() {
        let mut heads = chunk.col(0);
        for _ in 0..units {
            marks += heads.next(&chunk.buf) & 1;
            chunks += 1;
        }
    }
    assert_eq!(marks, 60);
    assert!(chunks > 3 * 60);
}

#[test]
fn a_ring_chunk_of_no_refs_or_a_ref_past_the_slots_is_refused_by_decode() {
    // One live slot (an arc of one vertex at grid 0, 9 bytes), then the rings section.
    let block = crate::arc_fixture::arc_block_of_deltas(0, (0, 0), &[]);
    let index = crate::fixed_index::encode(&[0, 9]).unwrap();
    let arcs = [raw(4, &[1]), raw(1, &[u64::from(block[0])]), raw(2, &[0]), raw(8, &[0]), raw(8, &[0]), raw(8, &[]), raw(8, &[]), raw(4, &[]), raw(1, &[])];
    let unit = |rings: u64, heads: &[u64], firsts: &[u64], rest: &[u64]| {
        let cols = [raw(1, heads), raw(8, firsts), raw(8, rest)];
        Stream::head(Kind::Arcs, &[("arc_index.bin", index.len() as u64), ("arc_vertices.bin", 9), ("admin_rings.bin", rings)], None)
            .chunk(1, &arcs)
            .end(&[])
            .chunk(heads.len() as u32, &cols)
            .end(&[])
            .0
    };
    // A head marked as a block's first chunk.
    let start = |head: u64| head << 1 | 1;
    // A chunk of one ref to slot 0, reversed: two bytes.
    let (_, m) = decoded(&unit(2, &[start(1 << 2 | 1)], &[1], &[])).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[2].1, [5, 1]);
    // Boxed: the head, the arc's extent in steps of 1024 e7 (all 0), the ref, a body of no bytes.
    let (_, m) = decoded(&unit(6, &[start(1 << 2 | 3)], &[0], &[])).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[2].1, [7, 0, 0, 0, 0, 0]);
    // Two chunks of the slot: the second, unmarked, codes its first ref against the first's; marked,
    // from 0 again.
    let (_, m) = decoded(&unit(4, &[start(1 << 2 | 1), 1 << 3 | 1 << 1], &[0, 0], &[])).unwrap_or_else(|(e, _)| panic!("{e}"));
    assert_eq!(m[2].1, [5, 0, 5, 0]);
    assert_eq!(refusal(&unit(2, &[start(1)], &[0], &[])), "transport: a ring chunk of 0 refs");
    assert_eq!(refusal(&unit(2, &[start(17 << 2 | 1)], &[0], &[0; 16])), "transport: a ring chunk of 17 refs");
    assert_eq!(refusal(&unit(2, &[start(1 << 2 | 1)], &[4], &[])), "transport: a ring ref to slot 1, past the unit's 1 arc slots");
    assert_eq!(refusal(&unit(2, &[start(2 << 2 | 1)], &[0], &[])), "transport: a ring chunk's refs: 0 values where the chunk's units have 1");
    assert_eq!(refusal(&unit(2, &[start(1 << 2 | 1)], &[3], &[])), "transport: a ring ref to a slot outside u32");
}

#[test]
fn a_polygons_unit_of_the_formats_most_triples_comes_back_and_one_more_is_refused() {
    // 65,535 triples, each a country code and a level: the code table at its cap.
    let rows: Vec<AdminPolygon> = (0..65_535u32)
        .map(|i| AdminPolygon {
            ring_offset: i * 3, ring_bytes: 0, name_id: i, admin_level: (i >> 16) as u8, place_type_override: 0, rank_address: 0,
            area: i as f32, country_code: i as u16, secondary_part: false,
        })
        .collect();
    let (polygons, ring_index) = crate::admin_polygon_files(&rows, 3 * 65_535);
    round_trip(Kind::Polygons, None, &members_of(Kind::Polygons, vec![polygons, ring_index]));
    // One more: a unit of 65,536 rows of distinct triples, which decode refuses.
    let n = 65_536u64;
    let cols = [
        raw(4, &vec![1; n as usize]),
        raw(4, &(0..n).collect::<Vec<_>>()),
        raw(4, &vec![0; n as usize]),
        raw(2, &(0..n).map(|i| i & 0xFFFF).collect::<Vec<_>>()),
        raw(1, &(0..n).map(|i| i >> 16).collect::<Vec<_>>()),
        raw(1, &vec![0; n as usize]),
    ];
    let unit = Stream::head(Kind::Polygons, &[("admin_polygons.bin", 10 * n + 4 * n + 2), ("admin_ring_index.bin", 1 << 20)], None)
        .chunk(n as u32, &cols)
        .end(&[])
        .0;
    assert_eq!(refusal(&unit), "transport: more than 65535 (country code, level, rank) triples");
}

#[test]
fn polygon_files_the_stream_cant_give_back_are_refused_by_encode() {
    let refused = |files: Files| {
        let dir = dir_of(&files);
        encode(Kind::Polygons, dir.path(), None, io::sink()).err().unwrap_or_else(|| panic!("encoded")).to_string()
    };
    let rows: Vec<AdminPolygon> = (0..3u32)
        .map(|i| AdminPolygon { ring_offset: 4 * i, ring_bytes: 0, name_id: i, admin_level: 2 + i as u8, place_type_override: 0, rank_address: 0, area: 1.0, country_code: 0, secondary_part: false })
        .collect();
    let (polygons, ring_index) = crate::admin_polygon_files(&rows, 12);
    // Codes in another order than the triples come: records 0 and 1 swap codes, and the table.
    let mut swapped = polygons.clone();
    swapped[8] = 1;
    swapped[18] = 0;
    let t = 30;
    let (a, b) = (swapped[t..t + 4].to_vec(), swapped[t + 4..t + 8].to_vec());
    swapped[t..t + 4].copy_from_slice(&b);
    swapped[t + 4..t + 8].copy_from_slice(&a);
    assert!(refused(members_of(Kind::Polygons, vec![swapped, ring_index.clone()])).contains("where the codes in the order the triples come give another"));
    // A table of a code no record has; a ring index starting past 0, or of another count.
    let mut extra = polygons[..30].to_vec();
    extra.extend(&polygons[30..42]);
    extra.extend([9, 9, 9, 9]);
    extra.extend(4u16.to_le_bytes());
    assert!(refused(members_of(Kind::Polygons, vec![extra, ring_index.clone()])).contains("a table of 4 codes, of which the records give 3"));
    let late = crate::ring_codec::encode(&[2, 4, 8, 12]).unwrap();
    assert!(refused(members_of(Kind::Polygons, vec![polygons.clone(), late])).contains("a first ring block that starts past 0"));
    let short = crate::ring_codec::encode(&[0, 12]).unwrap();
    assert!(refused(members_of(Kind::Polygons, vec![polygons, short])).contains("2 values beside 3 records"));
}

#[test]
fn a_member_longer_or_shorter_than_its_header_says_is_refused() {
    let unit = |size: u64| Stream::head(Kind::Cols, &[("x.bin", size)], Some(&[(4, 0)])).chunk(3, &[raw(4, &[1, 2, 3])]).end(&[9]).0;
    assert!(decoded(&unit(13)).is_ok());
    let (e, got) = decoded(&unit(12)).err().unwrap();
    assert_eq!(e.to_string(), "transport: x.bin runs past its 12 bytes");
    assert!(got[0].is_empty());
    let (e, _) = decoded(&unit(14)).err().unwrap();
    assert_eq!(e.to_string(), "transport: x.bin is 13 bytes, its unit gives 14");
    // A member past its size is never written past it, however far it runs.
    let rows: Vec<u64> = (0..200_000).collect();
    let long = Stream::head(Kind::Cols, &[("x.bin", 100_000)], Some(&[(4, 0)])).chunk(200_000, &[raw(4, &rows)]).end(&[]).0;
    let (e, got) = decoded(&long).err().unwrap();
    assert!(e.to_string().contains("runs past its 100000 bytes"));
    assert!(got[0].len() <= 100_000 && got[0].len() % 4 == 0);
    assert!(rows.iter().flat_map(|r| (*r as u32).to_le_bytes()).take(got[0].len()).eq(got[0].iter().copied()));
}

#[test]
fn corrupt_units_are_refused_or_decoded_never_a_panic() {
    let mut rng = Rng::new(99);
    let mut units: Vec<Vec<u8>> = golden_units().into_iter().map(|u| u.3).collect();
    let mut fx = ArcFixture::new();
    for i in 0..30 {
        fx.arc((i % 4) as u8, &grid_walk(&mut rng, (i % 4) as u8, 1 + i * 3, 50));
    }
    let dir = dir_of(&arc_files(&fx));
    units.push(unit_of(Kind::Arcs, dir.path(), None));
    let (mut refused, mut decodes) = (0, 0);
    for unit in &units {
        for _ in 0..3000 {
            let mut bad = unit.clone();
            for _ in 0..1 + rng.next() % 3 {
                let at = (rng.next() % bad.len() as u64) as usize;
                bad[at] = rng.next() as u8;
            }
            match decoded(&bad) {
                Ok(_) => decodes += 1,
                Err(_) => refused += 1,
            }
        }
    }
    assert!(refused > 1000 && decodes > 100, "{refused} refused, {decodes} decoded");
}

#[test]
fn files_the_stream_cant_give_back_are_refused_by_encode() {
    let refused = |kind: Kind, files: &[(&str, Vec<u8>)]| {
        let dir = dir_of(files);
        let e = encode(kind, dir.path(), None, io::sink()).err().unwrap_or_else(|| panic!("encoded {}", kind.name()));
        e.to_string()
    };
    // A place block with a bit set past its last row.
    let (p, _) = crate::place_files::encode(&[PlaceNode { lat: 1.0, lng: 2.0, name_id: 3, place_type: 1, _pad1: 0, rank_address: 16, parent_poly_id: NO_DATA }], 10);
    // (Its mask, then its row: a 2-bit name, on the grid.)
    let mut nodes = p.nodes.clone();
    nodes[4] |= 0x80;
    assert_eq!(refused(Kind::Places, &place_members(p.cells.clone(), nodes, p.hidden.clone(), 8)), "transport: place_nodes.bin: block 0 has bits set past its last row");
    let mut nodes = p.nodes.clone();
    nodes.truncate(nodes.len() - 1);
    assert!(refused(Kind::Places, &place_members(p.cells.clone(), nodes, p.hidden.clone(), 8)).contains("no PNL6 footer"));
    // A mask bit no row's type gives, and cells the builder doesn't write.
    let mut nodes = p.nodes.clone();
    nodes[0] |= 0x08;
    assert!(refused(Kind::Places, &place_members(p.cells.clone(), nodes, p.hidden.clone(), 8)).contains("place_nodes.bin: block 0"));
    let mut cells = p.cells.clone();
    cells.insert(0, 0);
    assert!(refused(Kind::Places, &place_members(cells, p.nodes.clone(), p.hidden.clone(), 8)).starts_with("transport: place_cells.bin: "));
    let mut hidden = p.hidden.clone();
    hidden.insert(0, 0);
    assert!(refused(Kind::Places, &place_members(p.cells.clone(), p.nodes.clone(), hidden, 8)).starts_with("transport: place_hidden.bin: "));
    // An arc block whose box is not its vertices', and slots out of order.
    let mut fx = ArcFixture::new();
    let line: Vec<PointE7> = (0..20).map(|i| PointE7 { lat: 100 * i, lng: -50 * i }).collect();
    fx.arc(0, &line);
    fx.arc(0, &line[..3]);
    let [index, mut vertices] = [fx.arc_index(), fx.arc_vertices()];
    // The box's west side, d0 (byte 10, after the flags, the 8-byte first vertex and the width).
    vertices[10] ^= 1;
    assert!(refused(Kind::Arcs, &members_of(Kind::Arcs, vec![index.clone(), vertices, Vec::new()])).contains("arc_vertices.bin: slot 0's block is not as decode writes it back"));
    // An index that ends past arc_vertices.bin, and one that is no fixed index.
    let n = fx.arc_vertices().len() as u32;
    let long = crate::fixed_index::encode(&[0, n - 9, n + 1]).unwrap();
    assert_eq!(refused(Kind::Arcs, &members_of(Kind::Arcs, vec![long, fx.arc_vertices(), Vec::new()])), format!("transport: arc_index.bin: ends at {}, arc_vertices.bin holds {n} bytes", n + 1));
    let mut torn = index.clone();
    torn.pop();
    assert_eq!(refused(Kind::Arcs, &members_of(Kind::Arcs, vec![torn, fx.arc_vertices(), Vec::new()])), "transport: arc_index.bin: no OFX2 in its footer");
    // A V2 block's m in two bytes where one does.
    let row = testdata_rows("poi_files.tsv").into_iter().find(|r| r[0] == "the widths' and varints' edges").unwrap();
    let mut v2 = hex(&row[4]);
    assert_eq!(v2[1], 1);
    v2.splice(1..2, [0x81, 0x00]);
    assert!(refused(Kind::Pois, &members_of(Kind::Pois, vec![hex(&row[3]), v2])).contains("poi_vertices.bin: the block at 0: not as decode writes it back"));
    // 2^32 - 1 vertices of no bits in 9 bytes, and an arc of 300,000 groups of 16 deltas of no
    // bits: refused before they are unpacked.
    let none = [&hex("00 ffffffff0f 00 00 00 00".replace(' ', "").as_str())[..], &[0; 8]].concat();
    assert_eq!(refused(Kind::Pois, &members_of(Kind::Pois, vec![hex(&row[3]), none])), "transport: poi_vertices.bin: the block at 0: more vertices than a chunk holds");
    let groups = members_of(Kind::Arcs, vec![crate::fixed_index::encode(&[0, 9 + 300_000]).unwrap(), vec![0; 9 + 300_000], Vec::new()]);
    assert_eq!(refused(Kind::Arcs, &groups), "transport: arc_vertices.bin: slot 0's block: more deltas than a chunk holds");
    // A kind given a file, cols given none or one that is no cols file: the packed postcode
    // centroids are none, and go as their .zst.
    let dir = ScratchDir::new();
    assert!(encode(Kind::Places, dir.path(), Some("x.bin"), io::sink()).is_err());
    assert!(encode(Kind::Cols, dir.path(), None, io::sink()).is_err());
    for f in ["poi_records.bin", "postcode_centroids.bin"] {
        assert_eq!(encode(Kind::Cols, dir.path(), Some(f), io::sink()).err().unwrap().to_string(), format!("transport: {f} is no cols file"));
    }
}

#[test]
fn a_places_unit_refused_part_way_leaves_no_scratch_file() {
    // decoded() checks the scratch dir is empty after an error too: a unit cut in its nodes.
    let (_, _, _, unit, _) = golden_units().into_iter().next().unwrap();
    let s = sections_of(&unit);
    let cut = s.0[1].0[0].2.start + 20;
    assert!(decoded(&unit[..cut]).is_err());
}

// ------------------------------------------------------------------ the heap decode holds

/// A unit of a head, `copies` of one chunk, then the bytes after them, read as it goes.
struct Repeated {
    parts: [Vec<u8>; 3],
    copies: u64,
    part: usize,
    at: usize,
}

impl Read for Repeated {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.part < 3 {
            let p = &self.parts[self.part];
            if self.at < p.len() {
                let n = buf.len().min(p.len() - self.at);
                buf[..n].copy_from_slice(&p[self.at..self.at + n]);
                self.at += n;
                return Ok(n);
            }
            self.at = 0;
            if self.part == 1 && self.copies > 1 {
                self.copies -= 1;
            } else {
                self.part += 1;
            }
        }
        Ok(0)
    }
}

/// The most heap decode held beyond what it started with.
fn decode_peak(unit: impl Read) -> i64 {
    let scratch = ScratchDir::new();
    let held = heap::held();
    heap::reset_peak();
    decode(unit, scratch.path(), |_| Ok(io::sink())).unwrap_or_else(|e| panic!("{e}"));
    heap::peak_since(held)
}

#[test]
fn decode_holds_one_chunk_however_many_polygons_the_unit_has() {
    // One chunk of 31,000 polygons of two vertices (1,023,000 bytes of columns), made by the
    // encoder; ten times planet poi/all's 8,618,581 polygons are 2,781 copies of it.
    let mut rng = Rng::new(3);
    let pois: Vec<(PoiRecord, Option<PoiPolygon>)> = (0..31_000).map(|i| (poi(&mut rng, i), Some(polygon(&mut rng, (i % 4) as u8, 2, 9, false)))).collect();
    let (r2, v2) = crate::poi_files::encode(&pois);
    let dir = dir_of(&members_of(Kind::Pois, vec![r2, v2.clone()]));
    let unit = unit_of(Kind::Pois, dir.path(), None);
    let s = sections_of(&unit);
    assert_eq!(s.0[1].0.len(), 1);
    let chunk = unit[s.0[1].0[0].2.clone()].to_vec();
    let polygons = |copies: u64| {
        let blocks = (v2.len() - 8) as u64;
        let head = Stream::head(Kind::Pois, &[("poi_records.bin", 24), ("poi_vertices.bin", copies * blocks + 8)], None).end(&[0; 24]).0;
        Repeated { parts: [head, chunk.clone(), Stream(Vec::new()).end(&[0; 8]).0], copies, part: 0, at: 0 }
    };
    let few = decode_peak(polygons(10));
    let many = decode_peak(polygons(2_781));
    assert!(few <= (CHUNK_BYTES + DECODE_OVERHEAD) as i64, "{few} bytes of heap");
    assert!(many <= few, "{many} bytes of heap for 2,781 chunks, {few} for 10");
}

#[test]
fn decode_holds_a_unit_past_chunk_bytes_and_no_more() {
    let mut rng = Rng::new(4);
    // 200,000 deltas: 3,200,023 bytes of columns (the arc alone in its chunk, so its first vertex
    // goes whole; its groups' headers are the rule's).
    let mut fx = ArcFixture::new();
    fx.arc(0, &grid_walk(&mut rng, 0, 30, 100));
    fx.arc(0, &grid_walk(&mut rng, 0, 200_001, 100));
    let dir = dir_of(&arc_files(&fx));
    let arcs = unit_of(Kind::Arcs, dir.path(), None);
    // 300,000 u32 vertices: 2,400,023 bytes of columns.
    let pois = vec![(poi(&mut rng, 1), Some(polygon(&mut rng, 3, 300_000, 20, false)))];
    let (r2, v2) = crate::poi_files::encode(&pois);
    let dir = dir_of(&members_of(Kind::Pois, vec![r2, v2]));
    let polygon = unit_of(Kind::Pois, dir.path(), None);
    for (unit, section, largest) in [(&arcs, 0, 3_200_023usize), (&polygon, 1, 2_400_023)] {
        let biggest = sections_of(unit).0[section].0.iter().map(|c| c.1).max().unwrap();
        assert_eq!(biggest, largest);
        let peak = decode_peak(&unit[..]);
        assert!(peak >= largest as i64 && peak <= (largest + DECODE_OVERHEAD) as i64, "{peak} bytes of heap for a unit of {largest}");
    }
}

// ------------------------------------------------------------------ the template's units

/// configurations.template.json's transport block: the units a dir publishes when it holds their
/// files (compress_index.py), at this module's version. A unit of each kind but cols, named after
/// it, holds the kind's members in order; a cols unit, named after its file, each cols file.
#[test]
fn the_templates_units_are_this_versions_kinds_and_their_members() {
    let template: serde_json::Value = serde_json::from_str(include_str!("../../../builder/configurations.template.json")).unwrap();
    let transport = &template["transport"];
    assert_eq!(transport["version"], TRANSPORT_VERSION);
    let got: Vec<(String, String, Vec<String>)> = transport["units"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| {
            let files = u["files"].as_array().unwrap().iter().map(|f| f.as_str().unwrap().to_string()).collect();
            (u["unit"].as_str().unwrap().to_string(), u["kind"].as_str().unwrap().to_string(), files)
        })
        .collect();
    let mut want: Vec<(String, String, Vec<String>)> = Kind::ALL
        .iter()
        .filter(|&&k| k != Kind::Cols)
        .map(|k| (format!("{}.tt.zst", k.name()), k.name().to_string(), k.members().iter().map(|m| m.to_string()).collect()))
        .collect();
    for f in COLS_FILES {
        want.push((format!("{}.tt.zst", f.strip_suffix(".bin").unwrap()), "cols".to_string(), vec![f.to_string()]));
    }
    assert_eq!(got, want);
}

// ------------------------------------------------------------------ decoding into a dir

fn sha256_hex(b: &[u8]) -> String {
    use sha2::Digest;
    crate::lower_hex(&sha2::Sha256::digest(b))
}

/// The names in `dir` and their bytes.
fn dir_files(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<(String, Vec<u8>)> =
        std::fs::read_dir(dir).unwrap().map(|e| e.unwrap()).map(|e| (e.file_name().into_string().unwrap(), std::fs::read(e.path()).unwrap())).collect();
    v.sort();
    v
}

/// The golden places unit as published, its members, and a dir holding other bytes under their
/// names.
fn published_places() -> (Vec<u8>, Files, ScratchDir) {
    let (_, _, members, unit, _) = golden_units().into_iter().next().unwrap();
    let dir = dir_of(&members.iter().map(|(n, _)| (*n, b"an older build's".to_vec())).collect::<Vec<_>>());
    (zstd::encode_all(&unit[..], 3).unwrap(), members, dir)
}

fn expected(members: &Files) -> Vec<Expected> {
    members.iter().map(|(n, b)| Expected { name: n.to_string(), sha256: sha256_hex(b), size: Some(b.len() as u64) }).collect()
}

#[test]
fn a_unit_decodes_into_its_files_in_a_dir_once_they_are_the_files_expected() {
    let (unit, members, dir) = published_places();
    let mut expect = expected(&members);
    expect.reverse();

    let (kind, got) = decode_into_dir(&unit[..], dir.path(), Some(&expect)).unwrap();

    assert_eq!(kind, Kind::Places);
    let sizes: Vec<(String, u64)> = members.iter().map(|(n, b)| (n.to_string(), b.len() as u64)).collect();
    assert_eq!(got.into_iter().map(|m| (m.name, m.size)).collect::<Vec<_>>(), sizes);
    let mut want: Vec<(String, Vec<u8>)> = members.iter().map(|(n, b)| (n.to_string(), b.clone())).collect();
    want.sort();
    assert_eq!(dir_files(dir.path()), want);
    // Of no size, as a caller that knows only the hashes gives them; of any files, as the CLI
    // decodes.
    let other = ScratchDir::new();
    let no_sizes: Vec<Expected> = expect.into_iter().map(|e| Expected { size: None, ..e }).collect();
    decode_into_dir(&unit[..], other.path(), Some(&no_sizes)).unwrap();
    assert_eq!(dir_files(other.path()), want);
    let any = ScratchDir::new();
    decode_into_dir(&unit[..], any.path(), None).unwrap();
    assert_eq!(dir_files(any.path()), want);
}

#[test]
fn a_unit_refused_or_not_of_the_files_expected_leaves_the_dir_as_it_was() {
    let (unit, members, dir) = published_places();
    let before = dir_files(dir.path());
    let expect = expected(&members);
    let with = |unit: &[u8], expect: &[Expected]| decode_into_dir(unit, dir.path(), Some(expect)).map(|_| ()).map_err(|e| e.to_string());
    let changed = |i: usize, f: &dyn Fn(&mut Expected)| {
        let mut e = expect.clone();
        f(&mut e[i]);
        e
    };

    let zero = "0".repeat(64);
    assert_eq!(with(&unit, &changed(1, &|e| e.sha256 = zero.clone())), Err(format!("transport: place_nodes.bin's sha256 is {}, not {zero}", expect[1].sha256)));
    assert_eq!(dir_files(dir.path()), before);
    assert_eq!(with(&unit, &changed(2, &|e| e.size = Some(1))), Err(format!("transport: place_hidden.bin is {} bytes in the unit, not 1", members[2].1.len())));
    assert_eq!(dir_files(dir.path()), before);
    assert_eq!(with(&unit, &changed(0, &|e| e.name = "place_cell.bin".into())), Err("transport: place_cells.bin is no file this unit is to hold".to_string()));
    assert_eq!(dir_files(dir.path()), before);
    let mut more = expect.clone();
    more.push(Expected { name: "poi_records.bin".into(), sha256: zero.clone(), size: None });
    assert_eq!(with(&unit, &more), Err("transport: the unit lacks poi_records.bin".to_string()));
    assert_eq!(dir_files(dir.path()), before);
    let cut = with(&unit[..unit.len() - 9], &expect).unwrap_err();
    assert!(cut.contains("ends early") || cut.contains("incomplete"), "{cut}");
    assert_eq!(dir_files(dir.path()), before);
    assert!(with(b"not zstd", &expect).is_err());
    assert_eq!(dir_files(dir.path()), before);
}

/// A unit's bytes, which once all are read tell `at_end` and wait for `go` before they end: a
/// decode held with its members written, before it puts any in place.
struct HeldAtEnd {
    bytes: Vec<u8>,
    at: usize,
    at_end: Option<std::sync::mpsc::Sender<()>>,
    go: std::sync::mpsc::Receiver<()>,
}

impl Read for HeldAtEnd {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.at == self.bytes.len() {
            if let Some(at_end) = self.at_end.take() {
                at_end.send(()).unwrap();
                self.go.recv().unwrap();
            }
            return Ok(0);
        }
        let n = buf.len().min(self.bytes.len() - self.at);
        buf[..n].copy_from_slice(&self.bytes[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

#[test]
fn two_decodes_of_a_unit_into_one_dir_at_once_each_put_its_files_in_place() {
    // Both decodes write all their members before either puts one in place; the first then puts
    // its members in, and the second after it.
    let (unit, members, dir) = published_places();
    let expect = expected(&members);
    let (path, expect) = (dir.path(), &expect);

    let got: Vec<Result<(), String>> = std::thread::scope(|s| {
        let decodes: Vec<_> = (0..2)
            .map(|_| {
                let (at_end, held) = std::sync::mpsc::channel();
                let (go, wait) = std::sync::mpsc::channel();
                let unit = HeldAtEnd { bytes: unit.clone(), at: 0, at_end: Some(at_end), go: wait };
                let decode = s.spawn(move || decode_into_dir(unit, path, Some(expect)).map(|_| ()).map_err(|e| e.to_string()));
                held.recv().unwrap();
                (go, decode)
            })
            .collect();
        decodes
            .into_iter()
            .map(|(go, decode)| {
                go.send(()).unwrap();
                decode.join().unwrap()
            })
            .collect()
    });

    assert_eq!(got, vec![Ok(()), Ok(())]);
    let mut want: Vec<(String, Vec<u8>)> = members.iter().map(|(n, b)| (n.to_string(), b.clone())).collect();
    want.sort();
    assert_eq!(dir_files(dir.path()), want);
}

#[test]
fn a_decode_leaves_the_files_named_as_its_members_and_tmp_alone() {
    let (unit, members, dir) = published_places();
    let theirs: Vec<(String, Vec<u8>)> = members.iter().map(|(n, _)| (format!("{n}.tmp"), b"not the decode's".to_vec())).collect();
    for (name, bytes) in &theirs {
        std::fs::write(dir.path().join(name), bytes).unwrap();
    }
    let before = dir_files(dir.path());
    let mut wrong = expected(&members);
    wrong[2].sha256 = "0".repeat(64);

    assert!(decode_into_dir(&unit[..], dir.path(), Some(&wrong)).is_err());
    assert_eq!(dir_files(dir.path()), before);
    decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap();
    let mut want: Vec<(String, Vec<u8>)> = members.iter().map(|(n, b)| (n.to_string(), b.clone())).chain(theirs).collect();
    want.sort();
    assert_eq!(dir_files(dir.path()), want);
}

/// Every path under `dir`, relative to it, with a file's bytes; none for a dir.
fn tree(dir: &Path) -> Vec<(String, Option<Vec<u8>>)> {
    tree_but(dir, None)
}

/// tree() of `dir`, without `skipped`, a path under it, nor what is under that.
fn tree_but(dir: &Path, skipped: Option<&Path>) -> Vec<(String, Option<Vec<u8>>)> {
    let mut paths = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if Some(p.as_path()) == skipped {
                continue;
            }
            let rel = p.strip_prefix(dir).unwrap().to_string_lossy().into_owned();
            if p.is_dir() {
                paths.push((rel, None));
                dirs.push(p);
            } else {
                paths.push((rel, Some(std::fs::read(&p).unwrap())));
            }
        }
    }
    paths.sort();
    paths
}

#[test]
fn a_member_that_cant_go_in_place_puts_back_the_files_of_the_members_before_it() {
    // A directory where a member goes, the second or the last: the members before it have gone
    // in place by then, and are taken out again, the files they replaced put back.
    for (blocked, earlier_files) in [(1, true), (1, false), (2, true)] {
        let (unit, members, dir) = published_places();
        if !earlier_files {
            for (name, _) in &members[..blocked] {
                std::fs::remove_file(dir.path().join(name)).unwrap();
            }
        }
        let name = members[blocked].0;
        std::fs::remove_file(dir.path().join(name)).unwrap();
        std::fs::create_dir(dir.path().join(name)).unwrap();
        std::fs::write(dir.path().join(name).join("inside"), b"a file of the dir's").unwrap();
        let before = tree(dir.path());

        let e = decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap_err().to_string();

        assert_eq!(tree(dir.path()), before, "{blocked} {earlier_files}");
        assert!(e.contains(&format!("{name}: is a directory")), "{blocked} {earlier_files}: {e}");
    }
}

/// Writes `files` (paths relative to `dir`, their parent dirs made) into `dir`.
fn put_tree(dir: &Path, files: &[(&str, &[u8])]) {
    for (rel, bytes) in files {
        let path = dir.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

/// What decodes killed before they cleaned up leave: their dirs, with members half written, the
/// files they replaced, and what else.
const LEFTOVERS: &[(&str, &[u8])] = &[
    (".transport.4000000.0/place_nodes.bin", b"half a member"),
    (".transport.4000000.0/.earlier.place_cells.bin", b"a file a member replaced"),
    (".transport.1.8/a/b", b"deeper"),
];

/// Names a decode's dir doesn't have, which no decode removes.
const LOOKALIKES: &[(&str, &[u8])] = &[
    (".transport.notes/x", b"x"),
    (".transport.1/x", b"x"),
    (".transport.1.2.3/x", b"x"),
    (".transport.-1.2/x", b"x"),
    (".transport.01.2/x", b"x"),
    (".transport.+1.2/x", b"x"),
    (".transport.1.02/x", b"x"),
    ("transport.1.2/x", b"x"),
    (".transport.5.6", b"a file, not a dir"),
];

#[cfg(unix)]
#[test]
fn a_decode_removes_the_dirs_of_decodes_that_stopped_before_cleaning_up() {
    let (unit, members, dir) = published_places();
    let (_, _, clean) = published_places();
    put_tree(dir.path(), LOOKALIKES);
    put_tree(dir.path(), LEFTOVERS);
    std::fs::create_dir(dir.path().join(".transport.1.7")).unwrap();

    decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap();
    decode_into_dir(&unit[..], clean.path(), Some(&expected(&members))).unwrap();

    put_tree(clean.path(), LOOKALIKES);
    assert_eq!(tree(dir.path()), tree(clean.path()));
}

/// A pois unit's members, as an older build's files.
const OLDER_POIS: &[(&str, &[u8])] = &[("poi_records.bin", b"an older build's records"), ("poi_vertices.bin", b"an older build's vertices")];

#[cfg(unix)]
#[test]
fn a_decode_finishes_what_a_decode_killed_while_putting_its_members_in_left() {
    // A decode of a pois unit into the dir, killed while it put its members in place, the files
    // they replace those of OLDER_POIS: what it left, and what is there once a decode of a places
    // unit into the dir has run, beside the places unit's members.
    let cases: [(&str, &[(&str, &[u8])], &[(&str, &[u8])]); 4] = [
        (
            "killed between moving a file away and moving its member in: the file goes back",
            &[
                (".transport.9.0/.earlier.poi_records.bin", b"an older build's records"),
                (".transport.9.0/poi_records.bin", b"a member"),
                (".transport.9.0/poi_vertices.bin", b"a member"),
                ("poi_vertices.bin", b"an older build's vertices"),
            ],
            OLDER_POIS,
        ),
        (
            "killed once a member went in over a file: the file goes back over it",
            &[(".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin", b"a member"), (".transport.9.0/poi_vertices.bin", b"a member"), ("poi_vertices.bin", b"an older build's vertices")],
            OLDER_POIS,
        ),
        (
            "killed once all its members were in: they stay, the files they replaced go",
            &[(".transport.9.0/.installed", b""), (".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin", b"a member"), ("poi_vertices.bin", b"a member")],
            &[("poi_records.bin", b"a member"), ("poi_vertices.bin", b"a member")],
        ),
        (
            "a file that can't go back, a directory in its place: the dir stays, holding it",
            &[
                (".transport.9.0/.earlier.poi_records.bin", b"an older build's records"),
                (".transport.9.0/.earlier.poi_vertices.bin", b"an older build's vertices"),
                ("poi_records.bin/inside", b"a file of the dir's"),
                ("poi_vertices.bin", b"a member"),
            ],
            &[(".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin/inside", b"a file of the dir's"), ("poi_vertices.bin", b"an older build's vertices")],
        ),
    ];
    for (case, left, after) in cases {
        let (unit, members, dir) = published_places();
        let (_, _, want) = published_places();
        put_tree(dir.path(), left);

        decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap();
        decode_into_dir(&unit[..], want.path(), Some(&expected(&members))).unwrap();

        put_tree(want.path(), after);
        assert_eq!(tree(dir.path()), tree(want.path()), "{case}");
    }
}

#[cfg(unix)]
#[test]
fn a_decode_killed_once_its_members_were_in_leaves_its_dir_marked_and_they_stay() {
    // A pois decode into a dir holding an older build's files, stopped as a kill would once all
    // its members are in place, before it removes the files they replaced: its dir holds those
    // files and INSTALLED. A decode of a places unit into the dir then removes them, and the
    // pois members stay.
    let (_, _, pois, pois_unit, _) = golden_units().swap_remove(1);
    let pois_unit = zstd::encode_all(&pois_unit[..], 3).unwrap();
    let (unit, members, dir) = published_places();
    put_tree(dir.path(), OLDER_POIS);

    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        SEAM.with_borrow_mut(|s| s.stop = Some(Step::AllIn));
        decode_into_dir(&pois_unit[..], dir.path(), Some(&expected(&pois)))
    }));

    assert!(stopped.is_err());
    let decodes_dirs: Vec<std::path::PathBuf> =
        std::fs::read_dir(dir.path()).unwrap().map(|e| e.unwrap().path()).filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with(".transport.")).collect();
    assert_eq!(decodes_dirs.len(), 1, "{decodes_dirs:?}");
    let replaced: Vec<(String, Vec<u8>)> = OLDER_POIS.iter().map(|(n, b)| (format!(".earlier.{n}"), b.to_vec())).chain([(INSTALLED.to_string(), Vec::new())]).collect();
    assert_eq!(dir_files(&decodes_dirs[0]), replaced);
    for (name, bytes) in &pois {
        assert_eq!(&std::fs::read(dir.path().join(name)).unwrap(), bytes, "{name}");
    }

    decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap();

    let (_, _, want) = published_places();
    decode_into_dir(&unit[..], want.path(), Some(&expected(&members))).unwrap();
    for (name, bytes) in &pois {
        std::fs::write(want.path().join(name), bytes).unwrap();
    }
    assert_eq!(tree(dir.path()), tree(want.path()));
}

#[cfg(unix)]
#[test]
fn a_decode_that_fails_leaves_the_dir_as_it_was_once_it_finished_what_killed_decodes_left() {
    // A pois decode killed once a member went in over an older build's file left its dir; a
    // places unit cut short into the dir fails, and the dir is as that decode undone leaves it.
    let (unit, members, dir) = published_places();
    let (_, _, want) = published_places();
    put_tree(dir.path(), &[(".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin", b"a member"), ("poi_vertices.bin", b"an older build's vertices")]);

    let cut = decode_into_dir(&unit[..unit.len() - 9], dir.path(), Some(&expected(&members)));

    assert!(cut.is_err());
    put_tree(want.path(), OLDER_POIS);
    assert_eq!(tree(dir.path()), tree(want.path()));
}

#[cfg(target_os = "linux")]
#[test]
fn a_dir_the_decode_cant_open_fails_the_decode() {
    // Of mode 0o300 a decode could make its dir in it and move files in and out, but can't open
    // it to take a lock. Root opens any dir: run as root, the dir is nobody's and the decode runs
    // on a thread whose file system uid is nobody's, which takes root's power over modes away.
    use std::os::unix::fs::PermissionsExt;
    const NOBODY: u32 = 65534;
    let (unit, members, dir) = published_places();
    let expect = expected(&members);
    let before = dir_files(dir.path());
    let as_root = unsafe { libc::geteuid() } == 0;
    if as_root {
        std::os::unix::fs::chown(dir.path(), Some(NOBODY), None).unwrap();
    }
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o300)).unwrap();

    let got = std::thread::scope(|s| {
        s.spawn(|| {
            if as_root {
                // Returns the uid it had: the second call tells the first took.
                unsafe { libc::syscall(libc::SYS_setfsuid, NOBODY) };
                assert_eq!(unsafe { libc::syscall(libc::SYS_setfsuid, NOBODY) }, NOBODY as libc::c_long);
            }
            decode_into_dir(&unit[..], dir.path(), Some(&expect)).map(|_| ()).map_err(|e| e.to_string())
        })
        .join()
        .unwrap()
    });

    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(got, Err(format!("{}: Permission denied (os error 13)", dir.path().display())));
    assert_eq!(dir_files(dir.path()), before);
}

#[cfg(target_os = "linux")]
#[test]
fn a_decode_puts_no_member_in_while_a_leftover_it_cant_finish_would_put_back_the_file_it_replaces() {
    // A pois decode killed once a member went in over an older build's file left its dir, which
    // the decodes after it can't finish: of mode 0o555, no file can leave it, or of 0o300, it
    // can't be opened to lock or read. A pois decode, then a places decode, run while it stays;
    // then it can be finished, and a places decode finishes it.
    // - Killed before all its members were in: the pois decode fails before it puts a member
    //   in, naming the dir, which once finished would put the older file back over its member;
    //   the places decode, whose members it holds no file of, goes in. Finished, the dir puts
    //   the older file back: the pois files are all the older build's.
    // - Killed once all were in: finished, it only removes the older file. Both decodes go in.
    // - Of 0o300: no decode can tell what it holds, and both fail.
    // Run as root, the dataset dir is nobody's and the decodes run on a thread whose file system
    // uid is nobody's (a_dir_the_decode_cant_open_fails_the_decode).
    use std::os::unix::fs::PermissionsExt;
    const NOBODY: u32 = 65534;
    let (_, _, pois, pois_unit, _) = golden_units().swap_remove(1);
    let pois_unit = zstd::encode_all(&pois_unit[..], 3).unwrap();
    let killed_before_all_in: &[(&str, &[u8])] = &[(".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin", b"a member"), ("poi_vertices.bin", b"an older build's vertices")];
    let killed_once_all_in: &[(&str, &[u8])] = &[(".transport.9.0/.installed", b""), (".transport.9.0/.earlier.poi_records.bin", b"an older build's records"), ("poi_records.bin", b"a member"), ("poi_vertices.bin", b"a member")];
    let pois_files: Vec<(&str, &[u8])> = pois.iter().map(|(n, b)| (*n, &b[..])).collect();
    let cases: [(&str, &[(&str, &[u8])], u32, bool, bool, &[(&str, &[u8])]); 3] = [
        ("killed before all its members were in", killed_before_all_in, 0o555, true, false, OLDER_POIS),
        ("killed once all its members were in", killed_once_all_in, 0o555, false, false, &pois_files),
        ("of 0o300", killed_before_all_in, 0o300, true, true, OLDER_POIS),
    ];
    for (case, found, mode, pois_fail, places_fail, pois_after) in cases {
        let (unit, members, dir) = published_places();
        let leftover = dir.path().join(".transport.9.0");
        put_tree(dir.path(), found);
        std::fs::set_permissions(&leftover, std::fs::Permissions::from_mode(mode)).unwrap();
        let as_root = unsafe { libc::geteuid() } == 0;
        if as_root {
            std::os::unix::fs::chown(dir.path(), Some(NOBODY), None).unwrap();
        }
        let before = tree_but(dir.path(), Some(&leftover));

        let (pois_got, after_pois, places_got, after_places) = std::thread::scope(|s| {
            s.spawn(|| {
                if as_root {
                    unsafe { libc::syscall(libc::SYS_setfsuid, NOBODY) };
                    assert_eq!(unsafe { libc::syscall(libc::SYS_setfsuid, NOBODY) }, NOBODY as libc::c_long);
                }
                let pois_got = decode_into_dir(&pois_unit[..], dir.path(), Some(&expected(&pois))).map(|_| ()).map_err(|e| e.to_string());
                let after_pois = tree_but(dir.path(), Some(&leftover));
                let places_got = decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).map(|_| ()).map_err(|e| e.to_string());
                (pois_got, after_pois, places_got, tree_but(dir.path(), Some(&leftover)))
            })
            .join()
            .unwrap()
        });
        let left = leftover.exists();
        std::fs::set_permissions(&leftover, std::fs::Permissions::from_mode(0o755)).unwrap();
        decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).unwrap();

        let refused = |got: &Result<(), String>, what: &str| match got {
            Ok(()) => false,
            Err(e) => {
                assert!(e.starts_with(&format!("{} can't be finished (Permission denied (os error 13)): {what}", leftover.display())), "{case}: {e}");
                true
            }
        };
        let why = if mode == 0o300 { "it may hold a file a member replaced" } else { "it holds the file poi_records.bin replaced" };
        assert_eq!((refused(&pois_got, why), refused(&places_got, why), left), (pois_fail, places_fail, true), "{case}");
        if pois_fail {
            assert_eq!(after_pois, before, "{case}");
        }
        if places_fail {
            assert_eq!(after_places, after_pois, "{case}");
        }
        let (_, _, want) = published_places();
        decode_into_dir(&unit[..], want.path(), Some(&expected(&members))).unwrap();
        put_tree(want.path(), pois_after);
        assert_eq!(tree(dir.path()), tree(want.path()), "{case}");
    }
}

#[test]
fn a_file_that_cant_go_back_is_left_for_a_later_decode_only_where_decodes_take_locks() {
    // put_back after an error, the file a member replaced gone from the decode's dir: it can't
    // go back. Where decodes take locks, a later decode finishes the dir and puts it back; where
    // they take none, none does, and it is to be moved back by hand.
    let dir = ScratchDir::new();
    let (dest, earlier) = (dir.path().join("a.bin"), dir.path().join(".transport.1.0/.earlier.a.bin"));
    let told = |locks| put_back(vec![Moved { dest: dest.clone(), earlier: Some(earlier.clone()), installed: true }], io::Error::other("it failed"), locks).to_string();
    let stays = format!("it failed; the file {} replaced stays at {}", dest.display(), earlier.display());

    let (with, without) = (told(true), told(false));

    assert!(with.starts_with(&format!("{stays}, for a later decode into the dir to put back: ")), "{with}");
    assert!(without.starts_with(&format!("{stays}, to be moved back by hand: ")), "{without}");
}

#[cfg(unix)]
#[test]
fn a_decode_goes_without_a_lock_only_where_the_file_system_has_none() {
    // The errors taking the install lock after which a decode goes on without locks; any other
    // fails it.
    assert!(no_locks_here(&io::Error::from(io::ErrorKind::Unsupported)));
    assert!(no_locks_here(&io::Error::from_raw_os_error(libc::ENOLCK)));
    for code in [libc::EBADF, libc::EINTR, libc::EINVAL, libc::EIO, libc::EACCES, libc::ENOMEM] {
        assert!(!no_locks_here(&io::Error::from_raw_os_error(code)), "{}", io::Error::from_raw_os_error(code));
    }
}

#[cfg(unix)]
#[test]
fn a_decode_that_took_the_install_lock_fails_when_it_cant_take_it_again_before_a_member_moves() {
    // A decode took the install lock to make its dir: decodes into the dir take locks. Taking it
    // again to put its members in fails, ENOLCK (which flock gives also when the kernel is out of
    // lock records) as any other error: the decode fails before a member moves, its dir removed,
    // the dir as it was. Gone on without the lock, its install could go in beside another's, or
    // before a killed decode's leftover is finished.
    for code in [libc::ENOLCK, libc::EIO] {
        let (unit, members, dir) = published_places();
        let before = tree(dir.path());

        SEAM.with_borrow_mut(|s| s.fail_install_lock = Some(code));
        let got = decode_into_dir(&unit[..], dir.path(), Some(&expected(&members))).map(|_| ()).map_err(|e| e.to_string());

        assert_eq!(got, Err(format!("{}: {}", dir.path().display(), io::Error::from_raw_os_error(code))), "{code}");
        assert_eq!(tree(dir.path()), before, "{code}");
    }
}

#[test]
fn a_decode_finishes_the_dirs_of_decodes_that_are_gone_but_not_of_one_still_running() {
    // A decode holds its dir, its members written, while another runs from start to end. The
    // leftovers that appear meanwhile, dirs whose lock no decode holds, go with that one; the
    // running decode's dir, locked, stays, and its decode then puts its members in place.
    let (unit, members, dir) = published_places();
    let expect = expected(&members);
    let (path, expect) = (dir.path(), &expect);
    let decodes_dirs = || -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(path).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).filter(|n| n.starts_with(".transport.")).collect();
        v.sort();
        v
    };
    let leftovers = [".transport.1.8", ".transport.4000000.0"];

    std::thread::scope(|s| {
        let (at_end, held) = mpsc::channel();
        let (go, wait) = mpsc::channel();
        let held_unit = HeldAtEnd { bytes: unit.clone(), at: 0, at_end: Some(at_end), go: wait };
        let first = s.spawn(move || decode_into_dir(held_unit, path, Some(expect)).map(|_| ()).map_err(|e| e.to_string()));
        held.recv().unwrap();
        let running = decodes_dirs();
        assert_eq!(running.len(), 1, "{running:?}");
        put_tree(path, LEFTOVERS);

        decode_into_dir(&unit[..], path, Some(expect)).unwrap();

        if cfg!(unix) {
            assert_eq!(decodes_dirs(), running);
        } else {
            // No decode takes a lock there, so none can tell a leftover from a running decode's
            // dir, and none finishes either.
            let mut all: Vec<String> = running.into_iter().chain(leftovers.map(String::from)).collect();
            all.sort();
            assert_eq!(decodes_dirs(), all);
        }
        go.send(()).unwrap();
        assert_eq!(first.join().unwrap(), Ok(()));
    });

    if cfg!(unix) {
        assert!(decodes_dirs().is_empty());
    } else {
        assert_eq!(decodes_dirs(), leftovers);
    }
    let mut want: Vec<(String, Option<Vec<u8>>)> = members.iter().map(|(n, b)| (n.to_string(), Some(b.clone()))).collect();
    want.sort();
    assert_eq!(tree(path).into_iter().filter(|(rel, _)| !rel.starts_with(".transport.")).collect::<Vec<_>>(), want);
}

#[cfg(unix)]
#[test]
fn a_decode_killed_while_putting_its_members_in_is_undone_before_another_puts_its_own_in() {
    // Two decodes of the places unit into one dir of older files at once: the second decodes
    // while the first, putting its members in place, stops as a kill would once it moved the
    // file its first member replaces into its dir. The second undoes it, that file back in its
    // place, before it puts its own members in; a decode of the pois unit into the dir then
    // leaves them as they are.
    let (_, _, pois, pois_unit, _) = golden_units().swap_remove(1);
    let pois_unit = zstd::encode_all(&pois_unit[..], 3).unwrap();
    let (unit, members, dir) = published_places();
    let (path, expect) = (dir.path(), &expected(&members));
    let first = members[0].0;

    let (killed, replaced, second) = std::thread::scope(|s| {
        let (at_end, held) = mpsc::channel();
        let (go, wait) = mpsc::channel();
        let held_unit = HeldAtEnd { bytes: unit.clone(), at: 0, at_end: Some(at_end), go: wait };
        let second = s.spawn(move || decode_into_dir(held_unit, path, Some(expect)).map(|_| ()).map_err(|e| e.to_string()));
        held.recv().unwrap();
        let killed = s
            .spawn(|| {
                SEAM.with_borrow_mut(|s| s.stop = Some(Step::MovedAway));
                decode_into_dir(&unit[..], path, Some(expect))
            })
            .join()
            .is_err();
        // Where the first member goes, and the file it replaces, in the killed decode's dir.
        let replaced: Vec<(String, Option<Vec<u8>>)> = tree(path)
            .into_iter()
            .filter(|(rel, _)| *rel == first || rel.ends_with(&format!("/.earlier.{first}")))
            .map(|(rel, b)| (rel.rsplit('/').next().unwrap().to_string(), b))
            .collect();
        go.send(()).unwrap();
        (killed, replaced, second.join().unwrap())
    });
    decode_into_dir(&pois_unit[..], path, Some(&expected(&pois))).unwrap();

    assert!(killed);
    assert_eq!(replaced, [(format!(".earlier.{first}"), Some(b"an older build's".to_vec()))]);
    assert_eq!(second, Ok(()));
    let (_, _, want) = published_places();
    for (name, bytes) in members.iter().chain(&pois) {
        std::fs::write(want.path().join(name), bytes).unwrap();
    }
    assert_eq!(tree(path), tree(want.path()));
}

/// Receives the steps `told` tells onto `seen`, up to `want`.
fn told_up_to(told: &mpsc::Receiver<(&'static str, Step)>, seen: &mut Vec<(&'static str, Step)>, want: (&'static str, Step)) {
    loop {
        let got = told.recv().unwrap();
        seen.push(got);
        if got == want {
            return;
        }
    }
}

#[cfg(unix)]
#[test]
fn a_decode_puts_its_members_in_only_once_another_let_go_of_the_install_lock() {
    // Decodes A and B of the places unit into one dir: B decodes while A is held at a step at
    // which it holds the install lock, making its dir or putting its members in place, up to
    // having removed its dir. B, its members decoded, waits for the lock while A is held, and
    // takes it only once A let go of it.
    for at in [Step::Made, Step::MovedAway, Step::AllIn, Step::Done] {
        let (unit, members, dir) = published_places();
        let (path, expect) = (dir.path(), &expected(&members));
        let (tell, told) = mpsc::channel();
        let mut seen = Vec::new();

        let (a, b, meanwhile) = std::thread::scope(|s| {
            let (at_end, held) = mpsc::channel();
            let (go_b, wait_b) = mpsc::channel();
            let held_unit = HeldAtEnd { bytes: unit.clone(), at: 0, at_end: Some(at_end), go: wait_b };
            let tell_b = tell.clone();
            let b = s.spawn(move || {
                SEAM.with_borrow_mut(|s| s.tell = Some(("B", tell_b)));
                decode_into_dir(held_unit, path, Some(expect)).map(|_| ()).map_err(|e| e.to_string())
            });
            held.recv().unwrap();
            let (go_a, wait_a) = mpsc::channel();
            let tell_a = tell.clone();
            let unit = &unit;
            let a = s.spawn(move || {
                SEAM.with_borrow_mut(|s| {
                    s.tell = Some(("A", tell_a));
                    s.hold = Some((at, wait_a));
                });
                decode_into_dir(&unit[..], path, Some(expect)).map(|_| ()).map_err(|e| e.to_string())
            });
            told_up_to(&told, &mut seen, ("A", at));
            go_b.send(()).unwrap();
            told_up_to(&told, &mut seen, ("B", Step::WaitsToInstall));
            let meanwhile = told.recv_timeout(std::time::Duration::from_millis(500));
            go_a.send(()).unwrap();
            (a.join().unwrap(), b.join().unwrap(), meanwhile)
        });
        drop(tell);
        seen.extend(told.iter());

        assert_eq!(meanwhile, Err(mpsc::RecvTimeoutError::Timeout), "{at:?}");
        assert_eq!((a, b), (Ok(()), Ok(())), "{at:?}");
        if at != Step::Made {
            let when = |step| seen.iter().position(|s| *s == step).unwrap();
            assert!(when(("A", Step::Done)) < when(("B", Step::Installs)), "{at:?}: {seen:?}");
        }
        let mut want: Vec<(String, Vec<u8>)> = members.iter().map(|(n, b)| (n.to_string(), b.clone())).collect();
        want.sort();
        assert_eq!(dir_files(path), want, "{at:?}");
    }
}

#[cfg(unix)]
#[test]
fn a_sweep_finds_nothing_to_finish_in_a_decodes_dir_removed_once_it_opened_it() {
    // A decode of the places unit cut short is held at the unit's end, its dir made and locked,
    // while a sweep of the dir opens that dir and is held before it tries its lock: the
    // downloader's (finish_leftovers_in), or a decode's before its install, its own dir
    // elsewhere. The cut decode then fails: it removes its dir, and only then lets go of its
    // lock. The sweep takes that lock, of a dir no longer there, which holds nothing to finish:
    // it goes on, and the dir is as it was.
    let (unit, members, dir) = published_places();
    let (path, expect) = (dir.path(), &expected(&members));
    let before = tree(path);
    let elsewhere = ScratchDir::new();
    let sweeps: [(&str, &(dyn Fn() -> io::Result<()> + Sync)); 2] =
        [("the downloader's", &|| finish_leftovers_in(path)), ("a decode's", &|| Staging::new_in(elsewhere.path())?.install(path, &[]))];

    let mut got = Vec::new();
    for (whose, sweep) in sweeps {
        let (tell, told) = mpsc::channel();
        let mut seen = Vec::new();
        let (cut, swept) = std::thread::scope(|s| {
            let (at_end, held) = mpsc::channel();
            let (go_cut, wait_cut) = mpsc::channel();
            let cut_unit = HeldAtEnd { bytes: unit[..unit.len() - 9].to_vec(), at: 0, at_end: Some(at_end), go: wait_cut };
            let cut = s.spawn(move || decode_into_dir(cut_unit, path, Some(expect)).map(|_| ()).map_err(|e| e.to_string()));
            held.recv().unwrap();
            let (go_sweep, wait_sweep) = mpsc::channel();
            let swept = s.spawn(move || {
                SEAM.with_borrow_mut(|s| {
                    s.tell = Some(("sweep", tell));
                    s.hold = Some((Step::Opened, wait_sweep));
                });
                sweep().map_err(|e| e.to_string())
            });
            told_up_to(&told, &mut seen, ("sweep", Step::Opened));
            go_cut.send(()).unwrap();
            let cut = cut.join().unwrap();
            go_sweep.send(()).unwrap();
            (cut, swept.join().unwrap())
        });
        assert!(cut.as_ref().is_err_and(|e| e.contains("ends early") || e.contains("incomplete")), "{whose}: {cut:?}");
        got.push((whose, swept, tree(path) == before));
    }

    assert_eq!(got, [("the downloader's", Ok(()), true), ("a decode's", Ok(()), true)]);
}

#[test]
fn a_chunk_reader_reads_a_channels_chunks_as_one_stream() {
    let (tx, rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(2);
    let bytes: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    let chunks: Vec<Vec<u8>> = bytes.chunks(7_777).map(|c| c.to_vec()).chain([Vec::new()]).collect();
    let feeder = std::thread::spawn(move || {
        for c in chunks {
            tx.send(c).unwrap();
        }
    });
    let mut got = Vec::new();
    let mut r = ChunkReader::new(rx);
    let mut buf = [0u8; 1000];
    loop {
        match r.read(&mut buf).unwrap() {
            0 => break,
            n => got.extend_from_slice(&buf[..n]),
        }
    }
    feeder.join().unwrap();
    assert!(got == bytes, "{} bytes read of {}", got.len(), bytes.len());
}

#[test]
fn a_place_row_promoting_a_node_no_relation_promotes_is_refused() {
    // A neighbourhood (24) and a node of no place type (15, 0) with the promoted bit, which the
    // builder's decoder refuses (place_files.h): decode refuses the unit, encode the files.
    assert_eq!(refusal(&place_block([5, 6, 0, 0, 3, 0], &[[0, 0, 21, 7]], 29)), "transport: a place block promotes a node of rank 24");
    assert_eq!(refusal(&place_block([5, 6, 0, 0, 3, 0], &[[0, 0, 31, 7]], 29)), "transport: a place block promotes a node of rank 0");
    let (p, _) = crate::place_files::encode(&[PlaceNode { lat: 1.0, lng: 2.0, name_id: 7, place_type: 5, _pad1: 0, rank_address: 24, parent_poly_id: NO_DATA }], 10);
    let mut nodes = p.nodes.clone();
    nodes[..4].copy_from_slice(&(1u32 << 21).to_le_bytes());
    let dir = dir_of(&place_members(p.cells.clone(), nodes, p.hidden.clone(), 8));
    let e = encode(Kind::Places, dir.path(), None, io::sink()).err().expect("encoded a promoted neighbourhood");
    assert_eq!(e.to_string(), "transport: place_nodes.bin: block 0 promotes a node of rank 24");
}
