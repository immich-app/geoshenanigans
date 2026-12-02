//! A host tag column: one string a row (a record's tag bundle, or "" for none), the builder's
//! `*.host` files. Rows sit in zstd frames of TAG_BLOB_BLOCK_ROWS each, so a read decodes one
//! frame and a scan each frame once. A frame decodes to its rows' lengths (varints) and then their
//! bytes. The file is the zstd dictionary the frames were compressed with (none for a small
//! column), the frames, the directory (each group's u64 start, then each frame's u32 end from its
//! group's start), and the footer (the dictionary's bytes, the rows, TAG_BLOB_MAGIC; u32 each).
use crate::constants::{
    TAG_BLOB_BLOCK_ROWS as N, TAG_BLOB_CACHED_BLOCKS, TAG_BLOB_CHUNK_BLOCKS, TAG_BLOB_DICT_BYTES,
    TAG_BLOB_DICT_MIN_SAMPLES, TAG_BLOB_DICT_SAMPLE_ROWS, TAG_BLOB_FOOTER_BYTES, TAG_BLOB_GROUP_BLOCKS as G,
    TAG_BLOB_KEPT_FRAME_BYTES, TAG_BLOB_LEVEL, TAG_BLOB_MAGIC, TAG_BLOB_MAX_BLOCK_BYTES,
};
use crate::varint;
use std::cell::RefCell;
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use zstd::zstd_safe::{self, DCtx, DDict};

pub struct TagBlob {
    file: query_server::FileBytes,
    rows: u32,
    dict: Option<DDict<'static>>,
    table: usize,
    groups: usize,
    /// Tells this column's frames apart in a thread's cache from any other column's, open or closed.
    id: u64,
}

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

impl TagBlob {
    pub fn open(file: query_server::FileBytes) -> Result<Self, String> {
        let bytes = file.as_slice();
        let footer = bytes.last_chunk::<TAG_BLOB_FOOTER_BYTES>().ok_or("missing tag blob footer")?;
        let word = |i: usize| u32::from_le_bytes(footer[i * 4..][..4].try_into().unwrap());
        if word(2) != TAG_BLOB_MAGIC {
            return Err("not a tag blob".into());
        }
        let (dict_len, rows) = (word(0) as usize, word(1));
        // The decoder copies the dictionary, so a damaged length must not reach it.
        if dict_len > TAG_BLOB_DICT_BYTES {
            return Err("tag blob dictionary past its size".into());
        }
        let blocks = (rows as usize).div_ceil(N);
        let groups = blocks.div_ceil(G);
        let directory = groups * size_of::<u64>() + blocks * size_of::<u32>();
        let table = (bytes.len() - TAG_BLOB_FOOTER_BYTES)
            .checked_sub(directory)
            .filter(|&table| table >= dict_len)
            .ok_or("short tag blob directory")?;
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let mut blob = Self { file, rows, dict: None, table, groups, id };
        if !blob.chained(dict_len) {
            return Err("tag blob directory out of step with its frames".into());
        }
        if dict_len > 0 {
            blob.dict = Some(DDict::try_create(&blob.file.as_slice()[..dict_len]).ok_or("bad tag blob dictionary")?);
        }
        Ok(blob)
    }

    /// Whether each group starts where the frames before it end, the first at the dictionary's
    /// end, and the last group's frames end at the directory.
    fn chained(&self, dict_len: usize) -> bool {
        let blocks = (self.rows as usize).div_ceil(N);
        let mut next = Some(dict_len);
        for group in 0..self.groups {
            if self.group_start(group) != next {
                return false;
            }
            let last = ((group + 1) * G).min(blocks) - 1;
            next = next.zip(self.frame_end(last)).and_then(|(start, end)| start.checked_add(end));
        }
        next == Some(self.table)
    }

    pub fn count(&self) -> u32 {
        self.rows
    }

    fn group_start(&self, group: usize) -> Option<usize> {
        let at = self.table + group * size_of::<u64>();
        let start = u64::from_le_bytes(*self.file.as_slice().get(at..)?.first_chunk()?);
        usize::try_from(start).ok().filter(|&start| start <= self.table)
    }

    fn frame_end(&self, block: usize) -> Option<usize> {
        let at = self.table + self.groups * size_of::<u64>() + block * size_of::<u32>();
        Some(u32::from_le_bytes(*self.file.as_slice().get(at..)?.first_chunk()?) as usize)
    }

    fn frame(&self, block: usize) -> Option<&[u8]> {
        let base = self.group_start(block / G)?;
        let start = if block % G == 0 { base } else { base.checked_add(self.frame_end(block - 1)?)? };
        let end = base.checked_add(self.frame_end(block)?)?;
        let group_end = if block / G + 1 < self.groups { self.group_start(block / G + 1)? } else { self.table };
        if end > group_end {
            return None;
        }
        self.file.as_slice().get(start..end)
    }

    /// Row `row`; None past the last row and for one whose frame doesn't decode to its rows.
    pub fn get(&self, row: u32) -> Option<String> {
        if row >= self.rows {
            return None;
        }
        let (block, i) = (row as usize / N, row as usize % N);
        let rows = N.min(self.rows as usize - block * N);
        BLOCKS.with_borrow_mut(|cache| {
            let frame = cache.frame(self, block, rows)?;
            std::str::from_utf8(frame.data.get(frame.starts[i]..frame.starts[i + 1])?).ok().map(str::to_owned)
        })
    }
}

thread_local! {
    static BLOCKS: RefCell<Cache> = RefCell::new(Cache::default());
}

#[derive(Default)]
struct Cache {
    dctx: Option<DCtx<'static>>,
    frames: Vec<Decoded>,
    next: usize,
}

#[derive(Default)]
struct Decoded {
    blob: u64,
    block: usize,
    data: Vec<u8>,
    starts: Vec<usize>,
}

impl Cache {
    fn frame(&mut self, blob: &TagBlob, block: usize, rows: usize) -> Option<&Decoded> {
        if let Some(at) = self.frames.iter().position(|f| f.blob == blob.id && f.block == block) {
            return Some(&self.frames[at]);
        }
        if self.frames.len() < TAG_BLOB_CACHED_BLOCKS {
            self.frames.push(Decoded::default());
        }
        let at = self.next % self.frames.len();
        self.next = at + 1;
        let dctx = self.dctx.get_or_insert_with(DCtx::create);
        let slot = &mut self.frames[at];
        if slot.data.capacity() > TAG_BLOB_KEPT_FRAME_BYTES {
            *slot = Decoded::default();
        }
        slot.blob = 0;
        decode(dctx, blob.dict.as_ref(), blob.frame(block)?, rows, slot)?;
        (slot.blob, slot.block) = (blob.id, block);
        Some(slot)
    }
}

fn decode(dctx: &mut DCtx<'static>, dict: Option<&DDict<'static>>, frame: &[u8], rows: usize, out: &mut Decoded) -> Option<()> {
    let size = zstd_safe::get_frame_content_size(frame).ok()??;
    if size > TAG_BLOB_MAX_BLOCK_BYTES {
        return None;
    }
    out.data.clear();
    out.data.reserve(size as usize);
    // zstd refuses a frame that decodes to other than the size its header gives.
    match dict {
        Some(dict) => dctx.decompress_using_ddict(&mut out.data, frame, dict),
        None => dctx.decompress(&mut out.data, frame),
    }
    .ok()?;
    let mut pos = 0;
    out.starts.clear();
    for _ in 0..rows {
        out.starts.push(usize::try_from(varint::try_get(&out.data, &mut pos)?).ok()?);
    }
    let mut at = pos;
    for i in 0..rows {
        let len = out.starts[i];
        out.starts[i] = at;
        at = at.checked_add(len)?;
    }
    out.starts.push(at);
    (at == out.data.len()).then_some(())
}

/// Writes `count` rows as a tag column at `path`, `row(i, out)` appending row i's bytes to `out`.
/// `row` is called from up to `threads` threads at once. The bytes are the same for any `threads`.
pub fn write_blob<R>(path: &Path, count: u32, threads: usize, row: R) -> io::Result<()>
where
    R: Fn(u32, &mut Vec<u8>) -> io::Result<()> + Sync,
{
    let blocks = (count as usize).div_ceil(N);
    let payload = |block: usize, out: &mut Vec<u8>, scratch: &mut Vec<u8>| -> io::Result<()> {
        out.clear();
        scratch.clear();
        let first = block * N;
        for i in first..(first + N).min(count as usize) {
            let at = scratch.len();
            row(i as u32, scratch)?;
            varint::put(out, (scratch.len() - at) as u64);
        }
        out.extend_from_slice(scratch);
        if out.len() as u64 > TAG_BLOB_MAX_BLOCK_BYTES {
            return Err(io::Error::other(format!("tag blob rows {first}.. past {TAG_BLOB_MAX_BLOCK_BYTES} bytes")));
        }
        Ok(())
    };
    let stride = blocks.div_ceil(TAG_BLOB_DICT_SAMPLE_ROWS / N).max(1);
    let picks: Vec<usize> = (0..blocks).step_by(stride).collect();
    let samples = in_parallel(&picks, threads, |_| Ok(()), |_, &block, out, scratch| payload(block, out, scratch))?;
    let sizes: Vec<usize> = samples.iter().map(Vec::len).collect();
    let dict = if sizes.iter().sum::<usize>() < TAG_BLOB_DICT_MIN_SAMPLES {
        Vec::new()
    } else {
        zstd::dict::from_continuous(&samples.concat(), &sizes, TAG_BLOB_DICT_BYTES).unwrap_or_default()
    };
    drop(samples);
    let prepared = (!dict.is_empty()).then(|| zstd::dict::EncoderDictionary::copy(&dict, TAG_BLOB_LEVEL));
    let compressor = |_: usize| {
        use zstd::stream::raw::CParameter;
        let mut c = match &prepared {
            Some(dict) => zstd::bulk::Compressor::with_prepared_dictionary(dict)?,
            None => zstd::bulk::Compressor::new(TAG_BLOB_LEVEL)?,
        };
        c.set_parameter(CParameter::DictIdFlag(false))?;
        c.set_parameter(CParameter::ChecksumFlag(false))?;
        c.set_parameter(CParameter::ContentSizeFlag(true))?;
        Ok((c, Vec::new()))
    };
    let mut out = io::BufWriter::new(std::fs::File::create(path)?);
    out.write_all(&dict)?;
    let mut pos = dict.len() as u64;
    let mut starts = Vec::with_capacity(blocks.div_ceil(G));
    let mut ends = Vec::with_capacity(blocks);
    let all: Vec<usize> = (0..blocks).collect();
    for chunk in all.chunks(TAG_BLOB_CHUNK_BLOCKS) {
        let frames = in_parallel(chunk, threads, compressor, |(c, raw), &block, out, scratch| {
            payload(block, raw, scratch)?;
            *out = c.compress(raw)?;
            Ok(())
        })?;
        for (&block, frame) in chunk.iter().zip(frames) {
            if block % G == 0 {
                starts.push(pos);
            }
            out.write_all(&frame)?;
            pos += frame.len() as u64;
            let end = pos - starts.last().unwrap();
            ends.push(u32::try_from(end).map_err(|_| io::Error::other("a tag blob group past 4 GiB"))?);
        }
    }
    for start in starts {
        out.write_all(&start.to_le_bytes())?;
    }
    for end in ends {
        out.write_all(&end.to_le_bytes())?;
    }
    let dict_len = u32::try_from(dict.len()).map_err(io::Error::other)?;
    for word in [dict_len, count, TAG_BLOB_MAGIC] {
        out.write_all(&word.to_le_bytes())?;
    }
    out.flush()
}

/// `each(state, item, out, scratch)` over `items` on up to `threads` threads, each with its own
/// `state(worker)`; the outputs in the items' order.
fn in_parallel<T: Sync, S>(
    items: &[T],
    threads: usize,
    state: impl Fn(usize) -> io::Result<S> + Sync,
    each: impl Fn(&mut S, &T, &mut Vec<u8>, &mut Vec<u8>) -> io::Result<()> + Sync,
) -> io::Result<Vec<Vec<u8>>> {
    let mut outs = vec![Vec::new(); items.len()];
    let per = items.len().div_ceil(threads.max(1)).max(1);
    std::thread::scope(|scope| {
        let workers: Vec<_> = items
            .chunks(per)
            .zip(outs.chunks_mut(per))
            .enumerate()
            .map(|(worker, (items, outs))| {
                let (state, each) = (&state, &each);
                scope.spawn(move || -> io::Result<()> {
                    let mut s = state(worker)?;
                    let mut scratch = Vec::new();
                    for (item, out) in items.iter().zip(outs) {
                        each(&mut s, item, out, &mut scratch)?;
                    }
                    Ok(())
                })
            })
            .collect();
        workers.into_iter().try_for_each(|w| w.join().map_err(|_| io::Error::other("a tag blob writer panicked"))?)
    })?;
    Ok(outs)
}

#[cfg(feature = "chain-writer")]
mod builder {
    use std::ffi::{c_char, c_void, CStr};
    use std::io::Write;
    use std::path::Path;

    /// The builder's row: a pointer to its bytes, valid until the calling thread's next call. A
    /// length of usize::MAX says the row failed.
    type Row = unsafe extern "C" fn(ctx: *mut c_void, row: usize, len: *mut usize) -> *const u8;
    type Each = unsafe extern "C" fn(ctx: *mut c_void, row: usize, bytes: *const u8, len: usize);

    #[no_mangle]
    unsafe extern "C" fn geocoder_write_tag_blob(
        path: *const c_char,
        count: usize,
        row: Row,
        ctx: *mut c_void,
        threads: usize,
    ) -> bool {
        let ctx = ctx as usize;
        let result = std::panic::catch_unwind(|| {
            let path = CStr::from_ptr(path).to_str().map_err(std::io::Error::other)?;
            let count = u32::try_from(count).map_err(std::io::Error::other)?;
            super::write_blob(Path::new(path), count, threads, |i, out| {
                let mut len = 0;
                let bytes = row(ctx as *mut c_void, i as usize, &mut len);
                if len == usize::MAX {
                    return Err(std::io::Error::other(format!("row {i} failed")));
                }
                if len > 0 {
                    out.extend_from_slice(std::slice::from_raw_parts(bytes, len));
                }
                Ok(())
            })
        });
        match result {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                // A failed write to stderr must not panic out of an extern "C" function.
                let _ = writeln!(std::io::stderr(), "Writing {}: {e}", CStr::from_ptr(path).to_string_lossy());
                false
            }
            Err(_) => false,
        }
    }

    /// Calls `each` with every row of the tag column at `path`, in order; false for a file that
    /// is not one or a row that doesn't read.
    #[no_mangle]
    unsafe extern "C" fn geocoder_read_tag_blob(path: *const c_char, each: Each, ctx: *mut c_void) -> bool {
        let result = std::panic::catch_unwind(|| {
            let path = CStr::from_ptr(path).to_str().ok()?;
            let blob = super::TagBlob::open(query_server::mmap_file(path).ok()?).ok()?;
            for i in 0..blob.count() {
                let row = blob.get(i)?;
                each(ctx, i as usize, row.as_ptr(), row.len());
            }
            Some(())
        });
        matches!(result, Ok(Some(())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use query_server::FileBytes;

    fn written(rows: &[String], threads: usize) -> Vec<u8> {
        let dir = crate::fixture::TempDir::new("tag-blob");
        let path = dir.0.join("rows.host");
        write_blob(&path, rows.len() as u32, threads, |i, out| {
            out.extend(rows[i as usize].as_bytes());
            Ok(())
        })
        .unwrap();
        std::fs::read(path).unwrap()
    }

    fn open(bytes: &[u8]) -> Result<TagBlob, String> {
        TagBlob::open(FileBytes::Owned(bytes.to_vec()))
    }

    /// Rows like an address column's: repeated streets and cities, house numbers, some empty,
    /// some long and some not ASCII.
    fn addresses(n: usize) -> Vec<String> {
        let mut seed = 7u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (seed >> 33) as usize
        };
        (0..n)
            .map(|i| match next() % 16 {
                0 => String::new(),
                1 => crate::tags::encode([("addr:full", &*"Straße 9 ".repeat(1 + next() % 300))]).unwrap(),
                r => {
                    let street = format!("Street {} {}", i / 37, ["Road", "Straße", "Δρόμος", "道"][r % 4]);
                    let number = (i % 37 + next() % 3).to_string();
                    let city = ["Leipzig", "Austin", "Brno"][i / 5000 % 3];
                    crate::tags::encode([("addr:city", city), ("addr:housenumber", &number), ("addr:street", &street)]).unwrap()
                }
            })
            .collect()
    }

    fn reads_back(bytes: &[u8], rows: &[String]) {
        let blob = open(bytes).unwrap();
        assert_eq!(blob.count() as usize, rows.len());
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(blob.get(i as u32).as_ref(), Some(row), "row {i}");
        }
        assert_eq!(blob.get(rows.len() as u32), None);
    }

    #[test]
    fn every_row_reads_back_in_order_and_at_random() {
        // Past one directory group, with a dictionary.
        let rows = addresses((N * G).max(1 << 14) + 3 * N + 5);
        let bytes = written(&rows, 4);
        let dict = u32::from_le_bytes(bytes[bytes.len() - 12..][..4].try_into().unwrap());
        assert!(dict > 0);
        reads_back(&bytes, &rows);
        let blob = open(&bytes).unwrap();
        for i in (0..rows.len()).rev().step_by(97) {
            assert_eq!(blob.get(i as u32).as_ref(), Some(&rows[i]), "row {i}");
        }
        assert!(bytes.len() * 4 < rows.iter().map(String::len).sum::<usize>());
    }

    #[test]
    fn a_small_column_reads_back_without_a_dictionary() {
        for n in [0, 1, N - 1, N, N + 1] {
            let rows = addresses(n);
            let bytes = written(&rows, 3);
            assert_eq!(u32::from_le_bytes(bytes[bytes.len() - 12..][..4].try_into().unwrap()), 0, "{n} rows");
            reads_back(&bytes, &rows);
        }
        let empty = vec![String::new(); 2 * N + 1];
        reads_back(&written(&empty, 2), &empty);
    }

    #[test]
    fn a_column_of_one_row_repeated_reads_back_whether_a_dictionary_trains_on_it_or_not() {
        let same = vec!["x".repeat(4096); 600];
        reads_back(&written(&same, 2), &same);
    }

    #[test]
    fn the_bytes_are_the_same_for_any_thread_count() {
        let rows = addresses(3 * N * G / 2);
        let one = written(&rows, 1);
        for threads in [2, 5, 16] {
            assert!(written(&rows, threads) == one, "{threads} threads");
        }
    }

    #[test]
    fn columns_read_side_by_side_keep_their_own_rows() {
        let (a, b) = (addresses(10 * N), addresses(12 * N).into_iter().rev().collect::<Vec<_>>());
        let (x, y) = (open(&written(&a, 2)).unwrap(), open(&written(&b, 2)).unwrap());
        for i in 0..a.len() {
            assert_eq!(x.get(i as u32).as_ref(), Some(&a[i]));
            assert_eq!(y.get(i as u32).as_ref(), Some(&b[i]));
        }
    }

    #[test]
    fn a_damaged_file_is_refused() {
        let rows = addresses(N * G + 2 * N);
        let bytes = written(&rows, 2);
        let n = bytes.len();
        for cut in [0, 3, 11, 12, 20, n - 1] {
            assert!(open(&bytes[..cut]).is_err(), "cut to {cut}");
        }
        let mut magic = bytes.clone();
        magic[n - 1] ^= 1;
        assert!(open(&magic).is_err());
        let mut rows_word = bytes.clone();
        rows_word[n - 8] ^= 0x40;
        assert!(open(&rows_word).is_err());
        let dict = u32::from_le_bytes(bytes[n - 12..][..4].try_into().unwrap()) as usize;
        let blocks = rows.len().div_ceil(N);
        let table = n - 12 - blocks.div_ceil(G) * 8 - blocks * 4;
        let mut first = bytes.clone();
        first[table] ^= 1;
        assert!(open(&first).is_err());
        // The second group's start moved onto other frames.
        let mut second = bytes.clone();
        second[table + 8] ^= 0x10;
        assert!(open(&second).is_err());
        assert!(dict > 8);
        let mut bad_dict = bytes.clone();
        bad_dict[8..dict.min(64)].fill(0xFF);
        assert!(open(&bad_dict).is_err());

        // A frame end past the frames, a frame's bytes changed: that frame's rows don't read.
        let mut end = bytes.clone();
        let at = table + blocks.div_ceil(G) * 8 + 4;
        end[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        let blob = open(&end).unwrap();
        assert_eq!(blob.get(N as u32), None);
        assert_eq!(blob.get(0).as_ref(), Some(&rows[0]));
        let mut frame = bytes.clone();
        for b in &mut frame[dict + 2..dict + 6] {
            *b ^= 0xA5;
        }
        assert_eq!(open(&frame).unwrap().get(0), None);
        assert_eq!(open(&frame).unwrap().get(N as u32).as_ref(), Some(&rows[N]));
    }

    #[test]
    fn a_column_saying_its_dictionary_is_longer_than_a_writer_makes_is_refused() {
        // A column of no rows whose dictionary is the bytes before its footer.
        let column = |dict_len: usize| {
            let mut bytes = vec![b'x'; dict_len];
            for word in [dict_len as u32, 0, TAG_BLOB_MAGIC] {
                bytes.extend(word.to_le_bytes());
            }
            open(&bytes)
        };
        assert_eq!(column(TAG_BLOB_DICT_BYTES).map(|blob| blob.count()), Ok(0));
        assert!(column(TAG_BLOB_DICT_BYTES + 1).is_err());
    }

    #[test]
    fn rows_past_what_a_frame_may_decode_to_are_not_written() {
        let dir = crate::fixture::TempDir::new("tag-blob-long");
        let long = "a".repeat(TAG_BLOB_MAX_BLOCK_BYTES as usize);
        let path = dir.0.join("rows.host");
        assert!(write_blob(&path, 1, 1, |_, out| {
            out.extend(long.as_bytes());
            Ok(())
        })
        .is_err());
    }

    #[test]
    fn a_frame_of_other_lengths_than_its_bytes_reads_no_row() {
        let mut dctx = DCtx::create();
        let mut out = Decoded::default();
        let frame = |payload: &[u8]| zstd::bulk::compress(payload, 1).unwrap();
        assert_eq!(decode(&mut dctx, None, &frame(&[2, 1, b'a', b'b', b'c']), 2, &mut out), Some(()));
        assert_eq!(out.starts, [2, 4, 5]);
        assert_eq!(decode(&mut dctx, None, &frame(&[2, 2, b'a', b'b', b'c']), 2, &mut out), None);
        assert_eq!(decode(&mut dctx, None, &frame(&[2, 0, b'a', b'b', b'c']), 2, &mut out), None);
        assert_eq!(decode(&mut dctx, None, &frame(&[2]), 2, &mut out), None);
        assert_eq!(decode(&mut dctx, None, &frame(&[0x80, 0x80]), 1, &mut out), None);
        // One row of more bytes than a frame may decode to, its length right.
        let mut long = Vec::new();
        varint::put(&mut long, TAG_BLOB_MAX_BLOCK_BYTES);
        long.resize(long.len() + TAG_BLOB_MAX_BLOCK_BYTES as usize, b'a');
        assert_eq!(decode(&mut dctx, None, &frame(&long), 1, &mut out), None);
    }

    #[test]
    fn a_thread_lets_go_of_a_large_frame_once_its_slot_takes_another() {
        let mut rows = vec!["x".repeat(TAG_BLOB_KEPT_FRAME_BYTES / N + 1); N];
        rows.extend(addresses(TAG_BLOB_CACHED_BLOCKS * N));
        let blob = open(&written(&rows, 2)).unwrap();
        let held = || BLOCKS.with_borrow(|cache| cache.frames.iter().map(|f| f.data.capacity()).max().unwrap_or(0));
        // A thread of its own starts with no frames.
        std::thread::scope(|scope| {
            scope.spawn(|| {
                assert_eq!(blob.get(0).as_ref(), Some(&rows[0]));
                assert!(held() > TAG_BLOB_KEPT_FRAME_BYTES);
                for block in 1..=TAG_BLOB_CACHED_BLOCKS {
                    assert_eq!(blob.get((block * N) as u32).as_ref(), Some(&rows[block * N]));
                }
                assert!(held() <= TAG_BLOB_KEPT_FRAME_BYTES);
            });
        });
    }
}
