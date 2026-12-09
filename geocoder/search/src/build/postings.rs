use crate::postings::{NARROW_OFFSET, SAMPLE_LISTS, WIDE_OFFSET};
use crate::varint;
use crate::{bitmap::BitmapStream, constants::WRITE_BUFFER, model::Posting};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::Path;
#[cfg(unix)]
use std::os::unix::fs::FileExt;

const IMPORTANCE_ROW_BYTES: usize = size_of::<u16>();
const IMPORTANCE_BATCH_ROWS: usize = 16 * 1024;
const IMPORTANCE_IO_ROWS: u32 = 16 * 1024;

pub(super) struct ImportanceBuilder {
    file: File,
    entities: u32,
}

impl ImportanceBuilder {
    pub fn create(tmp: &Path, entities: u32) -> io::Result<Self> {
        let len = (entities as usize).checked_mul(IMPORTANCE_ROW_BYTES)
            .ok_or_else(|| io::Error::other("importance rows too large"))?;
        let file = tempfile::tempfile_in(tmp)?;
        reserve_importance_rows(&file, len.max(IMPORTANCE_ROW_BYTES))
            .map_err(|e| io::Error::new(e.kind(), format!("reserve importance rows in {}: {e}", tmp.display())))?;
        Ok(Self { file, entities })
    }

    pub fn worker(&self, split_at: u32) -> ImportanceRows<'_> {
        ImportanceRows::new(self, IMPORTANCE_BATCH_ROWS, split_at)
    }

    pub fn finish(self, path: &Path, min_width: u8) -> io::Result<u32> {
        let mut rows = BufReader::new(self.file);
        rows.rewind()?;
        let mut used = [false; 256];
        let (mut index, mut end) = (0u32, 0u32);
        read_rows(&mut rows, self.entities, |value| {
            index += 1;
            if value != 0 {
                used[usize::from(value - 1)] = true;
                end = index;
            }
            Ok(())
        })?;
        let values: Vec<u8> = (0..=u8::MAX).filter(|&v| used[v as usize]).collect();
        let width = min_width.max(varint::width(values.len() as u32));
        let mut codes = [0; 257];
        for (i, &v) in values.iter().enumerate() {
            codes[usize::from(v) + 1] = (i + 1) as u16;
        }
        let mut out = BufWriter::new(File::create(path)?);
        out.write_all(&end.to_le_bytes())?;
        out.write_all(&[width])?;
        out.write_all(&(values.len() as u16).to_le_bytes())?;
        out.write_all(&values)?;
        let (mut acc, mut held) = (0u16, 0);
        rows.rewind()?;
        read_rows(&mut rows, end, |value| {
            acc |= codes[usize::from(value)] << held;
            held += width;
            while held >= 8 {
                out.write_all(&[acc as u8])?;
                acc >>= 8;
                held -= 8;
            }
            Ok(())
        })?;
        if held != 0 {
            out.write_all(&[acc as u8])?;
        }
        out.write_all(&[0])?;
        out.flush()?;
        crate::footprint::before_release();
        Ok(end)
    }
}

fn read_rows(reader: &mut impl Read, mut count: u32, mut visit: impl FnMut(u16) -> io::Result<()>) -> io::Result<()> {
    let mut buffer = [0; WRITE_BUFFER];
    while count != 0 {
        let rows = (count as usize).min(buffer.len() / IMPORTANCE_ROW_BYTES);
        let bytes = &mut buffer[..rows * IMPORTANCE_ROW_BYTES];
        reader.read_exact(bytes)?;
        for row in bytes.chunks_exact(IMPORTANCE_ROW_BYTES) {
            visit(u16::from_le_bytes(row.try_into().unwrap()))?;
        }
        count -= rows as u32;
    }
    Ok(())
}

/// Each sort worker writes only its own entities. Positioned writes can report ENOSPC even
/// when breaking preallocated extents shared by a snapshot.
pub(super) struct ImportanceRows<'a> {
    table: &'a ImportanceBuilder,
    limit: usize,
    split_at: u32,
    rows: Vec<(u32, u16)>,
    bytes: Vec<u8>,
    written: Option<(u32, u32)>,
}

impl<'a> ImportanceRows<'a> {
    fn new(table: &'a ImportanceBuilder, limit: usize, split_at: u32) -> Self {
        Self { table, limit, split_at, rows: Vec::new(), bytes: Vec::new(), written: None }
    }

    pub fn record(&mut self, entity: u32, value: u8) -> io::Result<()> {
        assert!(entity < self.table.entities);
        self.rows.push((entity, u16::from(value) + 1));
        if self.rows.len() == self.limit {
            self.flush()?;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.flush()
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        self.rows.sort_unstable_by_key(|&(entity, _)| entity);
        self.rows.dedup_by(|next, prev| {
            if next.0 != prev.0 {
                return false;
            }
            assert_eq!(next.1, prev.1, "two importances for one entity");
            true
        });
        // Each worker owns a contiguous interval within each kind. Joining across the
        // node/polygon split could overwrite rows assigned to a different worker.
        let block = |id| (id < self.split_at, id / IMPORTANCE_IO_ROWS);
        for run in self.rows.chunk_by(|prev, next| block(prev.0) == block(next.0)) {
            let first = run[0].0;
            let last = run[run.len() - 1].0;
            let offset = u64::from(first) * IMPORTANCE_ROW_BYTES as u64;
            self.bytes.resize((last - first + 1) as usize * IMPORTANCE_ROW_BYTES, 0);
            if self.written.is_some_and(|(lo, hi)| first <= hi && last >= lo) {
                read_at(&self.table.file, &mut self.bytes, offset)?;
            } else {
                self.bytes.fill(0);
            }
            for &(entity, code) in run {
                let start = (entity - first) as usize * IMPORTANCE_ROW_BYTES;
                let row = &mut self.bytes[start..][..IMPORTANCE_ROW_BYTES];
                let old = u16::from_le_bytes(row.try_into().unwrap());
                assert!(old == 0 || old == code, "two importances for one entity");
                row.copy_from_slice(&code.to_le_bytes());
            }
            write_at(&self.table.file, &self.bytes, offset)?;
        }
        let first = self.rows[0].0;
        let last = self.rows[self.rows.len() - 1].0;
        self.written = Some(self.written.map_or((first, last), |(lo, hi)| (lo.min(first), hi.max(last))));
        self.rows.clear();
        Ok(())
    }
}

#[cfg(unix)]
fn read_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    file.read_exact_at(buf, offset)
}

#[cfg(unix)]
fn write_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    file.write_all_at(buf, offset)
}

#[cfg(windows)]
fn read_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                offset += n as u64;
                buf = &mut buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(windows)]
fn write_at(file: &File, mut buf: &[u8], mut offset: u64) -> io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_write(buf, offset) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => {
                offset += n as u64;
                buf = &buf[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn write_samples(mut samples: impl Read, n: usize, last: u64, out: &mut impl Write) -> io::Result<u8> {
    // Samples are in file order, so the last one sets the width for the whole directory.
    let width = if u32::try_from(last).is_ok() { NARROW_OFFSET } else { WIDE_OFFSET };
    let mut off = [0; 8];
    for _ in 0..n {
        samples.read_exact(&mut off)?;
        out.write_all(&off[..usize::from(width)])?;
    }
    Ok(width)
}

/// The lists stream to the output while their directory, the singletons and the
/// completed key bitmap blocks spill to scratch files.
pub(super) struct PostingWriter {
    lists: BufWriter<File>,
    singles: BufWriter<File>,
    bitmap: BitmapStream<BufWriter<File>>,
    samples: BufWriter<File>,
    last_sample: u64,
    scratch: Vec<u8>,
    length: u64,
    keys: u32,
    n_single: u32,
    width: u8,
    acc: u64,
    held: u8,
}

#[cfg(target_os = "linux")]
fn reserve_importance_rows(file: &File, len: usize) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // Reserve the rows before spending time building the sort runs.
    reserve_with(file, len, |size| unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, size) })
}

#[cfg(target_os = "linux")]
fn reserve_with(file: &File, len: usize, allocate: impl FnOnce(libc::off_t) -> libc::c_int) -> io::Result<()> {
    let size = libc::off_t::try_from(len).map_err(|_| io::Error::other("importance rows too large"))?;
    match allocate(size) {
        0 => Ok(()),
        libc::EOPNOTSUPP | libc::ENOSYS | libc::EINVAL => write_zero_rows(file, len),
        errno => Err(io::Error::from_raw_os_error(errno)),
    }
}

#[cfg(not(target_os = "linux"))]
fn reserve_importance_rows(file: &File, len: usize) -> io::Result<()> {
    write_zero_rows(file, len)
}

fn write_zero_rows(mut file: &File, len: usize) -> io::Result<()> {
    file.rewind()?;
    let zeros = [0; WRITE_BUFFER];
    let mut remaining = len;
    while remaining > 0 {
        let bytes = remaining.min(zeros.len());
        file.write_all(&zeros[..bytes])?;
        remaining -= bytes;
    }
    file.set_len(len as u64)
}

impl PostingWriter {
    pub fn new(post: File, tmp: &Path, entities: u32) -> io::Result<Self> {
        Ok(Self {
            lists: BufWriter::with_capacity(WRITE_BUFFER, post),
            singles: BufWriter::new(tempfile::tempfile_in(tmp)?),
            bitmap: BitmapStream::new(BufWriter::new(tempfile::tempfile_in(tmp)?)),
            samples: BufWriter::new(tempfile::tempfile_in(tmp)?),
            last_sample: 0,
            scratch: Vec::new(),
            length: 0,
            keys: 0,
            n_single: 0,
            width: 1 + varint::width(entities.saturating_sub(1)),
            acc: 0,
            held: 0,
        })
    }

    pub fn add(&mut self, group: &[Posting]) -> io::Result<()> {
        let key = self.keys;
        self.keys = key.checked_add(1).ok_or_else(|| io::Error::other("too many posting keys"))?;
        let single = group.len() == 1 && group[0].class_ord() == 0;
        self.bitmap.push(single)?;
        if single {
            let p = group[0];
            self.acc |= ((u64::from(p.entity) << 1) | u64::from(p.partial)) << self.held;
            self.held += self.width;
            let bytes = usize::from(self.held / 8);
            self.singles.write_all(&self.acc.to_le_bytes()[..bytes])?;
            self.held %= 8;
            self.acc >>= bytes * 8;
            self.n_single += 1;
        } else {
            if (key - self.n_single) as usize % SAMPLE_LISTS == 0 {
                self.last_sample = self.length;
                self.samples.write_all(&self.length.to_le_bytes())?;
            }
            self.scratch.clear();
            let mut previous = None;
            for p in group {
                let field = match previous {
                    None => p.entity,
                    Some(last) => {
                        let delta = p.entity.wrapping_sub(last) as i32;
                        ((delta << 1) ^ (delta >> 31)) as u32
                    }
                };
                let co = p.class_ord();
                varint::put(
                    &mut self.scratch,
                    (u64::from(field) << 2) | (u64::from(co != 0) << 1) | u64::from(p.partial),
                );
                if co != 0 {
                    self.scratch.push(co);
                }
                previous = Some(p.entity);
            }
            let len = self.scratch.len();
            varint::put(&mut self.scratch, len as u64);
            self.lists.write_all(&self.scratch[len..])?;
            self.lists.write_all(&self.scratch[..len])?;
            self.length += self.scratch.len() as u64;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<()> {
        let mut samples = self.samples.into_inner().map_err(|e| e.into_error())?;
        samples.rewind()?;
        let n = ((self.keys - self.n_single) as usize).div_ceil(SAMPLE_LISTS);
        crate::footprint::before_release();
        let sample_width = write_samples(BufReader::new(samples), n, self.last_sample, &mut self.lists)?;
        if self.held > 0 {
            self.singles.write_all(&[self.acc as u8])?;
        }
        let mut singles = self.singles.into_inner().map_err(|e| e.into_error())?;
        singles.rewind()?;
        io::copy(&mut singles, &mut self.lists)?;
        let mut bitmap = self.bitmap.finish()?.into_inner().map_err(|e| e.into_error())?;
        bitmap.rewind()?;
        crate::footprint::before_release();
        io::copy(&mut bitmap, &mut self.lists)?;
        self.lists.write_all(&self.keys.to_le_bytes())?;
        self.lists.write_all(&self.n_single.to_le_bytes())?;
        self.lists.write_all(&[self.width, sample_width])?;
        self.lists.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postings::POI_CODE_BITS;
    use memmap2::Mmap;

    #[test]
    #[should_panic(expected = "two importances for one entity")]
    fn a_second_importance_for_an_entity_is_refused() {
        let dir = crate::fixture::TempDir::new("inconsistent-importance");
        let imp = ImportanceBuilder::create(&dir.0, 3).unwrap();
        let mut rows = ImportanceRows::new(&imp, 2, imp.entities);
        rows.record(2, 26).unwrap();
        rows.record(0, 40).unwrap();
        rows.record(2, 26).unwrap();
        rows.record(1, 40).unwrap();
        rows.record(2, 70).unwrap();
        rows.finish().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn importance_backing_file_reserves_every_row() {
        use std::os::unix::fs::MetadataExt;

        let dir = crate::fixture::TempDir::new("reserved-importance");
        let file = File::create(dir.0.join("rows")).unwrap();
        let len = 128 * 1024;
        reserve_importance_rows(&file, len).unwrap();
        let meta = file.metadata().unwrap();
        assert_eq!(meta.len(), len as u64);
        assert!(meta.blocks() * 512 >= meta.len());
        assert!(std::fs::read(dir.0.join("rows")).unwrap().iter().all(|&b| b == 0));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unsupported_importance_allocation_writes_zero_rows() {
        let dir = crate::fixture::TempDir::new("unsupported-importance-allocation");
        let len = WRITE_BUFFER + IMPORTANCE_ROW_BYTES;
        for errno in [libc::EOPNOTSUPP, libc::ENOSYS, libc::EINVAL] {
            let mut file = tempfile::tempfile_in(&dir.0).unwrap();
            file.write_all(&vec![1; len + IMPORTANCE_ROW_BYTES]).unwrap();
            reserve_with(&file, len, |_| errno).unwrap();
            file.rewind().unwrap();
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes).unwrap();
            assert_eq!(bytes, vec![0; len]);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn other_importance_allocation_errors_are_returned() {
        let dir = crate::fixture::TempDir::new("importance-allocation-errors");
        let file = tempfile::tempfile_in(&dir.0).unwrap();
        for errno in [libc::ENOSPC, libc::EIO] {
            let err = reserve_with(&file, IMPORTANCE_ROW_BYTES, |_| errno).unwrap_err();
            assert_eq!(err.raw_os_error(), Some(errno));
            assert_eq!(file.metadata().unwrap().len(), 0);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_importance_allocation_fallback_write_error_is_returned() {
        let file = File::options().write(true).open("/dev/full").unwrap();
        let err = reserve_with(&file, IMPORTANCE_ROW_BYTES, |_| libc::EOPNOTSUPP).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOSPC));
    }

    #[test]
    #[should_panic(expected = "two importances for one entity")]
    fn inconsistent_importances_in_one_buffer_are_refused() {
        let dir = crate::fixture::TempDir::new("duplicate-importance");
        let imp = ImportanceBuilder::create(&dir.0, 2).unwrap();
        let mut rows = imp.worker(imp.entities);
        rows.record(1, 26).unwrap();
        rows.record(1, 70).unwrap();
        rows.finish().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_full_volume_during_a_positioned_write_is_a_build_error() {
        // /dev/full mimics a write that runs out of space after the reservation succeeded.
        let imp = ImportanceBuilder {
            file: File::options().read(true).write(true).open("/dev/full").unwrap(),
            entities: 1,
        };
        let mut rows = ImportanceRows::new(&imp, 1, imp.entities);
        let err = rows.record(0, 26).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOSPC));
    }

    #[test]
    fn workers_keep_their_sparse_rows_when_buffers_overlap_in_entity_order() {
        let dir = crate::fixture::TempDir::new("disjoint-importance");
        let path = dir.0.join("places.imp");
        let imp = ImportanceBuilder::create(&dir.0, 20).unwrap();
        std::thread::scope(|scope| {
            for pairs in [[(18, 255), (16, 0), (17, 70)], [(3, 26), (1, 80), (4, 72)]] {
                let imp = &imp;
                scope.spawn(move || {
                    let mut rows = ImportanceRows::new(imp, 2, imp.entities);
                    for (id, value) in pairs {
                        rows.record(id, value).unwrap();
                    }
                    rows.finish().unwrap();
                });
            }
        });
        assert_eq!(imp.finish(&path, POI_CODE_BITS).unwrap(), 19);
        let table = crate::postings::Importance::open(std::fs::read(path).unwrap()).unwrap();
        for (id, value) in [(1, 80), (3, 26), (4, 72), (16, 0), (17, 70), (18, 255)] {
            assert_eq!(table.get(id), Some(value));
        }
        for id in [0, 2, 5, 15, 19] {
            assert_eq!(table.get(id), None);
        }
    }

    #[test]
    fn coalesced_writes_keep_gaps_from_earlier_flushes_and_other_workers() {
        let dir = crate::fixture::TempDir::new("importance-gaps");
        let path = dir.0.join("places.imp");
        let imp = ImportanceBuilder::create(&dir.0, 20).unwrap();
        let mut other = imp.worker(10);
        other.record(8, 72).unwrap();
        other.record(11, 70).unwrap();
        other.finish().unwrap();

        let mut rows = ImportanceRows::new(&imp, 2, 10);
        rows.record(2, 26).unwrap();
        rows.record(3, 29).unwrap();
        rows.record(1, 30).unwrap();
        rows.record(4, 33).unwrap();
        rows.record(0, 35).unwrap();
        rows.record(14, 38).unwrap();
        rows.finish().unwrap();

        imp.finish(&path, POI_CODE_BITS).unwrap();
        let table = crate::postings::Importance::open(std::fs::read(path).unwrap()).unwrap();
        for (id, value) in [(0, 35), (1, 30), (2, 26), (3, 29), (4, 33), (8, 72), (11, 70), (14, 38)] {
            assert_eq!(table.get(id), Some(value));
        }
        assert_eq!(table.get(5), None);
        assert_eq!(table.get(12), None);
    }

    #[test]
    fn rebuilding_the_importance_file_clears_untouched_entities() {
        let dir = crate::fixture::TempDir::new("importance-rebuild");
        let path = dir.0.join("poi.imp");
        let scratch = &dir.0;
        let first = ImportanceBuilder::create(scratch, 10).unwrap();
        let mut rows = first.worker(first.entities);
        rows.record(9, 26).unwrap();
        rows.finish().unwrap();
        assert_eq!(first.finish(&path, POI_CODE_BITS).unwrap(), 10);
        let next = ImportanceBuilder::create(scratch, 10).unwrap();
        let mut rows = next.worker(next.entities);
        rows.record(3, 26).unwrap();
        rows.finish().unwrap();
        assert_eq!(next.finish(&path, POI_CODE_BITS).unwrap(), 4);
        let table = crate::postings::Importance::open(std::fs::read(path).unwrap()).unwrap();
        assert_eq!(table.get(9), None);
        assert_eq!(table.get(3), Some(26));
    }

    #[test]
    fn two_posting_writers_share_a_scratch_directory() {
        let dir = crate::fixture::TempDir::new("shared-posting-scratch");
        let scratch = dir.0.join("singles");
        let samples = scratch.with_extension("samples");
        std::fs::write(&scratch, b"another builder's column").unwrap();
        std::fs::write(&samples, b"another builder's directory").unwrap();
        let first = dir.0.join("first.post");
        let second = dir.0.join("second.post");
        let mut a = PostingWriter::new(File::create(&first).unwrap(), &dir.0, 2).unwrap();
        let mut b = PostingWriter::new(File::create(&second).unwrap(), &dir.0, 2).unwrap();
        let post = |entity| Posting { entity, partial: false, class: 0, ord: 0, imp_q: 26 };
        for _ in 0..257 {
            a.add(&[post(0)]).unwrap();
            b.add(&[post(1), post(0)]).unwrap();
        }
        b.finish().unwrap();
        a.finish().unwrap();
        assert_ne!(std::fs::read(first).unwrap(), std::fs::read(second).unwrap());
        assert_eq!(std::fs::read(scratch).unwrap(), b"another builder's column");
        assert_eq!(std::fs::read(samples).unwrap(), b"another builder's directory");
        assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 4);
    }

    #[test]
    fn list_samples_use_four_bytes_until_an_offset_needs_eight() {
        for (last, expected_width) in [(u64::from(u32::MAX), 4), (u64::from(u32::MAX) + 1, 8)] {
            let mut bytes = Vec::new();
            let offsets = [0, 137, last];
            let scratch: Vec<u8> = offsets.iter().flat_map(|off| off.to_le_bytes()).collect();
            let width = write_samples(&scratch[..], offsets.len(), last, &mut bytes).unwrap();
            assert_eq!(width, expected_width);
            assert_eq!(bytes.len(), offsets.len() * usize::from(width));
            for (index, offset) in offsets.into_iter().enumerate() {
                assert_eq!(crate::postings::sample_at(&bytes, index, width), Some(offset));
            }
            assert_eq!(crate::postings::sample_at(&bytes, offsets.len(), width), None);
        }
    }

    #[test]
    fn random_access_to_ranked_lists_across_samples_and_bitmap_blocks() {
        let dir = crate::fixture::TempDir::new("ordinal-lists");
        let path = dir.0.join("places.post");
        let post = |entity, partial, class, ord| Posting { entity, partial, class, ord, imp_q: 70 };
        let mut writer = PostingWriter::new(File::create(&path).unwrap(), &dir.0, 4096).unwrap();
        let ipath = dir.0.join("places.imp");
        let imp = ImportanceBuilder::create(&dir.0, 4096).unwrap();
        let lists: Vec<_> = (0..535)
            .map(|i| match i % 5 {
                0 => vec![post(i, true, 2, 7)],
                1 => vec![post(i, false, 0, 0), post(3000 + i, false, 5, 15), post(0, true, 1, 3)],
                2 => (0..170).map(|j| post(j, false, 0, 0)).collect(),
                _ => vec![post(i, i % 2 == 1, 0, 0)],
            })
            .collect();
        let mut rows = imp.worker(imp.entities);
        for list in &lists {
            for p in list {
                rows.record(p.entity, p.imp_q).unwrap();
            }
            writer.add(list).unwrap();
        }
        writer.finish().unwrap();
        rows.finish().unwrap();
        imp.finish(&ipath, POI_CODE_BITS).unwrap();
        let map = |p| unsafe { Mmap::map(&File::open(p).unwrap()).unwrap() };
        let file = crate::postings::PostingFile::open(map(path)).unwrap();
        let table = crate::postings::Importance::open(map(ipath)).unwrap();
        for (ord, list) in lists.iter().enumerate().rev() {
            assert_eq!(file.list(ord as u64, &table).collect::<Vec<_>>(), *list);
        }
        assert_eq!(file.list(lists.len() as u64, &table).count(), 0);
    }

    #[test]
    fn importance_codes_cover_landmarks_and_optional_importance_inputs() {
        let dir = crate::fixture::TempDir::new("importance-codes");
        let path = dir.0.join("poi.imp");
        for values in [(26..=70).collect::<Vec<_>>(), (0..=255).collect()] {
            let imp = ImportanceBuilder::create(&dir.0, values.len() as u32).unwrap();
            let mut rows = imp.worker(imp.entities);
            for (entity, &v) in values.iter().enumerate() {
                rows.record(entity as u32, v).unwrap();
            }
            rows.finish().unwrap();
            imp.finish(&path, POI_CODE_BITS).unwrap();
            let table = crate::postings::Importance::open(std::fs::read(&path).unwrap()).unwrap();
            for (i, &v) in values.iter().enumerate() {
                assert_eq!(table.get(i as u32), Some(v));
            }
            assert_eq!(table.get(values.len() as u32), None);
        }
    }
}
