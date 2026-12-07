use crate::postings::{NARROW_OFFSET, SAMPLE_LISTS, WIDE_OFFSET};
use crate::varint;
use crate::{bitmap::BitmapBuilder, constants::WRITE_BUFFER, model::Posting};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};

pub(super) struct ImportanceBuilder {
    raw: memmap2::MmapRaw,
    entities: usize,
}

impl ImportanceBuilder {
    pub fn create(tmp: &Path, entities: u32) -> io::Result<Self> {
        let layout = std::alloc::Layout::array::<AtomicU16>(entities as usize).map_err(|_| io::Error::other("importance rows too large"))?;
        let file = scratch_file(tmp)?;
        file.set_len(layout.size().max(size_of::<AtomicU16>()) as u64)?;
        Ok(Self { raw: memmap2::MmapRaw::map_raw(&file)?, entities: entities as usize })
    }

    fn rows(&self) -> &[AtomicU16] {
        // The unlinked scratch file is zero-filled, page-aligned and accessed only as atomic rows.
        unsafe { std::slice::from_raw_parts(self.raw.as_mut_ptr().cast::<AtomicU16>(), self.entities) }
    }

    pub fn record(&self, entity: u32, value: u8) {
        let code = u16::from(value) + 1;
        let old = self.rows()[entity as usize].swap(code, Ordering::Relaxed);
        assert!(old == 0 || old == code, "two importances for one entity");
    }

    pub fn finish(self, path: &Path, min_width: u8) -> io::Result<u32> {
        let rows = self.rows();
        let mut used = [false; 256];
        let mut end = 0;
        for (i, row) in rows.iter().enumerate() {
            let v = row.load(Ordering::Relaxed);
            if v != 0 {
                used[usize::from(v - 1)] = true;
                end = i + 1;
            }
        }
        let values: Vec<u8> = (0..=u8::MAX).filter(|&v| used[v as usize]).collect();
        let width = min_width.max(varint::width(values.len() as u32));
        let mut codes = [0; 257];
        for (i, &v) in values.iter().enumerate() {
            codes[usize::from(v) + 1] = (i + 1) as u16;
        }
        let mut out = BufWriter::new(File::create(path)?);
        out.write_all(&(end as u32).to_le_bytes())?;
        out.write_all(&[width])?;
        out.write_all(&(values.len() as u16).to_le_bytes())?;
        out.write_all(&values)?;
        let (mut acc, mut held) = (0u16, 0);
        for row in &rows[..end] {
            acc |= codes[usize::from(row.load(Ordering::Relaxed))] << held;
            held += width;
            while held >= 8 {
                out.write_all(&[acc as u8])?;
                acc >>= 8;
                held -= 8;
            }
        }
        if held != 0 {
            out.write_all(&[acc as u8])?;
        }
        out.write_all(&[0])?;
        out.flush()?;
        Ok(end as u32)
    }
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

/// The lists stream to the output. Spilling the offset and singleton columns leaves only
/// the current list and the key bitmap in the merge heap.
pub(super) struct PostingWriter {
    lists: BufWriter<File>,
    singles: BufWriter<File>,
    bitmap: BitmapBuilder,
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

fn scratch_file(tmp: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(true).create_new(true);
    let file = match options.open(tmp) {
        // A process killed between open and unlink can leave the reserved name behind.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            std::fs::remove_file(tmp)?;
            options.open(tmp)?
        }
        result => result?,
    };
    // The column lives only until it is appended to the post file.
    std::fs::remove_file(tmp)?;
    Ok(file)
}

impl PostingWriter {
    pub fn new(post: File, tmp: &Path, entities: u32) -> io::Result<Self> {
        Ok(Self {
            lists: BufWriter::with_capacity(WRITE_BUFFER, post),
            singles: BufWriter::new(scratch_file(tmp)?),
            bitmap: BitmapBuilder::new(0),
            samples: BufWriter::new(scratch_file(&tmp.with_extension("samples"))?),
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
        self.bitmap.push(single);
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
        let sample_width = write_samples(BufReader::new(samples), n, self.last_sample, &mut self.lists)?;
        if self.held > 0 {
            self.singles.write_all(&[self.acc as u8])?;
        }
        let mut singles = self.singles.into_inner().map_err(|e| e.into_error())?;
        singles.rewind()?;
        io::copy(&mut singles, &mut self.lists)?;
        self.bitmap.write(&mut self.lists)?;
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
        let imp = ImportanceBuilder::create(&dir.0.join("rows"), 3).unwrap();
        imp.record(2, 26);
        imp.record(2, 26);
        imp.record(2, 70);
    }

    #[test]
    fn rebuilding_the_importance_file_clears_untouched_entities() {
        let dir = crate::fixture::TempDir::new("importance-rebuild");
        let path = dir.0.join("poi.imp");
        let scratch = dir.0.join("rows");
        let first = ImportanceBuilder::create(&scratch, 10).unwrap();
        first.record(9, 26);
        assert_eq!(first.finish(&path, POI_CODE_BITS).unwrap(), 10);
        let next = ImportanceBuilder::create(&scratch, 10).unwrap();
        next.record(3, 26);
        assert_eq!(next.finish(&path, POI_CODE_BITS).unwrap(), 4);
        let table = crate::postings::Importance::open(std::fs::read(path).unwrap()).unwrap();
        assert_eq!(table.get(9), None);
        assert_eq!(table.get(3), Some(26));
    }

    #[test]
    fn an_interrupted_singleton_spill_can_be_built_again() {
        let dir = crate::fixture::TempDir::new("singleton-retry");
        let scratch = dir.0.join("singles");
        std::fs::write(&scratch, b"abandoned column").unwrap();
        std::fs::write(scratch.with_extension("samples"), b"abandoned directory").unwrap();
        let post = File::create(dir.0.join("places.post")).unwrap();
        PostingWriter::new(post, &scratch, 0).unwrap().finish().unwrap();
        assert!(!scratch.exists());
        assert!(!scratch.with_extension("samples").exists());
        assert_eq!(std::fs::metadata(dir.0.join("places.post")).unwrap().len(), crate::postings::POST_FOOTER as u64);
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
        let mut writer = PostingWriter::new(File::create(&path).unwrap(), &dir.0.join("singles"), 4096).unwrap();
        let ipath = dir.0.join("places.imp");
        let imp = ImportanceBuilder::create(&dir.0.join("rows"), 4096).unwrap();
        let lists: Vec<_> = (0..535)
            .map(|i| match i % 5 {
                0 => vec![post(i, true, 2, 7)],
                1 => vec![post(i, false, 0, 0), post(3000 + i, false, 5, 15), post(0, true, 1, 3)],
                2 => (0..170).map(|j| post(j, false, 0, 0)).collect(),
                _ => vec![post(i, i % 2 == 1, 0, 0)],
            })
            .collect();
        for list in &lists {
            for p in list {
                imp.record(p.entity, p.imp_q);
            }
            writer.add(list).unwrap();
        }
        writer.finish().unwrap();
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
            let imp = ImportanceBuilder::create(&dir.0.join("rows"), values.len() as u32).unwrap();
            for (entity, &v) in values.iter().enumerate() {
                imp.record(entity as u32, v);
            }
            imp.finish(&path, POI_CODE_BITS).unwrap();
            let table = crate::postings::Importance::open(std::fs::read(&path).unwrap()).unwrap();
            for (i, &v) in values.iter().enumerate() {
                assert_eq!(table.get(i as u32), Some(v));
            }
            assert_eq!(table.get(values.len() as u32), None);
        }
    }
}
