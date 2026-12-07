use crate::postings::{packed_len, NARROW_OFFSET, SAMPLE_LISTS, WIDE_OFFSET};
use crate::varint;
use crate::{bitmap::BitmapBuilder, constants::WRITE_BUFFER, model::Posting};
use std::fs::File;
use std::io::{self, Seek};
use std::io::{BufWriter, Write};
use std::path::Path;

pub(super) struct ImportanceBuilder {
    width: u8,
    entities: u32,
    codes: [u16; 256],
    values: Vec<u8>,
    packed: Vec<u8>,
}

impl ImportanceBuilder {
    pub fn new(entities: usize, used: &[bool; 256], min_width: u8) -> Self {
        // Code zero marks an entity which has not appeared in the merge yet.
        let values: Vec<u8> = (0..=u8::MAX).filter(|&v| used[v as usize]).collect();
        let width = min_width.max(varint::width(values.len() as u32));
        let mut codes = [0; 256];
        for (i, &v) in values.iter().enumerate() {
            codes[v as usize] = (i + 1) as u16;
        }
        Self {
            width,
            entities: entities.try_into().unwrap(),
            values,
            codes,
            packed: vec![0; usize::try_from(packed_len(entities, width) + 1).expect("importance column too large")],
        }
    }

    pub fn record(&mut self, entity: u32, value: u8) {
        let code = self.codes[value as usize];
        let bit = u64::from(entity) * u64::from(self.width);
        let pair = &mut self.packed[(bit / 8) as usize..][..2];
        let bits = u16::from_le_bytes(pair.try_into().unwrap());
        let old = bits >> (bit % 8) & ((1 << self.width) - 1);
        assert!(old == 0 || old == code, "two importances for one entity");
        pair.copy_from_slice(&(bits | (code << (bit % 8))).to_le_bytes());
    }

    pub fn write(self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&self.entities.to_le_bytes())?;
        out.write_all(&[self.width])?;
        out.write_all(&(self.values.len() as u16).to_le_bytes())?;
        out.write_all(&self.values)?;
        out.write_all(&self.packed)
    }
}

fn write_samples(samples: &[u64], out: &mut impl Write) -> io::Result<u8> {
    // Samples are in file order, so the last one sets the width for the whole directory.
    let last = samples.last().copied().unwrap_or(0);
    let width = if u32::try_from(last).is_ok() { NARROW_OFFSET } else { WIDE_OFFSET };
    for off in samples {
        out.write_all(&off.to_le_bytes()[..usize::from(width)])?;
    }
    Ok(width)
}

/// Multi-list bytes stream directly to the output. After their last sample is
/// known we append the packed singletons and bitmap, keeping only the directory
/// and the current list in the merge heap.
pub(super) struct PostingWriter {
    lists: BufWriter<File>,
    singles: BufWriter<File>,
    bitmap: BitmapBuilder,
    samples: Vec<u64>,
    scratch: Vec<u8>,
    length: u64,
    keys: u32,
    n_single: u32,
    width: u8,
    acc: u64,
    held: u8,
}

impl PostingWriter {
    pub fn new(post: File, tmp: &Path, entities: u32) -> io::Result<Self> {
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
        Ok(Self {
            lists: BufWriter::with_capacity(WRITE_BUFFER, post),
            singles: BufWriter::new(file),
            bitmap: BitmapBuilder::new(0),
            samples: Vec::new(),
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
                self.samples.push(self.length);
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
        let sample_width = write_samples(&self.samples, &mut self.lists)?;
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
        let mut imp = ImportanceBuilder::new(3, &palette(&[26, 70]), POI_CODE_BITS);
        imp.record(2, 26);
        imp.record(2, 26);
        imp.record(2, 70);
    }

    fn palette(values: &[u8]) -> [bool; 256] {
        let mut used = [false; 256];
        for &v in values {
            used[v as usize] = true;
        }
        used
    }

    #[test]
    fn an_interrupted_singleton_spill_can_be_built_again() {
        let dir = crate::fixture::TempDir::new("singleton-retry");
        let scratch = dir.0.join("singles");
        std::fs::write(&scratch, b"abandoned column").unwrap();
        let post = File::create(dir.0.join("places.post")).unwrap();
        PostingWriter::new(post, &scratch, 0).unwrap().finish().unwrap();
        assert!(!scratch.exists());
        assert_eq!(std::fs::metadata(dir.0.join("places.post")).unwrap().len(), crate::postings::POST_FOOTER as u64);
    }

    #[test]
    fn list_samples_use_four_bytes_until_an_offset_needs_eight() {
        for (last, expected_width) in [(u64::from(u32::MAX), 4), (u64::from(u32::MAX) + 1, 8)] {
            let mut bytes = Vec::new();
            let offsets = [0, 137, last];
            let width = write_samples(&offsets, &mut bytes).unwrap();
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
        let mut imp = ImportanceBuilder::new(4096, &palette(&[70]), POI_CODE_BITS);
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
        let ipath = dir.0.join("places.imp");
        imp.write(&mut File::create(&ipath).unwrap()).unwrap();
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
        for values in [(26..=70).collect::<Vec<_>>(), (0..=255).collect()] {
            let mut imp = ImportanceBuilder::new(values.len(), &palette(&values), POI_CODE_BITS);
            for (entity, &v) in values.iter().enumerate() {
                imp.record(entity as u32, v);
            }
            let mut bytes = Vec::new();
            imp.write(&mut bytes).unwrap();
            let table = crate::postings::Importance::open(bytes).unwrap();
            for (i, &v) in values.iter().enumerate() {
                assert_eq!(table.get(i as u32), Some(v));
            }
            assert_eq!(table.get(values.len() as u32), None);
        }
    }
}
