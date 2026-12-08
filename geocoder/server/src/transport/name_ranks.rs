//! Each leading-byte range is sorted separately. Its names arrive in first-use
//! order, so the range number alone is enough to undo the partition afterwards.
use super::container::{invalid, ScratchPath, ScratchTable};
use super::name_sort::Sort;
use crate::{strings, NO_DATA};
use std::io::{self, Read, Write};
use std::path::Path;

const PREFIX_BITS: u32 = 7;
const PARTITIONS: usize = 1 << PREFIX_BITS;
const PARTITION_BUFFER: usize = 1024;
const COPY_RECORDS: usize = 8192;
const LOCAL_RANKS: u32 = 32 << 10;
const PAGE_RANKS: u32 = 64 << 10;
const PAGE_FANOUT: u32 = 64;

struct Partition<T> {
    file: T,
    count: u32,
    used: u32,
    bytes: u64,
}

impl Partition<ScratchTable> {
    fn new(dir: &Path) -> io::Result<Self> {
        Ok(Self {
            file: ScratchTable::with_capacity(dir, "places.name-partition", PARTITION_BUFFER)?,
            count: 0,
            used: 0,
            bytes: 0,
        })
    }

    fn close(self) -> io::Result<Partition<ScratchPath>> {
        Ok(Partition { file: self.file.seal()?, count: self.count, used: self.used, bytes: self.bytes })
    }
}

impl Partition<ScratchPath> {
    fn sorted<'a>(self, dir: &'a Path) -> io::Result<Sort<'a>> {
        let mut by_name = Sort::new(dir, self.bytes, self.count);
        let mut reader = self.file.reader()?;
        let mut name = Vec::new();
        for i in 0..self.count {
            let mut len = [0; 2];
            reader.read_exact(&mut len)?;
            let len = u16::from_le_bytes(len) as usize;
            if name.capacity() < len {
                drop(name);
                name = Vec::with_capacity(len);
            }
            name.resize(len, 0);
            reader.read_exact(&mut name)?;
            by_name.add(&name, if i < self.used { i } else { NO_DATA })?;
        }
        Ok(by_name)
    }
}

pub(super) struct Names<'a> {
    dir: &'a Path,
    partitions: Vec<Option<Partition<ScratchTable>>>,
    order: ScratchTable,
}

impl<'a> Names<'a> {
    pub fn new(dir: &'a Path) -> io::Result<Self> {
        Ok(Self {
            dir,
            partitions: (0..PARTITIONS).map(|_| None).collect(),
            order: ScratchTable::create(dir, "places.name-order")?,
        })
    }

    pub fn add(&mut self, name: &[u8], used: bool) -> io::Result<()> {
        let prefix = name.first().copied().unwrap_or(0) >> (u8::BITS - PREFIX_BITS);
        let slot = &mut self.partitions[prefix as usize];
        let part = match slot {
            Some(part) => part,
            None => slot.insert(Partition::new(self.dir)?),
        };
        part.file.put(&(name.len() as u16).to_le_bytes())?;
        part.file.put(name)?;
        part.count = part.count.checked_add(1).ok_or_else(|| invalid("too many place names"))?;
        part.bytes += 2 + name.len() as u64;
        if used {
            part.used += 1;
            self.order.put(&[prefix])?;
        }
        Ok(())
    }

    pub fn ranks(self, used: u32, core: &mut impl Write) -> io::Result<ScratchTable> {
        let parts =
            self.partitions.into_iter().map(|p| p.map(Partition::close).transpose()).collect::<io::Result<Vec<_>>>()?;
        let order = self.order.seal()?;
        let mut buckets = ScratchTable::create(self.dir, "strings.buckets")?;
        let mut local = ScratchTable::create(self.dir, "places.local-ranks")?;
        let mut fcc = strings::Encoder::default();
        let mut starts = [None; PARTITIONS];
        let mut offset = 0u64;
        let mut rank = 0u32;
        for (prefix, part) in parts.into_iter().enumerate() {
            let Some(part) = part else { continue };
            if part.used != 0 {
                starts[prefix] = Some(offset);
            }
            offset += u64::from(part.used) * 4;
            let used = part.used;
            let by_name = part.sorted(self.dir)?;
            let mut pages = if used > LOCAL_RANKS { Some(RankPages::new(self.dir, used)?) } else { None };
            let mut ranks = Vec::new();
            by_name.sorted(|name, index| {
                if fcc.previous() == Some(name) {
                    return Err(invalid("duplicate place name"));
                }
                fcc.add(name, core, &mut buckets)?;
                if index != NO_DATA {
                    if let Some(pages) = &mut pages {
                        pages.add(index, rank)?;
                    } else {
                        // A multi-run sort releases its input arena before this allocation.
                        if ranks.is_empty() {
                            ranks.resize(used as usize, [0; 4]);
                        }
                        ranks[index as usize] = rank.to_le_bytes();
                    }
                }
                rank = rank.checked_add(1).ok_or_else(|| invalid("too many place names"))?;
                Ok(())
            })?;
            if let Some(pages) = pages {
                pages.write(self.dir, &mut local)?;
            } else {
                local.put(ranks.as_flattened())?;
            }
        }
        fcc.finish(&mut buckets)?;
        io::copy(&mut buckets.cursor(0)?, core)?;
        drop(buckets);

        let mut readers = starts
            .into_iter()
            .map(|start| start.map(|p| local.buffered_cursor(p, PARTITION_BUFFER)).transpose())
            .collect::<io::Result<Vec<_>>>()?;
        let mut order = order.reader()?;
        let mut out = ScratchTable::create(self.dir, "places.ranks")?;
        let mut prefixes = [0; COPY_RECORDS];
        let mut ranks = [[0; 4]; COPY_RECORDS];
        for start in (0..used as usize).step_by(COPY_RECORDS) {
            let n = COPY_RECORDS.min(used as usize - start);
            order.read_exact(&mut prefixes[..n])?;
            for (&p, rank) in prefixes[..n].iter().zip(&mut ranks[..n]) {
                readers[p as usize].as_mut().ok_or_else(|| invalid("missing name rank partition"))?.read_exact(rank)?;
            }
            out.put(ranks[..n].as_flattened())?;
        }
        Ok(out)
    }
}

/// Local indices are dense. Range-partition large maps until each page can be
/// ordered by indexing one bounded array, without random writes to disk.
struct RankPages {
    len: u32,
    width: u32,
    bins: Vec<ScratchTable>,
}

impl RankPages {
    fn new(dir: &Path, len: u32) -> io::Result<Self> {
        let mut width = PAGE_RANKS;
        while len.div_ceil(width) > PAGE_FANOUT {
            width *= PAGE_FANOUT;
        }
        let bins = (0..len.div_ceil(width))
            .map(|_| ScratchTable::with_capacity(dir, "places.rank-page", PARTITION_BUFFER))
            .collect::<io::Result<_>>()?;
        Ok(Self { len, width, bins })
    }

    fn add(&mut self, index: u32, rank: u32) -> io::Result<()> {
        let bin = &mut self.bins[(index / self.width) as usize];
        bin.put(&(index % self.width).to_le_bytes())?;
        bin.put(&rank.to_le_bytes())
    }

    fn write(self, dir: &Path, out: &mut ScratchTable) -> io::Result<()> {
        for (i, mut bin) in self.bins.into_iter().enumerate() {
            let len = self.width.min(self.len - i as u32 * self.width);
            let mut reader = bin.cursor(0)?;
            let mut pair = [0; 8];
            let mut next = || -> io::Result<(u32, [u8; 4])> {
                reader.read_exact(&mut pair)?;
                Ok((u32::from_le_bytes(pair[..4].try_into().unwrap()), pair[4..].try_into().unwrap()))
            };
            if len <= PAGE_RANKS {
                let mut page = vec![[0; 4]; len as usize];
                for _ in 0..len {
                    let (idx, rank) = next()?;
                    page[idx as usize] = rank;
                }
                out.put(page.as_flattened())?;
            } else {
                let mut child = Self::new(dir, len)?;
                for _ in 0..len {
                    let (idx, rank) = next()?;
                    child.add(idx, u32::from_le_bytes(rank))?;
                }
                child.write(dir, out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scratch_dir::ScratchDir;
    use crate::test_heap as heap;
    use crate::transport::DECODE_OVERHEAD;

    #[test]
    fn large_dense_rank_maps_are_written_in_index_order() {
        let scratch = ScratchDir::new();
        let count = PAGE_RANKS * PAGE_FANOUT + 3;
        let held = heap::held();
        heap::reset_peak();
        let mut pages = RankPages::new(scratch.path(), count).unwrap();
        for index in (0..count).rev() {
            pages.add(index, count - index).unwrap();
        }
        let mut out = ScratchTable::create(scratch.path(), "rank-test").unwrap();
        pages.write(scratch.path(), &mut out).unwrap();
        let mut reader = out.cursor(0).unwrap();
        let mut rank = [0; 4];
        for index in 0..count {
            reader.read_exact(&mut rank).unwrap();
            assert_eq!(u32::from_le_bytes(rank), count - index);
        }
        assert_eq!(reader.read(&mut rank).unwrap(), 0);
        let peak = heap::peak_since(held);
        assert!(peak <= DECODE_OVERHEAD as i64, "{peak} bytes of rank sort heap");
    }
}
