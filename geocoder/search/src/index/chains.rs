use super::{invalid, small, BlobTable};
use std::{io, path::Path};
pub struct ChainTable(BlobTable);
impl ChainTable {
    pub(crate) fn open(dir: &Path, entities: u32) -> io::Result<Self> {
        Self::from_file(&dir.join("core.chn"), entities)
    }
    pub(crate) fn from_file(path: &Path, entities: u32) -> io::Result<Self> {
        let table = BlobTable::open(path, 8)?;
        if table.field(table.rows, 0) != Some(entities) {
            return Err(invalid("bad final chain boundary"));
        }
        Ok(Self(table))
    }
    fn after_chain(&self, id: u32) -> Option<usize> {
        let t = &self.0;
        let (mut lo, mut hi) = (0, t.rows);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if t.field(mid, 0)? <= id {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        if id >= t.field(lo, 0)? {
            return None;
        }
        Some(lo)
    }
    pub(crate) fn end_of_chain(&self, id: u32) -> Option<u32> {
        self.0.field(self.after_chain(id)?, 0)
    }
    fn slots(&self, id: u32) -> Option<&[u8]> {
        self.0.slice(self.after_chain(id)?.checked_sub(1)?)
    }
    pub(crate) fn outer_slot(&self, id: u32) -> Option<u32> {
        small(self.slots(id)?, &mut 0)
    }
    pub fn of_entity(&self, id: u32) -> Option<Vec<u32>> {
        let b = self.slots(id)?;
        let mut at = 0;
        let mut slots = Vec::new();
        while at < b.len() {
            slots.push(small(b, &mut at)?);
        }
        Some(slots)
    }
}
