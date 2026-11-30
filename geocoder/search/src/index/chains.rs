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
            if boundary(t, mid)? <= id {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        if id >= boundary(t, lo)? {
            return None;
        }
        Some(lo)
    }
    /// Chain ends for ids that only move forward, as a posting walk visits them.
    pub(crate) fn ends(&self) -> ChainEnds<'_> {
        ChainEnds { table: &self.0, last: None }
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

#[cfg(test)]
thread_local! { pub(crate) static CHAIN_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// The first id of each chain, and the entity count after the last one.
fn boundary(t: &BlobTable, row: usize) -> Option<u32> {
    #[cfg(test)]
    CHAIN_PROBES.with(|n| n.set(n.get() + 1));
    t.field(row, 0)
}

pub(crate) struct ChainEnds<'a> {
    table: &'a BlobTable,
    /// The row after the last id's chain, that id and its chain's end.
    last: Option<(usize, u32, u32)>,
}
impl ChainEnds<'_> {
    pub(crate) fn end_of_chain(&mut self, id: u32) -> Option<u32> {
        let t = self.table;
        let mut lo = match self.last {
            Some((_, last, end)) if (last..end).contains(&id) => return Some(end),
            Some((row, _, end)) if id >= end => row + 1,
            _ => 0,
        };
        // Gallop forward from the last chain, then bisect the bracket it found.
        let (mut hi, mut step) = (lo, 1);
        while hi < t.rows && boundary(t, hi)? <= id {
            lo = hi + 1;
            hi = (lo + step).min(t.rows);
            step *= 2;
        }
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if boundary(t, mid)? <= id {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        let end = boundary(t, lo)?;
        if id >= end {
            return None;
        }
        self.last = Some((lo, id, end));
        Some(end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn forward_chain_ends_match_the_bisected_ends_in_any_order() {
        let tmp = crate::fixture::TempDir::new("chain-ends");
        let path = tmp.0.join("chains");
        let starts = [0u32, 3, 4, 9, 17, 18, 40];
        let entities = 41;
        // Each row is a chain's first id and its empty slot list's blob offset.
        let mut bytes = (starts.len() as u32).to_le_bytes().to_vec();
        for &first in starts.iter().chain(&[entities]) {
            bytes.extend_from_slice(&first.to_le_bytes());
            bytes.extend_from_slice(&0u32.to_le_bytes());
        }
        std::fs::write(&path, &bytes).unwrap();
        let table = ChainTable::from_file(&path, entities).unwrap();
        let bisected = |id| table.0.field(table.after_chain(id)?, 0);
        let mut forward = table.ends();
        for id in (0..=entities + 1).chain([5, 2, 39, 0, 41, 18, 17, 40]) {
            assert_eq!(forward.end_of_chain(id), bisected(id), "id {id}");
        }
    }
}
