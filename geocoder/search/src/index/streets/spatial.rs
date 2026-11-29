//! Bounds over consecutive entity ids let fuzzy place nodes participate in posting intersections.
use super::*;
use crate::constants::{SPATIAL_BLOCK_FANOUT, SPATIAL_BLOCK_ROWS};
use std::{io::Write, ops::Range};

type Bounds = [f64; 4];
const EMPTY: Bounds = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
fn extend(b: &mut Bounds, v: Bounds) {
    b[0] = b[0].min(v[0]);
    b[1] = b[1].min(v[1]);
    b[2] = b[2].max(v[2]);
    b[3] = b[3].max(v[3]);
}
pub(crate) struct BlockBounds {
    bounds: Vec<Bounds>,
    max: Vec<u32>,
}
impl BlockBounds {
    pub(crate) fn new(count: u32) -> Self {
        let blocks = count.div_ceil(SPATIAL_BLOCK_ROWS) as usize;
        Self { bounds: vec![EMPTY; blocks], max: vec![0; blocks] }
    }
    pub(crate) fn add(&mut self, id: u32, bounds: Bounds) {
        extend(&mut self.bounds[(id / SPATIAL_BLOCK_ROWS) as usize], bounds);
    }
    pub(crate) fn add_ranked(&mut self, id: u32, b: Bounds, units: u32) {
        self.add(id, b);
        let max = &mut self.max[(id / SPATIAL_BLOCK_ROWS) as usize];
        *max = (*max).max(units);
    }
    pub(crate) fn write(self, path: &Path) -> io::Result<()> {
        let mut output = std::io::BufWriter::new(std::fs::File::create(path)?);
        for value in self.max {
            output.write_all(&value.to_le_bytes())?;
        }
        let mut level = self.bounds;
        while !level.is_empty() {
            for b in &level {
                for c in b {
                    output.write_all(&c.to_le_bytes())?;
                }
            }
            if level.len() == 1 {
                break;
            }
            level = level
                .chunks(SPATIAL_BLOCK_FANOUT)
                .map(|children| {
                    let mut b = EMPTY;
                    for &child in children {
                        extend(&mut b, child);
                    }
                    b
                })
                .collect();
        }
        output.flush()
    }
}
pub(crate) struct SpatialBlocks {
    bytes: memmap2::Mmap,
    levels: Vec<Range<usize>>,
    count: u32,
}
impl SpatialBlocks {
    pub(crate) fn open(path: &Path, count: u32) -> io::Result<Self> {
        let bytes = map(path)?;
        let mut levels = Vec::new();
        let mut rows = count.div_ceil(SPATIAL_BLOCK_ROWS) as usize;
        let mut start = 0;
        while rows > 0 {
            levels.push(start..start + rows);
            start += rows;
            if rows == 1 {
                break;
            }
            rows = rows.div_ceil(SPATIAL_BLOCK_FANOUT);
        }
        if bytes.len() != start * size_of::<Bounds>() + count.div_ceil(SPATIAL_BLOCK_ROWS) as usize * size_of::<u32>() {
            return Err(invalid("wrong spatial block count"));
        }
        Ok(Self { bytes, levels, count })
    }
    pub(crate) fn upper(&self, id: u32) -> (BBox, u32) {
        let leaf = (id / SPATIAL_BLOCK_ROWS) as usize;
        (from_bounds(self.bounds(leaf)), number(&self.bytes, leaf * size_of::<u32>()).unwrap())
    }
    fn bounds(&self, row: usize) -> Bounds {
        let start = self.levels[0].len() * size_of::<u32>() + row * size_of::<Bounds>();
        std::array::from_fn(|i| {
            let off = start + i * size_of::<f64>();
            f64::from_le_bytes(self.bytes[off..off + size_of::<f64>()].try_into().unwrap())
        })
    }
    /// Whether this block can match and the first id that needs another test.
    /// A rejected ancestor proves the same for every leaf below it.
    pub(crate) fn range_at(&self, id: u32, accept: impl Fn(BBox) -> bool) -> Option<(bool, u32)> {
        if id >= self.count {
            return None;
        }
        let mut row = (id / SPATIAL_BLOCK_ROWS) as usize;
        let mut span = u64::from(SPATIAL_BLOCK_ROWS);
        let mut rejected_end = None;
        for level in &self.levels {
            let end = ((row as u64 + 1) * span).min(u64::from(self.count)) as u32;
            let b = self.bounds(level.start + row);
            if b[0] <= b[2] && accept(from_bounds(b)) {
                return Some(rejected_end.map_or((true, end), |end| (false, end)));
            }
            rejected_end = Some(end);
            row /= SPATIAL_BLOCK_FANOUT;
            span *= SPATIAL_BLOCK_FANOUT as u64;
        }
        Some((false, self.count))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_spatial_walk_preserves_boundary_points_and_skips_distant_blocks() {
        use crate::{constants::SPATIAL_BLOCK_ROWS, fixture::TempDir};
        let tmp = TempDir::new("fuzzy-blocks");
        let path = tmp.0.join("blocks");
        let count = SPATIAL_BLOCK_ROWS * 40 + 1;
        let mut blocks = BlockBounds::new(count);
        for i in 0..count {
            let x = f64::from(i);
            blocks.add(i, [x, x, x, x]);
        }
        blocks.add_ranked(count - 1, [1., 1., 1., 1.], 123);
        blocks.write(&path).unwrap();
        let index = SpatialBlocks::open(&path, count).unwrap();
        assert_eq!(index.upper(count - 1).1, 123);
        let mut start = 0;
        let mut accepted = Vec::new();
        while let Some((matches, end)) = index.range_at(start, |b| b.min_lon <= 1. && b.max_lon >= 1.) {
            if matches {
                accepted.push(start..end);
            }
            start = end;
        }
        assert_eq!(accepted, [0..SPATIAL_BLOCK_ROWS, count - 1..count]);
        assert!(SpatialBlocks::open(&path, count * 2).is_err());
    }

    #[test]
    fn a_spatial_seek_tests_only_the_blocks_containing_its_posting() {
        use crate::fixture::TempDir;
        use std::cell::Cell;
        let tmp = TempDir::new("seek-spatial-block");
        let path = tmp.0.join("blocks");
        let count = SPATIAL_BLOCK_ROWS * 512 + 1;
        let mut blocks = BlockBounds::new(count);
        for id in (0..count).step_by(SPATIAL_BLOCK_ROWS as usize) {
            let x = f64::from(id);
            blocks.add(id, [x, x, x, x]);
        }
        blocks.write(&path).unwrap();
        let index = SpatialBlocks::open(&path, count).unwrap();
        let reads = Cell::new(0);
        let accept = |b: BBox| {
            reads.set(reads.get() + 1);
            b.min_lon <= 24000.
        };
        for (id, matches) in [(0, true), (20000, true), (count - 1, false)] {
            reads.set(0);
            let (found, end) = index.range_at(id, accept).unwrap();
            assert_eq!(found, matches);
            assert!(end > id && end <= count);
            assert!(reads.get() <= index.levels.len(), "{} block tests", reads.get());
        }
        assert_eq!(index.range_at(count, accept), None);
    }
}
