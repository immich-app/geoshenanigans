//! The point projection of the full index's category postings.
use super::{entities::BBox, invalid, map, number, BlobTable};
use crate::constants::{CATEGORY_BAND_SCALE, CATEGORY_DIRECTORY, CATEGORY_POINTS, CATEGORY_POINT_BYTES};
use std::{io, path::Path};

pub(crate) fn band(lat: f32) -> i32 {
    (lat * CATEGORY_BAND_SCALE).floor() as i32
}

pub(crate) fn ordered_float(value: f32) -> u32 {
    let bits = value.to_bits();
    let sign = 1 << (u32::BITS - 1);
    if bits & sign == 0 {
        bits ^ sign
    } else {
        !bits
    }
}

pub(crate) fn float_bits(ordered: u32) -> u32 {
    let sign = 1 << (u32::BITS - 1);
    if ordered & sign == 0 {
        !ordered
    } else {
        ordered ^ sign
    }
}

pub(crate) struct CategoryPoints {
    directory: fst::Map<memmap2::Mmap>,
    points: BlobTable,
}

impl CategoryPoints {
    pub fn open(dir: &Path) -> io::Result<Self> {
        let directory = fst::Map::new(map(&dir.join(CATEGORY_DIRECTORY))?).map_err(io::Error::other)?;
        let points = BlobTable::open(&dir.join(CATEGORY_POINTS), size_of::<u32>())?;
        if directory.len() != points.rows {
            return Err(invalid("category point directory size mismatch"));
        }
        Ok(Self { directory, points })
    }

    pub fn has(&self, category: &str) -> bool {
        self.directory.get(category).is_some()
    }

    pub fn visit(&self, category: &str, bounds: BBox, mut visit: impl FnMut(u32, (f64, f64))) {
        let Some(slice) = self.directory.get(category).and_then(|n| self.points.slice(n as usize)) else { return };
        let rows = slice.as_chunks::<CATEGORY_POINT_BYTES>().0;
        let lat = |r: &[u8; CATEGORY_POINT_BYTES]| f32::from_bits(number(r, size_of::<u32>()).unwrap());
        let lon = |r: &[u8; CATEGORY_POINT_BYTES]| f32::from_bits(number(r, 2 * size_of::<u32>()).unwrap());
        // The f32 endpoints include every f64 coordinate that rounds to a point in the box.
        let (south, north) = (bounds.min_lat as f32, bounds.max_lat as f32);
        let (west, east) = (bounds.min_lon as f32, bounds.max_lon as f32);
        let mut rows = &rows[rows.partition_point(|r| band(lat(r)) < band(south))..];
        while let Some(first) = rows.first() {
            let stripe = band(lat(first));
            if stripe > band(north) {
                break;
            }
            let (within, rest) = rows.split_at(rows.partition_point(|r| band(lat(r)) == stripe));
            let within = &within[within.partition_point(|r| lon(r) < west)..];
            for r in within.iter().take_while(|r| lon(r) <= east) {
                if (south..=north).contains(&lat(r)) {
                    visit(number(r, 0).unwrap(), (f64::from(lat(r)), f64::from(lon(r))));
                }
            }
            rows = rest;
        }
    }
}
