//! Conservative bounds for a short run of consecutive device entity IDs.
use super::{entities::BBox, invalid, map};
use crate::constants::{POINT_BLOCK_ROWS, POINT_BOUNDS_FILE, POINT_GRID_SCALE};
use memmap2::Mmap;
use std::{io, path::Path};

pub(crate) fn grid_point(lat: f64, lon: f64) -> u32 {
    let lat = (lat * POINT_GRID_SCALE).floor() as i16;
    let lon = (lon * POINT_GRID_SCALE).floor() as i16;
    u32::from(lat as u16) << u16::BITS | u32::from(lon as u16)
}

pub(crate) fn coordinates(point: u32) -> [i16; 2] {
    [(point >> u16::BITS) as i16, point as i16]
}

pub(crate) struct PointBounds(Mmap);

impl PointBounds {
    pub(crate) fn open(dir: &Path, n: u32) -> io::Result<Self> {
        let map = map(&dir.join(POINT_BOUNDS_FILE))?;
        if super::number(&map, 0) != Some(n)
            || map.len() != size_of::<u32>() + n.div_ceil(POINT_BLOCK_ROWS) as usize * size_of::<[i16; 4]>()
        {
            return Err(invalid("invalid point bounds"));
        }
        Ok(Self(map))
    }

    pub(crate) fn get(&self, block: u32) -> Option<BBox> {
        let offset = size_of::<u32>() + usize::try_from(block).ok()?.checked_mul(size_of::<[i16; 4]>())?;
        let bytes = self.0.get(offset..)?.first_chunk::<{ size_of::<[i16; 4]>() }>()?;
        let words: &[[u8; 2]; 4] = bytes.as_chunks::<2>().0.try_into().ok()?;
        let [south, west, north, east] = words.map(|c| f64::from(i16::from_le_bytes(c)));
        (south <= north && west <= east).then_some(BBox {
            min_lat: south / POINT_GRID_SCALE,
            min_lon: west / POINT_GRID_SCALE,
            max_lat: (north + 1.) / POINT_GRID_SCALE,
            max_lon: (east + 1.) / POINT_GRID_SCALE,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn negative_coordinates_round_outward_and_damaged_bounds_cannot_exclude_points() {
        let tmp = crate::fixture::TempDir::new("point-bounds");
        let file = tmp.0.join(POINT_BOUNDS_FILE);
        let [lat, lon] = coordinates(grid_point(-0.001, -179.999));
        let write = |rows: u32, coords: &[i16]| {
            let mut bytes = rows.to_le_bytes().to_vec();
            bytes.extend(coords.iter().flat_map(|c| c.to_le_bytes()));
            std::fs::write(&file, bytes).unwrap();
        };
        write(1, &[lat, lon, lat, lon]);
        let table = PointBounds::open(&tmp.0, 1).unwrap();
        let b = table.get(0).unwrap();
        assert!(b.min_lat <= -0.001 && b.max_lat >= -0.001);
        assert!(b.min_lon <= -179.999 && b.max_lon >= -179.999);
        assert!(table.get(1).is_none());
        drop(table);
        write(1, &[1, 0, 0, 0]);
        assert!(PointBounds::open(&tmp.0, 1).unwrap().get(0).is_none());
        assert!(PointBounds::open(&tmp.0, 2).is_err());
        write(1, &[0]);
        assert!(PointBounds::open(&tmp.0, 1).is_err());
        write(0, &[]);
        assert!(PointBounds::open(&tmp.0, 0).unwrap().get(0).is_none());
    }
}
