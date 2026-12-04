//! The point projection of the full index's category postings.
use super::{entities::BBox, invalid, map, number, BlobTable};
use crate::constants::{
    CATEGORY_BAND_SCALE, CATEGORY_BLOCK_ROWS, CATEGORY_DIRECTORY, CATEGORY_DIRECTORY_ROW, CATEGORY_POINTS, COORDINATE_SIGN_BIT,
};
use crate::varint;
use std::{io, path::Path};

pub(crate) fn band(lat: f32) -> i32 {
    (lat * CATEGORY_BAND_SCALE).floor() as i32
}

pub(crate) fn ordered_float(value: f32) -> u32 {
    let bits = value.to_bits();
    if bits & COORDINATE_SIGN_BIT == 0 {
        bits ^ COORDINATE_SIGN_BIT
    } else {
        !bits
    }
}

pub(crate) fn float_bits(ordered: u32) -> u32 {
    if ordered & COORDINATE_SIGN_BIT == 0 {
        !ordered
    } else {
        ordered ^ COORDINATE_SIGN_BIT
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

    pub fn visit(&self, category: &str, bounds: BBox, visit: impl FnMut(u32, (f64, f64))) {
        if let Some(slice) = self.directory.get(category).and_then(|n| self.points.slice(n as usize)) {
            visit_points(slice, bounds, visit);
        }
    }
}

/// A category's points, sorted by latitude band, then longitude, latitude and id: their count,
/// a directory of blocks when there is more than one, then each point's ordered longitude and
/// latitude as differences from the point before it in its block, and its id.
#[derive(Default)]
pub(crate) struct PointWriter {
    directory: Vec<u8>,
    data: Vec<u8>,
    rows: usize,
    previous: [u32; 2],
}

impl PointWriter {
    /// The next point, by its ordered_float coordinates.
    pub fn push(&mut self, lon: u32, lat: u32, id: u32) {
        if self.rows.is_multiple_of(CATEGORY_BLOCK_ROWS) {
            for v in [lon, lat, self.data.len() as u32] {
                self.directory.extend(v.to_le_bytes());
            }
            self.previous = [0; 2];
        }
        for (v, previous) in [lon, lat].into_iter().zip(&mut self.previous) {
            varint::put(&mut self.data, varint::signed(i64::from(v) - i64::from(*previous)));
            *previous = v;
        }
        varint::put(&mut self.data, id.into());
        self.rows += 1;
    }

    /// The category's slice, ready for the next category.
    pub fn take(&mut self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.data.len() + self.directory.len() + 4);
        varint::put(&mut out, self.rows as u64);
        if self.rows > CATEGORY_BLOCK_ROWS {
            out.extend(&self.directory);
        }
        out.extend(&self.data);
        *self = Self::default();
        out
    }
}

#[derive(Clone, Copy)]
struct Point {
    id: u32,
    lat: f32,
    lon: f32,
}

/// The points of a slice in order, from any block on.
struct Points<'a> {
    directory: &'a [u8],
    data: &'a [u8],
    rows: usize,
    row: usize,
    at: usize,
    previous: [u32; 2],
    current: Option<Point>,
}

impl<'a> Points<'a> {
    fn new(slice: &'a [u8]) -> Option<Self> {
        let mut at = 0;
        let rows = usize::try_from(varint::try_get(slice, &mut at)?).ok()?;
        let blocks = rows.div_ceil(CATEGORY_BLOCK_ROWS);
        let width = if blocks > 1 { blocks.checked_mul(CATEGORY_DIRECTORY_ROW)? } else { 0 };
        let (directory, data) = slice.get(at..)?.split_at_checked(width)?;
        let mut points = Self { directory, data, rows, row: 0, at: 0, previous: [0; 2], current: None };
        points.advance();
        Some(points)
    }
    fn blocks(&self) -> usize {
        self.directory.len() / CATEGORY_DIRECTORY_ROW
    }
    /// The first point of a block, from the directory.
    fn first(&self, block: usize) -> Option<(f32, f32)> {
        let at = block * CATEGORY_DIRECTORY_ROW;
        Some((
            f32::from_bits(float_bits(number(self.directory, at + size_of::<u32>())?)),
            f32::from_bits(float_bits(number(self.directory, at)?)),
        ))
    }
    fn advance(&mut self) {
        self.current = self.decode();
    }
    fn decode(&mut self) -> Option<Point> {
        if self.row >= self.rows {
            return None;
        }
        if self.row.is_multiple_of(CATEGORY_BLOCK_ROWS) {
            self.previous = [0; 2];
        }
        let mut ordered = [0u32; 2];
        for (v, previous) in ordered.iter_mut().zip(&mut self.previous) {
            let delta = varint::from_signed(varint::try_get(self.data, &mut self.at)?)?;
            *v = u32::try_from(i64::from(*previous).checked_add(delta)?).ok()?;
            *previous = *v;
        }
        let id = u32::try_from(varint::try_get(self.data, &mut self.at)?).ok()?;
        self.row += 1;
        let [lon, lat] = ordered.map(|v| f32::from_bits(float_bits(v)));
        Some(Point { id, lat, lon })
    }
    /// Moves to the first point at or after the current one for which `before` (true for a
    /// prefix of the points, as the order makes it) fails.
    fn skip_while(&mut self, before: impl Fn(f32, f32) -> bool) {
        let block = self.row.saturating_sub(1) / CATEGORY_BLOCK_ROWS;
        let (mut lo, mut hi) = (block + 1, self.blocks());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.first(mid).is_some_and(|(lat, lon)| before(lat, lon)) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo > block + 1 {
            let Some(at) = number(self.directory, (lo - 1) * CATEGORY_DIRECTORY_ROW + 2 * size_of::<u32>()) else {
                self.current = None;
                return;
            };
            (self.row, self.at) = ((lo - 1) * CATEGORY_BLOCK_ROWS, at as usize);
            self.advance();
        }
        while self.current.is_some_and(|p| before(p.lat, p.lon)) {
            self.advance();
        }
    }
}

/// Visits the points of a category's slice inside `bounds`, a band at a time from the south,
/// each band from the west.
pub(crate) fn visit_points(slice: &[u8], bounds: BBox, mut visit: impl FnMut(u32, (f64, f64))) {
    let Some(mut points) = Points::new(slice) else { return };
    // The f32 endpoints include every f64 coordinate that rounds to a point in the box.
    let (south, north) = (bounds.min_lat as f32, bounds.max_lat as f32);
    let (west, east) = (bounds.min_lon as f32, bounds.max_lon as f32);
    points.skip_while(|lat, _| band(lat) < band(south));
    while let Some(first) = points.current {
        let stripe = band(first.lat);
        if stripe > band(north) {
            break;
        }
        points.skip_while(|lat, lon| band(lat) < stripe || (band(lat) == stripe && lon < west));
        while let Some(p) = points.current.filter(|p| band(p.lat) == stripe && p.lon <= east) {
            if (south..=north).contains(&p.lat) {
                visit(p.id, (f64::from(p.lat), f64::from(p.lon)));
            }
            points.advance();
        }
        points.skip_while(|lat, _| band(lat) <= stripe);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every point of `points` (sorted as the build sorts them) the original scan visits.
    fn scan(points: &[(u32, f32, f32)], b: BBox) -> Vec<(u32, (f64, f64))> {
        let (south, north, west, east) = (b.min_lat as f32, b.max_lat as f32, b.min_lon as f32, b.max_lon as f32);
        let mut out = Vec::new();
        let mut stripes: Vec<i32> = points.iter().map(|p| band(p.1)).collect();
        stripes.dedup();
        for stripe in stripes.into_iter().filter(|&s| (band(south)..=band(north)).contains(&s)) {
            let mut row: Vec<_> = points.iter().filter(|p| band(p.1) == stripe).collect();
            row.retain(|p| p.2 >= west);
            for p in row.into_iter().take_while(|p| p.2 <= east) {
                if (south..=north).contains(&p.1) {
                    out.push((p.0, (f64::from(p.1), f64::from(p.2))));
                }
            }
        }
        out
    }

    #[test]
    fn blocked_points_visit_each_band_from_the_west_as_a_full_scan_does() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = |m: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % m
        };
        // A town's worth of points over a dozen bands, and a few on both zeros of the meridian.
        let mut points: Vec<(u32, f32, f32)> = (0..3000)
            .map(|_| (next(1 << 24) as u32, 49.6 + next(8000) as f32 * 0.0001, 7.7 + next(6000) as f32 * 0.0001))
            .collect();
        points.extend((0..60).map(|i| (i, 0.1 + i as f32 * 0.001, [-0.0, 0.0, 0.0001, -0.0001][i as usize % 4])));
        points.sort_by_key(|&(id, lat, lon)| {
            ((band(lat) as u32) ^ COORDINATE_SIGN_BIT, ordered_float(lon), ordered_float(lat), id)
        });
        let mut writer = PointWriter::default();
        for &(id, lat, lon) in &points {
            writer.push(ordered_float(lon), ordered_float(lat), id);
        }
        let slice = writer.take();
        for _ in 0..200 {
            let (a, b) = (49.55 + next(9000) as f64 * 0.0001, 7.65 + next(7000) as f64 * 0.0001);
            let bbox = BBox {
                min_lat: a,
                max_lat: a + next(3000) as f64 * 0.0001,
                min_lon: b,
                max_lon: b + next(4000) as f64 * 0.0001,
            };
            let mut seen = Vec::new();
            visit_points(&slice, bbox, |id, p| seen.push((id, p)));
            assert_eq!(seen, scan(&points, bbox), "{bbox:?}");
        }
        let zero = BBox { min_lat: -1., max_lat: 1., min_lon: 0., max_lon: 0. };
        let mut seen = Vec::new();
        visit_points(&slice, zero, |id, _| seen.push(id));
        assert_eq!(seen, scan(&points, zero).into_iter().map(|(id, _)| id).collect::<Vec<_>>());
        assert_eq!(seen.len(), 30, "signed zero longitudes");
        visit_points(&[], zero, |_, _| panic!("an empty category"));
        assert!(slice.len() <= 10 * points.len(), "{} bytes for {} points", slice.len(), points.len());
    }
}
