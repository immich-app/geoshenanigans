//! A negative point test small enough to keep nearby polygon records off the disk.
//! Quantized bounds repeat periodically. The extra copies can only admit a point.
use super::{invalid, map_paged, number};
use crate::constants::{POLYGON_BIN_SHIFTS, POLYGON_GRID_FILE, POLYGON_SPAN_BITS};
use memmap2::Mmap;
use query_server::{AdminGeometry, AdminPolygon, Index, PointE7};
use std::{io::{self, Write}, path::Path};

const ROW: usize = 5;
const HEADER: usize = size_of::<u32>();
const UNBOUNDED: u32 = (1 << POLYGON_SPAN_BITS) - 1;
const _: () = assert!(2 * u8::BITS + 2 * POLYGON_SPAN_BITS + POLYGON_BIN_SHIFTS.len().ilog2() == u32::BITS);

fn envelope(geometry: &AdminGeometry, poly: &AdminPolygon) -> Option<u32> {
    let (mut s, mut w, mut n, mut e) = (i64::MAX, i64::MAX, i64::MIN, i64::MIN);
    geometry.for_each_vertex(poly, |p| {
        s = s.min(p.lat);
        w = w.min(p.lng);
        n = n.max(p.lat);
        e = e.max(p.lng);
    })?;
    if s > n { return None; }
    for (i, shift) in POLYGON_BIN_SHIFTS.into_iter().enumerate() {
        let (south, west) = (s >> shift, w >> shift);
        let (height, width) = ((n >> shift) - south, (e >> shift) - west);
        if height.max(width) < i64::from(UNBOUNDED) || i + 1 == POLYGON_BIN_SHIFTS.len() {
            let span = |v: i64| v.min(i64::from(UNBOUNDED)) as u32;
            return Some(u32::from(south as u8) | (u32::from(west as u8) << 8) | (span(height) << 16)
                | (span(width) << (16 + POLYGON_SPAN_BITS)) | ((i as u32) << (16 + 2 * POLYGON_SPAN_BITS)));
        }
    }
    None
}

pub(crate) fn write(geo: &Index, out: &mut impl Write) -> io::Result<()> {
    let count = geo.admin_polygon_count();
    out.write_all(&count.to_le_bytes())?;
    for slot in 0..count {
        let poly = geo.admin_polygon(slot);
        let bounds = poly.as_ref().and_then(|p| envelope(&geo.admin_geometry, p)).unwrap_or(u32::MAX);
        let level = poly.filter(query_server::is_address_area).map_or(0, |p| p.admin_level);
        out.write_all(&bounds.to_le_bytes())?;
        out.write_all(&[level])?;
    }
    Ok(())
}

pub(crate) struct PolygonGrid(Mmap);
impl PolygonGrid {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        let map = map_paged(&dir.join(POLYGON_GRID_FILE), crate::profile::Paging::Sparse)?;
        let count = number(&map, 0).ok_or_else(|| invalid("missing polygon envelope count"))?;
        if (map.len() - HEADER) as u64 != u64::from(count) * ROW as u64 {
            return Err(invalid("invalid polygon envelope length"));
        }
        Ok(Self(map))
    }

    fn offset(slot: u32) -> Option<usize> {
        (slot as usize).checked_mul(ROW)?.checked_add(HEADER)
    }

    pub(crate) fn level(&self, slot: u32) -> Option<u8> {
        self.0.get(Self::offset(slot)?.checked_add(size_of::<u32>())?).copied()
    }

    pub(crate) fn holds(&self, slot: u32, p: PointE7) -> Option<bool> {
        let b = number(&self.0, Self::offset(slot)?)?;
        let shift = POLYGON_BIN_SHIFTS[(b >> (16 + 2 * POLYGON_SPAN_BITS)) as usize];
        let outside = |coord: i64, origin: u8, span: u32| {
            span != UNBOUNDED && u32::from(((coord >> shift) as u8).wrapping_sub(origin)) > span
        };
        (outside(p.lat, b as u8, (b >> 16) & UNBOUNDED)
            || outside(p.lng, (b >> 8) as u8, (b >> (16 + POLYGON_SPAN_BITS)) & UNBOUNDED)).then_some(false)
    }

    pub(crate) fn membership(&self, slot: u32, point: PointE7, slots: Option<&[u32]>, levels: u16, current: bool) -> Option<bool> {
        if let Some(slots) = slots {
            if slots.contains(&slot) { return Some(true); }
            let level = self.level(slot)?;
            // The ranked scan takes the first holding country or boundary at its level.
            // A current-boundary walk can also take an overlapping peer. Place areas
            // may be suppressed by a boundary of a different level and the same name.
            if ((2..=12).contains(&level) && (!current || levels & (1 << level) == 0)) || (level == 15 && !current) {
                return Some(false);
            }
        }
        self.holds(slot, point)
    }
}
