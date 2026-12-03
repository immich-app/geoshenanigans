//! Interior and exterior certificates for point lookups. Cells meeting an edge
//! defer to the original geometry, including at shared vertices and inside holes.
use super::{invalid, map_paged, number};
use crate::constants::{POLYGON_GRID_FILE, POLYGON_GRID_SIDE as SIDE};
use memmap2::Mmap;
use query_server::{AdminGeometry, AdminPolygon, Index, PointE7};
use std::{io::{self, Write}, path::Path};

const ROW: usize = size_of::<[i32; 4]>() + size_of::<[u64; 2]>();
const HEADER: usize = size_of::<u32>();
const _: () = assert!(SIDE * SIDE == u64::BITS);

fn bin(value: i64, low: i64, high: i64) -> u32 {
    ((value - low) * i64::from(SIDE) / (high - low)).min(i64::from(SIDE - 1)) as u32
}

fn row(geometry: &AdminGeometry, poly: &AdminPolygon) -> Option<[u8; ROW]> {
    let (mut s, mut w, mut n, mut e) = (i64::MAX, i64::MAX, i64::MIN, i64::MIN);
    geometry.for_each_vertex(poly, |p| {
        s = s.min(p.lat);
        w = w.min(p.lng);
        n = n.max(p.lat);
        e = e.max(p.lng);
    })?;
    if s >= n || w >= e { return None; }
    let mut edges = 0u64;
    let mut inside = 0u64;
    geometry.for_each_edge(poly, |a, b| {
        let south = bin(a.lat.min(b.lat), s, n);
        let north = bin(a.lat.max(b.lat), s, n);
        let west = a.lng.min(b.lng);
        let east = a.lng.max(b.lng);
        let below = (1u64 << south) - 1;
        let touching = ((1u64 << (north + 1)) - 1) ^ below;
        for x in bin(west, w, e)..=bin(east, w, e) {
            edges |= touching << (x * SIDE);
            // In an edge-free cell parity is constant. Cast from the column's
            // first integer longitude. Only edges wholly above the cell matter.
            let lng = w + ((e - w) * i64::from(x) + i64::from(SIDE - 1)) / i64::from(SIDE);
            if (west..east).contains(&lng) { inside ^= below << (x * SIDE); }
        }
    })?;
    let mut bytes = [0; ROW];
    for (dst, v) in bytes.chunks_exact_mut(size_of::<i32>()).zip([s, w, n, e]) {
        dst.copy_from_slice(&i32::try_from(v).ok()?.to_le_bytes());
    }
    let masks = &mut bytes[size_of::<[i32; 4]>()..];
    masks[..size_of::<u64>()].copy_from_slice(&edges.to_le_bytes());
    masks[size_of::<u64>()..].copy_from_slice(&inside.to_le_bytes());
    Some(bytes)
}

pub(crate) fn write(geo: &Index, out: &mut impl Write) -> io::Result<()> {
    let count = geo.admin_polygon_count();
    out.write_all(&count.to_le_bytes())?;
    for slot in 0..count {
        let bytes = geo.admin_polygon(slot).and_then(|poly| row(&geo.admin_geometry, &poly)).unwrap_or([0; ROW]);
        out.write_all(&bytes)?;
    }
    Ok(())
}

pub(crate) struct PolygonGrid(Mmap);
impl PolygonGrid {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        let map = map_paged(&dir.join(POLYGON_GRID_FILE), crate::profile::Paging::Sparse)?;
        let count = number(&map, 0).ok_or_else(|| invalid("missing polygon grid count"))?;
        if (map.len() - HEADER) as u64 != u64::from(count) * ROW as u64 {
            return Err(invalid("invalid polygon grid length"));
        }
        Ok(Self(map))
    }

    pub(crate) fn holds(&self, slot: u32, p: PointE7) -> Option<bool> {
        let offset = (slot as usize).checked_mul(ROW)?.checked_add(HEADER)?;
        let bytes = self.0.get(offset..)?.get(..ROW)?;
        let mut coords = bytes.chunks_exact(size_of::<i32>()).map(|b| i64::from(i32::from_le_bytes(b.try_into().unwrap())));
        let (s, w, n, e) = (coords.next()?, coords.next()?, coords.next()?, coords.next()?);
        if s >= n || w >= e { return None; }
        if !(s..=n).contains(&p.lat) || !(w..=e).contains(&p.lng) { return Some(false); }
        let bit = 1 << (bin(p.lng, w, e) * SIDE + bin(p.lat, s, n));
        let mut masks = bytes[size_of::<[i32; 4]>()..].chunks_exact(size_of::<u64>())
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()));
        (masks.next()? & bit == 0).then(|| masks.next().unwrap() & bit != 0)
    }
}
