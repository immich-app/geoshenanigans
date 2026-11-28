//! Batch membership for the builder. A polygon pair's containment is independent of the cell.
use super::{
    is_address_area, AdminGeometry, AdminPoint, AdminPolygon, AdminScan, Index, PipMemo, PointE7, RankedPoly, ScanPip,
    ID_MASK, INTERIOR_FLAG,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

type WithinAnswers = HashMap<(u64, u64), Arc<OnceLock<bool>>>;

pub struct RankedCells<'a> {
    geo: &'a Index,
    withins: Mutex<WithinAnswers>,
}

impl<'a> RankedCells<'a> {
    pub fn new(geo: &'a Index) -> Self {
        Self { geo, withins: Mutex::default() }
    }

    fn within(&self, inner: &AdminPolygon, outer: &AdminPolygon) -> bool {
        let key = (AdminGeometry::block_key(inner), AdminGeometry::block_key(outer));
        let answer = self.withins.lock().unwrap().entry(key).or_default().clone();
        *answer.get_or_init(|| self.geo.admin_geometry.polygon_within(inner, outer))
    }

    /// Visits identical ranked memberships together. Points lie in this cell, ordered by longitude.
    pub fn for_each(&self, cell: u64, points: &[PointE7], mut visit: impl FnMut(&[usize], Vec<RankedPoly>)) {
        if points.is_empty() {
            return;
        }
        let mut rings = Vec::new();
        self.geo.admin_index.with_ids(cell, |ids| {
            for &id in ids {
                if let Some(poly) = self.geo.admin_polygon(id & ID_MASK).filter(is_address_area) {
                    rings.push((id, poly));
                }
            }
        });
        let words = rings.len().div_ceil(u64::BITS as usize).max(1);
        let mut masks = vec![0u64; points.len() * words];
        let mut inside = vec![false; points.len()];
        for (j, (id, poly)) in rings.iter().enumerate() {
            let interior = id & INTERIOR_FLAG != 0;
            if !interior {
                self.geo.admin_geometry.contains_many(poly, points, &mut inside);
            }
            let bit = 1 << (j % u64::BITS as usize);
            for (row, mask) in masks.chunks_exact_mut(words).enumerate() {
                if interior || inside[row] {
                    mask[j / u64::BITS as usize] |= bit;
                }
            }
        }
        let membership = |i: usize| &masks[i * words..(i + 1) * words];
        let mut rows: Vec<_> = (0..points.len()).collect();
        rows.sort_unstable_by(|&a, &b| membership(a).cmp(membership(b)));
        let (lat, lng) = points[0].degrees();
        for group in rows.chunk_by(|&a, &b| membership(a) == membership(b)) {
            let mask = membership(group[0]);
            let mut scan = AdminScan {
                rings: rings
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| (mask[j / u64::BITS as usize] >> (j % u64::BITS as usize)) & 1 != 0)
                    .map(|(_, &(id, poly))| (id | INTERIOR_FLAG, poly))
                    .collect(),
                pip: ScanPip { point: AdminPoint::new(lat, lng), memo: PipMemo::new() },
            };
            visit(group, self.geo.ranked_by(&mut scan, |a, b| self.within(a, b)).0);
        }
    }
}
