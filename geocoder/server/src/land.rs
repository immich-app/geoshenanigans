//! Named OSM island polygons and the Antarctic coastline country. Each directory
//! uses the admin polygon, arc, cell and string files at the selected precision.
use crate::{cell_id_at_level, coords_in_range, mmap_file, AdminGeometry, AdminPoint, AdminPolygon, AdminRecords,
    CellPairs, PipMemo, StringPool, ADMIN_RING_INDEX_FILE, ID_MASK, INTERIOR_FLAG, NO_DATA};
use serde::Serialize;
use std::{borrow::Cow, cmp::Ordering, path::Path};

pub const TREATY_LATITUDE: f64 = -60.0;
const SEAM: f64 = 180.0;
const E7_STEP: f64 = 1e-7;
const ISLAND: u16 = 1;
const ISLET: u16 = 2;
const ARCHIPELAGO: u16 = 3;

#[derive(Serialize)]
pub struct IslandDetail<'a> {
    pub name: Cow<'a, str>,
    pub class: &'static str,
    pub r#type: &'static str,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub landmark: bool,
    #[serde(skip)]
    pub(crate) area: f32,
}

impl IslandDetail<'_> {
    pub(crate) fn order(&self, other: &Self) -> Ordering {
        self.area.total_cmp(&other.area).then_with(|| self.name.cmp(&other.name)).then(self.r#type.cmp(other.r#type))
    }
}

pub struct LandLayer {
    cells: CellPairs,
    records: AdminRecords,
    geometry: AdminGeometry,
    strings: StringPool,
    level: u64,
}

impl LandLayer {
    pub(crate) fn open(dir: &str, level: u64) -> Result<Option<Self>, String> {
        if !Path::new(dir).try_exists().map_err(|e| format!("{dir}: {e}"))? { return Ok(None); }
        let cells = CellPairs::open(mmap_file(&format!("{dir}/admin_cells.bin"))?,
            mmap_file(&format!("{dir}/admin_entries.bin"))?, crate::cell_pairs::ADMIN, level)
            .map_err(|e| format!("{dir}/admin_cells.bin: {e}"))?;
        let records = AdminRecords::open(mmap_file(&format!("{dir}/admin_polygons.bin"))?,
            mmap_file(&format!("{dir}/{ADMIN_RING_INDEX_FILE}"))?, dir)?;
        Ok(Some(Self { cells, records,
            geometry: AdminGeometry::load(dir)?, strings: StringPool::load_tiers(dir, 1)?, level }))
    }

    fn polygon(&self, point: AdminPoint, cell: u64) -> Option<AdminPolygon> {
        let mut memo = PipMemo::new();
        self.cells.with_ids(cell, |ids| {
            ids.iter().filter_map(|id| {
                let poly = self.records.record(id & ID_MASK)?;
                (poly.name_id != NO_DATA && self.geometry.has_rings(&poly)
                    && (id & INTERIOR_FLAG != 0 || self.geometry.contains(&poly, point, &mut memo)))
                    .then_some(poly)
            }).min_by(|a, b| self.order(a, b))
        })
    }

    fn order(&self, a: &AdminPolygon, b: &AdminPolygon) -> Ordering {
        a.area.total_cmp(&b.area).then_with(|| self.strings.get(a.name_id).cmp(&self.strings.get(b.name_id)))
            .then(a.country_code.cmp(&b.country_code))
    }

    pub(crate) fn at(&self, lat: f64, lng: f64) -> Option<AdminPolygon> {
        if !coords_in_range(lat, lng) { return None; }
        let point = AdminPoint::new(lat, lng);
        let (lat, lng) = point.degrees();
        let cell = |lon| cell_id_at_level(lat, lon, self.level);
        if lng.abs() == SEAM {
            // Each half of a cut island is indexed by the cell just inside its side.
            let east = self.polygon(AdminPoint::new(lat, -SEAM), cell(-SEAM + E7_STEP));
            let west = self.polygon(AdminPoint::new(lat, SEAM - E7_STEP), cell(SEAM - E7_STEP));
            return east.into_iter().chain(west).min_by(|a, b| self.order(a, b));
        }
        self.polygon(point, cell(lng))
    }

    pub(crate) fn island(&self, lat: f64, lng: f64) -> Option<IslandDetail<'_>> {
        let poly = self.at(lat, lng)?;
        let kind = match poly.country_code {
            ISLAND => "island",
            ISLET => "islet",
            ARCHIPELAGO => "archipelago",
            _ => return None,
        };
        Some(IslandDetail { name: self.strings.get(poly.name_id), class: "place", r#type: kind, landmark: false, area: poly.area })
    }
}
