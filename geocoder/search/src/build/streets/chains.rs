use super::*;
/// Within one admin-index cell, a tile farther from every polygon edge than its
/// diagonal has a single chain. Edge tiles still test each rounded point.
pub(super) struct AddrChains<'a> {
    geo: &'a Index,
    exact: PointChains<'a>,
    tiles: HashMap<(u64, i32, i32), Option<Vec<u32>>>,
}
impl<'a> AddrChains<'a> {
    pub fn new(geo: &'a Index) -> Self {
        Self { geo, exact: PointChains::new(geo), tiles: HashMap::new() }
    }
    pub fn get(&mut self, lat: f64, lon: f64) -> Vec<u32> {
        let point = query_server::AdminPoint::new(lat, lon);
        let (lat, lon) = point.degrees();
        let cell = query_server::cell_id_at_level(lat, lon, self.geo.admin_cell_level);
        let key = (cell, (lat / ADDRESS_TILE_DEG).floor() as i32, (lon / ADDRESS_TILE_DEG).floor() as i32);
        if let Some(hit) = self.tiles.get(&key) {
            return hit.clone().unwrap_or_else(|| self.exact.get(lat, lon));
        }
        let radius = std::f64::consts::SQRT_2 * ADDRESS_TILE_DEG * query_server::METRES_PER_DEGREE;
        let mut safe = true;
        self.geo.admin_index.with_ids(cell, |ids| {
            safe = ids
                .iter()
                .filter(|&&id| id & query_server::INTERIOR_FLAG == 0)
                .filter_map(|id| self.geo.admin_polygon(id & query_server::ID_MASK))
                .filter(|p| p.admin_level <= ADMIN_LEVEL_MAX || p.admin_level == PLACE_AREA_LEVEL)
                .all(|p| !self.geo.admin_geometry.edge_within(&p, point, radius, |_, _, _| true));
        });
        let tuple = self.exact.get(lat, lon);
        if self.tiles.len() >= ADDRESS_TILE_CACHE {
            self.tiles.clear();
        }
        self.tiles.insert(key, safe.then(|| tuple.clone()));
        tuple
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cached_address_chains_agree_on_both_sides_of_a_boundary() {
        let dir = crate::fixture::TempDir::new("address-point-cache");
        let mut f = crate::fixture::Geo::default();
        let country = f.boundary("US", 2, [0., 0., 0.1, 0.1]);
        f.country(country, *b"US");
        f.boundary("County", 6, [0., 0., 0.051, 0.1]);
        let geo = f.load(&dir.0);
        let mut cache = AddrChains::new(&geo);
        let mut brute = PointChains::new(&geo);
        for lat in [0.04, 0.0401, 0.0509, 0.051, 0.0511, 0.09] {
            for lon in [0.03, 0.0301, 0.031, 0.03] {
                assert_eq!(cache.get(lat, lon), brute.get(lat, lon));
            }
        }
    }
}
