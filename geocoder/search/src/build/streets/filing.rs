use super::*;

type Point = (f64, f64);
type Cell = (i32, i32);
type NamedCell = ([u8; 2], Cell);
type NamedWay = (u32, u32);
fn cell(p: Point, width: f64) -> Cell {
    ((p.0 / width).floor() as i32, (p.1 / width).floor() as i32)
}
#[derive(Clone, Copy)]
pub(super) struct Envelope(pub [f64; 4]);
impl Envelope {
    pub fn point((lat, lon): Point) -> Self {
        Self([lat, lon, lat, lon])
    }
    pub fn centre(self) -> Point {
        let [s, w, n, e] = self.0;
        ((s + n) / 2., (w + e) / 2.)
    }
    pub fn large(self) -> bool {
        let [s, w, n, e] = self.0;
        (n - s) * (e - w) >= SMALL_FEATURE_AREA_DEG2
    }
    fn cells(self, r: f64, width: f64) -> impl Iterator<Item = Cell> {
        let [s, w, n, e] = self.0;
        let a = cell((s - r, w - r), width);
        let z = cell((n + r, e + r), width);
        (a.0..=z.0).flat_map(move |lat| (a.1..=z.1).map(move |lon| (lat, lon)))
    }
    fn gap(self, other: Self) -> f64 {
        let [s, w, n, e] = self.0;
        let [a, b, c, d] = other.0;
        (s - c).max(a - n).max(0.).hypot((w - d).max(b - e).max(0.))
    }
    pub(super) fn distance(self, p: Point) -> f64 {
        self.gap(Self::point(p))
    }
    pub(super) fn segment(self, nodes: &[NodeCoord]) -> f64 {
        let [s, w, n, e] = self.0;
        let a = (f64::from(nodes[0].lat), f64::from(nodes[0].lng));
        let z = (f64::from(nodes[1].lat), f64::from(nodes[1].lng));
        let point_to_line =
            |(lat, lon)| query_server::point_to_segment_distance(lat, lon, a.0, a.1, z.0, z.1, 1.).sqrt().to_degrees();
        if s == n && w == e {
            return point_to_line((s, w));
        }
        // Clip the segment to the rectangle. Two crossings can leave both endpoints outside.
        let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
        for (start, end, min, max) in [(a.0, z.0, s, n), (a.1, z.1, w, e)] {
            if start == end {
                if start < min || start > max {
                    hi = -1.;
                    break;
                }
            } else {
                let t = (min - start) / (end - start);
                let u = (max - start) / (end - start);
                lo = lo.max(t.min(u));
                hi = hi.min(t.max(u));
            }
        }
        if lo <= hi {
            return 0.;
        }
        [(s, w), (s, e), (n, w), (n, e)]
            .into_iter()
            .map(point_to_line)
            .fold(self.distance(a).min(self.distance(z)), f64::min)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Parent {
    Way(u32),
    Place(E),
}
#[derive(Default)]
pub(super) struct Gazetteer {
    pub members: HashMap<u64, u32>,
    spellings: HashMap<String, u32>,
    names: HashMap<NamedCell, Vec<NamedWay>>,
    lines: HashMap<Cell, Vec<u32>>,
    places: HashMap<Cell, Vec<(E, Point, [u8; 2])>>,
}
impl Gazetteer {
    pub fn add_name(&mut self, name: &str, at: Point, w: u32, cc: [u8; 2]) {
        let id = if let Some(&id) = self.spellings.get(name) {
            id
        } else {
            let id = self.spellings.len() as u32;
            self.spellings.insert(name.to_owned(), id);
            id
        };
        self.names.entry((cc, cell(at, STREET_LINK_REACH_DEG))).or_default().push((id, w));
    }
    pub fn finish_names(&mut self) {
        for rows in self.names.values_mut() {
            rows.sort_unstable();
            rows.dedup();
        }
    }
    pub fn add_geometry(&mut self, nodes: &[NodeCoord], w: u32) {
        // Index each segment separately. A bent or diagonal road's overall envelope
        // could otherwise cover thousands of cells unrelated to the road.
        for edge in nodes.windows(2) {
            let [s, west, n, e] = bounds(edge);
            let a = cell((s.into(), west.into()), ROAD_GRID_DEG);
            let b = cell((n.into(), e.into()), ROAD_GRID_DEG);
            for lat in a.0..=b.0 {
                for lon in a.1..=b.1 {
                    let list = self.lines.entry((lat, lon)).or_default();
                    if list.last() != Some(&w) {
                        list.push(w);
                    }
                }
            }
        }
    }
    pub fn add_place(&mut self, e: E, at: Point, cc: [u8; 2]) {
        self.places.entry(cell(at, STREET_LINK_REACH_DEG)).or_default().push((e, at, cc));
    }
}
pub(super) struct Object<'a> {
    pub envelope: Envelope,
    pub named_way: Option<u32>,
    pub has_street: bool,
    pub place: Option<&'a str>,
    pub member: Option<u64>,
    pub nearest: Option<u32>,
    pub cc: [u8; 2],
}
impl Roads {
    fn road(&self, w: u32) -> Option<&Road> {
        self.rows.get(w as usize).filter(|r| r.group != NO_DATA)
    }
    pub fn named(&self, envelope: Envelope, cc: [u8; 2], street: &str) -> Option<(f64, u32)> {
        let &name = self.gazetteer.spellings.get(street)?;
        envelope
            .cells(STREET_LINK_REACH_DEG, STREET_LINK_REACH_DEG)
            .filter_map(|c| self.gazetteer.names.get(&(cc, c)))
            .flat_map(|v| v[v.partition_point(|&(id, _)| id < name)..].iter().take_while(|&&(id, _)| id == name))
            .map(|&(_, w)| {
                let q = self.rows[w as usize].middle;
                (envelope.distance(q), w)
            })
            .filter(|(d, _)| *d <= STREET_LINK_REACH_DEG)
            .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
    }
    fn geometry(&self, geo: &Index, p: &Object) -> Option<u32> {
        let ways = geo.streets.as_ref()?;
        let mut best = None;
        let mut distance = NEAREST_ROAD_REACH_DEG;
        let mut nodes = Vec::new();
        let mut consider = |w: u32, limit: &mut f64| {
            let Some(r) = self.road(w) else { return };
            let b = r.bounds.map(f64::from);
            if r.cc != p.cc {
                return;
            }
            let lower = p.envelope.gap(Envelope(b));
            if lower > *limit || !ways.way(w, &mut nodes) {
                return;
            }
            let d = nodes.windows(2).map(|v| p.envelope.segment(v)).fold(f64::INFINITY, f64::min);
            if d < *limit || (d == *limit && best.is_some_and(|prev| w < prev)) {
                best = Some(w);
                *limit = d;
            }
        };
        if let Some(w) = p.nearest {
            consider(w, &mut distance);
        }
        let c = cell(p.envelope.centre(), ROAD_GRID_DEG);
        if let Some(ids) = self.gazetteer.lines.get(&c) {
            for &w in ids {
                consider(w, &mut distance);
            }
        }
        for neighbour in p.envelope.cells(distance, ROAD_GRID_DEG).filter(|&n| n != c) {
            if let Some(ids) = self.gazetteer.lines.get(&neighbour) {
                for &w in ids {
                    consider(w, &mut distance);
                }
            }
        }
        best
    }
    pub fn parent(
        &self,
        geo: &Index,
        p: &Object,
        areas: &[u32],
        mut matches_name: impl FnMut(E, &[Vec<u8>]) -> bool,
    ) -> Option<Parent> {
        if let Some(w) = p.named_way {
            return Some(Parent::Way(w));
        }
        if let Some(name) = p.place {
            let required = name_keys(&Place::from_tags([("name", name)]));
            let mut matches: Vec<_> = p
                .envelope
                .cells(STREET_LINK_REACH_DEG, STREET_LINK_REACH_DEG)
                .filter_map(|c| self.gazetteer.places.get(&c))
                .flatten()
                .filter(|(_, _, cc)| *cc == p.cc)
                .map(|&(e, q, _)| (p.envelope.distance(q), e))
                .filter(|(d, _)| *d <= STREET_LINK_REACH_DEG)
                .collect();
            matches.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            for (_, e) in matches {
                if !required.is_empty() && matches_name(e, &required) {
                    return Some(Parent::Place(e));
                }
            }
        }
        if let Some(&w) = p.member.and_then(|node| self.gazetteer.members.get(&node)) {
            return Some(Parent::Way(w));
        }
        if !p.envelope.large() && (p.place.is_none() || p.has_street) {
            return self.geometry(geo, p).map(Parent::Way);
        }
        areas
            .iter()
            .filter_map(|&s| geo.admin_polygon(s).map(|a| (a.rank_address, s)))
            .filter(|(r, _)| (PARENT_AREA_MIN_RANK..=MAX_ADDRESS_RANK).contains(r))
            .max_by_key(|&(r, s)| (r, std::cmp::Reverse(s)))
            .and_then(|(_, s)| E::new(K::Area, s))
            .map(Parent::Place)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_envelope_measures_distance_to_road_segments_and_named_centres() {
        let b = Envelope([1., 2., 3., 4.]);
        assert_eq!(b.distance((2., 3.)), 0.);
        assert_eq!(b.distance((2., 5.)), 1.);
        let segment =
            |a: (f32, f32), z: (f32, f32)| [NodeCoord { lat: a.0, lng: a.1 }, NodeCoord { lat: z.0, lng: z.1 }];
        assert_eq!(b.segment(&segment((0., 1.), (4., 5.))), 0.);
        assert_eq!(b.segment(&segment((0., 2.), (0., 4.))), 1.);
        assert_eq!(b.segment(&segment((0., 5.), (3., 5.))), 1.);
        assert!(b.large());
        assert!(!Envelope::point((2., 3.)).large());
    }
}
