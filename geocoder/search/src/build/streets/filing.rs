use super::*;

pub(super) type Point = (f64, f64);
type Cell = (i32, i32);
type NamedCell = ([u8; 2], Cell);
type NamedWay = (u32, u32);
fn cell(p: Point, width: f64) -> Cell {
    ((p.0 / width).floor() as i32, (p.1 / width).floor() as i32)
}
#[derive(Clone, Copy)]
pub(crate) struct Envelope(pub [f64; 4]);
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
    pub(crate) fn gap(self, other: Self) -> f64 {
        let [s, w, n, e] = self.0;
        let [a, b, c, d] = other.0;
        (s - c).max(a - n).max(0.).hypot((w - d).max(b - e).max(0.))
    }
    pub(super) fn distance(self, p: Point) -> f64 {
        self.gap(Self::point(p))
    }
    pub(super) fn segment(self, nodes: &[NodeCoord]) -> f64 {
        let point = |n: NodeCoord| (f64::from(n.lat), f64::from(n.lng));
        self.edge(point(nodes[0]), point(nodes[1]))
    }
    pub(crate) fn edge(self, a: Point, z: Point) -> f64 {
        let [s, w, n, e] = self.0;
        let (dy, dx) = (z.0 - a.0, z.1 - a.1);
        let length2 = dy * dy + dx * dx;
        let point_to_line = |(lat, lon): Point| {
            let (y, x) = (lat - a.0, lon - a.1);
            let t = if length2 == 0. { 0. } else { ((y * dy + x * dx) / length2).clamp(0., 1.) };
            (y - t * dy).hypot(x - t * dx)
        };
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
    grid: RoadGrid,
}
#[derive(Default)]
struct RoadGrid {
    names: HashMap<NamedCell, Vec<NamedWay>>,
    lines: HashMap<Cell, Vec<u32>>,
}
impl RoadGrid {
    fn merge(&mut self, other: Self) {
        for (cell, rows) in other.names {
            self.names.entry(cell).or_default().extend(rows);
        }
        for (cell, rows) in other.lines {
            self.lines.entry(cell).or_default().extend(rows);
        }
    }
}

impl Roads {
    pub(super) fn index_geometry(&mut self, geo: &Index, threads: usize) {
        let Some(ways) = geo.streets.as_ref() else { return };
        let mut spellings = HashMap::new();
        let word_ids: Vec<_> = self
            .terms
            .values
            .iter()
            .map(|key| {
                if key[0] != T::Word as u8 {
                    return NO_DATA;
                }
                let name = token(key);
                if let Some(&id) = spellings.get(name) {
                    return id;
                }
                let id = spellings.len() as u32;
                spellings.insert(name.to_owned(), id);
                id
            })
            .collect();
        let names: Vec<Vec<u32>> = self
            .names
            .iter()
            .map(|keys| {
                let mut words: Vec<_> = keys.iter().map(|&k| word_ids[k as usize]).filter(|&w| w != NO_DATA).collect();
                words.sort_unstable();
                words.dedup();
                words
            })
            .collect();
        let chunk = self.rows.len().div_ceil(threads.max(1)).max(1);
        let mut grid = std::thread::scope(|scope| {
            let mut workers = Vec::new();
            for (i, rows) in self.rows.chunks(chunk).enumerate() {
                let names = &names;
                workers.push(scope.spawn(move || {
                    let mut grid = RoadGrid::default();
                    let mut nodes = Vec::new();
                    for (j, r) in rows.iter().enumerate().filter(|(_, r)| r.group != NO_DATA) {
                        let w = (i * chunk + j) as u32;
                        if !ways.way(w, &mut nodes) {
                            continue;
                        }
                        let words = &names[r.analysis as usize];
                        for c in line_cells(&nodes, STREET_LINK_REACH_DEG) {
                            grid.names.entry((r.cc, c)).or_default().extend(words.iter().map(|&id| (id, w)));
                        }
                        for c in line_cells(&nodes, ROAD_GRID_DEG) {
                            grid.lines.entry(c).or_default().push(w);
                        }
                    }
                    grid
                }));
            }
            let mut grids = workers.into_iter().map(|worker| worker.join().unwrap());
            let mut grid = grids.next().unwrap_or_default();
            for other in grids {
                grid.merge(other);
            }
            grid
        });
        for rows in grid.names.values_mut() {
            rows.sort_unstable();
        }
        self.gazetteer.spellings = spellings;
        self.gazetteer.grid = grid;
    }
}

// Index segment boxes separately so a bent road does not fill the box around its whole line.
fn line_cells(nodes: &[NodeCoord], width: f64) -> Vec<Cell> {
    let mut cells = Vec::new();
    for edge in nodes.windows(2) {
        let a = cell((edge[0].lat.into(), edge[0].lng.into()), width);
        let b = cell((edge[1].lat.into(), edge[1].lng.into()), width);
        if a == b && cells.last() == Some(&a) {
            continue;
        }
        for lat in a.0.min(b.0)..=a.0.max(b.0) {
            for lon in a.1.min(b.1)..=a.1.max(b.1) {
                cells.push((lat, lon));
            }
        }
    }
    cells.sort_unstable();
    cells.dedup();
    cells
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
    pub fn named(&self, geo: &Index, envelope: Envelope, cc: [u8; 2], street: &str) -> Option<(f64, u32)> {
        let &name = self.gazetteer.spellings.get(street)?;
        let ways = geo.streets.as_ref()?;
        let mut nodes = Vec::new();
        let mut best = None;
        let mut limit = STREET_LINK_REACH_DEG;
        for &(_, w) in envelope
            .cells(STREET_LINK_REACH_DEG, STREET_LINK_REACH_DEG)
            .filter_map(|c| self.gazetteer.grid.names.get(&(cc, c)))
            .flat_map(|v| v[v.partition_point(|&(id, _)| id < name)..].iter().take_while(|&&(id, _)| id == name))
        {
            if envelope.gap(Envelope(self.rows[w as usize].bounds.map(f64::from))) > limit || !ways.way(w, &mut nodes) {
                continue;
            }
            let distance = nodes.windows(2).map(|edge| envelope.segment(edge)).fold(f64::INFINITY, f64::min);
            if distance <= limit && best.is_none_or(|previous| (distance, w) < previous) {
                best = Some((distance, w));
                limit = distance;
            }
        }
        best
    }
    pub(super) fn nearest(&self, geo: &Index, envelope: Envelope, cc: [u8; 2], hint: Option<u32>) -> Option<u32> {
        let ways = geo.streets.as_ref()?;
        let mut best = None;
        let mut distance = NEAREST_ROAD_REACH_DEG;
        let mut nodes = Vec::new();
        let mut consider = |w: u32, limit: &mut f64| {
            let Some(r) = self.road(w) else { return };
            let b = r.bounds.map(f64::from);
            if r.cc != cc {
                return;
            }
            let lower = envelope.gap(Envelope(b));
            if lower > *limit || !ways.way(w, &mut nodes) {
                return;
            }
            let d = nodes.windows(2).map(|v| envelope.segment(v)).fold(f64::INFINITY, f64::min);
            if d < *limit || (d == *limit && best.is_some_and(|prev| w < prev)) {
                best = Some(w);
                *limit = d;
            }
        };
        if let Some(w) = hint {
            consider(w, &mut distance);
        }
        let c = cell(envelope.centre(), ROAD_GRID_DEG);
        if let Some(ids) = self.gazetteer.grid.lines.get(&c) {
            for &w in ids {
                consider(w, &mut distance);
            }
        }
        for neighbour in envelope.cells(distance, ROAD_GRID_DEG).filter(|&n| n != c) {
            if let Some(ids) = self.gazetteer.grid.lines.get(&neighbour) {
                for &w in ids {
                    consider(w, &mut distance);
                }
            }
        }
        best
    }
    pub(super) fn near_line(&self, envelope: Envelope, reach: f64) -> impl Iterator<Item = (u32, &Road)> {
        envelope
            .cells(reach, ROAD_GRID_DEG)
            .filter_map(|c| self.gazetteer.grid.lines.get(&c))
            .flatten()
            .map(|&w| (w, &self.rows[w as usize]))
            .filter(move |(_, r)| envelope.gap(Envelope(r.bounds.map(f64::from))) <= reach)
    }
    pub fn parent(
        &self,
        geo: &Index,
        p: &Object,
        areas: &[u32],
        mut named_place: impl FnMut(&str) -> Option<E>,
    ) -> Option<Parent> {
        if let Some(w) = p.named_way {
            return Some(Parent::Way(w));
        }
        if let Some(name) = p.place {
            if let Some(e) = named_place(name) {
                return Some(Parent::Place(e));
            }
        }
        if let Some(node) = p.member {
            // A flagged node without a named member way belongs to an unnamed road.
            return self.gazetteer.members.get(&node).copied().map(Parent::Way);
        }
        if !p.envelope.large() && (p.place.is_none() || p.has_street) {
            return self.nearest(geo, p.envelope, p.cc, p.nearest).map(Parent::Way);
        }
        areas
            .iter()
            .filter_map(|&s| geo.admin_polygon(s).map(|a| (a.rank_address, s)))
            .filter(|(r, _)| (PARENT_AREA_MIN_RANK..=MAX_ADDRESS_RANK).contains(r))
            .max_by_key(|&(r, s)| (r, std::cmp::Reverse(s)))
            // A part search leaves out is no entity: its object's kept part stands for it.
            .and_then(|(_, s)| E::new(K::Area, geo.kept_part(s).unwrap_or(s)))
            .map(Parent::Place)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_envelope_measures_distance_to_segments_and_points() {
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
