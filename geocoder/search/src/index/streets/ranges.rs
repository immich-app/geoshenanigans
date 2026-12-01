use super::*;
use crate::constants::{
    MAX_INTERPOLATION_QUERY_DIGITS, MAX_OSM_INTERPOLATION_STEP, OSM_INTERPOLATION_FLAG, TIGER_INTERPOLATION_ALL,
    TIGER_INTERPOLATION_EVEN, TIGER_INTERPOLATION_ODD,
};
use query_server::{Index, NodeCoord};
use std::collections::BTreeMap;

pub(crate) fn range_type(code: u32) -> Option<(RangeSource, u32)> {
    let code = u8::try_from(code).ok()?;
    if code & OSM_INTERPOLATION_FLAG != 0 {
        let step = code & !OSM_INTERPOLATION_FLAG;
        (1..=MAX_OSM_INTERPOLATION_STEP).contains(&step).then_some((RangeSource::Osm, step.into()))
    } else {
        let step = match code {
            TIGER_INTERPOLATION_ALL => 1,
            TIGER_INTERPOLATION_EVEN | TIGER_INTERPOLATION_ODD => 2,
            _ => return None,
        };
        Some((RangeSource::Tiger, step))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_range_encodings_have_no_source_or_step() {
        for code in [3, OSM_INTERPOLATION_FLAG, OSM_INTERPOLATION_FLAG | (MAX_OSM_INTERPOLATION_STEP + 1)] {
            assert_eq!(range_type(u32::from(code)), None);
        }
        assert_eq!(range_type(u32::from(u8::MAX) + 1), None);
    }

    struct Ranges(Vec<InterpolationRow>);
    impl StreetIndex for Ranges {
        fn ways(&self, _: EntityRef) -> Vec<StreetWay<'_>> {
            Vec::new()
        }
        fn numbers(&self, _: EntityRef, _: &str) -> Vec<NumberRow<'_>> {
            Vec::new()
        }
        fn interpolations(&self, _: EntityRef) -> Vec<InterpolationRow> {
            self.0.clone()
        }
    }

    #[test]
    fn an_osm_range_replaces_a_tiger_range_read_before_it_on_the_same_way() {
        let range = |interpolation, way, source| InterpolationRow {
            interpolation,
            way,
            source,
            start: 1,
            end: u32::MAX,
            step: 1,
        };
        let tiger = range(0, 7, RangeSource::Tiger);
        let osm = range(1, 7, RangeSource::Osm);
        let sibling = range(2, 8, RangeSource::Tiger);
        let index = Ranges(vec![tiger, osm, sibling]);
        let street = EntityRef::new(EntityKind::Street, 0).unwrap();
        assert_eq!(
            index.house_matches(street, "1234567"),
            [
                (7, HouseMatches::Ranges { number: 1_234_567, rows: vec![osm] }),
                (8, HouseMatches::Ranges { number: 1_234_567, rows: vec![sibling] }),
            ]
        );
        assert!(index.house_matches(street, "12345678").is_empty());
    }
}

impl AddrIndex {
    pub(super) fn read_interpolations(&self, street: EntityRef) -> Option<Vec<InterpolationRow>> {
        if street.kind() != EntityKind::Street {
            return None;
        }
        let group = street.record();
        let (mut lo, mut hi) = (0, self.ranges.rows);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.ranges.field(mid, 0)? < group {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == self.ranges.rows || self.ranges.field(lo, 0)? != group {
            return None;
        }
        let mut ways = self.way_rows(street)?.ordinals()?;
        let bytes = self.ranges.slice(lo)?;
        let mut at = 0;
        let mut result = Vec::new();
        let mut interpolation = 0u32;
        while at < bytes.len() {
            let way = ways.get(small(bytes, &mut at)? as usize)?;
            let line = crate::varint::from_signed(crate::varint::try_get(bytes, &mut at)?)?;
            interpolation = u32::try_from(i64::from(interpolation).checked_add(line)?).ok()?;
            let start = small(bytes, &mut at)?;
            let length = crate::varint::from_signed(crate::varint::try_get(bytes, &mut at)?)?;
            let end = u32::try_from(i64::from(start).checked_add(length)?).ok()?;
            let (source, step) = range_type(small(bytes, &mut at)?)?;
            result.push(InterpolationRow { interpolation, way, source, start, end, step });
        }
        Some(result)
    }
}

impl InterpolationRow {
    pub fn contains(self, number: u32) -> bool {
        self.step != 0 && (self.start..=self.end).contains(&number) && (number - self.start).is_multiple_of(self.step)
    }

    /// An interpolated house position as (lat, lon). Singleton ranges use their line centroid.
    pub fn position(self, geo: &Index, number: u32) -> Option<(f64, f64)> {
        if !self.contains(number) {
            return None;
        }
        let mut nodes = Vec::new();
        if !geo.interps.as_ref()?.way(self.interpolation, &mut nodes) || nodes.is_empty() {
            return None;
        }
        if self.start == self.end {
            return Some(line_centroid(&nodes));
        }
        let edges = || nodes.windows(2).map(|edge| (point(edge[0]), point(edge[1])));
        let total = edges().map(|(a, b)| distance(a, b)).sum::<f64>();
        let fraction = f64::from(number - self.start) / f64::from(self.end - self.start);
        let mut left = total * fraction;
        for (a, b) in edges() {
            let step = distance(a, b);
            if step > 0.0 && left <= step {
                let t = left / step;
                return Some((a.0 + (b.0 - a.0) * t, a.1 + (b.1 - a.1) * t));
            }
            left -= step;
        }
        nodes.last().copied().map(point)
    }
}

pub(crate) fn line_centroid(line: &[NodeCoord]) -> (f64, f64) {
    let (mut y, mut x, mut length) = (0.0, 0.0, 0.0);
    for edge in line.windows(2) {
        let (a, b) = (point(edge[0]), point(edge[1]));
        let len = distance(a, b);
        y += (a.0 + b.0) / 2.0 * len;
        x += (a.1 + b.1) / 2.0 * len;
        length += len;
    }
    if length == 0.0 {
        point(line[0])
    } else {
        (y / length, x / length)
    }
}

fn distance(a: (f64, f64), b: (f64, f64)) -> f64 {
    (a.0 - b.0).hypot(a.1 - b.1)
}

fn point(n: NodeCoord) -> (f64, f64) {
    (n.lat.into(), n.lng.into())
}

/// The winning source for a number on one way, with all matches from that source.
#[derive(Debug, PartialEq, Eq)]
pub enum HouseMatches<'a> {
    Points(Vec<NumberRow<'a>>),
    Ranges { number: u32, rows: Vec<InterpolationRow> },
}

pub(super) fn query_number(number: &str) -> Option<u32> {
    (number.len() <= MAX_INTERPOLATION_QUERY_DIGITS && number.bytes().all(|b| b.is_ascii_digit()))
        .then(|| number.parse().ok())
        .flatten()
}

pub(super) fn house_matches<'a>(
    points: Vec<NumberRow<'a>>,
    accept: impl Fn(NumberTarget) -> bool,
    interpolation: Option<u32>,
    ranges: impl FnOnce() -> Vec<InterpolationRow>,
) -> Vec<(u32, HouseMatches<'a>)> {
    use std::collections::btree_map::Entry;
    let mut results = BTreeMap::new();
    for row in points.into_iter().filter(|r| accept(r.target)) {
        let HouseMatches::Points(points) = results.entry(row.way).or_insert_with(|| HouseMatches::Points(Vec::new()))
        else {
            unreachable!()
        };
        points.push(row);
    }
    if let Some(number) = interpolation {
        for row in ranges().into_iter().filter(|row| row.contains(number)) {
            match results.entry(row.way) {
                Entry::Vacant(entry) => {
                    entry.insert(HouseMatches::Ranges { number, rows: vec![row] });
                }
                Entry::Occupied(mut entry) => {
                    if let HouseMatches::Ranges { rows, .. } = entry.get_mut() {
                        if row.source < rows[0].source {
                            rows.clear();
                        }
                        if rows.first().is_none_or(|first| row.source == first.source) {
                            rows.push(row);
                        }
                    }
                }
            }
        }
    }
    results.into_iter().collect()
}
