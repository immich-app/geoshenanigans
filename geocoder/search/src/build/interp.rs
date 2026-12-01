use super::{
    address_tags::AreaMatches,
    batches,
    filing::{Envelope, Point},
    objects::normalized,
    *,
};
use crate::index::streets::{line_centroid, range_type, RangeSource};

pub(super) fn build<'a, 'b>(
    geo: &Index,
    set: &Path,
    out: &Path,
    tmp: &Path,
    opts: &BuildOpts,
    roads: &Roads,
    lookup: impl Fn() -> io::Result<(CoreNames<'a>, AreaMatches<'b>)> + Sync,
) -> io::Result<serde_json::Value> {
    let start = std::time::Instant::now();
    let mut links =
        ExternalSort::<[u32; 6]>::fixed((opts.mem_mb << 20) / NUMBER_OF_ADDR_SORTS, tmp, "interpolation-links".into())?;
    let mut counts = [LinkCount::default(); 2];
    if let Some(lines) = &geo.interps {
        let tags = column(set, "interp_tags.host", lines.count())?;
        batches::scan(
            lines.count(),
            opts.threads,
            || Ok((lookup()?, AddrChains::new(geo), ParentSearch::default())),
            |((names, places), points, search), rows| {
                let mut results = Vec::new();
                let mut nodes = Vec::new();
                for i in rows {
                    let Some(line) = lines.row(i) else { continue };
                    let Some((source, _)) = range_type(line.interpolation.into()) else { continue };
                    if line.node_count < 2 || !lines.way(i, &mut nodes) {
                        continue;
                    }
                    let parent = match source {
                        RangeSource::Osm => {
                            let middle = query_server::line_middle(&nodes).unwrap();
                            let cc = cc_of(geo, &points.get(middle.0, middle.1));
                            let at = Envelope::point(middle);
                            let tags = bundle(tags.as_ref(), i)?;
                            let tags = tags.iter().flat_map(|b| b.iter());
                            let address = Place::from_tags(tags).sanitized(&cc_string(cc));
                            let named = search.named(geo, roads, at, cc, &address);
                            if named.is_some() {
                                named
                            } else if address
                                .address
                                .iter()
                                .find(|part| part.kind == "place" && part.suffix.is_none())
                                .and_then(|part| places.named_place(names, &part.name, cc, at))
                                .is_some()
                            {
                                None
                            } else {
                                search.line(geo, roads, &nodes, source)
                            }
                        }
                        RangeSource::Tiger => {
                            let at = Envelope::point(line_centroid(&nodes));
                            let name = geo.get_string(line.name);
                            roads
                                .named(geo, at, TIGER_COUNTRY, normalized(&mut search.names, &name))
                                .map(|(_, way)| way)
                                .or_else(|| search.line(geo, roads, &nodes, source))
                                .or_else(|| roads.nearest(geo, at, TIGER_COUNTRY, None))
                        }
                    };
                    results.push((i, source, line, parent));
                }
                Ok(results)
            },
            |(i, source, line, parent)| {
                let count = &mut counts[usize::from(source == RangeSource::Tiger)];
                count.read += 1;
                if let Some(w) = parent {
                    let road = &roads.rows[w as usize];
                    links.push(
                        &[],
                        [road.group, road.ordinal, i, line.start_number, line.end_number, line.interpolation.into()],
                    )?;
                    count.linked += 1;
                }
                Ok(())
            },
        )?;
    }
    let mut merged = links.finish()?.merge(tmp, "interpolation-links-merge")?;
    let mut table = TableWriter::new(out, "addr.ip", tmp)?;
    let mut group = None;
    let mut key = Vec::new();
    let mut bytes = Vec::new();
    let mut previous = 0;
    while let Some([g, ordinal, line, start, end, kind]) = merged.next(&mut key)? {
        if group != Some(g) {
            table.begin(&[g])?;
            group = Some(g);
            previous = 0;
        }
        // A street's lines are sorted, and a range is short beside its numbers.
        bytes.clear();
        varint::put(&mut bytes, ordinal.into());
        varint::put(&mut bytes, varint::signed(i64::from(line) - i64::from(previous)));
        varint::put(&mut bytes, start.into());
        varint::put(&mut bytes, varint::signed(i64::from(end) - i64::from(start)));
        varint::put(&mut bytes, kind.into());
        table.append(&bytes)?;
        previous = line;
    }
    table.finish(&[NO_DATA], &tmp.join("addr.ip.blob"))?;
    let [osm, tiger] = counts;
    let seconds = start.elapsed().as_secs_f64();
    eprintln!(
        "interpolation links: OSM {}/{} and TIGER {}/{} in {seconds:.2}s",
        osm.linked, osm.read, tiger.linked, tiger.read
    );
    Ok(serde_json::json!({
        "osm": {"rows": osm.read, "linked": osm.linked},
        "tiger": {"rows": tiger.read, "linked": tiger.linked},
        "seconds": seconds,
    }))
}

#[derive(Clone, Copy, Default)]
struct LinkCount {
    read: u32,
    linked: u32,
}

#[derive(Default)]
struct ParentSearch {
    names: HashMap<String, String>,
    seen: std::collections::HashSet<u32>,
    road: Vec<NodeCoord>,
}

impl ParentSearch {
    fn named(&mut self, geo: &Index, roads: &Roads, at: Envelope, cc: [u8; 2], address: &Place) -> Option<u32> {
        address
            .address
            .iter()
            .filter(|part| part.kind == "street")
            .filter_map(|part| roads.named(geo, at, cc, normalized(&mut self.names, &part.name)))
            .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
            .map(|(_, way)| way)
    }

    fn line(&mut self, geo: &Index, roads: &Roads, line: &[NodeCoord], source: RangeSource) -> Option<u32> {
        let ways = geo.streets.as_ref()?;
        let tiger = source == RangeSource::Tiger;
        let reaches = if tiger { TIGER_PARALLEL_REACHES_DEG } else { &[OSM_LINE_REACH_DEG] };
        let at = Envelope(bounds(line).map(f64::from));
        let samples = [
            Envelope::point(point(line[0])),
            Envelope::point(query_server::line_middle(line)?),
            Envelope::point(point(*line.last()?)),
        ];
        self.seen.clear();
        let mut best = None;
        let mut last = reaches.len() - 1;
        for (way, r) in roads.near_line(at, reaches[last]) {
            if (tiger && r.cc != TIGER_COUNTRY) || (!tiger && r.rank != STREET_RANK) || !self.seen.insert(way) {
                continue;
            }
            if at.gap(Envelope(r.bounds.map(f64::from))) > reaches[last] || !ways.way(way, &mut self.road) {
                continue;
            }
            let gap = line_distance(line, &self.road);
            let reach = reaches[..=last].partition_point(|&radius| radius < gap);
            if reach > last {
                continue;
            }
            // PostGIS calls these ST_LineString, so osmline's ST_Line branch is never taken.
            let score = if tiger { samples.iter().map(|p| point_distance(*p, &self.road)).sum() } else { gap };
            let candidate = (reach, score, way);
            if best.is_none_or(|previous| candidate < previous) {
                best = Some(candidate);
                last = reach;
            }
        }
        best.map(|(_, _, way)| way)
    }
}

fn point(n: NodeCoord) -> Point {
    (n.lat.into(), n.lng.into())
}

fn point_distance(p: Envelope, line: &[NodeCoord]) -> f64 {
    line.windows(2).map(|edge| p.segment(edge)).fold(f64::INFINITY, f64::min)
}

fn line_distance(a: &[NodeCoord], b: &[NodeCoord]) -> f64 {
    let mut best = f64::INFINITY;
    for a in a.windows(2) {
        for b in b.windows(2) {
            let a = [point(a[0]), point(a[1])];
            let b = [point(b[0]), point(b[1])];
            if crosses(a, b) {
                return 0.0;
            }
            for (u, v) in [(a, b), (b, a)] {
                best = best.min(Envelope::point(u[0]).edge(v[0], v[1]));
                best = best.min(Envelope::point(u[1]).edge(v[0], v[1]));
            }
        }
    }
    best
}

fn crosses([a, b]: [Point; 2], [c, d]: [Point; 2]) -> bool {
    let orient = |p: Point, q: Point, r: Point| (q.0 - p.0) * (r.1 - p.1) - (q.1 - p.1) * (r.0 - p.0);
    let opposite = |x: f64, y: f64| (x < 0.0 && y > 0.0) || (x > 0.0 && y < 0.0);
    // Touching or collinear segments are handled by the endpoint distances.
    opposite(orient(a, b, c), orient(a, b, d)) && opposite(orient(c, d, a), orient(c, d, b))
}
