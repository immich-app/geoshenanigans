use super::*;
#[derive(Clone, Default)]
pub(super) struct Road {
    pub chain: u32,
    pub group: u32,
    pub ordinal: u32,
    pub analysis: u32,
    pub bounds: [f32; 4],
    pub cc: [u8; 2],
    pub rank: u8,
}
#[derive(Default)]
pub(super) struct Roads {
    pub rows: Vec<Road>,
    pub exceptions: HashMap<u32, Vec<u32>>,
    pub groups: Vec<u32>,
    pub group_sizes: Vec<u32>,
    pub terms: Pool<Vec<u8>>,
    pub names: Vec<Vec<u32>>,
    pub chains: Pool<Vec<u32>>,
    pub gazetteer: Gazetteer,
}
pub(crate) fn bounds(nodes: &[NodeCoord]) -> [f32; 4] {
    nodes.iter().fold([f32::INFINITY, f32::INFINITY, f32::NEG_INFINITY, f32::NEG_INFINITY], |b, n| {
        [b[0].min(n.lat), b[1].min(n.lng), b[2].max(n.lat), b[3].max(n.lng)]
    })
}
impl Roads {
    pub fn make(geo: &Index, set: &Path, out: &Path, tmp: &Path, budget: usize, threads: usize) -> io::Result<Self> {
        let ways = geo.streets.as_ref();
        let count = ways.map_or(0, |w| w.count());
        let tags = column(set, "street_tags.host", count)?;
        let osm = OsmRows::open(&set.join("street_ways.osm_ids"), count)?;
        if count != 0 && osm.is_none() {
            return Err(invalid("missing street OSM row map"));
        }
        let mut roads = Self::default();
        let mut sort = ExternalSort::new(budget, tmp, "way-groups".into())?;
        let mut analyses = HashMap::<Vec<u8>, u32>::new();
        let mut analysis_key = Vec::new();
        let mut types = Pool::default();
        roads.rows.resize(count as usize, Road { group: NO_DATA, ..Road::default() });
        batches::scan(
            count,
            threads,
            || Ok(AddrChains::new(geo)),
            |points, range| {
                let mut done = Vec::new();
                let mut nodes = Vec::new();
                let ways = ways.unwrap();
                for w in range {
                    if osm.as_ref().and_then(|m| m.get(w)).is_none() {
                        continue;
                    }
                    let Some(r) = ways.row(w) else { continue };
                    if r.name == NO_DATA || !ways.way(w, &mut nodes) || nodes.is_empty() {
                        continue;
                    }
                    let middle = query_server::line_middle(&nodes).unwrap();
                    let chain = points.get(middle.0, middle.1);
                    let mut extra = BTreeSet::new();
                    for n in &nodes {
                        let here = points.get(n.lat.into(), n.lng.into());
                        if here != chain {
                            extra.extend(
                                here.into_iter().filter_map(|v| v.checked_sub(1)).filter(|s| !chain.contains(&(s + 1))),
                            );
                        }
                    }
                    done.push((w, r.name, chain, extra, bounds(&nodes)));
                }
                Ok(done)
            },
            |(w, name_id, chain, extra, bounds)| {
                let cc = cc_of(geo, &chain);
                let b = bundle(tags.as_ref(), w)?;
                let b = b.as_ref().ok_or_else(|| invalid(format!("street {w} lacks highway type")))?;
                let typ = b.get("highway").ok_or_else(|| invalid(format!("street {w} lacks highway type")))?;
                let highway = types.intern(typ.to_owned());
                let display = geo.get_string(name_id);
                let name = b.get("name").unwrap_or(&display);
                if name.is_empty() {
                    return Ok(());
                }
                if let Some(value) = b.get("_road_members") {
                    for node in value.split(',') {
                        let id = node.parse::<u64>().map_err(|e| invalid(format!("street {w}: {e}")))?;
                        roads.gazetteer.members.entry(id).or_insert(w);
                    }
                }
                let tags = way_name_tags(b, &display);
                way_name_key(&mut analysis_key, cc, &tags);
                let analysis = if let Some(&id) = analyses.get(&analysis_key) {
                    id
                } else {
                    let keys = name_keys(&Place::from_tags(tags).sanitized(&cc_string(cc)));
                    let id = roads.names.len() as u32;
                    roads.names.push(keys.into_iter().map(|k| roads.terms.intern(k)).collect());
                    analyses.insert(analysis_key.clone(), id);
                    id
                };
                let rank = street_rank(typ);
                let extra: Vec<_> = extra
                    .into_iter()
                    .filter(|&s| geo.admin_polygon(s).is_some_and(|p| p.rank_address > 0 && p.rank_address < rank))
                    .collect();
                if !extra.is_empty() {
                    roads.exceptions.insert(w, extra);
                }
                let chain = roads.chains.intern(chain);
                roads.rows[w as usize] = Road { analysis, chain, group: NO_DATA, ordinal: 0, rank, cc, bounds };
                let pc = geo.way_postcodes.as_ref().and_then(|c| c.get(w)).unwrap_or(NO_DATA);
                let mut key = chain.to_be_bytes().to_vec();
                key.extend(highway.to_be_bytes());
                key.extend(name.as_bytes());
                key.push(0);
                if pc != NO_DATA {
                    key.extend(geo.get_string(pc).as_bytes());
                }
                sort.push(&key, [w, highway])
            },
        )?;
        drop(analyses);
        let mut sorted = sort.finish()?.merge(tmp, "way-groups-merge")?;
        let mut table = TableWriter::new(out, "addr.ways", tmp)?;
        let (mut key, mut last, mut buf) = (Vec::new(), Vec::new(), Vec::new());
        let mut origin = [0u32; 2];
        let mut corners = Vec::new();
        let mut previous_way = 0;
        while let Some([w, highway]) = sorted.next(&mut key)? {
            buf.clear();
            let first = last != key;
            if first {
                roads.groups.push(w);
                roads.group_sizes.push(0);
                table.begin(&[])?;
                let typ = types.get(highway);
                if let Some(code) = HIGHWAY_TYPES.iter().position(|&v| v == typ) {
                    varint::put(&mut buf, code as u64 + 1);
                } else {
                    varint::put(&mut buf, 0);
                    varint::put(&mut buf, typ.len() as u64);
                    buf.extend(typ.as_bytes());
                }
                previous_way = 0;
                last.clone_from(&key);
            }
            let road = &mut roads.rows[w as usize];
            road.group = roads.groups.len() as u32 - 1;
            if first {
                // A group's first corner is a difference from its block's first one.
                if (road.group as usize).is_multiple_of(CORNER_BLOCK_GROUPS) {
                    for (axis, coord) in road.bounds[..origin.len()].iter().enumerate() {
                        corners.extend(coord.to_bits().to_le_bytes());
                        origin[axis] = coord.to_bits();
                    }
                }
                let base = corners.len() - 2 * size_of::<u32>();
                for (axis, b) in corners[base..].chunks_exact(size_of::<u32>()).enumerate() {
                    origin[axis] = u32::from_le_bytes(b.try_into().unwrap());
                }
            }
            let size = roads.group_sizes.last_mut().unwrap();
            road.ordinal = *size;
            *size += 1;
            let extra = roads.exceptions.get(&w).map(Vec::as_slice).unwrap_or_default();
            // Few ways meet an area outside their chain: the slot's low bit says one does.
            varint::put(&mut buf, (u64::from(w - previous_way) << 1) | u64::from(!extra.is_empty()));
            previous_way = w;
            for (i, coord) in road.bounds.into_iter().enumerate() {
                let bits = coord.to_bits();
                let axis = i % origin.len();
                let delta = bits.wrapping_sub(origin[axis]) as i32;
                varint::put(&mut buf, ((delta << 1 ^ (delta >> (i32::BITS - 1))) as u32).into());
                if i < origin.len() {
                    origin[axis] = bits;
                }
            }
            if !extra.is_empty() {
                varint::put(&mut buf, extra.len() as u64);
                for &s in extra {
                    varint::put(&mut buf, s.into());
                }
            }
            table.append(&buf)?;
        }
        table.finish(&[], &tmp.join("addr.ways.blob"))?;
        std::fs::write(out.join(STREET_CORNERS), corners)?;
        let mut aliases = vec![0u8; roads.groups.len().div_ceil(u8::BITS as usize)];
        for road in roads.rows.iter().filter(|r| r.group != NO_DATA) {
            let group = road.group as usize;
            if road.analysis != roads.rows[roads.groups[group] as usize].analysis {
                aliases[group / u8::BITS as usize] |= 1 << (group % u8::BITS as usize);
            }
        }
        roads.write_alias_members(out, &aliases)?;
        std::fs::write(out.join(STREET_ALIASES), aliases)?;
        roads.index_geometry(geo, threads);
        Ok(roads)
    }

    fn write_alias_members(&self, out: &Path, mixed: &[u8]) -> io::Result<()> {
        use std::{collections::BTreeMap, io::Write};
        let mut groups = BTreeMap::<u32, Vec<(u32, u32)>>::new();
        for (way, road) in self.rows.iter().enumerate().filter(|(_, r)| r.group != NO_DATA) {
            let group = road.group as usize;
            if mixed[group / u8::BITS as usize] & (1 << (group % u8::BITS as usize)) != 0 {
                groups.entry(road.group).or_default().push((way as u32, road.analysis));
            }
        }
        let mut terms =
            crate::build::fst_writer::FstWriter::new(super::super::write::writer(&out.join(STREET_ALIAS_TERMS))?)?;
        let mut rows = super::super::write::writer(&out.join(STREET_ALIAS_WAYS))?;
        let mut offset = 0u64;
        for (group, ways) in groups {
            let mut members = BTreeMap::<Vec<u8>, Vec<u32>>::new();
            for &(way, analysis) in &ways {
                for &t in &self.names[analysis as usize] {
                    let key = self.terms.get(t);
                    let mut lookup = group.to_be_bytes().to_vec();
                    lookup.push(key[0]);
                    lookup.extend(token(key).as_bytes());
                    let list = members.entry(lookup).or_default();
                    if list.last() != Some(&way) {
                        list.push(way);
                    }
                }
            }
            // Every sibling already occurs in the group posting for a common spelling.
            for (key, list) in members.into_iter().filter(|(_, v)| v.len() != ways.len()) {
                terms.insert(key, offset)?;
                rows.write_all(&(list.len() as u32).to_le_bytes())?;
                for &w in &list {
                    rows.write_all(&w.to_le_bytes())?;
                }
                offset += ((list.len() + 1) * size_of::<u32>()) as u64;
            }
        }
        terms.finish()?.flush()?;
        rows.flush()
    }
}
