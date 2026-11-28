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
                    let named = filing::line_cells(&nodes, STREET_LINK_REACH_DEG);
                    let nearby = filing::line_cells(&nodes, ROAD_GRID_DEG);
                    done.push((w, r.name, chain, extra, bounds(&nodes), named, nearby));
                }
                Ok(done)
            },
            |(w, name_id, chain, extra, bounds, named, nearby)| {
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
                analysis_key.clear();
                analysis_key.extend(cc);
                for &(k, v) in &tags {
                    for part in [k, v] {
                        varint::put(&mut analysis_key, part.len() as u64);
                        analysis_key.extend(part.as_bytes());
                    }
                }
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
                for &k in &roads.names[analysis as usize] {
                    let key = roads.terms.get(k);
                    if key[0] == T::Word as u8 {
                        roads.gazetteer.add_name(token(key), &named, w, cc);
                    }
                }
                roads.gazetteer.add_geometry(&nearby, w);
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
        roads.gazetteer.finish_names();
        drop(analyses);
        let mut sorted = sort.finish()?.merge(tmp, "way-groups-merge")?;
        let mut table = TableWriter::new(out, "addr.ways", tmp)?;
        let (mut key, mut last, mut buf) = (Vec::new(), Vec::new(), Vec::new());
        let mut origin = [0u32; 2];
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
            let size = roads.group_sizes.last_mut().unwrap();
            road.ordinal = *size;
            *size += 1;
            varint::put(&mut buf, (w - previous_way).into());
            previous_way = w;
            for (i, coord) in road.bounds.into_iter().enumerate() {
                let bits = coord.to_bits();
                let axis = i % origin.len();
                if first && i < origin.len() {
                    buf.extend(bits.to_le_bytes());
                } else {
                    let delta = bits.wrapping_sub(origin[axis]) as i32;
                    varint::put(&mut buf, ((delta << 1 ^ (delta >> (i32::BITS - 1))) as u32).into());
                }
                if i < origin.len() {
                    origin[axis] = bits;
                }
            }
            let extra = roads.exceptions.get(&w).map(Vec::as_slice).unwrap_or_default();
            varint::put(&mut buf, extra.len() as u64);
            for &s in extra {
                varint::put(&mut buf, s.into());
            }
            table.append(&buf)?;
        }
        table.finish(&[], &tmp.join("addr.ways.blob"))?;
        Ok(roads)
    }
}
