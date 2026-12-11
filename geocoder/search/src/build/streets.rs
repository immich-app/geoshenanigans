//! Full-profile street groups and the per-way parent search. The middle point supplies
//! the group chain, while every vertex can add lower-ranked parents to that way.
mod chains;
mod filing;
mod heads;
mod ways;
use crate::index::streets::spatial::BlockBounds;
use chains::AddrChains;
pub(crate) use ways::bounds;
use ways::{Road, Roads};
mod address_tags;
mod batches;
#[path = "interp.rs"]
mod interp;
mod numbers;
mod objects;
use super::{
    chains::PointChains,
    sources::{with_kept, CoreRecords, OsmRows, SourceRow},
    terms::{self, Occurrence},
    write::{EntityWriter, TableWriter},
    BuildOpts,
};
use crate::{
    constants::*,
    dataset::host_tags,
    index::{
        entities::{EntityKind as K, EntityRef as E, OsmRef},
        invalid,
        terms::TermKind as T,
        Sub,
    },
    model::default_importance_units,
    sort::ExternalSort,
    tags::{TagBlob, TagBundle},
    text::{
        normalize::{name_normalized, transliterated},
        sanitize::Place,
        variants::Variants,
    },
    varint,
};
pub(crate) use filing::Envelope;
use filing::{Gazetteer, Parent};
use numbers::Numbers;
use objects::{Carrier, Objects};
use query_server::{Index, NodeCoord, NO_DATA};
use std::{
    collections::{BTreeSet, HashMap},
    hash::Hash,
    io,
    path::Path,
    sync::Arc,
};

struct Pool<T> {
    ids: HashMap<Arc<T>, u32>,
    values: Vec<Arc<T>>,
}
impl<T: Eq + Hash> Default for Pool<T> {
    fn default() -> Self {
        Self { ids: HashMap::new(), values: Vec::new() }
    }
}
impl<T: Eq + Hash> Pool<T> {
    fn intern(&mut self, value: T) -> u32 {
        if let Some(id) = self.ids.get(&value) {
            return *id;
        }
        let id = self.values.len() as u32;
        let value = Arc::new(value);
        self.values.push(value.clone());
        self.ids.insert(value, id);
        id
    }
    fn get(&self, id: u32) -> &T {
        &self.values[id as usize]
    }
}
fn entity(kind: K, row: u32) -> io::Result<E> {
    E::new(kind, row).ok_or_else(|| invalid("record exceeds entity table"))
}
fn bundle(blob: Option<&TagBlob>, row: u32) -> io::Result<Option<TagBundle<'_>>> {
    let Some(blob) = blob else { return Ok(None) };
    match blob.get(row) {
        Some(s) if s.is_empty() => Ok(None),
        Some(s) => TagBundle::parse(s).map(Some).ok_or_else(|| invalid(format!("invalid tag bundle at row {row}"))),
        None => Err(invalid(format!("unreadable tag blob at row {row}"))),
    }
}
pub(crate) fn column(set: &Path, name: &str, rows: u32) -> io::Result<Option<TagBlob>> {
    if rows == 0 && !set.join(name).try_exists()? {
        return Ok(None);
    }
    let blob = host_tags(&set.join(name)).map_err(|e| invalid(format!("{name}: {e}")))?;
    if blob.count() != rows {
        return Err(invalid(format!("{name}: expected {rows} rows, found {}", blob.count())));
    }
    Ok(Some(blob))
}
pub(crate) fn cc_string(cc: [u8; 2]) -> String {
    std::str::from_utf8(&cc).unwrap_or("").trim_matches('\0').to_ascii_lowercase()
}
pub(crate) fn way_name_tags<'a>(bundle: &'a TagBundle, display: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut values: Vec<_> = bundle.iter().filter(|(k, _)| *k != "highway" && !k.starts_with('_')).collect();
    if !values.iter().any(|(_, s)| *s == display) {
        values.push(("name", display));
    }
    values
}
pub(crate) fn way_name_key(dst: &mut Vec<u8>, cc: [u8; 2], tags: &[(&str, &str)]) {
    dst.clear();
    dst.extend(cc);
    for &(k, v) in tags {
        for part in [k, v] {
            varint::put(dst, part.len() as u64);
            dst.extend(part.as_bytes());
        }
    }
}
pub(crate) fn way_keys(bundle: &TagBundle, display: &str, cc: [u8; 2]) -> Vec<Vec<u8>> {
    name_keys(&Place::from_tags(way_name_tags(bundle, display)).sanitized(&cc_string(cc)))
}
fn raw_token(name: &str) -> String {
    transliterated(&name_normalized(name))
}
fn cc_of(geo: &Index, tuple: &[u32]) -> [u8; 2] {
    tuple
        .iter()
        .find_map(|s| {
            s.checked_sub(1)
                .and_then(|i| geo.admin_polygon(i))
                .filter(|a| a.admin_level == COUNTRY_LEVEL)
                .and_then(|a| query_server::country_code_bytes(a.country_code))
        })
        .unwrap_or_default()
        .map(|c| c.to_ascii_lowercase())
}
fn ranked(geo: &Index, tuple: &[u32], rank: u8) -> Vec<u32> {
    tuple
        .iter()
        .filter_map(|s| s.checked_sub(1))
        .filter(|&s| geo.admin_polygon(s).is_some_and(|p| p.rank_address > 0 && p.rank_address < rank))
        .collect()
}
pub(crate) fn name_keys(place: &Place) -> Vec<Vec<u8>> {
    let mut keys = BTreeSet::new();
    for n in &place.names {
        for s in Variants::get().spellings(&name_normalized(&n.name), n.language) {
            keys.insert(terms::key(T::Word, &s.token, &s.word, &s.lookup, None));
            for w in s.token.split_whitespace() {
                keys.insert(terms::key(T::Partial, w, w, w, None));
            }
        }
    }
    keys.into_iter().collect()
}
pub(crate) fn token(key: &[u8]) -> &str {
    std::str::from_utf8(key[1..].split(|&b| b == 0).next().unwrap()).unwrap()
}
pub(crate) fn street_rank(typ: &str) -> u8 {
    match typ {
        "service" | "cycleway" | "path" | "footway" | "steps" | "bridleway" | "motorway_link" | "primary_link"
        | "trunk_link" | "secondary_link" | "tertiary_link" => MINOR_STREET_RANK,
        _ => STREET_RANK,
    }
}
struct CoreNames<'a> {
    records: CoreRecords<'a>,
    labels: crate::index::areas::AreaRanges,
    keys: HashMap<E, Vec<Vec<u8>>>,
}
impl CoreNames<'_> {
    fn keys(&mut self, e: E) -> &[Vec<u8>] {
        if self.keys.len() >= ADDRESS_TILE_CACHE {
            self.keys.clear();
        }
        self.keys.entry(e).or_insert_with(|| {
            // A part the builder leaves out of search is no entity, but its names cover what lies in
            // it as its kept part's do.
            let row =
                if e.kind() == K::Area { SourceRow::area(self.records.geo, e.record()) } else { self.records.row(e) };
            let Some(row) = row else { return Vec::new() };
            let geo = self.records.geo;
            let cc = (e.kind() == K::Area)
                .then(|| self.labels.label(e.record()))
                .flatten()
                .and_then(|v| v.country)
                .or_else(|| row.country())
                .or_else(|| row.point(geo).and_then(|p| geo.find_admin(p.0, p.1).country_code));
            let name = geo.get_string(row.name_id());
            let own =
                (e.kind() == K::Area).then(|| geo.admin_own_name(e.record())).flatten().map(|id| geo.get_string(id));
            let bundle = self.records.tags(e);
            let mut tags: Vec<_> = bundle.iter().flat_map(|b| b.iter()).collect();
            for s in std::iter::once(name.as_ref()).chain(own.as_deref()) {
                if !s.is_empty() && !tags.iter().any(|(_, v)| *v == s) {
                    tags.push(("name", s));
                }
            }
            name_keys(&Place::from_tags(tags).sanitized(&cc_string(cc.unwrap_or_default())))
        })
    }
    fn partials(&mut self, e: E) -> Vec<String> {
        self.keys(e).iter().filter(|k| k[0] == T::Partial as u8).map(|k| token(k).to_owned()).collect()
    }
}
struct Emissions {
    rows: ExternalSort<[u32; 3]>,
    keys: Pool<Vec<u8>>,
    entities: ExternalSort<[u32; 1]>,
    counts: HashMap<(Sub, u32), [u32; 2]>,
    coverage: HashMap<Vec<u32>, u32>,
    parents: ExternalSort<[u32; 3]>,
}
impl Emissions {
    fn add(&mut self, e: E, tuple: &[u32]) -> io::Result<()> {
        let key: Vec<_> = tuple.iter().flat_map(|v| v.to_be_bytes()).collect();
        self.entities.push(&key, [e.packed()])
    }
    fn term(&mut self, e: E, k: Vec<u8>, importance: u32, named: bool) -> io::Result<()> {
        let sub = if e.kind() == K::Poi { Sub::AddrX } else { Sub::Addr };
        let key = self.keys.intern(k);
        self.term_id(e, sub, key, importance, named)
    }
    fn term_id(&mut self, e: E, sub: Sub, key: u32, importance: u32, named: bool) -> io::Result<()> {
        if named {
            self.counts.entry((sub, key)).or_default()[0] += 1;
        }
        self.rows.push(&[], [e.packed(), key, importance])
    }
    fn address_word(&mut self, e: E, w: &str, imp: u32) -> io::Result<()> {
        let sub = if e.kind() == K::Poi { Sub::AddrX } else { Sub::Addr };
        for ty in [T::AddressWord, T::Partial] {
            let key = self.keys.intern(terms::key(ty, w, w, w, None));
            self.counts.entry((sub, key)).or_default()[1] += 1;
            if ty == T::AddressWord {
                self.rows.push(&[], [e.packed(), key, imp])?;
            }
        }
        Ok(())
    }
    fn cover(&mut self, mut slots: Vec<u32>) {
        slots.sort_unstable();
        slots.dedup();
        *self.coverage.entry(slots).or_default() += 1;
    }
}
fn hkeys(canonical: &str) -> Vec<Vec<u8>> {
    let spellings = crate::text::housenumber::variants(canonical);
    spellings.iter().map(|s| terms::key(T::HouseNumber, s, canonical, &spellings[0], None)).collect()
}

pub(super) fn build(
    geo: &Index,
    set: &Path,
    out: &Path,
    tmp: &Path,
    opts: &BuildOpts,
    core_n: u32,
) -> io::Result<serde_json::Value> {
    let start = std::time::Instant::now();
    let budget = (opts.mem_mb << 20) / NUMBER_OF_ADDR_SORTS;
    write_numeric_refs(set, out)?;
    let mut points = AddrChains::new(geo);
    let mut roads = Roads::make(geo, set, out, tmp, budget, opts.threads)?;
    let road_s = start.elapsed().as_secs_f64();
    eprintln!("address road groups: {} in {road_s:.2}s", roads.groups.len());
    let open_names = || -> io::Result<CoreNames> {
        Ok(CoreNames {
            records: CoreRecords::for_build(geo, set, crate::profile::Profile::Full)?,
            labels: crate::index::areas::AreaRanges::open(out, core_n, crate::profile::Profile::Full)?,
            keys: HashMap::new(),
        })
    };
    let lookup = address_tags::NameLookup::open(out, core_n, geo)?;
    let links = interp::build(geo, set, out, tmp, opts, &roads, || {
        Ok((open_names()?, address_tags::AreaMatches::new(&lookup)))
    })?;
    let filing_start = std::time::Instant::now();
    let mut names = open_names()?;
    let addr_count = geo.addrs.as_ref().map_or(0, |a| a.count());
    let poi_count = names.records.sizes[K::Poi as usize];
    let address_tags = column(set, "addr_tags.host", addr_count)?;
    let poi_tags = column(set, "poi_addr.host", poi_count)?;
    let address_osm = OsmRows::open(&set.join("addr_points.osm_ids"), addr_count)?;
    let poi_osm = OsmRows::open(&set.join("poi_rows.osm_ids"), poi_count)?;
    if (addr_count > 0 && address_osm.is_none()) || (poi_count > 0 && poi_osm.is_none()) {
        return Err(invalid("missing address or POI OSM row map"));
    }
    let mut poi_objects = HashMap::<OsmRef, u32>::new();
    let mut core_ids = names.records.sizes.map(|n| vec![NO_DATA; n as usize]);
    let rows = crate::index::map(&tmp.join("records"))?;
    let mut cross = ExternalSort::<Occurrence>::new(budget, tmp, "cross-postings".into())?;
    let category_postings = write_categories(geo, set, out, tmp, &rows, &mut cross, budget)?;
    for b in rows.chunks_exact(CORE_RECORD_BYTES) {
        let e = E::unpack(crate::index::number(b, 0).unwrap()).unwrap();
        let id = crate::index::number(b, 4).unwrap();
        core_ids[e.kind() as usize][e.record() as usize] = id;
        if e.kind() == K::Poi {
            if let Some(osm) = poi_osm.as_ref().and_then(|m| m.get(e.record())) {
                poi_objects.entry(osm).or_insert(e.record());
            }
        }
    }
    // The way pass already assigned each spelling an ID. Filing only reads its forward table.
    let keys = Pool { ids: std::mem::take(&mut roads.terms.ids), values: roads.terms.values.clone() };
    let mut emit = Emissions {
        rows: ExternalSort::fixed(budget, tmp, "address-terms".into())?,
        keys,
        entities: ExternalSort::new(budget, tmp, "address-entities".into())?,
        counts: HashMap::new(),
        coverage: HashMap::new(),
        parents: ExternalSort::fixed(budget, tmp, "filed".into())?,
    };
    for (group, &first) in roads.groups.iter().enumerate() {
        let road = &roads.rows[first as usize];
        emit.add(entity(K::Street, group as u32)?, roads.chains.get(road.chain))?;
    }
    let mut uses = vec![0u32; roads.names.len()];
    for (w, r) in roads.rows.iter().enumerate().filter(|(_, r)| r.group != NO_DATA) {
        let mut slots = ranked(geo, roads.chains.get(r.chain), r.rank);
        if let Some(ex) = roads.exceptions.get(&(w as u32)) {
            slots.extend(ex);
        }
        emit.cover(slots);
        let e = entity(K::Street, r.group)?;
        let first = roads.groups[r.group as usize] as usize;
        uses[r.analysis as usize] += 1;
        if w == first || r.analysis != roads.rows[first].analysis {
            for &k in &roads.names[r.analysis as usize] {
                emit.rows.push(&[], [e.packed(), k, default_importance_units(r.rank)])?;
            }
        }
    }
    // Group postings share names, but the frequency includes each constituent way.
    for (keys, count) in roads.names.iter().zip(uses) {
        for &k in keys {
            emit.counts.entry((Sub::Addr, k)).or_default()[0] += count;
        }
    }
    let heads = heads::Heads::new(&roads, &emit.counts);
    let mut numbers = Numbers::new(tmp, budget)?;
    let core_chains = crate::index::chains::ChainTable::open(out, core_n)?;
    let mut joined = vec![NO_DATA; poi_count as usize];
    let mut relation_rows = HashMap::new();
    if let Some(map) = &address_osm {
        for i in 0..addr_count {
            if let Some(osm) = map.get(i) {
                if let Some(&poi) = poi_objects.get(&osm) {
                    let owner = &mut joined[poi as usize];
                    if *owner == NO_DATA {
                        *owner = i;
                    }
                }
                if osm.kind == crate::index::entities::OsmKind::Relation {
                    relation_rows.entry(osm.id).or_insert(i);
                }
            }
        }
    }
    let setup = || Ok(Objects::new(geo, &roads, open_names()?, &core_chains, &core_ids, &lookup));
    let mut emit_object = |row: objects::Prepared| row.emit(&mut emit, &mut numbers);
    if let Some(addrs) = &geo.addrs {
        batches::scan(
            addr_count,
            opts.threads,
            setup,
            |objects, range| {
                let mut done = Vec::new();
                let mut footprint = Vec::new();
                let mut result: io::Result<()> = Ok(());
                addrs.for_ids(range, |i, r| {
                    if result.is_err() {
                        return;
                    }
                    result = (|| {
                        let Some(osm) = address_osm.as_ref().and_then(|m| m.get(i)) else { return Ok(()) };
                        if osm.kind == crate::index::entities::OsmKind::Relation
                            && relation_rows.get(&osm.id) != Some(&i)
                        {
                            return Ok(());
                        }
                        let poi = poi_objects.get(&osm).copied();
                        if poi.is_some_and(|p| joined[p as usize] != i) {
                            return Ok(());
                        }
                        let e = if let Some(p) = poi { entity(K::Poi, p)? } else { entity(K::Address, i)? };
                        let b = bundle(address_tags.as_ref(), i)?;
                        let pb = poi.map(|p| bundle(poi_tags.as_ref(), p)).transpose()?.flatten();
                        let mut tags: Vec<_> = b.iter().flat_map(|b| b.iter()).collect();
                        for (k, v) in pb.iter().flat_map(|b| b.iter()) {
                            if !tags.iter().any(|(key, _)| *key == k) {
                                tags.push((k, v));
                            }
                        }
                        let outline = (r.is_building() && addrs.footprint(&r, &mut footprint) && !footprint.is_empty())
                            .then(|| Envelope(bounds(&footprint).map(f64::from)));
                        let number = geo.get_string(r.housenumber_id);
                        let street = geo.get_string(r.street_id);
                        let carrier = Carrier {
                            osm: Some(osm),
                            record: e,
                            address: Some(i),
                            point: (r.lat.into(), r.lng.into()),
                            nearest: (r.parent_way_id != NO_DATA).then_some(r.parent_way_id),
                            outline,
                            tags,
                            fallback_number: &number,
                            fallback_street: &street,
                        };
                        done.extend(objects.prepare(carrier)?);
                        Ok(())
                    })();
                });
                result?;
                Ok(done)
            },
            &mut emit_object,
        )?;
    }
    batches::scan(
        poi_count,
        opts.threads,
        setup,
        |objects, range| {
            let mut done = Vec::new();
            for i in range {
                let e = entity(K::Poi, i)?;
                if joined[i as usize] != NO_DATA || core_ids[K::Poi as usize][i as usize] == NO_DATA {
                    continue;
                }
                let Some(p) = geo.poi_record(i) else { continue };
                let b = bundle(poi_tags.as_ref(), i)?;
                let tags = b.iter().flat_map(|b| b.iter()).collect();
                let outline = geo.poi_verts(&p).filter(|v| !v.is_empty()).map(|v| Envelope(bounds(&v).map(f64::from)));
                done.extend(objects.prepare(Carrier {
                    osm: poi_osm.as_ref().and_then(|m| m.get(i)),
                    record: e,
                    address: None,
                    point: (p.lat.into(), p.lng.into()),
                    nearest: None,
                    outline,
                    tags,
                    fallback_number: "",
                    fallback_street: "",
                })?);
            }
            Ok(done)
        },
        emit_object,
    )?;
    drop(poi_objects);
    drop(relation_rows);
    drop(joined);
    drop(std::mem::take(&mut roads.gazetteer));
    drop(std::mem::take(&mut roads.terms));
    let name_analyses = roads.names.len();
    heads.keep(&mut roads.names);
    drop(std::mem::take(&mut roads.chains));
    let file_s = filing_start.elapsed().as_secs_f64();
    eprintln!("address and POI filing: {file_s:.2}s");
    let mut postcode = |e: E, p: (f64, f64), cc: [u8; 2], value: &str, rank: u8| -> io::Result<()> {
        let country = cc_string(cc);
        let Some(code) = crate::text::postcode::PostcodeFormats::get().formatted(&country, value) else {
            return Ok(());
        };
        let tuple = points.get(p.0, p.1);
        let areas = ranked(geo, &tuple, rank);
        let parent = areas
            .iter()
            .filter_map(|&slot| {
                // A part search leaves out is no entity: Nominatim's parent is the whole object, which
                // the part search keeps stands for.
                let slot = geo.kept_part(slot).unwrap_or(slot);
                let id = core_ids[K::Area as usize][slot as usize];
                let poly = geo.admin_polygon(slot)?;
                let centre = names.labels.label(slot)?;
                if id == NO_DATA
                    || poly.rank_address <= COUNTRY_ADDRESS_RANK
                    || !centre.country.is_some_and(|code| code.eq_ignore_ascii_case(&cc))
                {
                    return None;
                }
                Some((poly.rank_address, (p.0 - centre.point.0).hypot(p.1 - centre.point.1), id))
            })
            .min_by(|a, b| b.0.cmp(&a.0).then(a.1.total_cmp(&b.1)).then(a.2.cmp(&b.2)));
        if let Some((_, _, id)) = parent {
            emit.parents.push(&[], [e.packed(), id, NO_DATA])?;
        }
        emit.cover(areas);
        emit.add(e, &tuple)?;
        let key = terms::key(T::Postcode, &code, &code, &code, Some(&country));
        emit.term(e, key.clone(), default_importance_units(rank), false)?;
        let id = emit.keys.intern(key);
        emit.counts.entry((Sub::Addr, id)).or_default()[0] = 1;
        Ok(())
    };
    if let Some(pc) = &geo.postcode_centroids {
        let mut result: io::Result<()> = Ok(());
        pc.for_rows(0, pc.rows(), |i, r| {
            if result.is_ok() {
                let cc = query_server::country_code_bytes(r.country_code).unwrap_or_default();
                let code = geo.get_string(r.postcode_id);
                result = entity(K::Postcode, i).and_then(|e| {
                    postcode(
                        e,
                        (r.lat.into(), r.lng.into()),
                        cc,
                        &code,
                        crate::index::streets::postcode_rank(cc, &code),
                    )
                });
            }
        });
        result?;
    }
    // One result per postal relation, as Nominatim's one row of its whole geometry: the parts the
    // builder leaves out are no entities, and the part it keeps stands for them (AddrRecords).
    for i in 0..geo.admin_polygon_count() {
        if let Some(a) =
            geo.admin_polygon(i).filter(|a| a.admin_level == query_server::POSTCODE_AREA_LEVEL && !a.secondary_part)
        {
            if let Some(p) = geo.area_centre(&a) {
                let cc = query_server::country_code_bytes(a.country_code)
                    .or_else(|| geo.find_admin(p.0, p.1).country_code)
                    .unwrap_or_default();
                let code = geo.get_string(a.name_id);
                postcode(entity(K::PostalArea, i)?, p, cc, &code, crate::index::streets::postcode_rank(cc, &code))?;
            }
        }
    }
    let number_rows = numbers.finish(&roads.group_sizes, out, tmp)?;
    let mut area_keys = HashMap::new();
    let mut covered = Vec::<u32>::new();
    for (slots, count) in emit.coverage {
        covered.clear();
        for s in slots {
            let area = entity(K::Area, s)?;
            let ids = area_keys
                .entry(s)
                .or_insert_with(|| names.keys(area).iter().map(|k| emit.keys.intern(k.clone())).collect::<Vec<_>>());
            covered.extend_from_slice(ids);
        }
        covered.sort_unstable();
        covered.dedup();
        for &k in &covered {
            emit.counts.entry((Sub::Addr, k)).or_default()[1] += count;
        }
    }
    drop(area_keys);
    write_parents(emit.parents, out, tmp)?;
    let mut key = Vec::new();
    let mut input = emit.entities.finish()?.merge(tmp, "address-chain-merge")?;
    let mut ents = EntityWriter::for_sub(out, tmp, "addr.ent", K::Street)?;
    let mut chains = TableWriter::new(out, "addr.chn", tmp)?;
    let mut ranges = ExternalSort::fixed(budget, tmp, "address-ranges".into())?;
    // An address in a part left out of search is in its kept part too (with_kept).
    let mut ids = HashMap::new();
    let mut last = None;
    let mut parents = Vec::new();
    let mut previous_rank = 0;
    let mut n = 0;
    while let Some([packed]) = input.next(&mut key)? {
        let e = E::unpack(packed).unwrap();
        if last.as_ref() != Some(&key) {
            super::chains::transition(&mut parents, 0, n, &mut ranges)?;
            previous_rank = 0;
            parents.clear();
            let slots: Vec<_> = key
                .chunks_exact(4)
                .map(|b| u32::from_be_bytes(b.try_into().unwrap()))
                .filter_map(|v| v.checked_sub(1))
                .collect();
            let mut blob = Vec::new();
            for s in slots {
                let rank = geo.admin_polygon(s).ok_or_else(|| invalid("missing chain polygon"))?.rank_address;
                parents.extend(with_kept(geo, s).map(|slot| super::chains::Parent { slot, rank, start: None }));
                varint::put(&mut blob, s.into());
            }
            chains.begin(&[n])?;
            chains.append(&blob)?;
            last = Some(key.clone());
        }
        ids.insert(e, n);
        ents.push(n, e)?;
        let rank = match e.kind() {
            K::Postcode | K::PostalArea => postcode_entity_rank(geo, e),
            K::Street => roads.rows[roads.groups[e.record() as usize] as usize].rank,
            _ => POI_SEARCH_RANK,
        };
        if previous_rank != rank {
            super::chains::transition(&mut parents, rank, n, &mut ranges)?;
            previous_rank = rank;
        }
        n += 1;
    }
    super::chains::transition(&mut parents, 0, n, &mut ranges)?;
    heads.write(set, out, tmp, &roads, &ids)?;
    let mut blocks = BlockBounds::new(n);
    let addr_wiki = super::sources::side(&set.join("addr_imp.host"), addr_count)?;
    let addr_raster = super::sources::side(&set.join("addr_raster.host"), addr_count)?;
    let way_count = roads.rows.len() as u32;
    let way_wiki = super::sources::side(&set.join("street_imp.host"), way_count)?;
    let way_raster = super::sources::side(&set.join("street_raster.host"), way_count)?;
    for (&e, &id) in &ids {
        if e.kind() == K::Address {
            let a = geo
                .addrs
                .as_ref()
                .and_then(|a| a.record(e.record()))
                .ok_or_else(|| invalid("missing address point"))?;
            let units =
                crate::index::streets::ranked_importance_units(&addr_wiki, &addr_raster, e.record(), POI_SEARCH_RANK);
            blocks.add_ranked(id, Envelope::point((a.lat.into(), a.lng.into())).0, units);
        }
    }
    for (w, road) in roads.rows.iter().enumerate().filter(|(_, r)| r.group != NO_DATA) {
        let units = crate::index::streets::ranked_importance_units(&way_wiki, &way_raster, w as u32, road.rank);
        blocks.add_ranked(ids[&entity(K::Street, road.group)?], road.bounds.map(f64::from), units);
    }
    blocks.write(&out.join(ADDR_SPATIAL_BLOCKS))?;
    let mut ex_count = 0u64;
    let mut ex_bytes = 0u64;
    for (w, ex) in &roads.exceptions {
        let id = ids[&entity(K::Street, roads.rows[*w as usize].group)?];
        let mut bytes = Vec::new();
        varint::put(&mut bytes, ex.len() as u64);
        for &s in ex {
            for slot in with_kept(geo, s) {
                ranges.push(&[], [slot, id, id + 1])?;
            }
            varint::put(&mut bytes, s.into());
        }
        ex_count += ex.len() as u64;
        ex_bytes += bytes.len() as u64 - 1;
    }
    ents.finish(n, tmp)?;
    chains.finish(&[n], &tmp.join("addr.chn.blob"))?;
    super::counts::write(ranges, out, tmp, "addr.area", geo.admin_polygon_count(), super::counts::AreaDetails::None)?;
    let mut addr = ExternalSort::<Occurrence>::new(budget, tmp, "address-postings".into())?;
    for ((sub, id), [c, a]) in emit.counts {
        let sort = if sub == Sub::Addr { &mut addr } else { &mut cross };
        let k = emit.keys.get(id);
        if c != 0 || k[0] == T::HouseNumber as u8 {
            sort.push(k, terms::statistic(NAME_COUNT_EVENT, c))?;
        }
        if a != 0 {
            sort.push(k, terms::statistic(ADDRESS_COUNT_EVENT, a))?;
        }
    }
    let mut rows = emit.rows.finish()?.merge(tmp, "address-term-merge")?;
    let mut last = None;
    while let Some(row) = rows.next(&mut key)? {
        if last == Some(row) {
            continue;
        }
        last = Some(row);
        let [packed, k, imp] = row;
        let e = E::unpack(packed).unwrap();
        let (sort, id) = if e.kind() == K::Poi {
            (&mut cross, core_ids[e.kind() as usize][e.record() as usize])
        } else {
            (&mut addr, ids[&e])
        };
        sort.push(emit.keys.get(k), terms::occurrence(id, NAME_OCCURRENCE, imp))?;
    }
    let stats = terms::merge(addr.finish()?, out, tmp, Sub::Addr, crate::profile::Profile::Full, None)?;
    let x = terms::merge(cross.finish()?, out, tmp, Sub::AddrX, crate::profile::Profile::Full, None)?;
    Ok(
        serde_json::json!({"entities":n,"groups":roads.groups.len(),"number_rows":number_rows,"interpolations":links,"name_analyses":name_analyses,"terms":stats.terms,"postings":stats.postings,
        "cross_terms":x.terms,"cross_postings":x.postings,"category_postings":category_postings,"ways_with_exceptions":roads.exceptions.len(),"street_exceptions":ex_count,"street_exception_bytes":ex_bytes,"road_s":road_s,"filing_s":file_s,"wall_s":start.elapsed().as_secs_f64(),"vm_hwm_kb":super::vm_hwm_kb()}),
    )
}

fn write_numeric_refs(set: &Path, out: &Path) -> io::Result<()> {
    use std::{collections::BTreeMap, io::Write};
    let mut counts = BTreeMap::<Vec<u8>, u32>::new();
    let path = set.join(NUMERIC_REFS);
    if path.try_exists()? {
        let refs = host_tags(&path).map_err(invalid)?;
        for i in 0..refs.count() {
            let value = refs.get(i).ok_or_else(|| invalid("invalid numeric reference"))?;
            let name = Place::from_tags([("ref", value.as_str())]).sanitized("");
            for key in name_keys(&name) {
                let word = token(&key);
                if word.len() == US_ZIP_DIGITS && word.bytes().all(|c| c.is_ascii_digit()) {
                    *counts.entry(key[..1 + US_ZIP_DIGITS].to_vec()).or_default() += 1;
                }
            }
        }
    }
    let mut dict = super::fst_writer::FstWriter::new(super::write::writer(&out.join(NUMERIC_REF_COUNTS))?)?;
    for (word, count) in counts {
        dict.insert(&word, count.into())?;
    }
    dict.finish()?.flush()
}

fn write_categories(
    geo: &Index,
    set: &Path,
    out: &Path,
    tmp: &Path,
    rows: &[u8],
    cross: &mut ExternalSort<Occurrence>,
    budget: usize,
) -> io::Result<u32> {
    use crate::index::{
        areas::AreaRanges,
        category_points::{band, ordered_float, PointWriter},
        number,
    };
    let records = CoreRecords::for_categories(geo, set)?;
    let areas = AreaRanges::open(out, (rows.len() / CORE_RECORD_BYTES) as u32, crate::profile::Profile::Full)?;
    let mut points = ExternalSort::<[u32; 4]>::new(budget, tmp, "category-points".into())?;
    let mut keys = HashMap::new();
    let mut count = 0;
    let mut blocks = BlockBounds::new((rows.len() / CORE_RECORD_BYTES) as u32);
    for b in rows.chunks_exact(CORE_RECORD_BYTES) {
        let entity = E::unpack(number(b, 0).unwrap()).unwrap();
        let Some(row) = records.row(entity) else { continue };
        let id = number(b, 4).unwrap();
        let (label, cc) = if entity.kind() == K::Area {
            let outer = number(b, 8).filter(|&slot| slot != NO_DATA);
            records.indexed_area(entity, row, outer, &areas)
        } else {
            (None, None)
        };
        let (lat, lon) = label.map(|l| l.point).or_else(|| row.point(geo)).ok_or_else(|| invalid("missing indexed category point"))?;
        blocks.add(id, Envelope::point((lat, lon)).0);
        let cc = cc.unwrap_or_default().map(|v| v.to_ascii_uppercase());
        let imp = records.importance(entity, row, std::str::from_utf8(&cc).unwrap_or(""));
        let (lat, lon) = (lat as f32, lon as f32);
        for category in records.categories(entity, row) {
            if category.class.is_empty() || category.typ.is_empty() {
                continue;
            }
            let (token, key, n) = keys.entry(category).or_insert_with_key(|category| {
                let token = category.key();
                let key = terms::key(T::Category, &token, &token, &token, None);
                (token, key, 0)
            });
            cross.push(key, terms::occurrence(id, NAME_OCCURRENCE, imp))?;
            points.push(
                token.as_bytes(),
                [(band(lat) as u32) ^ COORDINATE_SIGN_BIT, ordered_float(lon), ordered_float(lat), id],
            )?;
            *n += 1;
            count += 1;
        }
    }
    blocks.write(&out.join(CORE_SPATIAL_BLOCKS))?;
    for (_, key, n) in keys.into_values() {
        cross.push(&key, terms::statistic(NAME_COUNT_EVENT, n))?;
    }
    let mut points = points.finish()?.merge(tmp, "category-point-merge")?;
    let mut table = TableWriter::new(out, CATEGORY_POINTS, tmp)?;
    let mut directory =
        fst::MapBuilder::new(super::write::writer(&out.join(CATEGORY_DIRECTORY))?).map_err(io::Error::other)?;
    let (mut category, mut previous) = (Vec::new(), Vec::new());
    let mut partition = 0u64;
    let mut writer = PointWriter::default();
    while let Some([_, lon, lat, id]) = points.next(&mut category)? {
        if category != previous {
            if partition > 0 {
                table.append(&writer.take())?;
            }
            directory.insert(&category, partition).map_err(io::Error::other)?;
            table.begin(&[])?;
            previous.clone_from(&category);
            partition += 1;
        }
        writer.push(lon, lat, id);
    }
    if partition > 0 {
        table.append(&writer.take())?;
    }
    directory.finish().map_err(io::Error::other)?;
    table.finish(&[], &tmp.join(format!("{CATEGORY_POINTS}.blob")))?;
    Ok(count)
}

fn write_parents(sort: ExternalSort<[u32; 3]>, out: &Path, tmp: &Path) -> io::Result<()> {
    let mut rows = sort.finish()?.merge(tmp, "parent-merge")?;
    let mut table = TableWriter::new(out, "addr.parents", tmp)?;
    let mut key = Vec::new();
    let mut buf = Vec::new();
    let mut previous = 0;
    let mut previous_parent = None;
    let mut row = 0usize;
    while let Some([packed, parent, address]) = rows.next(&mut key)? {
        if row.is_multiple_of(FILING_BLOCK_ROWS) {
            table.begin(&[packed])?;
            previous = packed;
            previous_parent = None;
        }
        buf.clear();
        let parent = if E::unpack(packed).is_some_and(|e| matches!(e.kind(), K::Postcode | K::PostalArea)) {
            u64::from(parent)
        } else {
            match E::unpack(parent) {
                Some(e) => {
                    u64::from(e.record()) * FILING_PARENT_TYPES
                        + match e.kind() {
                            K::Area => 1,
                            K::Place => 2,
                            K::Street => 3,
                            _ => return Err(invalid("unknown parent kind")),
                        }
                }
                None => 0,
            }
        };
        // Neighbouring entities are mostly filed to the same parent: a flag repeats it.
        let repeated = previous_parent == Some(parent);
        varint::put(&mut buf, (u64::from(packed - previous) << 1) | u64::from(repeated));
        if !repeated {
            varint::put(&mut buf, parent);
        }
        previous_parent = Some(parent);
        if E::unpack(packed).is_some_and(|e| e.kind() == K::Poi) {
            varint::put(&mut buf, if address == NO_DATA { 0 } else { u64::from(address) + 1 });
        }
        table.append(&buf)?;
        previous = packed;
        row += 1;
    }
    table.finish(&[u32::MAX], &tmp.join("addr.parents.blob"))
}

fn postcode_entity_rank(geo: &Index, e: E) -> u8 {
    let mut props = None;
    if e.kind() == K::PostalArea {
        props = geo.admin_polygon(e.record()).map(|a| (a.country_code, a.name_id));
    } else if let Some(pc) = &geo.postcode_centroids {
        pc.for_rows(e.record(), e.record() + 1, |_, p| props = Some((p.country_code, p.postcode_id)));
    }
    props
        .map(|(cc, name)| {
            crate::index::streets::postcode_rank(
                query_server::country_code_bytes(cc).unwrap_or_default(),
                &geo.get_string(name),
            )
        })
        .unwrap_or_default()
}
