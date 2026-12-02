//! Builder-side encoding of the point memberships the core consumes in tuple order.
use super::{chains::tuple, sources::SourceRow, write::writer};
use crate::{
    constants::{CHAIN_CELL_BUCKET_BITS, CHAIN_DICTIONARY, CHAIN_WORK_ROWS, CORE_CHAIN_FILES},
    index::{
        entities::{EntityKind, EntityRef},
        invalid,
    },
    varint,
};
use query_server::{AdminPoint, Index, PoiRecords, PointE7, NO_DATA};
use std::{
    collections::HashMap,
    fs,
    io::{self, Write},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
    thread,
};

fn tasks<T: Send>(count: usize, threads: usize, work: impl Fn(usize) -> T + Sync) -> Vec<T> {
    let next = AtomicUsize::new(0);
    thread::scope(|scope| {
        let mut workers = Vec::new();
        for _ in 0..threads.max(1).min(count) {
            workers.push(scope.spawn(|| {
                let mut done = Vec::new();
                loop {
                    let i = next.fetch_add(1, Ordering::Relaxed);
                    if i >= count {
                        break;
                    }
                    done.push(work(i));
                }
                done
            }));
        }
        workers.into_iter().flat_map(|w| w.join().expect("chain worker panicked")).collect()
    })
}

struct Site {
    cell: u64,
    lat: i32,
    lng: i32,
    row: usize,
}

fn sites(
    geo: &Index,
    kind: EntityKind,
    count: u32,
    offset: usize,
    threads: usize,
    buckets: &mut [Vec<Site>],
) -> io::Result<()> {
    if count > 0 && EntityRef::new(kind, count - 1).is_none() {
        return Err(invalid("record exceeds entity row"));
    }
    let chunks = tasks((count as usize).div_ceil(CHAIN_WORK_ROWS), threads, |i| {
        let first = i * CHAIN_WORK_ROWS;
        let mut points = Vec::new();
        for row in first..(first + CHAIN_WORK_ROWS).min(count as usize) {
            let entity = EntityRef::new(kind, row as u32).unwrap();
            if let Some((lat, lng)) = SourceRow::read(geo, entity).and_then(|r| r.point(geo)) {
                let p = AdminPoint::new(lat, lng);
                let (lat, lng) = p.degrees();
                points.push(Site {
                    cell: query_server::cell_id_at_level(lat, lng, geo.admin_cell_level),
                    lat: p.e7().lat as i32,
                    lng: p.e7().lng as i32,
                    row: offset + row,
                });
            }
        }
        points
    });
    for site in chunks.into_iter().flatten() {
        let bucket = site.cell >> (u64::BITS - CHAIN_CELL_BUCKET_BITS);
        buckets[bucket as usize].push(site);
    }
    Ok(())
}

/// Another mode dir's place rows on the same boundaries, whose chains go to `out` beside the
/// tiers' own: the same dictionary, admin column and POI columns, with its own place column.
pub(crate) struct OwnPlaces<'a> {
    pub geo: &'a Index,
    pub out: &'a Path,
}

pub(crate) fn export(
    mut geo: Index,
    poi_root: &Path,
    out: &Path,
    own: Option<OwnPlaces>,
    tiers: &[&str],
    split: bool,
    threads: usize,
) -> io::Result<()> {
    if own.is_some() && !split {
        return Err(invalid("another mode's place rows need a dir of their own"));
    }
    let mut buckets: Vec<Vec<Site>> = (0..1 << CHAIN_CELL_BUCKET_BITS).map(|_| Vec::new()).collect();
    let places = geo.place_node_count() as usize;
    let areas = geo.admin_polygon_count() as usize;
    sites(&geo, EntityKind::Place, places as u32, 0, threads, &mut buckets)?;
    sites(&geo, EntityKind::Area, areas as u32, places, threads, &mut buckets)?;
    let mut total = places + areas;
    // Each dir a set of chain files goes to, with its place rows.
    let mut sets = vec![(out, 0..places)];
    if let Some(own) = &own {
        let n = own.geo.place_node_count() as usize;
        sites(own.geo, EntityKind::Place, n as u32, total, threads, &mut buckets)?;
        sets.push((own.out, total..total + n));
        total += n;
    }
    let mut outputs = Vec::new();
    for &tier in tiers {
        let path = poi_root.join(tier).join("poi_records.bin");
        if tier == "none" || !path.try_exists()? {
            if split {
                outputs.push((tier, (tier != "none").then_some(total..total)));
            }
            continue;
        }
        let file =
            query_server::mmap_file(path.to_str().ok_or_else(|| invalid("invalid POI path"))?).map_err(invalid)?;
        geo.poi_records = Some(PoiRecords::open(file).map_err(invalid)?);
        let n = geo.poi_records.as_ref().unwrap().len();
        sites(&geo, EntityKind::Poi, n, total, threads, &mut buckets)?;
        outputs.push((tier, Some(total..total + n as usize)));
        total += n as usize;
    }

    buckets.sort_unstable_by_key(|b| std::cmp::Reverse(b.len()));
    let buckets: Vec<_> = buckets.into_iter().filter(|v| !v.is_empty()).map(Mutex::new).collect();
    let ranking = query_server::RankedCells::new(&geo);
    let chunks = tasks(buckets.len(), threads, |i| {
        let mut sites = std::mem::take(&mut *buckets[i].lock().unwrap());
        sites.sort_unstable_by_key(|s| (s.cell, s.lng, s.lat));
        let mut tuples = HashMap::<Vec<u32>, usize>::new();
        let mut ids = Vec::with_capacity(sites.len());
        for cell in sites.chunk_by(|a, b| a.cell == b.cell) {
            let mut points = Vec::new();
            let mut starts = Vec::new();
            for (i, s) in cell.iter().enumerate() {
                let p = PointE7 { lat: s.lat.into(), lng: s.lng.into() };
                if points.last() != Some(&p) {
                    starts.push(i);
                    points.push(p);
                }
            }
            starts.push(cell.len());
            for (part, batch) in points.chunks(CHAIN_WORK_ROWS).enumerate() {
                let first = part * CHAIN_WORK_ROWS;
                ranking.for_each(cell[0].cell, batch, |rows, hits| {
                    let next = tuples.len();
                    let id = *tuples.entry(tuple(hits)).or_insert(next);
                    for &row in rows {
                        let i = first + row;
                        ids.extend(cell[starts[i]..starts[i + 1]].iter().map(|s| (s.row, id)));
                    }
                });
            }
        }
        (tuples, ids)
    });

    let dir_of = |set: &Path, tier: &str| if split { set.join(tier) } else { poi_root.join(tier) };
    let base = if split { out.join(outputs.first().ok_or_else(|| invalid("missing chain tier"))?.0) } else { out.to_path_buf() };
    for (set, _) in &sets {
        for (tier, _) in &outputs {
            fs::create_dir_all(dir_of(set, tier))?;
        }
    }
    fs::create_dir_all(&base)?;
    let mut keys: Vec<&[u32]> = chunks.iter().flat_map(|(t, _)| t.keys().map(Vec::as_slice)).collect();
    if keys.is_empty() {
        keys.push(&[]);
    }
    keys.sort_unstable();
    keys.dedup();
    let mut file = writer(&base.join(CHAIN_DICTIONARY))?;
    let mut bytes = Vec::new();
    let mut dictionary = HashMap::with_capacity(keys.len());
    for (i, key) in keys.into_iter().enumerate() {
        dictionary.insert(key, u32::try_from(i).map_err(|_| invalid("too many search chains"))?);
        bytes.clear();
        varint::put(&mut bytes, key.iter().filter(|&&v| v != 0).count() as u64);
        for slot in key.iter().filter_map(|v| v.checked_sub(1)) {
            varint::put(&mut bytes, slot.into());
        }
        file.write_all(&bytes)?;
    }
    file.flush()?;
    let mut ids = vec![NO_DATA; total];
    for (tuples, rows) in &chunks {
        let mut sorted = vec![0; tuples.len()];
        for (key, &local) in tuples {
            sorted[local] = dictionary[key.as_slice()];
        }
        for &(row, id) in rows {
            ids[row] = sorted[id];
        }
    }
    let [place, admin, poi] = CORE_CHAIN_FILES;
    fs::write(base.join(admin), query_server::side_blocks::encode(&ids[places..places + areas]))?;
    for (set, rows) in &sets {
        let set_base = if split { dir_of(set, outputs[0].0) } else { base.clone() };
        if set_base != base {
            for file in [CHAIN_DICTIONARY, admin] {
                fs::copy(base.join(file), set_base.join(file))?;
            }
        }
        fs::write(set_base.join(place), query_server::side_blocks::encode(&ids[rows.clone()]))?;
        for (tier, range) in &outputs {
            let dir = dir_of(set, tier);
            if split && dir != set_base {
                for file in [CHAIN_DICTIONARY, place, admin] {
                    fs::copy(set_base.join(file), dir.join(file))?;
                }
            }
            if let Some(r) = range {
                fs::write(dir.join(poi), query_server::side_blocks::encode(&ids[r.clone()]))?;
            }
        }
    }
    Ok(())
}

#[cfg(feature = "chain-writer")]
mod builder {
    use super::*;
    use std::ffi::{c_char, CStr};

    // The builder owns the NUL-terminated paths and tier names for this call; own_set and own_out
    // are both null or both paths.
    #[no_mangle]
    unsafe extern "C" fn geocoder_write_chains(
        set: *const c_char,
        poi_root: *const c_char,
        out: *const c_char,
        own_set: *const c_char,
        own_out: *const c_char,
        tiers: *const *const c_char,
        tier_count: usize,
        split: bool,
        threads: usize,
        street_level: u32,
        admin_level: u32,
    ) -> bool {
        let result = std::panic::catch_unwind(|| {
            let string = |ptr| CStr::from_ptr(ptr).to_str().map_err(|_| invalid("invalid builder path"));
            let tiers = std::slice::from_raw_parts(tiers, tier_count)
                .iter()
                .map(|&ptr| string(ptr))
                .collect::<io::Result<Vec<_>>>()?;
            let load = |dir| {
                Index::load(dir, street_level.into(), admin_level.into(), query_server::DEFAULT_SEARCH_DISTANCE)
                    .map_err(invalid)
            };
            let geo = load(string(set)?)?;
            let own_geo = if own_set.is_null() { None } else { Some(load(string(own_set)?)?) };
            let own = match &own_geo {
                Some(geo) => Some(OwnPlaces { geo, out: Path::new(string(own_out)?) }),
                None => None,
            };
            export(geo, Path::new(string(poi_root)?), Path::new(string(out)?), own, &tiers, split, threads)
        });
        match result {
            Ok(Ok(())) => true,
            Ok(Err(e)) => {
                eprintln!("Writing search chains: {e}");
                false
            }
            Err(_) => false,
        }
    }
}
