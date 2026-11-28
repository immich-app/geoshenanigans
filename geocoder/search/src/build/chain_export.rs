//! Builder-side encoding of the point memberships the core consumes in tuple order.
use super::{chains::PointChains, sources::SourceRow, write::writer};
use crate::{
    constants::{CHAIN_DICTIONARY, CORE_CHAIN_FILES},
    index::{
        entities::{EntityKind, EntityRef},
        invalid,
    },
    varint,
};
use query_server::{Index, PoiRecords, NO_DATA};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::{self, Write},
    path::Path,
    thread,
};

#[derive(Default)]
struct Chunk {
    tuples: HashMap<Vec<u32>, u32>,
    ids: Vec<u32>,
}

type Column = Vec<Chunk>;

fn collect(geo: &Index, kind: EntityKind, count: u32, threads: usize) -> io::Result<Column> {
    let step = (count as usize).div_ceil(threads).max(1);
    thread::scope(|scope| {
        let mut jobs = Vec::new();
        for first in (0..count as usize).step_by(step) {
            jobs.push(scope.spawn(move || {
                let end = (first + step).min(count as usize);
                let mut chunk = Chunk { ids: Vec::with_capacity(end - first), ..Default::default() };
                let mut chains = PointChains::new(geo);
                for i in first..end {
                    let e = EntityRef::new(kind, i as u32).ok_or_else(|| invalid("record exceeds entity row"))?;
                    let point = SourceRow::read(geo, e).and_then(|r| r.point(geo));
                    let id = point.map_or(NO_DATA, |(lat, lon)| {
                        let next = chunk.tuples.len() as u32;
                        *chunk.tuples.entry(chains.get(lat, lon)).or_insert(next)
                    });
                    chunk.ids.push(id);
                }
                Ok(chunk)
            }));
        }
        jobs.into_iter().map(|job| job.join().expect("chain worker panicked")).collect()
    })
}

fn write(out: &Path, core: &[Column; 2], pois: &[(&Path, &Column)]) -> io::Result<()> {
    let [places, areas, poi] = CORE_CHAIN_FILES;
    let mut columns = vec![(out.join(places), &core[0]), (out.join(areas), &core[1])];
    columns.extend(pois.iter().map(|(dir, rows)| (dir.join(poi), *rows)));
    let mut dictionary = BTreeMap::<&[u32], u32>::new();
    for (_, column) in &columns {
        for chunk in *column {
            dictionary.extend(chunk.tuples.keys().map(|tuple| (tuple.as_slice(), 0)));
        }
    }
    if dictionary.is_empty() {
        dictionary.insert(&[], 0);
    }
    fs::create_dir_all(out)?;
    let mut file = writer(&out.join(CHAIN_DICTIONARY))?;
    let mut bytes = Vec::new();
    for (id, (&tuple, value)) in dictionary.iter_mut().enumerate() {
        *value = u32::try_from(id).map_err(|_| invalid("too many search chains"))?;
        bytes.clear();
        varint::put(&mut bytes, tuple.iter().filter(|&&v| v != 0).count() as u64);
        for slot in tuple.iter().filter_map(|v| v.checked_sub(1)) {
            varint::put(&mut bytes, slot.into());
        }
        file.write_all(&bytes)?;
    }
    file.flush()?;
    for (path, column) in columns {
        let mut ids = Vec::with_capacity(column.iter().map(|chunk| chunk.ids.len()).sum());
        for chunk in column {
            let mut sorted = vec![0; chunk.tuples.len()];
            for (key, &local) in &chunk.tuples {
                sorted[local as usize] = dictionary[key.as_slice()];
            }
            ids.extend(chunk.ids.iter().map(|&id| if id == NO_DATA { id } else { sorted[id as usize] }));
        }
        fs::write(path, query_server::side_blocks::encode(&ids))?;
    }
    Ok(())
}

pub(crate) fn export(
    mut geo: Index,
    poi_root: &Path,
    out: &Path,
    tiers: &[&str],
    split: bool,
    threads: usize,
) -> io::Result<()> {
    let core = [
        collect(&geo, EntityKind::Place, geo.place_node_count(), threads)?,
        collect(&geo, EntityKind::Area, geo.admin_polygon_count(), threads)?,
    ];
    let mut shared = Vec::new();
    for &tier in tiers {
        let dir = out.join(tier);
        if tier == "none" {
            if split {
                write(&dir, &core, &[])?;
            }
            continue;
        }
        let poi_dir = poi_root.join(tier);
        let path = poi_dir.join("poi_records.bin");
        let present = path.try_exists()?;
        geo.poi_records = if present {
            let file =
                query_server::mmap_file(path.to_str().ok_or_else(|| invalid("invalid POI path"))?).map_err(invalid)?;
            Some(PoiRecords::open(file).map_err(invalid)?)
        } else {
            None
        };
        let poi = collect(&geo, EntityKind::Poi, geo.poi_records.as_ref().map_or(0, PoiRecords::len), threads)?;
        if split {
            write(&dir, &core, &[(&dir, &poi)])?;
        } else if present {
            shared.push((poi_dir, poi));
        }
    }
    if !split {
        // Every stand-alone tier can be laid beside the same flat base files.
        let poi: Vec<_> = shared.iter().map(|(dir, rows)| (dir.as_path(), rows)).collect();
        write(out, &core, &poi)?;
    }
    Ok(())
}

#[cfg(feature = "chain-writer")]
mod builder {
    use super::*;
    use std::ffi::{c_char, CStr};

    // The builder owns the three NUL-terminated paths and tier names for this call.
    #[no_mangle]
    unsafe extern "C" fn geocoder_write_chains(
        set: *const c_char,
        poi_root: *const c_char,
        out: *const c_char,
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
            let geo = Index::load(
                string(set)?,
                street_level.into(),
                admin_level.into(),
                query_server::DEFAULT_SEARCH_DISTANCE,
            )
            .map_err(invalid)?;
            export(geo, Path::new(string(poi_root)?), Path::new(string(out)?), &tiers, split, threads)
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
