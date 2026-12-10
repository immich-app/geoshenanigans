//! Shipped chain ids let devices skip point-in-polygon tests. Each record family has
//! an SDB1 column in its original row order, with NO_DATA for excluded records.
//! Ids index search_chains.bin in lexicographic level-tuple order. Each tuple is
//! a varint slot count followed by that many absolute varint polygon slots, outer
//! levels first. Sorting records by id makes this table a single forward read.
use super::{
    counts,
    sources::{require_kept_parts, side, with_kept, CoreRecords, SourceRow},
    write::{writer, EntityWriter, TableWriter},
    BuildOpts,
};
use crate::{
    constants::*,
    index::{
        entities::{EntityKind, EntityRef},
        invalid,
    },
    profile::Profile,
    sort::ExternalSort,
    varint,
};
use query_server::{Index, NO_DATA};
use std::{
    io::{self, Seek, SeekFrom, Write},
    path::Path,
};

fn at(geo: &Index, lat: f64, lon: f64) -> Vec<u32> {
    tuple(geo.ranked_at(lat, lon))
}

pub(super) fn tuple(mut hits: Vec<query_server::RankedPoly>) -> Vec<u32> {
    hits.retain(|p| {
        p.poly.name_id != NO_DATA
            && ((COUNTRY_LEVEL..=ADMIN_LEVEL_MAX).contains(&p.poly.admin_level)
                || p.poly.admin_level == PLACE_AREA_LEVEL)
    });
    hits.sort_unstable_by_key(|p| (p.poly.admin_level, p.slot));
    // Zero separates levels. Real slots start at one, so a missing parent sorts
    // before a present parent even when the next level's slot number is larger.
    let mut tuple = Vec::new();
    let mut level = COUNTRY_LEVEL;
    for hit in hits {
        tuple.resize(tuple.len() + usize::from(hit.poly.admin_level - level), 0);
        tuple.push(hit.slot + 1);
        level = hit.poly.admin_level;
    }
    tuple
}
/// Inside an admin cell containing only interior entries the membership cannot change.
pub(super) struct PointChains<'a> {
    geo: &'a Index,
    cells: std::collections::VecDeque<(u64, Vec<u32>)>,
}
impl<'a> PointChains<'a> {
    pub(super) fn new(geo: &'a Index) -> Self {
        Self { geo, cells: Default::default() }
    }

    pub(super) fn get(&mut self, lat: f64, lon: f64) -> Vec<u32> {
        let (lat, lon) = query_server::AdminPoint::new(lat, lon).degrees();
        let id = query_server::cell_id_at_level(lat, lon, self.geo.admin_cell_level);
        if let Some((_, v)) = self.cells.iter().find(|(cell, _)| *cell == id) {
            return v.clone();
        }
        let slots = at(self.geo, lat, lon);
        let mut interior = true;
        self.geo.admin_index.with_ids(id, |ids| interior = ids.iter().all(|v| v & query_server::INTERIOR_FLAG != 0));
        if interior {
            if self.cells.len() == CHAIN_CACHE_CELLS {
                self.cells.pop_front();
            }
            self.cells.push_back((id, slots.clone()));
        }
        slots
    }
}
/// Shipped chain ids are in tuple order. Once records have been sorted by id, the
/// dictionary is consumed front to back, including chains unused by this selection.
struct Shipped {
    reader: std::io::BufReader<std::fs::File>,
    next: u32,
    slots: Vec<u32>,
}
impl Shipped {
    fn through(&mut self, id: u32) -> io::Result<&[u32]> {
        while self.next <= id {
            self.slots.clear();
            let n = varint::read_u32(&mut self.reader)?;
            for _ in 0..n {
                self.slots.push(varint::read_u32(&mut self.reader)?);
            }
            self.next = self.next.checked_add(1).ok_or_else(|| invalid("chain id overflow"))?;
        }
        Ok(&self.slots)
    }
}
/// Each polygon has an open interval only while the chain's entities can take its rank.
pub(super) struct Parent {
    pub slot: u32,
    pub rank: u8,
    pub start: Option<u32>,
}

pub(super) fn transition(
    parents: &mut [Parent],
    max_rank: u8,
    at: u32,
    ranges: &mut ExternalSort<[u32; 3]>,
) -> io::Result<()> {
    for p in parents {
        if p.rank != 0 && p.rank < max_rank {
            p.start.get_or_insert(at);
        } else if let Some(start) = p.start.take() {
            ranges.push(&[], [p.slot, start, at])?;
        }
    }
    Ok(())
}

pub(super) fn build(
    records: &CoreRecords,
    set: &Path,
    out: &Path,
    tmp: &Path,
    opts: &BuildOpts,
    profile: Profile,
) -> io::Result<(u32, counts::NamedRows)> {
    let mut points = PointChains::new(records.geo);
    // An entity in a part left out of search is in its kept part too (with_kept).
    require_kept_parts(records.geo)?;
    let budget = opts.mem_mb << 20;
    let dict = set.join(CHAIN_DICTIONARY);
    let mut shipped = if dict.try_exists()? {
        Some(Shipped { reader: std::io::BufReader::new(std::fs::File::open(dict)?), next: 0, slots: Vec::new() })
    } else {
        None
    };
    let mut sort = if shipped.is_some() {
        ExternalSort::fixed(budget / 2, tmp, "chain".into())?
    } else {
        ExternalSort::new(budget, tmp, "chain".into())?
    };
    let mut key = Vec::new();
    // Ring chunk boxes omit the southern edge. Keep the exact extrema from the vertex pass.
    let mut details = match profile {
        Profile::Immich => counts::AreaDetails::Device(records.geo),
        Profile::Full => {
            let file = std::fs::File::options().read(true).write(true).create_new(true).open(tmp.join("bounds"))?;
            file.set_len(u64::from(records.geo.admin_polygon_count()) * AREA_DETAIL_BYTES as u64)?;
            counts::AreaDetails::Bounds(file)
        }
    };
    let mut centres = (profile == Profile::Immich).then(|| writer(&tmp.join("area-centres"))).transpose()?;
    // Each area's country at its centre by polygon slot, which Nominatim partitions an area's
    // address areas by (full profile; 0 where it has none).
    let slots_with_country = if profile == Profile::Full { records.geo.admin_polygon_count() as usize } else { 0 };
    let mut countries = vec![0u16; slots_with_country];
    for kind in CORE_KINDS {
        let n = records.sizes[kind as usize];
        let ids = side(&set.join(CORE_CHAIN_FILES[kind as usize]), n)?;
        if n > 0 && shipped.is_some() != ids.is_some() {
            return Err(invalid("incomplete shipped chain files"));
        }
        let mut column = ids.as_ref().map(|ids| ids.values());
        // The rest of the device build needs these pages for strings and sort runs.
        let labels = std::sync::OnceLock::new();
        for i in 0..n {
            let chain = column.as_mut().and_then(|values| values.next()).flatten();
            let e = EntityRef::new(kind, i).ok_or_else(|| invalid("record exceeds entity row"))?;
            let Some(row) = records.row(e) else { continue };
            if profile == Profile::Immich && matches!(row, SourceRow::Place(p) if p.place_type >= IMMICH_PLACE_TYPES) {
                continue;
            }
            let max_tier =
                if profile == Profile::Full { opts.poi_max_tier } else { opts.poi_max_tier.min(MAX_CORE_POI_TIER) };
            if matches!(row, SourceRow::Poi(p) if p.tier > max_tier) {
                continue;
            }
            let point = match row {
                SourceRow::Area(a) => records
                    .geo
                    .area_centre_with(&a, &labels)
                    .filter(|&(lat, lon)| query_server::coords_in_range(lat, lon)),
                _ => row.point(records.geo),
            };
            let Some((lat, lon)) = point else { continue };
            if let (EntityKind::Area, Some(file)) = (kind, &mut centres) {
                file.write_all(&i.to_le_bytes())?;
                file.write_all(&lat.to_le_bytes())?;
                file.write_all(&lon.to_le_bytes())?;
            }
            if let (SourceRow::Area(_), counts::AreaDetails::Bounds(file)) = (row, &mut details) {
                let cc = row.country().or_else(|| records.geo.find_admin(lat, lon).country_code);
                countries[i as usize] = cc.map_or(0, u16::from_be_bytes);
                let country = u32::from(countries[i as usize]);
                file.seek(SeekFrom::Start(u64::from(i) * AREA_DETAIL_BYTES as u64 + BBOX_BYTES as u64))?;
                file.write_all(&lat.to_le_bytes())?;
                file.write_all(&lon.to_le_bytes())?;
                file.write_all(&country.to_le_bytes())?;
            }
            key.clear();
            let chain_id = if shipped.is_some() {
                chain.filter(|&id| id != NO_DATA).ok_or_else(|| invalid("incomplete shipped chain files"))?
            } else {
                for field in points.get(lat, lon) {
                    key.extend_from_slice(&field.to_be_bytes())
                }
                0
            };
            let mut rank = u32::from(row.max_rank(records.geo, (lat, lon)));
            if row.is_unnamed_poi() {
                rank |= CHAIN_UNNAMED_ROW;
            }
            let point = crate::index::point_bounds::grid_point(lat, lon);
            sort.push(&key, [chain_id, e.packed(), rank, point])?;
        }
    }
    if let Some(mut file) = centres {
        file.write_all(&u32::MAX.to_le_bytes())?;
        file.flush()?;
    }
    let mut input = sort.finish()?.merge(tmp, "chain-merge")?;
    let mut ents = EntityWriter::new(out, tmp)?;
    let mut chains = TableWriter::new(out, "core.chn", tmp)?;
    let mut by_record = ExternalSort::fixed(budget / 2, tmp, "record".into())?;
    let mut ranges = ExternalSort::fixed(budget / 4, tmp, "ranges".into())?;
    let mut prev: Option<Vec<u8>> = None;
    let mut last_id = 0;
    let mut slots = Vec::new();
    let mut parents = Vec::new();
    let mut previous_rank = 0;
    let mut n = 0u32;
    let mut named = counts::NamedRows::default();
    let mut chain_has_country = false;
    let mut blob = Vec::new();
    let mut point_bounds = (profile == Profile::Immich)
        .then(|| writer(&out.join(POINT_BOUNDS_FILE)))
        .transpose()?;
    let mut extent = [i16::MAX, i16::MAX, i16::MIN, i16::MIN];
    if let Some(file) = &mut point_bounds {
        file.write_all(&0u32.to_le_bytes())?;
    }
    while let Some([id, packed, rank, point]) = input.next(&mut key)? {
        if let Some(file) = &mut point_bounds {
            let [lat, lon] = crate::index::point_bounds::coordinates(point);
            if n.is_multiple_of(POINT_BLOCK_ROWS) {
                if n != 0 {
                    for coord in extent {
                        file.write_all(&coord.to_le_bytes())?;
                    }
                }
                extent = [lat, lon, lat, lon];
            } else {
                extent = [extent[0].min(lat), extent[1].min(lon), extent[2].max(lat), extent[3].max(lon)];
            }
        }
        if id != last_id || prev.as_ref() != Some(&key) {
            last_id = id;
            transition(&mut parents, 0, n, &mut ranges)?;
            parents.clear();
            previous_rank = 0;
            slots.clear();
            if let Some(dict) = &mut shipped {
                slots.extend_from_slice(dict.through(id)?);
            } else {
                slots.extend(
                    key.chunks_exact(4).filter_map(|b| u32::from_be_bytes(b.try_into().unwrap()).checked_sub(1)),
                );
            }
            blob.clear();
            for &s in &slots {
                let poly = records.geo.admin_polygon(s).ok_or_else(|| invalid("chain contains an unknown polygon"))?;
                let rank = poly.rank_address;
                parents.extend(with_kept(records.geo, s).map(|slot| Parent { slot, rank, start: None }));
                varint::put(&mut blob, s.into());
            }
            chains.begin(&[n])?;
            chains.append(&blob)?;
            chain_has_country = records.chain_country(slots.first().copied()).is_some();
            prev.get_or_insert_with(Vec::new).clone_from(&key);
        }
        let e = EntityRef::unpack(packed).unwrap();
        if rank & CHAIN_UNNAMED_ROW != 0 {
            named.exclude(n);
        }
        let max_rank = rank as u8;
        if previous_rank != max_rank {
            transition(&mut parents, max_rank, n, &mut ranges)?;
            previous_rank = max_rank;
        }
        // A country way outside the address hierarchy may still set an area's
        // search rank. Only those exceptions need extra bytes in the device core.
        if profile == Profile::Immich && !chain_has_country && e.kind() == EntityKind::Area {
            let row = records.row(e).ok_or_else(|| invalid("missing area"))?;
            if row.country().is_none() {
                if let Some(country) =
                    row.point(records.geo).and_then(|(lat, lon)| records.geo.find_admin(lat, lon).country_code)
                {
                    ranges.push(&[], [e.record(), u32::MAX, u32::from(u16::from_be_bytes(country))])?;
                }
            }
        }
        ents.push(n, e)?;
        by_record.push(&[], [packed, n, slots.first().copied().unwrap_or(NO_DATA)])?;
        let end = n.checked_add(1).ok_or_else(|| invalid("too many entities"))?;
        if let counts::AreaDetails::Bounds(file) = &mut details {
            if e.kind() == EntityKind::Area {
                let poly =
                    records.geo.admin_polygon(e.record()).ok_or_else(|| invalid("missing polygon of shipped chain"))?;
                let outline = poly.rank_address == 0 && max_rank > OUTLINE_ADDRESS_MIN_RANK;
                let mut bbox = [i32::MAX, i32::MAX, i32::MIN, i32::MIN];
                let mut last = Vec::new();
                let country = |s: u32| countries[records.geo.kept_part(s).unwrap_or(s) as usize];
                let own = country(e.record());
                // Nominatim bounds an area by its whole geometry, every part of its object, and
                // addresses an unranked one by it too (placex_triggers.sql), among its own country's
                // address areas (getNearFeatures reads the partition of its country code), which
                // hold no country (insertLocationAreaLarge).
                for part in records.object_parts(e.record()) {
                    let part =
                        records.geo.admin_polygon(part).ok_or_else(|| invalid("missing polygon of shipped chain"))?;
                    let mut added = Ok(());
                    let read = records.geo.admin_geometry.for_each_vertex(&part, |v| {
                        if added.is_err() {
                            return;
                        }
                        bbox[0] = bbox[0].min(v.lat as i32);
                        bbox[1] = bbox[1].min(v.lng as i32);
                        bbox[2] = bbox[2].max(v.lat as i32);
                        bbox[3] = bbox[3].max(v.lng as i32);
                        if !outline {
                            return;
                        }
                        let (lat, lon) = v.degrees();
                        let parents = points.get(lat, lon);
                        if parents != last {
                            let crossed = parents
                                .iter()
                                .filter_map(|v| v.checked_sub(1))
                                .flat_map(|s| with_kept(records.geo, s));
                            for s in crossed.filter(|s| !slots.contains(s)) {
                                if country(s) != own
                                    || !records.geo.admin_polygon(s).is_some_and(|p| {
                                        p.rank_address > COUNTRY_ADDRESS_RANK && p.rank_address < max_rank
                                    })
                                {
                                    continue;
                                }
                                if let Err(e) = ranges.push(&[], [s, n, end]) {
                                    added = Err(e);
                                    break;
                                }
                            }
                            last = parents;
                        }
                    });
                    added?;
                    read.ok_or_else(|| invalid("unreadable area outline"))?;
                }
                file.seek(SeekFrom::Start(u64::from(e.record()) * AREA_DETAIL_BYTES as u64))?;
                let mut row = [0; BBOX_BYTES];
                for (dst, coord) in row.chunks_exact_mut(size_of::<i32>()).zip(bbox) {
                    dst.copy_from_slice(&coord.to_le_bytes());
                }
                file.write_all(&row)?;
            }
        }
        n = end;
    }
    transition(&mut parents, 0, n, &mut ranges)?;
    if let Some(mut file) = point_bounds {
        if n != 0 {
            for coord in extent {
                file.write_all(&coord.to_le_bytes())?;
            }
        }
        file.rewind()?;
        file.write_all(&n.to_le_bytes())?;
        file.flush()?;
    }
    ents.finish(n, tmp)?;
    chains.finish(&[n], &tmp.join("core.chn.blob"))?;
    let runs = by_record.finish()?;
    counts::write(ranges, out, tmp, "core.area", records.geo.admin_polygon_count(), details)?;
    let mut rows = runs.merge(tmp, "record-merge")?;
    let mut sorted = writer(&tmp.join("records"))?;
    while let Some(row) = rows.next(&mut key)? {
        for v in row {
            sorted.write_all(&v.to_le_bytes())?
        }
    }
    sorted.flush()?;
    named.finish();
    Ok((n, named))
}
