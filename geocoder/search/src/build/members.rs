//! Read geometry by cell so nearby display points share one walk of its arcs.
//! Keep distinct membership lists in cell order, then compress their references
//! in entity order, where adjacent rows share their ranked polygon chain.
use super::{sources::SourceRow, write::{TableWriter, writer}, BuildOpts};
use crate::{constants::*, index::{areas::AreaRanges, entities::{EntityKind, EntityRef}, invalid, map, number},
            sort::ExternalSort, varint};
use query_server::{AdminPoint, PointE7, ID_MASK, INTERIOR_FLAG};
use std::{collections::HashMap, fs::File, io::{self, Write}, path::Path};

fn site_run_bytes(budget: usize) -> usize {
    (budget / MEMBERS_SORT_DIVISOR).max(MIN_RUN_BUDGET_BYTES)
}

fn reference_run_bytes(budget: usize) -> usize {
    budget.saturating_sub(MERGE_FAN_IN * RUN_READ_BUFFER + MEMBERS_CACHE_BYTES).max(MIN_RUN_BUDGET_BYTES)
}

pub(super) fn build(geo: &query_server::Index, n: u32, out: &Path, tmp: &Path, opts: &BuildOpts) -> io::Result<()> {
    let areas = AreaRanges::open(out, n, crate::profile::Profile::Immich)?;
    let budget = site_run_bytes(crate::sort::run_budget(opts.mem_mb, 1).map_err(invalid)?);
    let mut order = ExternalSort::fixed(budget, tmp, "member-sites".into())?;
    let rows = map(&tmp.join("records"))?;
    for bytes in rows.chunks_exact(CORE_RECORD_BYTES) {
        let e = EntityRef::unpack(number(bytes, 0).unwrap()).unwrap();
        let point = match e.kind() {
            EntityKind::Area => areas.device_point(e.record()),
            _ => SourceRow::read(geo, e).and_then(|row| row.point(geo)),
        };
        let (lat, lng) = point.ok_or_else(|| invalid("missing point for description"))?;
        let point = AdminPoint::new(lat, lng);
        let (lat, lng) = point.degrees();
        let cell = query_server::cell_id_at_level(lat, lng, geo.admin_cell_level);
        let p = point.e7();
        order.push(&[], [(cell >> u32::BITS) as u32, cell as u32, (p.lng as i32 as u32) ^ COORDINATE_SIGN_BIT,
            p.lat as i32 as u32, number(bytes, size_of::<u32>()).unwrap()])?;
    }
    drop(rows);
    drop(areas);
    let mut points = order.finish()?.merge(tmp, "membership-points")?;
    let mut ids = ExternalSort::fixed(reference_run_bytes(budget), tmp, "member-references".into())?;
    let mut table = TableWriter::new(out, MEMBERS_FILE, tmp)?;
    let mut known = HashMap::<Box<[u32]>, u32>::with_capacity(MEMBERS_CACHE_ROWS);
    let mut count = 0u32;
    let mut write_batch = |cell, pts: &[PointE7], ordinals: &[u32]| -> io::Result<()> {
        let mut lists = vec![Vec::new(); pts.len()];
        let mut flags = vec![false; pts.len()];
        geo.admin_index.with_ids(cell, |entries| {
            for &entry in entries {
                let slot = entry & ID_MASK;
                let Some(poly) = geo.admin_polygon(slot) else { continue };
                if entry & INTERIOR_FLAG != 0 { flags.fill(true); }
                else { geo.admin_geometry.contains_many(&poly, pts, &mut flags); }
                for (list, &inside) in lists.iter_mut().zip(&flags) {
                    if inside { list.push(slot); }
                }
            }
        });
        for (&ordinal, list) in ordinals.iter().zip(lists) {
            let id = if let Some(&id) = known.get(list.as_slice()) { id } else {
                table.begin(&[])?;
                let mut bytes = Vec::new();
                for &slot in &list { varint::put(&mut bytes, u64::from(slot)); }
                table.append(&bytes)?;
                let id = count;
                count = count.checked_add(1).ok_or_else(|| invalid("too many memberships"))?;
                if known.len() == MEMBERS_CACHE_ROWS { known.clear(); }
                if list.len() <= MEMBERS_CACHE_SLOTS { known.insert(list.into_boxed_slice(), id); }
                id
            };
            ids.push(&[], [ordinal, id])?;
        }
        Ok(())
    };
    let mut key = Vec::new();
    let mut last = 0;
    let mut pts = Vec::new();
    let mut ordinals = Vec::new();
    while let Some([hi, lo, x, y, id]) = points.next(&mut key)? {
        let cell = u64::from(hi) << u32::BITS | u64::from(lo);
        if !pts.is_empty() && (cell != last || pts.len() == MEMBERS_BATCH) {
            write_batch(last, &pts, &ordinals)?;
            pts.clear();
            ordinals.clear();
        }
        pts.push(PointE7 { lat: i64::from(y as i32), lng: i64::from((x ^ COORDINATE_SIGN_BIT) as i32) });
        ordinals.push(id);
        last = cell;
    }
    if !pts.is_empty() { write_batch(last, &pts, &ordinals)?; }
    drop(known);
    drop(points);
    table.finish(&[], &tmp.join(format!("{MEMBERS_FILE}.blob")))?;
    let mut references = ids.finish()?.merge(tmp, "membership-rows")?;
    let mut next = references.next(&mut key)?;
    let mut dest = writer(&out.join(MEMBER_IDS_FILE))?;
    let mut offsets = File::options().read(true).write(true).create_new(true).open(tmp.join("member-offsets"))?;
    query_server::side_blocks::write_dense(n, |row| {
        let [ordinal, id] = next.filter(|pair| pair[0] == row).ok_or_else(|| invalid("missing description membership"))?;
        debug_assert_eq!(ordinal, row);
        next = references.next(&mut key)?;
        Ok(id)
    }, &mut dest, &mut offsets)?;
    dest.flush()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn membership_runs_leave_memory_for_resident_build_tables_and_geometry() {
        let mib = 1 << 20;
        assert_eq!(site_run_bytes(16 * mib), 4 * mib);
        assert_eq!(site_run_bytes(512 * mib), 128 * mib);
        assert_eq!(site_run_bytes(MIN_RUN_BUDGET_BYTES), MIN_RUN_BUDGET_BYTES);
        let references = reference_run_bytes(site_run_bytes(16 * mib));
        assert_eq!(references + MERGE_FAN_IN * RUN_READ_BUFFER + MEMBERS_CACHE_BYTES, 4 * mib);
        assert!(MEMBERS_CACHE_BYTES > MEMBERS_CACHE_ROWS * MEMBERS_CACHE_SLOTS * size_of::<u32>());
        assert_eq!(reference_run_bytes(MIN_RUN_BUDGET_BYTES), MIN_RUN_BUDGET_BYTES);
    }
}
