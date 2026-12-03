use super::{
    entities::{BBox, EntityRef, EntityKind},
    small, BlobTable, PostingList,
};
use crate::{
    constants::{AREA_DETAIL_BYTES, BBOX_BYTES, DEVICE_LABEL_SHIFT, DEVICE_POINT_FLAG},
    profile::Profile,
};
use std::{collections::HashMap, io, ops::Range, path::Path, sync::Arc};

#[derive(Default)]
pub(super) struct GeographicPostings {
    rows: HashMap<u64, Arc<[EntityRef]>>,
    bytes: usize,
}
#[derive(Clone, Copy)]
pub(crate) struct AreaLabel {
    pub point: (f64, f64),
    pub country: Option<[u8; 2]>,
}

pub struct AreaRanges {
    table: BlobTable,
    entities: u32,
    pub(crate) profile: Profile,
}
impl AreaRanges {
    pub(crate) fn open(dir: &Path, entities: u32, profile: Profile) -> io::Result<Self> {
        let stride = size_of::<u32>() + if profile == Profile::Full { AREA_DETAIL_BYTES } else { 0 };
        Ok(Self { table: BlobTable::open(&dir.join("core.area"), stride)?, entities, profile })
    }

    pub(crate) fn addresses(dir: &Path, entities: u32) -> io::Result<Self> {
        Ok(Self { table: BlobTable::open(&dir.join("addr.area"), size_of::<u32>())?, entities, profile: Profile::Full })
    }
    pub fn bbox(&self, slot: u32) -> Option<BBox> {
        let row = slot as usize;
        if self.table.stride <= BBOX_BYTES || row >= self.table.rows {
            return None;
        }
        let coord = |i| self.table.field(row, i * size_of::<i32>()).map(|n| i64::from(n as i32));
        let (min_lat, min_lon) = query_server::PointE7 { lat: coord(0)?, lng: coord(1)? }.degrees();
        let (max_lat, max_lon) = query_server::PointE7 { lat: coord(2)?, lng: coord(3)? }.degrees();
        (min_lat < max_lat && min_lon < max_lon).then_some(BBox { min_lat, min_lon, max_lat, max_lon })
    }
    pub(crate) fn label(&self, slot: u32) -> Option<AreaLabel> {
        self.bbox(slot)?;
        let row = slot as usize;
        let coord = |offset| {
            let lo = u64::from(self.table.field(row, offset)?);
            let hi = u64::from(self.table.field(row, offset + size_of::<u32>())?);
            Some(f64::from_bits(hi << u32::BITS | lo))
        };
        let lat = coord(BBOX_BYTES)?;
        let lon = coord(BBOX_BYTES + size_of::<f64>())?;
        let code = u16::try_from(self.table.field(row, BBOX_BYTES + 2 * size_of::<f64>())?).ok()?;
        query_server::coords_in_range(lat, lon)
            .then_some(AreaLabel { point: (lat, lon), country: query_server::country_code_bytes(code) })
    }
    /// The low bit of the device row header marks the two sampled coordinates;
    /// its other bits are the hidden label reference and settlement flag.
    fn device_header(&self, slot: u32) -> Option<(u32, &[u8])> {
        if self.profile != Profile::Immich { return None; }
        let bytes = self.table.slice(slot as usize)?;
        let mut at = 0;
        let header = small(bytes, &mut at)?;
        Some((header, &bytes[at..]))
    }

    pub(crate) fn device_label(&self, slot: u32) -> u32 {
        self.device_header(slot).map_or(0, |(header, _)| header >> DEVICE_LABEL_SHIFT)
    }

    pub(crate) fn device_point(&self, slot: u32) -> Option<(f64, f64)> {
        let (header, bytes) = self.device_header(slot)?;
        if header & DEVICE_POINT_FLAG == 0 { return None; }
        let mut coords = bytes.chunks_exact(size_of::<f64>());
        let lat = f64::from_le_bytes(coords.next()?.try_into().ok()?);
        let lon = f64::from_le_bytes(coords.next()?.try_into().ok()?);
        query_server::coords_in_range(lat, lon).then_some((lat, lon))
    }

    fn range_bytes(&self, slot: u32) -> Option<&[u8]> {
        if self.profile != Profile::Immich { return self.table.slice(slot as usize); }
        let (header, bytes) = self.device_header(slot)?;
        bytes.get(if header & DEVICE_POINT_FLAG != 0 { size_of::<[f64; 2]>() } else { 0 }..)
    }

    /// Two zero varints terminate the ranges. Their lengths are otherwise positive,
    /// so this suffix cannot occur in the minimal encoding of a regular interval.
    pub(crate) fn fallback_country(&self, slot: u32) -> Option<[u8; 2]> {
        let [0, 0, hi, lo] = *self.range_bytes(slot)?.last_chunk()? else { return None };
        Some([hi, lo])
    }
    /// The merged ranges of the polygons `slots`.
    pub(crate) fn union(&self, slots: impl Iterator<Item = u32>) -> Vec<Range<u32>> {
        let mut ranges: Vec<_> = slots.flat_map(|slot| self.ranges(slot)).collect();
        merge_ranges(&mut ranges);
        ranges
    }
    /// Disjoint half-open ranges, including any sampled intersections.
    pub fn ranges(&self, slot: u32) -> impl Iterator<Item = Range<u32>> + '_ {
        let bytes = self.range_bytes(slot).unwrap_or_default();
        let (mut at, mut end) = (0, 0u32);
        std::iter::from_fn(move || {
            let start = end.checked_add(small(bytes, &mut at)?)?;
            end = start.checked_add(small(bytes, &mut at)?)?;
            (end > start && end <= self.entities).then_some(start..end)
        })
        .fuse()
    }
}

/// Address-word unions shared by the alternate searches of one query.
pub struct AddressWords<'a> {
    core: &'a super::CoreIndex,
    members: &'a AreaRanges,
    direct: Option<&'a super::Dictionary>,
    words: std::collections::HashMap<String, Vec<Range<u32>>>,
}

#[cfg(test)]
thread_local! { pub(crate) static GEOGRAPHIC_LISTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

impl super::CoreIndex {
    pub(crate) fn geographic_entities<'a>(&'a self, list: PostingList<'a>) -> impl Iterator<Item = EntityRef> + 'a {
        self.geographic_rows(list).map(|(_, e)| e)
    }

    /// The places and areas of a posting list, with their entity ids.
    pub(crate) fn geographic_rows<'a>(&'a self, list: PostingList<'a>) -> impl Iterator<Item = (u32, EntityRef)> + 'a {
        #[cfg(test)]
        GEOGRAPHIC_LISTS.with(|n| n.set(n.get() + 1));
        let mut cursor = list.cursor();
        let mut rows = self.entities.cursor();
        let mut chains = self.chains.ends();
        let mut target = 0;
        std::iter::from_fn(move || loop {
            let id = cursor.advance_to(target)?;
            target = id + 1;
            match self.entities.kind(id) {
                Some(EntityKind::Place | EntityKind::Area) => {
                    if let Some(e) = rows.get(id) {
                        return Some((id, e));
                    }
                }
                // POIs follow the geographic rows within each chain.
                Some(EntityKind::Poi) if list.df >= crate::constants::SKIP_EVERY => {
                    target = chains.end_of_chain(id).unwrap_or(target).max(target);
                }
                _ => {}
            }
        })
    }

    fn visit_geographic(&self, posting: super::terms::PostingRef, mut visit: impl FnMut(EntityRef)) {
        use crate::constants::{GEO_POSTING_CACHE_BYTES, GEO_POSTING_CACHE_ENTRIES, SKIP_EVERY};
        let Some(list) = self.terms.posting(posting) else { return };
        if list.df < SKIP_EVERY || self.areas.profile != Profile::Full {
            self.geographic_entities(list).for_each(visit);
            return;
        }
        let cached = self.geographic_postings.lock().unwrap().rows.get(&posting.offset).cloned();
        let rows = cached.unwrap_or_else(|| {
            let rows: Arc<[EntityRef]> = self.geographic_entities(list).collect();
            let bytes = std::mem::size_of_val(rows.as_ref());
            if bytes <= GEO_POSTING_CACHE_BYTES {
                let mut cache = self.geographic_postings.lock().unwrap();
                if cache.bytes + bytes > GEO_POSTING_CACHE_BYTES || cache.rows.len() >= GEO_POSTING_CACHE_ENTRIES {
                    cache.rows.clear();
                    cache.bytes = 0;
                }
                if let std::collections::hash_map::Entry::Vacant(slot) = cache.rows.entry(posting.offset) {
                    slot.insert(Arc::clone(&rows));
                    cache.bytes += bytes;
                }
            }
            rows
        });
        for &row in rows.iter() {
            visit(row);
        }
    }

    pub(crate) fn address_ranges(
        &self,
        members: &AreaRanges,
        lists: impl Iterator<Item = super::terms::PostingRef>,
        mut ranges: Vec<Range<u32>>,
        mut visit: impl FnMut(EntityRef),
    ) -> Vec<Range<u32>> {
        for posting in lists {
            self.visit_geographic(posting, |entity| {
                visit(entity);
                if entity.kind() == EntityKind::Area {
                    ranges.extend(members.ranges(entity.record()));
                }
            });
        }
        merge_ranges(&mut ranges);
        ranges
    }

    pub fn address_words(&self) -> AddressWords<'_> {
        AddressWords { core: self, members: &self.areas, direct: None, words: Default::default() }
    }
}

pub(crate) fn merge_ranges(ranges: &mut Vec<Range<u32>>) {
    ranges.sort_unstable_by_key(|r| r.start);
    ranges.dedup_by(|next, prev| {
        if next.start > prev.end {
            return false;
        }
        prev.end = prev.end.max(next.end);
        true
    });
}

impl super::FullIndex {
    /// Address vectors in the entity-id space of the requested posting list.
    pub fn address_words(&self, sub: super::Sub) -> AddressWords<'_> {
        let (members, direct) = match sub {
            super::Sub::Addr => (&self.addr.areas, &self.addr.terms),
            super::Sub::Core | super::Sub::AddrX => (&self.core.areas, &self.addr.cross),
        };
        AddressWords { core: &self.core, members, direct: Some(direct), words: Default::default() }
    }
}
impl AddressWords<'_> {
    pub fn ranges(&mut self, word: &str) -> &[Range<u32>] {
        use super::terms::{TermKind, TermSource};
        self.words.entry(word.to_owned()).or_insert_with(|| {
            let lists = self.core.terms.exact(TermKind::Partial, word).into_iter().flat_map(|term| term.postings);
            let mut ranges = Vec::new();
            if let Some(d) = self.direct {
                for t in d.exact(TermKind::AddressWord, word) {
                    for list in t.postings.into_iter().filter_map(|r| d.posting(r)) {
                        ranges.extend(list.ids().map(|i| i..i + 1));
                    }
                }
            }
            self.core.address_ranges(self.members, lists, ranges, |_| {})
        })
    }
}
