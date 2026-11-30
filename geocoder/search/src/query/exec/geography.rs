//! Immutable geographic members shared by readings that resolve the same postings.
use super::*;
use crate::index::entities::EntityRef;
use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(super) struct Geography {
    pub areas: HashSet<u32>,
    pub parents: HashSet<EntityRef>,
    pub ranges: Vec<Range<u32>>,
    pub nodes: Vec<PlaceNode>,
}

type Key = (Sub, bool, Vec<u64>);

#[derive(Default)]
struct Entries {
    rows: HashMap<Key, Arc<Geography>>,
    bytes: usize,
}

#[derive(Default)]
pub(super) struct Cache(Mutex<Entries>);

impl Cache {
    pub(super) fn get(&self, key: Key, read: impl FnOnce(&[u64]) -> Geography) -> Arc<Geography> {
        if let Some(hit) = self.0.lock().unwrap().rows.get(&key) {
            return Arc::clone(hit);
        }
        let value = Arc::new(read(&key.2));
        let bytes = size_of::<(Key, Geography)>()
            + key.2.capacity() * size_of::<u64>()
            + value.areas.capacity() * (size_of::<u32>() + 1)
            + value.parents.capacity() * (size_of::<EntityRef>() + 1)
            + value.ranges.capacity() * size_of::<Range<u32>>()
            + value.nodes.capacity() * size_of::<PlaceNode>();
        if bytes <= ADDRESS_GEOGRAPHY_CACHE_BYTES {
            let mut entries = self.0.lock().unwrap();
            if let Some(hit) = entries.rows.get(&key) {
                return Arc::clone(hit);
            }
            if entries.bytes + bytes > ADDRESS_GEOGRAPHY_CACHE_BYTES || entries.rows.len() >= GEO_POSTING_CACHE_ENTRIES
            {
                entries.rows.clear();
                entries.bytes = 0;
            }
            entries.rows.insert(key, Arc::clone(&value));
            entries.bytes += bytes;
        }
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geographic_cache_distinguishes_entity_spaces_and_limits_retained_storage() {
        let cache = Cache::default();
        let key = (Sub::Core, false, vec![7]);
        let value = cache.get(key.clone(), |_| Geography::default());
        assert!(Arc::ptr_eq(&value, &cache.get(key.clone(), |_| panic!("shared posting rebuilt"))));
        for other in [(Sub::Addr, false, vec![7]), (Sub::Core, true, vec![7]), (Sub::Core, false, vec![8])] {
            assert!(!Arc::ptr_eq(&value, &cache.get(other, |_| Geography::default())));
        }
        let raced = (Sub::Addr, true, vec![9]);
        let stored = cache.get(raced.clone(), |_| {
            cache.get(raced.clone(), |_| Geography::default());
            Geography::default()
        });
        assert!(Arc::ptr_eq(&stored, &cache.get(raced, |_| unreachable!())));
        cache.0.lock().unwrap().bytes = ADDRESS_GEOGRAPHY_CACHE_BYTES;
        cache.get((Sub::Addr, true, vec![10]), |_| Geography::default());
        assert_eq!(cache.0.lock().unwrap().rows.len(), 1);
        let large = cache.get(key.clone(), |_| Geography {
            nodes: Vec::with_capacity(ADDRESS_GEOGRAPHY_CACHE_BYTES / size_of::<PlaceNode>() + 1),
            ..Default::default()
        });
        assert!(!Arc::ptr_eq(&large, &cache.get(key, |_| Geography::default())));
        for n in 0..GEO_POSTING_CACHE_ENTRIES {
            cache.get((Sub::Core, true, vec![n as u64]), |_| Geography::default());
        }
        assert_eq!(cache.0.lock().unwrap().rows.len(), 2);
    }
}
