//! Immutable geographic members shared by readings that resolve the same postings.
use super::*;
use crate::index::entities::EntityRef;
use std::{collections::HashSet, sync::Arc};

#[derive(Default)]
pub(super) struct Geography {
    pub areas: HashSet<u32>,
    pub parents: HashSet<EntityRef>,
    pub ranges: Vec<Range<u32>>,
    pub nodes: Vec<PlaceNode>,
    pub fuzzy_areas: std::sync::OnceLock<Arc<address::FuzzyAreas>>,
}

type Key = (Sub, bool, Vec<u64>);

pub(super) struct Cache(crate::index::cache::ReadCache<Key, Geography>);
impl Default for Cache {
    fn default() -> Self {
        Self(crate::index::cache::ReadCache::new(ADDRESS_GEOGRAPHY_CACHE_BYTES, GEO_POSTING_CACHE_ENTRIES))
    }
}
impl Cache {
    pub(super) fn get(&self, key: Key, read: impl FnOnce(&[u64]) -> Geography) -> Arc<Geography> {
        self.0.get(
            key,
            |k| read(&k.2),
            |k, value| {
                k.2.capacity() * size_of::<u64>()
                    + value.areas.capacity() * (size_of::<u32>() + 1)
                    + value.parents.capacity() * (size_of::<EntityRef>() + 1)
                    + value.ranges.capacity() * size_of::<Range<u32>>()
                    + value.nodes.capacity() * size_of::<PlaceNode>()
                    + address::FuzzyAreas::storage(value.nodes.len())
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn geographic_cache_distinguishes_entity_spaces_and_filing() {
        let cache = Cache::default();
        let key = (Sub::Core, false, vec![7]);
        let value = cache.get(key.clone(), |_| Geography::default());
        assert!(Arc::ptr_eq(&value, &cache.get(key.clone(), |_| panic!("shared posting rebuilt"))));
        for other in [(Sub::Addr, false, vec![7]), (Sub::Core, true, vec![7]), (Sub::Core, false, vec![8])] {
            assert!(!Arc::ptr_eq(&value, &cache.get(other, |_| Geography::default())));
        }
    }
}
