//! Bounded reads from immutable indexes. Concurrent misses can read independently.
use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex},
};

struct Entries<K, V> {
    rows: HashMap<Arc<K>, (Arc<V>, usize)>,
    order: VecDeque<Arc<K>>,
    bytes: usize,
}

pub(crate) struct ReadCache<K, V> {
    max_bytes: usize,
    max_entries: usize,
    entries: Mutex<Entries<K, V>>,
}

impl<K: Eq + Hash, V> ReadCache<K, V> {
    pub(crate) fn new(max_bytes: usize, max_entries: usize) -> Self {
        Self {
            max_bytes,
            max_entries,
            entries: Mutex::new(Entries { rows: HashMap::new(), order: VecDeque::new(), bytes: 0 }),
        }
    }
    pub(crate) fn find(&self, key: &K) -> Option<Arc<V>> {
        self.entries.lock().unwrap().rows.get(key).map(|(v, _)| Arc::clone(v))
    }
    pub(crate) fn get(&self, key: K, read: impl FnOnce(&K) -> V, weight: impl FnOnce(&K, &V) -> usize) -> Arc<V> {
        if let Some(hit) = self.find(&key) {
            return hit;
        }
        let value = Arc::new(read(&key));
        let bytes = weight(&key, &value) + size_of::<(K, V)>();
        if bytes > self.max_bytes {
            return value;
        }
        let mut entries = self.entries.lock().unwrap();
        if let Some((hit, _)) = entries.rows.get(&key) {
            return Arc::clone(hit);
        }
        while entries.bytes + bytes > self.max_bytes || entries.rows.len() >= self.max_entries {
            let Some(oldest) = entries.order.pop_front() else { return value };
            let (_, weight) = entries.rows.remove(&oldest).unwrap();
            entries.bytes -= weight;
        }
        let key = Arc::new(key);
        entries.order.push_back(Arc::clone(&key));
        entries.rows.insert(key, (Arc::clone(&value), bytes));
        entries.bytes += bytes;
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn read_cache_bounds_both_payload_and_entry_count_and_reuses_a_concurrent_insert() {
        let cache = ReadCache::<u32, Vec<u8>>::new(120, 2);
        let get = |key, bytes| cache.get(key, |_| vec![0; bytes], |_, v| v.capacity());
        let raced = cache.get(
            1,
            |_| {
                get(1, 1);
                vec![0; 1]
            },
            |_, v| v.capacity(),
        );
        assert!(Arc::ptr_eq(&raced, &get(1, 0)));
        let next = get(2, 1);
        get(3, 1);
        assert!(Arc::ptr_eq(&next, &get(2, 0)));
        assert!(!Arc::ptr_eq(&raced, &get(1, 1)));
        get(4, 85);
        assert_eq!(cache.entries.lock().unwrap().rows.len(), 1);
        let large = get(5, 150);
        assert!(!Arc::ptr_eq(&large, &get(5, 150)));
    }
}
