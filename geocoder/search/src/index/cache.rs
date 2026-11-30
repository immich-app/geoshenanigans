//! Bounded reads from immutable indexes. Concurrent misses can read independently.
use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    sync::{Arc, Mutex},
};

struct Entries<K, V> {
    /// Each value, its weight and the stamp of its latest place in `order`.
    rows: HashMap<Arc<K>, (Arc<V>, usize, u64)>,
    /// Keys oldest first. A key used again is queued again; its older places are stale.
    order: VecDeque<(Arc<K>, u64)>,
    bytes: usize,
    clock: u64,
}

impl<K: Eq + Hash, V> Entries<K, V> {
    fn queue(&mut self, key: Arc<K>) -> u64 {
        self.clock += 1;
        self.order.push_back((key, self.clock));
        self.clock
    }
    fn evict_oldest(&mut self) -> bool {
        while let Some((key, stamp)) = self.order.pop_front() {
            if self.rows.get(&key).is_some_and(|row| row.2 == stamp) {
                let (_, weight, _) = self.rows.remove(&key).unwrap();
                self.bytes -= weight;
                return true;
            }
        }
        false
    }
}

pub(crate) struct ReadCache<K, V> {
    max_bytes: usize,
    max_entries: usize,
    /// Whether a hit renews its entry (least recently used first out) or not (first in, first out).
    renew: bool,
    entries: Mutex<Entries<K, V>>,
}

impl<K: Eq + Hash, V> ReadCache<K, V> {
    pub(crate) fn new(max_bytes: usize, max_entries: usize) -> Self {
        Self::with_policy(max_bytes, max_entries, false)
    }
    /// A cache that evicts the entry least recently read.
    pub(crate) fn recent(max_bytes: usize, max_entries: usize) -> Self {
        Self::with_policy(max_bytes, max_entries, true)
    }
    fn with_policy(max_bytes: usize, max_entries: usize, renew: bool) -> Self {
        Self {
            max_bytes,
            max_entries,
            renew,
            entries: Mutex::new(Entries { rows: HashMap::new(), order: VecDeque::new(), bytes: 0, clock: 0 }),
        }
    }
    pub(crate) fn find(&self, key: &K) -> Option<Arc<V>> {
        let mut entries = self.entries.lock().unwrap();
        let entries = &mut *entries;
        let (held, (value, _, _)) = entries.rows.get_key_value(key)?;
        let (held, value) = (Arc::clone(held), Arc::clone(value));
        if self.renew {
            let stamp = entries.queue(held);
            entries.rows.get_mut(key).unwrap().2 = stamp;
            if entries.order.len() > 2 * entries.rows.len() + 64 {
                let rows = &entries.rows;
                entries.order.retain(|(k, s)| rows.get(k).is_some_and(|row| row.2 == *s));
            }
        }
        Some(value)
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
        if let Some((hit, _, _)) = entries.rows.get(&key) {
            return Arc::clone(hit);
        }
        while entries.bytes + bytes > self.max_bytes || entries.rows.len() >= self.max_entries {
            if !entries.evict_oldest() {
                return value;
            }
        }
        let key = Arc::new(key);
        let stamp = entries.queue(Arc::clone(&key));
        entries.rows.insert(key, (Arc::clone(&value), bytes, stamp));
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

    #[test]
    fn a_renewing_cache_evicts_the_entry_read_longest_ago() {
        let get = |cache: &ReadCache<u32, u32>, key| cache.get(key, |&k| k, |_, _| 0);
        for (renew, kept) in [(false, [false, true, true]), (true, [true, false, true])] {
            let cache = if renew { ReadCache::recent(usize::MAX, 2) } else { ReadCache::new(usize::MAX, 2) };
            let one = get(&cache, 1);
            get(&cache, 2);
            assert!(Arc::ptr_eq(&one, &get(&cache, 1)));
            get(&cache, 3);
            let held: Vec<_> = [1, 2, 3].iter().map(|k| cache.entries.lock().unwrap().rows.contains_key(k)).collect();
            assert_eq!(held, kept, "renew {renew}");
        }
    }

    #[test]
    fn renewals_keep_the_use_queue_bounded() {
        let cache = ReadCache::<u32, u32>::recent(usize::MAX, 4);
        for _ in 0..1000 {
            for key in 0..3 {
                cache.get(key, |&k| k, |_, _| 0);
            }
        }
        let entries = cache.entries.lock().unwrap();
        assert_eq!(entries.rows.len(), 3);
        assert!(entries.order.len() <= 2 * 3 + 64 + 1, "{} queued uses", entries.order.len());
    }
}
