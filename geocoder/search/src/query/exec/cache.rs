//! Device lookups compete with the mapped index for a small page cache.
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::{Arc, Mutex},
};

type Slot<K, V> = Option<(K, Arc<V>)>;

pub(in crate::query) struct Cache<K, V, const SLOTS: usize> {
    slots: Mutex<Vec<Slot<K, V>>>,
}

impl<K, V, const SLOTS: usize> Default for Cache<K, V, SLOTS> {
    fn default() -> Self {
        Self { slots: Default::default() }
    }
}

impl<K: Hash + Eq, V, const SLOTS: usize> Cache<K, V, SLOTS> {
    fn slot(key: &K) -> usize {
        let mut h = DefaultHasher::new();
        key.hash(&mut h);
        h.finish() as usize % SLOTS
    }

    pub(in crate::query) fn get(&self, key: &K) -> Option<Arc<V>> {
        let slots = self.slots.lock().unwrap();
        let (held, value) = slots.get(Self::slot(key))?.as_ref()?;
        (held == key).then(|| value.clone())
    }

    pub(in crate::query) fn put(&self, key: K, value: V) -> Arc<V> {
        let i = Self::slot(&key);
        let mut slots = self.slots.lock().unwrap();
        if slots.is_empty() {
            slots.resize_with(SLOTS, || None);
        }
        let value = Arc::new(value);
        slots[i] = Some((key, value.clone()));
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_collision_replaces_the_value_without_aliasing_a_live_reader() {
        let cache = Cache::<_, _, 1>::default();
        cache.put("one", 1);
        let live = cache.get(&"one").unwrap();
        cache.put("two", 2);
        assert!(cache.get(&"one").is_none());
        assert_eq!((*live, *cache.get(&"two").unwrap()), (1, 2));
    }
}
