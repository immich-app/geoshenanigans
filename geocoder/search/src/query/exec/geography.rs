//! Geographic members of address words. A core posting list's members are read once and
//! shared by every reading, entity space and spelling union that includes the list.
use super::*;
use crate::index::entities::EntityRef;
use std::sync::{Arc, OnceLock};

/// The geographic entities of core posting lists.
#[derive(Default)]
pub(super) struct Places {
    /// Area records, ascending.
    areas: Vec<u32>,
    /// Packed rows of every geographic entity, ascending; kept only for a filed parent's word.
    parents: Vec<u32>,
    /// Visible place nodes by latitude.
    nodes: Vec<PlaceNode>,
    fuzzy_areas: OnceLock<Arc<address::FuzzyAreas>>,
}

impl Places {
    pub(super) fn read(core: &CoreIndex, geo: &Index, offsets: &[u64], filed: bool) -> Self {
        let mut places = Places::default();
        for &offset in offsets {
            let Some(list) = core.terms.posting(PostingRef { sub: Sub::Core, offset }) else { continue };
            for e in core.geographic_entities(list) {
                if filed {
                    places.parents.push(e.packed());
                }
                if e.kind() == EntityKind::Area {
                    places.areas.push(e.record());
                } else {
                    #[cfg(test)]
                    CONTEXT_NODE_READS.with(|n| n.set(n.get() + 1));
                    if let Some(n) = geo.place_node_record(e.record()).filter(|n| n.is_visible()) {
                        places.nodes.push(n);
                    }
                }
            }
        }
        places.finish();
        places
    }

    fn merge(parts: &[Arc<Places>]) -> Self {
        let mut places = Places::default();
        for p in parts {
            places.areas.extend_from_slice(&p.areas);
            places.parents.extend_from_slice(&p.parents);
            places.nodes.extend_from_slice(&p.nodes);
        }
        places.finish();
        places
    }

    fn finish(&mut self) {
        self.areas.sort_unstable();
        self.areas.dedup();
        self.parents.sort_unstable();
        self.parents.dedup();
        self.nodes.sort_unstable_by(|a, b| a.lat.total_cmp(&b.lat));
    }

    fn is_empty(&self) -> bool {
        self.areas.is_empty() && self.parents.is_empty() && self.nodes.is_empty()
    }

    fn bytes(&self) -> usize {
        (self.areas.capacity() + self.parents.capacity()) * size_of::<u32>()
            + self.nodes.capacity() * size_of::<PlaceNode>()
            + address::FuzzyAreas::storage(self.nodes.len())
    }

    fn cover(&self) -> Arc<address::FuzzyAreas> {
        Arc::clone(self.fuzzy_areas.get_or_init(|| Arc::new(address::FuzzyAreas::new(&self.nodes))))
    }
}

/// An address word's members over the posting lists of its spellings, in one entity space.
#[derive(Default)]
pub(super) struct Geography {
    /// The entity ranges of its areas.
    pub ranges: Vec<Range<u32>>,
    /// Large members shared with other words and requests, then the rest merged.
    parts: Vec<Arc<Places>>,
}

impl Geography {
    /// `ranges` gives the entity ranges of area records.
    pub(super) fn compose(
        parts: Vec<Arc<Places>>,
        ranges: impl FnOnce(&mut dyn Iterator<Item = u32>) -> Vec<Range<u32>>,
    ) -> Self {
        let (mut parts, small): (Vec<_>, Vec<_>) =
            parts.into_iter().filter(|p| !p.is_empty()).partition(|p| p.nodes.len() >= SHARED_PLACE_NODES);
        match small.len() {
            0 => {}
            1 => parts.extend(small),
            _ => parts.push(Arc::new(Places::merge(&small))),
        }
        let ranges = ranges(&mut parts.iter().flat_map(|p| p.areas.iter().copied()));
        Self { ranges, parts }
    }

    /// A device reads every list into one part and keeps no area records.
    pub(super) fn single(
        mut places: Places,
        ranges: impl FnOnce(&mut dyn Iterator<Item = u32>) -> Vec<Range<u32>>,
    ) -> Self {
        let ranges = ranges(&mut places.areas.iter().copied());
        places.areas = Vec::new();
        Self { ranges, parts: if places.is_empty() { Vec::new() } else { vec![Arc::new(places)] } }
    }

    #[cfg(test)]
    pub(super) fn node_count(&self) -> usize {
        self.parts.iter().map(|p| p.nodes.len()).sum()
    }

    pub(super) fn has_nodes(&self) -> bool {
        self.parts.iter().any(|p| !p.nodes.is_empty())
    }

    pub(super) fn node_sets(&self) -> NodeSets<'_> {
        NodeSets(&self.parts)
    }

    pub(super) fn holds_area(&self, slot: u32) -> bool {
        self.parts.iter().any(|p| p.areas.binary_search(&slot).is_ok())
    }

    /// Whether polygon `slot` is one of the areas, or a part of one that the builder leaves out of
    /// search: no entity stands for that part, so the word holds its kept part, an unflagged
    /// polygon of its boundary key (build::sources::KeptParts).
    pub(super) fn holds_part(&self, geo: &Index, slot: u32) -> bool {
        if self.holds_area(slot) {
            return true;
        }
        let Some(part) = geo.admin_polygon(slot).filter(|p| p.secondary_part) else { return false };
        let key = query_server::boundary_key(&part);
        self.parts
            .iter()
            .flat_map(|p| &p.areas)
            .any(|&area| geo.admin_polygon(area).is_some_and(|a| query_server::boundary_key(&a) == key))
    }

    pub(super) fn holds_parent(&self, e: EntityRef) -> bool {
        self.parts.iter().any(|p| p.parents.binary_search(&e.packed()).is_ok())
    }

    /// The fuzzy areas of every part with place nodes, built on first use.
    pub(super) fn covers(&self) -> impl Iterator<Item = Arc<address::FuzzyAreas>> + '_ {
        self.parts.iter().filter(|p| !p.nodes.is_empty()).map(|p| p.cover())
    }

    /// The fuzzy areas of every part with place nodes, once all of them are built.
    pub(super) fn built_covers(&self) -> Option<Vec<Arc<address::FuzzyAreas>>> {
        self.parts.iter().filter(|p| !p.nodes.is_empty()).map(|p| p.fuzzy_areas.get().cloned()).collect()
    }

    pub(super) fn device_bytes(&self) -> usize {
        self.ranges.capacity() * size_of::<Range<u32>>()
            + self.parts.iter().map(|p| p.nodes.capacity() * size_of::<PlaceNode>()).sum::<usize>()
    }
}

/// The place nodes of a word's parts.
#[derive(Clone, Copy)]
pub(super) struct NodeSets<'g>(&'g [Arc<Places>]);

impl<'g> NodeSets<'g> {
    pub(super) fn iter(self) -> impl Iterator<Item = &'g [PlaceNode]> {
        self.0.iter().map(|p| p.nodes.as_slice()).filter(|n| !n.is_empty())
    }
}

/// Members of core posting lists by (offset, whether filed parents are kept), least recently used out.
pub(super) struct Cache(crate::index::cache::ReadCache<(u64, bool), Places>);
impl Default for Cache {
    fn default() -> Self {
        Self(crate::index::cache::ReadCache::new(ADDRESS_GEOGRAPHY_CACHE_BYTES, ADDRESS_GEOGRAPHY_CACHE_ENTRIES))
    }
}
impl Cache {
    pub(super) fn get(&self, key: (u64, bool), read: impl FnOnce(u64, bool) -> Places) -> Arc<Places> {
        self.0.get(key, |&(offset, filed)| read(offset, filed), |_, places| places.bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(lat: f32) -> PlaceNode {
        PlaceNode {
            lat,
            lng: 0.,
            name_id: 0,
            place_type: 0,
            _pad1: 0,
            rank_address: 16,
            parent_poly_id: query_server::NO_DATA,
        }
    }

    fn places(areas: &[u32], nodes: usize) -> Arc<Places> {
        let mut p =
            Places { areas: areas.to_vec(), nodes: (0..nodes).map(|i| node(i as f32)).collect(), ..Default::default() };
        p.finish();
        Arc::new(p)
    }

    #[test]
    fn geographic_cache_distinguishes_lists_and_filing() {
        let cache = Cache::default();
        let value = cache.get((7, false), |_, _| Places::default());
        assert!(Arc::ptr_eq(&value, &cache.get((7, false), |_, _| panic!("shared posting rebuilt"))));
        for other in [(7, true), (8, false)] {
            assert!(!Arc::ptr_eq(&value, &cache.get(other, |_, _| Places::default())));
        }
    }

    #[test]
    fn small_parts_merge_and_large_parts_stay_shared() {
        let large = places(&[4], SHARED_PLACE_NODES);
        let parts = vec![places(&[9, 2], 3), Arc::clone(&large), places(&[], 0), places(&[2], 1)];
        let g = Geography::compose(parts, |slots| {
            let mut ranges: Vec<_> = slots.map(|s| s..s + 1).collect();
            ranges.sort_unstable_by_key(|r| r.start);
            ranges
        });
        assert_eq!(g.ranges, [2..3, 4..5, 9..10], "every part's area records give the ranges");
        assert_eq!(g.parts.len(), 2);
        assert!(Arc::ptr_eq(&g.parts[0], &large));
        assert_eq!(g.node_count(), SHARED_PLACE_NODES + 4);
        assert_eq!(g.node_sets().iter().count(), 2);
        assert!([2, 4, 9].iter().all(|&s| g.holds_area(s)) && !g.holds_area(3));
        let merged = &g.parts[1].nodes;
        assert!(merged.windows(2).all(|w| w[0].lat <= w[1].lat), "merged nodes keep latitude order");
    }

    #[test]
    fn covers_count_as_built_only_when_every_part_with_nodes_has_one() {
        let parts = vec![places(&[], SHARED_PLACE_NODES), places(&[], SHARED_PLACE_NODES), places(&[1], 0)];
        let g = Geography::compose(parts, |_| Vec::new());
        assert!(g.built_covers().is_none());
        g.parts[0].cover();
        assert!(g.built_covers().is_none());
        assert_eq!(g.covers().count(), 2);
        assert_eq!(g.built_covers().map(|c| c.len()), Some(2));
    }
}
