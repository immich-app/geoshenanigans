use super::{number, small};
use crate::constants::*;
use std::{cmp::Reverse, collections::BinaryHeap};

#[derive(Clone, Copy)]
pub struct PostingList<'a> {
    pub count: u32,
    pub addr_count: u32,
    pub df: u32,
    skips: &'a [u8],
    deltas: &'a [u8],
    head: &'a [u8],
    singleton: Option<u32>,
    entities: u32,
}
impl<'a> PostingList<'a> {
    pub(super) fn read(bytes: &'a [u8], value: u64, entities: u32, counted: bool) -> Option<Self> {
        if value & INLINE_POSTING != 0 {
            let id = u32::try_from(value >> 1).ok()?;
            return (id < entities).then_some(Self {
                count: 1,
                addr_count: 0,
                df: 1,
                skips: &[],
                deltas: &[],
                head: &[],
                singleton: Some(id),
                entities,
            });
        }
        let mut at = usize::try_from(value >> 1).ok()?;
        let count = small(bytes, &mut at)?;
        let df = if counted { small(bytes, &mut at)? } else { count };
        let addr_count = small(bytes, &mut at)?;
        let n = df / SKIP_EVERY;
        let len = small(bytes, &mut at)? as usize;
        if df > entities || len < df as usize {
            return None;
        }
        let tail = bytes.get(at..)?;
        let (skips, tail) = tail.split_at_checked((n as usize).checked_mul(SKIP_BYTES)?)?;
        let (deltas, tail) = tail.split_at_checked(len)?;
        let head = tail.get(..if df >= TOPK_MIN_DF { 4 * TOPK_PER_TERM } else { 0 })?;
        Some(Self { count, addr_count, df, skips, deltas, head, singleton: None, entities })
    }
    pub fn head(&self) -> impl Iterator<Item = u32> + '_ {
        self.head.chunks_exact(4).filter_map(|b| number(b, 0).filter(|&n| n < self.entities))
    }
    pub fn ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.seek(0)
    }
    /// A skip names the last id of a complete block and the first byte after it.
    pub fn seek(&self, target: u32) -> impl Iterator<Item = u32> + '_ {
        let mut cursor = self.cursor();
        let mut target = Some(target);
        std::iter::from_fn(move || {
            let id = cursor.advance_to(target?)?;
            target = id.checked_add(1);
            Some(id)
        })
        .fuse()
    }

    pub(crate) fn cursor(self) -> PostingCursor<'a> {
        PostingCursor { list: self, row: 0, at: 0, last: 0, known_from: None, current: None }
    }
    /// Top eligible entities by their stored importance order. The callback returns the
    /// build-time importance for each eligible id. A selective filter may exhaust the head.
    pub fn best(&self, limit: usize, eligible: impl FnMut(u32) -> Option<u32>) -> Vec<u32> {
        self.best_in(limit, std::slice::from_ref(&(0..self.entities)), eligible)
    }
    /// The ranges are sorted, disjoint and half-open. Seek directly to the
    /// first posting in each range, also when the entire head was excluded.
    pub fn best_in(
        &self,
        limit: usize,
        ranges: &[std::ops::Range<u32>],
        mut eligible: impl FnMut(u32) -> Option<u32>,
    ) -> Vec<u32> {
        self.select(limit, ranges, None, None, |id| eligible(id).map(|score| (u64::from(score), ())))
            .into_iter()
            .map(|(id, ())| id)
            .collect()
    }
    pub(crate) fn select<T: Ord>(
        &self,
        limit: usize,
        ranges: &[std::ops::Range<u32>],
        walk: Option<&[std::ops::Range<u32>]>,
        tail_ceiling: Option<u64>,
        mut eligible: impl FnMut(u32) -> Option<(u64, T)>,
    ) -> Vec<(u32, T)> {
        if limit == 0 {
            return Vec::new();
        }
        let mut seen = Vec::new();
        let mut out = Vec::new();
        let mut heap = BinaryHeap::new();
        for id in self.head() {
            if !ranges.get(ranges.partition_point(|r| r.end <= id)).is_some_and(|r| r.contains(&id)) {
                continue;
            }
            seen.push(id);
            if let Some((imp, value)) = eligible(id) {
                if walk.is_none() {
                    out.push((id, value));
                    if out.len() == limit {
                        return out;
                    }
                } else {
                    heap.push(Reverse((imp, Reverse(id), value)));
                    if heap.len() > limit {
                        heap.pop();
                    }
                }
            }
        }
        seen.sort_unstable();
        let need = limit - out.len();
        for r in walk.unwrap_or(ranges) {
            if heap.len() == need
                && tail_ceiling.is_some_and(|bound| heap.peek().is_some_and(|Reverse((score, _, _))| *score > bound))
            {
                break;
            }
            for id in self.seek(r.start).take_while(|&id| id < r.end).filter(|id| seen.binary_search(id).is_err()) {
                if let Some((imp, value)) = eligible(id) {
                    heap.push(Reverse((imp, Reverse(id), value)));
                    if heap.len() > need {
                        heap.pop();
                    }
                }
            }
        }
        out.extend(heap.into_sorted_vec().into_iter().map(|Reverse((_, Reverse(id), value))| (id, value)));
        out
    }
}

/// A head or a new biased range may move backwards. Contiguous tail checks
/// retain their position and only consult the skip table when crossing blocks.
#[derive(Clone, Copy)]
pub(crate) struct PostingCursor<'a> {
    list: PostingList<'a>,
    row: u32,
    at: usize,
    last: u32,
    /// First target for which the last decoded successor still applies.
    known_from: Option<u32>,
    current: Option<u32>,
}
#[cfg(test)]
thread_local! { static DECODED_DELTAS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(crate) static CURSOR_SEEKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
impl<'a> PostingCursor<'a> {
    pub(crate) fn list(&self) -> PostingList<'a> {
        self.list
    }

    pub(crate) fn advance_to(&mut self, target: u32) -> Option<u32> {
        #[cfg(test)]
        CURSOR_SEEKS.with(|n| n.set(n.get() + 1));
        let back = self.known_from.is_some_and(|first| target < first);
        if !back && self.known_from.is_some() && self.current.is_none_or(|n| n >= target) {
            return self.current;
        }
        self.known_from = Some(target);
        self.current = None;
        let list = self.list;
        if let Some(id) = list.singleton {
            self.current = (id >= target).then_some(id);
            self.known_from = Some(if self.current.is_some() { 0 } else { id + 1 });
            return self.current;
        }
        let block = self.row as usize / SKIP_EVERY as usize;
        if back
            || (target.saturating_sub(self.last) > SKIP_EVERY - self.row % SKIP_EVERY
                && number(list.skips, block * SKIP_BYTES).is_some_and(|n| n < target))
        {
            let (mut lo, mut hi) = (if back { 0 } else { block }, list.skips.len() / SKIP_BYTES);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if number(list.skips, mid * SKIP_BYTES)? < target {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            (self.last, self.at) = if lo == 0 {
                (0, 0)
            } else {
                let i = (lo - 1) * SKIP_BYTES;
                (number(list.skips, i)?, number(list.skips, i + 4)? as usize)
            };
            self.row = lo as u32 * SKIP_EVERY;
        }
        while self.row < list.df {
            #[cfg(test)]
            DECODED_DELTAS.with(|n| n.set(n.get() + 1));
            let delta = small(list.deltas, &mut self.at)?;
            if self.row != 0 && delta == 0 {
                break;
            }
            let previous = self.last;
            self.last = previous.checked_add(delta)?;
            self.row += 1;
            if self.last >= list.entities {
                break;
            }
            if self.last >= target {
                self.current = Some(self.last);
                self.known_from = Some(if self.row == 1 { 0 } else { previous + 1 });
                break;
            }
        }
        if self.current.is_none() && self.row == list.df && self.last < list.entities {
            self.known_from = Some(if list.df == 0 { 0 } else { self.last + 1 });
        }
        self.current
    }
}

/// The next match in any of several postings, for monotonically increasing targets.
pub(crate) struct PostingUnion<'a> {
    lists: Vec<PostingCursor<'a>>,
    heads: Option<BinaryHeap<Reverse<(u32, usize)>>>,
}

impl<'a> PostingUnion<'a> {
    pub(crate) fn new(lists: Vec<PostingCursor<'a>>) -> Self {
        Self { lists, heads: None }
    }
    pub(crate) fn seek(&mut self, target: u32) -> Option<u32> {
        if self.lists.len() >= POSTING_HEAP_MIN_LISTS {
            let heads = self.heads.get_or_insert_with(|| {
                self.lists
                    .iter_mut()
                    .enumerate()
                    .filter_map(|(i, list)| list.advance_to(target).map(|id| Reverse((id, i))))
                    .collect()
            });
            loop {
                let mut first = heads.peek_mut()?;
                let Reverse((id, i)) = *first;
                if id >= target {
                    return Some(id);
                }
                if let Some(next) = self.lists[i].advance_to(target) {
                    *first = Reverse((next, i));
                } else {
                    std::collections::binary_heap::PeekMut::pop(first);
                }
            }
        }
        let mut next = None;
        for list in &mut self.lists {
            if let Some(id) = list.advance_to(target) {
                if id == target {
                    return Some(id);
                }
                next = Some(next.map_or(id, |n: u32| n.min(id)));
            }
        }
        next
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_union_of_sparse_spellings_seeks_only_the_postings_that_fall_behind() {
        let n = 64;
        let mut union = PostingUnion::new(
            (0..n)
                .map(|i| {
                    PostingList::read(&[], (u64::from(2 * i) << 1) | INLINE_POSTING, n * 2, false).unwrap().cursor()
                })
                .collect(),
        );
        CURSOR_SEEKS.with(|c| c.set(0));
        for target in 0..n * 2 {
            let expected = target.div_ceil(2) * 2;
            assert_eq!(union.seek(target), (expected < n * 2).then_some(expected));
        }
        assert_eq!(union.seek(n * 2 + 10), None);
        assert!(CURSOR_SEEKS.with(|c| c.get()) <= 2 * n as usize, "{} cursor seeks", CURSOR_SEEKS.with(|c| c.get()));
    }

    #[test]
    fn overlapping_posting_lists_keep_the_next_shared_id_across_jumps() {
        let list = PostingList {
            count: 4,
            addr_count: 0,
            df: 4,
            skips: &[],
            deltas: &[0, 10, 20, 40],
            head: &[],
            singleton: None,
            entities: 100,
        };
        for len in [1, POSTING_HEAP_MIN_LISTS] {
            let mut union = PostingUnion::new(vec![list.cursor(); len]);
            for (target, next) in [(5, Some(10)), (10, Some(10)), (25, Some(30)), (65, Some(70)), (90, None)] {
                assert_eq!(union.seek(target), next);
            }
        }
    }

    #[test]
    fn ranked_probes_within_a_posting_gap_reuse_its_successor() {
        let mut deltas = Vec::new();
        for delta in [7, 1000, 32] {
            crate::varint::put(&mut deltas, delta);
        }
        let list = PostingList {
            count: 3,
            addr_count: 0,
            df: 3,
            skips: &[],
            deltas: &deltas,
            head: &[],
            singleton: None,
            entities: 2000,
        };
        let mut cursor = list.cursor();
        assert_eq!(cursor.advance_to(500), Some(1007));
        DECODED_DELTAS.with(|n| n.set(0));
        for id in [1007, 8, 400, 14, 999] {
            assert_eq!(cursor.advance_to(id), Some(1007));
        }
        assert_eq!(DECODED_DELTAS.with(|n| n.get()), 0);
        for (id, want) in
            [(7, Some(7)), (1, Some(7)), (1008, Some(1039)), (2000, None), (1040, None), (1039, Some(1039))]
        {
            assert_eq!(cursor.advance_to(id), want);
        }
    }
}
