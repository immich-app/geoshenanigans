//! Frequent street words can fill the entire house-parent limit on their own.
use super::*;
use crate::index::streets::{put_head_row, ranked_importance_units, RankedWay};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BinaryHeap},
    io::Write,
};

type Ranked = (u32, Reverse<u32>, Reverse<u32>, u32);

pub(super) struct Heads {
    words: BTreeMap<Vec<u8>, u32>,
    terms: HashMap<u32, usize>,
}
impl Heads {
    pub(super) fn new(roads: &Roads, counts: &HashMap<(Sub, u32), [u32; 2]>) -> Self {
        let words: BTreeMap<_, _> = counts
            .iter()
            .filter_map(|(&(_, k), c)| {
                let key = roads.terms.get(k);
                (key[0] == T::Partial as u8 && c[0] as usize >= ADDRESS_CANDIDATES)
                    .then(|| (token(key).as_bytes().to_vec(), k))
            })
            .collect();
        let terms = words.values().enumerate().map(|(i, &k)| (k, i)).collect();
        Self { words, terms }
    }
    pub(super) fn keep(&self, names: &mut [Vec<u32>]) {
        for keys in names {
            keys.retain(|t| self.terms.contains_key(t));
        }
    }
    pub(super) fn write(
        &self,
        set: &Path,
        out: &Path,
        tmp: &Path,
        roads: &Roads,
        ids: &HashMap<E, u32>,
    ) -> io::Result<()> {
        let mut table = TableWriter::new(out, STREET_HEADS, tmp)?;
        let mut words =
            crate::build::fst_writer::FstWriter::new(super::super::write::writer(&out.join(STREET_HEAD_WORDS))?)?;
        let count = roads.rows.len() as u32;
        let wiki = crate::build::sources::side(&set.join("street_imp.host"), count)?;
        let raster = crate::build::sources::side(&set.join("street_raster.host"), count)?;
        if wiki.is_some() || raster.is_some() {
            let mut heaps = vec![BinaryHeap::<Reverse<Ranked>>::new(); self.words.len()];
            for (w, road) in roads.rows.iter().enumerate().filter(|(_, r)| r.group != NO_DATA) {
                let terms = &roads.names[road.analysis as usize];
                if terms.is_empty() {
                    continue;
                }
                let id = ids[&entity(K::Street, road.group)?];
                let imp = ranked_importance_units(&wiki, &raster, w as u32, road.rank);
                let rank = (imp, Reverse(id), Reverse(w as u32), road.group);
                for key in terms {
                    let heap = &mut heaps[self.terms[key]];
                    if heap.len() < ADDRESS_CANDIDATES {
                        heap.push(Reverse(rank));
                    } else if let Some(mut worst) = heap.peek_mut() {
                        if rank > worst.0 {
                            *worst = Reverse(rank);
                        }
                    }
                }
            }
            let mut bytes = Vec::new();
            for (row, ((word, _), heap)) in self.words.iter().zip(heaps).enumerate() {
                words.insert(word, row as u64)?;
                table.begin(&[])?;
                // Match the entity and sibling order of a normal posting before tying with core rows.
                let mut rows = heap.into_vec();
                rows.sort_unstable_by_key(|Reverse((_, Reverse(id), Reverse(w), _))| (*id, *w));
                bytes.clear();
                let mut previous = None;
                for Reverse((importance, Reverse(id), Reverse(way), group)) in rows {
                    let row = RankedWay { id, group: entity(K::Street, group)?, way, importance };
                    put_head_row(&mut bytes, previous.as_ref(), &row);
                    previous = Some(row);
                }
                table.append(&bytes)?;
            }
        }
        words.finish()?.flush()?;
        table.finish(&[], &tmp.join(format!("{STREET_HEADS}.blob")))
    }
}
