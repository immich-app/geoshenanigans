use super::*;
use crate::{
    build::{fst_writer::FstWriter, write::writer},
    index::streets::NumberTarget,
    text::housenumber,
};
use std::fs::File;
use std::io::{BufWriter, Write};

pub(super) struct Numbers {
    forms: Pool<String>,
    rows: BufWriter<File>,
    budget: usize,
    // A number's spelling and word boundaries are identical on every carrier.
    analyses: HashMap<String, (u32, Vec<u32>)>,
    term_ids: HashMap<u32, Vec<u32>>,
}
impl Numbers {
    pub fn new(tmp: &Path, budget: usize) -> io::Result<Self> {
        Ok(Self {
            forms: Default::default(),
            rows: writer(&tmp.join("unsorted-houses"))?,
            budget,
            analyses: HashMap::new(),
            term_ids: HashMap::new(),
        })
    }
    pub fn add(
        &mut self,
        value: &str,
        way: Option<(u32, u32)>,
        target: NumberTarget,
        seen: &mut Vec<u32>,
    ) -> io::Result<Option<u32>> {
        if !self.analyses.contains_key(value) {
            let Some(canon) = housenumber::canonical(value) else { return Ok(None) };
            let id = self.forms.intern(canon.clone());
            let full = canon.replace(housenumber::OPTIONAL_SPACE, " ");
            let words: BTreeSet<_> = full
                .split_whitespace()
                .filter(|s| *s != full)
                .filter_map(housenumber::canonical)
                .map(|s| self.forms.intern(s))
                .filter(|&s| s != id)
                .collect();
            self.analyses.insert(value.to_owned(), (id, words.into_iter().collect()));
        }
        let (id, words) = &self.analyses[value];
        if seen.contains(id) {
            return Ok(None);
        }
        seen.push(*id);
        if let Some((group, slot)) = way {
            let (kind, record) = match target {
                NumberTarget::Entity(e) => (if e.kind() == K::Poi { 2 } else { 1 }, e.record()),
                NumberTarget::Address(i) => (0, i),
            };
            for &key in std::iter::once(id).chain(words) {
                let mut bytes = [0u8; size_of::<[u32; 6]>()];
                crate::sort::SortRecord::put(&[group, key, *id, slot, kind, record], &mut bytes);
                self.rows.write_all(&bytes)?;
            }
        }
        Ok(Some(*id))
    }
    pub fn keys(&mut self, id: u32, out: &mut Emissions) -> &[u32] {
        self.term_ids.entry(id).or_insert_with(|| {
            hkeys(self.forms.get(id))
                .into_iter()
                .map(|k| {
                    let key = out.keys.intern(k);
                    // A number found only in way lists still has a lookup token with zero name frequency.
                    out.counts.entry((Sub::Addr, key)).or_default();
                    key
                })
                .collect()
        })
    }
    pub fn finish(mut self, groups: &[u32], out: &Path, tmp: &Path) -> io::Result<u64> {
        drop(self.analyses);
        drop(self.term_ids);
        drop(self.forms.values);
        let mut fst = FstWriter::new(writer(&out.join("addr.hnd"))?)?;
        fn leading(s: &str) -> (&str, &str) {
            let end = s.bytes().take_while(u8::is_ascii_digit).count();
            let (n, tail) = s.split_at(end);
            (n.trim_start_matches('0'), tail)
        }
        let mut keys: Vec<_> = self.forms.ids.into_iter().collect();
        keys.sort_unstable_by(|a, b| {
            let (x, xt) = leading(&a.0);
            let (y, yt) = leading(&b.0);
            (x.len(), x, xt, &a.0).cmp(&(y.len(), y, yt, &b.0))
        });
        let mut ids = vec![0; keys.len()];
        let mut strings = TableWriter::new(out, "addr.str", tmp)?;
        for (new, (s, old)) in keys.iter_mut().enumerate() {
            ids[*old as usize] = new as u32;
            *old = new as u32;
            strings.begin(&[])?;
            strings.append(s.as_bytes())?;
        }
        keys.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        for (k, id) in keys {
            fst.insert(k.as_bytes(), id.into())?;
        }
        fst.finish()?.flush()?;

        strings.finish(&[], &tmp.join("addr.str.blob"))?;
        let mut lists = TableWriter::new(out, "addr.hn", tmp)?;
        self.rows.flush()?;
        let bytes = crate::index::map(&tmp.join("unsorted-houses"))?;
        let mut sort = ExternalSort::fixed(self.budget, tmp, "numbers".into())?;
        for b in bytes.chunks_exact(size_of::<[u32; 6]>()) {
            let mut r = <[u32; 6] as crate::sort::SortRecord>::get(b);
            r[1] = ids[r[1] as usize];
            r[2] = ids[r[2] as usize];
            sort.push(&[], r)?;
        }
        drop(bytes);
        let mut input = sort.finish()?.merge(tmp, "number-merge")?;
        let mut key = Vec::new();
        let mut next = input.next(&mut key)?;
        let mut count = 0;
        let mut buf = Vec::new();
        let mut directory = Vec::new();
        let mut block = Vec::with_capacity(NUMBER_BLOCK_ROWS);
        let mut head = Vec::new();
        for (group, &ways) in groups.iter().enumerate() {
            lists.begin(&[])?;
            buf.clear();
            directory.clear();
            let mut rows = 0;
            loop {
                let row = next.filter(|r| r[0] as usize == group);
                if let Some(row) = row {
                    block.push(row);
                    rows += 1;
                    next = input.next(&mut key)?;
                }
                if block.len() == NUMBER_BLOCK_ROWS || (row.is_none() && !block.is_empty()) {
                    number_block(&block, ways > 1, &mut buf, &mut directory)?;
                    block.clear();
                }
                if row.is_none() {
                    break;
                }
            }
            if rows > 0 {
                head.clear();
                varint::put(&mut head, rows as u64);
                lists.append(&head)?;
                // One block is found without a directory.
                if rows > NUMBER_BLOCK_ROWS {
                    lists.append(&directory)?;
                }
                lists.append(&buf)?;
                count += rows as u64;
            }
        }
        lists.finish(&[], &tmp.join("addr.hn.blob"))?;
        Ok(count)
    }
}

/// A block of a street's number rows, sorted by number id: with more than one way, the rows'
/// way ordinals packed at the width of the largest; then each row's number id delta with its
/// partial flag, the whole number of a partial row, and its target.
fn number_block(block: &[[u32; 6]], ordinals: bool, buf: &mut Vec<u8>, directory: &mut Vec<u8>) -> io::Result<()> {
    let start = u32::try_from(buf.len()).map_err(super::super::write::invalid_size)?;
    directory.extend(block[0][1].to_le_bytes());
    directory.extend(start.to_le_bytes());
    if ordinals {
        let width = varint::width(block.iter().map(|r| r[3]).max().unwrap_or(0));
        buf.push(width);
        varint::put_bits(buf, block.iter().map(|r| r[3]), width);
    }
    let (mut previous, mut last_target) = (0, 0i64);
    for &[_, id, whole, _, entity, target] in block {
        varint::put(buf, (u64::from(id - previous) << 1) | u64::from(whole != id));
        if whole != id {
            varint::put(buf, varint::signed(i64::from(whole) - i64::from(id)));
        }
        varint::put(buf, (varint::signed(i64::from(target) - last_target) << 2) | u64::from(entity));
        previous = id;
        last_target = target.into();
    }
    Ok(())
}
