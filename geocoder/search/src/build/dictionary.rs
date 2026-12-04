use super::{fst_writer::FstWriter, write::writer};
use crate::{constants::*, varint};
use std::{
    collections::VecDeque,
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
};

/// The FST routes a search to a small run of adjacent terms. Keeping their suffixes
/// together lets compression share spelling bytes across source words and variants.
pub(super) struct TermBlocks {
    fst: FstWriter<BufWriter<File>>,
    pending: VecDeque<(Vec<u8>, u64)>,
    bytes: usize,
    min_route: usize,
    previous: Vec<u8>,
    encoded: Vec<u8>,
}

fn shared_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(a, b)| a == b).count()
}

impl TermBlocks {
    pub(super) fn new(out: &Path, stem: &str, min_route: usize) -> io::Result<Self> {
        Ok(Self {
            fst: FstWriter::new(writer(&out.join(format!("{stem}.fst")))?)?,
            pending: Default::default(),
            bytes: 0,
            min_route,
            previous: Vec::new(),
            encoded: Vec::new(),
        })
    }
    pub(super) fn add(&mut self, key: &[u8], posting: u64, out: &mut impl Write, pos: &mut u64) -> io::Result<()> {
        while !self.pending.is_empty()
            && (self.pending.len() == TERM_BLOCK_ROWS || self.bytes + key.len() > TERM_BLOCK_BYTES)
        {
            self.flush_block(key, out, pos)?;
        }
        self.pending.push_back((key.to_vec(), posting));
        self.bytes += key.len();
        Ok(())
    }
    fn flush_block(&mut self, next: &[u8], out: &mut impl Write, pos: &mut u64) -> io::Result<()> {
        let first = &self.pending.front().unwrap().0;
        // Take the shortest prefix distinguishing this group from its two neighbours.
        let distinguish = 1 + shared_prefix(first, next).max(shared_prefix(first, &self.previous));
        // Let the edit automaton reject an impossible spelling in the FST,
        // before faulting a block of keys with unrelated endings.
        let spelling = first.iter().take(self.min_route).position(|&b| b == 0).map_or(self.min_route, |i| i + 1);
        let len = distinguish.max(spelling).min(first.len());
        let route = &first[..len];
        let n = self.pending.iter().take_while(|(key, _)| key.starts_with(route)).count();
        if n == 1 {
            let (key, posting) = self.pending.pop_front().unwrap();
            self.fst.insert(&key, posting << 1)?;
            self.bytes -= key.len();
            self.previous = key;
        } else {
            // A device lookup can reject the whole run before faulting the posting
            // file. Its first and last keys bound the spelling shared by every row.
            let len = if self.min_route == 0 {
                len
            } else {
                let shared = shared_prefix(first, &self.pending[n - 1].0);
                let token = first.iter().position(|&b| b == 0).map_or(first.len(), |end| end + 1);
                len.max(shared.min(token))
            };
            let route = &first[..len];
            self.fst.insert(route, (*pos << 1) | TERM_BLOCK)?;
            self.previous.clear();
            self.previous.extend_from_slice(route);
            self.encoded.clear();
            varint::put(&mut self.encoded, n as u64);
            for (key, posting) in self.pending.drain(..n) {
                let shared = shared_prefix(&self.previous, &key);
                varint::put(&mut self.encoded, (shared - len) as u64);
                varint::put(&mut self.encoded, (key.len() - shared) as u64);
                self.encoded.extend_from_slice(&key[shared..]);
                let value = if posting & INLINE_POSTING != 0 { posting } else { (*pos - (posting >> 1)) << 1 };
                varint::put(&mut self.encoded, value);
                self.bytes -= key.len();
                self.previous = key;
            }
            out.write_all(&self.encoded)?;
            *pos += self.encoded.len() as u64;
        }
        Ok(())
    }
    pub(super) fn finish(mut self, out: &mut impl Write, pos: &mut u64) -> io::Result<()> {
        while !self.pending.is_empty() {
            self.flush_block(&[], out, pos)?;
        }
        self.fst.finish()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_device_route_checks_the_whole_spelling_shared_by_a_block() {
        let tmp = crate::fixture::TempDir::new("spelling-route");
        let mut dict = TermBlocks::new(&tmp.0, "core", DEVICE_TERM_ROUTE_BYTES).unwrap();
        let mut post = Vec::new();
        let mut pos = 0;
        for (id, key) in [b"\x01longsharedname\0a", b"\x01longsharedname\0b"].into_iter().enumerate() {
            dict.add(key, ((id as u64) << 1) | INLINE_POSTING, &mut post, &mut pos).unwrap();
        }
        let path = tmp.0.join("core.fst");
        dict.finish(&mut post, &mut pos).unwrap();
        let map = fst::Map::new(std::fs::read(path).unwrap()).unwrap();
        assert_eq!(map.get(b"\x01longsharedname\0"), Some(TERM_BLOCK));
    }
}
