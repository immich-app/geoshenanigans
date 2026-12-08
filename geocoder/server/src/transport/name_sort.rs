//! Sorted runs share one scratch file. Each run records its byte length so a merge
//! opens only its input cursors, regardless of how many runs follow them.
use super::container::{invalid, ScratchTable};
use std::cmp::Ordering;
use std::collections::{binary_heap::PeekMut, BinaryHeap};
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

const RUN_BYTES: usize = 384 << 10;
const RUN_RECORDS: usize = 16 << 10;
const MERGE_BYTES: usize = 320 << 10;
const READ_BYTES: usize = 2048;
const RUN_HEADER: u64 = 8;

pub(super) struct Sort<'a> {
    dir: &'a Path,
    runs: Option<ScratchTable>,
    count: usize,
    max_key: usize,
    bytes: Vec<u8>,
    offsets: Vec<(u32, u32)>,
}

impl<'a> Sort<'a> {
    pub fn new(dir: &'a Path, bytes: u64, records: u32) -> Self {
        Self {
            dir,
            runs: None,
            count: 0,
            max_key: 0,
            bytes: Vec::with_capacity(bytes.min(RUN_BYTES as u64) as usize),
            offsets: Vec::with_capacity((records as usize).min(RUN_RECORDS)),
        }
    }

    pub fn add(&mut self, key: &[u8], value: u32) -> io::Result<()> {
        if self.bytes.len() + key.len() + 2 > RUN_BYTES || self.offsets.len() == RUN_RECORDS {
            self.flush_run()?;
        }
        self.max_key = self.max_key.max(key.len());
        self.offsets.push((self.bytes.len() as u32, value));
        self.bytes.extend_from_slice(&(key.len() as u16).to_le_bytes());
        self.bytes.extend_from_slice(key);
        Ok(())
    }

    fn ordered(
        bytes: &[u8],
        offsets: &mut [(u32, u32)],
        mut visit: impl FnMut(&[u8], u32) -> io::Result<()>,
    ) -> io::Result<()> {
        let entry = |offset: u32| {
            let b = &bytes[offset as usize..];
            &b[..2 + u16::from_le_bytes([b[0], b[1]]) as usize]
        };
        offsets.sort_unstable_by(|a, b| entry(a.0)[2..].cmp(&entry(b.0)[2..]));
        for &(offset, value) in offsets.iter() {
            visit(entry(offset), value)?;
        }
        Ok(())
    }

    fn flush_run(&mut self) -> io::Result<()> {
        if self.offsets.is_empty() {
            return Ok(());
        }
        let out = match &mut self.runs {
            Some(out) => out,
            None => self.runs.insert(ScratchTable::create(self.dir, "strings.runs")?),
        };
        let len = self.bytes.len() + 4 * self.offsets.len();
        out.write_all(&(len as u64).to_le_bytes())?;
        Self::ordered(&self.bytes, &mut self.offsets, |record, value| {
            out.write_all(&value.to_le_bytes())?;
            out.write_all(record)
        })?;
        self.count += 1;
        self.offsets.clear();
        self.bytes.clear();
        Ok(())
    }

    pub fn sorted(mut self, mut visit: impl FnMut(&[u8], u32) -> io::Result<()>) -> io::Result<()> {
        if self.count == 0 {
            return Self::ordered(&self.bytes, &mut self.offsets, |record, value| visit(&record[2..], value));
        }
        self.flush_run()?;
        drop(self.bytes);
        drop(self.offsets);
        let mut runs = self.runs.take().unwrap();
        // Short names can share more cursors within the same memory budget.
        let fan_in = MERGE_BYTES / (READ_BYTES + self.max_key + size_of::<Cursor>());
        while self.count > 0 {
            let mut at = 0;
            let mut next =
                if self.count > fan_in { Some(ScratchTable::create(self.dir, "strings.merge")?) } else { None };
            for group in (0..self.count).step_by(fan_in) {
                let mut cursors = BinaryHeap::with_capacity(self.count.min(fan_in));
                let mut size = 0;
                for _ in group..(group + fan_in).min(self.count) {
                    let mut reader = runs.buffered_cursor(at, READ_BYTES)?;
                    let mut len = [0; 8];
                    reader.read_exact(&mut len)?;
                    let len = u64::from_le_bytes(len);
                    at += RUN_HEADER + len;
                    size += len;
                    let mut cursor = Cursor { reader, left: len, key: Vec::new(), value: 0 };
                    cursor.advance()?;
                    cursors.push(cursor);
                }
                if let Some(out) = &mut next {
                    out.write_all(&size.to_le_bytes())?;
                }
                while let Some(mut c) = cursors.peek_mut() {
                    if let Some(out) = &mut next {
                        out.write_all(&c.value.to_le_bytes())?;
                        out.write_all(&(c.key.len() as u16).to_le_bytes())?;
                        out.write_all(&c.key)?;
                    } else {
                        visit(&c.key, c.value)?;
                    }
                    if c.left == 0 {
                        PeekMut::pop(c);
                    } else {
                        c.advance()?;
                    }
                }
            }
            let Some(next) = next else { break };
            self.count = self.count.div_ceil(fan_in);
            runs = next;
        }
        Ok(())
    }
}

struct Cursor {
    reader: BufReader<File>,
    left: u64,
    key: Vec<u8>,
    value: u32,
}

impl Cursor {
    fn advance(&mut self) -> io::Result<()> {
        let mut header = [0; 6];
        self.reader.read_exact(&mut header)?;
        self.value = u32::from_le_bytes(header[..4].try_into().unwrap());
        let n = u16::from_le_bytes([header[4], header[5]]) as usize;
        self.left = self.left.checked_sub((header.len() + n) as u64).ok_or_else(|| invalid("short string sort run"))?;
        if n > self.key.capacity() {
            self.key = Vec::with_capacity(n);
        }
        self.key.resize(n, 0);
        self.reader.read_exact(&mut self.key)
    }
}

impl Ord for Cursor {
    fn cmp(&self, other: &Self) -> Ordering {
        other.key.cmp(&self.key)
    }
}
impl PartialOrd for Cursor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Cursor {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl Eq for Cursor {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{scratch_dir::ScratchDir, strings::MAX_STRING};

    #[test]
    fn long_keys_merge_in_order_across_intermediate_runs() {
        const KEYS: u8 = 64;
        let dir = ScratchDir::new();
        let mut sort = Sort::new(dir.path(), u64::from(KEYS) * (MAX_STRING + 2) as u64, KEYS.into());
        let mut key = vec![b'a'; MAX_STRING];
        for i in (0..KEYS).rev() {
            key[MAX_STRING - 1] = b'!' + i;
            sort.add(&key, u32::from(KEYS - i)).unwrap();
        }
        let fan_in = MERGE_BYTES / (READ_BYTES + MAX_STRING + size_of::<Cursor>());
        assert!(sort.count > fan_in);
        let mut i = 0;
        sort.sorted(|got, value| {
            key[MAX_STRING - 1] = b'!' + i;
            assert_eq!(got, key);
            assert_eq!(value, u32::from(KEYS - i));
            i += 1;
            Ok(())
        }).unwrap();
        assert_eq!(i, KEYS);
    }
}
