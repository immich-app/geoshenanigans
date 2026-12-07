//! Sorted runs share one scratch file. Each run records its byte length so a merge
//! opens only its input cursors, regardless of how many runs follow them.
use super::container::{invalid, ScratchTable};
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

const RUN_BYTES: usize = 384 << 10;
const RUN_RECORDS: usize = 16 << 10;
const FAN_IN: usize = 6;
const RUN_HEADER: u64 = 8;

pub(super) struct Sort<'a> {
    dir: &'a Path,
    runs: ScratchTable,
    count: usize,
    bytes: Vec<u8>,
    offsets: Vec<(u32, u32)>,
}

impl<'a> Sort<'a> {
    pub fn new(dir: &'a Path) -> io::Result<Self> {
        Ok(Self {
            dir,
            runs: ScratchTable::create(dir, "strings.runs")?,
            count: 0,
            bytes: Vec::with_capacity(RUN_BYTES),
            offsets: Vec::with_capacity(RUN_RECORDS),
        })
    }

    pub fn add(&mut self, key: &[u8], value: u32) -> io::Result<()> {
        if self.bytes.len() + key.len() + 2 > RUN_BYTES || self.offsets.len() == RUN_RECORDS {
            self.flush_run()?;
        }
        self.offsets.push((self.bytes.len() as u32, value));
        self.bytes.extend_from_slice(&(key.len() as u16).to_le_bytes());
        self.bytes.extend_from_slice(key);
        Ok(())
    }

    fn flush_run(&mut self) -> io::Result<()> {
        if self.offsets.is_empty() {
            return Ok(());
        }
        let entry = |offset: u32| {
            let b = &self.bytes[offset as usize..];
            &b[..2 + u16::from_le_bytes([b[0], b[1]]) as usize]
        };
        self.offsets.sort_unstable_by(|a, b| entry(a.0)[2..].cmp(&entry(b.0)[2..]));
        let len = self.bytes.len() + 4 * self.offsets.len();
        self.runs.write_all(&(len as u64).to_le_bytes())?;
        for &(offset, value) in &self.offsets {
            self.runs.write_all(&value.to_le_bytes())?;
            self.runs.write_all(entry(offset))?;
        }
        self.count += 1;
        self.offsets.clear();
        self.bytes.clear();
        Ok(())
    }

    pub fn sorted(mut self, mut visit: impl FnMut(&[u8], u32) -> io::Result<()>) -> io::Result<()> {
        self.flush_run()?;
        drop(self.bytes);
        drop(self.offsets);
        while self.count > 0 {
            let mut at = 0;
            let mut next = ScratchTable::create(self.dir, "strings.merge")?;
            let last = self.count <= FAN_IN;
            for group in (0..self.count).step_by(FAN_IN) {
                let mut cursors = Vec::with_capacity(FAN_IN);
                let mut size = 0;
                for _ in group..(group + FAN_IN).min(self.count) {
                    let mut reader = self.runs.cursor(at)?;
                    let mut len = [0; 8];
                    reader.read_exact(&mut len)?;
                    let len = u64::from_le_bytes(len);
                    at += RUN_HEADER + len;
                    size += len;
                    let mut cursor = Cursor {
                        reader,
                        left: len,
                        key: Vec::new(),
                        value: 0,
                    };
                    cursor.advance()?;
                    cursors.push(cursor);
                }
                if !last {
                    next.write_all(&size.to_le_bytes())?;
                }
                while !cursors.is_empty() {
                    let i = (0..cursors.len()).min_by(|&i, &j| cursors[i].key.cmp(&cursors[j].key)).unwrap();
                    let c = &mut cursors[i];
                    if last {
                        visit(&c.key, c.value)?;
                    } else {
                        next.write_all(&c.value.to_le_bytes())?;
                        next.write_all(&(c.key.len() as u16).to_le_bytes())?;
                        next.write_all(&c.key)?;
                    }
                    if c.left == 0 {
                        cursors.swap_remove(i);
                    } else {
                        c.advance()?;
                    }
                }
            }
            if last {
                break;
            }
            self.count = self.count.div_ceil(FAN_IN);
            self.runs = next;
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
        self.left = self
            .left
            .checked_sub((header.len() + n) as u64)
            .ok_or_else(|| invalid("short string sort run"))?;
        if n > self.key.capacity() {
            self.key = Vec::with_capacity(n);
        }
        self.key.resize(n, 0);
        self.reader.read_exact(&mut self.key)
    }
}
