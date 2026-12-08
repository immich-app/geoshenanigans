//! First-use names and sorted unused names form two NUL-terminated pools. Between
//! them, each group has one first-use bit per row (LSB first) and four byte planes
//! of distances for the other rows. Zero is the latest first use. All ones denotes
//! a row inheriting its polygon's name.
use super::container::{invalid, Input, ScratchReader, ScratchTable};
use super::name_ranks::Names;
use crate::strings::{self, MAX_STRING};
use crate::NO_DATA;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

const GROUP_ROWS: usize = 8192;
const PLANES: usize = size_of::<u32>();

fn write_pool(w: &mut impl Write, names: &[Vec<u8>], ranks: impl Iterator<Item = usize> + Clone) -> io::Result<()> {
    let bytes: u32 = ranks.clone().map(|i| names[i].len() as u32 + 1).sum();
    w.write_all(&bytes.to_le_bytes())?;
    for i in ranks {
        w.write_all(&names[i])?;
        w.write_all(&[0])?;
    }
    Ok(())
}

pub(super) fn encode(w: &mut impl Write, core: &[u8], rows: &[u32]) -> io::Result<()> {
    let names = strings::sorted_pool(core).ok_or_else(|| invalid("strings_core.bin: invalid sorted FCC4 pool"))?;
    let mut first = vec![NO_DATA; names.len()];
    let mut order = Vec::new();
    for &rank in rows.iter().filter(|&&n| n != NO_DATA) {
        let pos = first.get_mut(rank as usize).ok_or_else(|| invalid("place name rank past strings_core.bin"))?;
        if *pos == NO_DATA {
            *pos = order.len() as u32;
            order.push(rank as usize);
        }
    }
    let count = u32::try_from(rows.len()).map_err(|_| invalid("more than 2^32-1 place rows"))?;
    w.write_all(&(order.len() as u32).to_le_bytes())?;
    w.write_all(&count.to_le_bytes())?;
    write_pool(w, &names, order.iter().copied())?;
    let mut seen = 0;
    for group in rows.chunks(GROUP_ROWS) {
        let mut flags = [0; GROUP_ROWS / 8];
        let mut refs = Vec::with_capacity(group.len());
        for (i, &rank) in group.iter().enumerate() {
            if rank == NO_DATA {
                refs.push(NO_DATA);
            } else if first[rank as usize] == seen {
                flags[i / 8] |= 1 << (i % 8);
                seen += 1;
            } else {
                refs.push(seen - 1 - first[rank as usize]);
            }
        }
        w.write_all(&flags[..group.len().div_ceil(8)])?;
        for plane in 0..PLANES {
            for &distance in &refs {
                w.write_all(&[(distance >> (8 * plane)) as u8])?;
            }
        }
    }
    write_pool(w, &names, (0..names.len()).filter(|&i| first[i] == NO_DATA))
}

fn read_pool<R: Read>(r: &mut Input<R>, mut add: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<()> {
    let mut bytes = r.u32()? as usize;
    let mut partial = Vec::new();
    let mut block = [0; GROUP_ROWS];
    while bytes != 0 {
        let n = bytes.min(block.len());
        r.exact(&mut block[..n])?;
        bytes -= n;
        for piece in block[..n].split_inclusive(|&b| b == 0) {
            let name = piece.strip_suffix(&[0]);
            let part = name.unwrap_or(piece);
            if partial.len() + part.len() > MAX_STRING {
                return Err(invalid("oversized place name"));
            }
            if name.is_some() && partial.is_empty() {
                add(part)?;
            } else {
                partial.extend_from_slice(part);
                if name.is_some() {
                    add(&partial)?;
                    partial.clear();
                }
            }
        }
    }
    if !partial.is_empty() {
        return Err(invalid("unterminated place name"));
    }
    Ok(())
}

// A recent first use or repeat often resolves another row in the same area.
const CACHED_RANKS: u32 = 32 << 10;

pub(super) struct Rows {
    indices: BufReader<File>,
    _file: ScratchTable,
    group: Group,
    first_ranks: BufReader<File>,
    ranks: ScratchReader,
    cache: Vec<(u32, u32)>,
    used: u32,
    seen: u32,
    left: u32,
}

impl Rows {
    pub fn next(&mut self) -> io::Result<u32> {
        if self.left == 0 {
            return Err(invalid("missing place name row"));
        }
        if self.group.at == self.group.len {
            self.group.read(GROUP_ROWS.min(self.left as usize), |out| self.indices.read_exact(out))?;
        }
        self.left -= 1;
        let first = self.seen;
        let index = self.group.next(&mut self.seen, self.used)?;
        if index == NO_DATA {
            return Ok(NO_DATA);
        }
        let slot = index as usize & (self.cache.len() - 1);
        let mut rank = [0; 4];
        if index == first {
            self.first_ranks.read_exact(&mut rank)?;
        } else if self.cache[slot].0 == index {
            return Ok(self.cache[slot].1);
        } else {
            self.ranks.read_exact_at(u64::from(index) * 4, &mut rank)?;
        }
        let rank = u32::from_le_bytes(rank);
        self.cache[slot] = (index, rank);
        Ok(rank)
    }

    pub fn end(&self) -> io::Result<()> {
        if self.left == 0 {
            Ok(())
        } else {
            Err(invalid("extra place name rows"))
        }
    }
}

struct Group {
    flags: [u8; GROUP_ROWS / 8],
    planes: [u8; GROUP_ROWS * PLANES],
    at: usize,
    len: usize,
    refs: usize,
    ref_at: usize,
}

impl Default for Group {
    fn default() -> Self {
        Self { flags: [0; GROUP_ROWS / 8], planes: [0; GROUP_ROWS * PLANES], at: 0, len: 0, refs: 0, ref_at: 0 }
    }
}

impl Group {
    fn read(&mut self, len: usize, mut exact: impl FnMut(&mut [u8]) -> io::Result<()>) -> io::Result<()> {
        let flags = &mut self.flags[..len.div_ceil(8)];
        exact(flags)?;
        if len % 8 != 0 && flags[flags.len() - 1] >> (len % 8) != 0 {
            return Err(invalid("unused name flag bits"));
        }
        self.refs = len - flags.iter().map(|b| b.count_ones() as usize).sum::<usize>();
        exact(&mut self.planes[..self.refs * PLANES])?;
        self.at = 0;
        self.len = len;
        self.ref_at = 0;
        Ok(())
    }

    fn next(&mut self, seen: &mut u32, used: u32) -> io::Result<u32> {
        let i = self.at;
        self.at += 1;
        if self.flags[i / 8] & (1 << (i % 8)) != 0 {
            if *seen == used {
                return Err(invalid("more first-use rows than names"));
            }
            *seen += 1;
            return Ok(*seen - 1);
        }
        let j = self.ref_at;
        self.ref_at += 1;
        let distance = u32::from_le_bytes(std::array::from_fn(|p| self.planes[p * self.refs + j]));
        if distance == NO_DATA {
            Ok(NO_DATA)
        } else {
            seen.checked_sub(distance + 1).ok_or_else(|| invalid("place name back-reference before first use"))
        }
    }
}

fn read_indices<R: Read>(r: &mut Input<R>, used: u32, count: u32, rows: &mut ScratchTable) -> io::Result<()> {
    let mut seen = 0;
    let mut group = Group::default();
    for start in (0..count as usize).step_by(GROUP_ROWS) {
        let n = GROUP_ROWS.min(count as usize - start);
        group.read(n, |out| r.exact(out))?;
        for _ in 0..n {
            group.next(&mut seen, used)?;
        }
        rows.put(&group.flags[..n.div_ceil(8)])?;
        rows.put(&group.planes[..group.refs * PLANES])?;
    }
    if seen != used {
        return Err(invalid("unconsumed first-use names"));
    }
    Ok(())
}

pub(super) fn decode<R: Read>(r: &mut Input<R>, dir: &Path, core: &mut impl Write, max_rows: u64) -> io::Result<Rows> {
    let used = r.u32()?;
    let count = r.u32()?;
    if u64::from(count) > max_rows {
        return Err(invalid("more place name rows than the declared members can hold"));
    }
    if used > count {
        return Err(invalid("more first-use names than rows"));
    }
    let mut names = Names::new(dir)?;
    let mut index = 0u32;
    read_pool(r, |name| {
        if index == used {
            return Err(invalid("too many first-use names"));
        }
        names.add(name, true)?;
        index += 1;
        Ok(())
    })?;
    if index != used {
        return Err(invalid("fewer names than first uses"));
    }
    let mut rows = ScratchTable::create(dir, "places.row-indices")?;
    read_indices(r, used, count, &mut rows)?;
    let mut previous = None::<Vec<u8>>;
    read_pool(r, |name| {
        if previous.as_deref().is_some_and(|p| p >= name) {
            return Err(invalid("unused place names out of order"));
        }
        let last = previous.get_or_insert_with(Vec::new);
        last.clear();
        last.extend_from_slice(name);
        names.add(name, false)
    })?;
    drop(previous);
    let mut ranks = names.ranks(used, core)?;
    Ok(Rows {
        indices: rows.cursor(0)?,
        _file: rows,
        first_ranks: ranks.cursor(0)?,
        ranks: ranks.into_reader()?,
        group: Group::default(),
        cache: vec![(NO_DATA, 0); used.clamp(1, CACHED_RANKS).next_power_of_two() as usize],
        used,
        seen: 0,
        left: count,
    })
}
