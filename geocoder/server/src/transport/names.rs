//! The first-use names, then the unused names in rank order, as NUL-terminated byte
//! strings. Each group of rows has one first-use bit per row (LSB first), then four
//! byte planes of distances for its other rows. Distance zero is the latest first
//! use. All ones denotes a row inheriting its polygon's name.
use super::container::{invalid, Input, ScratchTable};
use super::name_sort::Sort;
use crate::strings::{self, MAX_STRING};
use crate::NO_DATA;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;

const GROUP_ROWS: usize = 8192;
const PLANES: usize = size_of::<u32>();

pub(super) fn encode(w: &mut impl Write, core: &[u8], rows: &[u32]) -> io::Result<()> {
    let names = strings::sorted_pool(core).ok_or_else(|| invalid("strings_core.bin: invalid sorted FCC4 pool"))?;
    let mut first = vec![NO_DATA; names.len()];
    let mut order = Vec::new();
    for &rank in rows.iter().filter(|&&n| n != NO_DATA) {
        let pos = first
            .get_mut(rank as usize)
            .ok_or_else(|| invalid("place name rank past strings_core.bin"))?;
        if *pos == NO_DATA {
            *pos = order.len() as u32;
            order.push(rank as usize);
        }
    }
    w.write_all(&(order.len() as u32).to_le_bytes())?;
    let raw: u32 = names.iter().map(|s| s.len() as u32 + 1).sum();
    w.write_all(&raw.to_le_bytes())?;
    for rank in order.into_iter().chain((0..names.len()).filter(|&i| first[i] == NO_DATA)) {
        w.write_all(&names[rank])?;
        w.write_all(&[0])?;
    }
    let count = u32::try_from(rows.len()).map_err(|_| invalid("more than 2^32-1 place rows"))?;
    w.write_all(&count.to_le_bytes())?;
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
    Ok(())
}

fn read_pool<R: Read>(r: &mut Input<R>, mut bytes: usize, mut add: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<()> {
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

fn ranks<R: Read>(r: &mut Input<R>, used: u32, dir: &Path, core: &mut impl Write) -> io::Result<ScratchTable> {
    let raw = r.u32()? as usize;
    let mut sort = Sort::new(dir)?;
    let mut index = 0u32;
    let mut previous_unused = Vec::new();
    read_pool(r, raw, |name| {
        if index >= used {
            if index > used && previous_unused.as_slice() >= name {
                return Err(invalid("unused place names out of order"));
            }
            previous_unused.clear();
            previous_unused.extend_from_slice(name);
        }
        sort.add(name, index)?;
        index += 1;
        Ok(())
    })?;
    if index < used {
        return Err(invalid("fewer names than first uses"));
    }
    drop(previous_unused);
    let mut pairs = ScratchTable::create(dir, "places.rank-pairs")?;
    let mut table = ScratchTable::create(dir, "strings.buckets")?;
    let mut fcc = strings::Encoder::default();
    let mut rank = 0u32;
    sort.sorted(|name, idx| {
        if fcc.previous() == Some(name) {
            return Err(invalid("duplicate place name"));
        }
        fcc.add(name, core, &mut table)?;
        if idx < used {
            pairs.put(&idx.to_be_bytes())?;
            pairs.put(&rank.to_le_bytes())?;
        }
        rank += 1;
        Ok(())
    })?;
    fcc.finish(&mut table)?;
    io::copy(&mut table.cursor(0)?, core)?;
    drop(table);

    let mut by_use = Sort::new(dir)?;
    let mut input = pairs.cursor(0)?;
    for _ in 0..used {
        let mut pair = [0; 8];
        input.read_exact(&mut pair)?;
        by_use.add(&pair[..4], u32::from_le_bytes(pair[4..].try_into().unwrap()))?;
    }
    drop(input);
    drop(pairs);
    let mut ranks = ScratchTable::create(dir, "places.ranks")?;
    by_use.sorted(|_, rank| ranks.put(&rank.to_le_bytes()))?;
    Ok(ranks)
}

pub(super) struct Rows {
    reader: BufReader<File>,
    _file: ScratchTable,
    left: u32,
}

impl Rows {
    pub fn next(&mut self) -> io::Result<u32> {
        self.left = self.left.checked_sub(1).ok_or_else(|| invalid("missing place name row"))?;
        let mut rank = [0; 4];
        self.reader.read_exact(&mut rank)?;
        Ok(u32::from_le_bytes(rank))
    }

    pub fn end(&self) -> io::Result<()> {
        if self.left == 0 {
            Ok(())
        } else {
            Err(invalid("extra place name rows"))
        }
    }
}

pub(super) fn decode<R: Read>(r: &mut Input<R>, dir: &Path, core: &mut impl Write) -> io::Result<Rows> {
    let used = r.u32()?;
    let mut table = ranks(r, used, dir, core)?;
    let mut new_ranks = table.cursor(0)?;
    let mut old_ranks = table.into_reader()?;
    let mut rows = ScratchTable::create(dir, "places.row-names")?;
    let count = r.u32()?;
    let mut seen = 0u32;
    let mut flags = [0u8; GROUP_ROWS / 8];
    let mut planes = [0u8; GROUP_ROWS * PLANES];
    for start in (0..count as usize).step_by(GROUP_ROWS) {
        let n = GROUP_ROWS.min(count as usize - start);
        let flags = &mut flags[..n.div_ceil(8)];
        r.exact(flags)?;
        if n % 8 != 0 && flags[flags.len() - 1] >> (n % 8) != 0 {
            return Err(invalid("unused name flag bits"));
        }
        let refs = n - flags.iter().map(|b| b.count_ones() as usize).sum::<usize>();
        r.exact(&mut planes[..refs * PLANES])?;
        let mut j = 0;
        for i in 0..n {
            let mut rank = [0; 4];
            if flags[i / 8] & (1 << (i % 8)) != 0 {
                if seen == used {
                    return Err(invalid("more first-use rows than names"));
                }
                new_ranks.read_exact(&mut rank)?;
                seen += 1;
            } else {
                let d = u32::from_le_bytes(std::array::from_fn(|p| planes[p * refs + j]));
                j += 1;
                if d == NO_DATA {
                    rank = NO_DATA.to_le_bytes();
                } else {
                    let idx = seen
                        .checked_sub(d + 1)
                        .ok_or_else(|| invalid("place name back-reference before first use"))?;
                    old_ranks.read_exact_at(u64::from(idx) * 4, &mut rank)?;
                }
            }
            rows.put(&rank)?;
        }
    }
    if seen != used {
        return Err(invalid("unconsumed first-use names"));
    }
    Ok(Rows {
        reader: rows.cursor(0)?,
        _file: rows,
        left: count,
    })
}
