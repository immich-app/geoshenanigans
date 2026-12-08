//! First-use names and sorted unused names form two NUL-terminated pools. Between
//! them, each group has one first-use bit per row (LSB first) and four byte planes
//! of distances for the other rows. Zero is the latest first use. All ones denotes
//! a row inheriting its polygon's name.
use super::container::{invalid, Input, ScratchReader, ScratchTable};
use super::name_sort::Sort;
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
        let pos = first
            .get_mut(rank as usize)
            .ok_or_else(|| invalid("place name rank past strings_core.bin"))?;
        if *pos == NO_DATA {
            *pos = order.len() as u32;
            order.push(rank as usize);
        }
    }
    w.write_all(&(order.len() as u32).to_le_bytes())?;
    write_pool(w, &names, order.iter().copied())?;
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

fn ranks(sort: Sort<'_>, used: u32, dir: &Path, core: &mut impl Write) -> io::Result<ScratchTable> {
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
    indices: BufReader<File>,
    _file: ScratchTable,
    first_ranks: BufReader<File>,
    ranks: ScratchReader,
    seen: u32,
    left: u32,
}

impl Rows {
    pub fn next(&mut self) -> io::Result<u32> {
        self.left = self.left.checked_sub(1).ok_or_else(|| invalid("missing place name row"))?;
        let mut word = [0; 4];
        self.indices.read_exact(&mut word)?;
        let idx = u32::from_le_bytes(word);
        if idx == NO_DATA {
            return Ok(NO_DATA);
        }
        let mut rank = [0; 4];
        if idx == self.seen {
            self.first_ranks.read_exact(&mut rank)?;
            self.seen += 1;
        } else {
            self.ranks.read_exact_at(u64::from(idx) * 4, &mut rank)?;
        }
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

fn read_indices<R: Read>(r: &mut Input<R>, used: u32, rows: &mut ScratchTable) -> io::Result<u32> {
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
            let idx = if flags[i / 8] & (1 << (i % 8)) != 0 {
                if seen == used {
                    return Err(invalid("more first-use rows than names"));
                }
                seen += 1;
                seen - 1
            } else {
                let d = u32::from_le_bytes(std::array::from_fn(|p| planes[p * refs + j]));
                j += 1;
                if d == NO_DATA {
                    NO_DATA
                } else {
                    seen.checked_sub(d + 1).ok_or_else(|| invalid("place name back-reference before first use"))?
                }
            };
            rows.put(&idx.to_le_bytes())?;
        }
    }
    if seen != used {
        return Err(invalid("unconsumed first-use names"));
    }
    Ok(count)
}

pub(super) fn decode<R: Read>(r: &mut Input<R>, dir: &Path, core: &mut impl Write) -> io::Result<Rows> {
    let used = r.u32()?;
    let mut sort = Sort::new(dir)?;
    let mut index = 0u32;
    read_pool(r, |name| {
        if index == used {
            return Err(invalid("too many first-use names"));
        }
        sort.add(name, index)?;
        index += 1;
        Ok(())
    })?;
    if index != used {
        return Err(invalid("fewer names than first uses"));
    }
    let mut rows = ScratchTable::create(dir, "places.row-indices")?;
    let count = read_indices(r, used, &mut rows)?;
    let mut previous = None::<Vec<u8>>;
    read_pool(r, |name| {
        if previous.as_deref().is_some_and(|p| p >= name) {
            return Err(invalid("unused place names out of order"));
        }
        let last = previous.get_or_insert_with(Vec::new);
        last.clear();
        last.extend_from_slice(name);
        sort.add(name, NO_DATA)
    })?;
    drop(previous);
    let mut ranks = ranks(sort, used, dir, core)?;
    Ok(Rows {
        indices: rows.cursor(0)?,
        _file: rows,
        first_ranks: ranks.cursor(0)?,
        ranks: ranks.into_reader()?,
        seen: 0,
        left: count,
    })
}
