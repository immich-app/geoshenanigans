use super::write::TableWriter;
use crate::constants::{AREA_DETAIL_BYTES, DEVICE_LABEL_SHIFT, DEVICE_POINT_FLAG};
use crate::{index::invalid, sort::ExternalSort, varint};
use std::{
    fs::File,
    io::{self, BufReader, Read, Seek},
    ops::Range,
    path::Path,
};

/// The input intervals arrive in start order. Only their rightmost covered point
/// is needed to count the union, even for a word shared by nested polygons.
#[derive(Default)]
pub(super) struct Coverage {
    pub count: u32,
    end: u32,
}
impl Coverage {
    pub fn include(&mut self, start: u32, end: u32) {
        self.count += end.saturating_sub(start.max(self.end));
        self.end = self.end.max(end);
    }
}

#[derive(Default)]
pub(super) struct NamedRows {
    unnamed: Vec<u64>,
    before: Vec<u32>,
}

impl NamedRows {
    pub fn exclude(&mut self, id: u32) {
        let word = (id / u64::BITS) as usize;
        if word >= self.unnamed.len() {
            self.unnamed.resize(word + 1, 0);
        }
        self.unnamed[word] |= 1 << (id % u64::BITS);
    }

    pub fn finish(&mut self) {
        self.before.push(0);
        for word in &self.unnamed {
            self.before.push(self.before.last().unwrap() + word.count_ones());
        }
    }

    // Express the interval endpoints in the same dense space as one another,
    // so overlapping ranges can still be counted as a union.
    pub fn ordinal(&self, id: u32) -> u32 {
        let word = (id / u64::BITS) as usize;
        let before = self.before[word.min(self.unnamed.len())];
        let in_word = self.unnamed.get(word).map_or(0, |bits| {
            (bits & ((1u64 << (id % u64::BITS)) - 1)).count_ones()
        });
        id - before - in_word
    }
}

pub(super) enum AreaDetails<'a> {
    Device(&'a query_server::Index, &'a super::sources::KeptParts),
    Bounds(File),
    None,
}

pub(super) fn write(
    sort: ExternalSort<[u32; 3]>,
    out: &Path,
    tmp: &Path,
    name: &str,
    slots: u32,
    details: AreaDetails<'_>,
) -> io::Result<()> {
    let mut rows = sort.finish()?.merge(tmp, "area-merge")?;
    let mut key = Vec::new();
    let mut next = rows.next(&mut key)?;
    let mut table = TableWriter::new(out, name, tmp)?;
    let mut bytes = Vec::new();
    let read_slot = |reader: &mut BufReader<File>| -> io::Result<u32> {
        let mut id = [0; size_of::<u32>()];
        reader.read_exact(&mut id)?;
        Ok(u32::from_le_bytes(id))
    };
    let mut device = match details {
        AreaDetails::Device(geo, kept) => {
            let mut centres = BufReader::new(File::open(tmp.join("area-centres"))?);
            let first = read_slot(&mut centres)?;
            Some((super::sources::device_labels(geo, kept).into_iter().peekable(), centres, first))
        }
        _ => None,
    };
    let mut bounds = match details {
        AreaDetails::Bounds(file) => Some(file),
        _ => None,
    };
    if let Some(file) = &mut bounds {
        file.rewind()?;
    }
    let mut bounds = bounds.map(BufReader::new);
    let mut fields = vec![0; if bounds.is_some() { AREA_DETAIL_BYTES / size_of::<u32>() } else { 0 }];
    for slot in 0..slots {
        if let Some(bounds) = &mut bounds {
            let mut row = [0; AREA_DETAIL_BYTES];
            bounds.read_exact(&mut row)?;
            for (field, b) in fields.iter_mut().zip(row.chunks_exact(size_of::<u32>())) {
                *field = u32::from_le_bytes(b.try_into().unwrap());
            }
        }
        table.begin(&fields)?;
        if let Some((labels, centres, next_centre)) = &mut device {
            let label = labels.next_if(|&(s, _)| s == slot).map_or(0, |(_, label)| label);
            let has_point = *next_centre == slot;
            if label != 0 || has_point || next.is_some_and(|row| row[0] == slot) {
                bytes.clear();
                let point_flag = if has_point { DEVICE_POINT_FLAG } else { 0 };
                varint::put(&mut bytes, (u64::from(label) << DEVICE_LABEL_SHIFT) | u64::from(point_flag));
                if has_point {
                    let mut point = [0; size_of::<[f64; 2]>()];
                    centres.read_exact(&mut point)?;
                    bytes.extend_from_slice(&point);
                    *next_centre = read_slot(centres)?;
                }
                table.append(&bytes)?;
            }
        }
        let mut active: Option<Range<u32>> = None;
        let mut last = 0;
        let mut country = None;
        let mut flush = |r: Range<u32>| -> io::Result<()> {
            bytes.clear();
            varint::put(&mut bytes, u64::from(r.start - last));
            varint::put(&mut bytes, u64::from(r.end - r.start));
            last = r.end;
            table.append(&bytes)
        };
        while let Some([s, start, end]) = next {
            if s != slot {
                break;
            }
            if start == u32::MAX {
                country = Some(u16::try_from(end).map_err(|_| invalid("invalid area country"))?.to_be_bytes());
                next = rows.next(&mut key)?;
                continue;
            }
            match &mut active {
                Some(r) if start <= r.end => r.end = r.end.max(end),
                _ => {
                    if let Some(r) = active.replace(start..end) {
                        flush(r)?
                    }
                }
            }
            next = rows.next(&mut key)?;
        }
        if let Some(r) = active {
            flush(r)?
        }
        if let Some([hi, lo]) = country {
            table.append(&[0, 0, hi, lo])?;
        }
    }
    if next.is_some() {
        return Err(invalid("chain contains an unknown polygon"));
    }
    table.finish(&fields, &tmp.join(format!("{name}.blob")))
}
