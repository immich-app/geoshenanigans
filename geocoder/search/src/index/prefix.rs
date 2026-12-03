use super::{invalid, map_paged, small, Paging};
use crate::{constants::PREFIX_TABLE_TOP, keys::Keys};
use memmap2::Mmap;
use std::{io, path::Path};
pub struct PrefixTable {
    fst: Keys<Mmap>,
    bytes: Mmap,
    entities: u32,
}
pub(crate) fn pack_spellings(names: Vec<Vec<u8>>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for key in names {
        crate::varint::put(&mut bytes, key.len() as u64);
        bytes.extend_from_slice(&key);
    }
    bytes
}

/// Invalid as the first byte of a UTF-8 prefix and ordered after every such prefix.
pub(crate) fn spelling_key(id: u32) -> [u8; 1 + size_of::<u32>()] {
    let [a, b, c, d] = id.to_be_bytes();
    [u8::MAX, a, b, c, d]
}

impl PrefixTable {
    pub(crate) fn spellings(&self, id: u32) -> Option<&[u8]> {
        let mut at = usize::try_from(self.fst.get(spelling_key(id))?).ok()?;
        let len = usize::try_from(crate::varint::try_get(&self.bytes, &mut at)?).ok()?;
        self.bytes.get(at..at.checked_add(len)?)
    }

    pub(crate) fn open(dir: &Path, entities: u32, paging: Paging) -> io::Result<Self> {
        Self::for_sub(dir, entities, super::Sub::Core, paging)
    }
    pub(crate) fn for_sub(dir: &Path, entities: u32, sub: super::Sub, paging: Paging) -> io::Result<Self> {
        Ok(Self {
            fst: Keys::new(map_paged(&dir.join(format!("{}.pfx.fst", sub.as_str())), paging)?).map_err(invalid)?,
            bytes: map_paged(&dir.join(format!("{}.pfx", sub.as_str())), paging)?,
            entities,
        })
    }
    pub fn get(&self, prefix: &str) -> Vec<u32> {
        let read = || {
            let mut at = usize::try_from(self.fst.get(prefix)?).ok()?;
            let n = small(&self.bytes, &mut at)? as usize;
            if n > PREFIX_TABLE_TOP {
                return None;
            }
            (0..n).map(|_| small(&self.bytes, &mut at).filter(|id| *id < self.entities)).collect()
        };
        read().unwrap_or_default()
    }
}
