use super::{invalid, map_paged, small, Paging};
use crate::{constants::PREFIX_TABLE_TOP, keys::Keys};
use memmap2::Mmap;
use std::{io, path::Path};
pub struct PrefixTable {
    fst: Keys<Mmap>,
    bytes: Mmap,
    entities: u32,
}
impl PrefixTable {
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
