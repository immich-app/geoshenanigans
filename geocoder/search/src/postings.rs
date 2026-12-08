//! Lists are byte delimited so the seven lists after a sample can be skipped without
//! decoding any entities. Plain singletons share a fixed-width column in key order.
use crate::{bitmap::Bitmap, model::Posting, varint};
use memmap2::Mmap;

pub(super) const SAMPLE_LISTS: usize = 8;
pub(super) const POST_FOOTER: usize = 10;
pub(super) const NARROW_OFFSET: u8 = 4;
pub(super) const WIDE_OFFSET: u8 = 8;
pub(super) const IMPORTANCE_HEADER: usize = 7;
pub(super) const PLACES_CODE_BITS: u8 = 4;
pub(super) const POI_CODE_BITS: u8 = 6;

pub(crate) struct Importance<B> {
    bytes: B,
    entities: usize,
    width: u8,
    codes_at: usize,
}

impl<B: AsRef<[u8]>> Importance<B> {
    pub fn open(bytes: B) -> Result<Self, &'static str> {
        let buf = bytes.as_ref();
        let header = buf.get(..IMPORTANCE_HEADER).ok_or("missing importance header")?;
        let entities = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let width = header[4];
        let values = u16::from_le_bytes(header[5..].try_into().unwrap()) as usize;
        let codes_at = header.len() + values;
        if !(1..=9).contains(&width)
            || values > 256
            || values >= 1 << width
            || codes_at as u64 + packed_len(entities, width) + 1 != buf.len() as u64
        {
            return Err("invalid importance columns");
        }
        Ok(Self { bytes, entities, width, codes_at })
    }

    #[inline]
    pub fn get(&self, entity: u32) -> Option<u8> {
        let i = entity as usize;
        if i >= self.entities {
            return None;
        }
        let bit = u64::from(entity) * u64::from(self.width);
        let bytes = self.bytes.as_ref();
        let at = self.codes_at + (bit / 8) as usize;
        let pair = u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap());
        let code = (pair >> (bit % 8)) & ((1 << self.width) - 1);
        bytes[IMPORTANCE_HEADER..self.codes_at].get(usize::from(code).checked_sub(1)?).copied()
    }
}

pub(super) fn packed_len(n: usize, width: u8) -> u64 {
    (n as u64 * u64::from(width)).div_ceil(8)
}

pub(super) fn sample_at(samples: &[u8], index: usize, width: u8) -> Option<u64> {
    let at = index.checked_mul(usize::from(width))?;
    let bytes = samples.get(at..)?;
    match width {
        NARROW_OFFSET => Some(u64::from(u32::from_le_bytes(bytes.get(..4)?.try_into().ok()?))),
        WIDE_OFFSET => Some(u64::from_le_bytes(bytes.get(..8)?.try_into().ok()?)),
        _ => None,
    }
}

pub(crate) struct PostingFile {
    map: Mmap,
    keys: usize,
    singles: usize,
    width: u8,
    sample_width: u8,
    samples_at: usize,
    singles_at: usize,
    bitmap_at: usize,
}

impl PostingFile {
    pub fn open(map: Mmap) -> Result<Self, &'static str> {
        let end = map.len().checked_sub(POST_FOOTER).ok_or("missing postings footer")?;
        let footer = &map[end..];
        let keys = u32::from_le_bytes(footer[..4].try_into().unwrap()) as usize;
        let singles = u32::from_le_bytes(footer[4..8].try_into().unwrap()) as usize;
        let width = footer[8];
        let sample_width = footer[9];
        if singles > keys || !(1..=32).contains(&width) || !matches!(sample_width, NARROW_OFFSET | WIDE_OFFSET) {
            return Err("invalid posting counts or width");
        }
        let bitmap_at = end.checked_sub(Bitmap::bytes(keys)).ok_or("missing key bitmap")?;
        let packed = usize::try_from(packed_len(singles, width)).map_err(|_| "singleton column too large")?;
        let singles_at = bitmap_at.checked_sub(packed).ok_or("missing singleton column")?;
        let samples = (keys - singles).div_ceil(SAMPLE_LISTS).checked_mul(usize::from(sample_width)).ok_or("list samples too large")?;
        let samples_at = singles_at.checked_sub(samples).ok_or("missing list samples")?;
        Ok(Self { map, keys, singles, width, sample_width, samples_at, singles_at, bitmap_at })
    }

    fn locate(&self, ord: usize) -> Option<(Option<u32>, &[u8])> {
        let bitmap = Bitmap::new(&self.map[self.bitmap_at..], self.keys)?;
        let (rank, single) = bitmap.rank(ord)?;
        if single {
            if rank >= self.singles {
                return None;
            }
            let entity_flag = varint::get_bits(&self.map[self.singles_at..self.bitmap_at], rank, self.width)?;
            return Some((Some(entity_flag), &[]));
        }
        let i = ord.checked_sub(rank)?;
        if i >= self.keys - self.singles {
            return None;
        }
        let off = sample_at(&self.map[self.samples_at..self.singles_at], i / SAMPLE_LISTS, self.sample_width)?;
        let mut at = usize::try_from(off).ok()?;
        let lists = &self.map[..self.samples_at];
        for j in 0..=i % SAMPLE_LISTS {
            let len = usize::try_from(varint::try_get(lists, &mut at)?).ok()?;
            let end = at.checked_add(len)?;
            if j == i % SAMPLE_LISTS {
                return Some((None, lists.get(at..end)?));
            }
            at = end;
        }
        None
    }

    pub fn list<'a>(&'a self, ord: u64, imp: &'a Importance<Mmap>) -> impl Iterator<Item = Posting> + 'a {
        let (mut single, mut buf) = usize::try_from(ord).ok().and_then(|i| self.locate(i)).unwrap_or((None, &[]));
        let mut prev = None;
        std::iter::from_fn(move || {
            let (entity, partial, co) = if let Some(ep) = single.take() {
                (ep >> 1, ep & 1 != 0, 0)
            } else {
                let bytes = std::mem::take(&mut buf);
                let (mut pos, p) = (0, prev);
                let ep = varint::try_get(bytes, &mut pos)?;
                let field = u32::try_from(ep >> 2).ok()?;
                let entity = match p {
                    None => field,
                    Some(last) => u32::wrapping_add(last, (field >> 1) ^ 0u32.wrapping_sub(field & 1)),
                };
                let co = if ep & 2 != 0 {
                    pos += 1;
                    *bytes.get(pos - 1)?
                } else {
                    0
                };
                buf = &bytes[pos..];
                (entity, ep & 1 != 0, co)
            };
            prev = Some(entity);
            if let Some(imp_q) = imp.get(entity) {
                Some(Posting { entity, imp_q, partial, class: co >> 4, ord: co & 15 })
            } else {
                buf = &[];
                None
            }
        })
    }
}
