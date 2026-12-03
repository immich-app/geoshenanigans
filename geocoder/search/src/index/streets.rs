//! A street's ways, house numbers and interpolations, as the address search reads them. An index
//! stores a street once for the words of its ways; Nominatim's candidates, precedence and
//! answers stay per way, so every row here names its way.
use crate::index::entities::{BBox, Category, EntityRef};
use std::borrow::Cow;
mod ranges;
mod records;
#[cfg(test)]
pub(crate) use records::ADDRESS_READS;
pub(crate) mod spatial;
pub use ranges::HouseMatches;
pub(crate) use ranges::{line_centroid, range_type};
pub(crate) use records::ranked_importance_units;
pub use records::AddrRecords;
#[cfg(test)]
pub(crate) use records::{WAY_NAME_BUILDS, WAY_READS};
#[cfg(test)]
thread_local! {pub(crate) static NUMBER_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };}
#[cfg(test)]
thread_local! {pub(crate) static NUMBER_KEY_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };}
#[cfg(test)]
thread_local! {pub(crate) static GROUP_WAY_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };}

/// A way of a street.
#[derive(Clone, Debug, PartialEq)]
pub struct StreetWay<'a> {
    /// Its row in street_ways.bin.
    pub way: u32,
    pub category: Category<'a>,
    pub rank_search: u8,
    pub bbox: BBox,
    /// The areas (admin polygons) one of its vertices lies in that its street's chain leaves out.
    pub exceptions: Vec<u32>,
}

/// What has a house number on a street.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NumberTarget {
    /// An entity: a POI or a named address.
    Entity(EntityRef),
    /// An address point (addr_points.bin) that is no entity.
    Address(u32),
}

/// A house number on a way of a street.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NumberRow<'a> {
    /// The number as its object has it, canonical (housenumbers.py:40-64): "8a", "12-14".
    pub number: Cow<'a, str>,
    pub way: u32,
    pub target: NumberTarget,
    /// Whether the row was found by one word of its number ("12" of "12-14"), which costs more
    /// than the whole number (address_search.py:345-347).
    pub partial: bool,
}

impl NumberRow<'_> {
    pub fn penalty(&self) -> f64 {
        if self.partial {
            crate::constants::PARTIAL_NUMBER_PENALTY
        } else {
            0.0
        }
    }
}
impl StreetWay<'_> {
    /// Check an area after its range has selected the group. An exception can belong to a sibling.
    pub fn in_area(&self, chain: &[u32], area: u32) -> bool {
        chain.contains(&area) || self.exceptions.contains(&area)
    }
}

/// Where a range of house numbers comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RangeSource {
    /// An OSM interpolation line.
    Osm,
    /// A TIGER range.
    Tiger,
}

/// A range of house numbers on a way of a street, every step-th from start to end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InterpolationRow {
    /// Its row in interp_ways.bin. An OSM interpolation split at numbered
    /// nodes has one row per section, each with its own geometry.
    pub interpolation: u32,
    pub way: u32,
    pub source: RangeSource,
    /// The range's geometry runs from the start number to the end number.
    pub start: u32,
    pub end: u32,
    pub step: u32,
}

/// What the address search reads a street by: the index's street table.
pub trait StreetIndex {
    /// The ways of `street`; none for an entity that is no street or does not read.
    fn ways(&self, street: EntityRef) -> Vec<StreetWay<'_>>;
    /// The rows of `street` with the canonical number `number`, whole or as one of its words.
    fn numbers(&self, street: EntityRef, number: &str) -> Vec<NumberRow<'_>>;
    /// The ranges of house numbers on `street`.
    fn interpolations(&self, street: EntityRef) -> Vec<InterpolationRow>;
    /// Choose the best source for a canonical house number on each way of the group.
    fn house_matches(&self, street: EntityRef, number: &str) -> Vec<(u32, HouseMatches<'_>)> {
        ranges::house_matches(
            self.numbers(street, number),
            |_| true,
            ranges::query_number(number),
            || self.interpolations(street),
        )
    }
}

use super::{
    areas::AreaRanges,
    chains::ChainTable,
    entities::{EntityKind, EntityTable},
    invalid, map, number, small,
    terms::{TermInfo, TermKind, TermSource},
    BlobTable, Dictionary, Sub,
};
use crate::{constants::NUMBER_BLOCK_ROWS, keys::Keys, text::housenumber, varint};
use std::{io, path::Path};

pub(crate) struct RankedWay {
    pub id: u32,
    pub group: EntityRef,
    pub way: u32,
    pub importance: u32,
}
/// A word's ranked ways sorted by entity: the entity's difference from the row before, its group
/// unless the row repeats the entity, the way (a difference from the row before within an entity),
/// and the importance as a difference from the row before.
pub(crate) fn put_head_row(out: &mut Vec<u8>, previous: Option<&RankedWay>, row: &RankedWay) {
    let (id, way, importance) = previous.map_or((0, 0, 0), |p| (p.id, p.way, p.importance));
    varint::put(out, (row.id - id).into());
    if previous.is_some_and(|p| p.id == row.id) {
        varint::put(out, varint::signed(i64::from(row.way) - i64::from(way)));
    } else {
        varint::put(out, row.group.record().into());
        varint::put(out, row.way.into());
    }
    varint::put(out, varint::signed(i64::from(row.importance) - i64::from(importance)));
}

pub(crate) fn head_rows(bytes: &[u8]) -> Option<Vec<RankedWay>> {
    let mut rows: Vec<RankedWay> = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let id = u32::try_from(varint::try_get(bytes, &mut at)?).ok()?;
        let row = match rows.last() {
            Some(p) if id == 0 => {
                let way = varint::from_signed(varint::try_get(bytes, &mut at)?)?;
                RankedWay {
                    id: p.id,
                    group: p.group,
                    way: u32::try_from(i64::from(p.way).checked_add(way)?).ok()?,
                    importance: p.importance,
                }
            }
            _ => {
                let (base, importance) = rows.last().map_or((0, 0), |p| (p.id, p.importance));
                RankedWay {
                    id: base.checked_add(id)?,
                    group: EntityRef::new(EntityKind::Street, u32::try_from(varint::try_get(bytes, &mut at)?).ok()?)?,
                    way: u32::try_from(varint::try_get(bytes, &mut at)?).ok()?,
                    importance,
                }
            }
        };
        let importance = varint::from_signed(varint::try_get(bytes, &mut at)?)?;
        let importance = u32::try_from(i64::from(row.importance).checked_add(importance)?).ok()?;
        rows.push(RankedWay { importance, ..row });
    }
    Some(rows)
}

pub struct AddrIndex {
    pub entities: EntityTable,
    pub chains: ChainTable,
    pub areas: AreaRanges,
    pub terms: Dictionary,
    pub cross: Dictionary,
    pub(crate) category_points: super::category_points::CategoryPoints,
    pub prefix: super::prefix::PrefixTable,
    pub(crate) blocks: spatial::SpatialBlocks,
    pub(crate) core_blocks: spatial::SpatialBlocks,
    parents: BlobTable,
    ways: BlobTable,
    corners: memmap2::Mmap,
    aliases: memmap2::Mmap,
    heads: BlobTable,
    head_words: Keys<memmap2::Mmap>,
    pub(crate) numeric_refs: Keys<memmap2::Mmap>,
    alias_terms: Keys<memmap2::Mmap>,
    alias_ways: memmap2::Mmap,
    ranges: BlobTable,
    lists: BlobTable,
    forms: BlobTable,
    numbers: Keys<memmap2::Mmap>,
}
impl AddrIndex {
    pub(crate) fn ranked_ways(&self, word: &str) -> Option<Vec<RankedWay>> {
        head_rows(self.heads.slice(self.head_words.get(word)?.try_into().ok()?)?)
    }
    pub(crate) fn house_number(&self, value: &str, allow_ranges: bool) -> HouseNumber {
        HouseNumber {
            id: self.number_id(value),
            interpolation: allow_ranges.then(|| ranges::query_number(value)).flatten(),
        }
    }
    pub(crate) fn house_matches_where(
        &self,
        street: EntityRef,
        number: HouseNumber,
        accept: impl Fn(NumberTarget) -> bool,
    ) -> Vec<(u32, HouseMatches<'_>)> {
        let points = number.id.and_then(|id| self.read_numbers(street, id)).unwrap_or_default();
        ranges::house_matches(points, accept, number.interpolation, || self.interpolations(street))
    }
    pub(crate) fn open(dir: &Path, core_entities: u32) -> io::Result<Self> {
        let paging = crate::profile::Profile::Full.policy().paging;
        let entities = EntityTable::from_file(&dir.join("addr.ent"), EntityKind::Street)?;
        let n = entities.len();
        let ways = BlobTable::open(&dir.join("addr.ways"), size_of::<u32>())?;
        let lists = BlobTable::open(&dir.join("addr.hn"), size_of::<u32>())?;
        if ways.rows != lists.rows {
            return Err(invalid("street and number table sizes differ"));
        }
        let parents = BlobTable::open(&dir.join("addr.parents"), 2 * size_of::<u32>())?;
        let aliases = map(&dir.join(crate::constants::STREET_ALIASES))?;
        if aliases.len() != ways.rows.div_ceil(u8::BITS as usize) {
            return Err(invalid("wrong street spelling bitmap size"));
        }
        let corners = map(&dir.join(crate::constants::STREET_CORNERS))?;
        if corners.len() != ways.rows.div_ceil(crate::constants::CORNER_BLOCK_GROUPS) * 2 * size_of::<u32>() {
            return Err(invalid("wrong street corner table size"));
        }
        Ok(Self {
            blocks: spatial::SpatialBlocks::open(&dir.join(crate::constants::ADDR_SPATIAL_BLOCKS), n)?,
            core_blocks: spatial::SpatialBlocks::open(&dir.join(crate::constants::CORE_SPATIAL_BLOCKS), core_entities)?,
            heads: BlobTable::open(&dir.join(crate::constants::STREET_HEADS), size_of::<u32>())?,
            head_words: Keys::new(map(&dir.join(crate::constants::STREET_HEAD_WORDS))?).map_err(invalid)?,
            numeric_refs: Keys::new(map(&dir.join(crate::constants::NUMERIC_REF_COUNTS))?).map_err(invalid)?,
            alias_terms: Keys::new(map(&dir.join(crate::constants::STREET_ALIAS_TERMS))?).map_err(invalid)?,
            alias_ways: map(&dir.join(crate::constants::STREET_ALIAS_WAYS))?,
            aliases,
            corners,
            parents,
            entities,
            chains: ChainTable::from_file(&dir.join("addr.chn"), n)?,
            areas: AreaRanges::addresses(dir, n)?,
            terms: Dictionary::for_sub(dir, n, Sub::Addr, crate::profile::Profile::Full)?,
            cross: Dictionary::for_sub(dir, core_entities, Sub::AddrX, crate::profile::Profile::Full)?,
            category_points: super::category_points::CategoryPoints::open(dir)?,
            prefix: super::prefix::PrefixTable::for_sub(dir, n, Sub::Addr, paging)?,
            ways,
            ranges: BlobTable::open(&dir.join("addr.ip"), 2 * size_of::<u32>())?,
            lists,
            forms: BlobTable::open(&dir.join("addr.str"), size_of::<u32>())?,
            numbers: Keys::new(map(&dir.join("addr.hnd"))?).map_err(invalid)?,
        })
    }
    pub fn postcodes(&self, country: &str, formatted: &str) -> Vec<EntityRef> {
        self.terms
            .exact(TermKind::Postcode, formatted)
            .into_iter()
            .filter(|t| matches!(t.info,TermInfo::Country(cc) if cc.eq_ignore_ascii_case(country.as_bytes())))
            .flat_map(|t| t.postings)
            .filter_map(|r| self.terms.posting(r))
            .flat_map(|p| p.ids().filter_map(|i| self.entities.get(i)).collect::<Vec<_>>())
            .collect()
    }
    pub(crate) fn mixed_spellings(&self, street: EntityRef) -> bool {
        let group = street.record() as usize;
        self.aliases.get(group / u8::BITS as usize).is_some_and(|b| b & (1 << (group % u8::BITS as usize)) != 0)
    }

    pub(crate) fn way_has_group_word(&self, street: EntityRef, way: u32, kind: TermKind, word: &str) -> bool {
        if !self.mixed_spellings(street) {
            return true;
        }
        let mut key = street.record().to_be_bytes().to_vec();
        key.push(kind as u8);
        key.extend(word.as_bytes());
        let Some(offset) = self.alias_terms.get(key) else { return true };
        let Some(bytes) = self.alias_ways.get(offset as usize..) else { return false };
        let Some(len) = number(bytes, 0) else { return false };
        let width = size_of::<u32>();
        let Some(list) = bytes.get(width..).and_then(|b| b.get(..len as usize * width)) else {
            return false;
        };
        let (mut lo, mut hi) = (0, len as usize);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if number(list, mid * width) < Some(way) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        number(list, lo * width) == Some(way)
    }
    fn way_rows(&self, street: EntityRef) -> Option<WayRows<'_>> {
        if street.kind() != EntityKind::Street {
            return None;
        }
        let bytes = self.ways.slice(street.record() as usize)?;
        let mut at = 0;
        let code = small(bytes, &mut at)? as usize;
        let typ = if let Some(i) = code.checked_sub(1) {
            *crate::constants::HIGHWAY_TYPES.get(i)?
        } else {
            let len = small(bytes, &mut at)? as usize;
            let name = std::str::from_utf8(bytes.get(at..)?.get(..len)?).ok()?;
            at += len;
            name
        };
        let rank_search = crate::build::streets::street_rank(typ);
        let base = street.record() as usize / crate::constants::CORNER_BLOCK_GROUPS * 2 * size_of::<u32>();
        let origin = [number(&self.corners, base)?, number(&self.corners, base + size_of::<u32>())?];
        Some(WayRows { bytes, at, typ, rank_search, way: 0, origin })
    }
    fn read_ways(&self, street: EntityRef) -> Option<Vec<StreetWay<'_>>> {
        let mut rows = self.way_rows(street)?;
        let mut result = Vec::new();
        while rows.has_next() {
            result.push(rows.next()?);
        }
        Some(result)
    }
    fn number_id(&self, value: &str) -> Option<u32> {
        #[cfg(test)]
        NUMBER_KEY_LOOKUPS.with(|n| n.set(n.get() + 1));
        u32::try_from(self.numbers.get(housenumber::canonical(value)?)?).ok()
    }
    fn read_numbers(&self, street: EntityRef, want: u32) -> Option<Vec<NumberRow<'_>>> {
        if street.kind() != EntityKind::Street {
            return None;
        }
        #[cfg(test)]
        NUMBER_LOOKUPS.with(|n| n.set(n.get() + 1));
        let bytes = self.lists.slice(street.record() as usize)?;
        let mut at = 0;
        let rows = varint::try_get(bytes, &mut at)? as usize;
        let blocks = rows.div_ceil(NUMBER_BLOCK_ROWS);
        let indexed = blocks > 1;
        let (dir, data) =
            bytes.get(at..)?.split_at_checked(if indexed { blocks.checked_mul(2 * size_of::<u32>())? } else { 0 })?;
        let first = |i: usize| number(dir, i * 8);
        if blocks == 0 || (indexed && first(0)? > want) {
            return Some(Vec::new());
        }
        let (mut lo, mut hi) = (0, if indexed { blocks } else { 0 });
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if first(mid)? < want {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        let mut ways = self.way_rows(street)?.ordinals()?;
        let multiple = ways.rows.has_next();
        let mut result = Vec::new();
        for block in lo.saturating_sub(1)..blocks {
            if indexed && first(block)? > want {
                break;
            }
            let mut at = if indexed { number(dir, block * 8 + 4)? as usize } else { 0 };
            let count = NUMBER_BLOCK_ROWS.min(rows - block * NUMBER_BLOCK_ROWS);
            let (width, ordinals) = if multiple {
                let width = *data.get(at)?;
                let packed = data.get(at + 1..)?.get(..(count * usize::from(width)).div_ceil(8))?;
                at += 1 + packed.len();
                (width, packed)
            } else {
                (0, &[][..])
            };
            let mut id = 0u32;
            let mut target = 0i64;
            for row in 0..count {
                let entry = varint::try_get(data, &mut at)?;
                id = id.checked_add((entry >> 1).try_into().ok()?)?;
                if id > want {
                    break;
                }
                let partial = entry & 1 != 0;
                let whole = if partial {
                    u32::try_from(i64::from(id).checked_add(varint::from_signed(varint::try_get(data, &mut at)?)?)?)
                        .ok()?
                } else {
                    id
                };
                let encoded = varint::try_get(data, &mut at)?;
                target = target.checked_add(varint::from_signed(encoded >> 2)?)?;
                let record = u32::try_from(target).ok()?;
                if id == want {
                    let way = ways.get(varint::get_bits(ordinals, row, width)? as usize)?;
                    let full = std::str::from_utf8(self.forms.slice(whole as usize)?).ok()?;
                    let target = match encoded & 3 {
                        0 => NumberTarget::Address(record),
                        1 => NumberTarget::Entity(EntityRef::new(EntityKind::Address, record)?),
                        2 => NumberTarget::Entity(EntityRef::new(EntityKind::Poi, record)?),
                        _ => return None,
                    };
                    result.push(NumberRow {
                        number: full.replace(housenumber::OPTIONAL_SPACE, "").into(),
                        way,
                        target,
                        partial,
                    });
                }
            }
        }
        Some(result)
    }
}
struct WayRows<'a> {
    bytes: &'a [u8],
    at: usize,
    typ: &'a str,
    rank_search: u8,
    way: u32,
    origin: [u32; 2],
}
impl<'a> WayRows<'a> {
    fn has_next(&self) -> bool {
        self.at < self.bytes.len()
    }
    fn next(&mut self) -> Option<StreetWay<'a>> {
        #[cfg(test)]
        GROUP_WAY_ROWS.with(|n| n.set(n.get() + 1));
        let slot = varint::try_get(self.bytes, &mut self.at)?;
        self.way = self.way.checked_add(u32::try_from(slot >> 1).ok()?)?;
        let mut coords = [0.; 4];
        for (i, dst) in coords.iter_mut().enumerate() {
            let axis = i % self.origin.len();
            let z = small(self.bytes, &mut self.at)?;
            let bits = self.origin[axis].wrapping_add((z >> 1) ^ 0u32.wrapping_sub(z & 1));
            *dst = f32::from_bits(bits).into();
            if i < self.origin.len() {
                self.origin[axis] = bits;
            }
        }
        let n = if slot & 1 != 0 { small(self.bytes, &mut self.at)? as usize } else { 0 };
        if n > self.bytes.len() - self.at {
            return None;
        }
        let exceptions = (0..n).map(|_| small(self.bytes, &mut self.at)).collect::<Option<_>>()?;
        Some(StreetWay {
            way: self.way,
            category: Category { class: "highway".into(), typ: self.typ.into() },
            rank_search: self.rank_search,
            bbox: from_bounds(coords),
            exceptions,
        })
    }
    fn ordinals(mut self) -> Option<WayOrdinals<'a>> {
        let first = self.next()?.way;
        Some(WayOrdinals { first, siblings: Vec::new(), rows: self })
    }
}
struct WayOrdinals<'a> {
    first: u32,
    siblings: Vec<u32>,
    rows: WayRows<'a>,
}
impl WayOrdinals<'_> {
    fn get(&mut self, ordinal: usize) -> Option<u32> {
        if ordinal == 0 {
            return Some(self.first);
        }
        while self.siblings.len() < ordinal {
            self.siblings.push(self.rows.next()?.way);
        }
        Some(self.siblings[ordinal - 1])
    }
}
#[derive(Clone, Copy)]
pub(crate) struct HouseNumber {
    id: Option<u32>,
    interpolation: Option<u32>,
}
impl StreetIndex for AddrIndex {
    fn ways(&self, street: EntityRef) -> Vec<StreetWay<'_>> {
        self.read_ways(street).unwrap_or_default()
    }
    fn numbers(&self, street: EntityRef, number: &str) -> Vec<NumberRow<'_>> {
        self.number_id(number).and_then(|id| self.read_numbers(street, id)).unwrap_or_default()
    }
    fn interpolations(&self, street: EntityRef) -> Vec<InterpolationRow> {
        self.read_interpolations(street).unwrap_or_default()
    }
}

pub fn postcode_rank(cc: [u8; 2], value: &str) -> u8 {
    let extent = query_server::postcode_extent_m(cc.map(|c| c.to_ascii_uppercase()), value);
    crate::constants::POSTCODE_RANK_EXTENTS.iter().find(|(max, _)| extent <= *max).unwrap().1
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiledParent {
    /// A street_ways.bin slot.
    Way(u32),
    Place(EntityRef),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Filing {
    pub parent: Option<FiledParent>,
    /// The address row supplying this entity's house number and original address tags.
    pub address: Option<u32>,
}
impl AddrIndex {
    pub(crate) fn postcode_parent(&self, e: EntityRef) -> Option<u32> {
        if !matches!(e.kind(), EntityKind::Postcode | EntityKind::PostalArea) {
            return None;
        }
        self.parent_row(e)?.0.try_into().ok()
    }

    pub fn filing(&self, e: EntityRef) -> Option<Filing> {
        if !matches!(e.kind(), EntityKind::Address | EntityKind::Poi) {
            return None;
        }
        let (code, address) = self.parent_row(e)?;
        let types = crate::constants::FILING_PARENT_TYPES;
        let slot = u32::try_from(code / types).ok()?;
        let parent = match code % types {
            0 if code == 0 => None,
            1 => Some(FiledParent::Place(EntityRef::new(EntityKind::Area, slot)?)),
            2 => Some(FiledParent::Place(EntityRef::new(EntityKind::Place, slot)?)),
            3 => Some(FiledParent::Way(slot)),
            _ => return None,
        };
        Some(Filing { parent, address })
    }

    fn parent_row(&self, e: EntityRef) -> Option<(u64, Option<u32>)> {
        let mut lo = 0;
        let mut hi = self.parents.rows;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.parents.field(mid, 0)? <= e.packed() {
                lo = mid + 1
            } else {
                hi = mid
            }
        }
        let block = lo.checked_sub(1)?;
        let bytes = self.parents.slice(block)?;
        let mut id = self.parents.field(block, 0)?;
        let mut at = 0;
        let mut code = None;
        while at < bytes.len() {
            let entry = varint::try_get(bytes, &mut at)?;
            id = id.checked_add(u32::try_from(entry >> 1).ok()?)?;
            if id > e.packed() {
                break;
            }
            if entry & 1 == 0 {
                code = Some(varint::try_get(bytes, &mut at)?);
            }
            let code = code?;
            let entity = EntityRef::unpack(id)?;
            let address = if entity.kind() == EntityKind::Poi {
                small(bytes, &mut at)?.checked_sub(1)
            } else {
                Some(entity.record())
            };
            if id == e.packed() {
                return Some((code, address));
            }
        }
        None
    }
}

fn from_bounds([min_lat, min_lon, max_lat, max_lon]: [f64; 4]) -> BBox {
    BBox { min_lat, min_lon, max_lat, max_lon }
}
