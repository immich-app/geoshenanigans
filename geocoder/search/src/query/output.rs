//! Localized answers, result cuts and profile-specific presentation.
use crate::{
    constants::*,
    entities::boundary_kind_and_type,
    index::{
        entities::{BBox, Category, Entities, EntityKind, EntityRecord, EntityRef, OsmKind},
        CoreRecords,
    },
    model::{place_node_kind, Kind},
    profile::{Dedupe, DefaultName, Profile, SearchRequest},
    result::{SearchResult, Target},
};
use query_server::{polygon_field, AddressDetails, AdminScan, PlaceFeature};
use serde_json::{json, Value};
use std::{borrow::Cow, collections::HashSet};

#[derive(Clone)]
pub struct ImmichPlace {
    pub name: String,
    pub latitude: f32,
    pub longitude: f32,
    pub admin1name: String,
    pub admin2name: String,
    pub country: String,
    pub country_code: String,
    pub typ: String,
}

impl ImmichPlace {
    pub fn to_json(&self) -> Value {
        json!({"name":self.name,"latitude":self.latitude,"longitude":self.longitude,
               "admin1name":self.admin1name,"admin2name":self.admin2name,"country":self.country,
               "country_code":self.country_code,"type":self.typ})
    }
}

#[derive(Clone)]
pub struct NominatimJsonV2 {
    pub display_name: String,
    pub address: Address,
    pub address_type: String,
}

/// A full answer's address: its keys and values in Nominatim's order (v1/format_json.py
/// _write_typed_address).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Address(Vec<(String, String)>);

impl Address {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.iter().find(|(k, _)| k == key).map(|(_, v)| v.as_str())
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(k, _)| k.as_str())
    }

    /// `key` set to `value` unless a line before set it: a key names its first line.
    fn first(&mut self, key: &str, value: &str) {
        if self.get(key).is_none() {
            self.0.push((key.to_owned(), value.to_owned()));
        }
    }

    /// `key` set to `value`, in the place it had where it was set before, as a Python dict keeps it.
    fn set(&mut self, key: &str, value: &str) {
        match self.0.iter_mut().find(|(k, _)| k == key) {
            Some((_, v)) => value.clone_into(v),
            None => self.0.push((key.to_owned(), value.to_owned())),
        }
    }

    fn bytes(&self) -> usize {
        self.0.iter().map(|(k, v)| k.len() + v.len()).sum()
    }

    fn to_value(&self) -> Value {
        Value::Object(self.0.iter().map(|(k, v)| (k.clone(), Value::from(v.as_str()))).collect())
    }
}

pub struct PlaceMatch<'a> {
    pub result: SearchResult<'a>,
    pub immich: ImmichPlace,
    pub full: NominatimJsonV2,
    pub kind: Kind,
    country_names: Vec<String>,
    /// Where the request asks for languages, the display_name a request without them gives it,
    /// which the rerank matches the query against beside its own (finish).
    unlocalized_display: Option<String>,
}

impl PlaceMatch<'_> {
    /// Knows the result by the names it has as `plain`, described for the request without its
    /// languages, too: the rerank matches the query against its display_name and, of a country,
    /// its names there (finish).
    pub(super) fn know_unlocalized(&mut self, plain: PlaceMatch<'_>) {
        self.country_names.extend(plain.country_names);
        self.unlocalized_display = Some(plain.full.display_name);
    }
}

struct Description {
    immich: ImmichPlace,
    full: NominatimJsonV2,
    kind: Kind,
    bbox: Option<BBox>,
    country_names: Vec<String>,
}

#[derive(Default)]
pub(super) struct Descriptions(super::exec::cache::Cache<EntityRef, Description, DEVICE_DESCRIPTION_CACHE_SLOTS>);

impl Descriptions {
    pub(super) fn describe<'a>(
        &self,
        records: &'a CoreRecords,
        boxes: &AreaBoxes,
        req: &SearchRequest,
        mut r: SearchResult<'a>,
        chain: Option<(&crate::index::chains::ChainTable, u32)>,
    ) -> PlaceMatch<'a> {
        let Target::Entity(e) = r.target else { return describe(records, None, boxes, req, r, chain) };
        if let Some(d) = self.0.get(&e) {
            if r.name != d.immich.name {
                r.name = Cow::Owned(d.immich.name.clone());
            }
            r.bbox = d.bbox;
            return PlaceMatch {
                result: r,
                immich: d.immich.clone(),
                full: d.full.clone(),
                kind: d.kind,
                country_names: d.country_names.clone(),
                unlocalized_display: None,
            };
        }
        let m = describe(records, None, boxes, req, r, chain);
        let i = &m.immich;
        let bytes = [
            &i.name,
            &i.admin1name,
            &i.admin2name,
            &i.country,
            &i.country_code,
            &i.typ,
            &m.full.display_name,
            &m.full.address_type,
        ]
        .iter()
        .map(|s| s.len())
        .sum::<usize>()
            + m.country_names.iter().map(String::len).sum::<usize>()
            + m.full.address.bytes();
        if bytes <= DEVICE_DESCRIPTION_ENTRY_BYTES {
            self.0.put(
                e,
                Description {
                    immich: m.immich.clone(),
                    full: m.full.clone(),
                    kind: m.kind,
                    bbox: m.result.bbox,
                    country_names: m.country_names.clone(),
                },
            );
        }
        m
    }
}

pub(super) fn name<'a>(req: &SearchRequest, row: &EntityRecord<'a>) -> Cow<'a, str> {
    localized(req, row.name.clone(), row.tags.as_ref(), row.country_code)
}

/// The name a request without languages shows `row` by (name), where `req` asks for some.
pub(super) fn unlocalized_name<'a>(req: &SearchRequest, row: &EntityRecord<'a>) -> Option<Cow<'a, str>> {
    if req.langs.is_empty() {
        return None;
    }
    let tags = row.tags.as_ref();
    Some(localized_in(&[], req.policy().default_name, NamesFirst::Own, row.name.clone(), tags, row.country_code))
}

/// The language Nominatim takes as the default of `country` (either case), if it has one.
fn default_language(country: Option<[u8; 2]>) -> Option<&'static str> {
    let cc = country?.map(|b| b.to_ascii_lowercase());
    let pair = COUNTRY_DEFAULT_LANGUAGES.split(' ').find(|pair| pair.as_bytes().starts_with(&cc))?;
    pair.split_once(':').map(|(_, language)| language)
}

/// The name Nominatim shows of an object in `country` by its names `tags`, in the request's
/// languages (Locales.display_name). Its names hold their own in the country's default language
/// where they have a name and none in it, and the reverse (add_default_place_name).
fn localized<'a>(
    req: &SearchRequest,
    fallback: Cow<'a, str>,
    tags: Option<&crate::tags::TagBundle>,
    country: Option<[u8; 2]>,
) -> Cow<'a, str> {
    localized_in(&req.langs, req.policy().default_name, NamesFirst::Own, fallback, tags, country)
}

/// Whose names a linked boundary goes by first, in each language and after them: its own, as
/// Nominatim's (Locales: `name:<lang>`, then `_place_name:<lang>`), or its label node's, which it
/// holds as `_place_*` names where they differ from its own (placex_indexing_prepare).
#[derive(Clone, Copy, PartialEq, Eq)]
enum NamesFirst {
    Own,
    Label,
}

impl NamesFirst {
    fn pick<'t>(self, own: Option<&'t str>, label: Option<&'t str>) -> Option<&'t str> {
        match self {
            Self::Own => own.or(label),
            Self::Label => label.or(own),
        }
    }
}

/// localized in the languages `langs` of a profile showing `default_name` without them, a linked
/// boundary by the names `first` gives first.
fn localized_in<'a>(
    langs: &[String],
    default_name: DefaultName,
    first: NamesFirst,
    fallback: Cow<'a, str>,
    tags: Option<&crate::tags::TagBundle>,
    country: Option<[u8; 2]>,
) -> Cow<'a, str> {
    let Some(tags) = tags else { return fallback };
    if langs.is_empty() && default_name == DefaultName::Stored {
        return fallback;
    }
    let default = default_language(country);
    // Language tags are case-insensitive (BCP 47): Taiwan's zh-hant is a client's zh-Hant.
    let is_default = |lang: &str| default.is_some_and(|d| d.eq_ignore_ascii_case(lang));
    let own = |lang: &str| {
        tags.get(&format!("name:{lang}")).or_else(|| is_default(lang).then(|| tags.get("name")).flatten())
    };
    for lang in langs {
        if let Some(n) = first.pick(own(lang), tags.get(&format!("_place_name:{lang}"))) {
            return Cow::Owned(n.into());
        }
    }
    let own = tags.get("name").or_else(|| default.and_then(|lang| tags.get(&format!("name:{lang}"))));
    first.pick(own, tags.get("_place_name")).map(|s| Cow::Owned(s.to_owned())).unwrap_or(fallback)
}

fn grow(bbox: &mut Option<BBox>, (lat, lon): (f64, f64)) {
    let b = bbox.get_or_insert(BBox { min_lat: lat, max_lat: lat, min_lon: lon, max_lon: lon });
    b.min_lat = b.min_lat.min(lat);
    b.max_lat = b.max_lat.max(lat);
    b.min_lon = b.min_lon.min(lon);
    b.max_lon = b.max_lon.max(lon);
}

pub(super) fn outline(nodes: &[query_server::NodeCoord]) -> Option<BBox> {
    let mut b = None;
    for p in nodes {
        grow(&mut b, (p.lat.into(), p.lng.into()));
    }
    b
}

#[derive(Default)]
pub(super) struct AreaBoxes(std::sync::Mutex<std::collections::HashMap<u32, Option<BBox>>>);
impl AreaBoxes {
    pub(super) fn get(&self, geo: &query_server::Index, slot: u32) -> Option<BBox> {
        if let Some(b) = self.0.lock().unwrap().get(&slot) {
            return *b;
        }
        let mut b = None;
        let poly = geo.admin_polygon(slot)?;
        geo.admin_geometry.for_each_vertex(&poly, |v| grow(&mut b, v.degrees()))?;
        let mut cache = self.0.lock().unwrap();
        if cache.len() >= AREA_BOX_CACHE_SIZE {
            cache.clear();
        }
        cache.insert(slot, b);
        b
    }
}

/// The place `e` an address object was filed under: its row among the object's places, and the key
/// of its line where Nominatim lists it right after the house number (near_line_key).
fn filed_place<'a>(
    records: &'a CoreRecords,
    req: &SearchRequest,
    e: EntityRef,
) -> Option<(query_server::AddressRow<'a>, Cow<'a, str>)> {
    let row = records.read(e)?;
    let label = match e.kind() {
        EntityKind::Place => {
            let node = records.geo.place_node_record(e.record())?;
            query_server::PLACE_NODE_FIELDS.get(node.place_type as usize).copied()
        }
        EntityKind::Area => {
            polygon_field(&query_server::RankedPoly::of(e.record(), records.geo.admin_polygon(e.record())?))
        }
        _ => return None,
    };
    let rank = if row.rank_address == 0 { row.rank_search } else { row.rank_address };
    Some((query_server::AddressRow { rank, name: name(req, &row), label }, near_line_key(&row.category)))
}

/// The key Nominatim gives an address line of `category` ranked 26 to 28 (classtypes.py
/// get_label_tag): "administrative" for an administrative boundary, else its type, or its class
/// where the type is "yes".
fn near_line_key<'c>(category: &Category<'c>) -> Cow<'c, str> {
    match (category.class.as_ref(), category.typ.as_ref()) {
        ("boundary", "administrative") => Cow::Borrowed("administrative"),
        (_, "yes") => category.class.clone(),
        _ => category.typ.clone(),
    }
}

#[cfg(test)]
thread_local! { pub(crate) static DESCRIPTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { pub(crate) static CONFIRMED_CHAINS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub(super) fn describe<'a>(
    records: &'a CoreRecords,
    full: Option<(&crate::index::streets::AddrIndex, &crate::index::streets::AddrRecords)>,
    boxes: &AreaBoxes,
    req: &SearchRequest,
    mut r: SearchResult<'a>,
    chain: Option<(&crate::index::chains::ChainTable, u32)>,
) -> PlaceMatch<'a> {
    #[cfg(test)]
    DESCRIPTIONS.with(|n| n.set(n.get() + 1));
    let entity = r.target.entity();
    let area = entity.filter(|e| e.kind() == EntityKind::Area);
    let geo = records.geo;
    if r.bbox.is_none() {
        r.bbox = area.and_then(|e| boxes.get(geo, e.record()));
    }
    let (lat, lon) = r.point;
    use crate::result::ResultKind;
    let rank = if r.kind == ResultKind::Postcode {
        POI_SEARCH_RANK
    } else if r.rank_address == 0 {
        r.rank_search
    } else {
        r.rank_address
    };
    let label = area.and_then(|e| records.label(e.record()));
    let (kind, typ, node_point) = match entity.map(|e| (e.kind(), e.record())) {
        Some((EntityKind::Area, slot)) => geo.admin_polygon(slot).map_or_else(
            || (if label.is_some() { Kind::Linked } else { Kind::Area }, String::new(), None),
            |p| {
                let (kind, typ) = boundary_kind_and_type(&p, label.as_ref());
                (kind, typ.into_owned(), None)
            },
        ),
        Some((EntityKind::Place, slot)) => {
            let node = geo.place_node_record(slot);
            let kind = node.map_or(Kind::Place, |p| place_node_kind(p.place_type));
            (kind, r.category.typ.to_string(), node.map(|p| (p.lat.into(), p.lng.into())))
        }
        Some((EntityKind::Poi, slot)) => {
            let poi = geo.poi_record(slot);
            let typ = poi.map(|p| geo.poi_meta.category_name(p.category).to_owned()).unwrap_or_default();
            (Kind::Poi, typ, poi.map(|p| (p.lat.into(), p.lng.into())))
        }
        _ => (Kind::Poi, r.category.typ.to_string(), None),
    };
    let raw = chain.and_then(|(_, id)| records.description_members(id, entity?, node_point, (lat, lon)));
    let mut scan = if let Some(slots) = raw {
        #[cfg(test)]
        CONFIRMED_CHAINS.with(|n| n.set(n.get() + usize::from(!slots.is_empty())));
        AdminScan::from_members(geo, lat, lon, &slots)
    } else {
        let mut scan = AdminScan::new(geo, lat, lon);
        if entity.is_some_and(|e| matches!(e.kind(), EntityKind::Place | EntityKind::Poi)) {
            if let Some(slots) = chain.and_then(|(table, id)| table.of_entity(id)) {
                #[cfg(test)]
                CONFIRMED_CHAINS.with(|n| n.set(n.get() + usize::from(!slots.is_empty())));
                scan.confirm_members(&slots);
            }
        }
        scan
    };
    let point = PlaceFeature::Point(lat, lon);
    let mut admin = geo.find_admin_in(&mut scan, point);
    // A profile showing stored names shows a linked boundary by its label node: by the node's
    // stored name without languages, with them by its name in each, else the boundary's.
    if req.policy().default_name == DefaultName::Stored {
        if let Some(node) = label.as_ref().filter(|p| p.name_id != query_server::NO_DATA) {
            let name = geo.get_string(node.name_id);
            if !name.is_empty() {
                r.name = if req.langs.is_empty() {
                    name
                } else {
                    let tags = area.and_then(|e| records.tags(e));
                    let cc = r.country_code;
                    localized_in(&req.langs, DefaultName::Stored, NamesFirst::Label, name, tags.as_ref(), cc)
                };
            }
        }
    }
    let polygon_name = |p: &query_server::RankedPoly| {
        let stored = geo.get_string(p.poly.name_id);
        if req.langs.is_empty() && req.policy().default_name == DefaultName::Stored {
            return stored;
        }
        let tags = EntityRef::new(EntityKind::Area, p.slot).and_then(|e| records.tags(e));
        localized(req, stored, tags.as_ref(), query_server::country_code_bytes(p.poly.country_code).or(r.country_code))
    };
    let mut codes = Vec::new();
    if req.profile == Profile::Full || !req.langs.is_empty() {
        for line in &mut admin.rows {
            if let Some(p) =
                admin.ranked.iter().find(|p| p.rank_address == line.rank && geo.get_string(p.poly.name_id) == line.name)
            {
                line.name = polygon_name(p);
                if req.profile == Profile::Full {
                    codes.extend(subdivision_code(records, p).map(|code| (line.rank, line.name.clone(), code)));
                }
            }
        }
    }
    // The field of the first polygon at the point labelled one of `names` and ranked below
    // `below` where given, from the address rows, else from every polygon at the point.
    let field = |names: &[&str], below: Option<u8>| {
        let takes = |polygon_rank: u8| below.is_none_or(|b| polygon_rank < b);
        names
            .iter()
            .find_map(|l| {
                admin.rows.iter().find(|row| row.label == Some(*l) && takes(row.rank)).map(|row| row.name.to_string()).or_else(|| {
                    admin
                        .ranked
                        .iter()
                        .find(|p| takes(p.rank_address) && polygon_field(p) == Some(*l))
                        .map(|p| polygon_name(p).into_owned())
                })
            })
            .unwrap_or_default()
    };
    // The polygons at an area's point of its own rank and finer are the area itself and units
    // inside it, none it lies in: its admin fields take the coarser ones alone, as its Nominatim
    // address does (below). A place node is no polygon of them, and a county of its own rank holds
    // it. The country field names a country result's own country.
    let admin_below = area.map(|_| rank);
    let cc = r.country_code.and_then(|cc| String::from_utf8(cc.to_vec()).ok()).unwrap_or_default();
    let immich = ImmichPlace {
        name: r.name.to_string(),
        latitude: lat as f32,
        longitude: lon as f32,
        admin1name: field(&["state", "province"], admin_below),
        admin2name: field(&["county", "state_district", "district"], admin_below),
        country: field(&["country"], None),
        country_code: String::from_utf8_lossy(&r.country_code.unwrap_or_default()).to_ascii_uppercase(),
        typ,
    };
    let own_label = match r.kind {
        ResultKind::Area if kind == Kind::Linked || !immich.typ.starts_with("admin") => immich.typ.as_str(),
        ResultKind::Area => query_server::rank_to_field(r.rank_address).unwrap_or("administrative"),
        ResultKind::Street if r.rank_address == MINOR_STREET_RANK => "road",
        ResultKind::Street if r.category.typ != "yes" => &r.category.typ,
        ResultKind::Postcode => "postcode",
        ResultKind::Place => &r.category.typ,
        _ => &r.category.class,
    };
    let address_type = own_label.to_string();
    let mut rows = admin.rows;
    rows.retain(|line| line.rank < rank);
    if rank > query_server::CurrentBoundaries::CITY {
        // A street way's place nodes are those round its own line (insert_addresslines on its
        // geometry), so two ways of one street can differ by them.
        let mut line = Vec::new();
        let near = match r.target {
            Target::Way { way, .. }
                if geo.streets.as_ref().is_some_and(|s| s.way(way, &mut line)) && line.len() > 1 =>
            {
                PlaceFeature::Line(&line)
            }
            _ => point,
        };
        let gates = geo.find_current_boundaries(&mut scan, r.country_code, near);
        let places = if req.profile == Profile::Immich && req.langs.is_empty() {
            geo.find_places(near, &gates, admin.boundary_ranks, None)
        } else {
            geo.find_places_with_names(near, &gates, admin.boundary_ranks, None, |slot, id| {
                let tags = EntityRef::new(EntityKind::Place, slot).and_then(|e| records.tags(e));
                localized(req, geo.get_string(id), tags.as_ref(), r.country_code)
            })
        };
        rows.extend(places.rows.into_iter().filter(|line| line.rank < rank));
    }
    rows.sort_by_key(|line| std::cmp::Reverse(line.rank));
    let poi = entity.filter(|e| e.kind() == EntityKind::Poi).and_then(|e| geo.poi_record(e.record()));
    if let Some(vertices) = poi.as_ref().and_then(|p| geo.poi_verts(p)) {
        r.bbox = outline(&vertices);
    }
    use crate::index::streets::{FiledParent, NumberTarget};
    let filing = entity.and_then(|e| full?.0.filing(e));
    // A house the index filed on no street (a coordinate answer off every street group) is shown
    // from its own record: its addr:street and its postcode.
    let unfiled = entity.filter(|e| e.kind() == EntityKind::Address && filing.is_none()).map(|e| e.record());
    let a = match r.target {
        Target::House { target: NumberTarget::Address(i), .. } => Some(i),
        _ => filing.and_then(|f| f.address).or(unfiled),
    }
    .and_then(|i| Some((i, geo.addrs.as_ref()?.record(i)?)));
    if r.bbox.is_none() {
        if let Some((_, record)) = a.as_ref().filter(|(_, r)| r.is_building()) {
            let mut vertices = Vec::new();
            if geo.addrs.as_ref().is_some_and(|a| a.footprint(record, &mut vertices)) {
                r.bbox = outline(&vertices);
            }
        }
    }
    let street = r
        .target
        .way()
        .or_else(|| match filing?.parent? {
            FiledParent::Way(i) => Some(i),
            _ => None,
        })
        .and_then(|i| Some((i, geo.streets.as_ref()?.row(i)?)));
    let tags = entity.filter(|e| e.kind() == EntityKind::Poi).and_then(|e| records.poi_address(e));
    let value = |key| tags.as_ref().and_then(|t| t.get(key)).map(|s| Cow::Owned(s.to_owned()));
    let string = |id| {
        let s = geo.get_string(id);
        (!s.is_empty()).then_some(s)
    };
    let road = street
        .as_ref()
        .and_then(|(i, w)| {
            let tags = full.and_then(|(_, ways)| ways.way_tags(*i));
            Some(localized(req, string(w.name)?, tags.as_ref(), r.country_code))
        })
        .or_else(|| value("addr:street"))
        .or_else(|| poi.as_ref().and_then(|p| string(p.parent_street_id)))
        .or_else(|| a.as_ref().filter(|_| unfiled.is_some()).and_then(|(_, a)| string(a.street_id)));
    let house_number = r
        .housenumber
        .clone()
        .or_else(|| a.as_ref().and_then(|(_, a)| string(a.housenumber_id)))
        .or_else(|| value("addr:housenumber"))
        .or_else(|| value("addr:conscriptionnumber"))
        .or_else(|| value("addr:streetnumber"));
    let section_code = match r.target {
        Target::Interpolated { interpolation, .. } => {
            geo.interp_postcodes.as_ref().and_then(|c| c.get(interpolation)).and_then(string)
        }
        _ => None,
    };
    // A full answer shows the object's own postcode as Nominatim's clean-postcodes sanitizer leaves
    // it: in its country's format, and none where no pattern of the country reads it, so that the
    // next source gives the postcode. Where none does, the tag shows as it is: results.py takes the
    // object's address postcode when it has no postcode of its own.
    let own_postcode = |code: Cow<'a, str>| match req.profile {
        Profile::Full => {
            crate::text::postcode::PostcodeFormats::get().formatted(&cc.to_ascii_lowercase(), &code).map(Cow::Owned)
        }
        Profile::Immich => Some(code),
    };
    let postcode = if r.kind == ResultKind::Postcode {
        Some(r.name.clone())
    } else {
        section_code.and_then(own_postcode).or_else(|| value("addr:postcode").and_then(own_postcode)).or_else(|| {
            (rank >= MAX_ADDRESS_RANK)
                .then(|| {
                    geo.resolve_postcode(
                        lat,
                        lon,
                        street.as_ref().map(|(i, w)| (*i as usize, w)),
                        a.as_ref().map(|(i, a)| (*i as usize, a)),
                        poi.as_ref(),
                        None,
                        admin.postcode_area,
                        r.country_code,
                    )
                })
                .flatten()
        })
        .or_else(|| value("addr:postcode"))
    };
    // The object's own address under Nominatim's keys: addr:substreet is its place too.
    let house_tags = a.as_ref().and_then(|(i, _)| full?.1.address_tags(*i));
    let own_address =
        tags.as_ref().or(house_tags.as_ref()).map(|t| crate::text::sanitize::Place::from_tags(t.iter()).address);
    let address_part = |kind: &str| {
        own_address.as_ref()?.iter().find(|a| a.kind == kind && a.suffix.is_none()).map(|a| a.name.as_str())
    };
    // An object of an addr:place and no addr:street shows the place on a line of its own where the
    // parent it was filed under has no name equal to it (placex_triggers.sql's _unlisted_place).
    let place_address = address_part("place").filter(|_| address_part("street").is_none());
    // An address object's addr:parentstreet is a road line of its own after its street.
    let parent_street = address_part("parentstreet").filter(|_| req.profile == Profile::Full && rank > MINOR_STREET_RANK);
    let parent = filing.and_then(|f| f.parent);
    let parent_tags = match parent {
        Some(FiledParent::Place(p)) => records.tags(p),
        Some(FiledParent::Way(i)) => full.and_then(|(_, ways)| ways.way_tags(i)),
        None => None,
    };
    // A parent without tags holds nothing beyond its stored name.
    let parent_name = match parent {
        Some(FiledParent::Place(p)) => records.read(p).map(|row| row.name),
        Some(FiledParent::Way(i)) => geo.streets.as_ref().and_then(|s| s.row(i)).and_then(|w| string(w.name)),
        None => None,
    };
    let names_place = |place: &str| match &parent_tags {
        Some(t) => t.iter().any(|(k, v)| k != "highway" && v == place),
        None => parent_name.as_deref() == Some(place),
    };
    let unlisted = place_address.filter(|place| parent.is_some() && !names_place(place));
    // Nominatim lists the place an address object was filed under right after its house number,
    // unless the object's unlisted place stands there; then the parent keeps its own rank among the
    // places (results.py complete_address_details).
    let mut filed_line = None;
    if let Some(FiledParent::Place(p)) = parent {
        if let Some((place, key)) = filed_place(records, req, p) {
            rows.retain(|r| r.rank < place.rank && r.name != place.name);
            if unlisted.is_none() && rank > MINOR_STREET_RANK {
                filed_line = Some((key, place.name, area_code(records, p)));
            } else {
                rows.insert(0, place);
            }
        }
    }
    let mut addr = AddressDetails {
        road,
        house_number,
        country_code: (!cc.is_empty()).then_some(cc),
        postcode,
        ..Default::default()
    };
    addr.label(rows);
    // A street's own name is its road line.
    let own = (!r.name.is_empty() && r.kind != ResultKind::Street).then_some((address_type.as_str(), r.name.as_ref()));
    let own_code = area.filter(|_| req.profile == Profile::Full).and_then(|e| area_code(records, e));
    let filed = filed_line.as_ref().map(|(key, name, code)| Line { name, key: Some(key), code: code.as_ref() });
    let lines = OwnLines { own, code: own_code.as_ref(), unlisted, parent: filed, parent_street };
    let (display_name, address) = nominatim_address(req.profile, &lines, &addr, &codes);
    let mut country_names = Vec::new();
    if rank == COUNTRY_ADDRESS_RANK {
        if let Some(tags) = entity.and_then(|e| records.tags(e)) {
            for lang in &req.langs {
                country_names.extend(
                    [format!("name:{lang}"), format!("_place_name:{lang}")]
                        .iter()
                        .filter_map(|k| tags.get(k).map(str::to_owned)),
                );
            }
            country_names.extend(["name", "_place_name"].iter().filter_map(|k| tags.get(k).map(str::to_owned)));
        }
        country_names.push(r.name.to_string());
    }
    let full = NominatimJsonV2 { display_name, address, address_type };
    PlaceMatch { result: r, kind, immich, full, country_names, unlocalized_display: None }
}

/// The address key and value Nominatim gives the ISO 3166-2 code of polygon `p`, keyed by its
/// admin level (v1/format_json.py _write_typed_address).
fn subdivision_code(records: &CoreRecords, p: &query_server::RankedPoly) -> Option<(String, String)> {
    let tags = records.tags(EntityRef::new(EntityKind::Area, p.slot)?)?;
    let code = tags.get("ISO3166-2")?;
    (p.poly.admin_level > 0).then(|| (format!("ISO3166-2-lvl{}", p.poly.admin_level), code.to_owned()))
}

/// subdivision_code of `e` where it is an area.
fn area_code(records: &CoreRecords, e: EntityRef) -> Option<(String, String)> {
    if e.kind() != EntityKind::Area {
        return None;
    }
    subdivision_code(records, &query_server::RankedPoly::of(e.record(), records.geo.admin_polygon(e.record())?))
}

/// The subdivision code of each polygon row that has one: its row's rank and name, and the code's
/// address key and value (subdivision_code).
type Codes<'a> = [(u8, Cow<'a, str>, (String, String))];

/// The lines an answer shows of its own beside its AddressDetails (results.py
/// _setup_address_details).
#[derive(Default)]
struct OwnLines<'s> {
    /// Its key and its name; a postcode answer's key is the postcode's.
    own: Option<(&'s str, &'s str)>,
    /// Its own area's subdivision code (subdivision_code).
    code: Option<&'s (String, String)>,
    /// Its addr:place where the parent it was filed under has no name equal to it.
    unlisted: Option<&'s str>,
    /// The place it was filed under, where that is listed right after its house number.
    parent: Option<Line<'s>>,
    /// Its addr:parentstreet.
    parent_street: Option<&'s str>,
}

/// A line of an answer: its name, its address key, and the subdivision code that follows it.
#[derive(Clone, Copy)]
struct Line<'s> {
    name: &'s str,
    key: Option<&'s str>,
    code: Option<&'s (String, String)>,
}

/// An answer's display_name and address, both from its lines as Nominatim lists them (results.py
/// _setup_address_details, complete_address_details, _finalize_entry): its own name under its
/// key and its own code, its house number, its unlisted place as its locality or the place it was
/// filed under, its street, its parent street, its places finest first, its postcode, and its
/// country. A postcode answer's own name is its postcode line. A full answer shows no postcode
/// holding a list separator; an immich answer, whose display_name only ranks it, shows the
/// postcode as it was found.
/// display_name joins the names, leaving out one that repeats the name before it
/// (BaseResult.display_name); the address takes each key from its first line, a row's subdivision
/// code after it (the last code of a level in the place of the first), and ends with the country
/// code (v1/format_json.py _write_typed_address).
fn nominatim_address(
    profile: Profile,
    answer: &OwnLines,
    addr: &AddressDetails<'_>,
    codes: &Codes,
) -> (String, Address) {
    // The place parts AddressDetails::label filled: each label's first row.
    let parts = serde_json::to_value(addr).unwrap_or_default();
    let country = addr.country.as_deref();
    let code = |row: &query_server::AddressRow| {
        codes.iter().find(|(rank, name, _)| *rank == row.rank && *name == row.name).map(|(_, _, code)| code)
    };
    let keyed = |name, key| Line { name, key: Some(key), code: None };
    let own = answer.own;
    let mut lines: Vec<Line> =
        own.map(|(key, name)| Line { name, key: Some(key), code: answer.code }).into_iter().collect();
    lines.extend(addr.house_number.as_deref().map(|n| keyed(n, "house_number")));
    lines.extend(answer.unlisted.map(|p| keyed(p, "locality")));
    lines.extend(answer.parent);
    lines.extend(addr.road.as_deref().map(|n| keyed(n, "road")));
    lines.extend(answer.parent_street.map(|n| keyed(n, "road")));
    for row in addr.rows.iter().filter(|row| row.label != Some("country")) {
        let name = &*row.name;
        let key = match row.label {
            // Nominatim labels this region by its linked place=country node (classtypes.py get_label_tag).
            Some("region") if country == Some(name) => Some("country"),
            Some(label)
                if !matches!(label, "house_number" | "road" | "postcode" | "country_code")
                    && parts.get(label).and_then(Value::as_str) == Some(name) =>
            {
                Some(label)
            }
            _ => None,
        };
        lines.push(Line { name, key, code: code(row) });
    }
    if own.is_none_or(|(key, _)| key != "postcode") {
        let postcode = addr.postcode.as_deref().filter(|p| profile == Profile::Immich || !p.contains([',', ';']));
        lines.extend(postcode.map(|p| keyed(p, "postcode")));
    }
    let country_row = addr.rows.iter().find(|row| row.label == Some("country"));
    lines.extend(country.map(|c| Line { name: c, key: Some("country"), code: country_row.and_then(code) }));
    let (mut shown, mut address) = (Vec::new(), Address::default());
    for Line { name, key, code } in lines.into_iter().filter(|line| !line.name.is_empty()) {
        if shown.last() != Some(&name) {
            shown.push(name);
        }
        if let Some(key) = key {
            address.first(key, name);
        }
        if let Some((key, value)) = code {
            address.set(key, value);
        }
    }
    if let Some(cc) = &addr.country_code {
        address.set("country_code", cc);
    }
    (shown.join(", "), address)
}

pub(super) fn area(b: Option<BBox>) -> f64 {
    b.map_or(0., |b| (b.max_lat - b.min_lat) * (b.max_lon - b.min_lon))
}

pub(crate) fn compare_matches(profile: Profile, a: &PlaceMatch<'_>, b: &PlaceMatch<'_>) -> std::cmp::Ordering {
    let settlement = |m: &PlaceMatch| {
        profile == Profile::Immich && matches!(m.kind, Kind::Place | Kind::Linked) && crate::model::is_populated_place_type(&m.immich.typ)
    };
    a.result.ranking.total_cmp(&b.result.ranking)
        .then_with(|| settlement(b).cmp(&settlement(a)))
        .then_with(|| area(b.result.bbox).total_cmp(&area(a.result.bbox)))
}

pub(super) fn finish(req: &SearchRequest, results: &mut Vec<PlaceMatch>) {
    if results.len() <= 1 {
        return;
    }
    let q = if req.mode == crate::profile::MatchMode::Nominatim {
        super::tokenize::front_door(&req.q).q
    } else {
        req.q.clone()
    };
    for item in results.iter_mut() {
        // A result is known by its names in every language: the query matches the words of its
        // display in the request's languages and of the one without them alike.
        let display = match &item.unlocalized_display {
            Some(unlocalized) => Cow::Owned(format!("{}, {unlocalized}", item.full.display_name)),
            None => Cow::Borrowed(item.full.display_name.as_str()),
        };
        let r = &mut item.result;
        let cc = r.country_code.unwrap_or_default();
        let cc = std::str::from_utf8(&cc).unwrap_or("").trim_matches('\0');
        r.accuracy += super::rank::display_penalty(
            &q,
            &display,
            cc,
            r.rank_address == COUNTRY_ADDRESS_RANK,
            r.importance,
            (!req.langs.is_empty()).then_some(&item.country_names[..]),
        );
        r.ranking = r.accuracy - r.importance;
    }
    results.sort_by(|a, b| compare_matches(req.profile, a, b));
    let mut min_rank = results[0].result.rank_search;
    let ceiling = results[0].result.ranking + RESULT_WINDOW;
    results.retain(|item| {
        let r = &item.result;
        let keep = r.ranking + RESULT_RANK_STEP * (f64::from(r.rank_search) - f64::from(min_rank)) < ceiling;
        if keep {
            min_rank = min_rank.min(r.rank_search);
        }
        keep
    });
    results.truncate(req.fetch_limit());
    dedupe_and_limit(req, results);
}

pub(crate) fn dedupe_and_limit(req: &SearchRequest, results: &mut Vec<PlaceMatch<'_>>) {
    if req.dedupe {
        let mut same = super::SameName::default();
        let (mut objects, mut labels) = (HashSet::new(), HashSet::new());
        results.retain(|item| match req.policy().dedupe {
            Dedupe::SameName => same.keep(&item.result.name, (item.immich.latitude, item.immich.longitude)),
            Dedupe::Nominatim => {
                let r = &item.result;
                if matches!(
                    r.kind,
                    crate::result::ResultKind::Interpolation
                        | crate::result::ResultKind::Tiger
                        | crate::result::ResultKind::Postcode
                ) {
                    return true;
                }
                let new_object = r.osm.is_none_or(|osm| objects.insert(osm));
                let new_label = labels.insert((
                    r.osm.map(|o| o.kind),
                    r.category.clone(),
                    item.full.display_name.clone(),
                    r.rank_address,
                ));
                new_object && new_label
            }
        });
    }
    results.truncate(req.limit);
}

/// A field of a full answer: a JSON value, or the address, whose keys keep their order.
enum Field<'a> {
    Json(Value),
    Address(&'a Address),
}

impl Field<'_> {
    fn into_value(self) -> Value {
        match self {
            Field::Json(v) => v,
            Field::Address(a) => a.to_value(),
        }
    }

    fn text(&self) -> String {
        match self {
            Field::Json(v) => v.to_string(),
            Field::Address(a) => a.text(),
        }
    }
}

/// The JSON text of an object of `members`, each a key and its value's JSON text, in their order,
/// which serde_json's maps, sorted by key, do not keep.
fn object_text<K: AsRef<str>>(members: impl IntoIterator<Item = (K, String)>) -> String {
    let members: Vec<_> = members.into_iter().map(|(k, v)| format!("{}:{v}", Value::from(k.as_ref()))).collect();
    format!("{{{}}}", members.join(","))
}

impl Address {
    fn text(&self) -> String {
        object_text(self.0.iter().map(|(k, v)| (k, Value::from(v.as_str()).to_string())))
    }
}

impl PlaceMatch<'_> {
    /// The full profile's answer: Nominatim's jsonv2 fields in its order (v1/format_json.py
    /// format_base_json), then the kind of result.
    fn full_fields(&self) -> Vec<(&'static str, Field<'_>)> {
        let r = &self.result;
        let (lat, lon) = r.point;
        let bbox = r.bbox.filter(|_| r.osm.is_none_or(|o| o.kind != OsmKind::Node)).unwrap_or_else(|| {
            let d = POINT_EXTENTS
                .iter()
                .find(|(c, t, _)| *c == r.category.class && *t == r.category.typ)
                .map_or(POINT_EXTENT, |&(_, _, d)| d);
            BBox { min_lat: lat - d, max_lat: lat + d, min_lon: lon - d, max_lon: lon + d }
        });
        let mut fields = vec![
            ("place_id", Field::Json(json!(r.target.place_id()))),
            ("licence", Field::Json(json!(query_server::OSM_LICENCE))),
        ];
        if let Some(o) = r.osm {
            let kind = match o.kind {
                OsmKind::Node => "node",
                OsmKind::Way => "way",
                OsmKind::Relation => "relation",
            };
            fields.extend([("osm_type", Field::Json(json!(kind))), ("osm_id", Field::Json(json!(o.id)))]);
        }
        let boundingbox = [bbox.min_lat, bbox.max_lat, bbox.min_lon, bbox.max_lon].map(|v| format!("{v:.7}"));
        fields.extend([
            ("lat", Field::Json(json!(format!("{lat:.7}")))),
            ("lon", Field::Json(json!(format!("{lon:.7}")))),
            ("category", Field::Json(json!(r.category.class))),
            ("type", Field::Json(json!(r.category.typ))),
            ("place_rank", Field::Json(json!(r.rank_search))),
            ("importance", Field::Json(json!(r.importance))),
            ("addresstype", Field::Json(json!(self.full.address_type))),
            ("name", Field::Json(json!(r.name))),
            ("display_name", Field::Json(json!(self.full.display_name))),
            ("address", Field::Address(&self.full.address)),
            ("boundingbox", Field::Json(json!(boundingbox))),
            ("kind", Field::Json(json!(r.kind.as_str()))),
        ]);
        fields
    }

    pub fn to_json(&self, profile: Profile) -> Value {
        if profile == Profile::Immich {
            return self.immich.to_json();
        }
        Value::Object(self.full_fields().into_iter().map(|(k, f)| (k.to_owned(), f.into_value())).collect())
    }

    /// The answer as the portal and the CLI write it: to_json's text, a full answer's fields in
    /// Nominatim's order.
    pub fn to_text(&self, profile: Profile) -> String {
        if profile == Profile::Immich {
            return self.immich.to_json().to_string();
        }
        object_text(self.full_fields().iter().map(|(k, f)| (*k, f.text())))
    }
}

/// The results as a JSON array, best first, each as to_text writes it.
pub fn results_text(results: &[PlaceMatch<'_>], profile: Profile) -> String {
    format!("[{}]", results.iter().map(|r| r.to_text(profile)).collect::<Vec<_>>().join(","))
}

fn debug_tokens(answer: &super::exec::Answer) -> Vec<Value> {
    let plan = &answer.plan;
    plan.tokens
        .iter()
        .map(|r| {
            let t = &plan.terms[r.term.0 as usize];
            json!({"type":r.ttype.letter().to_string(),"from":r.span.start,"to":r.span.end,"word_token":t.token,
            "word":t.word,"lookup_word":r.lookup_word,"penalty":r.penalty,"count":t.count,"addr_count":t.addr_count})
        })
        .collect()
}

pub fn debug_line(req: &SearchRequest, answer: &super::exec::Answer, us: f64) -> Value {
    let results: Vec<_> = answer
        .results
        .iter()
        .map(|r| {
            let mut value = r.to_json(req.profile);
            value["accuracy"] = json!(r.result.accuracy);
            if req.profile == Profile::Immich {
                value["kind"] = json!(r.kind.letter().to_string());
            } else if let (Some(fields), Value::Object(context)) = (value.as_object_mut(), r.immich.to_json()) {
                for (key, val) in context {
                    fields.entry(key).or_insert(val);
                }
            }
            value
        })
        .collect();
    let tokens = debug_tokens(answer);
    json!({"q":req.q,"us":us,"searches":answer.searches,"rounds":answer.rounds,"tokens":tokens,"results":results})
}

/// debug_line as the portal and the CLI write it: a full answer's results with their fields in
/// Nominatim's order, then their accuracy and the Immich fields they lack.
pub fn debug_text(req: &SearchRequest, answer: &super::exec::Answer, us: f64) -> String {
    if req.profile == Profile::Immich {
        return debug_line(req, answer, us).to_string();
    }
    let results: Vec<_> = answer
        .results
        .iter()
        .map(|r| {
            let mut fields: Vec<_> = r.full_fields().iter().map(|(k, f)| (Cow::Borrowed(*k), f.text())).collect();
            fields.push((Cow::Borrowed("accuracy"), json!(r.result.accuracy).to_string()));
            if let Value::Object(context) = r.immich.to_json() {
                for (key, val) in context {
                    if !fields.iter().any(|(k, _)| *k == key) {
                        fields.push((Cow::Owned(key), val.to_string()));
                    }
                }
            }
            object_text(fields)
        })
        .collect();
    object_text([
        ("q", json!(req.q).to_string()),
        ("results", format!("[{}]", results.join(","))),
        ("rounds", json!(answer.rounds).to_string()),
        ("searches", json!(answer.searches).to_string()),
        ("tokens", Value::Array(debug_tokens(answer)).to_string()),
        ("us", json!(us).to_string()),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::entities::{Category, OsmRef};
    use crate::result::ResultKind;
    fn hit(id: u32, accuracy: f64, rank: u8, width: f64) -> PlaceMatch<'static> {
        let e = EntityRef::new(EntityKind::Poi, id).unwrap();
        PlaceMatch {
            result: SearchResult {
                kind: ResultKind::Poi,
                target: Target::Entity(e),
                name: "label".into(),
                unlocalized_name: None,
                point: (0., 0.),
                category: Category { class: "amenity".into(), typ: "cafe".into() },
                rank_search: rank,
                rank_address: rank,
                importance: 0.1,
                accuracy,
                ranking: accuracy - 0.1,
                country_code: None,
                housenumber: None,
                bbox: Some(BBox { min_lat: 0., max_lat: width, min_lon: 0., max_lon: 1. }),
                osm: Some(OsmRef { kind: OsmKind::Node, id: u64::from(id) }),
            },
            kind: Kind::Poi,
            immich: ImmichPlace {
                name: "label".into(),
                latitude: 0.,
                longitude: 0.,
                admin1name: String::new(),
                admin2name: String::new(),
                country: String::new(),
                country_code: String::new(),
                typ: "cafe".into(),
            },
            full: NominatimJsonV2 {
                display_name: "label".into(),
                address: Address::default(),
                address_type: "amenity".into(),
            },
            country_names: Vec::new(),
            unlocalized_display: None,
        }
    }
    #[test]
    fn the_preliminary_window_excludes_its_upper_endpoint() {
        let mut rows = vec![hit(1, 0., 20, 1.).result, hit(2, 0.5, 20, 1.).result, hit(3, 0.499, 20, 1.).result];
        super::super::rank::pre_cut(&mut rows);
        assert_eq!(rows.iter().map(|r| r.osm.unwrap().id).collect::<Vec<_>>(), [1, 3]);
    }
    #[test]
    fn equal_rankings_prefer_the_larger_outline_and_an_accepted_lower_rank_tightens_the_cut() {
        let mut results = vec![hit(1, 0., 20, 1.), hit(2, 0., 20, 2.), hit(3, 0.01, 10, 1.), hit(4, 0.25, 20, 1.)];
        finish(&SearchRequest { dedupe: false, ..SearchRequest::new("label", Profile::Full) }, &mut results);
        assert_eq!(results.iter().map(|r| r.result.osm.unwrap().id).collect::<Vec<_>>(), [2, 1, 3]);
    }
    #[test]
    fn a_rejected_duplicate_still_claims_its_other_deduplication_key() {
        let mut a = hit(1, 0., 20, 1.);
        a.full.display_name = "label A".into();
        let mut b = hit(1, 0., 20, 1.);
        b.full.display_name = "label B".into();
        let mut c = hit(2, 0., 20, 1.);
        c.full.display_name = "label B".into();
        let mut results = vec![a, b, c];
        finish(&SearchRequest::new("label", Profile::Full), &mut results);
        assert_eq!(results.len(), 1);
    }
    #[test]
    fn ranges_and_postcodes_bypass_the_object_deduplication() {
        let req = SearchRequest::new("label", Profile::Full);
        for kind in [ResultKind::Tiger, ResultKind::Interpolation, ResultKind::Postcode] {
            let mut results = vec![hit(1, 0., 30, 1.), hit(1, 0., 30, 1.)];
            for r in &mut results {
                r.result.kind = kind;
            }
            dedupe_and_limit(&req, &mut results);
            assert_eq!(results.len(), 2, "{kind:?}");
        }
        let mut results = vec![hit(1, 0., 30, 1.), hit(1, 0., 30, 1.)];
        dedupe_and_limit(&req, &mut results);
        assert_eq!(results.len(), 1);
    }
    fn row(rank: u8, name: &'static str, label: &'static str) -> query_server::AddressRow<'static> {
        query_server::AddressRow { rank, name: name.into(), label: Some(label) }
    }
    fn lines(
        own: Option<(&str, &str)>,
        house_number: Option<&'static str>,
        road: Option<&'static str>,
        rows: Vec<query_server::AddressRow<'static>>,
        postcode: Option<&'static str>,
    ) -> (String, Address) {
        let mut addr = AddressDetails {
            house_number: house_number.map(Into::into),
            road: road.map(Into::into),
            postcode: postcode.map(Into::into),
            country_code: Some("us".into()),
            ..Default::default()
        };
        addr.label(rows);
        nominatim_address(Profile::Full, &OwnLines { own, ..Default::default() }, &addr, &[])
    }
    fn keys(address: &Address) -> Vec<&str> {
        address.keys().collect()
    }
    #[test]
    fn the_house_number_is_its_own_line_between_the_name_and_the_street() {
        let texas = || {
            vec![
                row(16, "Austin", "city"),
                row(12, "Travis County", "county"),
                row(8, "Texas", "state"),
                row(4, "United States", "country"),
            ]
        };
        let (shown, address) =
            lines(Some(("building", "FUTO")), Some("1044"), Some("Liberty Park Drive"), texas(), Some("78746"));
        assert_eq!(shown, "FUTO, 1044, Liberty Park Drive, Austin, Travis County, Texas, 78746, United States");
        assert_eq!(
            keys(&address),
            ["building", "house_number", "road", "city", "county", "state", "postcode", "country", "country_code"]
        );
        assert_eq!(address.get("house_number"), Some("1044"));
        let (shown, _) = lines(None, Some("1044"), Some("Liberty Park Drive"), texas(), Some("78746"));
        assert_eq!(shown, "1044, Liberty Park Drive, Austin, Travis County, Texas, 78746, United States");
        let (shown, address) = lines(None, Some("8"), None, vec![row(16, "Broad Parish", "village")], None);
        assert_eq!(
            (shown.as_str(), keys(&address)),
            ("8, Broad Parish", vec!["house_number", "village", "country_code"])
        );
        // A name equal to the number is shown once, as Nominatim drops a part repeating the one before.
        let (shown, address) = lines(Some(("building", "8")), Some("8"), Some("Mill Road"), Vec::new(), None);
        assert_eq!((shown.as_str(), address.get("building")), ("8, Mill Road", Some("8")));
    }
    #[test]
    fn a_postcode_answer_leads_with_its_code_and_shows_it_once() {
        let rows =
            vec![row(16, "West Lake Hills", "village"), row(8, "Texas", "state"), row(4, "United States", "country")];
        let (shown, address) = lines(Some(("postcode", "78746")), None, None, rows, Some("78746"));
        assert_eq!(shown, "78746, West Lake Hills, Texas, United States");
        assert_eq!(keys(&address), ["postcode", "village", "state", "country", "country_code"]);
    }
    #[test]
    fn a_full_answer_shows_no_postcode_list_and_an_immich_answer_ranks_by_it() {
        for code in ["78746;78703", "78746,78703"] {
            let (shown, address) =
                lines(None, Some("1"), Some("Mill Road"), vec![row(4, "United States", "country")], Some(code));
            assert_eq!((shown.as_str(), address.get("postcode")), ("1, Mill Road, United States", None), "{code}");
            let mut addr =
                AddressDetails { road: Some("Mill Road".into()), postcode: Some(code.into()), ..Default::default() };
            addr.label(vec![row(4, "United States", "country")]);
            let cafe = OwnLines { own: Some(("amenity", "Cafe")), ..Default::default() };
            let (shown, _) = nominatim_address(Profile::Immich, &cafe, &addr, &[]);
            assert_eq!(shown, format!("Cafe, Mill Road, {code}, United States"));
        }
    }
    #[test]
    fn a_region_named_as_the_country_is_shown_and_places_the_country_key() {
        let rows = vec![
            row(16, "Warmond", "village"),
            row(14, "Teylingen", "municipality"),
            row(8, "South Holland", "state"),
            row(6, "Netherlands", "region"),
            row(4, "Netherlands", "country"),
        ];
        let (shown, address) = lines(None, Some("8a"), Some("Zijldijk"), rows, Some("2362 AE"));
        assert_eq!(shown, "8a, Zijldijk, Warmond, Teylingen, South Holland, Netherlands, 2362 AE, Netherlands");
        assert_eq!(
            keys(&address),
            ["house_number", "road", "village", "municipality", "state", "country", "postcode", "country_code"]
        );
        assert_eq!(address.get("region"), None);
    }
    #[test]
    fn a_line_repeating_the_one_before_is_shown_once_and_a_label_keeps_its_first_line() {
        let rows = vec![
            row(20, "Mitte", "suburb"),
            row(18, "Mitte", "borough"),
            row(16, "Berlin", "city"),
            row(8, "Berlin", "state"),
        ];
        let (shown, address) = lines(Some(("amenity", "Cafe")), None, Some("Mitte"), rows, None);
        assert_eq!(shown, "Cafe, Mitte, Berlin");
        assert_eq!(keys(&address), ["amenity", "road", "suburb", "borough", "city", "state", "country_code"]);
        let rows = vec![row(20, "Moabit", "suburb"), row(19, "Hansaviertel", "suburb")];
        let (_, address) = lines(None, None, Some("Turmstraße"), rows, None);
        assert_eq!(address.get("suburb"), Some("Moabit"));
    }
    #[test]
    fn an_unlisted_place_follows_the_house_number_as_its_locality() {
        let mut addr = AddressDetails { house_number: Some("089".into()), ..Default::default() };
        addr.country_code = Some("de".into());
        addr.label(vec![row(20, "Mitte", "suburb"), row(16, "Berlin", "city")]);
        let unlisted = OwnLines { unlisted: Some("Stadtbahnbogen"), ..Default::default() };
        let (shown, address) = nominatim_address(Profile::Full, &unlisted, &addr, &[]);
        assert_eq!(shown, "089, Stadtbahnbogen, Mitte, Berlin");
        assert_eq!(keys(&address), ["house_number", "locality", "suburb", "city", "country_code"]);
        addr.road = Some("Dircksenstraße".into());
        let kiosk = OwnLines { own: Some(("shop", "Kiosk")), ..unlisted };
        let (shown, _) = nominatim_address(Profile::Full, &kiosk, &addr, &[]);
        assert_eq!(shown, "Kiosk, 089, Stadtbahnbogen, Dircksenstraße, Mitte, Berlin");
    }
    #[test]
    fn a_subdivision_code_follows_its_lines_key_under_its_level() {
        let rows = vec![
            row(16, "Austin", "city"),
            row(10, "Central Texas", "state_district"),
            row(8, "Texas", "state"),
            row(4, "United States", "country"),
        ];
        let mut addr = AddressDetails { road: Some("Liberty Park Drive".into()), ..Default::default() };
        addr.country_code = Some("us".into());
        addr.label(rows);
        let code = |rank, name, key: &str, value: &str| (rank, Cow::Borrowed(name), (key.to_owned(), value.to_owned()));
        let codes = [code(8, "Texas", "ISO3166-2-lvl4", "US-TX"), code(16, "Elsewhere", "ISO3166-2-lvl8", "US-XX")];
        let (shown, address) = nominatim_address(Profile::Full, &OwnLines::default(), &addr, &codes);
        assert_eq!(shown, "Liberty Park Drive, Austin, Central Texas, Texas, United States");
        assert_eq!(
            keys(&address),
            ["road", "city", "state_district", "state", "ISO3166-2-lvl4", "country", "country_code"]
        );
        assert_eq!(address.get("ISO3166-2-lvl4"), Some("US-TX"));
        // Two lines of one level: the key keeps the place of the first and the code of the last.
        let codes = [code(10, "Central Texas", "ISO3166-2-lvl4", "US-CT"), code(8, "Texas", "ISO3166-2-lvl4", "US-TX")];
        let (_, address) = nominatim_address(Profile::Full, &OwnLines::default(), &addr, &codes);
        assert_eq!(
            keys(&address),
            ["road", "city", "state_district", "ISO3166-2-lvl4", "state", "country", "country_code"]
        );
        assert_eq!(address.get("ISO3166-2-lvl4"), Some("US-TX"));
    }
    /// Whether each of `keys` is a member of the JSON text `text` after the one before it.
    fn in_order(text: &str, keys: &[&str]) -> bool {
        let at: Vec<_> = keys.iter().map(|k| text.find(&format!("\"{k}\":"))).collect();
        at.iter().all(Option::is_some) && at.windows(2).all(|w| w[0] < w[1])
    }
    #[test]
    fn a_full_answer_is_written_with_nominatims_field_and_address_order() {
        let mut r = hit(1, 0.25, 30, 1.);
        (r.full.display_name, r.full.address) = lines(
            Some(("amenity", "label")),
            Some("1044"),
            Some("Liberty Park Drive"),
            vec![row(16, "Austin", "city")],
            None,
        );
        let text = r.to_text(Profile::Full);
        // Both read from text, as a float's last digit reads back exactly only with float_roundtrip.
        let read = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        assert_eq!(read(&text), read(&r.to_json(Profile::Full).to_string()));
        let fields = [
            "place_id",
            "licence",
            "osm_type",
            "osm_id",
            "lat",
            "lon",
            "category",
            "type",
            "place_rank",
            "importance",
            "addresstype",
            "name",
            "display_name",
            "address",
            "boundingbox",
            "kind",
        ];
        assert!(in_order(&text, &fields), "{text}");
        assert!(
            text.contains(concat!(
                r#""address":{"amenity":"label","house_number":"1044","road":"Liberty Park Drive","city":"Austin","#,
                r#""country_code":"us"}"#
            )),
            "{text}"
        );
        assert_eq!(r.to_text(Profile::Immich), r.to_json(Profile::Immich).to_string());
    }
    #[test]
    fn immich_serializes_exactly_the_binding_fields() {
        let r = hit(1, 0., 30, 1.);
        assert_eq!(
            r.to_json(Profile::Immich).to_string(),
            r#"{"admin1name":"","admin2name":"","country":"","country_code":"","latitude":0.0,"longitude":0.0,"name":"label","type":"cafe"}"#
        );
    }
}

#[cfg(test)]
mod geometry_tests {
    use super::*;
    use query_server::NodeCoord;
    #[test]
    fn a_polygon_poi_takes_its_outline_extrema_before_tied_results_are_sorted() {
        let nodes = [NodeCoord { lat: -1., lng: 5. }, NodeCoord { lat: 0., lng: 2. }, NodeCoord { lat: 3., lng: 4. }];
        assert_eq!(outline(&nodes), Some(BBox { min_lat: -1., max_lat: 3., min_lon: 2., max_lon: 5. }));
        assert_eq!(outline(&[]), None);
    }
}
