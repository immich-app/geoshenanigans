//! Localized answers, result cuts and profile-specific presentation.
use crate::{
    constants::*,
    entities::boundary_kind_and_type,
    index::{
        entities::{BBox, Entities, EntityKind, EntityRecord, EntityRef, OsmKind},
        CoreRecords,
    },
    model::{place_node_kind, Kind},
    profile::{Dedupe, DefaultName, Profile, SearchRequest},
    result::{SearchResult, Target},
};
use query_server::{format_address, polygon_field, AddressDetails, AdminScan, PlaceFeature};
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
    pub address: Value,
    pub address_type: String,
}

pub struct PlaceMatch<'a> {
    pub result: SearchResult<'a>,
    pub immich: ImmichPlace,
    pub full: NominatimJsonV2,
    pub kind: Kind,
    country_names: Vec<String>,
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
    ) -> PlaceMatch<'a> {
        let Target::Entity(e) = r.target else { return describe(records, None, boxes, req, r) };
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
            };
        }
        let m = describe(records, None, boxes, req, r);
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
            + m.full
                .address
                .as_object()
                .into_iter()
                .flatten()
                .map(|(k, v)| k.len() + v.as_str().map_or(0, str::len))
                .sum::<usize>();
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
    let Some(tags) = tags else { return fallback };
    if req.langs.is_empty() && req.policy().default_name == DefaultName::Stored {
        return fallback;
    }
    let default = default_language(country);
    let own = |lang: &str| {
        tags.get(&format!("name:{lang}")).or_else(|| (default == Some(lang)).then(|| tags.get("name")).flatten())
    };
    for lang in &req.langs {
        if let Some(n) = own(lang).or_else(|| tags.get(&format!("_place_name:{lang}"))) {
            return Cow::Owned(n.into());
        }
    }
    tags.get("name")
        .or_else(|| default.and_then(|lang| tags.get(&format!("name:{lang}"))))
        .or_else(|| tags.get("_place_name"))
        .map(|s| Cow::Owned(s.to_owned()))
        .unwrap_or(fallback)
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

fn filed_place<'a>(
    records: &'a CoreRecords,
    req: &SearchRequest,
    e: EntityRef,
) -> Option<query_server::AddressRow<'a>> {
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
    Some(query_server::AddressRow { rank, name: name(req, &row), label })
}

#[cfg(test)]
thread_local! { pub(crate) static DESCRIPTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

pub(super) fn describe<'a>(
    records: &'a CoreRecords,
    addr_index: Option<&crate::index::streets::AddrIndex>,
    boxes: &AreaBoxes,
    req: &SearchRequest,
    mut r: SearchResult<'a>,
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
    let mut scan = AdminScan::new(geo, lat, lon);
    let point = PlaceFeature::Point(lat, lon);
    let mut admin = geo.find_admin_in(&mut scan, point);
    let label = area.and_then(|e| records.label(e.record()));
    if req.langs.is_empty() && req.policy().default_name == DefaultName::Stored {
        if let Some(node) = label.as_ref().filter(|p| p.name_id != query_server::NO_DATA) {
            let name = geo.get_string(node.name_id);
            if !name.is_empty() {
                r.name = name;
            }
        }
    }
    let (kind, typ) = match entity.map(|e| (e.kind(), e.record())) {
        Some((EntityKind::Area, slot)) => geo.admin_polygon(slot).map_or_else(
            || (if label.is_some() { Kind::Linked } else { Kind::Area }, String::new()),
            |p| {
                let (kind, typ) = boundary_kind_and_type(&p, label.as_ref());
                (kind, typ.into_owned())
            },
        ),
        Some((EntityKind::Place, slot)) => (
            geo.place_node_record(slot).map_or(Kind::Place, |p| place_node_kind(p.place_type)),
            r.category.typ.to_string(),
        ),
        Some((EntityKind::Poi, slot)) => (
            Kind::Poi,
            geo.poi_record(slot).map(|p| geo.poi_meta.category_name(p.category).to_owned()).unwrap_or_default(),
        ),
        _ => (Kind::Poi, r.category.typ.to_string()),
    };
    let polygon_name = |p: &query_server::RankedPoly| {
        let stored = geo.get_string(p.poly.name_id);
        if req.langs.is_empty() && req.policy().default_name == DefaultName::Stored {
            return stored;
        }
        let tags = EntityRef::new(EntityKind::Area, p.slot).and_then(|e| records.tags(e));
        localized(req, stored, tags.as_ref(), query_server::country_code_bytes(p.poly.country_code).or(r.country_code))
    };
    if req.profile == Profile::Full || !req.langs.is_empty() {
        for line in &mut admin.rows {
            if let Some(p) =
                admin.ranked.iter().find(|p| p.rank_address == line.rank && geo.get_string(p.poly.name_id) == line.name)
            {
                line.name = polygon_name(p);
            }
        }
    }
    let field = |names: &[&str]| {
        names
            .iter()
            .find_map(|l| {
                admin.name(l).map(str::to_owned).or_else(|| {
                    admin.ranked.iter().find(|p| polygon_field(p) == Some(*l)).map(|p| polygon_name(p).into_owned())
                })
            })
            .unwrap_or_default()
    };
    let cc = r.country_code.and_then(|cc| String::from_utf8(cc.to_vec()).ok()).unwrap_or_default();
    let immich = ImmichPlace {
        name: r.name.to_string(),
        latitude: lat as f32,
        longitude: lon as f32,
        admin1name: field(&["state", "province"]),
        admin2name: field(&["county", "state_district", "district"]),
        country: field(&["country"]),
        country_code: String::from_utf8_lossy(&r.country_code.unwrap_or_default()).to_ascii_uppercase(),
        typ,
    };
    use crate::result::ResultKind;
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
    let rank = if r.kind == ResultKind::Postcode {
        POI_SEARCH_RANK
    } else if r.rank_address == 0 {
        r.rank_search
    } else {
        r.rank_address
    };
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
    let filing = entity.and_then(|e| addr_index?.filing(e));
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
        .and_then(|(_, w)| string(w.name))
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
    let postcode = if r.kind == ResultKind::Postcode {
        Some(r.name.clone())
    } else {
        section_code.or_else(|| value("addr:postcode")).or_else(|| {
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
    };
    let landmark = (!r.name.is_empty()
        && !matches!(r.kind, ResultKind::Postcode | ResultKind::Street)
        && house_number.as_deref() != Some(r.name.as_ref()))
    .then(|| r.name.clone());
    if let Some(FiledParent::Place(parent)) = filing.and_then(|f| f.parent) {
        if let Some(place) = filed_place(records, req, parent) {
            rows.retain(|r| r.rank < place.rank && r.name != place.name);
            rows.insert(0, place);
        }
    }
    if let Some(n) = house_number.as_ref().filter(|_| road.is_none()) {
        rows.insert(0, query_server::AddressRow { rank: POI_SEARCH_RANK, name: n.clone(), label: None });
    }
    let mut addr = AddressDetails {
        road,
        house_number,
        country_code: (!cc.is_empty()).then_some(cc),
        postcode,
        landmark,
        ..Default::default()
    };
    addr.label(rows);
    let display_name = format_address(&addr).unwrap_or_default();
    let mut address = json!(&addr);
    let obj = address.as_object_mut().unwrap();
    obj.remove("landmark");
    if !r.name.is_empty() && r.kind != ResultKind::Street {
        obj.insert(address_type.clone(), json!(r.name));
    }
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
    PlaceMatch { result: r, kind, immich, full: NominatimJsonV2 { display_name, address, address_type }, country_names }
}

pub(super) fn area(b: Option<BBox>) -> f64 {
    b.map_or(0., |b| (b.max_lat - b.min_lat) * (b.max_lon - b.min_lon))
}

pub(crate) fn compare_matches(a: &PlaceMatch<'_>, b: &PlaceMatch<'_>) -> std::cmp::Ordering {
    a.result.ranking.total_cmp(&b.result.ranking).then_with(|| area(b.result.bbox).total_cmp(&area(a.result.bbox)))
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
        let r = &mut item.result;
        let cc = r.country_code.unwrap_or_default();
        let cc = std::str::from_utf8(&cc).unwrap_or("").trim_matches('\0');
        r.accuracy += super::rank::display_penalty(
            &q,
            &item.full.display_name,
            cc,
            r.rank_address == COUNTRY_ADDRESS_RANK,
            r.importance,
            (!req.langs.is_empty()).then_some(&item.country_names[..]),
        );
        r.ranking = r.accuracy - r.importance;
    }
    results.sort_by(compare_matches);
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

impl PlaceMatch<'_> {
    pub fn to_json(&self, profile: Profile) -> Value {
        if profile == Profile::Immich {
            return self.immich.to_json();
        }
        let r = &self.result;
        let (lat, lon) = r.point;
        let bbox = r.bbox.filter(|_| r.osm.is_none_or(|o| o.kind != OsmKind::Node)).unwrap_or_else(|| {
            let d = POINT_EXTENTS
                .iter()
                .find(|(c, t, _)| *c == r.category.class && *t == r.category.typ)
                .map_or(POINT_EXTENT, |&(_, _, d)| d);
            BBox { min_lat: lat - d, max_lat: lat + d, min_lon: lon - d, max_lon: lon + d }
        });
        let mut value = json!({"licence":query_server::OSM_LICENCE,"category":r.category.class,"type":r.category.typ,"place_rank":r.rank_search,
              "importance":r.importance,"name":r.name,"lat":format!("{lat:.7}"),"lon":format!("{lon:.7}"),
              "display_name":self.full.display_name,"addresstype":self.full.address_type,"address":self.full.address,
              "boundingbox":([bbox.min_lat,bbox.max_lat,bbox.min_lon,bbox.max_lon].map(|v|format!("{v:.7}"))),"kind":r.kind.as_str()});
        value["place_id"] = json!(r.target.place_id());
        if let Some(o) = r.osm {
            value["osm_type"] = json!(match o.kind {
                OsmKind::Node => "node",
                OsmKind::Way => "way",
                OsmKind::Relation => "relation",
            });
            value["osm_id"] = json!(o.id);
        }
        value
    }
}

pub fn debug_line(req: &SearchRequest, answer: &super::exec::Answer, us: f64) -> Value {
    let plan = &answer.plan;
    let tokens: Vec<_> = plan
        .tokens
        .iter()
        .map(|r| {
            let t = &plan.terms[r.term.0 as usize];
            json!({"type":r.ttype.letter().to_string(),"from":r.span.start,"to":r.span.end,"word_token":t.token,
            "word":t.word,"lookup_word":r.lookup_word,"penalty":r.penalty,"count":t.count,"addr_count":t.addr_count})
        })
        .collect();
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
    json!({"q":req.q,"us":us,"searches":answer.searches,"rounds":answer.rounds,"tokens":tokens,"results":results})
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
            full: NominatimJsonV2 { display_name: "label".into(), address: json!({}), address_type: "amenity".into() },
            country_names: Vec::new(),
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
