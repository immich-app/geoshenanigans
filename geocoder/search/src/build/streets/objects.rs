use super::*;
pub(super) struct Carrier<'a> {
    pub osm: Option<OsmRef>,
    pub record: E,
    pub address: Option<u32>,
    pub point: (f64, f64),
    pub nearest: Option<u32>,
    pub outline: Option<Envelope>,
    pub tags: Vec<(&'a str, &'a str)>,
    pub fallback_number: &'a str,
    pub fallback_street: &'a str,
}
pub(super) struct Objects<'a, 'b> {
    geo: &'a Index,
    roads: &'b Roads,
    points: AddrChains<'a>,
    names: CoreNames<'a>,
    core_chains: &'b crate::index::chains::ChainTable,
    core_ids: &'b [Vec<u32>; 3],
    normalized: HashMap<String, String>,
    addr_tags: address_tags::AreaMatches<'b>,
}
pub(super) struct Prepared {
    record: E,
    address: Option<u32>,
    way: Option<(u32, u32)>,
    numbers: Vec<String>,
    detail: Option<Detail>,
}
struct Detail {
    tuple: Vec<u32>,
    areas: Vec<u32>,
    importance: u32,
    keys: Vec<Vec<u8>>,
    extra: BTreeSet<String>,
    parent: u32,
    named: bool,
}
impl<'a, 'b> Objects<'a, 'b> {
    pub fn new(
        geo: &'a Index,
        roads: &'b Roads,
        names: CoreNames<'a>,
        core_chains: &'b crate::index::chains::ChainTable,
        core_ids: &'b [Vec<u32>; 3],
        lookup: &'b address_tags::NameLookup,
    ) -> Self {
        Self {
            geo,
            roads,
            points: AddrChains::new(geo),
            names,
            core_chains,
            core_ids,
            normalized: HashMap::new(),
            addr_tags: address_tags::AreaMatches::new(lookup),
        }
    }
    pub fn prepare(&mut self, c: Carrier) -> io::Result<Option<Prepared>> {
        let Carrier { osm, record, address, point, nearest, outline, tags, fallback_number, fallback_street } = c;
        if !query_server::coords_in_range(point.0, point.1) {
            return Ok(None);
        }
        let tuple = self.points.get(point.0, point.1);
        let cc = cc_of(self.geo, &tuple);
        let mut values: Vec<_> = tags.iter().copied().filter(|(k, _)| !k.starts_with('_')).collect();
        if !fallback_number.is_empty() && !values.iter().any(|(k, _)| *k == "addr:housenumber") {
            values.push(("addr:housenumber", fallback_number));
        }
        let place_addr = values.iter().any(|(k, _)| matches!(*k, "addr:place" | "addr:substreet"));
        if !fallback_street.is_empty() && !place_addr && !values.iter().any(|(k, _)| *k == "addr:street") {
            values.push(("addr:street", fallback_street));
        }
        let place = Place::from_tags(values).sanitized(&cc_string(cc));
        let areas = ranked(self.geo, &tuple, POI_SEARCH_RANK);
        let envelope = outline.unwrap_or_else(|| Envelope::point(point));
        let centre = envelope.centre();
        let at_centre = if centre == point {
            None
        } else {
            Some(ranked(self.geo, &self.points.get(centre.0, centre.1), POI_SEARCH_RANK))
        };
        let mut nearest_named: Option<(f64, u32)> = None;
        let mut has_street = false;
        for a in place.address.iter().filter(|a| a.kind == "street") {
            has_street = true;
            if let Some(candidate) = self.roads.named(self.geo, envelope, cc, normalized(&mut self.normalized, &a.name))
            {
                if nearest_named.is_none_or(|other| candidate < other) {
                    nearest_named = Some(candidate);
                }
            }
        }
        let p = filing::Object {
            envelope,
            place: place.address.iter().find(|a| a.kind == "place" && a.suffix.is_none()).map(|a| a.name.as_str()),
            named_way: nearest_named.map(|(_, w)| w),
            has_street,
            member: osm
                .filter(|r| r.kind == crate::index::entities::OsmKind::Node && tags.contains(&("_road_member", "yes")))
                .map(|r| r.id),
            nearest,
            cc,
        };
        let parent = self.roads.parent(self.geo, &p, at_centre.as_deref().unwrap_or(&areas), |name| {
            self.addr_tags.named_place(&mut self.names, name, cc, envelope)
        });
        let way = match parent {
            Some(Parent::Way(w)) => Some((self.roads.rows[w as usize].group, self.roads.rows[w as usize].ordinal)),
            _ => None,
        };
        let mut extra = BTreeSet::<String>::new();
        for a in place
            .address
            .iter()
            .filter(|a| a.suffix.is_none() && !matches!(a.kind.as_str(), "housenumber" | "postcode" | "street"))
        {
            if a.kind == "place" && has_street { continue; }
            if a.kind != "place" {
                match self.addr_tags.resolve(&mut self.names, &a.kind, &a.name, cc, envelope, &areas) {
                    Some(e) if e.kind() == K::Area && areas.contains(&e.record()) => continue,
                    Some(e) => {
                        extra.extend(self.names.partials(e));
                        continue;
                    }
                    None => {}
                }
            }
            let text = normalized(&mut self.normalized, &a.name);
            extra.extend(text.split_whitespace().map(str::to_owned));
        }
        let direct = record.kind() == K::Poi || !place.names.is_empty() || way.is_none() || !extra.is_empty();
        let mut prepared = Prepared {
            record,
            address,
            way,
            numbers: place.address.iter().filter(|a| a.kind == "housenumber").map(|a| a.name.clone()).collect(),
            detail: None,
        };
        if !direct {
            return Ok(Some(prepared));
        }
        let imp = if record.kind() == K::Poi {
            self.names
                .records
                .row(record)
                .map(|r| self.names.records.importance(record, r, &cc_string(cc)))
                .unwrap_or_default()
        } else {
            importance(POI_SEARCH_RANK)
        };
        let mut keys = name_keys(&place);
        if record.kind() == K::Poi && !keys.is_empty() {
            let own = self.names.keys(record);
            keys.retain(|k| own.binary_search(k).is_err());
        }
        let mut parent_areas = Vec::new();
        let mut add_keys = |keys: &[Vec<u8>]| {
            extra.extend(keys.iter().filter(|k| k[0] == T::Partial as u8).map(|k| token(k).to_owned()));
        };
        let packed = match parent {
            Some(Parent::Way(w)) => {
                let road = &self.roads.rows[w as usize];
                for &k in &self.roads.names[road.analysis as usize] {
                    let k = self.roads.terms.get(k);
                    if k[0] == T::Partial as u8 {
                        extra.insert(token(k).to_owned());
                    }
                }
                parent_areas = ranked(self.geo, self.roads.chains.get(road.chain), road.rank);
                if let Some(ex) = self.roads.exceptions.get(&w) {
                    parent_areas.extend(ex);
                }
                entity(K::Street, w)?.packed()
            }
            Some(Parent::Place(e)) => {
                add_keys(self.names.keys(e));
                let id = self.core_ids[e.kind() as usize][e.record() as usize];
                if let Some(row) = self.names.records.row(e) {
                    let rank = row.max_rank(self.geo, centre);
                    parent_areas = self.core_chains.of_entity(id).unwrap_or_default();
                    parent_areas.retain(|&s| {
                        self.geo.admin_polygon(s).is_some_and(|a| a.rank_address > 0 && a.rank_address < rank)
                    });
                }
                e.packed()
            }
            None => NO_DATA,
        };

        for s in parent_areas.into_iter().filter(|s| !areas.contains(s)) {
            extra.extend(self.names.partials(entity(K::Area, s)?));
        }
        prepared.detail =
            Some(Detail { tuple, areas, importance: imp, keys, extra, parent: packed, named: !place.names.is_empty() });
        Ok(Some(prepared))
    }
}
fn normalized<'a>(cache: &'a mut HashMap<String, String>, s: &str) -> &'a str {
    if !cache.contains_key(s) {
        if cache.len() >= ADDRESS_TILE_CACHE {
            cache.clear();
        }
        cache.insert(s.to_owned(), raw_token(s));
    }
    &cache[s]
}
impl Prepared {
    pub fn emit(self, out: &mut Emissions, numbers: &mut Numbers) -> io::Result<()> {
        let Prepared { record, address, way, numbers: values, detail } = self;
        use crate::index::streets::NumberTarget;
        let target =
            if detail.is_some() { NumberTarget::Entity(record) } else { NumberTarget::Address(record.record()) };
        let mut seen = Vec::new();
        for value in values {
            if let Some(id) = numbers.add(&value, way, target, &mut seen)? {
                if let Some(d) = &detail {
                    let sub = if record.kind() == K::Poi { Sub::AddrX } else { Sub::Addr };
                    for &key in numbers.keys(id, out) {
                        out.term_id(record, sub, key, d.importance, false)?;
                    }
                }
            }
        }
        let Some(d) = detail else { return Ok(()) };
        if record.kind() == K::Address {
            if seen.is_empty() && !d.named {
                return Ok(());
            }
            out.add(record, &d.tuple)?;
            out.cover(d.areas);
        }
        for k in d.keys {
            out.term(record, k, d.importance, true)?;
        }
        for w in d.extra {
            out.address_word(record, &w, d.importance)?;
        }
        out.parents.push(&[], [record.packed(), d.parent, address.unwrap_or(NO_DATA)])
    }
}
