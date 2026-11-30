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
    number_is_name: bool,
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
    fn parent_areas(&self, parent: Option<Parent>, centre: (f64, f64)) -> Vec<u32> {
        match parent {
            Some(Parent::Way(w)) => {
                let road = &self.roads.rows[w as usize];
                let mut areas = ranked(self.geo, self.roads.chains.get(road.chain), road.rank);
                if let Some(ex) = self.roads.exceptions.get(&w) {
                    areas.extend(ex);
                }
                areas
            }
            Some(Parent::Place(e)) => {
                let Some(row) = self.names.records.row(e) else { return Vec::new() };
                let rank = row.max_rank(self.geo, centre);
                let id = self.core_ids[e.kind() as usize][e.record() as usize];
                let mut areas = self.core_chains.of_entity(id).unwrap_or_default();
                areas.retain(|&s| {
                    self.geo.admin_polygon(s).is_some_and(|a| a.rank_address > 0 && a.rank_address < rank)
                });
                areas
            }
            None => Vec::new(),
        }
    }
    pub fn prepare(&mut self, c: Carrier) -> io::Result<Option<Prepared>> {
        let Carrier { osm, record, address, point, nearest, outline, tags, fallback_number, fallback_street } = c;
        if !query_server::coords_in_range(point.0, point.1) {
            return Ok(None);
        }
        let tuple = self.points.get(point.0, point.1);
        let cc = cc_of(self.geo, &tuple);
        let mut values: Vec<_> =
            tags.iter().copied().filter(|(k, _)| *k != "building" && !k.starts_with('_')).collect();
        if !fallback_number.is_empty() && !values.iter().any(|(k, _)| *k == "addr:housenumber") {
            values.push(("addr:housenumber", fallback_number));
        }
        let member = osm
            .filter(|r| r.kind == crate::index::entities::OsmKind::Node && tags.contains(&("_road_member", "yes")))
            .map(|r| r.id);
        let place_addr = values.iter().any(|(k, _)| matches!(*k, "addr:place" | "addr:substreet"));
        if !fallback_street.is_empty()
            && member.is_none()
            && !place_addr
            && !values.iter().any(|(k, _)| *k == "addr:street")
        {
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
            member,
            nearest,
            cc,
        };
        // Lower-ranked features use full address indexing. A mountain
        // peak must not pick up the name of an unrelated nearby road.
        let uses_poi_address = record.kind() != K::Poi
            || self.geo.poi_record(record.record()).is_some_and(|p| p.flags & query_server::POI_FLAG_BELOW_RANK30 == 0);
        let parent = uses_poi_address
            .then(|| {
                self.roads.parent(self.geo, &p, at_centre.as_deref().unwrap_or(&areas), |name| {
                    self.addr_tags.named_place(&mut self.names, name, cc, envelope)
                })
            })
            .flatten();
        let way = match parent {
            Some(Parent::Way(w)) => Some((self.roads.rows[w as usize].group, self.roads.rows[w as usize].ordinal)),
            _ => None,
        };
        let mut extra = BTreeSet::<String>::new();
        let mut components = place
            .address
            .iter()
            .filter(|a| {
                a.suffix.is_none() && !matches!(a.kind.as_str(), "housenumber" | "postcode" | "street" | "place")
            })
            .peekable();
        let place_address = p.place.filter(|_| !has_street);
        let own_entity = record.kind() == K::Poi || !place.names.is_empty() || way.is_none() || place_address.is_some();
        let parent_areas =
            if own_entity || components.peek().is_some() { self.parent_areas(parent, centre) } else { Vec::new() };
        for a in components {
            if self.addr_tags.covered_by(&mut self.names, &a.name, &parent_areas) {
                continue;
            }
            match self.addr_tags.resolve(&mut self.names, &a.kind, &a.name, cc, envelope) {
                Some(e) if e.kind() == K::Area && parent_areas.contains(&e.record()) => {}
                Some(e) => {
                    extra.extend(self.names.partials(e));
                }
                None => {
                    let required = self.addr_tags.keys(&a.name);
                    extra.extend(required.iter().filter(|k| k[0] == T::Partial as u8).map(|k| token(k).to_owned()));
                }
            }
        }
        let mut number_is_name = !extra.is_empty();
        if let Some(value) = place_address {
            let required = self.addr_tags.keys(value);
            let covered = match parent {
                Some(Parent::Place(e)) => {
                    let keys = self.names.keys(e);
                    required.iter().all(|k| keys.binary_search(k).is_ok())
                }
                Some(Parent::Way(w)) => {
                    let keys = &self.roads.names[self.roads.rows[w as usize].analysis as usize];
                    required.iter().all(|k| keys.binary_search_by(|&id| self.roads.terms.get(id).cmp(k)).is_ok())
                }
                None => required.is_empty(),
            };
            number_is_name |= !covered;
            extra.extend(required.iter().filter(|k| k[0] == T::Partial as u8).map(|k| token(k).to_owned()));
        }
        let direct = own_entity || number_is_name;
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
        let (imp, stored_name) = if record.kind() == K::Poi {
            self.names.records.row(record).map_or((0, false), |r| {
                (self.names.records.importance(record, r, &cc_string(cc)), !r.is_unnamed_poi())
            })
        } else {
            (default_importance_units(POI_SEARCH_RANK), false)
        };
        let mut keys = name_keys(&place);
        if record.kind() == K::Poi && !keys.is_empty() {
            let own = self.names.keys(record);
            keys.retain(|k| own.binary_search(k).is_err());
        }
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
                entity(K::Street, w)?.packed()
            }
            Some(Parent::Place(e)) => {
                add_keys(self.names.keys(e));
                e.packed()
            }
            None => NO_DATA,
        };

        for s in parent_areas.into_iter().filter(|s| !areas.contains(s)) {
            extra.extend(self.names.partials(entity(K::Area, s)?));
        }
        prepared.detail = Some(Detail {
            tuple,
            areas,
            importance: imp,
            keys,
            extra,
            parent: packed,
            named: stored_name || !place.names.is_empty(),
            number_is_name,
        });
        Ok(Some(prepared))
    }
}
pub(super) fn normalized<'a>(cache: &'a mut HashMap<String, String>, s: &str) -> &'a str {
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
                let keys = numbers.keys(id, out);
                if let Some(d) = &detail {
                    let sub = if record.kind() == K::Poi { Sub::AddrX } else { Sub::Addr };
                    for &key in keys {
                        out.term_id(record, sub, key, d.importance, d.number_is_name)?;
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
        if d.named || !d.keys.is_empty() || !seen.is_empty() {
            for k in d.keys {
                out.term(record, k, d.importance, true)?;
            }
            for w in d.extra {
                out.address_word(record, &w, d.importance)?;
            }
        }
        out.parents.push(&[], [record.packed(), d.parent, address.unwrap_or(NO_DATA)])
    }
}
