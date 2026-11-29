use super::*;
/// The builder records behind address postings. Street groups can be expanded
/// before ranking, preserving each way's OSM identity and extent.
pub struct AddrRecords<'a> {
    geo: &'a query_server::Index,
    addr: &'a AddrIndex,
    street_tags: Option<crate::tags::TagBlob>,
    address_tags: Option<crate::tags::TagBlob>,
    ways: Option<crate::build::sources::OsmRows>,
    addresses: Option<crate::build::sources::OsmRows>,
    interpolations: Option<crate::build::sources::OsmRows>,
    areas: Option<crate::build::sources::OsmRows>,
}
impl<'a> AddrRecords<'a> {
    pub fn open(geo: &'a query_server::Index, set: &Path, addr: &'a AddrIndex) -> io::Result<Self> {
        use crate::build::sources::OsmRows;
        let count = geo.streets.as_ref().map_or(0, |w| w.count());
        let n = geo.addrs.as_ref().map_or(0, |a| a.count());
        Ok(Self {
            geo,
            addr,
            street_tags: crate::build::streets::column(set, "street_tags.host", count)?,
            address_tags: crate::build::streets::column(set, "addr_tags.host", n)?,
            ways: OsmRows::open(&set.join("street_ways.osm_ids"), count)?,
            addresses: OsmRows::open(&set.join("addr_points.osm_ids"), n)?,
            interpolations: OsmRows::open(
                &set.join("interp_ways.osm_ids"),
                geo.interps.as_ref().map_or(0, |ways| ways.count()),
            )?,
            areas: OsmRows::open(&set.join("admin_polygons.osm_ids"), geo.admin_polygon_count())?,
        })
    }
    /// The original OSM way shared by all of its split interpolation sections.
    pub fn interpolation_osm(&self, row: InterpolationRow) -> Option<crate::index::entities::OsmRef> {
        use crate::index::entities::OsmKind;
        let mut osm = self.interpolations.as_ref()?.get(row.interpolation)?;
        if row.source != RangeSource::Osm || osm.kind != OsmKind::Way {
            return None;
        }
        osm.id >>= crate::constants::INTERPOLATION_MEMBER_BITS;
        (osm.id != 0).then_some(osm)
    }
    pub fn interpolation_postcode(&self, row: InterpolationRow) -> Option<Cow<'_, str>> {
        let id = self.geo.interp_postcodes.as_ref()?.get(row.interpolation)?;
        let value = self.geo.get_string(id);
        (!value.is_empty()).then_some(value)
    }
    pub fn way(&self, w: u32) -> Option<crate::index::entities::EntityRecord<'_>> {
        let ways = self.geo.streets.as_ref()?;
        let row = ways.row(w)?;
        let mut nodes = Vec::new();
        if !ways.way(w, &mut nodes) {
            return None;
        }
        let p = query_server::line_middle(&nodes)?;
        let tags = crate::tags::TagBundle::parse(self.street_tags.as_ref()?.get(w)?)?;
        let typ = tags.get("highway")?;
        let rank = crate::build::streets::street_rank(typ);
        let bbox = crate::build::streets::bounds(&nodes).map(f64::from);
        let name = self.geo.get_string(row.name);
        if name.is_empty() {
            return None;
        }
        Some(crate::index::entities::EntityRecord {
            point: p,
            bbox: Some(from_bounds(bbox)),
            rank_search: rank,
            rank_address: rank,
            category: Category { class: "highway".into(), typ: typ.to_owned().into() },
            importance: default_importance(rank),
            country_code: self.geo.find_admin(p.0, p.1).country_code.map(|cc| cc.map(|x| x.to_ascii_lowercase())),
            osm: Some(self.ways.as_ref()?.get(w)?),
            tags: Some(tags),
            name,
        })
    }
    /// A group posting can originate from an alias on just one of its ways.
    pub fn way_matches(&self, w: u32, kind: TermKind, word: &str) -> bool {
        let Some(r) = self.way(w) else { return false };
        r.tags.as_ref().is_some_and(|b| {
            crate::build::streets::way_keys(b, &r.name, r.country_code.unwrap_or_default())
                .iter()
                .any(|k| k[0] == kind as u8 && crate::build::streets::token(k) == word)
        })
    }
    pub fn address(&self, i: u32) -> Option<crate::index::entities::EntityRecord<'_>> {
        let a = self.geo.addrs.as_ref()?.record(i)?;
        let osm = self.addresses.as_ref()?.get(i)?;
        let value = self.address_tags.as_ref()?.get(i)?;
        let tags = if value.is_empty() { None } else { Some(crate::tags::TagBundle::parse(value)?) };
        let number = self.geo.get_string(a.housenumber_id);
        let name = tags
            .as_ref()
            .and_then(|b| b.get("name").or_else(|| b.get("addr:housename")))
            .map(|s| s.to_owned().into())
            .unwrap_or(number);
        let p = (a.lat.into(), a.lng.into());
        if !query_server::coords_in_range(p.0, p.1) {
            return None;
        }
        Some(crate::index::entities::EntityRecord {
            point: p,
            bbox: None,
            name,
            tags,
            osm: Some(osm),
            country_code: self.geo.find_admin(p.0, p.1).country_code.map(|cc| cc.map(|x| x.to_ascii_lowercase())),
            rank_search: crate::constants::POI_SEARCH_RANK,
            rank_address: crate::constants::POI_SEARCH_RANK,
            importance: default_importance(crate::constants::POI_SEARCH_RANK),
            category: Category { class: "place".into(), typ: "house".into() },
        })
    }
    fn postcode(&self, e: EntityRef) -> Option<crate::index::entities::EntityRecord<'_>> {
        let (p, name, cc, bbox) = if e.kind() == EntityKind::Postcode {
            let mut row = None;
            self.geo.postcode_centroids.as_ref()?.for_rows(e.record(), e.record() + 1, |_, r| row = Some(r));
            let r = row?;
            let cc = query_server::country_code_bytes(r.country_code)?;
            let code = self.geo.get_string(r.postcode_id);
            let (lat, lon) = (r.lat.into(), r.lng.into());
            let (s, w, n, e) =
                query_server::geography_box::expand_by_meters(lat, lon, query_server::postcode_extent_m(cc, &code));
            ((lat, lon), code, cc, from_bounds([s, w, n, e]))
        } else {
            let a =
                self.geo.admin_polygon(e.record()).filter(|a| a.admin_level == query_server::POSTCODE_AREA_LEVEL)?;
            let p = self.geo.area_centre(&a)?;
            let cc = query_server::country_code_bytes(a.country_code)
                .or_else(|| self.geo.find_admin(p.0, p.1).country_code)?;
            let mut b = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
            self.geo.admin_geometry.for_each_vertex(&a, |v| {
                let (lat, lon) = v.degrees();
                b = [b[0].min(lat), b[1].min(lon), b[2].max(lat), b[3].max(lon)];
            })?;
            (p, self.geo.get_string(a.name_id), cc, from_bounds(b))
        };
        let rank = postcode_rank(cc, &name);
        let cc = cc.map(|b| b.to_ascii_lowercase());
        let name =
            crate::text::postcode::PostcodeFormats::get().formatted(std::str::from_utf8(&cc).ok()?, &name)?.into();
        Some(crate::index::entities::EntityRecord {
            point: p,
            bbox: Some(bbox),
            rank_search: rank,
            rank_address: rank,
            importance: default_importance(rank),
            country_code: Some(cc),
            name,
            tags: None,
            osm: (e.kind() == EntityKind::PostalArea).then(|| self.areas.as_ref()?.get(e.record())).flatten(),
            category: Category {
                class: if e.kind() == EntityKind::PostalArea { "boundary" } else { "place" }.into(),
                typ: if e.kind() == EntityKind::PostalArea { "postal_code" } else { "postcode" }.into(),
            },
        })
    }
}
fn default_importance(rank: u8) -> f64 {
    crate::constants::DEFAULT_IMPORTANCE_BASE - f64::from(rank) / crate::constants::IMPORTANCE_RANK_DIVISOR
}

impl crate::index::entities::Entities for AddrRecords<'_> {
    fn read(&self, e: EntityRef) -> Option<crate::index::entities::EntityRecord<'_>> {
        match e.kind() {
            EntityKind::Street => self.way(self.addr.ways(e).first()?.way),
            EntityKind::Address => self.address(e.record()),
            EntityKind::Postcode | EntityKind::PostalArea => self.postcode(e),
            _ => None,
        }
    }
}
