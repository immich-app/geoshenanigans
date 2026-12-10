use super::*;
#[cfg(test)]
thread_local! { pub(crate) static WAY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(crate) static WAY_NAME_BUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }
#[cfg(test)]
thread_local! { pub(crate) static ADDRESS_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// The builder records behind address postings. Street groups can be expanded
/// before ranking, preserving each way's OSM identity and extent.
pub struct AddrRecords<'a> {
    geo: &'a query_server::Index,
    addr: &'a AddrIndex,
    street_wiki: Option<query_server::SideBlocks>,
    address_wiki: Option<query_server::SideBlocks>,
    street_raster: Option<query_server::SideBlocks>,
    address_raster: Option<query_server::SideBlocks>,
    street_tags: Option<crate::tags::TagBlob>,
    address_tags: Option<crate::tags::TagBlob>,
    ways: Option<crate::build::sources::OsmRows>,
    addresses: Option<crate::build::sources::OsmRows>,
    interpolations: Option<crate::build::sources::OsmRows>,
    areas: Option<crate::build::sources::OsmRows>,
    parts: crate::build::sources::ObjectParts,
}
impl<'a> AddrRecords<'a> {
    pub fn open(geo: &'a query_server::Index, set: &Path, addr: &'a AddrIndex) -> io::Result<Self> {
        use crate::build::sources::OsmRows;
        let count = geo.streets.as_ref().map_or(0, |w| w.count());
        let n = geo.addrs.as_ref().map_or(0, |a| a.count());
        Ok(Self {
            geo,
            addr,
            street_wiki: crate::build::sources::side(&set.join("street_imp.host"), count)?,
            address_wiki: crate::build::sources::side(&set.join("addr_imp.host"), n)?,
            street_raster: crate::build::sources::side(&set.join("street_raster.host"), count)?,
            address_raster: crate::build::sources::side(&set.join("addr_raster.host"), n)?,
            street_tags: crate::build::streets::column(set, "street_tags.host", count)?,
            address_tags: crate::build::streets::column(set, "addr_tags.host", n)?,
            ways: OsmRows::open(&set.join("street_ways.osm_ids"), count)?,
            addresses: OsmRows::open(&set.join("addr_points.osm_ids"), n)?,
            interpolations: OsmRows::open(
                &set.join("interp_ways.osm_ids"),
                geo.interps.as_ref().map_or(0, |ways| ways.count()),
            )?,
            areas: OsmRows::open(&set.join("admin_polygons.osm_ids"), geo.admin_polygon_count())?,
            parts: Default::default(),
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
    pub(crate) fn way_importance(&self, w: u32, rank: u8) -> f64 {
        f64::from(ranked_importance_units(&self.street_wiki, &self.street_raster, w, rank)) * crate::constants::IMP_UNIT
    }
    pub(crate) fn way_point(&self, way: u32) -> Option<(f64, f64)> {
        let mut nodes = Vec::new();
        self.geo.streets.as_ref()?.way(way, &mut nodes).then_some(())?;
        query_server::line_middle(&nodes)
    }
    pub(crate) fn address_point(&self, id: u32) -> Option<(f64, f64)> {
        let a = self.geo.addrs.as_ref()?.record(id)?;
        Some((a.lat.into(), a.lng.into()))
    }
    /// The tags of street way `w`: its names and its highway type.
    pub(crate) fn way_tags(&self, w: u32) -> Option<crate::tags::TagBundle<'_>> {
        crate::tags::TagBundle::parse(self.street_tags.as_ref()?.get(w)?)
    }
    pub fn way(&self, w: u32) -> Option<crate::index::entities::EntityRecord<'_>> {
        self.way_with_country(w, None)
    }
    pub(crate) fn way_with_country(
        &self,
        w: u32,
        country: Option<[u8; 2]>,
    ) -> Option<crate::index::entities::EntityRecord<'_>> {
        #[cfg(test)]
        WAY_READS.with(|n| n.set(n.get() + 1));
        let ways = self.geo.streets.as_ref()?;
        let row = ways.row(w)?;
        let mut nodes = Vec::new();
        if !ways.way(w, &mut nodes) {
            return None;
        }
        let p = query_server::line_middle(&nodes)?;
        let tags = self.way_tags(w)?;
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
            importance: self.way_importance(w, rank),
            country_code: country
                .or_else(|| self.geo.find_admin(p.0, p.1).country_code)
                .map(|cc| cc.map(|x| x.to_ascii_lowercase())),
            osm: Some(self.ways.as_ref()?.get(w)?),
            tags: Some(tags),
            name,
        })
    }
    /// A group posting can originate from an alias on just one of its ways.
    pub fn way_matches(&self, w: u32, kind: TermKind, word: &str) -> bool {
        self.way_name_keys(w)
            .is_some_and(|keys| keys.iter().any(|k| k[0] == kind as u8 && crate::build::streets::token(k) == word))
    }
    pub(crate) fn way_name_keys(&self, w: u32) -> Option<Vec<Vec<u8>>> {
        #[cfg(test)]
        WAY_NAME_BUILDS.with(|n| n.set(n.get() + 1));
        let r = self.way(w)?;
        Some(crate::build::streets::way_keys(r.tags.as_ref()?, &r.name, r.country_code.unwrap_or_default()))
    }
    pub(crate) fn address_importance(&self, i: u32) -> f64 {
        f64::from(ranked_importance_units(
            &self.address_wiki,
            &self.address_raster,
            i,
            crate::constants::POI_SEARCH_RANK,
        )) * crate::constants::IMP_UNIT
    }

    /// The tags of address point `i`: its names and its addr:* keys.
    pub(crate) fn address_tags(&self, i: u32) -> Option<crate::tags::TagBundle<'_>> {
        let value = self.address_tags.as_ref()?.get(i).filter(|value| !value.is_empty())?;
        crate::tags::TagBundle::parse(value)
    }

    pub fn address(&self, i: u32) -> Option<crate::index::entities::EntityRecord<'_>> {
        self.address_with_country(i, None)
    }
    pub(crate) fn address_with_country(
        &self,
        i: u32,
        country: Option<[u8; 2]>,
    ) -> Option<crate::index::entities::EntityRecord<'_>> {
        #[cfg(test)]
        ADDRESS_READS.with(|n| n.set(n.get() + 1));
        let a = self.geo.addrs.as_ref()?.record(i)?;
        let osm = self.addresses.as_ref()?.get(i)?;
        let value = self.address_tags.as_ref()?.get(i)?;
        let tags = if value.is_empty() { None } else { Some(crate::tags::TagBundle::parse(value)?) };
        let name = tags
            .as_ref()
            .and_then(|b| b.get("name").or_else(|| b.get("addr:housename")))
            .map(|s| s.to_owned().into())
            .unwrap_or_default();
        let category = tags.as_ref().and_then(|b| b.get("building")).map_or_else(
            || Category { class: "place".into(), typ: "house".into() },
            |typ| Category { class: "building".into(), typ: typ.to_owned().into() },
        );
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
            country_code: country
                .or_else(|| self.geo.find_admin(p.0, p.1).country_code)
                .map(|cc| cc.map(|x| x.to_ascii_lowercase())),
            rank_search: crate::constants::POI_SEARCH_RANK,
            rank_address: crate::constants::POI_SEARCH_RANK,
            importance: self.address_importance(i),
            category,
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
            // Nominatim's box of a postal relation is its whole geometry's, every part of it.
            let mut b = [f64::INFINITY, f64::INFINITY, f64::NEG_INFINITY, f64::NEG_INFINITY];
            for part in self.parts.of(self.geo, e.record()) {
                let part = self.geo.admin_polygon(part)?;
                self.geo.admin_geometry.for_each_vertex(&part, |v| {
                    let (lat, lon) = v.degrees();
                    b = [b[0].min(lat), b[1].min(lon), b[2].max(lat), b[3].max(lon)];
                })?;
            }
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
pub(crate) fn ranked_importance_units(
    wiki: &Option<query_server::SideBlocks>,
    raster: &Option<query_server::SideBlocks>,
    i: u32,
    rank: u8,
) -> u32 {
    match wiki.as_ref().and_then(|c| c.get(i)).unwrap_or(0) {
        0 => crate::model::default_importance_units(rank) + raster.as_ref().and_then(|c| c.get(i)).unwrap_or(0),
        crate::constants::IMPORTANCE_WIKI_ZERO => 0,
        v => v,
    }
}

fn default_importance(rank: u8) -> f64 {
    f64::from(crate::model::default_importance_units(rank)) * crate::constants::IMP_UNIT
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

impl AddrRecords<'_> {
    pub(crate) fn display_number(&self, target: NumberTarget) -> Option<Cow<'_, str>> {
        let i = match target {
            NumberTarget::Address(i) => i,
            NumberTarget::Entity(e) if e.kind() == EntityKind::Address => e.record(),
            NumberTarget::Entity(e) => self.addr.filing(e)?.address?,
        };
        let value = self.geo.get_string(self.geo.addrs.as_ref()?.record(i)?.housenumber_id);
        (!value.is_empty()).then_some(value)
    }
}
