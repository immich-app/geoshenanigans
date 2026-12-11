use super::{
    entities::{EntityKind, EntityRef},
    streets::{NumberTarget, StreetIndex},
    terms::{TermKind, TermSource},
};
use crate::{
    dataset,
    fixture::{Geo, TempDir},
    tags,
};
use std::{fs, path::Path};

fn blob(path: &Path, rows: &[&[(&str, &str)]]) {
    let data: Vec<_> = rows.iter().map(|row| tags::encode(row.iter().copied()).unwrap_or_default()).collect();
    string_blob(path, &data);
}

pub(crate) fn string_blob(path: &Path, rows: &[impl AsRef<str> + Sync]) {
    tags::write_blob(path, rows.len() as u32, 2, |i, out| {
        out.extend(rows[i as usize].as_ref().as_bytes());
        Ok(())
    })
    .unwrap();
}

pub(crate) fn osm(path: &Path, rows: &[(u8, u64)]) {
    let mut bytes = Vec::new();
    for word in [crate::constants::OSM_SLOT_MAGIC, 1, rows.len() as u32] {
        bytes.extend(word.to_le_bytes());
    }
    for &(kind, id) in rows {
        bytes.extend([kind, 0, 0, 0]);
        bytes.extend(id.to_le_bytes());
    }
    fs::write(path, bytes).unwrap();
}

fn street_map(path: &Path, n: u64) {
    osm(&path.join("street_ways.osm_ids"), &(1..=n).map(|i| (2, i)).collect::<Vec<_>>())
}

pub(crate) mod category_tests {
    use super::*;
    use crate::{
        constants::OSM_RELATION_RING_BITS,
        index::entities::BBox,
        profile::{Layer, MatchMode, Profile, SearchRequest, Viewbox},
    };

    /// The OSM relation of the park of two rings among the additional bases.
    const TWIN_PARK: u64 = 7;

    pub(crate) fn check_dataset(
        everything: bool,
        outside: usize,
        check: impl FnOnce(&Path, &super::super::FullIndex, &dataset::FullPlaceSearch),
    ) {
        check_dataset_with_bases(everything, outside, false, &[], check);
    }

    #[derive(Clone, Copy)]
    pub(crate) struct Way<'a> {
        pub name: &'a str,
        pub points: &'a [(f32, f32)],
        pub tags: &'a [(&'a str, &'a str)],
    }

    pub(crate) fn check_dataset_with_ways(
        ways: &[Way<'_>],
        check: impl FnOnce(&Path, &super::super::FullIndex, &dataset::FullPlaceSearch),
    ) {
        check_dataset_with_bases(false, 0, false, ways, check);
    }

    fn check_dataset_with_bases(
        everything: bool,
        outside: usize,
        additional_bases: bool,
        ways: &[Way<'_>],
        check: impl FnOnce(&Path, &super::super::FullIndex, &dataset::FullPlaceSearch),
    ) {
        let tmp = TempDir::new("category-search");
        let set = tmp.0.join("data");
        let mut f = Geo::default();
        let country = f.boundary("United States", 2, [0., 0., 4., 4.]);
        f.country(country, *b"US");
        f.boundary("Texas", 4, [0., 0., 2., 2.]);
        let city = f.shaped_boundary(
            "Austin",
            8,
            &[(0.2, 0.2), (0.2, 0.8), (0.8, 0.8), (0.8, 0.2)],
            &[&[(0.32, 0.32), (0.32, 0.36), (0.36, 0.36), (0.36, 0.32)]],
        );
        f.area_rank(city, 16);
        let annexes: Vec<_> = (0..6)
            .map(|i| {
                let lon = 0.21 + 0.08 * i as f32;
                let slot = f.boundary("Austin", 8, [0.82, lon, 0.84, lon + 0.02]);
                f.area_rank(slot, 16);
                slot
            })
            .collect();
        f.place("Houston", 0, 3., 3.);
        f.street("Liberty Park Drive", &[(0.4, 0.3), (0.4, 0.5)]);
        for way in ways {
            f.street(way.name, way.points);
        }
        let mut classes = vec![];
        let mut poi = |name, lat, lon, class| {
            classes.push(class);
            f.poi(name, lat, lon, 0)
        };
        poi("Austin", 0.6, 0.6, 0);
        poi("Cafe", 0.4, 0.3, 2);
        poi("City Coffee", 0.4, 0.4, 0);
        poi("Hole Coffee", 0.34, 0.34, 0);
        poi("Annex Coffee", 0.83, 0.22, 0);
        poi("State Coffee", 1.03, 1.04, 0);
        poi("Farther State Coffee", 1.06, 1.04, 0);
        poi("Street Lot", 0.45, 0.37, 1);
        poi("Too Far Lot", 0.48, 0.4, 1);
        for i in 0..outside {
            let (lat, lon) = if i % 2 == 0 { (0.34, 0.34) } else { (0.4, 2.) };
            poi("Distant Roast", lat, lon, 0);
        }
        let mut relation_rows = Vec::new();
        if additional_bases {
            poi("National Coffee", 2.01, 2.02, 0);
            poi("Triangle Lot", 3.31, 3.31, 1);
            poi("Outside Triangle", 3.6, 3.55, 1);
            let base = poi("Campus Polygon", 3.39, 3.39, 2);
            // A park of two rings: the builder keeps the larger and flags the other, which is no
            // entity of its own. Shore Coffee lies between the two.
            let park = poi("Twin Park", 2.6, 0.3, 3);
            let island = poi("Twin Park", 3.05, 0.25, 3);
            poi("Park Coffee", 2.65, 0.35, 0);
            poi("Island Coffee", 3.08, 0.22, 0);
            poi("Shore Coffee", 2.9, 0.25, 0);
            f.poi_polygon(base, &[(3.3, 3.3), (3.7, 3.3), (3.3, 3.7), (3.3, 3.3)]);
            f.poi_polygon(park, &[(2.5, 0.2), (2.7, 0.2), (2.7, 0.4), (2.5, 0.4), (2.5, 0.2)]);
            f.poi_polygon(island, &[(3., 0.2), (3.1, 0.2), (3.1, 0.3), (3., 0.3), (3., 0.2)]);
            f.classify_poi(island, 0, 1, query_server::POI_FLAG_SECONDARY_RING);
            let rings = TWIN_PARK << OSM_RELATION_RING_BITS;
            relation_rows = vec![(park, rings), (island, rings | 1)];
        }
        if everything {
            classes.push(1);
            let unnamed = f.unnamed_poi(0.41, 0.4);
            f.poi_tags(unnamed, &[("brand", "Parking Brand")]);
        }
        f.write(&set);
        let mut areas = vec![(3, 1 << 16), (3, 2 << 16), (3, 3 << 16)];
        areas.extend(annexes.iter().enumerate().map(|(i, _)| (3, (3 << 16) + i as u64 + 1)));
        osm(&set.join("admin_polygons.osm_ids"), &areas);
        let mut poi_rows: Vec<_> = (1..=classes.len() as u64).map(|i| (1, i)).collect();
        for (row, stable_id) in relation_rows {
            poi_rows[row as usize] = (3, stable_id);
        }
        osm(&set.join("poi_rows.osm_ids"), &poi_rows);
        string_blob(
            &set.join("poi_class_names.host"),
            &["amenity=cafe", "amenity=parking", "shop=coffee\x1famenity=bar\x1eshop=coffee", "leisure=park"],
        );
        fs::write(set.join("poi_classes.host"), query_server::side_blocks::encode(&classes)).unwrap();
        string_blob(&set.join("poi_addr.host"), &vec![""; classes.len()]);
        let tags: Vec<_> =
            std::iter::once(&[("highway", "residential")][..]).chain(ways.iter().map(|w| w.tags)).collect();
        street_map(&set, tags.len() as u64);
        blob(&set.join("street_tags.host"), &tags);
        let geo = std::sync::Arc::new(f.load(&set));
        let importance: Vec<_> =
            (0..geo.admin_polygon_count()).map(|i| if annexes.contains(&i) { 400_000_000 } else { 0 }).collect();
        fs::write(set.join("admin_imp.bin"), query_server::side_blocks::encode(&importance)).unwrap();
        let (_, stamps) = dataset::load_full(&set, || Ok(())).unwrap();
        let index = tmp.0.join("index");
        let (full, _) = dataset::open_full(&geo, &stamps, &set, &index, &dataset::BuildOnDevice::default()).unwrap();
        let cache = index.join(crate::constants::FULL_HASH_CACHE_FILE);
        fs::remove_file(&cache).unwrap();
        let (search, _) =
            dataset::FullPlaceSearch::open(geo, &dataset::Stamps::of(&set).unwrap(), &set, &index).unwrap();
        assert!(!cache.exists());
        check(&set, &full, &search);
    }

    fn req(q: &str) -> SearchRequest {
        SearchRequest { mode: MatchMode::Nominatim, dedupe: false, ..SearchRequest::new(q, Profile::Full) }
    }

    #[test]
    fn category_postings_include_core_places_and_exact_host_poi_classes() {
        check_dataset(false, 0, |set, full, _| {
            for (key, n) in [("amenity=cafe", 6), ("amenity=parking", 2), ("place=city", 1), ("shop=coffee", 1), ("amenity=bar", 1)] {
                let terms = full.addr.cross.exact(TermKind::Category, key);
                assert_eq!(terms.len(), 1, "{key}");
                assert_eq!(full.posting(terms[0].postings[0]).unwrap().ids().count(), n, "{key}");
            }
            string_blob(&set.join("poi_class_names.host"), &["amenity=cafe", "amenity=parking", "shop=tea"]);
            assert!(dataset::read_full(set, &set.with_file_name("index")).is_err());
        });
    }

    #[test]
    fn category_phrases_search_names_polygons_and_centroid_boxes() {
        check_dataset(false, 0, |_, _, search| {
            for (q, names) in [
                ("cafe Austin", &["Cafe", "Austin"][..]),
                ("cafes in Austin", &["City Coffee", "Austin", "Annex Coffee"]),
                ("cafes in Texas", &["State Coffee"]),
                ("parking near Liberty Park Drive", &["Street Lot"]),
                ("restaurant", &[]),
                ("[amenity=bar] Austin", &["Cafe"]),
                ("[amenity=cafe] Austin", &["City Coffee", "Austin", "Annex Coffee"]),
                ("[amenity=parking] cafes in Austin", &["Street Lot"]),
            ] {
                let result = search.search(&req(q)).unwrap();
                let found: Vec<_> = result.results.iter().map(|r| r.result.name.as_ref()).collect();
                assert_eq!(found, names, "{q}\nsearches: {:#?}", result.plan.searches);
            }
            let limited = SearchRequest { limit: 1, ..req("cafes in Austin") };
            let answer = search.search(&limited).unwrap();
            assert_eq!(answer.results[0].result.name, "City Coffee");
        });
    }

    #[test]
    fn standalone_categories_need_geography_and_filter_before_the_limit() {
        check_dataset(false, 0, |_, _, search| {
            let near = req("cafes 0.4 0.38");
            let answer = search.search(&near).unwrap();
            assert_eq!(answer.results[0].result.name, "City Coffee");
            assert!((answer.results[0].result.importance + 0.02).abs() < 1e-6);
            let explicit = search.search(&req("[amenity=cafe]")).unwrap();
            assert_eq!(explicit.results.len(), 6);
            let box_ = BBox { min_lat: 0.6 - 0.01, min_lon: 0.6 - 0.01, max_lat: 0.7, max_lon: 0.7 };
            let bounded = SearchRequest { limit: 1, viewbox: Some(Viewbox::Bounded(box_)), ..req("cafes") };
            assert_eq!(search.search(&bounded).unwrap().results[0].result.name, "Austin");
            let layers = SearchRequest { layers: Some([Layer::Address].into()), ..bounded.clone() };
            assert_eq!(search.search(&layers).unwrap().results[0].result.name, "Austin");
            for empty in [
                SearchRequest { viewbox: Some(Viewbox::Preferred(box_)), ..req("cafes") },
                SearchRequest { countries: [*b"nl"].into(), ..bounded.clone() },
                SearchRequest { layers: Some([Layer::Address].into()), mode: MatchMode::Photon, ..bounded },
            ] {
                assert!(search.search(&empty).unwrap().results.is_empty());
            }
        });
    }

    #[test]
    fn category_regions_reject_outside_points_before_decoding_records() {
        use crate::index::{FULL_READS, SOURCE_ROWS};
        let measure = |outside| {
            let mut counts = Vec::new();
            check_dataset(false, outside, |_, _, search| {
                let bounded = BBox { min_lat: 0.39, max_lat: 0.42, min_lon: 0.38, max_lon: 0.42 };
                for request in [
                    req("cafes in Austin"),
                    req("cafes 0.43 0.41"),
                    SearchRequest { viewbox: Some(Viewbox::Bounded(bounded)), ..req("cafes") },
                ] {
                    SOURCE_ROWS.with(|count| count.set(0));
                    FULL_READS.with(|count| count.set(0));
                    let answer = search.search(&request).unwrap();
                    assert!(!answer.results.is_empty(), "{}", request.q);
                    counts.push((SOURCE_ROWS.with(std::cell::Cell::get), FULL_READS.with(std::cell::Cell::get)));
                }
            });
            counts
        };
        assert_eq!(measure(512), measure(0));
    }

    #[test]
    fn categories_expand_country_and_poi_bases_and_cover_the_outline_of_a_poi() {
        check_dataset_with_bases(false, 0, true, &[], |_, _, search| {
            for (q, expected) in [
                ("[amenity=cafe] US", &["National Coffee"][..]),
                ("[amenity=parking] cafes 0.4 0.38", &["Street Lot"]),
                ("[amenity=parking] Campus Polygon", &["Triangle Lot"]),
            ] {
                let result = search.search(&req(q)).unwrap();
                let found: Vec<_> = result.results.iter().map(|r| r.result.name.as_ref()).collect();
                assert_eq!(found, expected, "{q}\n{:#?}", result.plan.searches);
            }
        });
    }

    #[test]
    fn a_category_in_a_poi_of_several_rings_covers_every_ring() {
        check_dataset_with_bases(false, 0, true, &[], |_, _, search| {
            for q in ["cafes in Twin Park", "[amenity=cafe] Twin Park"] {
                let result = search.search(&req(q)).unwrap();
                let found: Vec<_> = result.results.iter().map(|r| r.result.name.as_ref()).collect();
                assert_eq!(found, ["Park Coffee", "Island Coffee"], "{q}\n{:#?}", result.plan.searches);
            }
        });
    }

    #[test]
    fn unnamed_parking_preserves_name_and_address_statistics() {
        let snapshot = |everything| {
            let mut observed = None;
            check_dataset(everything, 0, |_, full, _| {
                let counts: Vec<_> = [TermKind::Word, TermKind::Partial]
                    .into_iter()
                    .flat_map(|kind| full.exact(kind, "austin"))
                    .map(|term| (term.count, term.addr_count))
                    .collect();
                let filed_terms: Vec<_> = full
                    .addr
                    .cross
                    .prefix(TermKind::AddressWord, "", usize::MAX)
                    .into_iter()
                    .map(|term| {
                        let ids: Vec<_> = term
                            .postings
                            .iter()
                            .flat_map(|r| full.posting(*r).unwrap().ids().collect::<Vec<_>>())
                            .map(|id| full.core.entities.get(id).unwrap().packed())
                            .collect();
                        (term.token, term.addr_count, ids)
                    })
                    .collect();
                let parking = &full.addr.cross.exact(TermKind::Category, "amenity=parking")[0];
                assert_eq!(parking.count, if everything { 3 } else { 2 });
                if everything {
                    let unnamed = EntityRef::new(EntityKind::Poi, 9).unwrap();
                    assert!(full.addr.filing(unnamed).unwrap().parent.is_some());
                }
                observed = Some((counts, filed_terms));
            });
            observed.unwrap()
        };
        assert_eq!(snapshot(true), snapshot(false));
    }

    #[test]
    fn unnamed_parking_is_searchable_only_from_everything() {
        for everything in [false, true] {
            check_dataset(everything, 0, |set, full, search| {
                let answer = search.search(&req("parking near Liberty Park Drive")).unwrap();
                let names: Vec<_> = answer.results.iter().map(|r| r.result.name.as_ref()).collect();
                assert_eq!(names, if everything { &["", "Street Lot"][..] } else { &["Street Lot"][..] });
                if everything {
                    let unnamed = &answer.results[0];
                    assert_eq!(unnamed.result.osm.unwrap().id, 10);
                    assert!(!unnamed.full.display_name.starts_with(','));
                    assert!(full.exact(TermKind::Word, "parking brand").is_empty());

                    let geo = query_server::Index::load(
                        set.to_str().unwrap(),
                        query_server::DEFAULT_STREET_CELL_LEVEL,
                        query_server::DEFAULT_ADMIN_CELL_LEVEL,
                        query_server::DEFAULT_SEARCH_DISTANCE,
                    )
                    .unwrap();
                    let index = set.with_file_name("device-index");
                    let opts = crate::build::BuildOpts::for_index(&index).with_full_poi();
                    crate::build::build_core(
                        &geo,
                        &dataset::core_stamps(set).unwrap(),
                        set,
                        &index,
                        Profile::Immich,
                        &opts,
                    )
                    .unwrap();
                    let device = super::super::CoreIndex::open(&index).unwrap();
                    let parked = EntityRef::new(EntityKind::Poi, 9).unwrap();
                    assert!((0..device.entities.len()).all(|id| device.entities.get(id) != Some(parked)));
                }
            });
        }
    }
}

#[test]
fn full_streets_keep_their_ways_numbers_and_filed_address_words() {
    let tmp = TempDir::new("filed-streets");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 0.12, 0.12]);
    f.country(us, *b"US");
    let county = f.boundary("East County", 6, [0., 0.08, 0.12, 0.12]);
    let main = f.street("Liberty Park Drive", &[(0.05, 0.02), (0.05, 0.04), (0.05, 0.081)]);
    let sibling = f.street("Liberty Park Drive", &[(0.049, 0.02), (0.049, 0.04)]);
    let service = f.street("Liberty Park Drive", &[(0.07, 0.02), (0.07, 0.04)]);
    let other = f.street("Cross Street", &[(0.06, 0.02), (0.06, 0.04)]);
    let poi = f.poi("FUTO", 0.05, 0.05, 0);
    f.place("Mill Village", 1, 0.06, 0.03);
    let a = f.address("1044", 0.05, 0.05, Some("Cross Street"), Some(other));
    let b = f.address("12-14", 0.049, 0.03, Some("Liberty Park Dr"), None);
    let c = f.address("5 к2", 0.06, 0.03, Some("Absent"), Some(other));
    let d = f.address("8", 0.06, 0.03, None, Some(other));
    f.postcode_centroid("78746", *b"US", 0.05, 0.05);
    f.write(&set);
    street_map(&set, 4);
    osm(&set.join("poi_rows.osm_ids"), &[(3, (77 << 16) + 1)]);
    osm(&set.join("addr_points.osm_ids"), &[(3, 77 << 16), (1, 2), (1, 3), (1, 4)]);
    blob(
        &set.join("street_tags.host"),
        &[
            &[("highway", "residential"), ("alt_name", "Veterans Way")],
            &[("highway", "residential")],
            &[("highway", "service")],
            &[("highway", "primary"), ("_road_members", "3")],
        ],
    );
    blob(
        &set.join("addr_tags.host"),
        &[
            &[
                ("name", "FUTO"),
                ("addr:street", "Liberty Park Drive"),
                ("addr:city", "Austin"),
                ("addr:district", "United Grove"),
            ],
            &[],
            &[("_road_member", "yes")],
            &[("addr:substreet", "Mill Village")],
        ],
    );
    blob(&set.join("poi_addr.host"), &[&[]]);
    let raster = set.join("poi_raster.host");
    fs::write(&raster, query_server::side_blocks::encode(&[100])).unwrap();
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    assert!(dataset::read_core(&set, &out, crate::profile::Profile::Full).is_ok());
    let addr = &full.addr;
    let names = addr.terms.exact(TermKind::Word, "liberty park drive");
    let fuzz = super::terms::Fuzz { edits: 1, anchor: 2 };
    super::terms::COMPILED_WORDS.with(|n| n.set(0));
    assert!(full.fuzzy(TermKind::Partial, "libery", fuzz, 10).iter().any(|t| t.token == "liberty"));
    assert_eq!(super::terms::COMPILED_WORDS.with(|n| n.get()), 1);
    assert!(full.fuzzy(TermKind::Partial, "libery", fuzz, 0).is_empty());
    assert_eq!(super::terms::COMPILED_WORDS.with(|n| n.get()), 1);
    let word = super::terms::FuzzyWord::new("libery", fuzz).unwrap();
    let changed_anchor = super::terms::FuzzyWord::new("libery", super::terms::Fuzz { edits: 1, anchor: 3 }).unwrap();
    let other = super::terms::FuzzyWord::new("parc", fuzz).unwrap();
    super::TERM_MERGES.with(|n| n.set(0));
    let read = || {
        [
            full.prefix(TermKind::Partial, "li", 2),
            full.prefix(TermKind::Partial, "li", 5),
            full.fuzzy_compiled(TermKind::Word, &word, 10),
            full.fuzzy_compiled(TermKind::Word, &changed_anchor, 10),
            full.fuzzy_phrase(&[&word, &other], 10),
            full.fuzzy_phrase(&[&other, &word], 10),
        ]
    };
    let first = read();
    assert_eq!(super::TERM_MERGES.with(|n| n.get()), 6);
    assert_eq!(read(), first);
    assert_eq!(super::TERM_MERGES.with(|n| n.get()), 6, "rescanned unchanged spelling expansions");
    assert_eq!(names.iter().map(|n| n.count).max(), Some(3));
    let ids: Vec<_> = addr.terms.posting(names[0].postings[0]).unwrap().ids().collect();
    assert_eq!(ids.len(), 2);
    let group = ids.iter().map(|&id| addr.entities.get(id).unwrap()).find(|&e| addr.ways(e).len() == 2).unwrap();
    let ways = addr.ways(group);
    assert_eq!(ways.iter().map(|w| w.way).collect::<Vec<_>>(), [main, sibling]);
    assert_eq!(ways[0].exceptions, [county]);
    assert!(ways[1].exceptions.is_empty());
    let access = ids.iter().map(|&id| addr.entities.get(id).unwrap()).find(|&e| e != group).unwrap();
    assert_eq!((addr.ways(access)[0].way, addr.ways(access)[0].rank_search), (service, 27));
    super::streets::GROUP_WAY_ROWS.with(|n| n.set(0));
    assert!(addr.numbers(group, "8").is_empty());
    assert!(super::streets::GROUP_WAY_ROWS.with(|n| n.get()) <= 1);
    super::streets::GROUP_WAY_ROWS.with(|n| n.set(0));
    assert!(addr.numbers(access, "1044").is_empty());
    assert_eq!(super::streets::GROUP_WAY_ROWS.with(|n| n.get()), 0);
    let n = addr.numbers(group, "1044");
    assert_eq!(super::streets::GROUP_WAY_ROWS.with(|n| n.get()), 1);
    assert_eq!(n.len(), 1);
    assert_eq!(
        (n[0].way, n[0].target, n[0].partial),
        (main, NumberTarget::Entity(EntityRef::new(EntityKind::Poi, poi).unwrap()), false)
    );
    let range = addr.numbers(group, "12");
    assert_eq!((range[0].way, range[0].target, range[0].partial), (sibling, NumberTarget::Address(b), true));
    assert!(addr.numbers(group, "012").is_empty());
    assert_eq!(range[0].penalty(), 0.6);
    assert_eq!(n[0].penalty(), 0.0);
    assert!(ways[0].in_area(&[], county));
    assert!(!ways[1].in_area(&[], county));
    let cross = addr.terms.exact(TermKind::Word, "cross street");
    let street = addr.entities.get(addr.terms.posting(cross[0].postings[0]).unwrap().ids().next().unwrap()).unwrap();
    assert_eq!(addr.numbers(street, "5 к2")[0].target, NumberTarget::Address(c));
    let core_poi = (0..full.core.entities.len())
        .find(|&i| full.core.entities.get(i) == EntityRef::new(EntityKind::Poi, poi))
        .unwrap();
    for w in ["liberty", "park", "drive", "austin", "east", "united", "grove"] {
        let term = &addr.cross.exact(TermKind::AddressWord, w)[0];
        assert_eq!(addr.cross.posting(term.postings[0]).unwrap().ids().collect::<Vec<_>>(), [core_poi]);
    }
    assert!(addr.cross.exact(TermKind::AddressWord, "cross").is_empty());
    assert!(!(0..addr.entities.len()).any(|i| addr.entities.get(i) == EntityRef::new(EntityKind::Address, a)));
    let eight = addr.terms.exact(TermKind::HouseNumber, "8");
    let house = addr.terms.posting(eight[0].postings[0]).unwrap().ids().next().unwrap();
    assert_eq!(addr.entities.get(house), EntityRef::new(EntityKind::Address, d));
    let mill = addr.terms.exact(TermKind::AddressWord, "mill");
    assert!(addr.terms.posting(mill[0].postings[0]).unwrap().ids().any(|id| id == house));
    let codes = addr.postcodes("us", "78746");
    assert_eq!(codes.len(), 1);
    let records = super::streets::AddrRecords::open(&geo, &set, addr).unwrap();
    use super::entities::{Entities, OsmKind, OsmRef};
    let postcode = records.read(codes[0]).unwrap();
    assert_eq!(postcode.rank_search, 21);
    assert!(postcode.bbox.unwrap().min_lat < 0.05);
    assert_eq!(
        records.read(EntityRef::new(EntityKind::Address, d).unwrap()).unwrap().osm,
        Some(OsmRef { kind: OsmKind::Node, id: 4 })
    );
    assert_eq!(records.way(service).unwrap().rank_search, 27);
    assert!(records.way_matches(main, TermKind::Partial, "veterans"));
    assert!(!records.way_matches(sibling, TermKind::Partial, "veterans"));
    assert!(addr.way_has_group_word(group, main, TermKind::Partial, "veterans"));
    assert!(!addr.way_has_group_word(group, sibling, TermKind::Partial, "veterans"));
    assert!(addr.way_has_group_word(group, sibling, TermKind::Word, "liberty park drive"));
    assert_eq!(
        addr.terms.exact(TermKind::HouseNumber, "5 k 2")[0].word,
        crate::text::housenumber::canonical("5 к2").unwrap()
    );
    assert!(full.address_words(super::Sub::Core).ranges("liberty").iter().any(|r| r.contains(&core_poi)));
    assert!(full.address_words(super::Sub::Addr).ranges("mill").iter().any(|r| r.contains(&house)));
    assert_eq!(addr.filing(EntityRef::new(EntityKind::Poi, poi).unwrap()).unwrap().address, Some(a));
    let joined = full.exact(TermKind::Partial, "liberty");
    assert_eq!(joined[0].count, 3);
    assert!(joined[0].addr_count >= 1);
    fs::write(raster, query_server::side_blocks::encode(&[200])).unwrap();
    assert!(dataset::read_full(&set, &out).is_err());
}

#[test]
fn unmatched_addresses_fall_through_member_place_size_and_road_reach() {
    use super::streets::{FiledParent, StreetIndex};
    let tmp = TempDir::new("filed-parents");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let county = f.boundary("West County", 6, [0., 0., 0.4, 0.4]);
    let town = f.place("Old Mill Village", 1, 0.105, 0.1);
    f.place_tags(town, &[("alt_name", "Oude Molen")]);
    let a = f.street("First Street", &[(0.1, 0.1), (0.11, 0.11)]);
    let b = f.street("Other Road", &[(0.1, 0.11), (0.11, 0.1)]);
    let (_, _, north, _) =
        query_server::geography_box::expand_by_meters(0.105, 0.1, query_server::place_fuzzy_half_side_m(1));
    let outer = (north + query_server::reverse_place_diameter(16) - 0.00001) as f32;
    for (i, lat, lon) in [
        (1, 0.1, 0.1),
        (2, 0.1, 0.11),
        (3, 0.1, 0.11),
        (4, 0.3, 0.3),
        (5, 0.1, 0.11),
        (6, 0.1, 0.11),
        (7, 0.1, 0.1),
        (8, outer, 0.1),
        (9, 0.1, 0.11),
    ] {
        f.address(&i.to_string(), lat, lon, None, Some(a));
    }
    f.write(&set);
    street_map(&set, 2);
    blob(
        &set.join("street_tags.host"),
        &[&[("highway", "residential"), ("_road_members", "1")], &[("highway", "residential"), ("_road_members", "2")]],
    );
    blob(
        &set.join("addr_tags.host"),
        &[
            &[("name", "On road"), ("addr:place", "Unknown"), ("_road_member", "yes")],
            &[("name", "Nearest"), ("addr:street", "Absent"), ("addr:city", "Oude Molen")],
            &[("name", "Village"), ("addr:place", "Oude Molen")],
            &[("name", "Remote"), ("addr:street", "Absent")],
            &[("name", "Area"), ("addr:place", "Absent")],
            &[("name", "Short name"), ("addr:place", "Old Mill")],
            &[("name", "Coincident"), ("addr:place", "Unknown")],
            &[("addr:city", "Oude Molen")],
            &[("name", "Translated"), ("addr:street", "Absent"), ("addr:street:en", "First Street")],
        ],
    );
    osm(&set.join("addr_points.osm_ids"), &[(1, 1), (1, 2), (1, 3), (1, 4), (1, 5), (1, 6), (1, 7), (1, 8), (1, 9)]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let dir = tmp.0.join("index");
    let open = || dataset::open_full(&geo, &stamps, &set, &dir, &dataset::BuildOnDevice::default());
    let (full, _) = open().unwrap();
    let parent = |i| full.addr.filing(EntityRef::new(EntityKind::Address, i).unwrap()).unwrap().parent;
    let term = &full.addr.terms.exact(TermKind::HouseNumber, "8")[0];
    let id = full.addr.terms.posting(term.postings[0]).unwrap().ids().next().unwrap();
    assert!(full.address_words(super::Sub::Addr).ranges("mill").iter().any(|r| r.contains(&id)));
    assert_eq!(parent(8), Some(FiledParent::Way(a)));
    assert_eq!(parent(0), Some(FiledParent::Way(a)));
    assert_eq!(parent(1), Some(FiledParent::Way(b)));
    let number = &full.addr.terms.exact(TermKind::HouseNumber, "2")[0];
    let id = full.addr.terms.posting(number.postings[0]).unwrap().ids().next().unwrap();
    assert!(full.address_words(super::Sub::Addr).ranges("mill").iter().any(|r| r.contains(&id)));
    assert_eq!(parent(2), Some(FiledParent::Place(EntityRef::new(EntityKind::Place, town).unwrap())));
    assert_eq!(parent(3), None);
    for i in [4, 5, 6] {
        assert_eq!(parent(i), Some(FiledParent::Place(EntityRef::new(EntityKind::Area, county).unwrap())));
    }
    assert_eq!(open().unwrap().1, dataset::Origin::Current);
    assert!(dataset::read_full(&set, &dir).is_ok());
    let w = EntityRef::new(EntityKind::Place, 0).unwrap();
    assert!(full.addr.numbers(w, "1").is_empty() && full.addr.ways(w).is_empty());
    assert!(full.addr.filing(w).is_none());
    drop(full);
    fs::write(set.join("addr_tags.host"), b"patched").unwrap();
    assert!(open().is_err());
    assert!(dataset::read_full(&set, &dir).is_err());
    let meta = dir.join(crate::constants::META_FILE);
    let mut value: serde_json::Value = serde_json::from_slice(&fs::read(&meta).unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("addr");
    fs::write(meta, value.to_string()).unwrap();
    assert!(super::FullIndex::open(&dir).is_err());
}

#[test]
fn a_number_spanning_restart_blocks_returns_each_target_on_its_way() {
    use crate::constants::NUMBER_BLOCK_ROWS;
    let tmp = TempDir::new("number-blocks");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let main = f.street("Main", &[(0., 0.), (0., 0.01)]);
    let other = f.street("Main", &[(0.001, 0.), (0.001, 0.01)]);
    let n = 2 * NUMBER_BLOCK_ROWS + 2 * crate::constants::ADDRESS_BATCH_ROWS as usize;
    for i in 0..n + 2 {
        let y = if i % 2 == 0 { 0. } else { 0.001 };
        let s = match i {
            0 => "13",
            1 => "2",
            _ => "12",
        };
        f.address(s, y, 0.005, Some("Main"), Some(main));
    }
    f.write(&set);
    street_map(&set, 2);
    blob(&set.join("street_tags.host"), &[&[("highway", "residential")], &[("highway", "residential")]]);
    blob(&set.join("addr_tags.host"), &vec![&[("name", "Numbered building")][..]; n + 2]);
    osm(&set.join("addr_points.osm_ids"), &(1..=(n + 2) as u64).map(|id| (1, id)).collect::<Vec<_>>());
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    let group = EntityRef::new(EntityKind::Street, 0).unwrap();
    let rows = full.addr.numbers(group, "12");
    assert_eq!(rows.len(), n);
    assert_eq!(rows.iter().filter(|r| r.way == other).count(), n / 2);
    assert!(full.addr.numbers(group, "11").is_empty());
    for i in [0, 1, 63, 64, 65, n as u32] {
        let r = full.addr.filing(EntityRef::new(EntityKind::Address, i).unwrap()).unwrap();
        assert_eq!(r.address, Some(i));
        assert_eq!(r.parent, Some(super::streets::FiledParent::Way(if i % 2 == 0 { main } else { other })));
    }
    assert!(fs::metadata(out.join("addr.parents")).unwrap().len() < 5 * n as u64);
    let dict = crate::keys::Keys::new(super::map(&out.join("addr.hnd")).unwrap()).unwrap();
    assert!(dict.get("2") < dict.get("12") && dict.get("12") < dict.get("13"));
    assert_eq!(full.addr.terms.exact(TermKind::HouseNumber, "12")[0].count, 0);
    for workers in [1, 4, 16] {
        let other = tmp.0.join(format!("threads-{workers}"));
        let opts = crate::build::BuildOpts { threads: workers, ..crate::build::BuildOpts::for_index(&other) };
        crate::build::build_full(&geo, &stamps, &set, &other, &opts).unwrap();
        for &file in crate::constants::ADDR_FILES {
            assert_eq!(fs::read(out.join(file)).unwrap(), fs::read(other.join(file)).unwrap(), "{file} at {workers}");
        }
    }
}

#[test]
fn consecutive_rows_filed_to_one_street_store_their_parent_once() {
    use crate::constants::FILING_BLOCK_ROWS;
    let tmp = TempDir::new("repeated-parents");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let main = f.street("Main", &[(0., 0.), (0., 0.01)]);
    let other = f.street("Side", &[(0.002, 0.), (0.002, 0.01)]);
    let n = 3 * FILING_BLOCK_ROWS + 5;
    for i in 0..n {
        // Two rows filed to another street break the run inside the second block.
        let (way, lat) =
            if i == FILING_BLOCK_ROWS + 3 || i == FILING_BLOCK_ROWS + 4 { (other, 0.002) } else { (main, 0.) };
        f.address(&(i + 1).to_string(), lat, 0.005, None, Some(way));
    }
    f.write(&set);
    street_map(&set, 2);
    blob(&set.join("street_tags.host"), &[&[("highway", "residential")], &[("highway", "residential")]]);
    blob(&set.join("addr_tags.host"), &vec![&[("name", "Numbered building")][..]; n]);
    osm(&set.join("addr_points.osm_ids"), &(1..=n as u64).map(|id| (1, id)).collect::<Vec<_>>());
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    for i in 0..n as u32 {
        let r = full.addr.filing(EntityRef::new(EntityKind::Address, i).unwrap()).unwrap();
        assert_eq!(r.address, Some(i));
        let way = if [FILING_BLOCK_ROWS + 3, FILING_BLOCK_ROWS + 4].contains(&(i as usize)) { other } else { main };
        assert_eq!(r.parent, Some(super::streets::FiledParent::Way(way)), "row {i}");
    }
    assert_eq!(full.addr.filing(EntityRef::new(EntityKind::Address, n as u32).unwrap()), None);
    // A row count, a directory row per block and one more, then about a byte a row.
    let blocks = n.div_ceil(FILING_BLOCK_ROWS);
    let table = 4 + (blocks + 1) * 2 * size_of::<u32>();
    let blob = fs::metadata(out.join("addr.parents")).unwrap().len() as usize - table;
    assert!(blob < n + 2 * blocks + 4, "{blob} bytes for {n} rows");
}

#[test]
fn a_one_block_number_list_packs_its_way_ordinals() {
    use crate::constants::NUMBER_BLOCK_ROWS;
    let tmp = TempDir::new("packed-numbers");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let ways: Vec<u32> =
        (0..3).map(|i| f.street("Main", &[(0.001 * i as f32, 0.), (0.001 * i as f32, 0.01)])).collect();
    let n = NUMBER_BLOCK_ROWS - 3;
    for i in 0..n {
        let way = i % ways.len();
        f.address(&(i + 1).to_string(), 0.001 * way as f32, 0.005, Some("Main"), Some(ways[way]));
    }
    f.address("70-72", 0.002, 0.005, Some("Main"), Some(ways[2]));
    f.write(&set);
    street_map(&set, ways.len() as u64);
    blob(&set.join("street_tags.host"), &vec![&[("highway", "residential")][..]; ways.len()]);
    blob(&set.join("addr_tags.host"), &vec![&[][..]; n + 1]);
    osm(&set.join("addr_points.osm_ids"), &(1..=n as u64 + 1).map(|id| (1, id)).collect::<Vec<_>>());
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    let group = EntityRef::new(EntityKind::Street, 0).unwrap();
    assert_eq!(full.addr.ways(group).len(), ways.len());
    for i in [0, 1, 2, 31, n - 1] {
        let rows = full.addr.numbers(group, &(i + 1).to_string());
        assert_eq!(rows.len(), 1, "{}", i + 1);
        assert_eq!(
            (rows[0].way, rows[0].target, rows[0].partial),
            (ways[i % 3], NumberTarget::Address(i as u32), false)
        );
    }
    for (number, partial) in [("70", true), ("70-72", false), ("72", true)] {
        let rows = full.addr.numbers(group, number);
        assert_eq!(rows.len(), 1, "{number}");
        assert_eq!(rows[0].number, "70 72");
        assert_eq!((rows[0].way, rows[0].target, rows[0].partial), (ways[2], NumberTarget::Address(n as u32), partial));
    }
    assert!(full.addr.numbers(group, "71").is_empty() && full.addr.numbers(group, "0").is_empty());
    // A one-byte row count, a width byte, two bits an ordinal, and two bytes a row.
    let rows = n + 3;
    let table = 4 + 2 * size_of::<u32>();
    let blob = fs::metadata(out.join("addr.hn")).unwrap().len() as usize - table;
    assert!(blob <= 2 + rows.div_ceil(4) + 2 * rows + 2, "{blob} bytes for {rows} rows");
}

#[test]
fn neighbouring_way_bounds_round_trip_across_zero_and_keep_unusual_highway_types() {
    let tmp = TempDir::new("street-bounds");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let nodes = [[(-0.003, -0.001), (0.002, 0.004)], [(0.011, 0.002), (0.009, 0.003)]];
    for line in nodes {
        f.street("Track", &line);
    }
    f.write(&set);
    street_map(&set, 2);
    blob(&set.join("street_tags.host"), &[&[("highway", "busway")], &[("highway", "busway")]]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let dir = tmp.0.join("out");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &dir, &dataset::BuildOnDevice::default()).unwrap();
    let ways = full.addr.ways(EntityRef::new(EntityKind::Street, 0).unwrap());
    for (w, n) in ways.iter().zip(nodes) {
        assert_eq!(w.category.typ, "busway");
        assert_eq!(w.bbox.min_lat, f64::from(n[0].0.min(n[1].0)));
        assert_eq!(w.bbox.max_lon, f64::from(n[0].1.max(n[1].1)));
    }
    drop(full);
    std::fs::remove_file(set.join("street_ways.osm_ids")).unwrap();
    let (_, other) = dataset::load_full(&set, || Ok(())).unwrap();
    assert!(dataset::open_full(&geo, &other, &set, &dir, &dataset::BuildOnDevice::default()).is_err());
}

#[test]
fn a_way_without_area_exceptions_spends_no_byte_on_them() {
    let tmp = TempDir::new("plain-ways");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let n = 20;
    for i in 0..n {
        let lat = 1. + 0.001 * i as f32;
        f.street("Main", &[(lat, 1.), (lat, 1.001)]);
    }
    f.write(&set);
    street_map(&set, n as u64);
    blob(&set.join("street_tags.host"), &vec![&[("highway", "residential")][..]; n]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let dir = tmp.0.join("out");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &dir, &dataset::BuildOnDevice::default()).unwrap();
    let ways = full.addr.ways(EntityRef::new(EntityKind::Street, 0).unwrap());
    assert_eq!(ways.len(), n);
    for (i, w) in ways.iter().enumerate() {
        let row = (i as u32, f64::from(1. + 0.001 * i as f32), 1.001f32.into());
        assert_eq!((w.way, w.bbox.min_lat, w.bbox.max_lon), row);
        assert!(w.exceptions.is_empty());
    }
    // The type code; the first way's slot, raw corner and two extents; then a byte for each
    // sibling's slot, three for its corner (a lat step of ~8,400 f32 units, no lon step), and
    // four for its extents.
    let blob = fs::metadata(dir.join("addr.ways")).unwrap().len() as usize - 4 - 2 * size_of::<u32>();
    assert!(blob <= 1 + 13 + 9 * (n - 1), "{blob} bytes for {n} ways");
}

#[test]
fn neighbouring_streets_store_their_first_corner_from_a_shared_base() {
    let tmp = TempDir::new("street-corners");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let n = 64;
    for i in 0..n {
        let lat = 1. + 0.0001 * i as f32;
        f.street(&format!("Road {i}"), &[(lat, 1.), (lat, 1.001)]);
    }
    f.write(&set);
    street_map(&set, n as u64);
    blob(&set.join("street_tags.host"), &vec![&[("highway", "residential")][..]; n]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let dir = tmp.0.join("out");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &dir, &dataset::BuildOnDevice::default()).unwrap();
    let mut seen = Vec::new();
    for g in 0..n as u32 {
        let ways = full.addr.ways(EntityRef::new(EntityKind::Street, g).unwrap());
        assert_eq!(ways.len(), 1);
        let w = &ways[0];
        assert_eq!((w.bbox.min_lat, w.bbox.max_lat), (f64::from(1. + 0.0001 * w.way as f32), w.bbox.min_lat));
        assert_eq!((w.bbox.min_lon, w.bbox.max_lon), (1., 1.001f32.into()));
        seen.push(w.way);
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..n as u32).collect::<Vec<_>>());
    // Each street: its type code, its slot, a corner of four bytes (a lat step under ~54,000 f32
    // units from the base, no lon step), then a lat extent of one byte and a lon extent of three.
    let blob = fs::metadata(dir.join("addr.ways")).unwrap().len() as usize - 4 - (n + 1) * size_of::<u32>();
    assert!(blob <= 10 * n, "{blob} bytes for {n} streets");
}

pub(crate) fn filed_fixture(
    dir: &Path,
    f: Geo,
    roads: &[&[(&str, &str)]],
    addresses: &[&[(&str, &str)]],
) -> super::FullIndex {
    let set = dir.join("data");
    f.write(&set);
    street_map(&set, roads.len() as u64);
    osm(&set.join("addr_points.osm_ids"), &(1..=addresses.len() as u64).map(|id| (1, id)).collect::<Vec<_>>());
    blob(&set.join("street_tags.host"), roads);
    blob(&set.join("addr_tags.host"), addresses);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    dataset::open_full(&geo, &stamps, &set, &dir.join("index"), &dataset::BuildOnDevice::default()).unwrap().0
}

#[test]
fn explicit_street_follows_the_closest_line_across_grid_cells() {
    let tmp = TempDir::new("named-road-distance");
    let mut f = Geo::default();
    let long = f.street("Liberty Park Drive", &[(0., 0.), (0., 0.8)]);
    f.street("Liberty Park Drive", &[(0.002, 0.), (0.002, 0.02)]);
    f.street("Side Street", &[(0.0001, 0.), (0.0001, 0.02)]);
    let a = f.address("1044", 0.0001, 0.01, Some("Liberty Park Drive"), None);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 3], &[&[("name", "FUTO")]]);
    assert_eq!(
        full.addr.filing(EntityRef::new(EntityKind::Address, a).unwrap()).unwrap().parent,
        Some(super::streets::FiledParent::Way(long))
    );
}

#[test]
fn explicit_place_measures_polygons_at_their_interior_and_edges() {
    let tmp = TempDir::new("named-area-distance");
    let mut f = Geo::default();
    let area = f.boundary("Broad Parish", 8, [0., 0., 0.8, 0.8]);
    f.area_rank(area, 16);
    let node = f.place("Broad Parish", 1, 0.03, -0.02);
    for lon in [0.001, -0.002, -0.018] {
        f.address("8", 0.03, lon, None, None);
    }
    let full = filed_fixture(&tmp.0, f, &[], &[&[("addr:place", "Broad Parish")][..]; 3]);
    for (i, expected) in [(0, (EntityKind::Area, area)), (1, (EntityKind::Area, area)), (2, (EntityKind::Place, node))]
    {
        assert_eq!(
            full.addr.filing(EntityRef::new(EntityKind::Address, i).unwrap()).unwrap().parent,
            Some(super::streets::FiledParent::Place(EntityRef::new(expected.0, expected.1).unwrap()))
        );
    }
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = crate::query::exec::CoreSearch::full(&full, &geo, &set).unwrap();
    let req = crate::profile::SearchRequest {
        mode: crate::profile::MatchMode::Nominatim,
        dedupe: false,
        ..crate::profile::SearchRequest::new("Broad Parish 8", crate::profile::Profile::Full)
    };
    let answer = engine.search(&req).unwrap();
    let houses: Vec<_> = answer.results.iter().filter(|r| r.result.housenumber.is_some()).collect();
    assert!(!houses.is_empty());
    for hit in houses {
        assert!(hit.full.display_name.starts_with("8, Broad Parish"), "{}", hit.full.display_name);
        assert_eq!(hit.full.address.get("house_number"), Some("8"));
    }
}

#[test]
fn a_street_address_with_a_place_tag_stays_in_its_way_number_list() {
    let tmp = TempDir::new("street-and-place");
    let mut f = Geo::default();
    f.street("Main Road", &[(0., 0.), (0., 0.01)]);
    f.address("8", 0., 0.005, Some("Main Road"), None);
    f.address("9", 0., 0.005, None, None);
    f.place("Mill Village", 1, 0.001, 0.005);
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")]],
        &[&[("addr:street", "Main Road"), ("addr:place", "Ghost Parish")], &[("addr:place", "Mill Village")]],
    );
    let group = EntityRef::new(EntityKind::Street, 0).unwrap();
    assert_eq!(full.addr.numbers(group, "8")[0].target, NumberTarget::Address(0));
    assert!(full.addr.terms.exact(TermKind::AddressWord, "ghost").is_empty());
    assert!(!full.addr.terms.exact(TermKind::AddressWord, "mill").is_empty());
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = crate::query::exec::CoreSearch::full(&full, &geo, &set).unwrap();
    let hits = engine
        .search(&crate::profile::SearchRequest::new("9 Mill Village", crate::profile::Profile::Full))
        .unwrap()
        .results;
    assert_eq!(hits[0].result.housenumber.as_deref(), Some("9"));
    assert_eq!(hits[0].result.kind, crate::result::ResultKind::House);
}

#[test]
fn house_number_frequency_counts_only_an_uncovered_address() {
    let tmp = TempDir::new("hn-frequency");
    let mut f = Geo::default();
    f.street("Main Road", &[(0., 0.), (0., 0.01)]);
    f.place("Mill Village", 1, 0., 0.);
    for street in [Some("Main Road"), Some("Main Road"), None, Some("Main Road"), None] {
        f.address("12", 0., 0., street, None);
    }
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")]],
        &[
            &[],
            &[("addr:district", "Far Gardens"), ("addr:conscriptionnumber", "12")],
            &[("addr:place", "Mill Village")],
            &[("name", "School")],
            &[("addr:place", "No Such Place")],
        ],
    );
    let t = &full.addr.terms.exact(TermKind::HouseNumber, "12")[0];
    assert_eq!(t.count, 2);
    assert_eq!(full.addr.terms.posting(t.postings[0]).unwrap().ids().count(), 4);
}

#[test]
fn unnamed_road_members_do_not_inherit_a_nearby_named_way() {
    let tmp = TempDir::new("unnamed-road-member");
    let mut f = Geo::default();
    let named = f.street("Near Road", &[(0., 0.), (0., 0.01)]);
    f.street("", &[(0.001, 0.), (0.001, 0.01)]);
    for _ in 0..3 {
        f.address("7", 0.001, 0.005, Some("Near Road"), Some(named));
    }
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")], &[("highway", "residential"), ("_road_members", "1")]],
        &[
            &[("_road_member", "yes"), ("name", "Corner")],
            &[("_road_member", "yes"), ("name", "Other corner")],
            &[("_road_member", "yes"), ("addr:street", "Near Road"), ("name", "Explicit")],
        ],
    );
    for i in [0, 1] {
        assert_eq!(full.addr.filing(EntityRef::new(EntityKind::Address, i).unwrap()).unwrap().parent, None);
    }
    let group = EntityRef::new(EntityKind::Street, 0).unwrap();
    assert_eq!(full.addr.numbers(group, "7").len(), 1);
    assert_eq!(
        full.addr.filing(EntityRef::new(EntityKind::Address, 2).unwrap()).unwrap().parent,
        Some(super::streets::FiledParent::Way(named))
    );
}

#[test]
fn address_coverage_uses_the_filed_roads_areas() {
    let tmp = TempDir::new("parent-area-coverage");
    let mut f = Geo::default();
    f.boundary("West Parish", 8, [-0.1, -0.1, 0.1, 0.]);
    f.boundary("East Parish", 8, [-0.1, 0., 0.1, 0.1]);
    f.street("West Street", &[(0., -0.04), (0., -0.01)]);
    for _ in 0..2 {
        f.address("31", 0., 0.002, Some("West Street"), None);
    }
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")]],
        &[&[("addr:city", "West Parish")], &[("addr:city", "East Parish")]],
    );
    let rows = full.addr.numbers(EntityRef::new(EntityKind::Street, 0).unwrap(), "31");
    assert!(rows.iter().any(|r| r.target == NumberTarget::Address(0)));
    assert!(rows.iter().any(|r| r.target == NumberTarget::Entity(EntityRef::new(EntityKind::Address, 1).unwrap())));
    assert_eq!(full.addr.terms.exact(TermKind::HouseNumber, "31")[0].count, 1);
}

#[test]
fn an_address_in_a_part_its_area_leaves_out_is_covered_by_the_area() {
    // West Parish keeps a part far off; the builder flags the part the street and the house lie in.
    // The part is no entity, but its name still covers the house's addr:city.
    let tmp = TempDir::new("left-out-part-coverage");
    let mut f = Geo::default();
    let parish = f.boundary("West Parish", 8, [0.5, 0.5, 0.7, 0.7]);
    let part = f.boundary_part(parish, [-0.1, -0.1, 0.1, 0.1]);
    f.secondary_part(part, parish);
    f.street("West Street", &[(0., -0.04), (0., -0.01)]);
    f.address("31", 0., -0.02, Some("West Street"), None);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")]], &[&[("addr:city", "West Parish")]]);
    let rows = full.addr.numbers(EntityRef::new(EntityKind::Street, 0).unwrap(), "31");
    let targets: Vec<_> = rows.iter().map(|r| r.target).collect();
    assert!(targets.contains(&NumberTarget::Address(0)), "{targets:?}");
}

#[test]
fn ways_share_name_analysis_across_highways_and_members_but_keep_aliases() {
    let tmp = TempDir::new("street-name-analysis");
    let mut f = Geo::default();
    for name in ["Main", "Main", "Main", "Other"] {
        f.street(name, &[(0., 0.), (0., 0.01)]);
    }
    let full = filed_fixture(
        &tmp.0,
        f,
        &[
            &[("highway", "service"), ("_road_members", "3")],
            &[("highway", "residential"), ("_road_members", "4")],
            &[("highway", "service"), ("name:fr", "Rue Principale")],
            &[("highway", "service")],
        ],
        &[],
    );
    assert!(!full.addr.terms.exact(TermKind::Word, "rue principale").is_empty());
    let meta: serde_json::Value =
        serde_json::from_slice(&fs::read(tmp.0.join("index").join(crate::constants::META_FILE)).unwrap()).unwrap();
    assert_eq!(meta["addr"]["name_analyses"].as_u64(), Some(3));
}

#[test]
fn interpolation_sources_keep_their_individual_parent_ways() {
    use super::streets::{AddrRecords, HouseMatches, InterpolationRow, RangeSource};
    use crate::constants::OSM_INTERPOLATION_FLAG;

    let tmp = TempDir::new("interpolation-parents");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 0.5, 0.5]);
    f.country(us, *b"US");
    let main = f.street("Liberty Park Drive", &[(0.05, 0.02), (0.05, 0.04)]);
    let sibling = f.street("Liberty Park Drive", &[(0.07, 0.02), (0.07, 0.04)]);
    let cross = f.street("Cross Road", &[(0.069, 0.02), (0.069, 0.04)]);
    let parallel = f.street("Parallel Street", &[(0.101, 0.02), (0.101, 0.04)]);
    let crossing = f.street("Crossing Street", &[(0.099, 0.03), (0.105, 0.03)]);
    let distant = f.street("Distant Road", &[(0.2, 0.02), (0.2, 0.04)]);
    f.address("100-102", 0.05, 0.025, Some("Liberty Park Drive"), Some(main));
    let osm_line = f.interpolation("", (100, 109, OSM_INTERPOLATION_FLAG | 3), &[(0.05, 0.02), (0.05, 0.04)]);
    f.interp_postcode(osm_line, "78746");
    let tiger = f.interpolation("Liberty Park Dr", (100, 109, 1), &[(0.069, 0.02), (0.069, 0.04)]);
    let parallel_line = f.interpolation("Absent", (1, 9, 2), &[(0.1013, 0.02), (0.1013, 0.04)]);
    let fallback = f.interpolation("Absent", (7, 7, 0), &[(0.22, 0.02), (0.22, 0.04), (0.24, 0.04)]);
    let osm_unnamed = f.interpolation("", (12, 12, OSM_INTERPOLATION_FLAG | 1), &[(0.0998, 0.02), (0.0998, 0.04)]);
    let far_osm = f.interpolation("", (12, 12, OSM_INTERPOLATION_FLAG | 1), &[(0.219, 0.02), (0.219, 0.04)]);
    let far_tiger = f.interpolation("Absent", (1, 9, 0), &[(0.4, 0.02), (0.4, 0.04)]);
    let tiger_main = f.interpolation("Liberty Park Drive", (100, 109, 0), &[(0.05, 0.02), (0.05, 0.04)]);
    f.write(&set);
    street_map(&set, 6);
    blob(&set.join("street_tags.host"), &[&[("highway", "residential")][..]; 6]);
    osm(&set.join("addr_points.osm_ids"), &[(1, 1)]);
    blob(&set.join("addr_tags.host"), &[&[]]);
    blob(&set.join("interp_tags.host"), &[&[("addr:street", "Liberty Park Dr")], &[], &[], &[], &[], &[], &[], &[]]);
    osm(
        &set.join("interp_ways.osm_ids"),
        &[(2, (1 << 16) | 3), (5, 2), (5, 3), (5, 4), (2, 5 << 16), (2, 6 << 16), (5, 7), (5, 8)],
    );
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    let group_for = |way| {
        (0..5)
            .map(|g| EntityRef::new(EntityKind::Street, g).unwrap())
            .find(|&g| full.addr.ways(g).iter().any(|w| w.way == way))
            .unwrap()
    };
    let row = |interpolation, way, source, start, end, step| InterpolationRow {
        interpolation,
        way,
        source,
        start,
        end,
        step,
    };
    let group = group_for(main);
    assert_eq!(group, group_for(sibling));
    let osm_row = row(osm_line, main, RangeSource::Osm, 100, 109, 3);
    let tiger_main_row = row(tiger_main, main, RangeSource::Tiger, 100, 109, 1);
    let tiger_row = row(tiger, sibling, RangeSource::Tiger, 100, 109, 2);
    assert_eq!(full.addr.interpolations(group), [osm_row, tiger_main_row, tiger_row],);
    let both = full.addr.house_matches(group, "100");
    assert!(matches!(&both[0], (way, HouseMatches::Points(points)) if *way == main && points[0].partial));
    assert_eq!(both[1], (sibling, HouseMatches::Ranges { number: 100, rows: vec![tiger_row] }));
    assert_eq!(
        full.addr.house_matches(group, "106"),
        [
            (main, HouseMatches::Ranges { number: 106, rows: vec![osm_row] }),
            (sibling, HouseMatches::Ranges { number: 106, rows: vec![tiger_row] }),
        ],
    );
    assert_eq!(
        full.addr.house_matches(group, "101"),
        [(main, HouseMatches::Ranges { number: 101, rows: vec![tiger_main_row] })]
    );
    let without_points = full.addr.house_matches_where(group, full.addr.house_number("100", true), |_| false);
    assert!(full.addr.house_matches_where(group, full.addr.house_number("100", false), |_| false).is_empty());
    assert_eq!(
        without_points,
        [
            (main, HouseMatches::Ranges { number: 100, rows: vec![osm_row] }),
            (sibling, HouseMatches::Ranges { number: 100, rows: vec![tiger_row] })
        ]
    );
    assert!(full.addr.house_matches(group, "101a").is_empty());
    assert!(osm_row.position(&geo, 101).is_none());
    let (_, lon) = osm_row.position(&geo, 106).unwrap();
    assert!((lon - (0.02 + 0.02 * 2. / 3.)).abs() < 1e-7);
    let records = AddrRecords::open(&geo, &set, &full.addr).unwrap();
    assert_eq!(records.interpolation_osm(osm_row).unwrap().id, 1);
    assert_eq!(records.interpolation_postcode(osm_row).as_deref(), Some("78746"));
    assert!(records.interpolation_osm(tiger_row).is_none());
    assert!(full.addr.interpolations(group_for(cross)).is_empty());
    assert_eq!(
        full.addr.interpolations(group_for(parallel)),
        [row(parallel_line, parallel, RangeSource::Tiger, 1, 9, 2)]
    );
    assert_eq!(
        full.addr.interpolations(group_for(crossing)),
        [row(osm_unnamed, crossing, RangeSource::Osm, 12, 12, 1)]
    );
    let singleton = row(fallback, distant, RangeSource::Tiger, 7, 7, 1);
    assert_eq!(full.addr.interpolations(group_for(distant)), [singleton]);
    let (lat, lon) = singleton.position(&geo, 7).unwrap();
    assert!((lat - 0.225).abs() < 1e-7 && (lon - 0.035).abs() < 1e-7);
    let all: Vec<_> =
        (0..5).flat_map(|g| full.addr.interpolations(EntityRef::new(EntityKind::Street, g).unwrap())).collect();
    assert!(!all.iter().any(|r| [far_osm, far_tiger].contains(&r.interpolation)));
}

#[test]
fn consecutive_ranges_of_a_street_store_their_ends_as_differences() {
    use super::streets::{InterpolationRow, RangeSource};
    let tmp = TempDir::new("range-differences");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 0.5, 0.5]);
    f.country(us, *b"US");
    let main = f.street("Liberty Park Drive", &[(0.05, 0.02), (0.05, 0.04)]);
    let n = 20;
    let lines: Vec<u32> = (0..n)
        .map(|i| {
            let start = 20_000 + 100 * i;
            f.interpolation("Liberty Park Dr", (start, start + 48, 2), &[(0.0501, 0.02), (0.0501, 0.04)])
        })
        .collect();
    f.write(&set);
    street_map(&set, 1);
    blob(&set.join("street_tags.host"), &[&[("highway", "residential")]]);
    osm(&set.join("addr_points.osm_ids"), &[]);
    blob(&set.join("addr_tags.host"), &[]);
    blob(&set.join("interp_tags.host"), &vec![&[][..]; n as usize]);
    osm(&set.join("interp_ways.osm_ids"), &(1..=u64::from(n)).map(|i| (5, i)).collect::<Vec<_>>());
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    let group = EntityRef::new(EntityKind::Street, 0).unwrap();
    let rows: Vec<_> = lines
        .iter()
        .zip(0..)
        .map(|(&interpolation, i)| {
            let start = 20_000 + 100 * i;
            InterpolationRow { interpolation, way: main, source: RangeSource::Tiger, start, end: start + 48, step: 2 }
        })
        .collect();
    assert_eq!(full.addr.interpolations(group), rows);
    // A group's directory row and the closing one, then seven bytes a range: its way ordinal, a
    // one-byte line difference, a three-byte start, a one-byte length and its type.
    let blob = fs::metadata(out.join("addr.ip")).unwrap().len() as usize - 4 - 2 * 2 * size_of::<u32>();
    assert!(blob <= 7 * n as usize, "{blob} bytes for {n} ranges");
}

#[test]
fn interpolation_fallbacks_respect_rank_and_the_first_parallel_radius() {
    use crate::constants::OSM_INTERPOLATION_FLAG;

    let tmp = TempDir::new("interpolation-fallbacks");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 0.5, 0.5]);
    f.country(us, *b"US");
    f.place("Village", 2, 0.2, 0.03);
    let short = f.street("Short Road", &[(0.1, 0.0201), (0.1, 0.0202)]);
    let long = f.street("Mill St", &[(0.1008, 0.02), (0.1008, 0.04)]);
    let service = f.street("Service Road", &[(0.2, 0.02), (0.2, 0.04)]);
    let residential = f.street("Residential Road", &[(0.2005, 0.02), (0.2005, 0.04)]);
    let tiger = f.interpolation("Mill Street", (1, 10, 0), &[(0.1, 0.02), (0.1, 0.04)]);
    let osm_line = f.interpolation("", (2, 4, OSM_INTERPOLATION_FLAG | 2), &[(0.2, 0.02), (0.2, 0.04)]);
    let place_line = f.interpolation("", (8, 12, OSM_INTERPOLATION_FLAG | 2), &[(0.2, 0.02), (0.2, 0.04)]);
    let named_line = f.interpolation("", (24, 26, OSM_INTERPOLATION_FLAG | 2), &[(0.2005, 0.02), (0.2005, 0.04)]);
    f.write(&set);
    street_map(&set, 4);
    blob(
        &set.join("street_tags.host"),
        &[
            &[("highway", "residential")],
            &[("highway", "residential")],
            &[("highway", "service")],
            &[("highway", "residential")],
        ],
    );
    blob(&set.join("interp_tags.host"), &[&[], &[], &[("addr:place", "Village")], &[("addr:street", "Service Road")]]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let out = tmp.0.join("index");
    let (full, _) = dataset::open_full(&geo, &stamps, &set, &out, &dataset::BuildOnDevice::default()).unwrap();
    let links: Vec<_> = (0..4)
        .flat_map(|i| full.addr.interpolations(EntityRef::new(EntityKind::Street, i).unwrap()))
        .map(|r| (r.interpolation, r.way))
        .collect();
    assert!(links.contains(&(tiger, short)));
    assert!(links.contains(&(osm_line, residential)));
    assert!(links.contains(&(named_line, service)));
    assert!(!links.iter().any(|&(i, w)| i == place_line || w == long));
    drop(full);

    blob(&set.join("interp_tags.host"), &[&[], &[], &[], &[]]);
    assert!(dataset::read_full(&set, &out).is_err());
}

#[test]
fn full_search_returns_numbered_objects_and_sibling_ranges_before_streets() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("address-answers");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(us, *b"US");
    f.place_area("Austin", 1, [0.01, 0.01, 0.08, 0.08]);
    f.place_area("Belton", 1, [0.11, 0.01, 0.18, 0.08]);
    for y in [0.05, 0.15] {
        f.street("Liberty Park Drive", &[(y, 0.02), (y, 0.04)]);
    }
    let building = f.address("1044", 0.05, 0.03, Some("Liberty Park Drive"), None);
    f.address_outline(building, &[(0, 0), (100, 0), (100, 100), (0, 0)]);
    f.address("12-14", 0.05, 0.02, Some("Liberty Park Drive"), None);
    f.interpolation("Liberty Park Dr", (1040, 1048, 0), &[(0.15, 0.02), (0.15, 0.04)]);
    f.postcode_centroid("78746", *b"US", 0.05, 0.03);
    f.place("Birchtown", 3, 0.05, 0.03);
    fs::create_dir_all(tmp.0.join("data")).unwrap();
    blob(&tmp.0.join("data/interp_tags.host"), &[&[]]);
    osm(&tmp.0.join("data/interp_ways.osm_ids"), &[(5, 1)]);
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")][..]; 2],
        &[&[("name", "FUTO"), ("building", "commercial")], &[]],
    );
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req =
        SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("FUTO Liberty Park Drive", Profile::Full) };
    super::streets::WAY_NAME_BUILDS.with(|n| n.set(0));
    let first = engine.search(&req).unwrap();
    let reads = super::streets::WAY_NAME_BUILDS.with(|n| n.get());
    assert!(reads > 0);
    assert_eq!(first.results[0].result.name, "FUTO");
    assert_eq!(engine.search(&req).unwrap().results[0].result.name, "FUTO");
    assert_eq!(super::streets::WAY_NAME_BUILDS.with(|n| n.get()), reads, "rebuilt the indexed parent’s spellings");
    for mode in [MatchMode::Nominatim, MatchMode::Photon] {
        let ask =
            |q: &str| engine.search(&SearchRequest { mode, ..SearchRequest::new(q, Profile::Full) }).unwrap().results;
        crate::query::exec::WAY_ADDRESS_SEEKS.with(|n| n.set(0));
        let _ = ask("Liberty Park Drive, Liberty Park");
        assert_eq!(crate::query::exec::WAY_ADDRESS_SEEKS.with(|n| n.get()), 0);
        let hits = ask("1044 Liberty Park Drive");
        assert_eq!(hits.iter().map(|h| h.result.kind).collect::<Vec<_>>(), [ResultKind::House, ResultKind::Tiger]);
        assert_eq!(hits[0].result.name, "FUTO");
        assert_eq!(hits[0].result.category.typ, "commercial");
        assert!(hits[0].result.bbox.is_some_and(|b| b.min_lat < b.max_lat && b.min_lon < b.max_lon));
        assert!(ask("commercial Austin").is_empty());
        assert_eq!(hits[1].full.address.get("house_number"), Some("1044"));
        assert_eq!(hits[1].full.address.get("road"), Some("Liberty Park Drive"));
        assert!((hits[1].result.point.1 - 0.03).abs() < 1e-6);
        for q in ["FUTO Austin", "FUTO 1044 Austin", "FUTO Liberty Park Drive"] {
            assert_eq!(ask(q)[0].result.name, "FUTO", "{q}");
        }
        assert!(ask("FUTO Liberty Park Drive")[0].result.accuracy < 1.);
        let way = ask("99 Liberty Park Drive");
        assert!(way.iter().all(|h| h.result.kind == ResultKind::Street));
        assert!(way[0].result.accuracy >= 1.);
        assert_eq!(way[0].full.address_type, "residential");
        assert_eq!(way[0].full.address.get("road"), Some("Liberty Park Drive"));
        assert!(way[0].full.address.get("residential").is_none());
        let partial = ask("12 Liberty Park Drive");
        assert_eq!(partial[0].result.kind, ResultKind::House);
        assert!(partial[0].result.accuracy >= 0.6);
        assert!(ask("78746 Birchtown").iter().all(|hit| hit.result.kind != ResultKind::Postcode));
        for q in ["78746", "78746 Austin"] {
            assert_eq!(ask(q)[0].result.kind, ResultKind::Postcode, "{q}");
        }
    }
}

#[test]
fn a_street_in_a_part_its_area_leaves_out_answers_in_that_area() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    // Tasmania keeps its mainland; the builder flags King Island, where one Main Street runs. An
    // address word names the kept part alone: the streets in every part are in it. The other Main
    // Street runs in Victoria.
    let tmp = TempDir::new("street-in-a-left-out-part");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 1., 1.]);
    f.country(australia, *b"AU");
    let tasmania = f.boundary("Tasmania", 4, [0., 0., 0.1, 0.1]);
    let king_island = f.boundary_part(tasmania, [0.4, 0.4, 0.5, 0.5]);
    f.secondary_part(king_island, tasmania);
    f.boundary("Victoria", 4, [0.7, 0.7, 0.8, 0.8]);
    f.street("Main Street", &[(0.45, 0.42), (0.45, 0.44)]);
    f.street("Main Street", &[(0.75, 0.72), (0.75, 0.74)]);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 2], &[]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    for mode in [MatchMode::Nominatim, MatchMode::Photon] {
        for (q, lat) in [("Main Street, Tasmania", 0.45), ("Main Street, Victoria", 0.75)] {
            let hits = engine.search(&SearchRequest { mode, ..SearchRequest::new(q, Profile::Full) }).unwrap().results;
            let top = hits.first().map(|h| (h.result.kind, (h.result.point.0 * 100.).round() / 100.));
            assert_eq!(top, Some((ResultKind::Street, lat)), "{q} {mode:?}");
        }
    }
}

#[test]
fn a_street_in_a_left_out_part_is_in_its_own_boundary_alone() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    // Two relations named Weston share place search's key of a boundary; the second also goes by
    // Bexley, which the first doesn't. The builder flags the first's island, where one Main Street
    // runs; the other runs in the second. The island's streets are in the first relation alone.
    // Both streets read alike, which Nominatim's dedupe would take as one.
    let tmp = TempDir::new("street-in-a-namesake-part");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 1., 1.]);
    f.country(australia, *b"AU");
    let first = f.boundary("Weston", 8, [0., 0., 0.1, 0.1]);
    let island = f.boundary_part(first, [0.4, 0.4, 0.5, 0.5]);
    f.secondary_part(island, first);
    let second = f.namesake(first, [0.7, 0.7, 0.8, 0.8]);
    f.area_tags(second, &[("name", "Weston"), ("alt_name", "Bexley")]);
    f.street("Main Street", &[(0.45, 0.42), (0.45, 0.44)]);
    f.street("Main Street", &[(0.75, 0.72), (0.75, 0.74)]);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 2], &[]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    for mode in [MatchMode::Nominatim, MatchMode::Photon] {
        let streets = |q: &str| {
            let req = SearchRequest { mode, dedupe: false, ..SearchRequest::new(q, Profile::Full) };
            let hits = engine.search(&req).unwrap().results;
            let mut lats: Vec<_> = hits
                .iter()
                .filter(|h| h.result.kind == ResultKind::Street)
                .map(|h| ((h.result.point.0 * 100.).round() / 100.).to_string())
                .collect();
            lats.sort_unstable();
            lats.dedup();
            lats
        };
        assert_eq!(streets("Main Street, Bexley"), ["0.75"], "{mode:?}");
        assert_eq!(streets("Main Street, Weston"), ["0.45", "0.75"], "{mode:?}");
    }
}

#[test]
fn a_house_of_an_addr_place_in_a_left_out_part_is_filed_under_its_boundary() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    // Weststadt keeps a part far off; the builder flags the part the house of addr:place Weststadt
    // lies in, which no entity stands for. The house is filed under the boundary, its kept part,
    // whose line follows the house number.
    let tmp = TempDir::new("filed-in-a-left-out-part");
    let mut f = Geo::default();
    let de = f.boundary("Germany", 2, [0., 0., 1., 1.]);
    f.country(de, *b"DE");
    let weststadt = f.boundary("Weststadt", 10, [0., 0., 0.3, 0.3]);
    f.area_rank(weststadt, 20);
    let part = f.boundary_part(weststadt, [0.6, 0.6, 0.8, 0.8]);
    f.secondary_part(part, weststadt);
    f.address("7", 0.7, 0.7, None, None);
    let full = filed_fixture(&tmp.0, f, &[], &[&[("addr:place", "Weststadt")]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let found = engine
        .search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Weststadt 7", Profile::Full) })
        .unwrap();
    let house = &found.results[0];
    assert_eq!((house.result.kind, house.full.display_name.as_str()), (ResultKind::House, "7, Weststadt, Germany"));
    let keys: Vec<_> = house.full.address.keys().collect();
    assert_eq!(keys, ["house_number", "administrative", "country", "country_code"]);
}

#[test]
fn a_house_of_an_addr_place_in_a_left_out_part_is_filed_under_its_boundary_round_a_finer_area() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    // Weststadt keeps a part far off; the builder flags the part the house of addr:place Weststadt
    // lies in, inside the hamlet area Hof there. Nominatim measures an addr:place to the named
    // place's whole geometry, every part of it (search_name's geometry column), so the house is
    // filed under Weststadt, not under the finest area round it.
    const HAMLET: u8 = 13;
    let tmp = TempDir::new("filed-in-a-left-out-part-round-an-area");
    let mut f = Geo::default();
    let de = f.boundary("Germany", 2, [0., 0., 1., 1.]);
    f.country(de, *b"DE");
    let weststadt = f.boundary("Weststadt", 8, [0., 0., 0.3, 0.3]);
    let part = f.boundary_part(weststadt, [0.6, 0.6, 0.8, 0.8]);
    f.secondary_part(part, weststadt);
    f.place_area("Hof", HAMLET, [0.65, 0.65, 0.75, 0.75]);
    f.address("7", 0.7, 0.7, None, None);
    let full = filed_fixture(&tmp.0, f, &[], &[&[("addr:place", "Weststadt")]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let found = engine
        .search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Weststadt 7", Profile::Full) })
        .unwrap();
    let house = &found.results[0];
    assert_eq!((house.result.kind, house.full.display_name.as_str()), (ResultKind::House, "7, Weststadt, Germany"));
}

/// The houses a full index finds for "Main Street 7, Bexley" and for "Main Street 7, Weston":
/// Weston, which also goes by Bexley, keeps `kept` and the builder flags its part `part`; the house
/// at `at`, on a street just south of it, gives addr:city Bexley. Australia spans 4 degrees each
/// way from (0, 0), room for parts of a quarter square degree a box ten times their area apart.
fn houses_of_a_bexley_address(name: &str, kept: [f32; 4], part: [f32; 4], (lat, lon): (f32, f32)) -> [usize; 2] {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new(name);
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 4., 4.]);
    f.country(australia, *b"AU");
    let weston = f.boundary("Weston", 8, kept);
    f.area_tags(weston, &[("name", "Weston"), ("alt_name", "Bexley")]);
    // The fixture lists each polygon in the cells of its records: one at the centre of the part
    // Weston keeps, its label, puts Weston in Australia.
    const ISOLATED_DWELLING_NODE: u8 = 8;
    f.place("Corner", ISOLATED_DWELLING_NODE, (kept[0] + kept[2]) / 2., (kept[1] + kept[3]) / 2.);
    let island = f.boundary_part(weston, part);
    f.secondary_part(island, weston);
    f.street("Main Street", &[(lat - 0.0001, lon - 0.01), (lat - 0.0001, lon + 0.01)]);
    f.address("7", lat, lon, Some("Main Street"), None);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")]], &[&[("addr:city", "Bexley")]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    ["Main Street 7, Bexley", "Main Street 7, Weston"].map(|q| {
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, Profile::Full) };
        engine.search(&req).unwrap().results.iter().filter(|h| h.result.kind == ResultKind::House).count()
    })
}

#[test]
fn an_addr_city_near_a_left_out_part_takes_every_name_of_its_boundary() {
    // The house is just off Weston's island, far from the part it keeps. Nominatim resolves an
    // address tag against an area's whole geometry, every part of its object (location_area_large),
    // so the house takes all of Weston's address words, and Weston finds it.
    let found = houses_of_a_bexley_address(
        "addr-city-near-a-left-out-part",
        [0., 0., 0.1, 0.1],
        [0.6, 0.6, 0.7, 0.7],
        (0.7201, 0.72),
    );
    assert_eq!(found, [1, 1]);
}

#[test]
fn an_addr_city_between_the_parts_of_a_sparse_boundary_takes_every_name_of_it() {
    // Weston's parts fill no more than a tenth of the box round them and cover less than a quarter
    // square degree, so Nominatim keeps it whole among its address areas (split_geometry): a house
    // in that box within the tag's extent of it, far from either part, still takes its words.
    let found = houses_of_a_bexley_address(
        "addr-city-between-sparse-parts",
        [0., 0., 0.1, 0.1],
        [0.6, 0.6, 0.7, 0.7],
        (0.35, 0.35),
    );
    assert_eq!(found, [1, 1]);
}

#[test]
fn an_addr_city_between_the_parts_of_a_large_sparse_boundary_keeps_its_own_words() {
    // Weston's parts fill no more than a tenth of the box round them but cover a quarter square
    // degree or more, so Nominatim's address areas hold it as the pieces it is cut into quarter by
    // quarter of that box (quad_split_geometry), each round the parts in its quarter: a house
    // between the parts, beyond the tag's extent of each, misses Weston and keeps the tag's words.
    let found = houses_of_a_bexley_address(
        "addr-city-between-large-sparse-parts",
        [0., 0., 0.6, 0.6],
        [2.9, 2.9, 3., 3.],
        (1.5, 1.5),
    );
    assert_eq!(found, [1, 0]);
}

#[test]
fn an_addr_city_between_the_parts_of_a_dense_boundary_keeps_its_own_words() {
    // Weston's parts fill more than a tenth of the box round them, which Nominatim splits into its
    // parts (split_geometry): a house in that box, beyond the tag's extent of each part, misses
    // Weston and keeps the tag's own words.
    let found = houses_of_a_bexley_address(
        "addr-city-between-dense-parts",
        [0., 0., 0.5, 0.5],
        [0.6, 0.6, 1., 1.],
        (0.1, 0.85),
    );
    assert_eq!(found, [1, 0]);
}

#[test]
fn an_addr_city_near_a_left_out_part_of_a_dense_boundary_takes_every_name_of_it() {
    // Weston's parts fill more than a tenth of the box round them, so Nominatim's address areas
    // hold each part as its own piece (split_geometry): a house within the tag's extent of the
    // part the builder flags, far from the part it keeps, finds Weston by that part's piece.
    let found = houses_of_a_bexley_address(
        "addr-city-near-a-dense-left-out-part",
        [0., 0., 0.5, 0.5],
        [0.6, 0.6, 1., 1.],
        (1.05, 1.05),
    );
    assert_eq!(found, [1, 1]);
}

#[test]
fn a_postcode_in_a_left_out_part_is_under_its_boundary() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    // Weston keeps a part far off; the builder flags the part postcode 2611 lies in. Nominatim's
    // parent of a postcode is the finest area round it, every part of an area's object counting
    // (getNearFeatures on location_area_large), so "2611 Weston" finds the code.
    let tmp = TempDir::new("postcode-in-a-left-out-part");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 1., 1.]);
    f.country(australia, *b"AU");
    let weston = f.boundary("Weston", 8, [0., 0., 0.1, 0.1]);
    let island = f.boundary_part(weston, [0.6, 0.6, 0.7, 0.7]);
    f.secondary_part(island, weston);
    f.postcode_centroid("2611", *b"AU", 0.65, 0.65);
    let full = filed_fixture(&tmp.0, f, &[], &[]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("2611 Weston", Profile::Full) };
    let codes: Vec<_> = engine
        .search(&req)
        .unwrap()
        .results
        .iter()
        .filter(|h| h.result.kind == ResultKind::Postcode)
        .map(|h| h.result.name.to_string())
        .collect();
    assert_eq!(codes, ["2611"]);
}

#[test]
fn a_house_shows_an_addr_place_that_names_no_place_it_was_filed_under() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("unlisted-place");
    let mut f = Geo::default();
    let de = f.boundary("Germany", 2, [0., 0., 1., 1.]);
    f.country(de, *b"DE");
    let mitte = f.boundary("Mitte", 10, [0., 0., 1., 1.]);
    f.area_rank(mitte, 20);
    f.address("089", 0.5, 0.5, None, None);
    f.address("7", 0.6, 0.6, None, None);
    f.address("5", 0.4, 0.4, None, None);
    let places: [&[(&str, &str)]; 3] =
        [&[("addr:place", "Stadtbahnbogen")], &[("addr:place", "Mitte")], &[("addr:substreet", "Bow Terrace")]];
    let full = filed_fixture(&tmp.0, f, &[], &places);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str| {
        engine.search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, Profile::Full) }).unwrap()
    };
    let unlisted = &ask("Stadtbahnbogen 089").results[0];
    assert_eq!(unlisted.result.kind, ResultKind::House);
    assert_eq!(unlisted.full.display_name, "089, Stadtbahnbogen, Mitte, Germany");
    assert_eq!(
        unlisted.full.address.keys().collect::<Vec<_>>(),
        ["house_number", "locality", "suburb", "country", "country_code"]
    );
    // An addr:place that names the place the house was filed under is that place's line alone,
    // listed after the house number and keyed by its kind there: an administrative boundary's
    // key is "administrative" (classtypes.py get_label_tag at rank 28).
    let listed = &ask("Mitte 7").results[0];
    assert_eq!((listed.result.kind, listed.full.display_name.as_str()), (ResultKind::House, "7, Mitte, Germany"));
    assert_eq!(
        listed.full.address.keys().collect::<Vec<_>>(),
        ["house_number", "administrative", "country", "country_code"]
    );
    // addr:substreet is Nominatim's other key of the place (presets.lua ADDRESS_TAGS.houses).
    let substreet = &ask("Bow Terrace 5").results[0];
    assert_eq!(
        (substreet.result.kind, substreet.full.display_name.as_str()),
        (ResultKind::House, "5, Bow Terrace, Mitte, Germany")
    );
}

#[test]
fn a_house_shows_its_addr_parentstreet_as_a_road_after_its_own_street() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("parent-street");
    let mut f = Geo::default();
    let de = f.boundary("Germany", 2, [0., 0., 1., 1.]);
    f.country(de, *b"DE");
    let mitte = f.boundary("Mitte", 10, [0., 0., 1., 1.]);
    f.area_rank(mitte, 20);
    f.street("Short Road", &[(0.6, 0.59), (0.6, 0.61)]);
    f.address("5", 0.5, 0.5, None, None);
    f.address("8", 0.6001, 0.6, Some("Short Road"), None);
    f.address("6", 0.4, 0.4, None, None);
    let tags: [&[(&str, &str)]; 3] = [
        &[("addr:place", "Bow Terrace"), ("addr:parentstreet", "Garden Way")],
        &[("addr:street", "Short Road"), ("addr:parentstreet", "Garden Way")],
        &[("addr:place", "Mitte"), ("addr:parentstreet", "Garden Way")],
    ];
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")]], &tags);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str| {
        engine.search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, Profile::Full) }).unwrap()
    };
    // A terrace: the place, then the parent street (uk.feature).
    let terrace = &ask("Bow Terrace 5").results[0];
    assert_eq!(terrace.result.kind, ResultKind::House);
    assert_eq!(terrace.full.display_name, "5, Bow Terrace, Garden Way, Mitte, Germany");
    assert_eq!(
        terrace.full.address.keys().collect::<Vec<_>>(),
        ["house_number", "locality", "road", "suburb", "country", "country_code"]
    );
    assert_eq!(terrace.full.address.get("road"), Some("Garden Way"));
    // A dependent street: its own street keeps the road key.
    let dependent = &ask("Short Road 8").results[0];
    assert_eq!(dependent.result.kind, ResultKind::House);
    assert_eq!(dependent.full.display_name, "8, Short Road, Garden Way, Mitte, Germany");
    assert_eq!(dependent.full.address.get("road"), Some("Short Road"));
    // A place it was filed under by its addr:place comes before the parent street.
    let filed = &ask("Mitte 6").results[0];
    assert_eq!(filed.result.kind, ResultKind::House);
    assert_eq!(filed.full.display_name, "6, Mitte, Garden Way, Germany");
}

#[test]
fn full_answers_show_their_lines_in_nominatims_order() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("display-lines");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(us, *b"US");
    let texas = f.boundary("Texas", 4, [0., 0., 1., 1.]);
    f.area_tags(texas, &[("name", "Texas"), ("ISO3166-2", "US-TX")]);
    f.place_area("Austin", 1, [0.01, 0.01, 0.08, 0.08]);
    f.place_area("Belton", 1, [0.11, 0.01, 0.18, 0.08]);
    for y in [0.05, 0.15] {
        f.street("Liberty Park Drive", &[(y, 0.02), (y, 0.04)]);
    }
    f.address("1044", 0.05, 0.03, Some("Liberty Park Drive"), None);
    f.interpolation("Liberty Park Dr", (1040, 1048, 0), &[(0.15, 0.02), (0.15, 0.04)]);
    f.postcode_centroid("78746", *b"US", 0.05, 0.03);
    fs::create_dir_all(tmp.0.join("data")).unwrap();
    blob(&tmp.0.join("data/interp_tags.host"), &[&[]]);
    osm(&tmp.0.join("data/interp_ways.osm_ids"), &[(5, 1)]);
    let full = filed_fixture(
        &tmp.0,
        f,
        &[&[("highway", "residential")][..]; 2],
        &[&[("name", "FUTO"), ("building", "commercial")]],
    );
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str| {
        engine.search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, Profile::Full) }).unwrap()
    };
    let hits = ask("1044 Liberty Park Drive").results;
    assert_eq!(hits.iter().map(|h| h.result.kind).collect::<Vec<_>>(), [ResultKind::House, ResultKind::Tiger]);
    assert_eq!(hits[0].full.display_name, "FUTO, 1044, Liberty Park Drive, Austin, Texas, 78746, United States");
    assert_eq!(
        hits[0].full.address.keys().collect::<Vec<_>>(),
        ["building", "house_number", "road", "city", "state", "ISO3166-2-lvl4", "postcode", "country", "country_code"]
    );
    assert!(
        hits[1].full.display_name.starts_with("1044, Liberty Park Drive, Belton, Texas, "),
        "{}",
        hits[1].full.display_name
    );
    let postcode = ask("78746").results;
    assert_eq!(postcode[0].result.kind, ResultKind::Postcode);
    assert_eq!(postcode[0].full.display_name, "78746, Austin, Texas, United States");
    assert_eq!(postcode[0].full.address.keys().next(), Some("postcode"));
    let req =
        SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("1044 Liberty Park Drive", Profile::Full) };
    let answer = engine.search(&req).unwrap();
    let text = crate::query::output::debug_text(&req, &answer, 1.5);
    let read = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    assert_eq!(read(&text), read(&crate::query::output::debug_line(&req, &answer, 1.5).to_string()));
    assert!(text.starts_with(r#"{"q":"1044 Liberty Park Drive","results":[{"place_id":"#), "{text}");
    assert!(
        text.contains(concat!(
            r#""address":{"building":"FUTO","house_number":"1044","road":"Liberty Park Drive","city":"Austin","#,
            r#""state":"Texas","ISO3166-2-lvl4":"US-TX","postcode":"78746","country":"United States","#,
            r#""country_code":"us"}"#
        )),
        "{text}"
    );
}

#[test]
fn coordinates_alone_answer_the_house_street_or_poi_the_reverse_lookup_finds() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("coordinate-objects");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(us, *b"US");
    f.place_area("Austin", 1, [0.01, 0.01, 0.08, 0.08]);
    f.place_area("Belton", 1, [0.11, 0.01, 0.18, 0.08]);
    for y in [0.05, 0.15] {
        f.street("Liberty Park Drive", &[(y, 0.02), (y, 0.04)]);
    }
    let mill = f.street("Mill Road", &[(0.07, 0.05), (0.07, 0.07)]);
    f.street("Oak Lane", &[(0.12, 0.05), (0.12, 0.06)]);
    f.street("Oak Lane", &[(0.12, 0.06), (0.12, 0.07)]);
    let building = f.address("1044", 0.05, 0.03, Some("Liberty Park Drive"), None);
    f.address_outline(building, &[(0, 0), (100, 0), (100, 100), (0, 0)]);
    f.interpolation("Liberty Park Dr", (1040, 1048, 0), &[(0.15, 0.02), (0.15, 0.04)]);
    f.interpolation("Oak Lane", (100, 198, 0), &[(0.12, 0.052), (0.12, 0.0598)]);
    let cafe = f.poi("Cafe", 0.0702, 0.06, 0);
    f.poi_parent_street(cafe, "Mill Road");
    fs::create_dir_all(tmp.0.join("data")).unwrap();
    blob(&tmp.0.join("data/interp_tags.host"), &[&[], &[]]);
    osm(&tmp.0.join("data/interp_ways.osm_ids"), &[(5, 1), (5, 2)]);
    string_blob(&tmp.0.join("data/poi_addr.host"), &[""]);
    osm(&tmp.0.join("data/poi_rows.osm_ids"), &[(1, 9)]);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 5], &[&[("name", "FUTO")]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str| {
        let answer =
            engine.search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, Profile::Full) }).unwrap();
        assert!(answer.plan.reverse, "{q}");
        answer.results
    };
    let records = super::streets::AddrRecords::open(&geo, &set, &full.addr).unwrap();
    let house = ask("0.05, 0.03");
    assert_eq!((house.len(), house[0].result.kind, house[0].result.name.as_ref()), (1, ResultKind::House, "FUTO"));
    assert_eq!(house[0].full.address.get("house_number"), Some("1044"));
    assert_eq!(house[0].full.address.get("road"), Some("Liberty Park Drive"));
    // A coordinate answer carries the object's own importance, not its distance from the point.
    assert_eq!(house[0].result.importance, records.address(building).unwrap().importance);
    let poi = ask("0.0702, 0.06");
    assert_eq!((poi[0].result.kind, poi[0].result.name.as_ref()), (ResultKind::Poi, "Cafe"));
    assert!(poi[0].result.importance > 0.);
    let street = ask("0.0703, 0.052");
    assert_eq!((street[0].result.kind, street[0].result.name.as_ref()), (ResultKind::Street, "Mill Road"));
    assert_eq!(street[0].result.importance, records.way(mill).unwrap().importance);
    // A line answers with its point nearest the query (reverse.py:45-46), not its middle.
    let (lat, lon) = street[0].result.point;
    assert!((lat - 0.07).abs() < 1e-6 && (lon - 0.052).abs() < 1e-6, "{lat}, {lon}");
    let tiger = ask("0.1501, 0.03");
    assert_eq!(tiger[0].result.kind, ResultKind::Tiger);
    assert!(tiger[0].result.importance > 0.);
    let number: u32 = tiger[0].result.housenumber.as_deref().unwrap().parse().unwrap();
    assert!((1040..=1048).contains(&number));
    assert_eq!(tiger[0].full.address.get("road"), Some("Liberty Park Drive"));
    // The range is the first Oak Lane way's: the second way, nearest the point, is the answer.
    let unnumbered = ask("0.1201, 0.0603");
    assert_eq!((unnumbered[0].result.kind, unnumbered[0].result.target.way()), (ResultKind::Street, Some(4)));
    let (lat, lon) = unnumbered[0].result.point;
    assert!((lat - 0.12).abs() < 1e-6 && (lon - 0.0603).abs() < 1e-6, "{lat}, {lon}");
    let area = ask("0.6, 0.6");
    assert_eq!((area[0].result.kind, area[0].result.name.as_ref()), (ResultKind::Area, "United States"));
    assert!(ask("5.0, 5.0").is_empty());
}

/// Dutch houses on two Markt streets, a German Markt street and a house on an unnamed way: the
/// first coordinate answer at `point` (its kind, way and address), and the Grave Markt way.
fn coordinate_house(point: &str) -> ((crate::result::ResultKind, Option<u32>, crate::query::output::Address), u32) {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
    };
    let tmp = TempDir::new("coordinate-houses");
    let mut f = Geo::default();
    let nl = f.boundary("Nederland", 2, [0., 0., 1., 1.]);
    f.country(nl, *b"NL");
    let de = f.boundary("Deutschland", 2, [0., 2., 1., 3.]);
    f.country(de, *b"DE");
    f.place_area("Grave", 1, [0.01, 0.01, 0.08, 0.08]);
    f.place_area("Kunrade", 1, [0.11, 0.01, 0.18, 0.08]);
    f.place_area("Zossen", 1, [0.01, 2.01, 0.08, 2.08]);
    // Markt varies to "mkt" in Dutch and in German alike, each its own posting: the German one,
    // the rarest of the Dutch ways' words, holds only the German street.
    let grave = f.street("Markt", &[(0.05, 0.02), (0.05, 0.04)]);
    f.street("Markt", &[(0.15, 0.02), (0.15, 0.04)]);
    f.street("Markt", &[(0.05, 2.02), (0.05, 2.04)]);
    let lane = f.street("", &[(0.12, 0.02), (0.12, 0.04)]);
    let market = f.address("1", 0.0502, 0.03, None, Some(grave));
    f.addr_postcode(market, "5361 GH");
    let bare = f.address("15", 0.1202, 0.03, Some("Mergelweg"), Some(lane));
    f.addr_postcode(bare, "6367 TP");
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "pedestrian")][..]; 4], &[&[], &[]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(point, Profile::Full) };
    let answer = engine.search(&req).unwrap();
    assert!(answer.plan.reverse);
    let first = &answer.results[0];
    ((first.result.kind, first.result.target.way(), first.full.address.clone()), grave)
}

#[test]
fn coordinates_find_a_house_street_past_a_rarer_spelling_of_another_street() {
    let ((kind, way, address), grave) = coordinate_house("0.0502, 0.03");
    assert_eq!((kind, way), (crate::result::ResultKind::House, Some(grave)));
    assert_eq!(address.get("house_number"), Some("1"));
    assert_eq!(address.get("road"), Some("Markt"));
    assert_eq!(address.get("postcode"), Some("5361 GH"));
}

#[test]
fn coordinates_show_a_house_off_any_street_with_its_own_street_and_postcode() {
    let ((kind, way, address), _) = coordinate_house("0.1202, 0.03");
    assert_eq!((kind, way), (crate::result::ResultKind::House, None));
    assert_eq!(address.get("house_number"), Some("15"));
    assert_eq!(address.get("road"), Some("Mergelweg"));
    assert_eq!(address.get("postcode"), Some("6367 TP"));
}

#[test]
fn a_postcode_completes_its_parent_outside_the_global_spelling_limit() {
    use crate::{
        constants::PREFIX_TERMS_MAX,
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("postcode-parent-prefix");
    let mut f = Geo::default();
    let country = f.boundary("Nederland", 2, [0., 0., 1., 1.]);
    f.country(country, *b"NL");
    f.place_area("Emmeloord", 1, [0.01, 0.01, 0.08, 0.08]);
    for i in 0..=PREFIX_TERMS_MAX {
        f.place(&format!("Emmaa{i:03}"), 1, 0.8, 0.8);
    }
    f.postcode_centroid("8302 TH", *b"NL", 0.05, 0.03);
    let full = filed_fixture(&tmp.0, f, &[], &[]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask =
        |q| engine.search(&SearchRequest { mode: MatchMode::Photon, ..SearchRequest::new(q, Profile::Full) }).unwrap();
    let answer = ask("8302 TH Emm");
    assert!(answer
        .results
        .first()
        .is_some_and(|r| r.result.kind == ResultKind::Postcode && r.result.name == "8302 TH"));
    assert!(ask("8302 TH Emmaa").results.iter().all(|r| r.result.kind != ResultKind::Postcode));
}

#[test]
fn a_short_last_word_another_word_drives_reads_further_into_its_prefix_range() {
    use crate::{
        constants::PREFIX_SCAN_KEYS,
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("short-last-word");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let country = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(country, *b"US");
    f.place_area("Houston", 1, [0.01, 0.01, 0.08, 0.08]);
    // Houston is a name once and the address of three streets: the range keeps the completions
    // most frequent as a name or as an address word.
    for name in ["Lambright Road", "Elm Street", "Oak Street"] {
        f.street(name, &[(0.05, 0.04), (0.05, 0.06)]);
    }
    for i in 0..=PREFIX_SCAN_KEYS {
        f.place(&format!("Housa{i:04}"), 1, 0.8, 0.8);
    }
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 3], &[]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str| {
        let req = SearchRequest { mode: MatchMode::Photon, ..SearchRequest::new(q, Profile::Full) };
        engine.search(&req).unwrap().results
    };
    for q in ["Lambright Road, Hous", "Lambright Road Hou", "Lambright Road, Ho"] {
        let hits = ask(q);
        assert_eq!(
            hits.first().map(|h| (h.result.kind, h.result.name.as_ref())),
            Some((ResultKind::Street, "Lambright Road")),
            "{q}"
        );
    }
    // A prefix alone, and a last word of one character, keep the bounded scan.
    assert!(ask("Hous").iter().all(|h| h.result.name != "Houston"));
    assert!(ask("Lambright Road, H").first().is_none_or(|h| h.result.name != "Lambright Road"));
}

#[test]
fn each_way_of_a_street_takes_the_place_nodes_round_its_own_line() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
    };
    let tmp = TempDir::new("way-address-lines");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let country = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(country, *b"US");
    f.place_area("Lockhart", 1, [0.01, 0.01, 0.08, 0.08]);
    f.street("Windsor Boulevard", &[(0.05, 0.02), (0.05, 0.03)]);
    f.street("Windsor Boulevard", &[(0.05, 0.03), (0.05, 0.06)]);
    // Its fuzzy area reaches the second way's end, not the middle of either.
    f.place("The Stanton", 5, 0.054, 0.058);
    let full = filed_fixture(&tmp.0, f, &[&[("highway", "residential")][..]; 2], &[]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest {
        mode: MatchMode::Nominatim,
        ..SearchRequest::new("Windsor Boulevard, Lockhart", Profile::Full)
    };
    let mut names: Vec<_> = engine
        .search(&req)
        .unwrap()
        .results
        .iter()
        .map(|h| (h.result.target.way(), h.full.display_name.clone()))
        .collect();
    names.sort();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(
        !names[0].1.contains("The Stanton") && names[1].1.contains("Windsor Boulevard, The Stanton, Lockhart"),
        "{names:?}"
    );
}

#[test]
fn a_zip_shaped_house_number_resolves_on_its_street_after_a_postcode_mismatch() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("zip-shaped-number");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let country = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(country, *b"US");
    f.street("Tanner Road", &[(0.05, 0.04), (0.05, 0.06)]);
    for i in 0..3 {
        f.street(&format!("Woodland {i} Road"), &[(0.15, 0.14), (0.15, 0.16)]);
    }
    f.address("10336", 0.05, 0.05, Some("Tanner Road"), None);
    fs::create_dir_all(&set).unwrap();
    string_blob(&set.join("numeric_refs.host"), &["10336", "SGZH2-10336", "14399:1", "14399:2"]);
    let mut roads: [&[(&str, &str)]; 4] = [&[("highway", "residential")]; 4];
    roads[1] = &[("highway", "residential"), ("ref", "14399")];
    let full = filed_fixture(&tmp.0, f, &roads, &[&[]]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("10336 Tanner Road", Profile::Full) };
    let result = engine.search(&req).unwrap();
    use crate::index::terms::{TermKind, TermSource};
    assert_eq!(full.exact(TermKind::Partial, "10336")[0].count, 2);
    assert_eq!(full.exact(TermKind::Word, "10336")[0].count, 1);
    assert_eq!(full.exact(TermKind::Partial, "14399")[0].count, 3);
    assert_eq!(result.results[0].result.kind, ResultKind::House);
    assert_eq!(result.results[0].result.housenumber.as_deref(), Some("10336"));
    let us = SearchRequest { countries: [*b"us"].into(), ..req };
    assert_eq!(engine.search(&us).unwrap().results[0].result.kind, ResultKind::House);
}

#[test]
fn the_way_cap_counts_individual_eligible_parents_in_importance_order() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest, Viewbox},
        query::exec::CoreSearch,
        result::ResultKind,
    };
    let tmp = TempDir::new("way-cap");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let n = crate::constants::ADDRESS_CANDIDATES + 1;
    for i in 0..n {
        let lat = if i + 1 == n { 0.5 } else { 0. };
        f.street("Main Road", &[(lat, 0.), (lat, 0.01)]);
    }
    f.address("99", 0.5, 0.005, Some("Main Road"), None);
    let full = filed_fixture(&tmp.0, f, &vec![&[("highway", "residential")][..]; n], &[&[]]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("99 Main Road", Profile::Full) };
    let bounded = SearchRequest {
        viewbox: Some(Viewbox::Bounded(super::entities::BBox { min_lat: 0.4, max_lat: 0.6, min_lon: 0., max_lon: 1. })),
        ..req.clone()
    };
    let first = CoreSearch::full(&full, &geo, &set).unwrap();
    super::streets::WAY_READS.with(|n| n.set(0));
    assert_eq!(first.search(&req).unwrap().results[0].result.kind, ResultKind::Street);
    let reads = super::streets::WAY_READS.with(|n| n.get());
    assert!(reads <= req.fetch_limit(), "{reads} way geometries");
    assert_eq!(first.search(&bounded).unwrap().results[0].result.kind, ResultKind::House);
    let mut raster = vec![0; n];
    raster[n - 1] = 50000;
    fs::write(set.join("street_raster.host"), query_server::side_blocks::encode(&raster)).unwrap();
    let ranked = CoreSearch::full(&full, &geo, &set).unwrap();
    assert_eq!(ranked.search(&req).unwrap().results[0].result.kind, ResultKind::House);
    let mut wiki = vec![0; n];
    wiki[0] = 200_000_000;
    wiki[n - 1] = crate::constants::IMPORTANCE_WIKI_ZERO;
    fs::write(set.join("street_imp.host"), query_server::side_blocks::encode(&wiki)).unwrap();
    fs::write(set.join("addr_imp.host"), query_server::side_blocks::encode(&[123456])).unwrap();
    let ranked = CoreSearch::full(&full, &geo, &set).unwrap();
    assert_eq!(ranked.search(&req).unwrap().results[0].result.kind, ResultKind::Street);
    let rows = crate::index::streets::AddrRecords::open(&geo, &set, &full.addr).unwrap();
    assert_eq!(rows.way_importance(n as u32 - 1, 26), 0.);
    assert_eq!(rows.address(0).unwrap().importance, 123456. * crate::constants::IMP_UNIT);
    let (_, stamps) = dataset::load_full(&set, || Ok(())).unwrap();
    let (fresh, _) = dataset::open_full(&geo, &stamps, &set, &tmp.0.join("ranked-index"), &Default::default()).unwrap();
    let head = fresh.addr.ranked_ways("main").expect("common street word");
    assert_eq!(head.len(), crate::constants::ADDRESS_CANDIDATES);
    assert_eq!(head[0].way, 0);
    assert!(head.iter().all(|r| r.way != n as u32 - 1));
    // Two common words, "main" and "road", each head holding sibling ways of one street.
    let bytes = fs::metadata(tmp.0.join("ranked-index").join(crate::constants::STREET_HEADS)).unwrap().len();
    assert!(bytes < 2 * 4 * crate::constants::ADDRESS_CANDIDATES as u64, "{bytes} bytes of street heads");
    assert_eq!(
        CoreSearch::full(&fresh, &geo, &set).unwrap().search(&req).unwrap().results[0].result.kind,
        ResultKind::Street
    );
}

#[test]
fn ranked_way_rows_round_trip_across_entities_groups_and_importance_drops() {
    use super::streets::{head_rows, put_head_row, RankedWay};
    let rows: Vec<_> = [(0, 7, 3, 100), (0, 7, 9, 90), (0, 7, 4, 100), (5, 2, 1_000_000, 0), (6, 9, 0, u32::MAX)]
        .into_iter()
        .map(|(id, group, way, importance)| RankedWay {
            id,
            group: EntityRef::new(EntityKind::Street, group).unwrap(),
            way,
            importance,
        })
        .collect();
    let mut bytes = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        put_head_row(&mut bytes, i.checked_sub(1).map(|p| &rows[p]), row);
    }
    let fields = |r: &RankedWay| (r.id, r.group, r.way, r.importance);
    let read = head_rows(&bytes).unwrap();
    assert_eq!(read.iter().map(fields).collect::<Vec<_>>(), rows.iter().map(fields).collect::<Vec<_>>());
    assert!(head_rows(&bytes[..bytes.len() - 1]).is_none());
    // A difference past either end of a u32 reads as damage.
    let far = [0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01];
    for wide in [[&[0, 0, 1, 0, 0][..], &far, &[0]].concat(), vec![0, 0, 0, 3]] {
        assert!(head_rows(&wide).is_none(), "{wide:?}");
    }
}

#[test]
fn confirmed_point_parents_bound_the_outer_number_walk() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
    };
    let tmp = TempDir::new("number-walk");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let n = 32;
    let mut tags = Vec::new();
    for i in 0..n {
        let lat = i as f32 / 10.;
        f.street("Mill Road", &[(lat, 0.), (lat, 0.001)]);
        f.address("12", lat, 0.0005, Some("Mill Road"), None);
        // The postcode is part of the street group key.
        f.way_postcode(i as u32, &format!("10{i:03}"));
        tags.push(&[("highway", "residential")][..]);
    }
    let full = filed_fixture(&tmp.0, f, &tags, &vec![&[][..]; n]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let req =
        SearchRequest { mode: MatchMode::Nominatim, limit: 1, ..SearchRequest::new("12 Mill Road", Profile::Full) };
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    super::streets::NUMBER_LOOKUPS.with(|n| n.set(0));
    super::streets::NUMBER_KEY_LOOKUPS.with(|n| n.set(0));
    crate::query::exec::HOUSE_PARENT_SCORES.with(|n| n.set(0));
    let answer = engine.search(&req).unwrap();
    assert_eq!(answer.results[0].result.housenumber.as_deref(), Some("12"));
    assert_eq!(super::streets::NUMBER_LOOKUPS.with(|n| n.get()), req.fetch_limit());
    assert_eq!(super::streets::NUMBER_KEY_LOOKUPS.with(|n| n.get()), 1);
    assert_eq!(crate::query::exec::HOUSE_PARENT_SCORES.with(|n| n.get()), req.fetch_limit());
    let photon = SearchRequest { mode: MatchMode::Photon, limit: 1, ..SearchRequest::new("12 Mill", Profile::Full) };
    crate::query::exec::HOUSE_PARENT_SCORES.with(|n| n.set(0));
    assert_eq!(engine.search(&photon).unwrap().results[0].result.housenumber.as_deref(), Some("12"));
    assert_eq!(crate::query::exec::HOUSE_PARENT_SCORES.with(|n| n.get()), photon.fetch_limit());
    let place = SearchRequest { q: "Mill Road".into(), ..req };
    crate::query::exec::PLACE_WAY_SCORES.with(|n| n.set(0));
    assert_eq!(engine.search(&place).unwrap().results[0].result.name, "Mill Road");
    assert_eq!(
        crate::query::exec::PLACE_WAY_SCORES.with(|n| n.get()),
        place.fetch_limit(),
        "ranked lower streets after confirming the outer places"
    );
}

#[test]
fn a_postal_boundary_supplies_the_geometry_for_its_country_and_code() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest},
        query::exec::CoreSearch,
    };
    let tmp = TempDir::new("postal-boundary");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 2., 2.]);
    f.country(us, *b"US");
    let p = f.boundary("12345", query_server::POSTCODE_AREA_LEVEL, [1., 1., 1.5, 1.5]);
    f.country(p, *b"US");
    f.postcode_centroid("12345", *b"US", 0.3, 0.3);
    f.postcode_centroid("12345", *b"DE", 51., 13.);
    let full = filed_fixture(&tmp.0, f, &[], &[]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("12345", Profile::Full) };
    let hits = engine.search(&req).unwrap().results;
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().any(|h| h.result.country_code == Some(*b"us") && h.result.category.typ == "postal_code"));
    assert!(hits.iter().any(|h| h.result.country_code == Some(*b"de") && h.result.category.typ == "postcode"));
    let bounded = SearchRequest {
        viewbox: Some(crate::profile::Viewbox::Bounded(super::entities::BBox {
            min_lat: 1.01,
            max_lat: 1.02,
            min_lon: 1.01,
            max_lon: 1.02,
        })),
        ..req
    };
    assert_eq!(engine.search(&bounded).unwrap().results.len(), 1);
}

#[test]
fn a_postal_relation_of_three_parts_answers_once_and_a_box_round_any_part_finds_it() {
    use crate::{
        profile::{MatchMode, Profile, SearchRequest, Viewbox},
        query::exec::CoreSearch,
    };
    // 12345's relation has three parts: the builder keeps one and flags the other two, which are
    // no results of their own. Nominatim holds the relation as one row of its whole geometry, so
    // it answers once, and a box round any of its parts meets it.
    let tmp = TempDir::new("postal-parts");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 2., 2.]);
    f.country(us, *b"US");
    let kept = f.boundary("12345", query_server::POSTCODE_AREA_LEVEL, [1., 1., 1.5, 1.5]);
    f.country(kept, *b"US");
    let left_out = [[0.2, 0.2, 0.3, 0.3], [1.7, 0.2, 1.8, 0.3]];
    for rect in left_out {
        let part = f.boundary_part(kept, rect);
        f.secondary_part(part, kept);
    }
    let full = filed_fixture(&tmp.0, f, &[], &[]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("12345", Profile::Full) };
    let found = |req: &SearchRequest| {
        let answer = engine.search(req).unwrap();
        answer.results.iter().map(|m| m.result.target.entity().map(|e| (e.kind(), e.record()))).collect::<Vec<_>>()
    };
    let relation = [Some((EntityKind::PostalArea, kept))];
    assert_eq!(found(&req), relation);
    for [s, w, _, _] in left_out.map(|rect| rect.map(f64::from)) {
        let inside = super::entities::BBox { min_lat: s + 0.01, max_lat: s + 0.02, min_lon: w + 0.01, max_lon: w + 0.02 };
        let bounded = SearchRequest { viewbox: Some(Viewbox::Bounded(inside)), ..req.clone() };
        assert_eq!(found(&bounded), relation, "{inside:?}");
    }
}

#[test]
fn a_lower_rank_poi_does_not_pick_up_a_nearby_road_as_a_search_term() {
    let tmp = TempDir::new("ranked-poi-filing");
    let set = tmp.0.join("data");
    let mut f = Geo::default();
    f.street("Teplice Road", &[(0.1, 0.1), (0.1, 0.11)]);
    let peak = f.poi("Penzion", 0.101, 0.105, 0);
    let cafe = f.poi("Cafe", 0.101, 0.105, 0);
    f.classify_poi(peak, 80, query_server::POI_EVERYTHING_TIER, query_server::POI_FLAG_BELOW_RANK30);
    f.write(&set);
    string_blob(&set.join("poi_addr.host"), &["", ""]);
    street_map(&set, 1);
    osm(&set.join("poi_rows.osm_ids"), &[(1, 1), (1, 2)]);
    blob(&set.join("street_tags.host"), &[&[("highway", "residential")]]);
    let (geo, stamps) = dataset::load_full(&set, || {
        query_server::Index::load(
            set.to_str().unwrap(),
            query_server::DEFAULT_STREET_CELL_LEVEL,
            query_server::DEFAULT_ADMIN_CELL_LEVEL,
            query_server::DEFAULT_SEARCH_DISTANCE,
        )
    })
    .unwrap();
    let full = dataset::open_full(&geo, &stamps, &set, &tmp.0.join("index"), &dataset::BuildOnDevice::default())
        .unwrap()
        .0;
    let parent = |row| full.addr.filing(EntityRef::new(EntityKind::Poi, row).unwrap()).and_then(|f| f.parent);
    assert_eq!(parent(peak), None);
    assert_eq!(parent(cafe), Some(super::streets::FiledParent::Way(0)));
}
