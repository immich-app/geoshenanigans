use crate::build::{build_core, BuildOpts};
use crate::fixture::{Geo, TempDir};
use crate::index::entities::{Entities, EntityKind};
use crate::index::terms::{Fuzz, TermInfo, TermKind, TermSource};
use crate::index::{CoreIndex, CoreRecords};
use crate::profile::Profile;
use std::{collections::BTreeSet, fs};

#[test]
fn short_index_deltas_decode_directly_and_keep_the_varint_cursor() {
    let values = [0u32, 1, 127, 128, 254, 16383];
    let mut bytes = Vec::new();
    for v in values {
        crate::varint::put(&mut bytes, v.into());
    }
    let mut offset = 0;
    super::WIDE_VARINT_READS.with(|n| n.set(0));
    for v in values {
        assert_eq!(super::small(&bytes, &mut offset), Some(v));
    }
    assert_eq!(offset, bytes.len());
    assert_eq!(super::WIDE_VARINT_READS.with(|n| n.get()), 0);

    for value in [16384, u64::from(u32::MAX), u64::from(u32::MAX) + 1, u64::MAX] {
        let mut wide = Vec::new();
        crate::varint::put(&mut wide, value);
        for len in 0..=wide.len() {
            let (mut small, mut general) = (0, 0);
            assert_eq!(
                super::small(&wide[..len], &mut small),
                crate::varint::try_get(&wide[..len], &mut general).and_then(|v| u32::try_from(v).ok())
            );
            assert_eq!(small, general);
        }
    }
}

#[test]
fn core_membership_counts_and_names_follow_the_dataset() {
    let tmp = TempDir::new("core");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(country, *b"US");
    let county = f.boundary("West County", 6, [0., 0., 1., 0.5]);
    let east = f.boundary("East County", 6, [0., 0.5, 1., 1.]);
    let city = f.place_area("West City", 1, [0.3, 0.15, 0.7, 0.45]);
    let place = f.place("Liberty Park Drive", 1, 0.4, 0.4);
    f.place_tags(place, &[("alt_name", "Liberty Park Dr;Liberty Park Drive"), ("name", "Liberty Park Drive")]);
    let poi = f.poi("FUTO", 0.6, 0.6, 0);
    f.poi_tags(poi, &[("name:de", "Büro")]);
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    let mut files = Vec::new();
    for threads in [1, 4, 16] {
        let out = tmp.0.join(threads.to_string());
        let opts = BuildOpts { threads, ..BuildOpts::for_index(&out) };
        build_core(&geo, &stamps, &set, &out, Profile::Immich, &opts).unwrap();
        let bytes: Vec<_> = crate::constants::CORE_FILES.iter().copied()
            .chain(crate::constants::DEVICE_CORE_FILES)
            .map(|name| fs::read(out.join(name)).unwrap()).collect();
        if files.is_empty() {
            files = bytes
        } else {
            assert_eq!(files, bytes)
        }
        let core = CoreIndex::open(&out).unwrap();
        let records = CoreRecords::open(&geo, &set).unwrap();
        assert_eq!(core.entities.len(), 6);
        let west: BTreeSet<_> = [county, city].into_iter().flat_map(|s| core.areas.ranges(s).flatten()).collect();
        let mut words = core.address_words();
        let matches: BTreeSet<_> = words.ranges("west").iter().cloned().flatten().collect();
        assert_eq!(matches, west);
        assert!(words.ranges("absent").is_empty());
        assert_eq!(words.ranges("west").iter().cloned().flatten().count(), west.len());
        let mut brute = BTreeSet::new();
        let mut prev = None;
        for id in 0..core.entities.len() {
            let e = core.entities.get(id).unwrap();
            let row = records.read(e).unwrap();
            let (lat, lon) = row.point;
            let bounds = core.point_bounds.as_ref().unwrap().get(id / crate::constants::POINT_BLOCK_ROWS).unwrap();
            assert!((bounds.min_lat..=bounds.max_lat).contains(&lat));
            assert!((bounds.min_lon..=bounds.max_lon).contains(&lon));
            let max_rank = if row.rank_address == 0 { row.rank_search } else { row.rank_address }.min(25);
            let hits = geo.find_admin(lat, lon).ranked;
            if e.kind() == EntityKind::Area && e.record() == county {
                assert!(hits.iter().any(|p| p.slot == city));
                assert!(!core.areas.ranges(county).any(|r| r.contains(&id)));
                assert!(!core.areas.ranges(city).any(|r| r.contains(&id)));
                assert!(!west.contains(&id));
            }
            if e.kind() == EntityKind::Area && e.record() == city {
                assert!(west.contains(&id));
            }
            let slots: BTreeSet<_> =
                hits.into_iter().filter(|p| p.poly.rank_address < max_rank).map(|p| p.slot).collect();
            let chain = core.chains.of_entity(id).unwrap();
            let levels: [Vec<u32>; 16] = std::array::from_fn(|level| {
                chain
                    .iter()
                    .copied()
                    .filter(|&s| usize::from(geo.admin_polygon(s).unwrap().admin_level) == level)
                    .collect()
            });
            let order = (levels, e);
            assert!(prev.as_ref().is_none_or(|p| p <= &order));
            prev = Some(order);
            for slot in [county, east, city] {
                assert_eq!(core.areas.ranges(slot).any(|r| r.contains(&id)), slots.contains(&slot));
            }
            if slots.contains(&city) || slots.contains(&county) {
                brute.insert(id);
            }
        }
        assert_eq!(west, brute);
        let full = &core.terms.exact(TermKind::Word, "west county")[0];
        assert_eq!(full.addr_count, core.areas.ranges(county).map(|r| r.end - r.start).sum::<u32>());
        let word = &core.terms.exact(TermKind::Partial, "west")[0];
        assert_eq!((word.count, word.addr_count), (2, brute.len() as u32));
        let liberty = core.terms.exact(TermKind::Word, "liberty park dr");
        assert_eq!(
            liberty.iter().map(|t| (&*t.word, &*t.lookup_word, t.count)).collect::<Vec<_>>(),
            [("liberty park dr", "liberty park dr", 1), ("liberty park drive@en", "liberty park dr", 1)]
        );
        let futo = &core.terms.exact(TermKind::Word, "futo")[0];
        let id = core.terms.posting(futo.postings[0]).unwrap().ids().next().unwrap();
        assert_eq!(core.entities.get(id).unwrap().kind(), EntityKind::Poi);
        assert!(core.prefix.get("fu").contains(&id));
        assert!(!core.terms.prefix(TermKind::Word, "b", 1).is_empty());
        assert_eq!(core.terms.fuzzy(TermKind::Word, "ftuo", Fuzz { edits: 1, anchor: 1 }, 1)[0].token, "futo");
        assert_eq!(core.terms.exact(TermKind::Country, "us")[0].info, TermInfo::Country(*b"us"));
        let meta: serde_json::Value = serde_json::from_slice(&fs::read(out.join("search_meta.json")).unwrap()).unwrap();
        assert_eq!(meta["format"], crate::constants::INDEX_FORMAT);
        assert!(meta["core"]["dataset"]["poi_tags.bin"].is_string());
    }
}

#[test]
fn a_frequent_term_seeks_and_walks_past_its_importance_head() {
    use crate::constants::{PLACE_CANDIDATES, SKIP_EVERY, TOPK_MIN_DF};
    let tmp = TempDir::new("frequent");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let n = TOPK_MIN_DF + 17;
    for i in 0..n {
        f.poi("Common", 1., 1., (i % 251) as u8);
    }
    let geo = f.load(&set);
    let imps: Vec<_> = (1..=n).collect();
    fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&imps)).unwrap();
    let opts = BuildOpts::new(tmp.0.join("runs"));
    build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &tmp.0, Profile::Immich, &opts).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let term = &core.terms.exact(TermKind::Word, "common")[0];
    let list = core.terms.posting(term.postings[0]).unwrap();
    assert_eq!(list.head().collect::<Vec<_>>(), (n - PLACE_CANDIDATES as u32..n).rev().collect::<Vec<_>>());
    for target in [0, SKIP_EVERY - 1, SKIP_EVERY, SKIP_EVERY + 1, n - 1, n, u32::MAX] {
        assert_eq!(list.seek(target).collect::<Vec<_>>(), (target..n).collect::<Vec<_>>());
    }
    assert_eq!(list.best(2, |id| (id < 8).then_some(id)), [7, 6]);
    let mut checked = Vec::new();
    let limited = list.best_in(3, &[5..7, n - 2..n], |id| {
        checked.push(id);
        Some(id)
    });
    assert_eq!(limited, [n - 1, n - 2, 6]);
    assert!(checked.into_iter().all(|id| (5..7).contains(&id) || id >= n - 2));
    assert!(list.best_in(1, &[], |_| panic!("empty intersection")).is_empty());
    let mut checked = Vec::new();
    let full = 0..n;
    let best = list.select(
        2,
        std::slice::from_ref(&full),
        Some(std::slice::from_ref(&full)),
        Some(1),
        |_, _| false,
        |id| {
            checked.push(id);
            Some((u64::from(id), id % 2))
        },
    );
    assert_eq!(best, [(n - 1, (n - 1) % 2), (n - 2, (n - 2) % 2)]);
    assert_eq!(checked, list.head().collect::<Vec<_>>());
    assert_eq!(core.prefix.get("comm")[0], n - 1);
}

#[test]
fn stored_prefix_spellings_match_the_entity_keys_at_the_frequency_cutoff() {
    use crate::build::streets::token;
    use crate::constants::{PREFIX_SPELLING_MIN_USES, PREFIX_TABLE_TOP};
    use crate::index::entities::EntityRef;
    use fst::Streamer;

    let tmp = TempDir::new("prefix-spelling-content");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let frequent = "Cedar Green Willow Birch";
    let country = f.boundary(frequent, 2, [0., 0., 1., 1.]);
    f.country(country, *b"BE");
    let area = f.boundary(frequent, 8, [0.2, 0.2, 0.4, 0.4]);
    f.own_name(area, "Oldtown");
    let place = f.place(frequent, 1, 0.3, 0.3);
    f.place_tags(place, &[("name:fr", "Érable")]);
    for _ in 3..PREFIX_TABLE_TOP {
        f.poi(frequent, 0.3, 0.3, 0);
    }
    // Four distinct initial letters and lengths 4 + 4 + 4 + 3.
    let below = f.poi("Quartz Velvet Xenon Zed", 0.3, 0.3, 0);
    for _ in 1..PREFIX_TABLE_TOP {
        f.poi("Quartz Velvet Xenon Zed", 0.3, 0.3, 0);
    }
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    for profile in Profile::ALL {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &stamps, &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let prefix = fst::Map::new(fs::read(out.join("core.pfx.fst")).unwrap()).unwrap();
        let mut uses = vec![0; core.entities.len() as usize];
        let mut stream = prefix.stream();
        while let Some((key, _)) = stream.next() {
            if let Ok(word) = std::str::from_utf8(key) {
                let rows = core.prefix.get(word);
                if rows.len() == PREFIX_TABLE_TOP {
                    for id in rows {
                        uses[id as usize] += 1;
                    }
                }
            }
        }
        let mut checked = 0;
        for (id, count) in (0..core.entities.len()).zip(uses) {
            let e = core.entities.get(id).unwrap();
            let stored = core.prefix.spellings(id);
            if e == EntityRef::new(EntityKind::Poi, below).unwrap() {
                assert_eq!(count, PREFIX_SPELLING_MIN_USES - 1);
            }
            if profile == Profile::Full || count < PREFIX_SPELLING_MIN_USES {
                assert_eq!(stored, None);
                continue;
            }
            let keys = records.entity_keys(e, core.chains.outer_slot(id), &core.areas);
            if e == EntityRef::new(EntityKind::Area, country).unwrap() {
                assert!(keys.iter().any(|k| k[0] == TermKind::Country as u8 && token(k) == "be"));
            } else if e == EntityRef::new(EntityKind::Area, area).unwrap() {
                assert!(keys.iter().any(|k| token(k) == "oldtown"));
            } else if e == EntityRef::new(EntityKind::Place, place).unwrap() {
                assert!(keys.iter().any(|k| token(k) == "erable"));
            }
            assert_eq!(stored.unwrap(), crate::index::prefix::pack_spellings(keys));
            checked += 1;
        }
        assert_eq!(checked, if profile == Profile::Immich { PREFIX_TABLE_TOP } else { 0 });
    }
}

#[test]
fn frequent_heads_match_the_query_key_for_every_stored_row() {
    use crate::constants::TOPK_MIN_DF;
    use crate::model::default_importance_units;
    use std::cmp::Reverse;
    let tmp = TempDir::new("head-order");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("Belgium", 2, [0., 0., 1., 1.]);
    f.country(country, *b"BE");
    f.area_rank(country, 0);
    let area = f.boundary("Common", 8, [0.2, 0.2, 0.4, 0.4]);
    f.place("Common", 1, 0.3, 0.3);
    for _ in 0..TOPK_MIN_DF {
        f.poi("Common", 0.3, 0.3, 0);
    }
    let geo = f.load(&set);
    let middle = default_importance_units(15);
    let imps = vec![middle; TOPK_MIN_DF as usize];
    fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&imps)).unwrap();
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    for profile in Profile::ALL {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &stamps, &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let term = &core.terms.exact(TermKind::Word, "common")[0];
        let list = core.terms.posting(term.postings[0]).unwrap();
        let mut expected: Vec<_> = list.ids().collect();
        assert!(list.df >= TOPK_MIN_DF);
        expected.sort_unstable_by_key(|&id| {
            let row = core.candidate(id, &records).unwrap();
            if row.entity.kind() == EntityKind::Area && row.entity.record() == area {
                assert_eq!(row.rank_search, 14);
            }
            (Reverse(row.importance), Reverse(profile == Profile::Immich && row.settlement(&core.areas)), id)
        });
        expected.truncate(match profile {
            Profile::Full => crate::constants::TOPK_PER_TERM,
            Profile::Immich => crate::constants::PLACE_CANDIDATES,
        });
        assert_eq!(list.head().collect::<Vec<_>>(), expected, "{profile:?}");
    }
}

#[test]
fn earlier_core_formats_are_rebuilt_on_open_for_each_profile() {
    use crate::dataset::{open_core, BuildOnDevice, Origin};
    let tmp = TempDir::new("older-core-format");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Westport", 0, 1., 1.);
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        let open = || open_core(&geo, &stamps, &set, &out, profile, &BuildOnDevice::default()).unwrap().1;
        assert_eq!(open(), Origin::Built);
        let file = out.join(crate::constants::META_FILE);
        let mut meta: serde_json::Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        for format in 3..crate::constants::INDEX_FORMAT {
            meta["format"] = format.into();
            fs::write(&file, serde_json::to_vec(&meta).unwrap()).unwrap();
            assert_eq!(open(), Origin::Built, "format {format}");
            assert_eq!(open(), Origin::Current);
        }
    }
}

#[test]
fn a_full_area_range_offset_is_never_a_device_label() {
    let tmp = TempDir::new("full-area-label");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let area = f.boundary("County", 6, [0., 0., 1., 1.]);
    f.place("Outside", 0, 3., 3.);
    f.place("Inside", 0, 0.5, 0.5);
    let geo = f.load(&set);
    let opts = BuildOpts::new(tmp.0.join("runs"));
    build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &tmp.0, Profile::Full, &opts).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    assert!(core.areas.ranges(area).next().unwrap().start > 0);
    assert_eq!(core.areas.device_label(area), 0);
}

#[test]
fn interrupted_core_publish_is_refused_until_rebuilt() {
    use crate::constants::{BUILD_ASIDE_DIR, BUILD_STAGE_DIR};
    let dir = TempDir::new("publish-core");
    let set = dir.0.join("set");
    let mut f = Geo::default();
    f.place("One", 0, 1., 1.);
    let geo = f.load(&set);
    let opts = BuildOpts::new(dir.0.join("runs"));
    let stamp = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamp, &set, &dir.0, Profile::Immich, &opts).unwrap();
    let aside = dir.0.join(BUILD_STAGE_DIR).join(BUILD_ASIDE_DIR);
    fs::create_dir_all(&aside).unwrap();
    fs::rename(dir.0.join("core.ent"), aside.join("core.ent")).unwrap();
    assert!(CoreIndex::open(&dir.0).is_err());
    build_core(&geo, &stamp, &set, &dir.0, Profile::Immich, &opts).unwrap();
    assert_eq!(CoreIndex::open(&dir.0).unwrap().entities.len(), 1);
}

#[test]
fn an_interrupted_generation_stays_unreadable_after_a_failed_rebuild() {
    use crate::constants::{BUILD_ASIDE_DIR, BUILD_STAGE_DIR};
    let tmp = TempDir::new("interrupted-generation");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    f.poi("one", 1., 1., 0);
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    let opts = BuildOpts::new(tmp.0.join("runs"));
    build_core(&geo, &stamps, &set, &tmp.0, Profile::Immich, &opts).unwrap();
    let aside = tmp.0.join(BUILD_STAGE_DIR).join(BUILD_ASIDE_DIR);
    fs::create_dir_all(&aside).unwrap();
    fs::write(aside.join("core.fst"), b"previous version").unwrap();
    fs::write(set.join("poi_tags.bin"), b"broken").unwrap();
    assert!(build_core(&geo, &stamps, &set, &tmp.0, Profile::Immich, &opts).is_err());
    assert!(CoreIndex::open(&tmp.0).is_err());
    assert!(aside.join("core.fst").exists());
}

#[test]
fn a_shipped_chain_dictionary_is_read_in_id_order_and_partial_inputs_fail() {
    let tmp = TempDir::new("shipped-chains");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let poly = f.boundary("Country", 2, [1., 1., 2., 2.]);
    f.country(poly, *b"MX");
    f.poi("Palace", 1.5, 1.5, 0);
    f.poi("Outside", 0., 0., 0);
    let label = f.place("Label", 1, 1.5, 1.5);
    f.claim(poly, label);
    let ring = f.poi("Second ring", 1.5, 1.5, 0);
    f.classify_poi(ring, 1, 1, query_server::POI_FLAG_SECONDARY_RING);
    let geo = f.load(&set);
    let opts = BuildOpts::new(tmp.0.join("sort"));
    let build = |dir: &str| {
        build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &tmp.0.join(dir), Profile::Immich, &opts)
    };
    build("geometry").unwrap();
    fs::write(set.join("admin_chains.bin"), query_server::side_blocks::encode(&[1])).unwrap();
    assert!(build("side").is_err());
    fs::write(set.join("search_chains.bin"), [0, 1, 0]).unwrap();
    assert!(build("side").is_err());
    fs::write(set.join("place_chains.bin"), query_server::side_blocks::encode(&[1])).unwrap();
    fs::write(set.join("poi_chains.bin"), query_server::side_blocks::encode(&[1, 0, 1])).unwrap();
    build("side").unwrap();
    let fresh = f.load(&set);
    build_core(&fresh, &crate::dataset::core_stamps(&set).unwrap(), &set, &tmp.0.join("fresh"), Profile::Immich, &opts)
        .unwrap();
    assert!(fresh.linked_centres.get().is_none(), "the record scan retained its label table");
    for file in crate::constants::CORE_FILES {
        assert_eq!(
            fs::read(tmp.0.join("side").join(file)).unwrap(),
            fs::read(tmp.0.join("geometry").join(file)).unwrap(),
            "{file}"
        );
    }
    fs::write(set.join("poi_chains.bin"), query_server::side_blocks::encode(&[query_server::NO_DATA, 0, 1])).unwrap();
    assert!(build("side").unwrap_err().contains("incomplete shipped chain files"));
    fs::write(set.join("poi_chains.bin"), query_server::side_blocks::encode(&[1, 0, 1])).unwrap();
    fs::write(set.join("search_chains.bin"), [0, 1]).unwrap();
    assert!(build("side").is_err());
}

#[test]
fn only_an_unranked_area_above_rank_ten_joins_the_areas_its_outline_meets_in_the_full_profile() {
    let tmp = TempDir::new("crossing");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let west = f.boundary("West County", 6, [0., 0., 1., 0.5]);
    let east = f.boundary("East County", 6, [0., 0.5, 1., 1.]);
    let city = f.place_area("Crossing", 1, [0.3, 0.3, 0.7, 0.6]);
    let town = f.boundary("Unranked town", 8, [0.2, 0.2, 0.8, 0.6]);
    f.area_rank(town, 0);
    let north = f.boundary("North", 2, [10., 0., 11., 0.5]);
    let south = f.boundary("South", 2, [10., 0.5, 11., 1.]);
    f.country(north, *b"AT");
    f.country(south, *b"CH");
    let state = f.boundary("Unranked state", 4, [10.2, 0.2, 10.8, 0.6]);
    f.area_rank(state, 0);
    // The fixture lists each polygon in the cells of its records, as the builder does for vertices.
    for (lat, lon) in [(0.3, 0.6), (0.3, 0.3), (0.2, 0.6), (10.2, 0.6)] {
        f.poi("Corner", lat, lon, 0);
    }
    f.poi("Border", 0., 0.5, 0);
    let geo = f.load(&set);
    let stamp = crate::dataset::core_stamps(&set).unwrap();
    for profile in Profile::ALL {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &stamp, &set, &out, profile, &BuildOpts::new(tmp.0.join("sort"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let outline = profile == Profile::Full;
        let mut seen = BTreeSet::new();
        for id in 0..core.entities.len() {
            let e = core.entities.get(id).unwrap();
            if e.kind() != EntityKind::Area {
                continue;
            }
            let member = |s| core.areas.ranges(s).any(|r| r.contains(&id));
            let r = e.record();
            if r == city {
                assert_eq!((member(west), member(east)), (true, false), "{profile:?}");
            } else if r == town {
                assert_eq!((member(west), member(east), member(city)), (true, outline, false), "{profile:?}");
            } else if r == state {
                assert_eq!((member(north), member(south)), (true, false), "{profile:?}");
            } else if [west, east].contains(&r) {
                assert!(!member(west) && !member(east));
            }
            seen.insert(r);
        }
        assert!([city, town, state, west, east].iter().all(|r| seen.contains(r)));
    }
}

#[test]
fn damaged_offsets_and_rows_end_the_walk() {
    use crate::constants::TOPK_MIN_DF;
    let tmp = TempDir::new("bad-core");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for _ in 0..TOPK_MIN_DF {
        f.poi("Same", 1., 1., 0);
    }
    let geo = f.load(&set);
    let stamp = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamp, &set, &tmp.0, Profile::Immich, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    for file in ["core.ent", "core.fst", "core.post", "core.chn", "core.area", "core.pfx", "core.pfx.fst"] {
        let path = tmp.0.join(file);
        let original = fs::read(&path).unwrap();
        for pos in (0..original.len()).step_by((original.len() / 11).max(1)) {
            let mut b = original.clone();
            b[pos] ^= 0xff;
            fs::write(&path, b).unwrap();
            if let Ok(core) = CoreIndex::open(&tmp.0) {
                for t in core.terms.prefix(TermKind::Word, "", 3) {
                    if let Some(p) = core.terms.posting(t.postings[0]) {
                        for id in p.seek(1).chain(p.head()) {
                            let _ = core.entities.get(id);
                            let _ = core.chains.of_entity(id);
                        }
                    }
                }
                let _ = core.prefix.get("sa");
                let _ = core.areas.ranges(0).count();
            }
        }
        fs::write(path, original).unwrap();
    }
}

#[test]
fn exact_prefix_and_fuzzy_terms_order_the_source_names_before_taking_the_limit() {
    let tmp = TempDir::new("word-order");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let i = f.poi("Airport", 0., 0., 0);
    f.poi_tags(i, &[("name:en", "Airport")]);
    f.poi("Aprt", 0., 0., 0);
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("sort")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let names: Vec<_> = core.terms.exact(TermKind::Word, "aprt").into_iter().map(|t| t.word).collect();
    assert_eq!(names, ["airport@en", "aprt"]);
    assert_eq!(core.terms.prefix(TermKind::Word, "aprt", 1)[0].word, "airport@en");
    assert_eq!(core.terms.fuzzy(TermKind::Word, "aprt", Fuzz { edits: 0, anchor: 0 }, 1)[0].word, "airport@en");
}

#[test]
fn a_core_is_reused_only_for_its_dataset_and_profile() {
    use crate::dataset::{core_stamps, open_core, BuildOnDevice, Origin};
    let tmp = TempDir::new("reuse");
    let set = tmp.0.join("set");
    let index = tmp.0.join("index");
    let mut f = Geo::default();
    f.poi("One", 1., 1., 0);
    let geo = f.load(&set);
    let stamps = core_stamps(&set).unwrap();
    let open = |profile| open_core(&geo, &stamps, &set, &index, profile, &BuildOnDevice::default()).map(|(_, o)| o);
    assert_eq!(open(Profile::Immich).unwrap(), Origin::Built);
    fs::write(set.join("poi_addr.host"), "ignored").unwrap();
    assert_eq!(open(Profile::Immich).unwrap(), Origin::Current);
    assert_eq!(open(Profile::Full).unwrap(), Origin::Built);
    assert_eq!(open(Profile::Full).unwrap(), Origin::Current);
    f.poi("Two", 1., 1., 0);
    let changed = f.load(&set);
    assert!(open(Profile::Full).is_err());
    let (core, origin) =
        open_core(&changed, &core_stamps(&set).unwrap(), &set, &index, Profile::Full, &BuildOnDevice::default())
            .unwrap();
    assert_eq!(origin, Origin::Built);
    assert_eq!(core.entities.len(), 2);
}

#[test]
fn ranked_postings_resolve_each_candidate_before_it_can_take_a_result_slot() {
    use crate::fixture::Rng;
    use crate::index::entities::{EntityRecord, EntityRef};
    struct Damaged<'a> {
        inner: CoreRecords<'a>,
        unreadable: BTreeSet<u32>,
    }
    impl Entities for Damaged<'_> {
        fn read(&self, e: EntityRef) -> Option<EntityRecord<'_>> {
            if self.unreadable.contains(&e.record()) {
                return None;
            }
            self.inner.read(e)
        }
    }
    let tmp = TempDir::new("candidate-records");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let n = crate::constants::TOPK_MIN_DF + 1;
    for _ in 0..n {
        f.poi("Park", 1., 1., 0);
    }
    let geo = f.load(&set);
    let mut rng = Rng(7);
    let scores: Vec<u32> = (0..n).map(|_| 1 + (rng.next() % 100) as u32).collect();
    fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&scores)).unwrap();
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let term = &core.terms.exact(TermKind::Word, "park")[0];
    for threshold in [0, 5, 75, 100] {
        let unreadable = (0..n).filter(|_| rng.next() % 100 < threshold).collect();
        let reader = Damaged { inner: CoreRecords::open(&geo, &set).unwrap(), unreadable };
        let mut expected: Vec<_> =
            (0..n).filter(|&i| i % 11 == 0 && reader.read(core.entities.get(i).unwrap()).is_some()).collect();
        expected.sort_by_key(|&i| (std::cmp::Reverse(scores[i as usize]), i));
        expected.truncate(17);
        let actual = core.best(term.postings[0], &reader, 17, |id, _| id % 11 == 0);
        assert_eq!(actual, expected);
    }
}

#[test]
fn an_empty_core_opens_and_searches() {
    let tmp = TempDir::new("empty-core");
    let set = tmp.0.join("set");
    let geo = Geo::default().load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    assert!(core.entities.is_empty());
    assert_eq!(core.chains.of_entity(0), None);
    assert!(core.prefix.get("x").is_empty());
    assert!(core.terms.exact(TermKind::Word, "x").is_empty());
}

#[test]
fn an_area_s_bounds_and_outline_span_every_part_of_its_object_in_the_full_profile() {
    use crate::index::entities::{BBox, EntityRef};
    // The unranked town keeps its part in West County; the builder flags its part in East County.
    // Nominatim's boundingbox is the whole geometry's, and it addresses an unranked area by the
    // whole geometry too (placex_triggers.sql), every part of its object.
    let tmp = TempDir::new("object-outline");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let west = f.boundary("West County", 6, [0., 0., 1., 0.5]);
    let east = f.boundary("East County", 6, [0., 0.5, 1., 1.]);
    let town = f.boundary("Unranked town", 8, [0.2, 0.1, 0.4, 0.3]);
    f.area_rank(town, 0);
    let part = f.boundary_part(town, [0.6, 0.7, 0.7, 0.8]);
    f.secondary_part(part, town);
    // The fixture lists each polygon in the cells of its records, as the builder does for vertices.
    for (lat, lon) in [(0.2, 0.1), (0.4, 0.3), (0.6, 0.7), (0.6, 0.8), (0.7, 0.7), (0.7, 0.8)] {
        f.poi("Corner", lat, lon, 0);
    }
    let geo = f.load(&set);
    let stamp = crate::dataset::core_stamps(&set).unwrap();
    let out = tmp.0.join("full");
    build_core(&geo, &stamp, &set, &out, Profile::Full, &BuildOpts::new(tmp.0.join("sort"))).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let e = EntityRef::new(EntityKind::Area, town).unwrap();
    let id = (0..core.entities.len()).find(|&id| core.entities.get(id) == Some(e)).unwrap();
    let member = |s| core.areas.ranges(s).any(|r| r.contains(&id));
    assert_eq!((member(west), member(east)), (true, true));
    let mut expected =
        BBox { min_lat: f64::INFINITY, min_lon: f64::INFINITY, max_lat: f64::NEG_INFINITY, max_lon: f64::NEG_INFINITY };
    for slot in [town, part] {
        geo.admin_geometry
            .for_each_vertex(&geo.admin_polygon(slot).unwrap(), |v| {
                let (lat, lon) = v.degrees();
                expected.min_lat = expected.min_lat.min(lat);
                expected.max_lat = expected.max_lat.max(lat);
                expected.min_lon = expected.min_lon.min(lon);
                expected.max_lon = expected.max_lon.max(lon);
            })
            .unwrap();
    }
    assert_eq!(core.areas.bbox(town), Some(expected));
}

#[test]
fn an_unranked_area_s_outline_joins_no_area_of_another_country_in_the_full_profile() {
    use crate::index::entities::EntityRef;
    // The unranked shire keeps its part in Queensland; the builder flags its island, which lies in
    // Papua New Guinea's Western province. Nominatim addresses an unranked area by its geometry
    // among its own country's address areas (getNearFeatures reads the partition of its country
    // code), which hold no country (insertLocationAreaLarge keeps those apart).
    let tmp = TempDir::new("outline-country");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 1., 0.5]);
    f.country(australia, *b"AU");
    let png = f.boundary("Papua New Guinea", 2, [0., 0.5, 1., 1.]);
    f.country(png, *b"PG");
    let queensland = f.boundary("Queensland", 4, [0., 0., 1., 0.5]);
    let western = f.boundary("Western", 4, [0., 0.5, 1., 1.]);
    let shire = f.boundary("Torres Shire", 8, [0.2, 0.1, 0.4, 0.3]);
    f.area_rank(shire, 0);
    let island = f.boundary_part(shire, [0.6, 0.7, 0.7, 0.8]);
    f.secondary_part(island, shire);
    // The fixture lists each polygon in the cells of its records, as the builder does for vertices.
    for (lat, lon) in [(0.2, 0.1), (0.4, 0.3), (0.6, 0.7), (0.6, 0.8), (0.7, 0.7), (0.7, 0.8)] {
        f.poi("Corner", lat, lon, 0);
    }
    let geo = f.load(&set);
    let stamp = crate::dataset::core_stamps(&set).unwrap();
    let out = tmp.0.join("full");
    build_core(&geo, &stamp, &set, &out, Profile::Full, &BuildOpts::new(tmp.0.join("sort"))).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let e = EntityRef::new(EntityKind::Area, shire).unwrap();
    let id = (0..core.entities.len()).find(|&id| core.entities.get(id) == Some(e)).unwrap();
    let member = |s| core.areas.ranges(s).any(|r| r.contains(&id));
    assert_eq!((member(queensland), member(western), member(png)), (true, false, false));
}

#[test]
fn full_records_read_outline_bounds_and_optional_host_object_ids() {
    use crate::index::entities::{BBox, EntityRef, OsmKind, OsmRef};
    let tmp = TempDir::new("core-record-geometry");
    let mut f = Geo::default();
    let poly = f.boundary("County", 6, [-3., -4., 1., 2.]);
    let way = f.boundary("District", 8, [-2., -3., 0., 1.]);
    let unused = f.boundary("Excluded level", 14, [0., 0., 1., 1.]);
    let node = f.poi("Bench", 2., 3., 0);
    let relation = f.poi("Museum", 2., 3., 0);
    let geo = f.load(&tmp.0);
    let mut bytes = Vec::new();
    for word in [0xd0510ead_u32, 1, 3] {
        bytes.extend(word.to_le_bytes());
    }
    bytes.extend([3, 0, 0, 0]);
    bytes.extend([7, 0, 42, 0, 0, 0, 0, 0]);
    bytes.extend([2, 0, 0, 0]);
    bytes.extend(43u64.to_le_bytes());
    bytes.extend([0; 12]);
    fs::write(tmp.0.join("admin_polygons.osm_ids"), &bytes).unwrap();
    let mut poi = Vec::new();
    for word in [0xd0510ead_u32, 1, 2] {
        poi.extend(word.to_le_bytes());
    }
    poi.extend([1, 0, 0, 0]);
    poi.extend(44u64.to_le_bytes());
    poi.extend([3, 0, 0, 0]);
    poi.extend([2, 0, 45, 0, 0, 0, 0, 0]);
    fs::write(tmp.0.join("poi_rows.osm_ids"), poi).unwrap();
    let e = EntityRef::new(EntityKind::Area, poly).unwrap();
    let out = tmp.0.join("full-index");
    let stamps = crate::dataset::load(&tmp.0, || Ok(())).unwrap().1;
    build_core(&geo, &stamps, &tmp.0, &out, Profile::Full, &BuildOpts::for_index(&out)).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let mut expected =
        BBox { min_lat: f64::INFINITY, min_lon: f64::INFINITY, max_lat: f64::NEG_INFINITY, max_lon: f64::NEG_INFINITY };
    geo.admin_geometry
        .for_each_vertex(&geo.admin_polygon(poly).unwrap(), |v| {
            let (lat, lon) = v.degrees();
            expected.min_lat = expected.min_lat.min(lat);
            expected.max_lat = expected.max_lat.max(lat);
            expected.min_lon = expected.min_lon.min(lon);
            expected.max_lon = expected.max_lon.max(lon);
        })
        .unwrap();
    assert_eq!(core.areas.bbox(poly), Some(expected));
    assert_eq!(core.areas.bbox(unused), None);
    assert_eq!(core.areas.bbox(u32::MAX), None);
    let full = CoreRecords::for_index(&geo, &tmp.0, &core).unwrap();
    let r = full.read(e).unwrap();
    assert_eq!(r.osm, Some(OsmRef { kind: OsmKind::Relation, id: 42 }));
    assert_eq!(r.bbox, Some(BBox { min_lat: -3., min_lon: -4., max_lat: 1., max_lon: 2. }));
    for (kind, row, osm) in [
        (EntityKind::Area, way, OsmRef { kind: OsmKind::Way, id: 43 }),
        (EntityKind::Poi, node, OsmRef { kind: OsmKind::Node, id: 44 }),
        (EntityKind::Poi, relation, OsmRef { kind: OsmKind::Relation, id: 45 }),
    ] {
        assert_eq!(full.read(EntityRef::new(kind, row).unwrap()).unwrap().osm, Some(osm));
    }
    drop(full);
    fs::remove_file(tmp.0.join("poi_rows.osm_ids")).unwrap();
    bytes[13] = 1;
    fs::write(tmp.0.join("admin_polygons.osm_ids"), &bytes).unwrap();
    let full = CoreRecords::for_index(&geo, &tmp.0, &core).unwrap();
    assert_eq!(full.read(e).unwrap().osm, None);
    assert_eq!(full.read(EntityRef::new(EntityKind::Poi, node).unwrap()).unwrap().osm, None);
    drop(full);
    bytes.pop();
    fs::write(tmp.0.join("admin_polygons.osm_ids"), bytes).unwrap();
    assert!(CoreRecords::for_index(&geo, &tmp.0, &core).is_err());
    assert_eq!(CoreRecords::open(&geo, &tmp.0).unwrap().read(e).unwrap().osm, None);
}

#[test]
fn full_core_is_independent_of_worker_count_and_immich_ignores_host_files() {
    let tmp = TempDir::new("core-determinism");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Town", 1, 0.5, 0.5);
    f.boundary("Region", 6, [0., 0., 1., 1.]);
    f.place_area("Town", 1, [0.2, 0.2, 0.8, 0.8]);
    // Sixty-four rows fill all sixteen term workers, with one posting split across them.
    for _ in 3..64 {
        f.poi("Town Park", 0.5, 0.5, 0);
    }
    let geo = f.load(&set);
    let build = |profile, threads| {
        let dir = tmp.0.join(format!("{}-{threads}", Profile::as_str(profile)));
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &dir,
            profile,
            &BuildOpts { threads, ..BuildOpts::for_index(&dir) },
        )
        .unwrap();
        crate::constants::CORE_FILES.iter().map(|f| fs::read(dir.join(f)).unwrap()).collect::<Vec<_>>()
    };
    let full = build(Profile::Full, 1);
    assert_eq!(build(Profile::Full, 4), full);
    assert_eq!(build(Profile::Full, 16), full);
    let shipped = build(Profile::Immich, 1);
    fs::write(set.join("poi_rows.osm_ids"), b"only the full resolver reads this").unwrap();
    assert_eq!(build(Profile::Immich, 4), shipped);
}

#[test]
fn absent_parent_levels_keep_the_same_tuple_order_as_shipped_chain_ids() {
    let tmp = TempDir::new("missing-chain-level");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let state = f.boundary("State", 4, [1., 1., 2., 2.]);
    let county = f.boundary("County", 6, [3., 3., 4., 4.]);
    let geo = f.load(&set);
    let build = |name: &str| {
        let out = tmp.0.join(name);
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            Profile::Immich,
            &BuildOpts::for_index(&out),
        )
        .unwrap();
        crate::constants::CORE_FILES.iter().map(|f| fs::read(out.join(f)).unwrap()).collect::<Vec<_>>()
    };
    let geometry = build("geometry");
    fs::write(set.join("admin_chains.bin"), query_server::side_blocks::encode(&[1, 0])).unwrap();
    fs::write(set.join("search_chains.bin"), [1, county as u8, 1, state as u8]).unwrap();
    assert_eq!(build("shipped"), geometry);
}

#[test]
fn a_build_cleans_its_default_scratch_and_preserves_shared_scratch() {
    let tmp = TempDir::new("scratch-owner");
    let set = tmp.0.join("set");
    let out = tmp.0.join("index");
    let mut f = Geo::default();
    f.place("Town", 1, 1., 1.);
    let geo = f.load(&set);
    use crate::constants::BUILD_SCRATCH_DIR;

    let run = |opts: BuildOpts| {
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            Profile::Immich,
            &opts,
        )
        .unwrap()
    };
    let caller_tmp = out.join("tmp");
    fs::create_dir_all(&caller_tmp).unwrap();
    let keep = caller_tmp.join("keep");
    fs::write(&keep, b"caller data").unwrap();
    let scratch = out.join(BUILD_SCRATCH_DIR);
    let stale = scratch.join("core-interrupted").join("terms.run");
    fs::create_dir_all(stale.parent().unwrap()).unwrap();
    fs::write(&stale, b"abandoned sort run").unwrap();
    run(BuildOpts::for_index(&out));
    assert!(!scratch.exists());
    assert_eq!(fs::read(keep).unwrap(), b"caller data");
    let shared = tmp.0.join("shared");
    let other = shared.join(format!("core-{}-0", std::process::id()));
    fs::create_dir_all(&other).unwrap();
    run(BuildOpts::new(shared.clone()));
    assert!(other.is_dir());
    assert_eq!(fs::read_dir(shared).unwrap().count(), 1);
}

#[test]
fn an_indexed_record_uses_its_ranked_country_and_recovers_a_missing_country() {
    let tmp = TempDir::new("chain-country");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("Testland", 2, [0., 0., 2., 2.]);
    f.country(country, *b"DE");
    let city = f.boundary("Town", 8, [0.2, 0.2, 1.5, 1.5]);
    let other = f.boundary("Neighbor", 2, [2., 2., 3., 3.]);
    f.country(other, *b"FR");
    let unranked = f.boundary("Country way", 2, [2., 2., 3., 3.]);
    f.country(unranked, *b"FR");
    f.area_rank(unranked, 0);
    f.poi("Inside", 1., 1., 0);
    f.poi("Outside", 4., 4., 0);
    let geo = f.load(&set);
    let out = tmp.0.join("core");
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamps, &set, &out, Profile::Immich, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let records = CoreRecords::open(&geo, &set).unwrap();
    for id in 0..core.entities.len() {
        let entity = core.entities.get(id).unwrap();
        let direct = records.read(entity).unwrap();
        assert_eq!(core.record(id, &records), Some(direct.clone()));
        for outer in [None, Some(city), Some(unranked), Some(u32::MAX)] {
            assert_eq!(records.read_in_chain(entity, outer), Some(direct.clone()));
        }
        if entity.kind() == EntityKind::Area && entity.record() == city {
            // An area's parent chain may cross a border away from its label point.
            assert_eq!(records.read_in_chain(entity, Some(other)), Some(direct.clone()));
        }
        if &*direct.name == "Inside" {
            assert_eq!(core.chains.outer_slot(id), Some(country));
            assert_eq!(direct.country_code, Some(*b"de"));
        }
    }
    assert!(core.record(core.entities.len(), &records).is_none());
}

#[test]
fn country_names_use_only_their_identity_spelling() {
    let tmp = TempDir::new("country-spellings");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("Saint Lucia", 2, [1., 1., 2., 2.]);
    f.country(country, *b"LC");
    f.area_tags(country, &[("name:en", "Saint Lucia"), ("name:fr", "Sainte-Lucie")]);
    let geo = f.load(&set);
    let stamps = crate::dataset::load(&set, || Ok(())).unwrap().1;
    build_core(&geo, &stamps, &set, &tmp.0, Profile::Immich, &BuildOpts::for_index(&tmp.0)).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    assert_eq!(core.terms.exact(TermKind::Country, "sainte lucie")[0].word, "sainte lucie");
    for (kind, token, present) in [
        (TermKind::Country, "sainte lucie", true),
        (TermKind::Country, "lc", true),
        (TermKind::Country, "saint lucia", true),
        (TermKind::Country, "st lucia", false),
        (TermKind::Word, "st lucia", true),
        (TermKind::Partial, "st", true),
    ] {
        assert_eq!(!core.terms.exact(kind, token).is_empty(), present, "{kind:?} {token}");
    }
}

#[test]
fn search_chain_inputs_belong_to_the_search_snapshot() {
    let tmp = TempDir::new("search-stamps");
    let before = query_server::Stamps::of(&tmp.0).unwrap();
    let search = crate::dataset::load(&tmp.0, || {
        fs::write(tmp.0.join("search_chains.bin"), [0]).unwrap();
        Ok(())
    });
    assert!(search.is_err());
    assert_eq!(query_server::Stamps::of(&tmp.0).unwrap(), before);
}

#[test]
fn core_stats_account_for_the_term_build() {
    let tmp = TempDir::new("term-timings");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Town", 1, 0.5, 0.5);
    let geo = f.load(&set);
    let stamps = crate::dataset::load(&set, || Ok(())).unwrap().1;
    build_core(&geo, &stamps, &set, &tmp.0, Profile::Immich, &BuildOpts::for_index(&tmp.0)).unwrap();
    let meta: serde_json::Value = serde_json::from_slice(&fs::read(tmp.0.join("search_meta.json")).unwrap()).unwrap();
    let stats = &meta["core"];
    for field in ["chain_s", "members_s", "emit_s", "sort_s", "merge_s", "fst_s", "prefix_s"] {
        assert!(stats[field].as_f64().is_some_and(|seconds| seconds > 0.), "{field}");
    }
    assert_eq!(stats["sort_runs"], 1);
    assert_eq!(stats["merge_passes"], 1);
}

#[test]
fn an_unranked_area_uses_its_label_points_country_for_its_search_rank() {
    let tmp = TempDir::new("unranked-country");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("Country way", 2, [0., 0., 2., 2.]);
    f.area_rank(country, 0);
    f.country(country, *b"DE");
    let county = f.boundary("County", 6, [0.2, 0.2, 1.8, 1.8]);
    let region = f.place_area("Region", 9, [0.4, 0.4, 1.6, 1.6]);
    f.area_rank(region, 0);
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamps, &set, &tmp.0, Profile::Immich, &BuildOpts::for_index(&tmp.0)).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let records = CoreRecords::open(&geo, &set).unwrap();
    let id = (0..core.entities.len()).find(|&id| core.entities.get(id).unwrap().record() == region).unwrap();
    assert_eq!(core.record(id, &records).unwrap().rank_search, 10);
    let indexed = CoreRecords::for_index(&geo, &set, &core).unwrap();
    crate::index::AREA_CENTRES.with(|count| count.set(0));
    assert_eq!(core.candidate(id, &indexed).unwrap().rank_search, 10);
    assert_eq!(crate::index::AREA_CENTRES.with(|count| count.get()), 0);

    assert!(!core.areas.ranges(county).any(|r| r.contains(&id)));
}

#[test]
fn entity_blocks_restart_at_random_access_boundaries() {
    let tmp = TempDir::new("entity-blocks");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    let n = 389;
    for _ in 0..n {
        f.poi("Repeated", 0., 0., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    for id in (0..n).rev() {
        let e = core.entities.get(id).unwrap();
        assert_eq!((e.kind(), e.record()), (EntityKind::Poi, id));
    }
    assert!(core.entities.get(n).is_none());
    assert!(fs::metadata(tmp.0.join("core.ent")).unwrap().len() < 2 * u64::from(n));
}

#[test]
fn sparse_dictionary_blocks_preserve_order_across_variant_sources() {
    let tmp = TempDir::new("token-sources");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    let airport = f.poi("Airport", 0., 0., 0);
    f.poi_tags(airport, &[("name:en", "Airport")]);
    f.poi("Aprt", 0., 0., 0);
    for i in 0..200 {
        f.poi(&format!("Aprt{i:03}"), 0., 0., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let terms = core.terms.exact(TermKind::Word, "aprt");
    assert_eq!(terms.iter().map(|t| t.word.as_str()).collect::<Vec<_>>(), ["airport@en", "aprt"]);
    let fst = crate::keys::Keys::new(fs::read(tmp.0.join("core.fst")).unwrap()).unwrap();
    use fst::Streamer;
    let mut stream = fst.stream();
    let mut blocks = 0;
    while let Some((route, _)) = stream.next() {
        assert_ne!(route.first(), Some(&(TermKind::Partial as u8)), "a second spelling tree");
        blocks += 1;
    }
    assert!(blocks < 100, "{blocks} entries for two families of 200 adjacent terms");
    assert_eq!(core.terms.prefix(TermKind::Word, "aprt0", 101).len(), 100);
    assert_eq!(core.terms.exact(TermKind::Word, "aprt099")[0].word, "aprt099");
    assert!(core.terms.exact(TermKind::Word, "aprt09").is_empty());
    assert_eq!(core.terms.fuzzy(TermKind::Word, "aprt099", Fuzz { edits: 1, anchor: 4 }, 2).len(), 2);
    let word = crate::index::terms::FuzzyWord::new("aprt099", Fuzz { edits: 1, anchor: 4 }).unwrap();
    let reads = &crate::index::BLOCK_READS;
    reads.with(|n| n.set(0));
    let expected = (core.terms.fuzzy_compiled(TermKind::Word, &word, 2),
                    core.terms.fuzzy_compiled(TermKind::Partial, &word, 2));
    let separate = reads.with(|n| n.replace(0));
    let search = crate::query::exec::CoreSearch::new(&core, &geo, &set).unwrap();
    assert_eq!(search.fuzzy_name_terms(&word, 2), expected);
    assert!(reads.with(|n| n.get()) < separate, "the fuzzy lookups read the same blocks twice");

}

#[test]
fn full_dictionary_returns_both_fuzzy_name_families() {
    let tmp = TempDir::new("two-name-families");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Cedar", 0., 0., 0);
    f.poi("Cedar Grove", 0., 0., 0);
    let geo = f.load(&set);
    build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &tmp.0,
        Profile::Full, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let word = crate::index::terms::FuzzyWord::new("cedar", Fuzz { edits: 1, anchor: 1 }).unwrap();
    let names = core.terms.fuzzy_compiled(TermKind::Word, &word, 1);
    let partials = core.terms.fuzzy_compiled(TermKind::Partial, &word, 1);
    assert_eq!((names.len(), partials.len()), (1, 1));
    assert_eq!(core.terms.fuzzy_name_terms(&word, 1), [names, partials].concat());
}

#[test]
fn reading_a_full_area_uses_its_indexed_label_point() {
    let tmp = TempDir::new("label-point");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    let polygon = f.boundary("Boundary", 6, [-1., -1., 1., 1.]);
    let label = f.place("Boundary", 1, 0.125, -0.25);
    f.claim(polygon, label);
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Full,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let geo = f.load(&set);
    let rows = CoreRecords::for_index(&geo, &set, &core).unwrap();
    let record = core.record(0, &rows).unwrap();
    assert_eq!(record.point, (0.125, -0.25));
    assert!(geo.linked_centres.get().is_none());
}

#[test]
fn raster_breaks_default_importance_ties_only_in_the_full_profile() {
    let tmp = TempDir::new("raster-importance");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    f.poi("Cedar Store", 1., 1., 0);
    f.poi("Maple Store", 1., 1., 0);
    f.poi("Spruce Store", 1., 1., 0);
    f.poi("Zero Store", 1., 1., 0);
    let geo = f.load(&set);
    let write = |name: &str, values: &[u32]| {
        fs::write(set.join(name), query_server::side_blocks::encode(values)).unwrap()
    };
    write("poi_imp.bin", &[0, 0, 12345, crate::constants::IMPORTANCE_WIKI_ZERO]);
    write("poi_raster.host", &[123, 456, 65535, 65535]);
    for profile in [Profile::Full, Profile::Immich] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &out, profile,
                   &BuildOpts::new(tmp.0.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let rows = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let importance = |name| {
            let id = (0..core.entities.len()).find(|&id| core.record(id, &rows).unwrap().name == name).unwrap();
            core.candidate_importance(id, &rows).unwrap()
        };
        assert_eq!(importance("Spruce Store"), 12345);
        assert_eq!(importance("Zero Store"), 0);
        assert_eq!(importance("Maple Store") - importance("Cedar Store"),
                   if profile == Profile::Full { 333 } else { 0 });
        if profile == Profile::Full {
            write("poi_raster.host", &[321, 654, 65535, 65535]);
            assert!(crate::dataset::read_core(&set, &out, profile).is_err());
            write("poi_raster.host", &[0]);
            assert!(CoreRecords::for_index(&geo, &set, &core).is_err());
        }
    }
    let immich = tmp.0.join(Profile::Immich.as_str());
    write("poi_raster.host", &[0]);
    assert!(crate::dataset::read_core(&set, &immich, Profile::Immich).is_ok());
}

#[test]
fn capital_place_and_area_importance_use_the_promoted_rank_without_a_raster() {
    use crate::constants::{
        DEFAULT_IMPORTANCE_BASE_UNITS, IMPORTANCE_CAPITAL_FLAG, IMPORTANCE_RANK_FLAG, IMPORTANCE_RANK_STEP, IMP_UNIT,
    };

    let tmp = TempDir::new("capital-importance");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    f.place("Capital City", 0, 1., 1.);
    f.boundary("Capital County", 6, [2., 2., 3., 3.]);
    let geo = f.load(&set);
    let write = |name: &str, value| {
        fs::write(set.join(name), query_server::side_blocks::encode(&[value])).unwrap();
    };
    write("place_imp.bin", IMPORTANCE_RANK_FLAG | IMPORTANCE_CAPITAL_FLAG);
    write("admin_imp.bin", IMPORTANCE_RANK_FLAG | 11);
    for profile in [Profile::Full, Profile::Immich] {
        let out = tmp.0.join(profile.as_str());
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            profile,
            &BuildOpts::new(tmp.0.join("runs")),
        )
        .unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let rows = CoreRecords::for_index(&geo, &set, &core).unwrap();
        assert_eq!(core.entities.len(), 2);
        for id in 0..core.entities.len() {
            let rank = match core.entities.get(id).unwrap().kind() {
                EntityKind::Place => 15,
                EntityKind::Area => 11,
                _ => unreachable!(),
            };
            let expected = DEFAULT_IMPORTANCE_BASE_UNITS - rank * IMPORTANCE_RANK_STEP;
            assert_eq!(core.candidate_importance(id, &rows), Some(expected));
            assert_eq!(core.record(id, &rows).unwrap().importance, f64::from(expected) * IMP_UNIT);
        }
    }
}

#[test]
fn linked_fallback_can_overtake_a_wiki_score_with_the_raster_tie_break() {
    use crate::constants::{
        DEFAULT_IMPORTANCE_BASE_UNITS, IMPORTANCE_RANK_FLAG, IMPORTANCE_RANK_STEP, IMPORTANCE_RASTER_BITS, IMP_UNIT,
    };
    let tmp = TempDir::new("linked-importance");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    f.boundary("Competing Wiki", 8, [-2., -2., 0., 0.]);
    f.boundary("Higher Wiki", 8, [0., 0., 2., 2.]);
    f.boundary("Linked Rank", 8, [3., 3., 4., 4.]);
    let geo = f.load(&set);
    let rank = 16;
    let fallback = DEFAULT_IMPORTANCE_BASE_UNITS - rank * IMPORTANCE_RANK_STEP;
    let write = |name: &str, values: &[u32]| {
        fs::write(set.join(name), query_server::side_blocks::encode(values)).unwrap()
    };
    write("admin_imp.bin", &[fallback + 10, fallback + 30, IMPORTANCE_RANK_FLAG | rank]);
    write("admin_raster.host", &[((rank + 1) << IMPORTANCE_RASTER_BITS) | 20; 3]);
    for profile in [Profile::Full, Profile::Immich] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &out, profile,
                   &BuildOpts::new(tmp.0.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let rows = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let extra = if profile == Profile::Full { [20, 30, 20] } else { [10, 30, 0] };
        for id in 0..core.entities.len() {
            let entity = core.entities.get(id).unwrap();
            let expected = fallback + extra[entity.record() as usize];
            assert_eq!(core.candidate_importance(id, &rows), Some(expected));
            assert_eq!(core.record(id, &rows).unwrap().importance, f64::from(expected) * IMP_UNIT);
        }
    }
}

#[test]
fn ranking_reads_only_eligible_records_and_returns_the_resolved_importance() {
    let tmp = TempDir::new("ranking-fields");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    let country = f.boundary("Canada", 2, [-2., -2., 2., 2.]);
    f.country(country, *b"CA");
    f.place("Village", 1, 1., 1.);
    f.poi("Store", 1., 1., 0);
    f.poi("", 1., 1., 0);
    let geo = f.load(&set);
    fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&[123, 456])).unwrap();
    for profile in [Profile::Full, Profile::Immich] {
        let out = tmp.0.join(profile.as_str());
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            profile,
            &BuildOpts::new(tmp.0.join("runs")),
        )
        .unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        for id in 0..=core.entities.len() {
            let expected =
                core.record(id, &records).map(|r| (r.importance / crate::constants::IMP_UNIT).round() as u32);
            assert_eq!(core.candidate_importance(id, &records), expected);
        }
    }
}

#[test]
fn batch_ranking_preserves_input_order_and_missing_records() {
    let tmp = TempDir::new("batch-ranking");
    let set = tmp.0.join("dataset");
    let mut f = Geo::default();
    for i in 0..400 {
        f.poi(&format!("Store {i}"), 1., 1., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Full,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
    let ids = (0..402).rev().chain([17, 18, 17]).collect::<Vec<_>>();
    for batch in [&ids[..], &ids[..1], &[]] {
        let mut found = Vec::new();
        core.rank_candidates(batch, &records, |id, score| found.push((id, score)));
        assert_eq!(
            found,
            batch.iter().filter_map(|&id| Some((id, core.candidate_importance(id, &records)?))).collect::<Vec<_>>()
        );
    }
}

#[test]
fn core_terms_follow_the_selected_name_tier() {
    let tmp = TempDir::new("name-tiers");
    let out = tmp.0.join("index");
    let opts = BuildOpts::new(tmp.0.join("runs"));
    for names in ["all", "en"] {
        let set = tmp.0.join(names);
        let mut g = Geo::default();
        let city = g.place("Mainville", 0, 0.4, 0.4);
        let poi = g.poi("Main Hall", 0.6, 0.6, 0);
        if names == "all" {
            g.place_tags(city, &[("alt_name", "Oldville"), ("name:en", "Englishville"), ("ref", "MAINREF")]);
            g.poi_tags(poi, &[("alt_name", "Oldhall"), ("name:en", "English Hall")]);
        } else {
            g.place_tags(city, &[("name:en", "Englishville"), ("ref", "MAINREF")]);
            g.poi_tags(poi, &[("name:en", "English Hall")]);
        }
        let geo = g.load(&set);
        let stamps = crate::dataset::core_stamps(&set).unwrap();
        build_core(&geo, &stamps, &set, &out, Profile::Immich, &opts).unwrap();
        let core = crate::dataset::read_core(&set, &out, Profile::Immich).unwrap();
        for term in ["mainville", "main hall", "englishville", "english hall", "mainref"] {
            assert!(!core.terms.exact(TermKind::Word, term).is_empty(), "{names}: {term}");
        }
        for term in ["oldville", "oldhall"] {
            assert_eq!(core.terms.exact(TermKind::Word, term).is_empty(), names == "en", "{names}: {term}");
        }
    }
    assert!(crate::dataset::read_core(&tmp.0.join("all"), &out, Profile::Immich).is_err());
}

#[test]
fn capped_completions_keep_the_common_spelling() {
    let tmp = TempDir::new("common-completion");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for name in ["Parka", "Parks", "Parks", "Parks"] {
        f.poi(name, 1., 1., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    for found in [
        core.terms.prefix(TermKind::Word, "par", 1),
        core.terms.fuzzy(TermKind::Word, "park", Fuzz { edits: 1, anchor: 1 }, 1),
    ] {
        assert_eq!(found[0].word, "parks");
    }
}

#[test]
fn full_importance_uses_the_raster_at_the_boundary_and_the_linked_nodes_rank() {
    use crate::constants::{IMPORTANCE_RANK_FLAG, IMPORTANCE_RASTER_BITS, IMP_UNIT};
    use crate::index::entities::EntityRef;
    let tmp = TempDir::new("linked-importance");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let slot = f.boundary("Test City", 10, [0., 0., 1., 1.]);
    let label = f.place("Test City", 0, 0.5, 0.5);
    f.claim(slot, label);
    f.poi("Booked", 0.5, 0.5, 0);
    let geo = f.load(&set);
    for (file, value) in
        [("admin_imp.bin", IMPORTANCE_RANK_FLAG | 16), ("admin_raster.host", (17 << IMPORTANCE_RASTER_BITS) | 1234), ("place_raster.host", 8912), ("poi_imp.bin", 123456), ("poi_raster.host", 100)]
    {
        fs::write(set.join(file), query_server::side_blocks::encode(&[value])).unwrap();
    }
    let area = EntityRef::new(EntityKind::Area, slot).unwrap();
    for profile in [Profile::Full, Profile::Immich] {
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &tmp.0,
            profile,
            &BuildOpts::new(tmp.0.join("runs")),
        )
        .unwrap();
        let core = CoreIndex::open(&tmp.0).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let row = records.read(area).unwrap();
        let rank = row.rank_search.min(query_server::PLACE_NODE_SEARCH_RANK[0]);
        let raster = if profile == Profile::Full { 1234. } else { 0. };
        let want = (f64::from(crate::model::default_importance_units(rank)) + raster) * IMP_UNIT;
        assert!((row.importance - want).abs() <= IMP_UNIT, "{row:?} {want}");
        assert_eq!(records.read(EntityRef::new(EntityKind::Poi, 0).unwrap()).unwrap().importance, 123456. * IMP_UNIT);
    }
}

#[test]
fn only_full_records_expose_the_host_poi_main_tag() {
    use crate::index::entities::EntityRef;
    let tmp = TempDir::new("poi-main-tag");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Company", 1., 1., 0);
    let geo = f.load(&set);
    crate::index::street_tests::string_blob(&set.join("poi_class_names.host"), &["office=company"]);
    fs::write(set.join("poi_classes.host"), query_server::side_blocks::encode(&[0])).unwrap();
    for profile in [Profile::Full, Profile::Immich] {
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &tmp.0,
            profile,
            &BuildOpts::new(tmp.0.join("runs")),
        )
        .unwrap();
        let core = CoreIndex::open(&tmp.0).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        let row = records.read(EntityRef::new(EntityKind::Poi, 0).unwrap()).unwrap();
        assert_eq!(row.category.class == "office" && row.category.typ == "company", profile == Profile::Full);
    }
}

#[test]
fn full_records_refuse_a_class_name_table_that_does_not_read() {
    let tmp = TempDir::new("poi-class-names-damaged");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Company", 1., 1., 0);
    let geo = f.load(&set);
    let names = set.join("poi_class_names.host");
    crate::index::street_tests::string_blob(&names, &["office=company"]);
    fs::write(set.join("poi_classes.host"), query_server::side_blocks::encode(&[0])).unwrap();
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamps, &set, &tmp.0, Profile::Full, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    assert!(CoreRecords::for_index(&geo, &set, &core).is_ok());
    // So small a column has no dictionary: its first byte is its one frame's.
    let mut bytes = fs::read(&names).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&names, bytes).unwrap();
    assert!(CoreRecords::for_index(&geo, &set, &core).is_err());
}

#[test]
fn compact_routes_rank_completions_by_individual_key_count_with_a_bounded_prefix_scan() {
    use crate::constants::PREFIX_SCAN_KEYS;
    use crate::index::dictionary::HEADER_READS;
    let tmp = TempDir::new("common-routes");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..=PREFIX_SCAN_KEYS {
        f.poi(&format!("Zzroute{i:03}"), 1., 1., 0);
    }
    for _ in 0..3 {
        f.poi("Zzroute095", 1., 1., 0);
    }
    for _ in 0..6 {
        f.poi(&format!("Zzroute{PREFIX_SCAN_KEYS:03}"), 1., 1., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    HEADER_READS.with(|n| n.set(0));
    let terms = core.terms.prefix(TermKind::Word, "zzroute", 1);
    assert_eq!(terms.iter().map(|t| (t.token.as_str(), t.count)).collect::<Vec<_>>(), [("zzroute095", 4)]);
    assert!(HEADER_READS.with(|n| n.get()) <= PREFIX_SCAN_KEYS + 1);
    let fuzzy = core.terms.fuzzy(TermKind::Word, "zzroute096", Fuzz { edits: 1, anchor: 7 }, 1);
    assert_eq!(fuzzy.iter().map(|t| t.token.as_str()).collect::<Vec<_>>(), ["zzroute095"]);
}

#[test]
fn a_prefix_range_reads_at_most_its_key_cap() {
    use crate::constants::PREFIX_RANGE_SCAN_KEYS;
    use crate::index::dictionary::HEADER_READS;
    let tmp = TempDir::new("range-cap");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..=PREFIX_RANGE_SCAN_KEYS {
        f.poi(&format!("Zzrange{i:05}"), 1., 1., 0);
    }
    for _ in 0..3 {
        f.poi("Zzrange00095", 1., 1., 0);
    }
    // The heaviest completion is the first key past the cap.
    for _ in 0..6 {
        f.poi(&format!("Zzrange{PREFIX_RANGE_SCAN_KEYS:05}"), 1., 1., 0);
    }
    let geo = f.load(&set);
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &tmp.0,
        Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs")),
    )
    .unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    HEADER_READS.with(|n| n.set(0));
    let terms = core.terms.prefix_range(TermKind::Word, "zz", 1);
    assert_eq!(terms.iter().map(|t| (t.token.as_str(), t.count)).collect::<Vec<_>>(), [("zzrange00095", 4)]);
    assert!(HEADER_READS.with(|n| n.get()) <= PREFIX_RANGE_SCAN_KEYS + 1);
}

#[test]
fn compact_candidate_ranking_uses_the_same_linked_importance_as_the_result() {
    use crate::constants::IMP_UNIT;
    use crate::index::entities::EntityRef;
    let tmp = TempDir::new("candidate-linked-importance");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let mut slots = Vec::new();
    for i in 0..3 {
        let name = format!("Test City {i}");
        let slot = f.boundary(&name, 10, [0., 0., 1., 1.]);
        let node = f.place(&name, 0, 0.5, 0.5);
        f.claim(slot, node);
        slots.push(slot);
    }
    let geo = f.load(&set);
    for (file, values) in
        [("place_imp.bin", [200, 100, 0]), ("admin_imp.bin", [200, 200, crate::constants::IMPORTANCE_RANK_FLAG | 16]), ("admin_raster.host", [0, 0, (17 << crate::constants::IMPORTANCE_RASTER_BITS) | 1000])]
    {
        fs::write(set.join(file), query_server::side_blocks::encode(&values)).unwrap();
    }
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            profile,
            &BuildOpts::new(tmp.0.join("runs")),
        )
        .unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
        for (i, slot) in slots.iter().enumerate() {
            let area = EntityRef::new(EntityKind::Area, *slot).unwrap();
            let id = (0..core.entities.len()).find(|&id| core.entities.get(id) == Some(area)).unwrap();
            let score = (core.record(id, &records).unwrap().importance / IMP_UNIT).round() as u32;
            if i < 2 {
                assert_eq!(score, 200);
            }
            assert_eq!(core.candidate_importance(id, &records), Some(score));
        }
    }
}


#[test]
fn a_place_node_on_a_shared_boundary_vertex_keeps_its_scalar_membership() {
    use query_server::{AdminPoint, AdminScan, PlaceFeature, RankedCells};

    let tmp = TempDir::new("shared-vertex");
    let mut f = Geo::default();
    let west = f.shaped_boundary("West", 8, &[(1., 0.), (1., 1.), (1.5, 1.), (2., 1.), (2., 0.), (1., 0.)], &[]);
    let east = f.shaped_boundary("East", 8, &[(1., 1.), (1., 2.), (2., 2.), (2., 1.), (1.5, 1.), (1., 1.)], &[]);
    let node = f.place("Marker", 1, 1.5, 1.);
    let geo = f.load(&tmp.0);
    let marker = geo.place_node_record(node).unwrap();
    let point = AdminPoint::new(marker.lat.into(), marker.lng.into()).e7();
    let (lat, lon) = point.degrees();
    let expected: Vec<_> = geo.ranked_at(lat, lon).into_iter().map(|p| p.slot).collect();
    assert_eq!(expected.len(), 1);
    assert!([east, west].contains(&expected[0]));
    let cell = query_server::cell_id_at_level(lat, lon, geo.admin_cell_level);
    let mut visited = false;
    RankedCells::new(&geo).for_each(cell, &[point], |rows, ranked| {
        assert_eq!(rows, [0]);
        let slots: Vec<_> = ranked.iter().map(|p| p.slot).collect();
        assert_eq!(slots, expected);
        let mut scan = AdminScan::new(&geo, lat, lon);
        scan.confirm_members(&slots);
        let confirmed = geo.find_admin_in(&mut scan, PlaceFeature::Point(lat, lon));
        assert_eq!(confirmed.ranked.iter().map(|p| p.slot).collect::<Vec<_>>(), expected);
        visited = true;
    });
    assert!(visited);
}

#[test]
fn exported_chains_keep_nested_peers_and_skip_ineligible_rows() {
    let tmp = TempDir::new("export-chains");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let outer = f.boundary("Outer", 8, [1., 1., 4., 4.]);
    let inner = f.boundary("Inner", 8, [2., 2., 3., 3.]);
    let skipped = f.boundary("Unranked", 6, [1., 1., 4., 4.]);
    f.area_rank(skipped, 0);
    let label = f.place("Label", 1, 2.5, 2.5);
    f.claim(inner, label);
    f.poi("Inside", 2.5, 2.5, 1);
    f.poi("Outside", 0., 0., 1);
    let ring = f.poi("Second ring", 2.5, 2.5, 1);
    f.classify_poi(ring, 1, 1, query_server::POI_FLAG_SECONDARY_RING);
    let geo = f.load(&set);
    let points: Vec<_> =
        (0..101).map(|i| query_server::AdminPoint::new(2.5, 2.0 + (i as f64 - 50.) / 100000.).e7()).collect();
    let mut seen = vec![false; points.len()];
    let cell = query_server::cell_id_at_level(2.5, 2., geo.admin_cell_level);
    query_server::RankedCells::new(&geo).for_each(cell, &points, |rows, ranked| {
        for &row in rows {
            let (lat, lng) = points[row].degrees();
            assert_eq!(
                ranked.iter().map(|p| p.slot).collect::<Vec<_>>(),
                geo.ranked_at(lat, lng).iter().map(|p| p.slot).collect::<Vec<_>>()
            );
            seen[row] = true;
        }
    });
    assert!(seen.iter().all(|v| *v));
    let build = |name: &str| {
        let out = tmp.0.join(name);
        build_core(
            &geo,
            &crate::dataset::core_stamps(&set).unwrap(),
            &set,
            &out,
            Profile::Immich,
            &BuildOpts::for_index(&out),
        )
        .unwrap();
        crate::constants::CORE_FILES.iter().map(|f| fs::read(out.join(f)).unwrap()).collect::<Vec<_>>()
    };
    let expected = build("computed");
    let poi = tmp.0.join("poi");
    let all = poi.join("all");
    fs::create_dir_all(&all).unwrap();
    fs::hard_link(set.join("poi_records.bin"), all.join("poi_records.bin")).unwrap();
    for split in [false, true] {
        let mut first = Vec::new();
        for threads in [1, 4] {
            let out = tmp.0.join(format!("export-{split}-{threads}"));
            crate::build::chain_export::export(
                f.load(&tmp.0.join(format!("geometry-{split}-{threads}"))),
                &poi,
                &out,
                None,
                &["none", "all"],
                split,
                threads,
            )
            .unwrap();
            let base = if split { out.join("all") } else { out.clone() };
            if split {
                for file in ["search_chains.bin", "place_chains.bin", "admin_chains.bin"] {
                    assert_eq!(fs::read(out.join("none").join(file)).unwrap(), fs::read(base.join(file)).unwrap());
                }
            }
            let mut files = Vec::new();
            for file in crate::constants::CORE_CHAIN_FILES.into_iter().chain([crate::constants::CHAIN_DICTIONARY]) {
                let source = if !split && file == "poi_chains.bin" { &all } else { &base };
                files.push(fs::read(source.join(file)).unwrap());
                fs::copy(source.join(file), set.join(file)).unwrap();
            }
            let dict = fs::read(set.join(crate::constants::CHAIN_DICTIONARY)).unwrap();
            let mut tuples = Vec::new();
            let mut offset = 0;
            while offset < dict.len() {
                let count = crate::varint::try_get(&dict, &mut offset).unwrap();
                tuples
                    .push((0..count).map(|_| crate::varint::try_get(&dict, &mut offset).unwrap()).collect::<Vec<_>>());
            }
            let ids = crate::build::sources::side(&set.join("poi_chains.bin"), 3).unwrap().unwrap();
            assert_eq!(tuples[ids.get(0).unwrap() as usize], [u64::from(outer), u64::from(inner)]);
            assert!(tuples[ids.get(1).unwrap() as usize].is_empty());
            assert_eq!(ids.get(2), Some(query_server::NO_DATA));
            assert_eq!(expected, build(&format!("shipped-{split}-{threads}")));
            if threads == 1 {
                first = files;
            } else {
                assert_eq!(first, files);
            }
        }
    }
}

#[test]
fn another_modes_place_rows_take_the_chain_set_of_the_boundaries_with_their_own_place_column() {
    use crate::build::chain_export::{export, OwnPlaces};
    use crate::constants::{CHAIN_DICTIONARY, CORE_CHAIN_FILES, CORE_FILES};
    let tmp = TempDir::new("export-own-places");
    // The admin dir's rows are the full dir's less the places its mode leaves out.
    let fixture = |every_place: bool| {
        let mut f = Geo::default();
        f.boundary("Outer", 8, [1., 1., 4., 4.]);
        f.boundary("Inner", 8, [2., 2., 3., 3.]);
        f.poi("Inside", 2.5, 2.5, 1);
        if every_place {
            f.place("Meadow", 1, 1.5, 1.5);
        }
        f.place("Middle", 1, 2.5, 2.5);
        f
    };
    let (full, own) = (fixture(true), fixture(false));
    let own_set = tmp.0.join("admin");
    let own_geo = own.load(&own_set);
    let poi = tmp.0.join("poi");
    fs::create_dir_all(poi.join("all")).unwrap();
    fs::hard_link(own_set.join("poi_records.bin"), poi.join("all").join("poi_records.bin")).unwrap();
    let build = |name: &str| {
        let out = tmp.0.join(name);
        let stamps = crate::dataset::core_stamps(&own_set).unwrap();
        build_core(&own_geo, &stamps, &own_set, &out, Profile::Immich, &BuildOpts::for_index(&out)).unwrap();
        CORE_FILES.iter().map(|f| fs::read(out.join(f)).unwrap()).collect::<Vec<_>>()
    };
    let computed = build("computed");
    let (alone, chains, own_chains) = (tmp.0.join("alone"), tmp.0.join("chains"), tmp.0.join("admin-chains"));
    let tiers = ["none", "all"];
    export(full.load(&tmp.0.join("full-alone")), &poi, &alone, None, &tiers, true, 1).unwrap();
    let own_places = OwnPlaces { geo: &own_geo, out: &own_chains };
    export(full.load(&tmp.0.join("full")), &poi, &chains, Some(own_places), &tiers, true, 4).unwrap();

    let read = |dir: &std::path::Path, file: &str| fs::read(dir.join(file)).ok();
    let [place, ..] = CORE_CHAIN_FILES;
    for tier in tiers {
        for file in CORE_CHAIN_FILES.into_iter().chain([CHAIN_DICTIONARY]) {
            assert_eq!(read(&chains.join(tier), file), read(&alone.join(tier), file), "{tier}/{file}");
            if file != place {
                assert_eq!(read(&own_chains.join(tier), file), read(&chains.join(tier), file), "{tier}/{file}");
            }
        }
        assert_eq!(read(&own_chains.join(tier), place), read(&own_chains.join("all"), place), "{tier}");
    }
    let column = |dir: &std::path::Path, rows| crate::build::sources::side(&dir.join("all").join(place), rows).unwrap().unwrap();
    let (rows, own_rows) = (column(&chains, 2), column(&own_chains, 1));
    assert_ne!(rows.get(0), rows.get(1));
    assert_eq!(own_rows.get(0), rows.get(1));

    for file in CORE_CHAIN_FILES.into_iter().chain([CHAIN_DICTIONARY]) {
        fs::copy(own_chains.join("all").join(file), own_set.join(file)).unwrap();
    }
    assert_eq!(build("shipped"), computed);
}

/// PlaceNode types (PLACE_NODE_FIELDS) of the places a photo can be taken at outside any
/// settlement, with a name of each.
const SMALL_PLACES: [(u8, &str, &str); 3] =
    [(7, "locality", "Meadow"), (8, "isolated_dwelling", "Cottage"), (9, "farm", "Hillside Farm")];

/// Wikipedia importance (in IMP_UNITs) of the place nodes and of the POIs of a name.
#[derive(Default)]
struct WellKnown<'a> {
    places: &'a [(&'a str, u32)],
    pois: &'a [(&'a str, u32)],
}

/// Each engine's top answer (name, type) to each query.
type Tops = Vec<(&'static str, String, Option<(String, String)>)>;

/// The top answer (name, type) to each of `queries` of each immich engine over `world`, whose
/// place nodes and POIs `well_known` names have that importance: the core and the format 3
/// index a device builds, which takes no importance file.
fn immich_tops(
    tag: &str,
    world: Geo,
    well_known: WellKnown,
    queries: &[&str],
) -> Tops {
    let tmp = TempDir::new(tag);
    let set = tmp.0.join("set");
    let geo = world.load(&set);
    let wiki = |known: &[(&str, u32)], name_id: u32| {
        let name = geo.get_string(name_id);
        known.iter().find(|(known, _)| *known == name).map_or(0, |&(_, units)| units)
    };
    let places: Vec<_> = (0..geo.place_node_count())
        .map(|id| wiki(well_known.places, geo.place_node_record(id).unwrap().name_id))
        .collect();
    fs::write(set.join("place_imp.bin"), query_server::side_blocks::encode(&places)).unwrap();
    let pois: Vec<_> = (0..).map_while(|id| geo.poi_record(id)).map(|p| wiki(well_known.pois, p.name_id)).collect();
    fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&pois)).unwrap();
    let core = tmp.0.join("core");
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    build_core(&geo, &stamps, &set, &core, Profile::Immich, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&core).unwrap();
    let core = crate::query::exec::CoreSearch::new(&core, &geo, &set).unwrap();
    let v2 = tmp.0.join("v2");
    crate::fixture::build_search(&geo, &v2, None);
    let v2 = crate::reader::SearchIndex::open(&geo, &v2, None, None).unwrap();
    let v2 = crate::query::Searcher::new(&v2);
    let mut tops = Vec::new();
    for &q in queries {
        let answer = core.search(&crate::profile::SearchRequest::new(q, Profile::Immich)).unwrap();
        let top = answer.results.first().map(|r| (r.result.name.to_string(), r.result.category.typ.to_string()));
        tops.push(("core", q.to_string(), top));
        tops.push(("format 3", q.to_string(), v2.search(q, 5).0.into_iter().next().map(|r| (r.name, r.typ))));
    }
    tops
}

/// Each query's top answer in each engine, in immich_tops' order: a name and its type in the
/// core and in format 3.
fn in_both_immich_engines(queries: &[(&str, &str, [&str; 2])]) -> Tops {
    let mut tops = Vec::new();
    for &(q, name, types) in queries {
        for (engine, typ) in ["core", "format 3"].into_iter().zip(types) {
            tops.push((engine, q.to_string(), Some((name.to_string(), typ.to_string()))));
        }
    }
    tops
}

#[test]
fn both_immich_engines_answer_a_locality_a_dwelling_and_a_farm_by_name() {
    let mut f = Geo::default();
    f.place("Town", 1, 50., 14.);
    for (lat, (typ, _, name)) in (1..).map(|k| 50. + 0.1 * k as f32).zip(SMALL_PLACES) {
        f.place(name, typ, lat, 14.);
    }
    let types: Vec<_> = SMALL_PLACES.iter().map(|&(typ, field, _)| (typ, field)).collect();
    let fields = crate::constants::SMALL_PLACE_TYPES.map(|t| (t, crate::model::PLACE_NODE_TYPES[t as usize]));
    assert_eq!(fields.collect::<Vec<_>>(), types);
    let names: Vec<_> = SMALL_PLACES.iter().map(|&(_, _, name)| name).collect();
    let expected: Vec<_> = SMALL_PLACES.iter().map(|&(_, typ, name)| (name, name, [typ; 2])).collect();
    let found = immich_tops("small-places", f, WellKnown::default(), &names);
    assert_eq!(found, in_both_immich_engines(&expected));
}

#[test]
fn a_small_place_never_takes_the_top_from_a_well_known_place_a_query_misspells_or_completes() {
    // Las Vegas, as important as a city known the world over, and in Teruel, Spain, a small place
    // spelled as the city misspelled and another named as the city's last word.
    const WELL_KNOWN_UNITS: u32 = 450_000_000;
    let queries = ["Las Vagas", "Vegas", "Las Vagas, Spain", "Las Vagas, Teruel", "Vegas, Teruel"];
    let (mut found, mut expected) = (Vec::new(), Vec::new());
    for (typ, field, _) in SMALL_PLACES {
        let mut f = Geo::default();
        let us = f.boundary("United States", 2, [30., -120., 40., -100.]);
        f.country(us, *b"US");
        f.place("Las Vegas", 0, 36.17, -115.15);
        let spain = f.boundary("Spain", 2, [36., -10., 44., 4.]);
        f.country(spain, *b"ES");
        f.boundary("Teruel", 6, [40., -2., 41., 0.]);
        f.place("Las Vagas", typ, 40.82, -0.96);
        f.place("Vegas", typ, 40.52, -0.46);
        let well_known = WellKnown { places: &[("Las Vegas", WELL_KNOWN_UNITS)], ..WellKnown::default() };
        found.push((field, immich_tops(&format!("small-place-rank-{typ}"), f, well_known, &queries)));
        let tops = in_both_immich_engines(&[
            (queries[0], "Las Vegas", ["city"; 2]),
            (queries[1], "Las Vegas", ["city"; 2]),
            (queries[2], "Las Vagas", [field; 2]),
            (queries[3], "Las Vagas", [field; 2]),
            (queries[4], "Vegas", [field; 2]),
        ]);
        expected.push((field, tops));
    }
    assert_eq!(found, expected);
}

#[test]
fn the_core_answers_a_small_place_named_with_its_area_where_a_well_known_place_of_a_near_name_lies() {
    // Las Vegas, as important as a city known the world over, and a small place in its county
    // spelled as the city misspelled. Format 3 weighs a misspelling against importance in one
    // score, so there the city leads whatever area the query names.
    const WELL_KNOWN_UNITS: u32 = 450_000_000;
    let queries = ["Las Vagas, Clark County", "Las Vagas"];
    let (mut found, mut expected) = (Vec::new(), Vec::new());
    for (typ, field, _) in SMALL_PLACES {
        let mut f = Geo::default();
        let us = f.boundary("United States", 2, [30., -120., 40., -100.]);
        f.country(us, *b"US");
        f.boundary("Clark County", 6, [35., -116., 37., -114.]);
        f.place("Las Vegas", 0, 36.17, -115.15);
        f.place("Las Vagas", typ, 35.5, -114.5);
        let well_known = WellKnown { places: &[("Las Vegas", WELL_KNOWN_UNITS)], ..WellKnown::default() };
        let tops = immich_tops(&format!("small-place-in-the-area-{typ}"), f, well_known, &queries);
        found.push((field, tops.into_iter().filter(|(engine, ..)| *engine == "core").collect::<Vec<_>>()));
        let tops =
            in_both_immich_engines(&[(queries[0], "Las Vagas", [field; 2]), (queries[1], "Las Vegas", ["city"; 2])]);
        expected.push((field, tops.into_iter().filter(|(engine, ..)| *engine == "core").collect()));
    }
    assert_eq!(found, expected);
}

#[test]
fn a_small_place_never_takes_the_top_from_a_landmark_an_area_or_a_settlement_of_its_name() {
    // A landmark of the fame Nominatim gives Machu Picchu (format 3: the builder's highest POI
    // importance), a county and a hamlet in a state, and a small place of each one's name, beside
    // the landmark, inside the county and in the hamlet's state.
    const LANDMARK_UNITS: u32 = 400_000_000;
    const HAMLET_NODE: u8 = 4;
    let queries = ["Machu Picchu", "Teruel", "La Libertad, Tamaulipas"];
    let (mut found, mut expected) = (Vec::new(), Vec::new());
    for (typ, field, _) in SMALL_PLACES {
        let mut f = Geo::default();
        let peru = f.boundary("Peru", 2, [-14., -73., -13., -72.]);
        f.country(peru, *b"PE");
        f.place("Machu Picchu", typ, -13.17, -72.53);
        f.poi("Machu Picchu", -13.16, -72.55, u8::MAX);
        let spain = f.boundary("Spain", 2, [36., -10., 44., 4.]);
        f.country(spain, *b"ES");
        f.boundary("Teruel", 6, [40., -2., 41., 0.]);
        f.place("Teruel", typ, 40.5, -1.);
        let mexico = f.boundary("Mexico", 2, [20., -100., 26., -97.]);
        f.country(mexico, *b"MX");
        f.boundary("Tamaulipas", 4, [22., -100., 26., -97.]);
        f.place("La Libertad", typ, 24.14, -98.26);
        f.place("La Libertad", HAMLET_NODE, 23.14, -99.15);
        let tag = format!("small-place-namesakes-{typ}");
        let well_known = WellKnown { pois: &[("Machu Picchu", LANDMARK_UNITS)], ..WellKnown::default() };
        found.push((field, immich_tops(&tag, f, well_known, &queries)));
        let tops = in_both_immich_engines(&[
            (queries[0], "Machu Picchu", ["unknown"; 2]),
            (queries[1], "Teruel", ["administrative", "admin6"]),
            (queries[2], "La Libertad", ["hamlet"; 2]),
        ]);
        expected.push((field, tops));
    }
    assert_eq!(found, expected);
}

#[test]
fn only_full_search_indexes_squares_and_boroughs() {
    let tmp = TempDir::new("place-types");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Town", 1, 50., 14.);
    for (typ, name) in (7..).zip(["Meadow", "Cottage", "Farm", "Square", "Borough"]) {
        f.place(name, typ, 50., 14.);
    }
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    for (profile, expected) in [(Profile::Full, 6), (Profile::Immich, 4)] {
        let mut first = None;
        for threads in [1, 4, 16] {
            let out = tmp.0.join(format!("{expected}-{threads}"));
            let opts = BuildOpts { threads, ..BuildOpts::for_index(&out) };
            build_core(&geo, &stamps, &set, &out, profile, &opts).unwrap();
            assert_eq!(CoreIndex::open(&out).unwrap().entities.len(), expected);
            let bytes: Vec<_> = crate::constants::CORE_FILES.iter().map(|f| fs::read(out.join(f)).unwrap()).collect();
            if let Some(reference) = &first {
                assert_eq!(&bytes, reference);
            } else {
                first = Some(bytes);
            }
        }
    }
    let out = tmp.0.join("v2");
    crate::fixture::build_search(&geo, &out, None);
    let index = crate::reader::SearchIndex::open(&geo, &out, None, None).unwrap();
    let search = crate::query::Searcher::new(&index);
    for name in ["Square", "Borough"] {
        assert!(search.search(name, 5).0.is_empty(), "{name}");
    }
}

#[test]
fn both_address_vectors_reuse_geographic_rows_of_a_frequent_name() {
    let tmp = TempDir::new("geographic-postings");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.boundary("Maple", 8, [0., 0., 1., 1.]);
    for i in 0..crate::constants::SKIP_EVERY {
        f.poi("Maple", 0.5, (i as f32) / 1000., 0);
    }
    let geo = f.load(&set);
    let index = tmp.0.join("index");
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &index,
        Profile::Full,
        &BuildOpts::new(tmp.0.join("tmp")),
    )
    .unwrap();
    let core = CoreIndex::open(&index).unwrap();
    let ranges = || core.address_words().ranges("maple").to_vec();
    let first = ranges();
    assert!(!first.is_empty());
    super::entities::ROW_LOOKUPS.with(|n| n.set(0));
    assert_eq!(ranges(), first);
    assert_eq!(super::entities::ROW_LOOKUPS.with(|n| n.get()), 0);
}

#[cfg(target_os = "linux")]
#[test]
fn only_the_device_profile_turns_off_dictionary_read_ahead() {
    let tmp = TempDir::new("paging");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Town", 1, 50., 14.);
    let geo = f.load(&set);
    let stamps = crate::dataset::core_stamps(&set).unwrap();
    for (profile, sparse) in [(Profile::Immich, true), (Profile::Full, false)] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &stamps, &set, &out, profile, &BuildOpts::for_index(&out)).unwrap();
        let _core = CoreIndex::open(&out).unwrap();
        let maps = fs::read_to_string("/proc/self/smaps").unwrap();
        for name in ["core.fst", "core.post", "core.pfx.fst", "core.pfx"] {
            let path = out.join(name);
            if fs::metadata(&path).unwrap().len() == 0 {
                continue;
            }
            let mut lines = maps.lines().skip_while(|l| !l.ends_with(path.to_str().unwrap()));
            assert!(lines.next().is_some(), "{profile:?} {name} is not mapped");
            let flags = lines.find(|l| l.starts_with("VmFlags:")).unwrap();
            assert_eq!(flags.split_whitespace().any(|flag| flag == "rr"), sparse, "{profile:?} {name}: {flags}");
        }
    }
}

fn maple_posting(core: &CoreIndex) -> super::PostingList<'_> {
    let term = core.terms.exact(TermKind::Partial, "maple").remove(0);
    core.terms.posting(term.postings[0]).unwrap()
}

#[test]
fn a_geographic_walk_decodes_each_entity_block_once() {
    let tmp = TempDir::new("geographic-walk-rows");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let n = 3 * crate::constants::ENTITY_BLOCK_ROWS;
    for i in 0..n {
        f.place("Maple", 4, 0.5, i as f32 / 1000.);
    }
    let geo = f.load(&set);
    let index = tmp.0.join("index");
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &index,
        Profile::Full,
        &BuildOpts::new(tmp.0.join("tmp")),
    )
    .unwrap();
    let core = CoreIndex::open(&index).unwrap();
    let list = maple_posting(&core);
    let expected: Vec<_> = list.ids().filter_map(|id| core.entities.get(id)).collect();
    assert_eq!(expected.len(), n as usize);
    super::entities::ROW_DELTAS.with(|d| d.set(0));
    assert_eq!(core.geographic_entities(list).collect::<Vec<_>>(), expected);
    let deltas = super::entities::ROW_DELTAS.with(|d| d.get());
    assert!(deltas < n as usize, "decoded {deltas} entity deltas for {n} rows");
}

#[test]
fn a_geographic_walk_finds_each_chain_end_moving_forward() {
    let tmp = TempDir::new("geographic-walk-chains");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let chains = 256;
    for i in 0..chains {
        let west = i as f32 / 100.;
        f.boundary(&format!("Ward {i}"), 8, [0., west, 0.004, west + 0.004]);
        f.place("Maple", 4, 0.002, west + 0.002);
        f.poi("Maple", 0.001, west + 0.001, 0);
        f.poi("Maple", 0.003, west + 0.003, 0);
    }
    let geo = f.load(&set);
    let index = tmp.0.join("index");
    build_core(
        &geo,
        &crate::dataset::core_stamps(&set).unwrap(),
        &set,
        &index,
        Profile::Full,
        &BuildOpts::new(tmp.0.join("tmp")),
    )
    .unwrap();
    let core = CoreIndex::open(&index).unwrap();
    let list = maple_posting(&core);
    assert!(list.df >= crate::constants::SKIP_EVERY);
    let places: Vec<_> =
        list.ids().filter_map(|id| core.entities.get(id)).filter(|e| e.kind() == EntityKind::Place).collect();
    assert_eq!(places.len(), chains);
    super::chains::CHAIN_PROBES.with(|n| n.set(0));
    assert_eq!(core.geographic_entities(list).collect::<Vec<_>>(), places);
    let probes = super::chains::CHAIN_PROBES.with(|n| n.get());
    assert!(probes <= 3 * chains, "read {probes} chain boundaries for {chains} chains");
}

#[test]
fn a_device_area_displays_the_exact_point_sampled_for_its_chain() {
    use crate::index::{entities::EntityRef, AREA_CENTRES};
    let tmp = TempDir::new("indexed-area-centres");
    let mut f = Geo::default();
    let a = f.boundary("First", 6, [0., 0., 0.6, 0.7]);
    f.boundary("Postal", 13, [1., 1., 2., 2.]);
    let b = f.boundary("Second", 8, [-1., -1., 1., 1.]);
    let geo = f.load(&tmp.0);
    let out = tmp.0.join("index");
    let stamps = crate::dataset::core_stamps(&tmp.0).unwrap();
    build_core(&geo, &stamps, &tmp.0, &out, Profile::Immich, &BuildOpts::for_index(&out)).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let records = CoreRecords::for_index(&geo, &tmp.0, &core).unwrap();
    AREA_CENTRES.with(|n| n.set(0));
    for slot in [a, b] {
        let id = (0..core.entities.len()).find(|&id| core.entities.get(id) == EntityRef::new(EntityKind::Area, slot)).unwrap();
        let p = core.record(id, &records).unwrap().point;
        assert_eq!(Some(p), geo.area_centre(&geo.admin_polygon(slot).unwrap()));
    }
    assert_eq!(AREA_CENTRES.with(|n| n.get()), 0);
}

#[test]
fn stored_description_memberships_include_unranked_and_postal_polygons_in_cell_order() {
    let tmp = TempDir::new("description-memberships");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let a = f.boundary("First", 8, [0., 0., 2., 2.]);
    let b = f.boundary("Peer", 8, [1., 1., 3., 3.]);
    let postal = f.boundary("1234", 13, [1., 1., 2., 2.]);
    let unranked = f.boundary("Country way", 2, [-2., -2., 3., 3.]);
    f.country(unranked, *b"XY");
    f.area_rank(unranked, 0);
    let shop = f.poi("Market", 1.5, 1.5, 1);
    f.place("Vertex", 1, 1., 1.);
    f.poi("Outside", -5., -6., 1);
    let geo = f.load(&set);
    let out = tmp.0.join("index");
    build_core(&geo, &crate::dataset::core_stamps(&set).unwrap(), &set, &out, Profile::Immich,
        &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let records = CoreRecords::for_index(&geo, &set, &core).unwrap();
    for id in 0..core.entities.len() {
        let e = core.entities.get(id).unwrap();
        let (lat, lng) = core.record(id, &records).unwrap().point;
        let p = query_server::AdminPoint::new(lat, lng);
        let (y, x) = p.degrees();
        let raw = geo.admin_index.ids(query_server::cell_id_at_level(y, x, geo.admin_cell_level));
        let expected: Vec<_> = raw.into_iter().filter_map(|entry| {
            let slot = entry & query_server::ID_MASK;
            let poly = geo.admin_polygon(slot)?;
            (entry & query_server::INTERIOR_FLAG != 0 || geo.admin_geometry.contains_once(&poly, p)).then_some(slot)
        }).collect();
        let node_point = (e.kind() != EntityKind::Area).then_some((lat, lng));
        assert_eq!(records.description_members(id, e, node_point, (lat, lng)), Some(expected.clone()));
        assert_eq!(records.description_members(id, e, node_point, (lat + 1., lng)), None);
        if e.kind() == EntityKind::Poi && e.record() == shop {
            for slot in [a, b, postal, unranked] { assert!(expected.contains(&slot)); }
        }
    }
}
