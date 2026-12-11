use super::{exec::CoreSearch, output::debug_line};
use crate::{
    build::{build_core, BuildOpts},
    dataset::core_stamps,
    fixture::{FieldCase, Geo, TempDir},
    index::entities::BBox,
    index::CoreIndex,
    profile::{Bias, Layer, MatchMode, Profile, SearchRequest, Viewbox},
};

#[test]
fn core_readings_filter_before_scoring_and_render_the_requested_profile() {
    let tmp = TempDir::new("core-answers");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 2., 3.]);
    f.country(us, *b"US");
    f.area_tags(us, &[("name", "United States"), ("name:de", "Vereinigte Staaten")]);
    f.boundary("Texas", 4, [0., 0., 1., 2.]);
    f.place_area("Austin", 1, [0.1, 0.1, 0.9, 1.9]);
    f.place_area("East End", 6, [0.5, 1.4, 0.7, 1.6]);
    for (lat, lon) in [(0.4, 0.5), (0.6, 1.5), (1.4, 1.4), (5., 5.)] {
        f.poi("Starbucks", lat, lon, 0);
    }
    let tokyo = f.place("Tokyo", 0, 7., 7.);
    f.place_tags(tokyo, &[("name", "東京"), ("name:de", "Tokio"), ("name:en", "Tokyo")]);
    f.poi("Tokyo", 10., 10., 255);
    f.place("Amsterdam", 0, 5., 6.);
    f.poi("Amsterdam", 8., 8., 255);
    f.poi("Main St", 5., 5., 0);
    f.poi("Main St", 10., 10., 0);
    let geo = f.load(&set);
    let wiki: Vec<_> = (0..geo.place_node_count())
        .map(|id| if geo.get_string(geo.place_node_record(id).unwrap().name_id) == "Tokyo" { 400_000_000 } else { 0 })
        .collect();
    std::fs::write(set.join("place_imp.bin"), query_server::side_blocks::encode(&wiki)).unwrap();
    for profile in [Profile::Immich, Profile::Full] {
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let index = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&index, &geo, &set).unwrap();
        let ask = |req: SearchRequest| {
            let answer = engine.search(&req).unwrap();
            debug_line(&req, &answer, 0.)["results"].as_array().unwrap().clone()
        };
        let req = |q| SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, profile) };
        let plain = ask(req("Tokyo"));
        assert!(plain[0]["latitude"].is_number());
        assert!(plain[0]["admin1name"].is_string());
        assert_eq!(plain[0]["type"], "city");
        assert_eq!(plain[0]["name"], if profile == Profile::Immich { "Tokyo" } else { "東京" });
        assert_eq!(ask(req("Amsterdam"))[0]["type"], "city");
        if profile == Profile::Immich {
            assert_eq!(plain[0]["country_code"], "\0\0");
        }
        assert_eq!(ask(SearchRequest { langs: vec!["de-AT".into()], ..req("Tokyo") })[0]["name"], "Tokio");
        let localized = ask(SearchRequest { langs: vec!["de-AT".into()], ..req("Starbucks, Austin Texas") });
        let country =
            if profile == Profile::Full { &localized[0]["address"]["country"] } else { &localized[0]["country"] };
        assert_eq!(country, "Vereinigte Staaten");
        assert_eq!(ask(req("Starbucks, Austin Texas")).len(), 2);
        assert!(ask(req("Starbucks, Austin Nonsense")).is_empty());
        assert_eq!(ask(req("United States"))[0]["name"], "United States");
        for (cc, layer, expected) in [(*b"us", Layer::Poi, 1), (*b"nl", Layer::Poi, 0), (*b"us", Layer::Address, 0)] {
            let found = ask(SearchRequest {
                countries: [cc].into(),
                layers: Some([layer].into()),
                viewbox: Some(Viewbox::Bounded(BBox { min_lat: 0., min_lon: 0., max_lat: 1., max_lon: 1. })),
                ..req("Starbucks")
            });
            assert_eq!(found.len(), expected);
        }
        let near = ask(SearchRequest { mode: MatchMode::Photon, bias: Some(Bias::at(10., 10.)), ..req("Main St") });
        assert_eq!(
            if profile == Profile::Immich {
                near[0]["latitude"].as_f64().unwrap()
            } else {
                near[0]["lat"].as_str().unwrap().parse().unwrap()
            },
            10.
        );
        assert!(!ask(SearchRequest { mode: MatchMode::Photon, ..req("Starbuks") }).is_empty());
        assert!(ask(req("Starbuks")).is_empty());
    }
}

#[test]
fn device_results_reuse_their_indexed_point_memberships() {
    use super::output::CONFIRMED_CHAINS;
    let tmp = TempDir::new("point-memberships");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("United States", 2, [0., 0., 2., 2.]);
    f.country(country, *b"US");
    f.boundary("Texas", 4, [0., 0., 2., 2.]);
    f.boundary("Travis County", 6, [0., 0., 2., 2.]);
    f.place_area("Austin", 1, [0.25, 0.25, 1.75, 1.75]);
    f.place_area("West End", 4, [0.5, 0.5, 1.5, 1.5]);
    let postal = f.boundary("78701", 13, [0.75, 0.75, 1.25, 1.25]);
    f.country(postal, *b"US");
    f.poi("Depot", 1., 1., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    CONFIRMED_CHAINS.with(|n| n.set(0));
    let req = SearchRequest::new("Depot", profile);
    let found = engine.search(&req).unwrap();
    assert_eq!(found.results[0].immich.country, "United States");
    assert_eq!(CONFIRMED_CHAINS.with(|n| n.get()), 1);
    let hit = &found.results[0];
    let id = (0..index.entities.len()).find(|&id| index.entities.get(id) == hit.result.target.entity()).unwrap();
    let records = crate::build::sources::CoreRecords::open(&geo, &set).unwrap();
    let scan = super::output::describe(
        &records, None, &Default::default(), &req, hit.result.clone(), Some((&index.chains, id)),
    );
    assert_eq!(hit.full.address, scan.full.address);
    assert_eq!(hit.full.display_name, scan.full.display_name);
    for (key, value) in [
        ("suburb", "West End"), ("city", "Austin"), ("county", "Travis County"),
        ("state", "Texas"), ("postcode", "78701"), ("country", "United States"),
    ] {
        assert_eq!(hit.full.address.get(key), Some(value), "{key}");
    }
}

#[test]
fn filtered_twenty_thousand_row_posting_matches_an_exhaustive_read_of_the_damaged_records() {
    let tmp = TempDir::new("filtered-limit");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let mut state = 73u32;
    let mut scores = Vec::new();
    for id in 0..20_000 {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        // All head entries are outside the search box. Eligible rows have distinct importance.
        let inside = id % 7 == 0;
        f.poi(if id % 3 == 0 { "Depot" } else { "Depot East" }, if inside { 1. } else { 2. }, 1., 0);
        scores.push(if inside { state % 100_000_000 + 1 } else { 400_000_000 + id });
    }
    let geo = f.load(&set);
    std::fs::write(set.join("poi_imp.bin"), query_server::side_blocks::encode(&scores)).unwrap();
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    // Corrupt selected references without changing the size or any length header.
    let path = tmp.0.join("core.ent");
    let mut table = std::fs::read(&path).unwrap();
    use crate::constants::{CORE_KIND_BITS, ENTITY_HEADER_BYTES, KINDS_PER_BYTE};
    let intact = CoreIndex::open(&tmp.0).unwrap();
    let data_len = u32::from_le_bytes(*table.last_chunk().unwrap()) as usize;
    let kinds = ENTITY_HEADER_BYTES + data_len;
    let mut all = Vec::new();
    for id in 0..intact.entities.len() {
        let record = intact.entities.get(id).unwrap().record();
        if scores[record as usize] % 5 == 0 {
            let shift = (id % KINDS_PER_BYTE) * CORE_KIND_BITS;
            table[kinds + (id / KINDS_PER_BYTE) as usize] |= ((1 << CORE_KIND_BITS) - 1) << shift;
        } else if record.is_multiple_of(7) && record.is_multiple_of(3) {
            all.push((scores[record as usize], record));
        }
    }
    drop(intact);
    std::fs::write(path, table).unwrap();
    all.sort_unstable_by(|a, b| b.cmp(a));
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    let req = SearchRequest {
        limit: 10,
        dedupe: false,
        mode: MatchMode::Nominatim,
        viewbox: Some(Viewbox::Bounded(BBox { min_lat: 0., max_lat: 1., min_lon: 0., max_lon: 1. })),
        ..SearchRequest::new("Depot", profile)
    };
    let answer = engine.search(&req).unwrap();
    let hits: Vec<_> = answer
        .results
        .iter()
        .map(|r| match r.result.target {
            crate::result::Target::Entity(e) => e.record(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(hits, all.iter().take(10).map(|&(_, id)| id).collect::<Vec<_>>());
}

#[test]
fn a_guessed_place_must_cover_the_point_share_its_boundary_and_be_close_enough_for_its_rank() {
    let tmp = TempDir::new("node-address");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.boundary("West County", 6, [0., 0., 2., 1.]);
    f.boundary("East County", 6, [0., 1., 2., 2.]);
    f.place("Far Town", 1, 1., 0.88);
    let town = f.place("Near Town", 1, 1., 0.975);
    f.place_tags(town, &[("name", "Near Town"), ("name:de", "Nahe Stadt")]);
    f.place("Other Town", 1, 1., 1.005);
    f.place("Distant City", 0, 1., 0.7);
    f.poi("Bakery", 1., 0.98, 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    let localized =
        engine.search(&SearchRequest { langs: vec!["de".into()], ..SearchRequest::new("Bakery", profile) }).unwrap();
    assert!(
        localized.results[0].full.display_name.contains("Nahe Stadt"),
        "{}",
        localized.results[0].full.display_name
    );
    let req = SearchRequest { langs: vec!["de".into()], ..SearchRequest::new("Bakery", profile) };
    assert_eq!(
        crate::query::output::debug_text(&req, &localized, 2.5),
        crate::query::output::debug_line(&req, &localized, 2.5).to_string()
    );
    for (town, hit) in [("Near Town", true), ("Far Town", false), ("Other Town", false), ("Distant City", false)] {
        let req =
            SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(format!("Bakery, {town}"), profile) };
        assert_eq!(engine.search(&req).unwrap().results.iter().any(|r| r.result.name == "Bakery"), hit, "{town}");
    }
}

#[test]
fn dedupe_uses_each_profiles_key_and_the_caller_can_disable_it() {
    let tmp = TempDir::new("dedupe");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for lon in [1., 1.01, 2.] {
        f.poi("Coffee", 1., lon, 0);
    }
    let geo = f.load(&set);
    for (profile, kept) in [(Profile::Immich, 2), (Profile::Full, 1)] {
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let core = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Coffee", profile) };
        assert_eq!(engine.search(&req).unwrap().results.len(), kept);
        assert_eq!(engine.search(&SearchRequest { dedupe: false, ..req }).unwrap().results.len(), 3);
    }
}

#[test]
fn a_literal_special_phrase_can_match_on_a_device_and_lenience_keeps_address_words() {
    let tmp = TempDir::new("literal-qualifier");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Austin", 1, [0., 0., 1., 1.]);
    f.place_area("Tokyo", 1, [2., 2., 3., 3.]);
    f.poi("Cafe", 0.5, 0.5, 0);
    f.poi("Futo", 2.5, 2.5, 0);
    let geo = f.load(&set);
    for profile in [Profile::Immich, Profile::Full] {
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let index = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&index, &geo, &set).unwrap();
        let ask = |q| engine.search(&SearchRequest::new(q, profile)).unwrap();
        assert!(ask("Cafe, Austin").results.iter().any(|r| r.result.name == "Cafe"));
        assert!(!ask("Futo holiday, Austin").results.iter().any(|r| r.result.name == "Futo"));
        assert!(!ask("Futo holiday Austin").results.iter().any(|r| r.result.name == "Futo"));
        let recovered = ask("Cafe holiday, Austin")
            .results
            .iter()
            .any(|r| r.result.name == "Cafe" && r.result.accuracy >= crate::constants::LENIENT_PENALTY);
        assert!(recovered);
    }
}

#[test]
fn an_immich_reading_drops_a_word_that_names_only_places_outside_the_querys_other_places() {
    let tmp = TempDir::new("stray-place-word");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let ch = f.boundary("Switzerland", 2, [0., 0., 2., 2.]);
    f.country(ch, *b"CH");
    f.place("Gerlafingen", 2, 1., 1.);
    f.place_area("Holiday", 5, [10., 10., 11., 11.]);
    let geo = f.load(&set);
    for profile in Profile::ALL {
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs")))
            .unwrap();
        let index = CoreIndex::open(&tmp.0).unwrap();
        let engine = CoreSearch::new(&index, &geo, &set).unwrap();
        let strict = engine.search(&SearchRequest::new("Gerlafingen, Switzerland", profile)).unwrap();
        assert_eq!(strict.results.first().map(|r| r.result.name.as_ref()), Some("Gerlafingen"));
        for (q, full) in [
            ("Gerlafingen, Switzerland holiday", None),
            ("Gerlafingen Switzerland holiday", None),
            // The full profile's retry finds nothing in Switzerland, the area the words after the
            // first phrase name, which answers instead.
            ("holiday Gerlafingen, Switzerland", Some("Switzerland")),
        ] {
            let expected = if profile == Profile::Immich { Some("Gerlafingen") } else { full };
            let answer = engine.search(&SearchRequest::new(q, profile)).unwrap();
            assert_eq!(answer.results.first().map(|r| r.result.name.as_ref()), expected, "{profile:?} {q}");
        }
    }
}

#[test]
fn an_immich_reading_keeps_every_place_word_that_nests_with_the_querys_first_places() {
    let tmp = TempDir::new("nested-place-words");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.boundary("Texas", 4, [0., 0., 4., 4.]);
    f.place_area("Austin", 1, [0., 0., 1., 1.]);
    f.place("Paris", 1, 2.5, 2.5);
    f.place_area("Holiday", 5, [3., 3., 3.5, 3.5]);
    f.poi("Bakery", 2., 2., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    // Where the retry finds no bakery, the area the words after the first phrase name answers:
    // Austin in Texas, Holiday in Texas.
    for (q, name) in [
        ("Paris, Texas holiday", Some("Paris")),
        ("Paris Texas holiday", Some("Paris")),
        ("Bakery, Texas Austin", Some("Austin")),
        ("Bakery, Austin Texas", Some("Austin")),
        ("Bakery, Texas holiday", Some("Holiday")),
    ] {
        let answer = engine.search(&SearchRequest::new(q, profile)).unwrap();
        assert_eq!(answer.results.first().map(|r| r.result.name.as_ref()), name, "{q}");
    }
}

#[test]
fn an_immich_reading_leaves_out_one_place_word_at_most() {
    use super::exec::SUBSETS_READ;
    let tmp = TempDir::new("one-place-word");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let ch = f.boundary("Switzerland", 2, [0., 0., 2., 2.]);
    f.country(ch, *b"CH");
    f.boundary("Kanton Zug Mitte", 4, [0.5, 0.5, 1.5, 1.5]);
    f.place_area("Holiday", 5, [10., 10., 11., 11.]);
    f.place_area("Summer", 5, [12., 12., 13., 13.]);
    f.poi("Turm", 1., 1., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    let found = |q| !engine.search(&SearchRequest::new(q, profile)).unwrap().results.is_empty();
    assert!(found("Turm, Kanton Zug Mitte Switzerland summer"));
    SUBSETS_READ.with(|n| n.set(0));
    assert!(!found("Turm, Kanton Zug Mitte Switzerland holiday summer"));
    assert_eq!(SUBSETS_READ.with(|n| n.get()), 2);
}

#[test]
fn an_immich_reading_leaves_out_a_place_word_only_when_no_other_word_will_do() {
    use super::exec::SUBSETS_READ;
    let tmp = TempDir::new("place-words-last");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Austin", 1, [0., 0., 1., 1.]);
    f.place_area("Holiday", 5, [10., 10., 11., 11.]);
    f.poi("Cafe Luna", 0.5, 0.5, 0);
    f.poi("Luna Holiday", 0.6, 0.6, 0);
    f.poi("Cafe Mia", 0.7, 0.7, 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    for (q, names, reads) in [
        ("Cafe Luna holiday, Austin", ["Luna Holiday"], 2),
        ("Cafe Mia holiday, Austin", ["Cafe Mia"], 3),
    ] {
        SUBSETS_READ.with(|n| n.set(0));
        let answer = engine.search(&SearchRequest::new(q, profile)).unwrap();
        let found: Vec<_> = answer.results.iter().map(|r| r.result.name.as_ref()).collect();
        assert_eq!(found, names, "{q}");
        assert_eq!(SUBSETS_READ.with(|n| n.get()), reads, "{q}");
    }
}

#[test]
fn a_lenient_reading_can_drop_a_stray_word_beside_a_real_area_but_keeps_every_named_area() {
    let tmp = TempDir::new("lenient-context");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Austin", 1, [0., 0., 1., 1.]);
    f.place_area("Tokyo", 1, [2., 2., 3., 3.]);
    f.poi("Bakery", 0.5, 0.5, 0);
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    for (q, hit) in
        [("Bakery, Austin holiday", true), ("Bakery, Austin Tokyo", false), ("Bakery holiday, Tokyo", false)]
    {
        let r = engine.search(&SearchRequest::new(q, profile)).unwrap();
        assert_eq!(r.results.iter().any(|r| r.result.name == "Bakery"), hit, "{q}");
    }
}

#[test]
fn a_preferred_box_charges_the_inner_extended_and_outside_bands() {
    let tmp = TempDir::new("preferred-box");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for (name, lon) in [("Inside", 1.), ("Extended", 1.4), ("Outside", 2.)] {
        f.poi(name, 0.5, lon, 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for (name, cost) in [("Inside", 0.), ("Extended", 0.5), ("Outside", 1.)] {
        let req = SearchRequest {
            mode: MatchMode::Nominatim,
            viewbox: Some(Viewbox::Preferred(BBox { min_lat: 0., min_lon: 0., max_lat: 1., max_lon: 1. })),
            ..SearchRequest::new(name, profile)
        };
        let result = engine.search(&req).unwrap();
        assert_eq!(result.results[0].result.accuracy, cost);
    }
}

#[test]
fn an_addressed_poi_matches_both_layers_and_shows_its_number_and_street() {
    let tmp = TempDir::new("poi-address");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Company", 1., 1., 0);
    let geo = f.load(&set);
    let tag = crate::tags::encode([("addr:housenumber", "12A"), ("addr:street", "Long Road")]).unwrap();
    crate::index::street_tests::string_blob(&set.join("poi_addr.host"), &[tag]);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for layer in [Layer::Address, Layer::Poi] {
        let req = SearchRequest {
            mode: MatchMode::Nominatim,
            layers: Some([layer].into()),
            ..SearchRequest::new("Company", profile)
        };
        let result = engine.search(&req).unwrap();
        assert_eq!(result.results.len(), 1);
        let json = result.results[0].to_json(profile);
        assert_eq!(json["address"]["house_number"], "12A");
        assert_eq!(json["address"]["road"], "Long Road");
        assert!(json["display_name"].as_str().unwrap().contains("12A"));
    }
}

#[test]
fn coordinates_alone_resolve_the_reverse_address_on_the_core() {
    let tmp = TempDir::new("coordinate-core");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let us = f.boundary("Testland", 2, [0., 0., 3., 3.]);
    f.country(us, *b"US");
    f.place_area("Testville", 1, [0.1, 0.1, 1.9, 1.9]);
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for (q, name) in [("1.0, 1.0", Some("Testville")), ("5.0, 5.0", None)] {
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, profile) };
        let r = engine.search(&req).unwrap();
        assert!(r.plan.reverse);
        assert_eq!(r.results.first().map(|r| r.result.name.as_ref()), name);
    }
}

#[test]
fn coordinates_in_a_part_its_area_leaves_out_resolve_to_that_area() {
    // Maui County keeps Maui; the builder flags Molokai, which no entity stands for. Reverse
    // geocoding names the county on either island, so the coordinates answer with its kept part.
    let tmp = TempDir::new("coordinate-left-out-part");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let us = f.boundary("Testland", 2, [0., 0., 3., 3.]);
    f.country(us, *b"US");
    let maui = f.boundary("Maui County", 6, [0.1, 0.1, 1., 1.]);
    let molokai = f.boundary_part(maui, [2., 2., 2.5, 2.5]);
    f.secondary_part(molokai, maui);
    let geo = f.load(&set);
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        for q in ["0.5, 0.5", "2.25, 2.25"] {
            let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, profile) };
            let answer = engine.search(&req).unwrap();
            let top = answer.results.first().map(|m| (m.result.target.entity().unwrap().record(), &*m.result.name));
            got.push((q, profile, top.map(|(slot, name)| (slot, name.to_owned()))));
            want.push((q, profile, Some((maui, "Maui County".into()))));
        }
    }
    assert_eq!(got, want);
}

#[test]
fn coordinates_on_a_left_out_ring_of_a_landmark_answer_that_ring_in_its_country() {
    // The sanctuary has two rings: the builder keeps the larger, at sea outside every country, and
    // flags the one round the island, which is no entity. Reverse geocoding names the sanctuary
    // the landmark on the island by that ring's record, so the coordinates answer that ring, in
    // its country, as Nominatim answers the object round the point.
    const PROTECTED_AREA: u8 = 131;
    const IMPORTANCE: u8 = 50;
    let tmp = TempDir::new("coordinate-left-out-ring");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let fr = f.boundary("Testland", 2, [0., 0., 1., 1.]);
    f.country(fr, *b"FR");
    let kept = f.poi("Agoa Sanctuary", 2.5, 2.5, IMPORTANCE);
    f.poi_polygon(kept, &[(2., 2.), (3., 2.), (3., 3.), (2., 3.), (2., 2.)]);
    f.classify_poi(kept, PROTECTED_AREA, 1, 0);
    let ring = f.poi("Agoa Sanctuary", 0.5, 0.5, IMPORTANCE);
    f.poi_polygon(ring, &[(0.4, 0.4), (0.6, 0.4), (0.6, 0.6), (0.4, 0.6), (0.4, 0.4)]);
    f.classify_poi(ring, PROTECTED_AREA, 1, query_server::POI_FLAG_SECONDARY_RING);
    let geo = f.load(&set);
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("0.501, 0.501", profile) };
        let answer = engine.search(&req).unwrap();
        let top = answer.results.first().map(|m| {
            (m.result.target.entity().unwrap().record(), m.result.name.to_string(), m.result.country_code)
        });
        got.push((profile, top));
        want.push((profile, Some((ring, "Agoa Sanctuary".to_owned(), Some(*b"fr")))));
    }
    assert_eq!(got, want);
}

#[test]
fn coordinates_in_a_left_out_part_answer_its_own_boundary_not_a_nearer_namesake() {
    // Two relations named Milan, of one country, level and rank, which place search's key of a
    // boundary does not tell apart. The first keeps a part far off, and the builder flags its part
    // beside the second's kept part: each left-out part answers for its own relation alone. Both
    // relations still answer by name, which Nominatim's dedupe would otherwise take as one label.
    let tmp = TempDir::new("coordinate-namesake-part");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let us = f.boundary("Testland", 2, [0., 0., 10., 10.]);
    f.country(us, *b"US");
    let first = f.boundary("Milan", 8, [1., 1., 2., 2.]);
    let first_part = f.boundary_part(first, [6., 6., 6.5, 6.5]);
    f.secondary_part(first_part, first);
    let second = f.namesake(first, [6.6, 6.6, 7.6, 7.6]);
    let second_part = f.boundary_part(second, [1., 8., 1.2, 8.2]);
    f.secondary_part(second_part, second);
    let geo = f.load(&set);
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        for (q, owner) in [("6.25, 6.25", first), ("1.1, 8.1", second)] {
            let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new(q, profile) };
            let answer = engine.search(&req).unwrap();
            got.push((q, profile, answer.results.first().map(|m| m.result.target.entity().unwrap().record())));
            want.push((q, profile, Some(owner)));
        }
        let found = engine.search(&SearchRequest { dedupe: false, ..SearchRequest::new("Milan", profile) }).unwrap();
        let mut slots: Vec<u32> = found.results.iter().map(|m| m.result.target.entity().unwrap().record()).collect();
        slots.sort_unstable();
        got.push(("Milan", profile, slots.first().copied()));
        got.push(("Milan", profile, slots.get(1).copied()));
        want.extend([("Milan", profile, Some(first)), ("Milan", profile, Some(second))]);
    }
    assert_eq!(got, want);
}

#[test]
fn shipped_area_geometry_breaks_an_equal_ranking_by_outline_size() {
    let tmp = TempDir::new("shipped-outline");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Harbor", 1, [0., 0., 0.1, 0.1]);
    f.place_area("Harbor", 1, [3., 3., 6., 6.]);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    let answer = engine.search(&SearchRequest::new("Harbor", profile)).unwrap();
    assert_eq!(answer.results.len(), 2);
    assert!(answer.results[0].result.point.0 > 3.);
    assert_eq!(answer.results[0].result.bbox.unwrap().max_lat, 6.);
}

#[test]
fn a_linked_settlement_displays_its_stored_label_on_the_device() {
    let tmp = TempDir::new("linked-names");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let area = f.boundary("Lakeside Municipality", 8, [0., 0., 1., 1.]);
    let label = f.place("Lakeside", 1, 0.5, 0.5);
    f.claim(area, label);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let index = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&index, &geo, &set).unwrap();
    let answer = engine.search(&SearchRequest::new("Lakeside Municipality", profile)).unwrap();
    assert_eq!(answer.results[0].immich.name, "Lakeside");
}

/// The area entities of the core index at `dir`, by polygon slot.
fn area_slots(dir: &std::path::Path) -> Vec<u32> {
    let core = CoreIndex::open(dir).unwrap();
    let mut slots: Vec<u32> = (0..core.entities.len())
        .filter_map(|id| core.entities.get(id))
        .filter(|e| e.kind() == crate::index::entities::EntityKind::Area)
        .map(|e| e.record())
        .collect();
    slots.sort_unstable();
    slots
}

#[test]
fn a_boundary_of_parts_answers_once_by_the_part_it_keeps_and_its_namesake_still_answers() {
    // Tokyo keeps its mainland; the builder flags its island and a sliver. Another relation of
    // the same name, level and rank (every US "Milan" township shares them) is a place of its own.
    let tmp = TempDir::new("one-row-per-area");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let mainland = f.boundary("Tokyo", 4, [0., 0., 1., 1.]);
    let island = f.boundary_part(mainland, [10., 10., 10.5, 10.5]);
    let sliver = f.boundary_part(mainland, [1.2, 1.2, 1.21, 1.21]);
    f.secondary_part(island, mainland);
    f.secondary_part(sliver, mainland);
    let namesake = f.boundary("Tokyo", 4, [20., 20., 21., 21.]);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    assert_eq!(area_slots(&tmp.0), [mainland, namesake]);
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let found = engine.search(&SearchRequest::new("Tokyo", profile)).unwrap();
    let mut slots: Vec<u32> = found.results.iter().map(|m| m.result.target.entity().unwrap().record()).collect();
    slots.sort_unstable();
    assert_eq!(slots, [mainland, namesake]);
}

#[test]
fn a_boundary_whose_label_lies_in_a_smaller_part_answers_once_there() {
    // The node claims the largest part, the island, but lies in the mainland, the part the builder
    // keeps: the one answer is the settlement at its node. Where this tier's rings, simplified,
    // leave the node just outside the mainland, the mainland still answers as the settlement.
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for (node, point) in [((0.25, 0.25), Some((0.25, 0.25))), ((0.25, 1.0001), None)] {
        let tmp = TempDir::new("one-row-label-part");
        let set = tmp.0.join("set");
        let mut f = Geo::default();
        let island = f.boundary("Westport", 8, [10., 10., 12., 12.]);
        let mainland = f.boundary_part(island, [0., 0., 1., 1.]);
        f.secondary_part(island, mainland);
        let label = f.place("Westport City", 0, node.0, node.1);
        f.claim(island, label);
        let geo = f.load(&set);
        for profile in [Profile::Immich, Profile::Full] {
            let out = tmp.0.join(profile.as_str());
            let opts = BuildOpts::new(out.join("runs"));
            build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &opts).unwrap();
            assert_eq!(area_slots(&out), [mainland]);
            let core = CoreIndex::open(&out).unwrap();
            let engine = CoreSearch::new(&core, &geo, &set).unwrap();
            let found = engine.search(&SearchRequest::new("Westport", profile)).unwrap();
            let answers: Vec<_> = found
                .results
                .iter()
                .map(|m| (m.result.target.entity().unwrap().record(), m.kind, m.result.name.to_string()))
                .collect();
            got.push((node, profile, answers));
            // Only the Immich profile shows a linked boundary by its label node's stored name.
            let name = if profile == Profile::Immich { "Westport City" } else { "Westport" };
            want.push((node, profile, vec![(mainland, crate::model::Kind::Linked, name.to_string())]));
            if let Some(point) = point {
                assert_eq!(found.results[0].result.point, point, "{profile:?}");
            }
        }
    }
    assert_eq!(got, want);
}

#[test]
fn a_place_in_a_part_its_area_leaves_out_answers_in_that_area() {
    // Tasmania keeps its mainland; the builder flags King Island, where one Currie lies. An address
    // word names the kept part alone, as no other part is an entity: the places in every part are
    // in it. The other Currie lies in Victoria. Lavinia, an area of no address rank, reaches into
    // King Island by its outline, which the Full profile counts too.
    const TOWN_NODE: u8 = 1;
    let tmp = TempDir::new("context-in-a-left-out-part");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 8., 8.]);
    f.country(australia, *b"AU");
    let tasmania = f.boundary("Tasmania", 4, [0., 0., 1., 1.]);
    let king_island = f.boundary_part(tasmania, [4., 4., 4.5, 4.5]);
    f.secondary_part(king_island, tasmania);
    f.boundary("Victoria", 4, [6., 6., 7., 7.]);
    f.place("Currie", TOWN_NODE, 4.25, 4.25);
    f.place("Currie", TOWN_NODE, 6.5, 6.5);
    let lavinia = f.boundary("Lavinia", 10, [4.4, 4.4, 4.8, 4.8]);
    f.area_rank(lavinia, 0);
    // The fixture lists each polygon in the cells of its records: one at Lavinia's centre puts it in
    // Australia, whose areas alone its outline joins.
    f.poi("Corner", 4.6, 4.6, 0);
    let geo = f.load(&set);
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        for q in ["Currie, Tasmania", "Currie Tasmania", "Currie, Victoria"] {
            let found = engine.search(&SearchRequest::new(q, profile)).unwrap();
            let top = found.results.first().map(|m| (m.kind, m.result.point));
            let want = if q.ends_with("Victoria") { (6.5, 6.5) } else { (4.25, 4.25) };
            assert_eq!(top, Some((crate::model::Kind::Place, want)), "{q} {profile:?}");
        }
        if profile == Profile::Full {
            let found = engine.search(&SearchRequest::new("Lavinia, Tasmania", profile)).unwrap();
            let top = found.results.first().map(|m| (m.kind, m.result.name.as_ref()));
            assert_eq!(top, Some((crate::model::Kind::Area, "Lavinia")));
        }
    }
}

#[test]
fn a_place_in_a_left_out_part_is_in_its_own_boundary_alone() {
    // Two counties named Weston share place search's key of a boundary; the second also goes by
    // Bexley, which the first doesn't. The builder flags the first's island, where Currie lies:
    // Currie is in the first Weston alone, so Bexley holds no Currie.
    const TOWN_NODE: u8 = 1;
    let tmp = TempDir::new("context-in-a-namesake-part");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let australia = f.boundary("Australia", 2, [0., 0., 8., 8.]);
    f.country(australia, *b"AU");
    let first = f.boundary("Weston", 6, [0., 0., 1., 1.]);
    let island = f.boundary_part(first, [4., 4., 4.5, 4.5]);
    f.secondary_part(island, first);
    let second = f.namesake(first, [6., 6., 7., 7.]);
    f.area_tags(second, &[("name", "Weston"), ("alt_name", "Bexley")]);
    f.place("Currie", TOWN_NODE, 4.25, 4.25);
    let geo = f.load(&set);
    for profile in [Profile::Immich, Profile::Full] {
        let out = tmp.0.join(profile.as_str());
        build_core(&geo, &core_stamps(&set).unwrap(), &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
        let core = CoreIndex::open(&out).unwrap();
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        for (q, island_currie) in [("Currie, Weston", true), ("Currie, Bexley", false)] {
            let found = engine.search(&SearchRequest::new(q, profile)).unwrap();
            let places: Vec<_> =
                found.results.iter().filter(|m| m.kind == crate::model::Kind::Place).map(|m| m.result.point).collect();
            assert_eq!(places.contains(&(4.25, 4.25)), island_currie, "{q} {profile:?}: {places:?}");
        }
    }
}

/// The admin fields each result of `cases` answers with from the core index of `world`, as
/// (admin1name, admin2name, country) beside the case's; reverse geocoding's answer at `reverse`.
fn core_fields(world: Geo, cases: &[FieldCase], reverse: (f64, f64)) -> (Vec<[String; 3]>, Vec<[String; 3]>, String) {
    let tmp = TempDir::new("core-fields");
    let set = tmp.0.join("set");
    let geo = world.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let answered = serde_json::to_string(&geo.query(reverse.0, reverse.1)).unwrap();
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for &(q, kind, admin1, admin2, country) in cases {
        let found = engine.search(&SearchRequest { dedupe: false, ..SearchRequest::new(q, profile) }).unwrap();
        let m = found.results.iter().find(|m| m.immich.name == q && m.kind == kind).unwrap_or_else(|| panic!("no {q}"));
        got.push([q, &m.immich.admin1name, &m.immich.admin2name].map(str::to_owned));
        want.push([q, admin1, admin2].map(str::to_owned));
        assert_eq!(m.immich.country, country, "{q}");
    }
    (got, want, answered)
}

#[test]
fn an_area_leaves_its_own_rank_out_of_its_admin_fields_and_a_node_keeps_a_county_of_its_rank() {
    use crate::fixture::{own_rank_world, OWN_RANK_CASES};

    let (got, want, _) = core_fields(own_rank_world(), &OWN_RANK_CASES, (1.375, 1.375));

    assert_eq!(got, want);
}

/// Reverse geocoding's answer at Queimados of `town_world`: no county, and the municipality.
const PINNED_REVERSE_AT_QUEIMADOS: &str = concat!(
    r#"{"licence":"Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright","#,
    r#""display_name":"Queimados, Alfredo Wagner, Santa Catarina, Brazil","#,
    r#""address":{"hamlet":"Queimados","municipality":"Alfredo Wagner","state":"Santa Catarina","country":"Brazil","country_code":"BR"}}"#
);

#[test]
fn admin2name_is_the_town_round_a_result_in_no_county_and_never_the_result_itself() {
    use crate::fixture::{town_world, TOWN_CASES};

    let (got, want, reverse) = core_fields(town_world(), &TOWN_CASES, (0.375, 2.375));

    // Reverse geocoding answers the point as it did: the town is a field of search results alone.
    assert_eq!(reverse, PINNED_REVERSE_AT_QUEIMADOS);
    assert_eq!(got, want);
}

#[test]
fn only_the_device_prefers_a_settlement_and_only_on_an_importance_tie() {
    use crate::model::Kind;
    let tmp = TempDir::new("eastport-ranking");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.boundary("Eastport", 4, [4., 4., 5., 5.]);
    f.place("Eastport", 0, 4.5, 4.5);
    let geo = f.load(&set);
    let wiki = 400_000_000;
    std::fs::write(set.join("place_imp.bin"), query_server::side_blocks::encode(&[wiki])).unwrap();
    for (area_wiki, device_first) in [(wiki, Kind::Place), (wiki + 10_000_000, Kind::Area)] {
        std::fs::write(set.join("admin_imp.bin"), query_server::side_blocks::encode(&[area_wiki])).unwrap();
        let stamps = core_stamps(&set).unwrap();
        for (profile, expected) in [(Profile::Immich, device_first), (Profile::Full, Kind::Area)] {
            let out = tmp.0.join(format!("{}-{area_wiki}", profile.as_str()));
            build_core(&geo, &stamps, &set, &out, profile, &BuildOpts::new(out.join("runs"))).unwrap();
            let core = CoreIndex::open(&out).unwrap();
            let engine = CoreSearch::new(&core, &geo, &set).unwrap();
            let found = engine.search(&SearchRequest::new("Eastport", profile)).unwrap();
            assert_eq!(found.results[0].kind, expected, "{profile:?} area importance {area_wiki}");
        }
    }
}

#[test]
fn equally_important_settlements_survive_the_candidate_limit_and_nearby_name_dedupe() {
    use crate::index::terms::{TermKind, TermSource};
    let tmp = TempDir::new("settlement-order");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let country = f.boundary("Country", 2, [0., 0., 0.9, 0.9]);
    f.country(country, *b"US");
    let region = f.boundary("Westport", 4, [0., 0., 1., 1.]);
    f.boundary("Eastport", 4, [4., 4., 5., 5.]);
    for i in 0..crate::constants::TOPK_MIN_DF {
        let lon = 1. + 0.02 * i as f32;
        f.boundary_part(region, [1., lon, 1.01, lon + 0.01]);
    }
    let city = f.boundary("Westport", 8, [0.4, 0.4, 0.6, 0.6]);
    let label = f.place("Westport", 0, 0.5, 0.5);
    f.claim(city, label);
    f.place("Eastport", 0, 4.5, 4.5);
    let geo = f.load(&set);
    let wiki = 400_000_000;
    for (file, count) in [("admin_imp.bin", geo.admin_polygon_count()), ("place_imp.bin", geo.place_node_count())] {
        std::fs::write(set.join(file), query_server::side_blocks::encode(&vec![wiki; count as usize])).unwrap();
    }
    let profile = Profile::Immich;
    let opts = BuildOpts::new(tmp.0.join("runs"));
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &opts).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let term = &core.terms.exact(TermKind::Word, "westport")[0];
    let list = core.terms.posting(term.postings[0]).unwrap();
    let mut head = list.head();
    let first = head.next().unwrap();
    assert_eq!(core.entities.get(first).unwrap().record(), city);
    assert!(first > head.next().unwrap(), "the label must outrank an earlier area row");
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for (q, kind) in [("Eastport", crate::model::Kind::Place), ("Westport", crate::model::Kind::Linked)] {
        for limit in [1, profile.policy().default_limit] {
            let found = engine.search(&SearchRequest { limit, ..SearchRequest::new(q, profile) }).unwrap();
            assert_eq!((found.results[0].kind, found.results[0].immich.typ.as_str()), (kind, "city"), "{q} {limit}");
        }
    }
}

#[test]
fn deduplicating_nearby_names_leaves_room_for_another_name() {
    let tmp = TempDir::new("dedupe-overfetch");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for lon in [1., 1.01, 1.02] {
        f.poi("Coffee", 1., lon, 0);
    }
    f.poi("Coffee Shop", 3., 3., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let hits = engine.search(&SearchRequest { limit: 2, ..SearchRequest::new("Coffee", profile) }).unwrap();
    assert_eq!(hits.results.iter().map(|r| r.immich.name.as_str()).collect::<Vec<_>>(), ["Coffee", "Coffee Shop"]);
}

#[test]
fn six_words_allow_only_one_optional_word() {
    let tmp = TempDir::new("lenient-six");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("River Castle Green Park", 1., 1., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    assert!(engine
        .search(&SearchRequest::new("River winter Castle Green summer Park", profile))
        .unwrap()
        .results
        .is_empty());
}

#[test]
fn filtering_a_common_posting_opens_its_header_once_per_reading() {
    use crate::index::HEADER_READS;
    let tmp = TempDir::new("posting-reads");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..600 {
        f.poi("Coffee Bar", 1., i as f32 / 100., 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    HEADER_READS.with(|n| n.set(0));
    let answer = engine
        .search(&SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Coffee Bar", profile) })
        .unwrap();
    assert!(!answer.results.is_empty());
    assert!(HEADER_READS.with(|n| n.get()) < 50, "read {} posting headers", HEADER_READS.with(|n| n.get()));
}

#[test]
fn short_completions_read_a_bounded_table_and_keep_possessive_names() {
    use crate::{constants::PREFIX_TABLE_TOP, index::HEADER_READS};
    let tmp = TempDir::new("prefix-entities");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..PREFIX_TABLE_TOP * 5 {
        f.poi(&format!("S{i:03}"), 1., i as f32 / 100., 0);
    }
    f.poi("Domino's", 2., 2., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let table = core.prefix.get("s");
    assert_eq!(table.len(), PREFIX_TABLE_TOP);
    HEADER_READS.with(|n| n.set(0));
    let answer = engine.search(&SearchRequest::new("s", profile)).unwrap();
    assert!(!answer.results.is_empty());
    for hit in &answer.results {
        assert!(table
            .iter()
            .any(|&id| Some(hit.result.target) == core.entities.get(id).map(crate::result::Target::Entity)));
    }
    assert!(
        HEADER_READS.with(|n| n.get()) < PREFIX_TABLE_TOP * 4,
        "read {} posting headers",
        HEADER_READS.with(|n| n.get())
    );
    assert_eq!(engine.search(&SearchRequest::new("Domino's", profile)).unwrap().results[0].immich.name, "Domino's");
}

#[test]
fn table_completions_charge_the_indexed_spelling_and_respect_digit_boundaries() {
    let tmp = TempDir::new("prefix-cost");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Liberty Park", 1., 1., 0);
    f.poi("10440", 2., 2., 0);
    f.poi("1044A", 3., 3., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let query = SearchRequest::new("Liberty Pa", profile);
    let answer = engine.search(&query).unwrap();
    let exact_prefix = super::lookup::match_penalty("liberty park", "liberty pa");
    assert_eq!(answer.results[0].result.accuracy, exact_prefix);
    let numeric = engine.search(&SearchRequest::new("1044", profile)).unwrap();
    assert_eq!(numeric.results.iter().map(|r| r.immich.name.as_str()).collect::<Vec<_>>(), ["1044A"]);
}

#[test]
fn a_table_entity_contributes_its_best_spelling_for_each_span() {
    let tmp = TempDir::new("prefix-alias");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let poi = f.poi("Brook", 1., 1., 0);
    f.poi_tags(poi, &[("alt_name", "Brookside;Brookhaven")]);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let answer = engine.search(&SearchRequest::new("bro", profile)).unwrap();
    let words: Vec<_> = answer.plan.terms.iter().filter(|t| t.kind == crate::index::terms::TermKind::Word).collect();
    assert_eq!(words.iter().map(|t| t.token.as_str()).collect::<Vec<_>>(), ["brookhaven"]);
    assert_eq!(answer.results[0].immich.name, "Brook");
}

#[test]
fn adding_short_completions_keeps_a_rare_exact_name_outside_the_table() {
    use crate::constants::PREFIX_TABLE_TOP;
    let tmp = TempDir::new("prefix-exact");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..PREFIX_TABLE_TOP * 2 {
        f.poi(&format!("Ejisu {i}"), 1., i as f32 / 100., 0);
    }
    let source = f.poi("Eji", 3., 3., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    assert!(core.prefix.get("eji").iter().all(|&id| core.entities.get(id).unwrap().record() != source));
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for mode in [MatchMode::Nominatim, MatchMode::Photon] {
        let answer = engine.search(&SearchRequest { mode, ..SearchRequest::new("Eji", profile) }).unwrap();
        assert_eq!(answer.results[0].immich.name, "Eji", "{mode:?}");
        assert_eq!(answer.results[0].result.accuracy, 0.);
    }
}

#[test]
fn a_short_prefix_drives_table_completions_and_exact_names() {
    use crate::{constants::PREFIX_TABLE_TOP, index::terms::TermKind};
    let tmp = TempDir::new("prefix-drivers");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..PREFIX_TABLE_TOP * 4 {
        f.poi(&format!("Studio {i} S"), 1., i as f32 / 100., 0);
    }
    let source = f.poi("S", 3., 3., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let answer = engine.search(&SearchRequest::new("S", profile)).unwrap();
    let partial = answer
        .plan
        .partial_matches
        .keys()
        .map(|id| &answer.plan.terms[id.0 as usize])
        .find(|t| t.kind == TermKind::Partial && t.token == "s")
        .unwrap();
    let drivers: std::collections::BTreeSet<_> =
        partial.postings.iter().flat_map(|p| core.terms.posting(*p).unwrap().ids().collect::<Vec<_>>()).collect();
    assert!(drivers.iter().any(|&id| core.entities.get(id).unwrap().record() == source));
    assert!(drivers.len() <= PREFIX_TABLE_TOP + 1, "walked {} entities", drivers.len());
}

#[test]
fn another_name_word_can_drive_a_completion_outside_the_short_table() {
    use crate::constants::PREFIX_TABLE_TOP;
    let tmp = TempDir::new("local-prefix");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for _ in 0..PREFIX_TABLE_TOP * 2 {
        f.poi("Town Express 2045", 1., 1., 0);
    }
    for name in ["Brandenburger Tor", "Holiday Inn Express", "Suite 2045", "Suite 20A"] {
        f.poi(name, 1., 1., 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let search = CoreSearch::new(&core, &geo, &set).unwrap();
    for (prefix, q, target) in
        [("to", "Brandenburger To", "Brandenburger Tor"), ("ex", "Holiday Inn Ex", "Holiday Inn Express")]
    {
        assert_eq!(core.prefix.get(prefix).len(), PREFIX_TABLE_TOP);
        assert!(core
            .prefix
            .get(prefix)
            .iter()
            .all(|&id| (core.entities.get(id).unwrap().record() as usize) < PREFIX_TABLE_TOP * 2));
        let answer = search.search(&SearchRequest::new(q, profile)).unwrap();
        let hit = answer.results.iter().find(|h| h.immich.name == target).expect(q);
        assert_eq!(hit.result.accuracy, super::lookup::match_penalty(&target.to_lowercase(), &q.to_lowercase()), "{q}");
    }
    let hits = search.search(&SearchRequest::new("Suite 20", profile)).unwrap();
    assert!(hits.results.iter().any(|h| h.immich.name == "Suite 20A"));
    assert!(!hits.results.iter().any(|h| h.immich.name == "Suite 2045"));
}

#[test]
fn projected_area_candidates_leave_full_reads_and_country_scans_bounded() {
    use crate::index::{AREA_CENTRES, COUNTRY_SCANS, FULL_READS, NAME_READS};
    let tmp = TempDir::new("area-projection");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let cc = f.boundary("Testland", 2, [0., 0., 2., 2.]);
    f.country(cc, *b"US");
    for i in 0..280 {
        let x = i as f32 * 0.005;
        f.boundary("County", 6, [x, 0.1, x + 0.004, 0.2]);
    }
    f.boundary("Offshore", 6, [4., 4., 5., 5.]);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let search = CoreSearch::new(&core, &geo, &set).unwrap();
    FULL_READS.with(|n| n.set(0));
    COUNTRY_SCANS.with(|n| n.set(0));
    AREA_CENTRES.with(|n| n.set(0));
    NAME_READS.with(|n| n.set(0));
    let req =
        SearchRequest { limit: 2, dedupe: false, mode: MatchMode::Nominatim, ..SearchRequest::new("County", profile) };
    let answer = search.search(&req).unwrap();
    assert_eq!(answer.results.len(), 2);
    let limit = req.fetch_limit() * answer.rounds;
    assert!(AREA_CENTRES.with(|n| n.get()) <= limit, "area centres {}", AREA_CENTRES.with(|n| n.get()));
    assert!(NAME_READS.with(|n| n.get()) <= limit, "name reads {}", NAME_READS.with(|n| n.get()));
    assert!(COUNTRY_SCANS.with(|n| n.get()) <= limit, "country scans {}", COUNTRY_SCANS.with(|n| n.get()));
    assert!(FULL_READS.with(|n| n.get()) <= limit, "full reads {}", FULL_READS.with(|n| n.get()));
    AREA_CENTRES.with(|n| n.set(0));
    let offshore = SearchRequest {
        countries: [*b"us"].into(),
        mode: MatchMode::Nominatim,
        ..SearchRequest::new("Offshore", profile)
    };
    assert!(search.search(&offshore).unwrap().results.is_empty());
    assert_eq!(AREA_CENTRES.with(|n| n.get()), 0, "area country filter read the geometry");
}

#[test]
fn a_lenient_retry_protects_complete_geographic_names_and_bounds_subset_reads() {
    let tmp = TempDir::new("geographic-phrases");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Austin", 1, [0., 0., 1., 1.]);
    f.place_area("Holiday Lakes", 1, [3., 3., 4., 4.]);
    f.poi("Bakery", 0.5, 0.5, 0);
    f.poi("Futo", 3.5, 3.5, 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let search = CoreSearch::new(&core, &geo, &set).unwrap();
    // A retry that finds nothing in the area the words after the first phrase name answers that
    // area.
    for (q, name) in [
        ("Bakery, Austin holiday", Some("Bakery")),
        ("Bakery, Austin summer2024", Some("Bakery")),
        ("Futo holiday, Austin", Some("Austin")),
        ("Futo, Holiday Lakes trip", Some("Futo")),
        ("Bakery, Holiday Lakes", Some("Holiday Lakes")),
    ] {
        let answer = search.search(&SearchRequest::new(q, profile)).unwrap();
        assert_eq!(answer.results.first().map(|h| h.immich.name.as_str()), name, "{q}");
    }
}

#[test]
fn a_long_lenient_query_reads_a_bounded_number_of_subsets_even_without_matches() {
    use super::exec::SUBSETS_READ;
    let tmp = TempDir::new("lenient-plan-count");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.poi("Sample", 0., 0., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let search = CoreSearch::new(&core, &geo, &set).unwrap();
    let query = "red blue grey pink rose lime teal gold jade green silk dale fern palm twig pine plum sand ash mint";
    super::lookup::SPELLING_LOOKUPS.with(|n| n.set(0));
    super::lookup::PHRASE_LOOKUPS.with(|n| n.set(0));
    SUBSETS_READ.with(|n| n.set(0));
    assert!(search.search(&SearchRequest::new(query, profile)).unwrap().results.is_empty());
    let lookups = super::lookup::PHRASE_LOOKUPS.with(|n| n.get());
    assert!(lookups <= crate::constants::FUZZY_PHRASE_LOOKUPS_MAX, "{lookups} phrase lookups");
    assert!(
        SUBSETS_READ.with(|n| n.get()) <= crate::constants::SEARCHES_MAX,
        "{} subsets",
        SUBSETS_READ.with(|n| n.get())
    );
    let lookups = super::lookup::SPELLING_LOOKUPS.with(|n| n.get());
    assert!(lookups <= query.split_whitespace().count(), "{lookups} spelling searches");
}

#[test]
fn a_rare_final_prefix_checks_a_frequent_driver_without_rebuilding_unrelated_spellings() {
    use super::exec::{KEY_BUILDS, MATCH_COSTS};
    use crate::constants::{PREFIX_SCAN_KEYS, PREFIX_TABLE_TOP};
    let tmp = TempDir::new("rare-final-prefix");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..PREFIX_SCAN_KEYS * 2 {
        f.poi(&format!("De Hotel {i}"), 1., 1., 0);
        f.poi(&format!("At Museum{i}"), 2., 2., 0);
    }
    f.poi("De Dial", 0., 0., 0);
    f.poi("De Museumz", 0., 0., 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let search = CoreSearch::new(&core, &geo, &set).unwrap();
    KEY_BUILDS.with(|n| n.set(0));
    MATCH_COSTS.with(|n| n.set(0));
    let res = search.search(&SearchRequest::new("De Dia", profile)).unwrap();
    assert_eq!(res.results[0].immich.name, "De Dial");
    assert!(KEY_BUILDS.with(|n| n.get()) <= PREFIX_TABLE_TOP + 1, "{} rebuilt keys", KEY_BUILDS.with(|n| n.get()));
    assert!(MATCH_COSTS.with(|n| n.get()) < PREFIX_TABLE_TOP, "{} scored rows", MATCH_COSTS.with(|n| n.get()));
    let res = search.search(&SearchRequest::new("De Muse", profile)).unwrap();
    assert!(res.results.iter().any(|r| r.immich.name == "De Museumz"));
}

pub(super) fn query_fixture(places: &[&str], check: impl FnOnce(&CoreSearch<'_>)) {
    let tmp = TempDir::new("spelling");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place_area("Albert", 1, [0., 0., 2., 2.]);
    for name in places {
        f.poi(name, 1., 1., 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    check(&CoreSearch::new(&core, &geo, &set).unwrap());
}

#[test]
fn misspelled_complete_names_beat_partial_namesakes() {
    query_fixture(&["Hien", "Albert Heijn", "Tor", "Brandenburger Tor", "Central Garden Market"], |engine| {
        for (q, expected) in [
            ("Albert Hiejn", "Albert Heijn"),
            ("Brandenburegr Tor", "Brandenburger Tor"),
            ("Cetnral Gadren Market", "Central Garden Market"),
        ] {
            let req = SearchRequest::new(q, Profile::Immich);
            let answer = engine.search(&req).unwrap();
            assert_eq!(answer.results.first().map(|r| r.immich.name.as_str()), Some(expected), "{q}");
            assert!(answer.results[0].result.accuracy < 0.3, "{q} {}", answer.results[0].result.accuracy);
        }
    });
}

#[test]
fn a_transposition_and_a_substitution_of_equal_length_cost_the_same() {
    query_fixture(&["Sadegaon", "Sandgaon"], |engine| {
        let answer = engine.search(&SearchRequest::new("Saedgaon", Profile::Immich)).unwrap();
        assert_eq!(answer.results.len(), 2);
        assert_eq!(answer.results[0].result.accuracy, answer.results[1].result.accuracy);
        assert_eq!(answer.results[0].immich.name, "Sadegaon");
    });
}

fn common_driver(check: impl FnOnce(&CoreSearch<'_>)) {
    let mut names = (0..40).map(|i| format!("Stop {i}")).collect::<Vec<_>>();
    names.extend(["Church Stone".to_owned(), "Church Store".to_owned()]);
    names.extend((0..200).map(|i| format!("Church Hall {i}")));
    names.extend((0..80).map(|i| format!("Tiger {i}")));
    query_fixture(&names.iter().map(String::as_str).collect::<Vec<_>>(), |engine| {
        super::exec::KEY_CACHE_LIMIT.with(|limit| {
            let previous = limit.replace(8192);
            check(engine);
            limit.set(previous);
        });
    });
}

#[test]
fn few_completions_need_only_a_bounded_number_of_spelling_rebuilds() {
    use super::exec::KEY_BUILDS;
    common_driver(|engine| {
        let req = SearchRequest::new("Church St", Profile::Immich);
        KEY_BUILDS.with(|n| n.set(0));
        let hits = engine.search(&req).unwrap();
        assert!(hits.results.iter().any(|r| r.immich.name == "Church Stone"));
        let builds = KEY_BUILDS.with(|n| n.get());
        assert!(builds <= req.fetch_limit() + crate::constants::PREFIX_TABLE_TOP, "{builds} rebuilds");
    });
}

#[test]
fn candidate_checks_keep_recent_table_spellings_resident() {
    use super::exec::KEY_BUILDS;
    common_driver(|engine| {
        let ask = |q| engine.search(&SearchRequest::new(q, Profile::Immich)).unwrap();
        assert!(!ask("Ti").results.is_empty());
        assert!(!ask("Church St").results.is_empty());
        KEY_BUILDS.with(|n| n.set(0));
        assert!(!ask("Ti").results.is_empty());
        assert_eq!(KEY_BUILDS.with(|n| n.get()), 0);
    });
}

#[test]
fn a_space_transposed_with_a_letter_preserves_the_whole_name() {
    query_fixture(&["Le Mesnil", "San Isidro", "North El Arenal"], |engine| {
        for (typed, expected) in
            [("LeM esnil", "Le Mesnil"), ("Sa nIsidro", "San Isidro"), ("North ElA renal", "North El Arenal")]
        {
            let req = SearchRequest::new(typed, Profile::Immich);
            let hits = engine.search(&req).unwrap();
            assert_eq!(hits.results.first().map(|r| r.immich.name.as_str()), Some(expected), "{typed}");
            assert!(hits.results[0].result.accuracy < 0.3);
        }
        let hits = engine.search(&SearchRequest::new("LeM, esnil", Profile::Immich)).unwrap();
        assert!(hits.results.is_empty());
    });
}

#[test]
fn deferred_completions_fill_the_limit_independently_of_cached_spellings() {
    let tmp = TempDir::new("deferred-spellings");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for i in 0..crate::constants::PREFIX_TABLE_TOP {
        f.place(&format!("Star {i}"), 0, 1., 1.);
    }
    for i in 0..160 {
        f.poi(&format!("Stone Church {i}"), 1., 1., 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    for limit in [SearchRequest::new("", profile).limit, 1] {
        let req = SearchRequest { limit, ..SearchRequest::new("Church St", profile) };
        let ask = |engine: &CoreSearch<'_>| {
            engine
                .search(&req)
                .unwrap()
                .results
                .iter()
                .map(|hit| (hit.immich.name.to_string(), hit.result.accuracy.to_bits()))
                .collect::<Vec<_>>()
        };
        let engine = CoreSearch::new(&core, &geo, &set).unwrap();
        let cold = ask(&engine);
        assert_eq!(ask(&engine), cold, "repeated query at limit {limit}");
        let fresh = CoreSearch::new(&core, &geo, &set).unwrap();
        fresh.search(&SearchRequest::new("Church Sto", profile)).unwrap();
        assert_eq!(ask(&fresh), cold, "warmed query at limit {limit}");
        assert_eq!(cold.len(), limit);
    }
}

#[test]
fn a_poi_name_without_spatial_filters_reads_rows_only_for_results() {
    use crate::index::SOURCE_ROWS;
    let tmp = TempDir::new("posting-importance");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for _ in 0..280 {
        f.poi("Marker", 1., 1., 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    SOURCE_ROWS.with(|n| n.set(0));
    let req =
        SearchRequest { limit: 2, dedupe: false, mode: MatchMode::Nominatim, ..SearchRequest::new("Marker", profile) };
    let answer = engine.search(&req).unwrap();
    assert_eq!(answer.results.len(), 2);
    let reads = SOURCE_ROWS.with(|n| n.get());
    assert!(reads <= req.fetch_limit() * answer.rounds, "{reads} record reads");
}

#[test]
fn an_exact_whole_name_can_answer_beyond_the_prefix_confirmation_window() {
    let mut names = (0..100).map(|i| format!("King Church {i}")).collect::<Vec<_>>();
    names.extend((0..80).map(|i| format!("Budura {i}")));
    names.push("King Budu".into());
    query_fixture(&names.iter().map(String::as_str).collect::<Vec<_>>(), |engine| {
        let req = SearchRequest::new("King Budu", Profile::Immich);
        let answer = engine.search(&req).unwrap();
        assert_eq!(answer.searches, answer.plan.searches.len(), "exact name needed a retry");
        let first = answer.results.first().expect("exact whole name");
        assert_eq!(first.immich.name, "King Budu");
        assert_eq!(first.result.accuracy, 0.);
    });
}

#[test]
fn a_place_node_address_does_not_read_distant_name_matches() {
    use crate::index::SOURCE_ROWS;
    let tmp = TempDir::new("distant-address");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    f.place("Hilltown", 0, 60., -1.);
    for _ in 0..512 {
        f.poi("Bakery", -60., -1., 0);
    }
    f.poi("Bakery", 60., -0.999, 0);
    let geo = f.load(&set);
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    SOURCE_ROWS.with(|n| n.set(0));
    let req = SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Bakery, Hilltown", profile) };
    let answer = engine.search(&req).unwrap();
    assert_eq!(answer.results.len(), 1);
    assert_eq!(answer.results[0].immich.latitude, 60.);
    let reads = SOURCE_ROWS.with(|n| n.get());
    assert!(reads <= 32, "{reads} source rows");
}

#[test]
fn repeated_device_results_reuse_their_address_and_keep_the_requests_scores() {
    use super::output::DESCRIPTIONS;
    query_fixture(&["Central Station"], |engine| {
        let req = SearchRequest::new("Central Station", Profile::Immich);
        let first = engine.search(&req).unwrap();
        assert_eq!(first.results.len(), 1);
        DESCRIPTIONS.with(|n| n.set(0));
        let biased = SearchRequest { bias: Some(Bias { lat: 0., lon: 0., zoom: 18, scale: 0.5 }), ..req.clone() };
        let answer = engine.search(&biased).unwrap();
        assert_ne!(first.results[0].result.importance, answer.results[0].result.importance);
        assert_eq!(first.results[0].immich.to_json(), answer.results[0].immich.to_json());
        assert_eq!(DESCRIPTIONS.with(|n| n.get()), 0);
        let localized = SearchRequest { langs: vec!["de".into()], ..req };
        assert_eq!(engine.search(&localized).unwrap().results.len(), 1);
        assert!(DESCRIPTIONS.with(|n| n.get()) > 0);
    });
}

#[test]
fn repeated_dictionary_lookups_skip_the_posting_headers() {
    use crate::index::{
        terms::{Fuzz, TermKind, TermSource},
        HEADER_READS,
    };
    query_fixture(&["Central Station"], |engine| {
        for lookup in [
            &|e: &CoreSearch| e.exact(TermKind::Word, "central station"),
            &|e: &CoreSearch| e.prefix(TermKind::Word, "cent", 8),
            &|e: &CoreSearch| e.fuzzy(TermKind::Partial, "centrol", Fuzz { edits: 1, anchor: 2 }, 8),
        ] as [&dyn Fn(&CoreSearch) -> Vec<crate::index::terms::Term>; 3]
        {
            let first = lookup(engine);
            assert!(!first.is_empty());
            HEADER_READS.with(|n| n.set(0));
            assert_eq!(lookup(engine), first);
            assert_eq!(HEADER_READS.with(|n| n.get()), 0);
        }
    });
}

#[test]
fn repeated_address_terms_reuse_their_geographic_members() {
    use crate::index::areas::GEOGRAPHIC_LISTS;
    query_fixture(&["Central Station"], |engine| {
        let req = SearchRequest {
            mode: MatchMode::Nominatim,
            ..SearchRequest::new("Central Station, Albert", Profile::Immich)
        };
        GEOGRAPHIC_LISTS.with(|n| n.set(0));
        assert_eq!(engine.search(&req).unwrap().results.len(), 1);
        assert!(GEOGRAPHIC_LISTS.with(|n| n.get()) > 0);
        GEOGRAPHIC_LISTS.with(|n| n.set(0));
        assert_eq!(engine.search(&req).unwrap().results.len(), 1);
        assert_eq!(GEOGRAPHIC_LISTS.with(|n| n.get()), 0);
    });
}

#[test]
fn stored_names_leave_localized_tags_on_disk() {
    use crate::build::sources::TAG_READS;
    query_fixture(&["Central Station"], |engine| {
        let mut req =
            SearchRequest { mode: MatchMode::Nominatim, ..SearchRequest::new("Central Station", Profile::Immich) };
        TAG_READS.with(|n| n.set(0));
        assert_eq!(engine.search(&req).unwrap().results[0].immich.name, "Central Station");
        assert_eq!(TAG_READS.with(|n| n.get()), 0);
        req.langs.push("de".into());
        assert_eq!(engine.search(&req).unwrap().results[0].immich.name, "Central Station");
        assert!(TAG_READS.with(|n| n.get()) > 0);
    });
}

#[test]
fn an_exact_common_name_stops_at_the_proven_head_results() {
    use crate::index::entities::ROW_LOOKUPS;
    let names = vec!["Station"; crate::constants::TOPK_MIN_DF as usize + 1];
    query_fixture(&names, |engine| {
        let req = SearchRequest {
            mode: MatchMode::Nominatim,
            dedupe: false,
            limit: 5,
            ..SearchRequest::new("Station", Profile::Immich)
        };
        ROW_LOOKUPS.with(|n| n.set(0));
        let answer = engine.search(&req).unwrap();
        assert_eq!(answer.results.len(), 5);
        assert_eq!(
            answer.results.iter().map(|r| r.result.target.entity().unwrap().record()).collect::<Vec<_>>(),
            [0, 1, 2, 3, 4]
        );
        assert!(ROW_LOOKUPS.with(|n| n.get()) < crate::constants::TOPK_PER_TERM);
    });
}

#[test]
fn a_typo_does_not_open_blocks_of_impossible_spellings() {
    use crate::index::{
        terms::{Fuzz, TermKind, TermSource},
        BLOCK_READS,
    };
    let mut names = Vec::new();
    for a in 'a'..='z' {
        for b in 'a'..='z' {
            names.push(format!("pa{a}{b}llllll"));
        }
    }
    names.push("Padero".into());
    query_fixture(&names.iter().map(String::as_str).collect::<Vec<_>>(), |engine| {
        BLOCK_READS.with(|n| n.set(0));
        let found = engine.fuzzy(TermKind::Word, "paderx", Fuzz { edits: 1, anchor: 2 }, 12);
        assert_eq!(found.iter().map(|t| t.token.as_str()).collect::<Vec<_>>(), ["padero"]);
        assert!(BLOCK_READS.with(|n| n.get()) <= 1, "{} spelling blocks", BLOCK_READS.with(|n| n.get()));
    });
}

#[test]
fn a_name_counts_as_the_name_in_its_countrys_language() {
    // Nominatim gives a named object without a name in its country's language its name there
    // (add_default_place_name), which an English answer shows before a linked node's English
    // name: "Bowie County" over the county node's "Bowie" in the United States, not in Germany.
    let tmp = TempDir::new("default-language-name");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for (country, code, west) in [("United States", *b"US", 0.), ("Deutschland", *b"DE", 2.)] {
        let c = f.boundary(country, 2, [0., west, 1., west + 1.]);
        f.country(c, code);
        let county = f.boundary("Bowie County", 6, [0.1, west + 0.1, 0.9, west + 0.9]);
        f.area_tags(county, &[("name", "Bowie County"), ("_place_name", "Bowie"), ("_place_name:en", "Bowie")]);
        f.poi("Bakery", 0.5, west + 0.5, 0);
    }
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let req = SearchRequest { langs: vec!["en".into()], dedupe: false, ..SearchRequest::new("Bowie County", profile) };
    let mut names: Vec<_> = engine
        .search(&req)
        .unwrap()
        .results
        .iter()
        .map(|r| (r.result.country_code, r.result.name.to_string()))
        .collect();
    names.sort();
    assert_eq!(names, [(Some(*b"de"), "Bowie".to_string()), (Some(*b"us"), "Bowie County".to_string())]);
    let req = SearchRequest { langs: vec!["en".into()], dedupe: false, ..SearchRequest::new("Bakery", profile) };
    let mut shown: Vec<_> = engine
        .search(&req)
        .unwrap()
        .results
        .iter()
        .map(|r| (r.result.country_code, r.full.address.get("county").unwrap_or("").to_string()))
        .collect();
    shown.sort();
    assert_eq!(shown, [(Some(*b"de"), "Bowie".to_string()), (Some(*b"us"), "Bowie County".to_string())]);
}

#[test]
fn a_name_counts_as_the_name_in_its_countrys_language_asked_in_any_case() {
    // Taiwan's language is zh-hant as Nominatim writes it, and a client asks in OSM's zh-Hant:
    // language tags are case-insensitive (BCP 47), so a place with no name:zh-Hant shows its name.
    let tmp = TempDir::new("default-language-case");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let tw = f.boundary("Taiwan", 2, [0., 0., 1., 1.]);
    f.country(tw, *b"TW");
    let city = f.boundary("臺北市", 8, [0.1, 0.1, 0.9, 0.9]);
    f.area_tags(city, &[("name", "臺北市"), ("name:en", "Taipei")]);
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    for (langs, name) in [(&["zh-Hant", "zh", "en"][..], "臺北市"), (&["zh-hant", "en"], "臺北市"), (&["en"], "Taipei")] {
        let langs = langs.iter().map(|l| l.to_string()).collect();
        let req = SearchRequest { langs, ..SearchRequest::new("Taipei", profile) };
        assert_eq!(engine.search(&req).unwrap().results[0].result.name, name, "{:?}", req.langs);
    }
}

#[test]
fn a_full_area_answer_shows_its_own_subdivision_code_after_its_own_key() {
    let tmp = TempDir::new("own-subdivision-code");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let us = f.boundary("United States", 2, [0., 0., 1., 1.]);
    f.country(us, *b"US");
    let texas = f.boundary("Texas", 4, [0.1, 0.1, 0.9, 0.9]);
    f.area_tags(texas, &[("name", "Texas"), ("ISO3166-2", "US-TX")]);
    let geo = f.load(&set);
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let texas = &engine.search(&SearchRequest::new("Texas", profile)).unwrap().results[0];
    assert_eq!(texas.full.display_name, "Texas, United States");
    assert_eq!(texas.full.address.keys().collect::<Vec<_>>(), ["state", "ISO3166-2-lvl4", "country", "country_code"]);
    assert_eq!(texas.full.address.get("ISO3166-2-lvl4"), Some("US-TX"));
}

#[test]
fn a_full_answer_names_its_street_in_the_requested_languages_else_by_its_name() {
    use crate::{index::street_tests::filed_fixture, result::ResultKind};
    let tmp = TempDir::new("street-language");
    let mut f = Geo::default();
    let tw = f.boundary("Taiwan", 2, [0., 0., 1., 1.]);
    f.country(tw, *b"TW");
    f.area_tags(tw, &[("name", "臺灣"), ("name:en", "Taiwan")]);
    f.street("Tayi Road", &[(0.05, 0.02), (0.05, 0.04)]);
    f.address("12", 0.0501, 0.03, Some("Tayi Road"), None);
    let road = [("highway", "tertiary"), ("name", "大義路"), ("name:en", "Tayi Road")];
    let full = filed_fixture(&tmp.0, f, &[&road[..]], &[&[]]);
    let set = tmp.0.join("data");
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    let engine = CoreSearch::full(&full, &geo, &set).unwrap();
    let ask = |q: &str, langs: &[&str]| {
        let langs = langs.iter().map(|l| l.to_string()).collect();
        engine
            .search(&SearchRequest { mode: MatchMode::Nominatim, langs, ..SearchRequest::new(q, Profile::Full) })
            .unwrap()
    };
    // No language asked: each line by its name tag (localization.py), the street's too.
    let street = &ask("Tayi Road", &[]).results[0];
    assert_eq!(street.result.kind, ResultKind::Street);
    assert_eq!((street.result.name.as_ref(), street.full.display_name.as_str()), ("大義路", "大義路, 臺灣"));
    assert_eq!(street.full.address.get("road"), Some("大義路"));
    let house = &ask("12 Tayi Road", &[]).results[0];
    assert_eq!(house.result.kind, ResultKind::House);
    assert_eq!(house.full.display_name, "12, 大義路, 臺灣");
    assert_eq!(house.full.address.get("road"), Some("大義路"));
    // A list: the first language a line has a name in.
    for langs in [&["en"][..], &["de", "en"]] {
        let house = &ask("12 大義路", langs).results[0];
        assert_eq!(house.full.display_name, "12, Tayi Road, Taiwan", "{langs:?}");
        assert_eq!(house.full.address.get("road"), Some("Tayi Road"), "{langs:?}");
        assert_eq!(ask("大義路", langs).results[0].full.display_name, "Tayi Road, Taiwan", "{langs:?}");
    }
}

#[test]
fn a_full_answer_shows_its_postcode_in_its_countrys_form_else_the_next_source_else_its_tag() {
    let tmp = TempDir::new("poi-postcode");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    let nl = f.boundary("Netherlands", 2, [0., 0., 2., 2.]);
    f.country(nl, *b"NL");
    f.poi("Mulders", 1., 1., 0);
    f.poi("Placeholder", 1.5, 1.5, 0);
    f.poi("Covered", 0.5, 0.5, 0);
    let postal = f.boundary("1011 AB", query_server::POSTCODE_AREA_LEVEL, [0.4, 0.4, 0.6, 0.6]);
    f.country(postal, *b"NL");
    let geo = f.load(&set);
    let tags = [
        crate::tags::encode([("addr:housenumber", "301"), ("addr:postcode", "6541at"), ("addr:street", "Weurtseweg")]),
        crate::tags::encode([("addr:postcode", "0000")]),
        crate::tags::encode([("addr:postcode", "0000")]),
    ];
    crate::index::street_tests::string_blob(&set.join("poi_addr.host"), &tags.map(Option::unwrap));
    let profile = Profile::Full;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    let ask = |q: &str| engine.search(&SearchRequest::new(q, profile)).unwrap().results;
    let mulders = &ask("Mulders")[0];
    assert_eq!(mulders.full.display_name, "Mulders, 301, Weurtseweg, 6541 AT, Netherlands");
    assert_eq!(mulders.full.address.get("postcode"), Some("6541 AT"));
    // A postcode its country's pattern rejects gives way to the next source, and is shown as
    // tagged where there is none.
    for (name, shown, postcode) in [
        ("Covered", "Covered, 1011 AB, Netherlands", "1011 AB"),
        ("Placeholder", "Placeholder, 0000, Netherlands", "0000"),
    ] {
        let answer = &ask(name)[0];
        assert_eq!((answer.full.display_name.as_str(), answer.full.address.get("postcode")), (shown, Some(postcode)));
    }
}

#[test]
fn frequent_prefix_candidates_supply_their_indexed_spellings_on_the_first_lookup() {
    use super::exec::KEY_BUILDS;
    use crate::constants::PREFIX_TABLE_TOP;
    use crate::index::terms::TermSource;

    let tmp = TempDir::new("frequent-prefix-spellings");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    for _ in 0..PREFIX_TABLE_TOP {
        f.poi("Cedar Green Willow Birch Maple Grove", 1., 1., 0);
    }
    let geo = f.load(&set);
    let opts = BuildOpts::new(tmp.0.join("runs"));
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, Profile::Immich, &opts).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    let engine = CoreSearch::new(&core, &geo, &set).unwrap();
    KEY_BUILDS.with(|n| n.set(0));
    let terms = engine.short_prefix("ce", &["ce"]).unwrap();
    let term = terms.iter().find(|t| t.token == "cedar green willow birch maple grove").unwrap();
    assert_eq!(term.postings.len(), PREFIX_TABLE_TOP);
    assert_eq!(KEY_BUILDS.with(|n| n.get()), 0);
    let first = core.prefix.spellings((term.postings[0].offset >> 1) as u32).unwrap();
    for posting in &term.postings {
        let keys = core.prefix.spellings((posting.offset >> 1) as u32).unwrap();
        assert!(std::ptr::eq(first, keys), "each identical spelling list occupied its own index pages");
    }
}

/// Cities and regions of eight countries, each country a degree square of its own, named in their
/// own language, English and Japanese as OSM names them, the areas linked to their nodes as the
/// builder links them; `check` runs on an Immich engine over them.
fn named_world(check: impl FnOnce(&CoreSearch<'_>)) {
    fn stored(tags: &[(&str, &str)]) -> String {
        tags.iter().find(|(k, _)| *k == "name:en").unwrap().1.to_string()
    }
    fn country(f: &mut Geo, cc: [u8; 2], west: f32, tags: &[(&str, &str)]) {
        let c = f.boundary(&stored(tags), 2, [0., west, 1., west + 1.]);
        f.country(c, cc);
        f.area_tags(c, tags);
    }
    // A boundary of admin level `level` and `area` tags round (lat, lng) linking its node there of
    // place type `place_type` and `node` tags, each stored by its name:en, the area's tags holding
    // the node's other names as _place_ names.
    fn linked(
        f: &mut Geo,
        (level, place_type): (u8, u8),
        (lat, lng): (f32, f32),
        area: &[(&str, &str)],
        node: &[(&str, &str)],
    ) {
        let poly = f.boundary(&stored(area), level, [lat - 0.1, lng - 0.1, lat + 0.1, lng + 0.1]);
        let mut merged = area.to_vec();
        let place_keys: Vec<_> = node.iter().map(|(k, _)| format!("_place_{k}")).collect();
        let theirs = node.iter().zip(&place_keys).filter(|(pair, _)| !area.contains(pair));
        merged.extend(theirs.map(|((_, v), k)| (k.as_str(), *v)));
        f.area_tags(poly, &merged);
        let label = f.place(&stored(node), place_type, lat, lng);
        f.place_tags(label, node);
        f.claim(poly, label);
    }
    fn linked_city(f: &mut Geo, point: (f32, f32), area: &[(&str, &str)], node: &[(&str, &str)]) {
        linked(f, (8, 0), point, area, node);
    }
    // A region of `area` tags linking a label node of `node` tags.
    fn linked_region(f: &mut Geo, point: (f32, f32), area: &[(&str, &str)], node: &[(&str, &str)]) {
        linked(f, (4, query_server::PLACE_NODE_LABEL_TYPE), point, area, node);
    }
    let tmp = TempDir::new("named-world");
    let set = tmp.0.join("set");
    let mut f = Geo::default();
    country(&mut f, *b"EG", 0., &[("name", "مصر"), ("name:en", "Egypt"), ("name:ja", "エジプト")]);
    let cairo = [("name", "القاهرة"), ("name:en", "Cairo"), ("name:ja", "カイロ")];
    linked_city(&mut f, (0.5, 0.5), &cairo, &cairo);
    country(&mut f, *b"US", 10., &[("name", "United States"), ("name:en", "United States"), ("name:ja", "アメリカ合衆国")]);
    let village = f.place("Cairo", 2, 0.5, 10.5);
    f.place_tags(village, &[("name", "Cairo")]);
    let athens = f.place("Athens", 0, 0.3, 10.3);
    f.place_tags(athens, &[("name", "Athens")]);
    let town = f.place("Greece", 1, 0.7, 10.7);
    f.place_tags(town, &[("name", "Greece")]);
    country(&mut f, *b"DE", 20., &[("name", "Deutschland"), ("name:en", "Germany"), ("name:ja", "ドイツ")]);
    let cologne = [("name", "Köln"), ("name:en", "Cologne"), ("name:ja", "ケルン")];
    linked_city(&mut f, (0.5, 20.5), &cologne, &cologne);
    let munich = [("name", "München"), ("name:en", "Munich"), ("name:ja", "ミュンヘン")];
    linked_city(&mut f, (0.2, 20.2), &munich, &munich);
    let airport = f.poi("Munich International Airport", 0.8, 20.8, 0);
    f.poi_tags(airport, &[("name", "Flughafen München"), ("name:en", "Munich International Airport")]);
    country(&mut f, *b"FR", 30., &[("name", "France"), ("name:en", "France"), ("name:ja", "フランス")]);
    let village = f.place("Cologne", 2, 0.5, 30.5);
    f.place_tags(village, &[("name", "Cologne")]);
    country(&mut f, *b"GR", 40., &[("name", "Ελλάς"), ("name:en", "Greece"), ("name:ja", "ギリシャ")]);
    let athens = f.place("Athens", 0, 0.5, 40.5);
    f.place_tags(athens, &[("name", "Αθήνα"), ("name:en", "Athens"), ("name:ja", "アテネ")]);
    country(&mut f, *b"GB", 50., &[("name", "United Kingdom"), ("name:en", "United Kingdom"), ("name:ja", "イギリス")]);
    linked_city(
        &mut f,
        (0.5, 50.5),
        &[("name", "Greater London"), ("name:en", "Greater London"), ("name:ja", "グレーター・ロンドン")],
        &[("name", "London"), ("name:en", "London"), ("name:ja", "ロンドン")],
    );
    // Regions whose label nodes have no Japanese or German name, where their boundaries have one.
    country(&mut f, *b"RU", 60., &[("name", "Россия"), ("name:en", "Russia"), ("name:ja", "ロシア")]);
    let moscow = f.place("Moscow", 0, 0.5, 60.5);
    f.place_tags(moscow, &[("name", "Москва"), ("name:en", "Moscow"), ("name:ja", "モスクワ")]);
    linked_region(
        &mut f,
        (0.3, 60.3),
        &[("name", "Москва"), ("name:en", "Moscow"), ("name:ja", "モスクワ市")],
        &[("name", "Москва"), ("name:en", "Moscow")],
    );
    country(&mut f, *b"UA", 70., &[("name", "Україна"), ("name:en", "Ukraine"), ("name:ja", "ウクライナ")]);
    linked_region(
        &mut f,
        (0.5, 70.5),
        &[("name", "Київська область"), ("name:en", "Kyiv Oblast"), ("name:ja", "キエフ州"), ("name:de", "Oblast Kiew")],
        &[("name", "Київська область"), ("name:en", "Kyiv Oblast")],
    );
    let geo = f.load(&set);
    // Each city outranks its namesakes by less than a whole word's display penalty, a country its
    // namesake by less than half its importance.
    let units = |importance: f64| (importance / crate::constants::IMP_UNIT) as u32;
    let places: Vec<_> = (0..geo.place_node_count())
        .map(|id| geo.place_node_record(id).unwrap())
        .map(|p| match (geo.get_string(p.name_id).as_ref(), p.lng as u32 / 10) {
            ("Cairo", 1) | ("Cologne", 3) => units(0.35),
            ("Athens", 1) => units(0.4),
            ("Athens", 4) => units(0.6),
            ("Greece", 1) => units(0.45),
            ("Moscow", 6) => units(0.6),
            _ => 0,
        })
        .collect();
    let areas: Vec<_> = (0..geo.admin_polygon_count())
        .map(|slot| match geo.get_string(geo.admin_polygon(slot).unwrap().name_id).as_ref() {
            "Cairo" | "Cologne" => units(0.5),
            "Munich" => units(0.55),
            "Greater London" => units(0.6),
            "Moscow" => units(0.4),
            "Greece" => units(0.8),
            _ => 0,
        })
        .collect();
    let pois = [units(0.45)];
    for (file, values) in crate::constants::IMPORTANCE_FILES.iter().zip([&places[..], &areas, &pois]) {
        std::fs::write(set.join(file), query_server::side_blocks::encode(values)).unwrap();
    }
    let profile = Profile::Immich;
    build_core(&geo, &core_stamps(&set).unwrap(), &set, &tmp.0, profile, &BuildOpts::new(tmp.0.join("runs"))).unwrap();
    let core = CoreIndex::open(&tmp.0).unwrap();
    check(&CoreSearch::new(&core, &geo, &set).unwrap());
}

/// The results of `q` asked in `langs`: each one's name and country as Immich shows them.
fn shown(engine: &CoreSearch<'_>, q: &str, langs: &[&str]) -> Vec<(String, String)> {
    let langs = langs.iter().map(|l| l.to_string()).collect();
    let req = SearchRequest { langs, ..SearchRequest::new(q, Profile::Immich) };
    engine.search(&req).unwrap().results.into_iter().map(|m| (m.immich.name, m.immich.country)).collect()
}

fn pair(name: &str, country: &str) -> (String, String) {
    (name.to_string(), country.to_string())
}

#[test]
fn a_city_shown_in_another_script_keeps_its_place_for_a_query_of_its_stored_name() {
    named_world(|engine| {
        let first = |langs: &[&str]| ["Cairo", "Cologne"].map(|q| shown(engine, q, langs).swap_remove(0));
        assert_eq!(first(&[]), [pair("Cairo", "Egypt"), pair("Cologne", "Germany")]);
        assert_eq!(first(&["ja", "en"]), [pair("カイロ", "エジプト"), pair("ケルン", "ドイツ")]);
    });
}

#[test]
fn a_poi_named_after_a_city_stays_below_the_city_in_any_language() {
    named_world(|engine| {
        assert_eq!(shown(engine, "Munich", &[])[0], pair("Munich", "Germany"));
        assert_eq!(shown(engine, "Munich", &["ja", "en"])[0], pair("ミュンヘン", "ドイツ"));
    });
}

#[test]
fn a_bare_language_keeps_the_city_its_stored_name_matches_first() {
    named_world(|engine| {
        assert_eq!(shown(engine, "Athens", &[])[0], pair("Athens", "Greece"));
        assert_eq!(shown(engine, "Athens", &["ja"])[0], pair("アテネ", "ギリシャ"));
    });
}

#[test]
fn a_linked_area_is_shown_by_its_label_node_in_every_language() {
    named_world(|engine| {
        let langs: [&[&str]; 4] = [&[], &["en"], &["ja"], &["ja", "en"]];
        assert_eq!(
            langs.map(|langs| shown(engine, "London", langs).swap_remove(0)),
            [
                pair("London", "United Kingdom"),
                pair("London", "United Kingdom"),
                pair("ロンドン", "イギリス"),
                pair("ロンドン", "イギリス")
            ]
        );
    });
}

#[test]
fn a_linked_area_goes_by_its_own_name_in_a_language_its_label_node_has_none_in() {
    named_world(|engine| {
        let langs: [&[&str]; 4] = [&[], &["ja"], &["de", "en"], &["ko"]];
        assert_eq!(
            langs.map(|langs| shown(engine, "Kyiv Oblast", langs).swap_remove(0).0),
            ["Kyiv Oblast", "キエフ州", "Oblast Kiew", "Київська область"]
        );
    });
}

#[test]
fn a_query_in_the_local_script_keeps_the_city_first_where_its_region_has_the_language() {
    named_world(|engine| {
        assert_eq!(shown(engine, "Москва", &["ja"]), [pair("モスクワ", "ロシア"), pair("モスクワ市", "ロシア")]);
    });
}

#[test]
fn a_country_asked_by_its_stored_name_comes_first_in_any_language() {
    named_world(|engine| {
        assert_eq!(shown(engine, "Greece", &[])[0], pair("Greece", "Greece"));
        assert_eq!(shown(engine, "Greece", &["ja"])[0], pair("ギリシャ", "ギリシャ"));
    });
}
