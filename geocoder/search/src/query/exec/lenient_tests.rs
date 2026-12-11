use crate::{
    build::{build_core, BuildOpts},
    constants::LENIENT_PENALTY,
    dataset::core_stamps,
    fixture::{Geo, TempDir},
    index::{
        entities::Category,
        street_tests::{filed_fixture, osm, string_blob},
        CoreIndex,
    },
    profile::{Layer, Profile, SearchRequest},
    query::{
        exec::CoreSearch,
        plan::{read_with_phrases, Pass},
    },
    result::ResultKind,
};

/// Austin and Austen in Texas, one edit apart, which the retry's near spellings take for one
/// another, a city far from both, `pois` (name, lat, lon), and `parts`, further parts of Austin
/// that the builder leaves out of search.
fn towns(pois: &[(&str, f32, f32)], parts: &[[f32; 4]]) -> Geo {
    let mut f = Geo::default();
    f.boundary("Texas", 4, [0., 0., 4., 4.]);
    let austin = f.place_area("Austin", 1, [0., 0., 1., 1.]);
    for &rect in parts {
        let part = f.boundary_part(austin, rect);
        f.secondary_part(part, austin);
    }
    f.place_area("Austen", 1, [2., 2., 3., 3.]);
    f.place_area("Tokyo", 1, [5., 5., 6., 6.]);
    for &(name, lat, lon) in pois {
        f.poi(name, lat, lon, 0);
    }
    // The full engine's address index takes a street and a house on it.
    f.street("Long Road", &[(8., 8.), (8., 8.01)]);
    f.address("1", 8., 8.005, Some("Long Road"), None);
    f
}

/// `check` of each engine with the lenient retry, the immich profile's core and the full engine
/// (which also reads the address index), over the towns with `pois` and `parts`.
fn in_both_engines<T>(
    tag: &str,
    (pois, parts): (&[(&str, f32, f32)], &[[f32; 4]]),
    check: impl Fn(Profile, &CoreSearch) -> T,
) -> Vec<(Profile, T)> {
    in_both_worlds(tag, pois.len(), || towns(pois, parts), check)
}

/// `check` of each engine over the world `world` makes, which holds `pois` POIs and the full
/// engine's street and house (towns).
fn in_both_worlds<T>(
    tag: &str,
    pois: usize,
    world: impl Fn() -> Geo,
    check: impl Fn(Profile, &CoreSearch) -> T,
) -> Vec<(Profile, T)> {
    let tmp = TempDir::new(tag);
    let set = tmp.0.join("set");
    let immich = world().load(&set);
    let out = tmp.0.join("immich");
    build_core(&immich, &core_stamps(&set).unwrap(), &set, &out, Profile::Immich, &BuildOpts::new(out.join("runs")))
        .unwrap();
    let core = CoreIndex::open(&out).unwrap();
    let mut checked = vec![(Profile::Immich, check(Profile::Immich, &CoreSearch::new(&core, &immich, &set).unwrap()))];
    let dir = tmp.0.join("full");
    let set = dir.join("data");
    std::fs::create_dir_all(&set).unwrap();
    string_blob(&set.join("poi_addr.host"), &vec![""; pois]);
    osm(&set.join("poi_rows.osm_ids"), &(1..=pois as u64).map(|id| (1, id)).collect::<Vec<_>>());
    let full = filed_fixture(&dir, world(), &[&[("highway", "residential")]], &[&[("addr:street", "Long Road")]]);
    let geo = query_server::Index::load(
        set.to_str().unwrap(),
        query_server::DEFAULT_STREET_CELL_LEVEL,
        query_server::DEFAULT_ADMIN_CELL_LEVEL,
        query_server::DEFAULT_SEARCH_DISTANCE,
    )
    .unwrap();
    checked.push((Profile::Full, check(Profile::Full, &CoreSearch::full(&full, &geo, &set).unwrap())));
    checked
}

/// Each engine's answer to `q` as (name, lat, lon), in order, over the towns with `pois` and no
/// further parts.
fn answers(tag: &str, pois: &[(&str, f32, f32)], q: &str) -> Vec<(Profile, Vec<(String, f64, f64)>)> {
    answers_with_parts(tag, (pois, &[]), q)
}

/// `answers` over the towns with `pois` and `parts`.
fn answers_with_parts(
    tag: &str,
    world: (&[(&str, f32, f32)], &[[f32; 4]]),
    q: &str,
) -> Vec<(Profile, Vec<(String, f64, f64)>)> {
    in_both_engines(tag, world, |profile, engine| {
        let answer = engine.search(&SearchRequest::new(q, profile)).unwrap();
        answer.results.iter().map(|r| (r.result.name.to_string(), r.result.point.0, r.result.point.1)).collect()
    })
}

/// `found` for each engine.
fn in_each<T: Clone>(found: T) -> Vec<(Profile, T)> {
    vec![(Profile::Immich, found.clone()), (Profile::Full, found)]
}

#[test]
fn a_retry_answer_outside_the_area_a_query_names_is_dropped() {
    // "holiday" matches nothing, so only the retry reads "Cafe, Austin", whose near spellings
    // find the cafe in Austen: no answer to a search in Austin.
    let found = answers("lenient-frame-outside", &[("Cafe", 2.5, 2.5)], "Cafe holiday, Austin");
    let cafes: Vec<_> =
        found.into_iter().map(|(p, rows)| (p, rows.into_iter().filter(|r| r.0 == "Cafe").count())).collect();
    assert_eq!(cafes, in_each(0));
}

#[test]
fn a_retry_answer_inside_the_area_a_query_names_is_kept() {
    let found = answers("lenient-frame-inside", &[("Cafe", 0.5, 0.5), ("Cafe", 2.5, 2.5)], "Cafe holiday, Austin");
    assert_eq!(found, in_each(vec![("Cafe".to_string(), 0.5, 0.5)]));
}

#[test]
fn a_retry_with_no_answer_inside_the_area_answers_the_area() {
    let found = in_both_engines("lenient-frame-area", (&[("Cafe", 5.5, 5.5)], &[]), |profile, engine| {
        let answer = engine.search(&SearchRequest::new("Cafe holiday, Austin", profile)).unwrap();
        let rows = answer.results.iter();
        rows.map(|r| (r.result.name.to_string(), r.result.kind, r.result.accuracy >= LENIENT_PENALTY))
            .collect::<Vec<_>>()
    });
    assert_eq!(found, in_each(vec![("Austin".to_string(), ResultKind::Area, true)]));
}

#[test]
fn a_retry_whose_area_words_name_no_area_answers_anywhere_as_before() {
    // "Austn" names no area: only near spellings, the retry's, take it for Austin and Austen.
    let mut found = answers("lenient-frame-none", &[("Cafe", 0.5, 0.5), ("Cafe", 2.5, 2.5)], "Cafe holiday, Austn");
    for (_, rows) in &mut found {
        rows.sort_by(|a, b| a.1.total_cmp(&b.1));
    }
    assert_eq!(found, in_each(vec![("Cafe".to_string(), 0.5, 0.5), ("Cafe".to_string(), 2.5, 2.5)]));
}

#[test]
fn a_retry_answer_inside_an_outer_area_the_area_words_name_is_kept() {
    // "Texas Austin" finds Austin, in Texas, which the words name too: the cafe in Austen is in
    // Texas.
    let found = answers("lenient-frame-outer", &[("Cafe", 2.5, 2.5)], "Cafe holiday, Texas Austin");
    assert_eq!(found, in_each(vec![("Cafe".to_string(), 2.5, 2.5)]));
}

#[test]
fn a_retry_answer_in_a_part_the_area_leaves_out_is_kept() {
    // Austin has a second part past Tokyo that the builder leaves out of search: no entity stands
    // for that part, but the cafe in it lies in Austin.
    let parts = [[7., 7., 7.5, 7.5]];
    let found = answers_with_parts("lenient-frame-part", (&[("Cafe", 7.25, 7.25)], &parts), "Cafe holiday, Austin");
    assert_eq!(found, in_each(vec![("Cafe".to_string(), 7.25, 7.25)]));
}

#[test]
fn a_retry_answer_inside_an_area_the_area_words_name_is_kept_where_their_search_finds_another() {
    // No area is named "Alba County": its search finds the village of Alba in Wood County, by the
    // county's word. The county named Alba holds the cafe; no search of the words answers it, but
    // a name in them names it, so the retry's cafe there is kept.
    let world = || {
        let mut f = Geo::default();
        f.boundary("Alba", 6, [0., 0., 1., 1.]);
        f.boundary("Wood County", 6, [5., 5., 6., 6.]);
        f.place_area("Alba", 2, [5.2, 5.2, 5.4, 5.4]);
        f.poi("Cafe", 0.5, 0.5, 0);
        f.street("Long Road", &[(8., 8.), (8., 8.01)]);
        f.address("1", 8., 8.005, Some("Long Road"), None);
        f
    };
    let found = in_both_worlds("lenient-frame-named", 1, world, |profile, engine| {
        let answer = engine.search(&SearchRequest::new("Cafe, Alba County", profile)).unwrap();
        let rows = answer.results.iter();
        rows.map(|r| (r.result.name.to_string(), r.result.point.0, r.result.point.1)).collect::<Vec<_>>()
    });
    assert_eq!(found, in_each(vec![("Cafe".to_string(), 0.5, 0.5)]));
}

#[test]
fn a_result_the_frame_leaves_out_ends_its_round_as_one_it_keeps() {
    // The reading "Cafe, Austin Texas" finds the cafe in Austin in its first search. A result the
    // frame leaves out is no answer but ends its round all the same: past it the reading runs no
    // more of its costlier searches than past a result it keeps, and the area answers instead.
    let found = in_both_engines("lenient-rounds", (&[("Cafe", 0.5, 0.5)], &[]), |profile, engine| {
        let req = SearchRequest::new("Cafe, Austin Texas", profile);
        let plan = read_with_phrases(&req, engine.terms(), Pass::Typo, &mut Default::default()).unwrap();
        let run = |keep: bool| {
            let (results, rounds, ..) = engine.execute_where(&req, std::slice::from_ref(&plan), 0, |_| keep);
            (results.iter().map(|r| r.result.name.to_string()).collect::<Vec<_>>(), rounds)
        };
        (run(false), run(true), plan.searches.len())
    });
    for (profile, ((none, left_out), (cafe, kept), searches)) in found {
        assert_eq!((none, cafe), (Vec::new(), vec!["Cafe".to_string()]), "{profile:?}");
        assert_eq!(left_out, kept, "{profile:?}");
        assert!(kept < searches, "{profile:?}: {kept} rounds of {searches} searches");
    }
}

#[test]
fn a_request_for_pois_alone_is_framed_by_the_area_and_never_answered_with_it() {
    // A request for POIs alone, by layer or by the cafe's category, finds no area itself, yet its
    // retry is framed by Austin all the same: the cafe in Austen stays out, and Austin, which the
    // request leaves out, does not answer in its place. The cafe in Austin answers as the request
    // answers "Cafe" alone.
    for (tag, at) in [("lenient-pois-outside", (2.5, 2.5)), ("lenient-pois-inside", (0.5, 0.5))] {
        let found = in_both_engines(tag, (&[("Cafe", at.0, at.1)], &[]), |profile, engine| {
            let rows = |req: &SearchRequest| {
                let answer = engine.search(req).unwrap();
                answer.results.iter().map(|r| (r.result.name.to_string(), r.result.point)).collect::<Vec<_>>()
            };
            let cafe = engine.search(&SearchRequest::new("Cafe", profile)).unwrap();
            let c = &cafe.results.first().expect("the cafe").result.category;
            let category = Category { class: c.class.to_string().into(), typ: c.typ.to_string().into() };
            let q = SearchRequest::new("Cafe holiday, Austin", profile);
            let requests =
                [SearchRequest { layers: Some([Layer::Poi].into()), ..q.clone() }, SearchRequest { categories: [category].into(), ..q }];
            requests.map(|req| (rows(&SearchRequest { q: "Cafe".into(), ..req.clone() }), rows(&req)))
        });
        for (profile, [by_layer, by_category]) in found {
            assert!(!by_layer.0.is_empty(), "{tag} {profile:?}: the layer admits the cafe");
            for (alone, framed) in [by_layer, by_category] {
                let want = if at == (0.5, 0.5) { alone } else { Vec::new() };
                assert_eq!(framed, want, "{tag} {profile:?}");
            }
        }
    }
}
