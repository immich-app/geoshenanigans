//! The landmark of an answer (AddressDetails::landmark), which leads its display_name and which
//! the location line shows unless the water takes its place: the smallest POI outline of a
//! landmark class that holds the point; without one, the nearest named point of a landmark class
//! of the major or notable tier within 25 m of it (POINT_LANDMARK_M), in every preset.

use super::*;

const MUSEUM: u8 = 0;
const ATTRACTION: u8 = 1;
const MONUMENT: u8 = 21;
const STADIUM: u8 = 62;
const BEACH: u8 = 82;
const BAY: u8 = 91;
const CAPE: u8 = 92;
const ISLAND: u8 = 93;
const NATIONAL_PARK: u8 = 130;
const POWER_PLANT: u8 = 150;
const GENERIC_RANK30: u8 = 170;
const CAFE: u8 = 180;
const SUPERMARKET: u8 = 241;
const MAJOR: u8 = 1;
const NOTABLE: u8 = 2;
const ALL: u8 = 3;

/// A POI of the fixtures: its name, category and tier, its point metres north and east of the
/// dataset's origin, and its outline, a rectangle (south, west, north, east) there, none for a
/// point.
#[derive(Clone, Copy)]
struct Poi {
    name: &'static str,
    category: u8,
    tier: u8,
    at: (f64, f64),
    outline: Option<Span>,
}

/// A point POI.
fn point(name: &'static str, category: u8, tier: u8, at: (f64, f64)) -> Poi {
    Poi { name, category, tier, at, outline: None }
}

/// A POI of the major tier whose outline is the rectangle `span`, its point in the middle.
fn outline(name: &'static str, category: u8, (s, w, n, e): Span) -> Poi {
    Poi { name, category, tier: MAJOR, at: ((s + n) / 2.0, (w + e) / 2.0), outline: Some((s, w, n, e)) }
}

/// A dataset and the POIs of its POI files, record i the i-th, each listed in the POI cell of its
/// point and named by a string of the dataset's (the same string for the same name, as the
/// builder's pool holds each once), with poi_meta.json's `meta` where one is given.
struct Fixture {
    dataset: TestIndex,
    pois: Vec<Poi>,
    meta: Option<&'static str>,
}

impl Fixture {
    /// The POIs in Testland, round the fixtures' origin.
    fn new(pois: &[Poi]) -> Self {
        Self::of(TestIndex::new(), pois)
    }

    fn of(dataset: TestIndex, pois: &[Poi]) -> Self {
        Fixture { dataset, pois: pois.to_vec(), meta: None }
    }

    fn meta(mut self, meta: &'static str) -> Self {
        self.meta = Some(meta);
        self
    }

    fn index(self) -> Index {
        let dir = ScratchDir::new();
        self.index_in(dir.path())
    }

    /// The index, its dataset's files written into `dir`, which may hold more (an islands dir),
    /// loaded from it.
    fn index_in(mut self, dir: &std::path::Path) -> Index {
        let names: Vec<u32> = self.pois.iter().map(|poi| self.dataset.interned(poi.name)).collect();
        let origin = self.dataset.origin;
        self.dataset.write(dir);
        let mut index = load_dir(dir);
        let mut records = Vec::new();
        let mut cells = Vec::new();
        for (i, (poi, &name_id)) in self.pois.iter().zip(&names).enumerate() {
            let middle = at_from(origin, poi.at.0, poi.at.1);
            // Its corners at 1e-7 degrees (encoding 3) from its low corner.
            let polygon = poi.outline.map(|(s, w, n, e)| {
                let low = at_from(origin, s, w);
                let steps = |v: f32, from: f32| ((v as f64 - from as f64) / 1e-7).round() as u32;
                let corners = [at_from(origin, s, w), at_from(origin, s, e), at_from(origin, n, e), at_from(origin, n, w)];
                poi_files::PoiPolygon {
                    encoding: 3, bmin_lat: low.lat, bmin_lng: low.lng,
                    q: corners.iter().map(|c| (steps(c.lat, low.lat), steps(c.lng, low.lng))).collect(),
                }
            });
            let record = PoiRecord {
                lat: middle.lat, lng: middle.lng, vertex_offset: if polygon.is_some() { 0 } else { NO_DATA }, name_id,
                category: poi.category, tier: poi.tier, flags: 0, importance: 0,
                parent_street_id: NO_DATA, parent_postcode_id: NO_DATA, parent_poly_id: NO_DATA,
            };
            records.push((record, polygon));
            cells.push((cell_id_at_level(middle.lat as f64, middle.lng as f64, DEFAULT_ADMIN_CELL_LEVEL), i as u32));
        }
        let (records, vertices) = poi_files::encode(&records);
        index.poi_index = Some(cell_pairs::from_pairs(cells, cell_pairs::POI));
        index.poi_records = Some(PoiRecords::open(FileBytes::Owned(records)).unwrap());
        index.poi_vertices = Some(FileBytes::Owned(vertices));
        if let Some(meta) = self.meta {
            index.poi_meta = PoiMeta::from_json(meta);
        }
        index
    }
}

/// The answer at `north`, `east` metres from the fixtures' origin, as served.
fn answer(index: &Index, north: f64, east: f64) -> serde_json::Value {
    let (lat, lng) = query_point(north, east);
    serde_json::to_value(index.query(lat, lng)).unwrap()
}

/// The landmark of the answer at `north`, `east` metres from the fixtures' origin.
fn landmark(index: &Index, north: f64, east: f64) -> Option<String> {
    answer(index, north, east)["address"]["landmark"].as_str().map(str::to_owned)
}

/// The category of the POI the landmark of the answer at `north`, `east` names.
fn landmark_category(index: &Index, north: f64, east: f64) -> Option<u8> {
    let (lat, lng) = query_point(north, east);
    index.query(lat, lng).landmark_poi.map(|poi| poi.category)
}

#[test]
fn a_point_names_the_landmark_within_25_m_by_the_scans_metric_and_no_farther() {
    // An attraction of the notable tier on the equator, at (0, 0): the farthest latitude due
    // north at no more than 25 m from it by the metric the POI scans measure a point with is
    // 25.0 m off, and names it; the next latitude, a hair farther, and 25.1 m off do not.
    let origin = (0.0, 0.0);
    let index = Fixture::of(TestIndex::around(origin), &[point("Old Well", ATTRACTION, NOTABLE, (0.0, 0.0))]).index();
    let metres = |lat: f64| poi_point_distance_m(lat, 0.0, 0.0, 0.0);
    let mut lat = (POINT_LANDMARK_M / 6_371_000.0).to_degrees();
    while metres(lat) > POINT_LANDMARK_M {
        lat = lat.next_down();
    }
    while metres(lat.next_up()) <= POINT_LANDMARK_M {
        lat = lat.next_up();
    }
    assert_eq!(metres(lat), 25.0);
    assert!(metres(lat.next_up()) > 25.0);
    let landmark_at = |lat: f64| index.query(lat, 0.0).address.landmark.map(Cow::into_owned);
    assert_eq!(landmark_at(lat).as_deref(), Some("Old Well"));
    assert_eq!(landmark_at(lat.next_up()), None);
    let lat = (25.1 / 6_371_000.0_f64).to_degrees();
    assert!((metres(lat) - 25.1).abs() < 1e-9);
    assert_eq!(landmark_at(lat), None);
    // Its display_name leads with it, and `places` lists it as before.
    let named = serde_json::to_value(index.query((10.0 / 6_371_000.0_f64).to_degrees(), 0.0)).unwrap();
    assert_eq!(named["display_name"], "Old Well, Testland");
    assert_eq!(named["places"][0]["name"], "Old Well");
}

#[test]
fn the_nearest_landmark_point_wins_and_equal_distances_go_to_the_name_then_the_category() {
    // Two gates 10 and 20 m north of the point: the nearer names it, whichever record comes
    // first. Two arches at one spot: the smaller name. Two records of one name at one spot (a
    // monument and an attraction): the lower category. Never the record order.
    let both_orders = |a: Poi, b: Poi| [Fixture::new(&[a, b]).index(), Fixture::new(&[b, a]).index()];
    for index in both_orders(point("Far Gate", ATTRACTION, NOTABLE, (20.0, 0.0)), point("Near Gate", MONUMENT, NOTABLE, (10.0, 0.0))) {
        assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Near Gate"));
    }
    for index in both_orders(point("Beta Arch", ATTRACTION, MAJOR, (10.0, 0.0)), point("Alpha Arch", MONUMENT, NOTABLE, (10.0, 0.0))) {
        assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Alpha Arch"));
    }
    for index in both_orders(point("Twin Arch", MONUMENT, NOTABLE, (10.0, 0.0)), point("Twin Arch", ATTRACTION, NOTABLE, (10.0, 0.0))) {
        assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Twin Arch"));
        assert_eq!(landmark_category(&index, 0.0, 0.0), Some(ATTRACTION));
    }
}

#[test]
fn a_landmark_outline_round_the_point_beats_a_nearer_landmark_point() {
    // A museum's outline holds the point and a monument stands on it: the outline names the
    // landmark, the point's distance of 0 m notwithstanding. A bay's outline, of no landmark
    // class, holds it too and leaves the monument the landmark, as does an outline nearby that
    // does not hold the point.
    let monument = point("Market Cross", MONUMENT, NOTABLE, (0.0, 0.0));
    let museum = outline("Town Museum", MUSEUM, (-50.0, -50.0, 50.0, 50.0));
    let index = Fixture::new(&[monument, museum]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Town Museum"));
    let bay = outline("Quiet Bay", BAY, (-500.0, -500.0, 500.0, 500.0));
    let aside = outline("Old Hall", MUSEUM, (20.0, 20.0, 60.0, 60.0));
    let index = Fixture::new(&[monument, bay, aside]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Market Cross"));
}

#[test]
fn a_landmark_outline_behind_five_smaller_outlines_still_beats_a_landmark_point() {
    // Five smaller bays, of no landmark class and each of its own name, hold the point inside a
    // museum's outline, with a monument on the point: the museum names the landmark, though the
    // five fill the nearby list ahead of it.
    let mut pois = vec![point("Market Cross", MONUMENT, NOTABLE, (0.0, 0.0)), outline("Town Museum", MUSEUM, (-400.0, -400.0, 400.0, 400.0))];
    for (k, name) in ["Bay A", "Bay B", "Bay C", "Bay D", "Bay E"].into_iter().enumerate() {
        let half = 50.0 + 50.0 * k as f64;
        pois.push(outline(name, BAY, (-half, -half, half, half)));
    }
    let index = Fixture::new(&pois).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Town Museum"));
}

#[test]
fn only_points_of_the_major_and_notable_tiers_name_the_landmark() {
    // An attraction 5 m north of the point names it from the major or notable tier; from the all
    // tier (addresses and max ship it), the everything tier or none, it does not. A cafe or a
    // supermarket of the all tier never does either, though both map to a landmark class, and
    // both still show in `places`. The record's tier decides, not its category: a cafe a wiki tag
    // lifts into the notable tier names it.
    for (tier, named) in [(MAJOR, true), (NOTABLE, true), (ALL, false), (POI_EVERYTHING_TIER, false), (0, false)] {
        let index = Fixture::new(&[point("Old Well", ATTRACTION, tier, (5.0, 0.0))]).index();
        assert_eq!(landmark(&index, 0.0, 0.0).is_some(), named, "tier {tier}");
    }
    let shops = [point("Corner Cafe", CAFE, ALL, (5.0, 0.0)), point("Village Shop", SUPERMARKET, ALL, (-5.0, 0.0))];
    let meta = r#"{"180": {"name": "cafe", "max_distance": 100}, "241": {"name": "supermarket", "max_distance": 100}}"#;
    let index = Fixture::new(&shops).meta(meta).index();
    let found = answer(&index, 0.0, 0.0);
    assert_eq!(found["address"].get("landmark"), None, "{found}");
    let mut places: Vec<&str> = found["places"].as_array().unwrap().iter().map(|p| p["name"].as_str().unwrap()).collect();
    places.sort_unstable();
    assert_eq!(places, ["Corner Cafe", "Village Shop"]);
    let index = Fixture::new(&[point("Corner Cafe", CAFE, NOTABLE, (5.0, 0.0))]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Corner Cafe"));
}

#[test]
fn a_point_of_no_landmark_class_never_names_the_landmark() {
    // Islands, bays, capes, power plants and generic rank-30 features map to no landmark class
    // (poi_category_to_osm_class): on the point, of either tier, none names it; a monument does.
    for category in [ISLAND, BAY, CAPE, POWER_PLANT, GENERIC_RANK30] {
        for tier in [MAJOR, NOTABLE] {
            let index = Fixture::new(&[point("Spot", category, tier, (0.0, 0.0))]).index();
            assert_eq!(landmark(&index, 0.0, 0.0), None, "category {category}, tier {tier}");
        }
    }
    let index = Fixture::new(&[point("Spot", MONUMENT, NOTABLE, (0.0, 0.0))]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Spot"));
}

#[test]
fn a_point_of_a_category_found_only_inside_names_the_landmark() {
    // A stadium node, of a category `places` lists only round the point (max_distance 0), 10 m
    // north names the landmark, though `places` still leaves it out; 30 m north it names nothing.
    let meta = r#"{"62": {"name": "stadium", "max_distance": 0}}"#;
    let index = Fixture::new(&[point("Town Stadium", STADIUM, NOTABLE, (10.0, 0.0))]).meta(meta).index();
    let found = answer(&index, 0.0, 0.0);
    assert_eq!(found["address"]["landmark"], "Town Stadium", "{found}");
    assert_eq!(found.get("places"), None, "{found}");
    assert_eq!(landmark(&index, -20.0, 0.0), None);
}

#[test]
fn a_point_no_address_anchors_gets_no_landmark() {
    // 60 km north, outside Testland, with no street, place node or water near, the point has no
    // address and no landmark, a monument 5 m off notwithstanding, as a landmark outline round it
    // gets none (query_address); in Testland the monument names it.
    let index = Fixture::new(&[point("Lone Cairn", MONUMENT, NOTABLE, (60_005.0, 0.0)), point("Town Cairn", MONUMENT, NOTABLE, (5.0, 0.0))]).index();
    let (lat, lng) = query_point(60_000.0, 0.0);
    assert_eq!(serde_json::to_string(&index.query(lat, lng)).unwrap(), NOTHING_FOUND);
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Town Cairn"));
}

#[test]
fn a_landmark_point_keeps_the_line_from_the_water_round_it() {
    // In Testsee, a lake of 4 km², 500 m from its shores: without a landmark the lake takes the
    // line. A national park's outline round the lake gives way to it (larger than the lake); a
    // national park's point 10 m off names the landmark and keeps the line, as a point has no
    // area the lake could be smaller than.
    let with_lake = |pois: &[Poi]| {
        let mut index = Fixture::new(pois).index();
        index.water = Some(lake_near(ORIGIN).layer());
        index
    };
    let lake = |index: &Index| answer(index, 1500.0, 1500.0)["water"]["landmark"].as_bool().unwrap_or(false);
    assert!(lake(&with_lake(&[])));
    let park = with_lake(&[outline("Lake Park", NATIONAL_PARK, (0.0, 0.0, 4000.0, 4000.0))]);
    assert_eq!(landmark(&park, 1500.0, 1500.0).as_deref(), Some("Lake Park"));
    assert!(lake(&park));
    let park = with_lake(&[point("Lake Park", NATIONAL_PARK, MAJOR, (1510.0, 1500.0))]);
    assert_eq!(landmark(&park, 1500.0, 1500.0).as_deref(), Some("Lake Park"));
    assert!(!lake(&park));
    // So does a beach's point, a natural feature, which gives way to a smaller water by area.
    let beach = with_lake(&[point("Lake Beach", BEACH, NOTABLE, (1510.0, 1500.0))]);
    assert!(!lake(&beach));
}

#[test]
fn a_landmark_point_takes_the_line_from_the_island_round_it() {
    // On Lundy, an island 2 km across round the origin, the island names the line where the
    // answer has no local place; a lighthouse point 10 m off names the landmark and takes the
    // line from it, and one 30 m off leaves it the island's.
    let island = |pois: &[Poi]| {
        let dir = ScratchDir::new();
        let islands = dir.path().join("islands");
        std::fs::create_dir(&islands).unwrap();
        let mut layer = TestIndex { origin: ORIGIN, ..TestIndex::default() };
        layer.boundary("Lundy", 2, 0, (-1000.0, -1000.0, 1000.0, 1000.0));
        layer.polygons[0].0.country_code = 1;
        layer.write(&islands);
        let index = Fixture::new(pois).index_in(dir.path());
        answer(&index, 0.0, 0.0)
    };
    let alone = island(&[]);
    assert_eq!(alone["island"]["name"], "Lundy", "{alone}");
    assert_eq!(alone["island"]["landmark"], true, "{alone}");
    let near = island(&[point("Old Light", MONUMENT, NOTABLE, (10.0, 0.0))]);
    assert_eq!(near["address"]["landmark"], "Old Light", "{near}");
    assert_eq!(near["island"].get("landmark"), None, "{near}");
    let far = island(&[point("Old Light", MONUMENT, NOTABLE, (30.0, 0.0))]);
    assert_eq!(far["address"].get("landmark"), None, "{far}");
    assert_eq!(far["island"]["landmark"], true, "{far}");
}
