//! The landmark of an answer (AddressDetails::landmark), which leads its display_name and which
//! the location line shows unless the water takes its place: the smallest POI outline of a
//! landmark class that holds the point, or circle that stands for one (poi_radius.bin), by area;
//! without one, the nearest named point of a landmark class of the major or notable tier within
//! 25 m of it (POINT_LANDMARK_M), in every preset.

use super::*;

const MUSEUM: u8 = 0;
const ATTRACTION: u8 = 1;
const MONUMENT: u8 = 21;
const THEME_PARK: u8 = 3;
const PARK: u8 = 60;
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
/// dataset's origin (its longitude wrapped into ±180), its outline, a rectangle (south, west,
/// north, east) there, none for a point, and its value in poi_radius.bin, none where it has none.
#[derive(Clone, Copy)]
struct Poi {
    name: &'static str,
    category: u8,
    tier: u8,
    at: (f64, f64),
    outline: Option<Span>,
    radius: Option<u32>,
}

/// A point POI.
fn point(name: &'static str, category: u8, tier: u8, at: (f64, f64)) -> Poi {
    Poi { name, category, tier, at, outline: None, radius: None }
}

/// A POI of the major tier whose outline is the rectangle `span`, its point in the middle.
fn outline(name: &'static str, category: u8, (s, w, n, e): Span) -> Poi {
    Poi { name, category, tier: MAJOR, at: ((s + n) / 2.0, (w + e) / 2.0), outline: Some((s, w, n, e)), radius: None }
}

/// A POI of the major tier stored as its point `at` and the radius byte `byte` (POI_RADIUS_FILE):
/// a circle round it of poi_radius_m(byte) for a byte of 2 to 255.
fn circle(name: &'static str, category: u8, at: (f64, f64), byte: u32) -> Poi {
    Poi { name, category, tier: MAJOR, at, outline: None, radius: Some(byte) }
}

/// The point `metres` from `centre` (a record's point) at `bearing` degrees clockwise from north,
/// in the centre's frame (poi_circle_distance_m), its longitude wrapped into ±180.
fn from_centre(centre: NodeCoord, bearing: f64, metres: f64) -> (f64, f64) {
    let (lat, lng) = (f64::from(centre.lat), f64::from(centre.lng));
    let north = metres * bearing.to_radians().cos() / POI_METRES_PER_DEGREE;
    let east = metres * bearing.to_radians().sin() / (POI_METRES_PER_DEGREE * lat.to_radians().cos());
    let lng = lng + east;
    (lat + north, if lng > 180.0 { lng - 360.0 } else if lng < -180.0 { lng + 360.0 } else { lng })
}

/// A dataset and the POIs of its POI files, record i the i-th, each listed in the POI cell of its
/// point and named by a string of the dataset's (the same string for the same name, as the
/// builder's pool holds each once), with poi_meta.json's `meta` where one is given, and
/// poi_radius.bin where a POI has a value in it (0 for the others).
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
            let mut middle = at_from(origin, poi.at.0, poi.at.1);
            if middle.lng > 180.0 {
                middle.lng -= 360.0;
            }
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
        if self.pois.iter().any(|poi| poi.radius.is_some()) {
            let values: Vec<u32> = self.pois.iter().map(|poi| poi.radius.unwrap_or(0)).collect();
            index.poi_radius = Some(SideBlocks::open(FileBytes::Owned(side_blocks::encode(&values)), POI_RADIUS_FILE).unwrap());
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
fn the_landmark_names_the_record_of_the_ring_or_point_it_is() {
    // A museum of two rings, records 0 and 1 of one name, and a monument: the landmark carries the
    // record of the ring round the point, or of the point within 25 m of it, so a reader can show
    // that very POI rather than the nearest of its name.
    let pois = [
        outline("Town Museum", MUSEUM, (-50.0, -50.0, 50.0, 50.0)),
        outline("Town Museum", MUSEUM, (950.0, -50.0, 1050.0, 50.0)),
        point("Market Cross", MONUMENT, NOTABLE, (2000.0, 0.0)),
    ];
    let index = Fixture::new(&pois).index();
    let record = |north: f64| {
        let (lat, lng) = query_point(north, 0.0);
        index.query(lat, lng).landmark_poi.map(|poi| poi.record)
    };
    assert_eq!([record(0.0), record(1000.0), record(2010.0)], [Some(0), Some(1), Some(2)]);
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

/// The landmark of the answer at (lat, lng).
fn landmark_at(index: &Index, (lat, lng): (f64, f64)) -> Option<String> {
    index.query(lat, lng).address.landmark.map(Cow::into_owned)
}

/// The point of POI record `id` as its record stores it.
fn stored(index: &Index, id: u32) -> NodeCoord {
    let poi = index.poi_record(id).unwrap();
    NodeCoord { lat: poi.lat, lng: poi.lng }
}

#[test]
fn a_circle_names_the_landmark_within_its_radius_in_its_centres_frame() {
    // A park stored as a circle of 256 m (byte 110): at each bearing the point 256 m × (1 − 1e-6)
    // from its centre in the centre's frame names it, and the point 256 m × (1 + 1e-6) off does
    // not, on the equator, at 60° north and 200 m east of the origin's antimeridian, the point
    // west of it, in Testland. At 60° the frame is the centre's, not the point's: in the frame of
    // a point north-east of the centre the farther one would lie inside.
    let antimeridian = (-16.8, 179.999);
    let mut far_east = TestIndex { origin: antimeridian, ..TestIndex::default() };
    far_east.boundary("Testland", 2, 0, (-20_000.0, -20_000.0, 20_000.0, 80.0));
    let all_round = [0.0, 45.0, 90.0, 135.0, 180.0, 225.0, 270.0, 315.0];
    let cases = [(TestIndex::around((0.0, 0.0)), (0.0, 0.0), &all_round[..]), (TestIndex::around((60.0, 20.0)), (0.0, 0.0), &all_round[..]),
                 (far_east, (0.0, 200.0), &[225.0, 270.0, 315.0][..])];
    for (dataset, centre, bearings) in cases {
        let origin = dataset.origin;
        let index = Fixture::of(dataset, &[circle("Round Park", PARK, centre, 110)]).index();
        let centre = stored(&index, 0);
        for &bearing in bearings {
            let inside = from_centre(centre, bearing, 256.0 * (1.0 - 1e-6));
            let outside = from_centre(centre, bearing, 256.0 * (1.0 + 1e-6));
            assert_eq!(landmark_at(&index, inside).as_deref(), Some("Round Park"), "{origin:?} at {bearing}°: {inside:?}");
            assert_eq!(landmark_at(&index, outside), None, "{origin:?} at {bearing}°: {outside:?}");
        }
    }
}

#[test]
fn a_circle_of_a_category_found_only_inside_names_the_landmark() {
    // A theme park, which `places` lists only round the point (max_distance 0), stored as a
    // circle of 256 m: 100 m from its centre it names the landmark; 300 m off it names nothing
    // and lists nowhere, as its outline would.
    let meta = r#"{"3": {"name": "theme_park", "max_distance": 0}}"#;
    let index = Fixture::new(&[circle("Funland", THEME_PARK, (0.0, 0.0), 110)]).meta(meta).index();
    let centre = stored(&index, 0);
    assert_eq!(landmark_at(&index, from_centre(centre, 30.0, 100.0)).as_deref(), Some("Funland"));
    let (lat, lng) = from_centre(centre, 30.0, 300.0);
    let found = serde_json::to_value(index.query(lat, lng)).unwrap();
    assert_eq!((found["address"].get("landmark"), found.get("places")), (None, None), "{found}");
}

#[test]
fn of_circles_round_the_point_the_smallest_names_it_and_equal_radii_go_to_the_name_then_the_category() {
    // A park of 2,048 m (byte 146) and one of 256 m (byte 110) round the point: the smaller.
    // Two of 256 m, centred 30 m apart: the smaller name, whichever is nearer. Two of one name and
    // radius: the lower category. Never the record order.
    let both_orders = |a: Poi, b: Poi| [Fixture::new(&[a, b]).index(), Fixture::new(&[b, a]).index()];
    for index in both_orders(circle("Big Park", PARK, (0.0, 0.0), 146), circle("Small Park", PARK, (0.0, 0.0), 110)) {
        assert_eq!(landmark(&index, 50.0, 0.0).as_deref(), Some("Small Park"));
    }
    for index in both_orders(circle("Beta Park", PARK, (0.0, 0.0), 110), circle("Alpha Park", PARK, (30.0, 0.0), 110)) {
        assert_eq!(landmark(&index, 5.0, 0.0).as_deref(), Some("Alpha Park"));
    }
    for index in both_orders(circle("Twin Park", PARK, (0.0, 0.0), 110), circle("Twin Park", THEME_PARK, (30.0, 0.0), 110)) {
        assert_eq!(landmark(&index, 5.0, 0.0).as_deref(), Some("Twin Park"));
        assert_eq!(landmark_category(&index, 5.0, 0.0), Some(THEME_PARK));
    }
}

#[test]
fn a_circle_round_the_point_beats_a_landmark_point_and_meets_an_outline_by_area() {
    // A circle of 256 m round the point names it before a monument on the point. An outline
    // 100 m square round the point and a circle round it go by area (no dir holds both; Cities
    // stores its landmarks as circles alone): the outline before a circle of 256 m, a circle of
    // 32 m (byte 74) before the outline.
    let monument = point("Market Cross", MONUMENT, NOTABLE, (0.0, 0.0));
    for index in [Fixture::new(&[monument, circle("Round Park", PARK, (40.0, 0.0), 110)]).index(),
                  Fixture::new(&[circle("Round Park", PARK, (40.0, 0.0), 110), monument]).index()] {
        assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Round Park"));
    }
    let square = outline("Town Square", ATTRACTION, (-50.0, -50.0, 50.0, 50.0));
    let index = Fixture::new(&[square, circle("Round Park", PARK, (0.0, 0.0), 110)]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Town Square"));
    let index = Fixture::new(&[square, circle("Little Garden", PARK, (0.0, 0.0), 74)]).index();
    assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("Little Garden"));
}

#[test]
fn a_record_without_a_circle_never_names_the_landmark() {
    // A monument of byte 1 (an outline no circle fits) on the point names nothing, by containment
    // or as a landmark point, and lists in `places` as a point; so do values past a byte, which no
    // builder writes. A true point (byte 0) of the same dir 10 m off names it.
    let (lat, lng) = query_point(0.0, 0.0);
    for byte in [u32::from(POI_RADIUS_NONE), 256, 300] {
        let index = Fixture::new(&[circle("Old Fort", MONUMENT, (0.0, 0.0), byte)]).index();
        let found = answer(&index, 0.0, 0.0);
        assert_eq!(found["address"].get("landmark"), None, "byte {byte}: {found}");
        assert_eq!(found["places"][0]["name"], "Old Fort", "byte {byte}: {found}");
        assert!(index.find_pois(lat, lng)[0].is_point, "byte {byte}");
        let index = Fixture::new(&[circle("Old Fort", MONUMENT, (0.0, 0.0), byte), circle("New Fort", MONUMENT, (10.0, 0.0), 0)]).index();
        assert_eq!(landmark(&index, 0.0, 0.0).as_deref(), Some("New Fort"), "byte {byte}");
    }
}

#[test]
fn a_circle_past_the_point_lists_as_far_as_its_edge_and_is_never_a_landmark_point() {
    // A park of 256 m whose centre is 300 m north of the point lists 44 m off, as an outline does
    // by its nearest edge, and names nothing; two such parks of one category both list, as
    // outlines do. A monument of 9.5 m (byte 53) whose centre is 20 m north misses the point and
    // names nothing, though a point there would: it lists as far as its edge.
    let index = Fixture::new(&[circle("North Park", PARK, (300.0, 0.0), 110), circle("East Park", PARK, (0.0, 400.0), 110)]).index();
    let (north, east) = (stored(&index, 0), stored(&index, 1));
    let photo = from_centre(north, 180.0, 300.0);
    let found = serde_json::to_value(index.query(photo.0, photo.1)).unwrap();
    assert_eq!(found["address"].get("landmark"), None, "{found}");
    let east_m = ((poi_circle_distance_m(photo.0, photo.1, east.lat, east.lng) - 256.0) * 10.0).round() / 10.0;
    assert_eq!(found["places"], serde_json::json!([{"name": "North Park", "category": "unknown", "distance_m": 44.0},
                                                   {"name": "East Park", "category": "unknown", "distance_m": east_m}]), "{found}");
    let index = Fixture::new(&[circle("Stone", MONUMENT, (20.0, 0.0), 53)]).index();
    let (lat, lng) = query_point(0.0, 0.0);
    let centre = stored(&index, 0);
    assert!(poi_point_distance_m(lat, lng, centre.lat, centre.lng) < POINT_LANDMARK_M);
    let found = answer(&index, 0.0, 0.0);
    assert_eq!(found["address"].get("landmark"), None, "{found}");
    let edge_m = ((poi_circle_distance_m(lat, lng, centre.lat, centre.lng) - poi_radius_m(53)) * 10.0).round() / 10.0;
    assert_eq!(found["places"][0]["distance_m"], edge_m, "{found}");
}

#[test]
fn a_circle_meets_the_water_round_it_by_its_area() {
    // In Testsee, a lake of 4 km²: a national park's circle of 2,048 m round the point (13.2 km²)
    // gives way to the lake, which takes the line, as a larger outline does; one of 512 m
    // (0.82 km², byte 122) keeps it.
    let lake = |byte: u32| {
        let mut index = Fixture::new(&[circle("Lake Park", NATIONAL_PARK, (1500.0, 1500.0), byte)]).index();
        index.water = Some(lake_near(ORIGIN).layer());
        let found = answer(&index, 1500.0, 1500.0);
        assert_eq!(found["address"]["landmark"], "Lake Park", "{found}");
        found["water"]["landmark"].as_bool().unwrap_or(false)
    };
    assert!(lake(146));
    assert!(!lake(122));
}

#[test]
fn a_radius_file_loads_beside_poi_records_of_its_count_alone() {
    // Two POI points and poi_radius.bin of two values load, each value read as its record's
    // byte (one past a byte as no circle); a file of another count, one without the POI files and
    // one that is no side file are refused, naming it.
    let dataset = TestIndex::new();
    let pois = |dir: &std::path::Path| {
        let record = |north: f64| {
            let p = at(north, 0.0);
            PoiRecord { lat: p.lat, lng: p.lng, vertex_offset: NO_DATA, name_id: 0, category: MONUMENT, tier: MAJOR, flags: 0,
                        importance: 0, parent_street_id: NO_DATA, parent_postcode_id: NO_DATA, parent_poly_id: NO_DATA }
        };
        let records = [record(0.0), record(100.0)];
        let (bytes, vertices) = poi_files::encode(&records.map(|r| (r, None)));
        let cell = |r: &PoiRecord| cell_id_at_level(r.lat.into(), r.lng.into(), DEFAULT_ADMIN_CELL_LEVEL);
        let (cells, entries) = cell_pairs::write_pairs([(cell(&records[0]), 0), (cell(&records[1]), 1)], cell_pairs::POI);
        for (name, bytes) in [("poi_records.bin", bytes), ("poi_vertices.bin", vertices), ("poi_cells.bin", cells), ("poi_entries.bin", entries)] {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
    };
    let radii = |dir: &std::path::Path, values: &[u32]| std::fs::write(dir.join(POI_RADIUS_FILE), side_blocks::encode(values)).unwrap();
    let dir = ScratchDir::new();
    dataset.write(dir.path());
    pois(dir.path());
    radii(dir.path(), &[110, 300]);
    let index = load_dir(dir.path());
    assert_eq!((index.poi_radius_byte(0), index.poi_radius_byte(1), index.poi_radius_byte(2)), (110, POI_RADIUS_NONE, POI_RADIUS_NONE));
    std::fs::remove_file(dir.path().join(POI_RADIUS_FILE)).unwrap();
    assert_eq!(load_dir(dir.path()).poi_radius_byte(1), POI_RADIUS_POINT);

    for values in [&[0][..], &[0, 0, 0], &[]] {
        let said = load_refusal(&dataset, |dir| {
            pois(dir);
            radii(dir, values);
        }).unwrap_or_default();
        let want = format!(": poi_radius.bin holds {} values for the 2 records of poi_records.bin", values.len());
        assert!(said.ends_with(&want), "{said}");
    }
    let said = load_refusal(&dataset, |dir| radii(dir, &[0, 0])).unwrap_or_default();
    assert!(said.ends_with(": poi_radius.bin without poi_records.bin"), "{said}");
    let said = load_refusal(&dataset, |dir| {
        pois(dir);
        std::fs::write(dir.join(POI_RADIUS_FILE), [0u8; 8]).unwrap();
    }).unwrap_or_default();
    assert!(said.ends_with(": poi_radius.bin has no SDB1 footer"), "{said}");
}
