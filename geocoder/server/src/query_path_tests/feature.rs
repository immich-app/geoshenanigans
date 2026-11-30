//! The object a reverse answer is (Nominatim's result row, reverse.py lookup): the house, street
//! or numbered line that won the point, none where an area answers or nothing is near.

use super::*;

fn feature_at(index: &Index, north_m: f64, east_m: f64) -> Option<ReverseFeature> {
    let (lat, lng) = query_point(north_m, east_m);
    index.query(lat, lng).feature
}

#[test]
fn the_nearest_house_is_the_answer() {
    let index = TestIndex::new().street("Main Street", &parallel(40.0, 200.0)).address("5", 5.0, 0.0).load();
    assert_eq!(feature_at(&index, 0.0, 0.0), Some(ReverseFeature::House(0)));
}

#[test]
fn a_street_that_won_answers_through_its_house_within_reach_else_itself() {
    // reverse.py _find_housenumber_for_street: the house on the street that won within 0.001°.
    let with_house = TestIndex::new().street("Main Street", &parallel(0.0, 200.0)).address("3", 30.0, 0.0).load();
    assert_eq!(feature_at(&with_house, 2.0, 0.0), Some(ReverseFeature::House(0)));
    let alone = TestIndex::new()
        .street("Elm Street", &parallel(60.0, 200.0))
        .street("Main Street", &parallel(0.0, 200.0))
        .load();
    assert_eq!(feature_at(&alone, 2.0, 0.0), Some(ReverseFeature::Street(1)));
}

#[test]
fn a_numbered_line_answers_with_its_number_on_its_street() {
    let osm = TestIndex::in_country(b"US")
        .street("Main Street", &parallel(0.0, 200.0))
        .interpolation("Main Street", (37, 37, OSM_INTERPOLATION_FLAG | 1), &parallel(14.0, 100.0))
        .load();
    assert_eq!(
        feature_at(&osm, 1.0, 0.0),
        Some(ReverseFeature::Interpolation { line: 0, way: Some(0), number: 37 })
    );
    let tiger = TestIndex::in_country(b"US")
        .street("Main Street", &parallel(0.0, 200.0))
        .interpolation("Main St", (2, 100, 1), &parallel(1.0, 100.0))
        .load();
    let number = address_at(&tiger, 1.0, 0.0)["house_number"].as_str().unwrap().parse().unwrap();
    assert_eq!(feature_at(&tiger, 1.0, 0.0), Some(ReverseFeature::Tiger { line: 0, way: 0, number }));
}

#[test]
fn nothing_near_answers_with_no_object() {
    let index = TestIndex::new().street("Main Street", &parallel(0.0, 200.0)).load();
    assert_eq!(feature_at(&index, 5_000.0, 0.0), None);
}
