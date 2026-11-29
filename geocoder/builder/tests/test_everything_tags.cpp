#include "test_framework.h"
#include "everything_tags.h"

TEST(everything_imports_each_poi_class_by_value_name_and_geometry) {
    using namespace everything;
    using G = Geometry;
    auto has = [](Tags tags, G geom, const char *key) {
        const auto rows = classify(tags, geom);
        return std::any_of(rows.begin(), rows.end(), [&](const Feature &f) { return f.key == key; });
    };
    for (const char *key : {"aeroway", "aerialway", "amenity", "club", "craft", "office", "shop", "leisure", "military",
                            "tourism", "emergency"}) {
        CHECK(has({{key, "test"}}, G::Point, key));
        CHECK(!has({{key, "no"}}, G::Point, key));
    }
    for (const auto &kv : Tags{{"amenity", "parking_space"},
                               {"amenity", "waste_disposal"},
                               {"emergency", "fire_hydrant"},
                               {"highway", "turning_circle"},
                               {"railway", "rail"},
                               {"aerialway", "pylon"}})
        CHECK(!has({kv, {"name", "Test"}}, G::Point, kv.first.data()));
    for (const auto &kv : Tags{{"healthcare", "clinic"},
                               {"historic", "memorial"},
                               {"junction", "roundabout"},
                               {"railway", "station"},
                               {"man_made", "adit"},
                               {"tourism", "attraction"},
                               {"leisure", "garden"},
                               {"highway", "traffic_signals"},
                               {"natural", "peak"},
                               {"waterway", "stream"}}) {
        CHECK(has({kv, {"name:fr", "Nom"}}, G::Point, kv.first.data()));
        CHECK(!has({kv, {"ref", "R"}}, G::Point, kv.first.data()));
    }
    CHECK(has({{"amenity", "parking"}, {"building", "yes"}, {"name", "P"}}, G::Area, "amenity"));
    CHECK(has({{"building", "commercial"}, {"addr:housename", "FUTO"}}, G::Area, "building"));
    CHECK(!has({{"building", "commercial"}, {"addr:housenumber", "1044"}}, G::Area, "building"));
    CHECK(has({{"tourism", "information"}, {"information", "board"}}, G::Point, "information"));
    CHECK(!has({{"tourism", "information"}, {"information", "route_marker"}}, G::Point, "tourism"));
    CHECK(has({{"highway", "residential"}, {"bridge", "yes"}, {"bridge:name", "Arch"}}, G::Line, "bridge"));
    CHECK(has({{"waterway", "river"}, {"lock", "yes"}, {"lock_name", "Gate"}}, G::Point, "lock"));
    CHECK(has({{"man_made", "tower"}}, G::Point, "man_made"));
    CHECK(has({{"landuse", "cemetery"}}, G::Area, "landuse"));
    CHECK(has({{"mountain_pass", "yes"}}, G::Point, "mountain_pass"));
    CHECK(has({{"natural", "water"}, {"water", "lake"}, {"name", "Blue"}}, G::Area, "water"));
    CHECK(!has({{"natural", "water"}, {"water", "stream"}, {"name", "Blue"}}, G::Area, "natural"));
    CHECK(!has({{"landuse", "residential"}, {"name", "Estate"}}, G::Area, "landuse"));
    CHECK(!has({{"place", "city"}, {"name", "City"}}, G::Point, "place"));
    CHECK(has({{"place", "island"}, {"name", "Island"}}, G::Area, "place"));
    CHECK(!has({{"highway", "residential"}}, G::Line, "highway"));
    CHECK(has({{"highway", "bus_stop"}}, G::Point, "highway"));
}
