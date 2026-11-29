#include "everything_tags.h"
#include "test_framework.h"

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

TEST(everything_features_use_the_main_tags_rank_and_names) {
    using namespace everything;
    using G = Geometry;
    for (Text value : {"plot", "subdistrict"})
        CHECK(classify({{"place", value}, {"name", "Centre"}}, G::Point).empty());
    for (Text value : {"1", "13"}) {
        auto rows = classify({{"boundary", "administrative"}, {"admin_level", value}, {"name", "Area"}}, G::Area, true);
        REQUIRE(rows.size() == 1);
        CHECK_EQ(rows[0].rank, 25);
    }
    CHECK(classify({{"boundary", "administrative"}, {"admin_level", "8"}, {"name", "Town"}}, G::Area, true).empty());
    auto islands = classify({{"place", "archipelago"}, {"capital", "yes"}}, G::Point);
    REQUIRE(islands.size() == 1);
    CHECK_EQ(islands[0].rank, 15);
    for (auto geometry : {G::Line, G::Area}) {
        auto river =
            classify({{"waterway", "river"}, {"name:de", "Fluss"}, {"addr:housename", "Villa"}}, geometry, true);
        REQUIRE(river.size() == 1);
        CHECK_EQ(river[0].rank, geometry == G::Line ? 18 : 19);
        CHECK(river[0].name == "Fluss");
    }
    CHECK(classify({{"waterway", "lock_gate"}, {"name", "Lock"}}, G::Line, true).empty());
    CHECK(classify({{"amenity", "pub"}, {"capital", "yes"}}, G::Point).empty());
}

TEST(postal_boundaries_leave_main_tag_selection_to_other_tags) {
    using namespace everything;
    Tags tags{{"name", "Orchard"}, {"boundary", "postal_code"}};
    CHECK(classify(tags, Geometry::Area, true).empty());
    tags.emplace_back("leisure", "park");
    auto rows = classify(tags, Geometry::Area, true);
    REQUIRE(rows.size() == 1);
    CHECK(rows.front().key == "leisure");
}

TEST(polygon_simplification_uses_address_rank_independently_of_search_rank) {
    using namespace everything;
    CHECK(zero_address_rank({"place", "island", "Island"}, {}));
    CHECK(zero_address_rank({"boundary", "protected_area", "Park"}, {}));
    CHECK(!zero_address_rank({"building", "commercial", "Offices"}, {{"capital", "yes"}}));
    CHECK(!zero_address_rank({"boundary", "administrative", "City"}, {{"admin_level", "8"}}));
    CHECK(!zero_address_rank({"landuse", "residential", "Estate"}, {}));
    CHECK(!zero_address_rank({"highway", "residential", "Street"}, {}));
}

TEST(poi_categories_follow_each_eligible_main_tag) {
    using namespace everything;
    const Tags clinic{{"amenity", "doctors"}, {"healthcare", "doctor"}, {"name", "Clinic"}, {"building", "yes"}};
    CHECK(tag_bundles::poi_class([&](auto visit) { for (auto [k, v] : clinic) visit(k, v); }, "amenity") ==
          "amenity=doctors\x1f" "amenity=doctors\x1e" "healthcare=doctor");
}

TEST(poi_search_categories_sanitise_types_and_keep_separate_rows_separate) {
    using namespace everything;
    const Tags tags{{"name", "Garden"}, {"shop", "second-hand"}, {"amenity", "not a type"},
                    {"building", "house"}, {"bridge", "yes"}, {"bridge:name", "Bridge"}};
    const auto categories = tag_bundles::poi_categories(tags, "shop", true, false, false);
    CHECK(categories == std::string("shop=second-hand") + TAG_KEY_SEP + "amenity=yes" + TAG_PAIR_SEP + "shop=second_hand");
    CHECK(tag_bundles::poi_categories(tags, "bridge", true, false, true) == "bridge=yes");
    const Tags house{{"name", "Named House"}, {"building", "house"}};
    CHECK(tag_bundles::poi_categories(house, "building", true, false, false) ==
          std::string("building=house") + TAG_KEY_SEP);
}
