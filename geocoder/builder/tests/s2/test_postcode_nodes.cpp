#include "pbf_fixture.h"

TEST(postcode_centroids_include_nodes_without_a_house_number) {
    Fixture f;
    f.country(49, 13, 51, 17, "Česko", "CZ");
    f.node(49.9, 16.4, {{"amenity", "post_office"}, {"name", "Pošta"}, {"addr:postcode", "56001"}});
    f.node(49.6, 13.9, {{"amenity", "post_office"}, {"postal_code", "26271"}});
    f.node(50.4, 13.4, {{"postcode", "43005"}});
    auto rows = answers_of(f, "postcode-nodes", {{49.9, 16.4}, {49.6, 13.9}, {50.4, 13.4}});
    REQUIRE(rows.size() == 3);
    CHECK(names(rows[0], "postcode", "560 01"));
    CHECK(names(rows[1], "postcode", "262 71"));
    CHECK(names(rows[2], "postcode", "430 05"));
}
