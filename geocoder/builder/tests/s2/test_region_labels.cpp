#include "pbf_fixture.h"
#include "place_files.h"

TEST(state_and_province_labels_carry_the_boundary_and_the_node_position) {
    Fixture f;
    f.country(50, 4, 54, 8, "Nederland", "NL");
    for (auto [type, lat] : std::vector<std::pair<std::string, double>>{{"province", 51.}, {"state", 52.}, {"county", 53.}}) {
        const auto node = f.node(lat, 5.2, {{"place", type}, {"name", "Label"}});
        f.boundary(lat - 0.2, 5, lat + 0.5, 6, 4, "Boundary", {}, {{OsmType::Node, node, "label"}});
    }
    ScratchDir root("region-labels");
    auto out = root.path() + "/out", pbf = root.path() + "/labels.pbf";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf}, out + ".log"));
    const auto bytes = read_file(out + "/planet/place_hidden.bin");
    const auto hidden = place_files::decode_hidden(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
    REQUIRE(hidden.size() == 3);
    for (const place_files::LogicalPlace& p : hidden) {
        const PlaceNode& node = p.node;
        CHECK(node.parent_poly_id != NO_DATA);
        // Label is not its boundary's name: each names itself.
        CHECK(node.name_id != NO_DATA);
        CHECK(node.lng == 5.2f);
        CHECK(node.lat == 51.f || node.lat == 52.f || node.lat == 53.f);
    }
}

TEST(a_county_label_stays_hidden_when_its_boundary_is_outside_the_continent) {
    Fixture f;
    f.country(50, 4, 54, 8, "Nederland", "NL");
    const auto node = f.node(51.2, 5.2, {{"place", "county"}, {"name", "Orphan County"}});
    f.boundary(30, -98, 31, -97, 6, "Overseas County", {}, {{OsmType::Node, node, "label"}});
    ScratchDir root("orphan-county-label");
    auto out = root.path() + "/out", pbf = root.path() + "/labels.pbf";
    write_test_pbf(pbf, f.objects(), 1000);
    const bool built = gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--continents"}, out + ".log");
    if (!built) print_failure("build-index", out + ".log");
    REQUIRE(built);
    const auto rows = read_file(out + "/europe/place_hidden.bin");
    const auto hidden = place_files::decode_hidden(reinterpret_cast<const uint8_t*>(rows.data()), rows.size());
    REQUIRE(hidden.size() == 1);
    const PlaceNode label = hidden[0].node;
    CHECK(label.lat == 51.2f);
    CHECK(label.parent_poly_id == NO_DATA);
    CHECK(label._pad1 & PLACE_FLAG_HIDDEN);
}
