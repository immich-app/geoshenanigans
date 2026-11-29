#include "pbf_fixture.h"
#include "place_files.h"

TEST(state_and_province_labels_carry_the_boundary_and_the_node_position) {
    Fixture f;
    f.country(50, 4, 54, 8, "Nederland", "NL");
    for (auto [type, lat] : std::vector<std::pair<std::string, double>>{{"province", 51.}, {"state", 52.}}) {
        const auto node = f.node(lat, 5.2, {{"place", type}, {"name", "Label"}});
        f.boundary(lat - 0.2, 5, lat + 0.5, 6, 4, "Boundary", {}, {{OsmType::Node, node, "label"}});
    }
    ScratchDir root("region-labels");
    auto out = root.path() + "/out", pbf = root.path() + "/labels.pbf";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf}, out + ".log"));
    const auto bytes = read_file(out + "/planet/place_hidden.bin");
    REQUIRE(bytes.size() == 2 * place_files::HIDDEN_ROW_BYTES);
    for (size_t at = 0; at < bytes.size(); at += place_files::HIDDEN_ROW_BYTES) {
        const auto node = place_files::hidden_place(reinterpret_cast<const uint8_t*>(bytes.data() + at)).node;
        CHECK(node.parent_poly_id != NO_DATA);
        CHECK(node.lng == 5.2f);
        CHECK(node.lat == 51.f || node.lat == 52.f);
    }
}
