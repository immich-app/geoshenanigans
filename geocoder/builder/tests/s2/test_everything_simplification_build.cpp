#include "pbf_fixture.h"
#include "poi_files.h"
#include "types.h"

TEST(everything_simplifies_rank_zero_but_keeps_the_same_objects_separate_rank_thirty_rows) {
    Fixture f;
    const int32_t sides = POI_SIMPLIFY_BYTES / (4 * 2 * sizeof(double)) + 1;
    const Tags tags{{"leisure", "park"}, {"name", "Park"}, {"bridge", "yes"}, {"bridge:name", "Bridge"}};
    auto outline = [&](int32_t lat, Tags way_tags) {
        TestObject way;
        way.type = OsmType::Way;
        way.id = f.next_way++;
        constexpr int32_t west = 80000000;
        for (int32_t i = 0; i < sides; ++i) way.refs.push_back(f.node_e7(lat, west + i));
        for (int32_t i = 0; i < sides; ++i) way.refs.push_back(f.node_e7(lat + i, west + sides));
        for (int32_t i = 0; i < sides; ++i) way.refs.push_back(f.node_e7(lat + sides, west + sides - i));
        for (int32_t i = 0; i < sides; ++i) way.refs.push_back(f.node_e7(lat + sides - i, west));
        way.refs.push_back(way.refs.front());
        way.tags = std::move(way_tags);
        const auto id = way.id;
        f.ways.push_back(std::move(way));
        return id;
    };
    outline(470000000, tags);
    auto relation = tags;
    relation.emplace_back("type", "multipolygon");
    f.relation(relation, {outline(471000000, {})});
    ScratchDir scratch("everything-simplification");
    const auto pbf = scratch.path() + "/fixture.pbf", out = scratch.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    const bool built = gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality",
                                    "--poi-everything"}, out + ".log");
    REQUIRE(built);
    const auto dir = out + "/planet/poi/everything/";
    const auto records = read_file(dir + "poi_records.bin"), vertices = read_file(dir + "poi_vertices.bin");
    size_t small = 0, large = 0;
    poi_files::decode(reinterpret_cast<const uint8_t*>(records.data()), records.size(),
                      reinterpret_cast<const uint8_t*>(vertices.data()), vertices.size(), [&](const uint8_t* row) {
        const auto count = poi_files::rd32(row + poi_files::OFF_VERTEX_COUNT);
        if (row[poi_files::OFF_COMBO + 2] & POI_FLAG_BELOW_RANK30) {
            CHECK(count == 5);
            ++small;
        } else {
            CHECK(count == 4 * sides + 1);
            ++large;
        }
    }, [](const uint8_t*, size_t) {});
    CHECK(small == 2);
    CHECK(large == 2);
}
