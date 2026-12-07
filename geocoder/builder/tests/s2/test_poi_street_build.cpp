#include "pbf_fixture.h"
#include "pool_strings.h"
#include "poi_files.h"
#include "string_files.h"
#include <cmath>
#include <map>

TEST(poi_street_filing_keeps_curated_reverse_roads) {
    Fixture f;
    f.country(30, -98, 31, -97, "United States", "US");
    f.line({{30.24, -97.75}, {30.35, -97.75}}, {{"highway", "residential"}, {"name", "Woodland Trail"}});
    f.line({{30.24, -97.72}, {30.35, -97.72}}, {{"highway", "primary"}, {"name", "Avenida"},
           {"name:en", "East Riverside Drive"}, {"alt_name", "Old River Road"}});
    auto museum = [&](double lat, Tags tags) {
        tags.emplace_back("tourism", "museum");
        tags.emplace_back("name", std::to_string(lat));
        return f.node(lat, -97.74995, std::move(tags));
    };
    museum(30.25, {{"addr:street", "East Riverside Drive"}});
    museum(30.26, {{"addr:street", "avenida"}});
    museum(30.27, {{"addr:street", "Old River Road"}});
    museum(30.28, {{"addr:street", "Unknown"}});
    museum(30.29, {{"addr:place", "Unknown"}});
    museum(30.30, {{"addr:street", "Unknown"}, {"addr:place", "Riverside"}});
    f.node(30.31, -97.74, {{"place", "village"}, {"name", "Riverside"}});
    auto member = museum(30.32, {});
    f.line({{30.32, -97.75}, {30.33, -97.745}}, {{"highway", "residential"}});
    f.ways.back().refs.insert(f.ways.back().refs.begin(), member);
    auto named = museum(30.33, {});
    f.line({{30.33, -97.75}, {30.34, -97.745}}, {{"highway", "residential"}, {"name", "Member Way"}});
    f.ways.back().refs.insert(f.ways.back().refs.begin(), named);
    museum(30.90, {{"addr:street", "Avenida"}});
    f.boundary(30.23, -97.85, 30.36, -97.74, 8, "Riverside District");
    museum(30.34, {{"addr:street", "Unknown"}, {"addr:place", "Riverside District"}});
    f.square(30.35, -97.80, 30.45, -97.70, {{"tourism", "museum"}, {"name", "Large Museum"}});
    f.country(30, -97, 31, -96, "Canada", "CA");
    f.line({{30.39, -96.999}, {30.48, -96.999}}, {{"highway", "primary"}, {"name", "Border Road"}});
    f.line({{30.39, -97.02}, {30.48, -97.02}}, {{"highway", "primary"}, {"name", "Local Road"}});
    f.node(30.47, -97.001, {{"tourism", "museum"}, {"name", "Border Museum"}, {"addr:street", "Border Road"}});
    f.line({{30.70, -97.5078125}, {30.78, -97.5078125}}, {{"highway", "residential"}, {"name", "First Tie Road"}});
    f.line({{30.70, -97.4921875}, {30.78, -97.4921875}}, {{"highway", "residential"}, {"name", "Second Tie Road"}});
    for (int i = 0; i < 20; ++i) {
        const double offset = i * 0.0005;
        f.line({{30.71, -97.55 + offset}, {30.74, -97.54 + offset}}, {{"highway", "residential"}, {"name", "Distant Road"}});
    }
    f.node(30.75, -97.5, {{"tourism", "museum"}, {"name", "Between Roads"}});
    f.line({{30.71, -97.89}, {30.85, -97.21}, {30.95, -97.15}},
           {{"highway", "residential"}, {"name", "Wide Road"}});
    f.node(30.94, -97.16, {{"tourism", "museum"}, {"name", "Wide Road Museum"}});
    ScratchDir scratch("poi-street-filing");
    const auto pbf = scratch.path() + "/fixture.pbf", out = scratch.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality", "--poi-everything"}, out + ".log"));
    std::string pool;
    for (const auto tier : {"core", "street"}) {
        const auto bytes = read_file(out + "/planet/full/strings_" + tier + ".bin");
        string_files::decode(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
                             [&](const char* p, size_t n) { pool.append(p, n); });
    }
    const std::vector<std::string> strings = gctest::pool_strings(pool);
    for (const auto tier : {"all", "everything"}) {
        const auto dir = out + "/planet/poi/" + tier;
        const auto rows = read_file(dir + "/poi_records.bin"), verts = read_file(dir + "/poi_vertices.bin");
        std::map<int, std::string> parents;
        poi_files::decode(reinterpret_cast<const uint8_t*>(rows.data()), rows.size(),
                          reinterpret_cast<const uint8_t*>(verts.data()), verts.size(), [&](const uint8_t* row) {
            float lat;
            std::memcpy(&lat, row + poi_files::OFF_LAT, sizeof(lat));
            uint32_t street = poi_files::rd32(row + poi_files::OFF_STREET);
            parents[poi_files::rd32(row + poi_files::OFF_VERTEX_COUNT) ? 4000 : std::lround(lat * 100)] = gctest::string_at(strings, street);
        }, [](const uint8_t*, size_t) {});
        for (int i : {3025, 3026, 3027, 3028, 3029, 3030, 3032, 3033, 3034, 3047, 3075, 3090, 3094, 4000}) REQUIRE(parents.count(i));
        if (std::string_view(tier) == "all") {
            for (int i : {3025, 3026, 3027, 3029, 3030, 3032, 3034}) CHECK(parents.at(i) == "Woodland Trail");
            continue;
        }
        for (int i : {3025, 3026, 3027}) CHECK(parents.at(i) == "East Riverside Drive");
        CHECK(parents.at(3028) == "Woodland Trail");
        for (int i : {3029, 3030, 3032, 3034, 4000, 3090}) CHECK(parents.at(i).empty());
        CHECK(parents.at(3075) == "First Tie Road");
        CHECK(parents.at(3094) == "Wide Road");
        CHECK(parents.at(3047) == "Local Road");
        CHECK(parents.at(3033) == "Member Way");
    }
}
