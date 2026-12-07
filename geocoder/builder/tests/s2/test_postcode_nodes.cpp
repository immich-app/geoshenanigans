#include "pbf_fixture.h"
#include "pool_strings.h"
#include <map>
#include <cmath>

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

#include "postcode_files.h"
#include "string_files.h"

TEST(postcode_centroids_merge_osm_observations_before_external_fallback) {
    Fixture f;
    f.country(49, 13, 51, 17, "Česko", "CZ");
    f.square(49.50, 14.50, 49.52, 14.54, {{"building", "yes"}, {"postal_code", "56002"}});
    f.area(50.40, 15.30, 50.46, 15.38, {{"type", "multipolygon"}, {"building", "yes"}, {"postcode", "56003"}});
    f.node(49.6, 15, {{"addr:postcode", "56004"}});
    f.node(49.6, 15, {{"addr:postcode", "56004"}});
    f.node(49.8, 15, {{"addr:housenumber", "5"}, {"postal_code", "56004"}});
    f.node(50.0, 16, {{"addr:postcode", "56005"}});
    f.node(50.2, 16, {{"addr:housenumber", "7"}, {"postal_code", "56006"}});
    f.line({{49.8, 14.0}, {49.82, 14.0}}, {{"highway", "residential"}, {"name", "Street"}, {"postcode", "56008"}});
    const auto upper = f.line({{50.2, 16.2}, {50.22, 16.2}});
    const auto lower = f.line({{50.24, 16.2}, {50.22, 16.2}});
    f.relation({{"type", "waterway"}, {"waterway", "river"}, {"name", "River"}, {"addr:postcode", "56009"}}, {},
               {{OsmType::Way, upper, "main_stream"}, {OsmType::Way, lower, "main_stream"}});
    ScratchDir root("postcode-observations");
    const auto pbf = root.path() + "/fixture.pbf", out = root.path() + "/out", csv = root.path() + "/external.csv";
    write_test_pbf(pbf, f.objects(), 1000);
    std::ofstream(csv) << "postcode,lat,lon,country_code\n56005,50.9,16.9,CZ\n56007,50.8,16.8,CZ\n";
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--external-postcodes", csv}, out + ".log"));
    const auto dir = out + "/planet/";
    std::string pool;
    for (const auto* tier : {"core", "street", "addr", "postcode"}) {
        const auto bytes = read_file(dir + "strings_" + tier + ".bin");
        string_files::decode(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
                             [&](const char* s, size_t n) { pool.append(s, n); });
    }
    const auto records = read_file(dir + postcode_files::CENTROIDS_FILE);
    const auto cells = read_file(dir + postcode_files::CELLS_FILE);
    std::map<std::string, std::pair<double, double>> centres;
    const std::vector<std::string> strings = gctest::pool_strings(pool);
    postcode_files::decode(reinterpret_cast<const uint8_t*>(records.data()), records.size(),
                           reinterpret_cast<const uint8_t*>(cells.data()), cells.size(),
                           [&](const auto& r) { centres.emplace(gctest::string_at(strings, r.postcode_id), std::pair{r.lat, r.lng}); });
    for (const auto& [code, lat, lng] : std::vector<std::tuple<std::string, double, double>>{
             {"560 02", 49.51, 14.52}, {"560 03", 50.43, 15.34}, {"560 04", 49.70, 15.0},
             {"560 05", 50.0, 16.0}, {"560 06", 50.2, 16.0}, {"560 07", 50.8, 16.8}, {"560 08", 49.81, 14.0}, {"560 09", 50.22, 16.2}}) {
        CHECK(centres.count(code) == 1);
        if (auto it = centres.find(code); it != centres.end()) {
            CHECK(std::abs(it->second.first - lat) < 1e-5);
            CHECK(std::abs(it->second.second - lng) < 1e-5);
        }
    }
}
