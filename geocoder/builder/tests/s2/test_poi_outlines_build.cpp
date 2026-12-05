// The POI tiers' two forms of each outline: the exact quality's dir
// (poi/<tier>/exact) with every outline as OSM has it, the tier dir with the
// simplified quality's (poi_outlines.h), the records alike otherwise; and the
// server's answers from each.
#include <algorithm>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <map>

#include "pbf_fixture.h"
#include "poi_files.h"
#include "poi_outlines.h"

namespace {

using Ring = std::vector<std::pair<double, double>>;

// Each record of a POI dir: its logical bytes and its polygon's (empty for a
// point), by the record's name offset.
struct PoiDir {
    std::map<uint32_t, std::pair<std::vector<uint8_t>, std::vector<uint8_t>>> records;
    size_t rows = 0;
};

PoiDir read_poi_dir(const std::string& dir) {
    const auto rows = read_file(dir + "/poi_records.bin"), verts = read_file(dir + "/poi_vertices.bin");
    PoiDir out;
    uint32_t last = 0;
    poi_files::decode(
        reinterpret_cast<const uint8_t*>(rows.data()), rows.size(), reinterpret_cast<const uint8_t*>(verts.data()),
        verts.size(),
        [&](const uint8_t* rec) {
            last = poi_files::rd32(rec + poi_files::OFF_NAME);
            out.records[last].first.assign(rec, rec + poi_files::LOGICAL_STRIDE);
            out.rows++;
        },
        [&](const uint8_t* p, size_t n) { out.records[last].second.assign(p, p + n); });
    return out;
}

// A polygon's logical bytes as the files hold the ring (lat, lng degrees).
std::vector<uint8_t> packed(const Ring& ring) {
    std::vector<NodeCoord> v;
    for (const auto& [lat, lng] : ring) v.push_back({static_cast<float>(lat), static_cast<float>(lng)});
    std::vector<uint8_t> out(plan_polygon(v.data(), v.size()).bytes);
    pack_polygon_at(out.data(), v.data(), v.size());
    return out;
}

// A client's flat dataset at `at`: the files of each of `dirs` of the
// build's planet dir, a later dir's taking the place of an earlier one's.
std::string dataset(const std::string& planet, const std::vector<std::string>& dirs, const std::string& at) {
    namespace fs = std::filesystem;
    fs::create_directories(at);
    for (const std::string& dir : dirs)
        for (const auto& e : fs::directory_iterator(planet + "/" + dir))
            if (e.is_regular_file())
                fs::copy_file(e.path(), at + "/" + e.path().filename().string(), fs::copy_options::overwrite_existing);
    return at;
}

}  // namespace

TEST(poi_tiers_store_exact_outlines_for_exact_boundaries_and_simplified_ones_without_crossings) {
    Fixture f;
    f.country(51, 3, 53, 6, "Netherlands", "NL");
    // A park relation's ring that plain Douglas-Peucker would cross (the ring
    // of test_poi_outlines.cpp, which starts at its least vertex as the
    // builder starts a relation's rings): the simplified form gives vertex 1
    // back.
    // A closed way through the e7 points, tagged `tags`, and its ring in
    // degrees, as OSM holds it.
    auto closed_way = [&](const std::vector<std::pair<int32_t, int32_t>>& e7, Tags tags, Ring& ring) {
        TestObject way;
        way.type = OsmType::Way;
        way.id = f.next_way++;
        for (const auto& [lat, lng] : e7) {
            way.refs.push_back(f.node_e7(lat, lng));
            ring.emplace_back(lat / 1e7, lng / 1e7);
        }
        way.refs.push_back(way.refs.front());
        ring.push_back(ring.front());
        way.tags = std::move(tags);
        f.ways.push_back(way);
        return way.id;
    };
    Ring park;
    const int64_t park_way = closed_way({{519990597, 42997013}, {520007743, 43001345}, {520009680, 42999602},
                                         {520001230, 42999488}, {520004742, 42993464}, {519993199, 42997148}},
                                        {}, park);
    f.relation({{"type", "multipolygon"}, {"leisure", "park"}, {"name", "Crossing Park"}}, {park_way});
    // A museum's closed way of 600 vertices round a circle 1 km across, and a
    // small one's of four.
    std::vector<std::pair<int32_t, int32_t>> circle;
    for (int k = 0; k < 600; k++) {
        const double a = 2 * M_PI * k / 600;
        circle.emplace_back(static_cast<int32_t>(std::lround((52.05 + 0.0045 * std::sin(a)) * 1e7)),
                            static_cast<int32_t>(std::lround((4.35 + 0.0073 * std::cos(a)) * 1e7)));
    }
    Ring round, small;
    closed_way(circle, {{"tourism", "museum"}, {"name", "Round Museum"}}, round);
    closed_way({{521000000, 44000000}, {521000000, 44010000}, {521010000, 44010000}, {521010000, 44000000}},
               {{"tourism", "museum"}, {"name", "Small Museum"}}, small);

    const ScratchDir root("poi-outlines");
    const auto pbf = root.path() + "/fixture.pbf", log = root.path() + "/build.log", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    if (!gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"}, log))
        print_failure("build-index", log);
    REQUIRE(std::filesystem::exists(out + "/planet/poi/all/exact/poi_records.bin"));
    const std::string planet = out + "/planet";

    // Every tier has its exact dir, with the four files and nothing else.
    for (const char* tier : {"major", "notable", "all"}) {
        std::vector<std::string> files;
        for (const auto& e : std::filesystem::directory_iterator(planet + "/poi/" + tier + "/exact"))
            files.push_back(e.path().filename().string());
        std::sort(files.begin(), files.end());
        CHECK((files == std::vector<std::string>{"poi_cells.bin", "poi_entries.bin", "poi_records.bin", "poi_vertices.bin"}));
    }

    const PoiDir simplified = read_poi_dir(planet + "/poi/all"), exact = read_poi_dir(planet + "/poi/all/exact");
    REQUIRE(simplified.rows == 3);
    REQUIRE(exact.rows == 3);
    // The same records but for their polygons' place and vertex count.
    for (const auto& [name, rec] : simplified.records) {
        REQUIRE(exact.records.count(name));
        auto a = rec.first, b = exact.records.at(name).first;
        for (auto* r : {&a, &b}) std::memset(r->data() + poi_files::OFF_VERTEX_OFFSET, 0, 8);
        CHECK(a == b);
    }
    auto by_count = [](const PoiDir& d, uint32_t count) -> const std::vector<uint8_t>* {
        for (const auto& [name, rec] : d.records)
            if (poi_files::rd32(rec.first.data() + poi_files::OFF_VERTEX_COUNT) == count) return &rec.second;
        return nullptr;
    };
    // The park: every vertex in the exact dir; in the tier dir, all but
    // vertex 5, its ring simple as stored.
    const Ring park_simplified = poi_outlines::simplified_outline(park, true);
    REQUIRE(park_simplified.size() == 6);
    REQUIRE(by_count(exact, 7) && by_count(simplified, 6));
    CHECK(*by_count(exact, 7) == packed(park));
    CHECK(*by_count(simplified, 6) == packed(park_simplified));
    const std::vector<NodeCoord> stored = unpack_polygon(by_count(simplified, 6)->data(), 6);
    for (bool conflict : poi_outlines::conflicting_edges(stored)) CHECK(!conflict);
    // The round museum: its 601 vertices, and Douglas-Peucker's few.
    const Ring round_simplified = poi_outlines::simplified_outline(round, false);
    REQUIRE(round_simplified.size() > 4);
    REQUIRE(round_simplified.size() < 30);
    REQUIRE(by_count(exact, 601) && by_count(simplified, uint32_t(round_simplified.size())));
    CHECK(*by_count(exact, 601) == packed(round));
    CHECK(*by_count(simplified, uint32_t(round_simplified.size())) == packed(round_simplified));
    // The small museum alike in both.
    REQUIRE(by_count(exact, 5) && by_count(simplified, 5));
    CHECK(*by_count(exact, 5) == *by_count(simplified, 5));

    // Inside the park (and outside Douglas-Peucker's crossed ring, whose
    // lobes the even-odd test drops); and in the notch vertex 5 makes, which
    // only the simplified outline takes in; each over 2.5 m from every edge.
    // The exact quality's dataset takes the tier dir's files with the exact
    // dir's four in their place.
    const std::vector<std::pair<double, double>> points = {{52.0007637, 4.3000444}, {51.9993237, 4.2996744}};
    const auto simplified_answers = server_answers(
        dataset(planet, {"admin", "quality/simplified", "poi/all"}, root.path() + "/simplified"), points,
        root.path() + "/answers-simplified", log);
    const auto exact_answers = server_answers(
        dataset(planet, {"admin", "quality/exact", "poi/all", "poi/all/exact"}, root.path() + "/exact"), points,
        root.path() + "/answers-exact", log);
    REQUIRE(simplified_answers.size() == points.size());
    REQUIRE(exact_answers.size() == points.size());
    CHECK(names(simplified_answers[0], "landmark", "Crossing Park"));
    CHECK(names(exact_answers[0], "landmark", "Crossing Park"));
    CHECK(names(simplified_answers[1], "landmark", "Crossing Park"));
    CHECK(!names(exact_answers[1], "landmark", "Crossing Park"));
}
