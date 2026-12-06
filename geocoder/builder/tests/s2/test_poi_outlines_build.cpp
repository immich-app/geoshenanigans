// The POI tiers' two forms of each outline: the exact quality's dir
// (poi/<tier>/exact) with every outline as OSM has it, each vertex kept as it
// is, the tier dir with the simplified quality's (poi_outlines.h), the records
// alike otherwise and the tier's other files alike; and the server's answers
// from each.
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

std::vector<NodeCoord> f32(const Ring& ring) {
    std::vector<NodeCoord> v;
    for (const auto& [lat, lng] : ring) v.push_back({static_cast<float>(lat), static_cast<float>(lng)});
    return v;
}

// A polygon's logical bytes as the simplified quality's files hold the ring
// (lat, lng degrees), and as the exact quality's do.
std::vector<uint8_t> packed(const Ring& ring) {
    const std::vector<NodeCoord> v = f32(ring);
    std::vector<uint8_t> out(plan_polygon(v.data(), v.size()).bytes);
    pack_polygon_at(out.data(), v.data(), v.size());
    return out;
}
std::vector<uint8_t> packed_exact(const Ring& ring) {
    const std::vector<NodeCoord> v = f32(ring);
    const PolygonPacking p = plan_polygon_exact(v.data(), v.size());
    std::vector<uint8_t> out(p.bytes);
    pack_polygon(out.data(), p, v.data(), v.size());
    return out;
}

// Whether a reader decodes the logical bytes of a polygon of `ring`'s vertex
// count to the ring's f32 vertices, each exactly.
bool decodes_to(const std::vector<uint8_t>& block, const Ring& ring) {
    const std::vector<NodeCoord> got = unpack_polygon(block.data(), ring.size()), want = f32(ring);
    for (size_t k = 0; k < want.size(); k++)
        if (got[k].lat != want[k].lat || got[k].lng != want[k].lng) return false;
    return true;
}

// The client files of a dir, by name: every regular file but the row maps and
// host files, which no client takes.
std::map<std::string, std::vector<char>> client_files(const std::string& dir) {
    std::map<std::string, std::vector<char>> out;
    for (const auto& e : std::filesystem::directory_iterator(dir)) {
        const std::string name = e.path().filename().string();
        auto ends = [&](const std::string& suffix) {
            return name.size() >= suffix.size() && name.compare(name.size() - suffix.size(), suffix.size(), suffix) == 0;
        };
        if (!e.is_regular_file() || ends(".osm_ids") || ends(".host")) continue;
        out[name] = read_file(e.path().string());
    }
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

    // Every tier has its exact dir, a whole POI dir: the tier dir's client
    // files, its own records, vertices, cells and entries, the others the tier
    // dir's byte for byte (a client patches each dir it holds, whole). poi/all
    // has the shipped importance, and the sitelink-less fixture no credit.
    const std::vector<std::string> outlines = {"poi_cells.bin", "poi_entries.bin", "poi_records.bin", "poi_vertices.bin"};
    for (const char* tier : {"major", "notable", "all"}) {
        const auto tier_files = client_files(planet + "/poi/" + tier);
        const auto exact_files = client_files(planet + "/poi/" + tier + "/exact");
        std::vector<std::string> names, tier_names;
        for (const auto& [name, bytes] : exact_files) names.push_back(name);
        for (const auto& [name, bytes] : tier_files) tier_names.push_back(name);
        CHECK(names == tier_names);
        for (const auto& [name, bytes] : exact_files) {
            const bool own = std::find(outlines.begin(), outlines.end(), name) != outlines.end();
            const bool shared = std::find_if(std::begin(poi_outlines::POI_TIER_SHARED_FILES),
                                             std::end(poi_outlines::POI_TIER_SHARED_FILES),
                                             [&](const char* f) { return name == f; }) !=
                                std::end(poi_outlines::POI_TIER_SHARED_FILES);
            CHECK(own != shared);
            if (shared) CHECK(tier_files.count(name) && tier_files.at(name) == bytes);
        }
        CHECK(exact_files.count("strings_poi.bin") && exact_files.count("poi_meta.json") &&
              exact_files.count("strings_layout.json"));
        CHECK(exact_files.count("poi_imp.bin") == (std::string(tier) == "all" ? 1u : 0u));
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
    // The park: every vertex in the exact dir, each as it is (west of 16 E an
    // f32 step is finer than the 11 cm grid's, so on the 1e-7 degree one); in
    // the tier dir, all but vertex 5, its ring simple as stored.
    const Ring park_simplified = poi_outlines::simplified_outline(park, true);
    REQUIRE(park_simplified.size() == 6);
    REQUIRE(by_count(exact, 7) && by_count(simplified, 6));
    CHECK(*by_count(exact, 7) == packed_exact(park));
    CHECK(decodes_to(*by_count(exact, 7), park));
    CHECK((*by_count(exact, 7))[0] == static_cast<uint8_t>(VertexEncoding::U32_1CM));
    CHECK((*by_count(simplified, 6))[0] == static_cast<uint8_t>(VertexEncoding::U16_011M));
    CHECK(*by_count(simplified, 6) == packed(park_simplified));
    const std::vector<NodeCoord> stored = unpack_polygon(by_count(simplified, 6)->data(), 6);
    for (bool conflict : poi_outlines::conflicting_edges(stored)) CHECK(!conflict);
    // The round museum: its 601 vertices, and Douglas-Peucker's few.
    const Ring round_simplified = poi_outlines::simplified_outline(round, false);
    REQUIRE(round_simplified.size() > 4);
    REQUIRE(round_simplified.size() < 30);
    REQUIRE(by_count(exact, 601) && by_count(simplified, uint32_t(round_simplified.size())));
    CHECK(*by_count(exact, 601) == packed_exact(round));
    CHECK(decodes_to(*by_count(exact, 601), round));
    CHECK(*by_count(simplified, uint32_t(round_simplified.size())) == packed(round_simplified));
    // The small museum's every vertex in both, kept as it is in the exact
    // dir and on its span's grid in the tier dir.
    REQUIRE(by_count(exact, 5) && by_count(simplified, 5));
    CHECK(*by_count(exact, 5) == packed_exact(small));
    CHECK(decodes_to(*by_count(exact, 5), small));
    CHECK(*by_count(simplified, 5) == packed(small));

    // Inside the park (and outside Douglas-Peucker's crossed ring, whose
    // lobes the even-odd test drops); and in the notch vertex 5 makes, which
    // only the simplified outline takes in; each over 2.5 m from every edge.
    // The exact quality's dataset takes the exact dir in place of the tier
    // dir.
    const std::vector<std::pair<double, double>> points = {{52.0007637, 4.3000444}, {51.9993237, 4.2996744}};
    const auto simplified_answers = server_answers(
        dataset(planet, {"admin", "quality/simplified", "poi/all"}, root.path() + "/simplified"), points,
        root.path() + "/answers-simplified", log);
    const auto exact_answers = server_answers(
        dataset(planet, {"admin", "quality/exact", "poi/all/exact"}, root.path() + "/exact"), points,
        root.path() + "/answers-exact", log);
    REQUIRE(simplified_answers.size() == points.size());
    REQUIRE(exact_answers.size() == points.size());
    CHECK(names(simplified_answers[0], "landmark", "Crossing Park"));
    CHECK(names(exact_answers[0], "landmark", "Crossing Park"));
    CHECK(names(simplified_answers[1], "landmark", "Crossing Park"));
    CHECK(!names(exact_answers[1], "landmark", "Crossing Park"));
}
