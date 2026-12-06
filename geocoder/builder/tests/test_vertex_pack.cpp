// Polygon vertex packing (vertex_pack.h): the bytes are part of the POI and
// addr vertex files, so they must match the packers it replaced.
#include "vertex_pack.h"

#include <cmath>
#include <cstdint>
#include <random>
#include <utility>
#include <vector>

#include "test_framework.h"

namespace {

// The admin packer vertex_pack.h replaced (POI and addr had copies of it).
uint32_t reference_pack(std::vector<uint8_t>& out, const std::vector<std::pair<double, double>>& verts) {
    double min_lat = verts[0].first, max_lat = verts[0].first;
    double min_lng = verts[0].second, max_lng = verts[0].second;
    for (size_t k = 1; k < verts.size(); k++) {
        if (verts[k].first < min_lat) min_lat = verts[k].first;
        if (verts[k].first > max_lat) max_lat = verts[k].first;
        if (verts[k].second < min_lng) min_lng = verts[k].second;
        if (verts[k].second > max_lng) max_lng = verts[k].second;
    }
    double max_span = std::max(max_lat - min_lat, max_lng - min_lng);
    VertexEncoding enc;
    double scale;
    if (max_span < 65535.0 * 1e-6) { enc = VertexEncoding::U16_011M; scale = 1e-6; }
    else if (max_span < 65535.0 * 1e-5) { enc = VertexEncoding::U16_1M; scale = 1e-5; }
    else if (max_span < 65535.0 * 1e-4) { enc = VertexEncoding::U16_11M; scale = 1e-4; }
    else { enc = VertexEncoding::U32_1CM; scale = 1e-7; }

    uint32_t offset = static_cast<uint32_t>(out.size());
    out.push_back(static_cast<uint8_t>(enc));
    out.push_back(0);
    float bml = static_cast<float>(min_lat), bmg = static_cast<float>(min_lng);
    auto* lp = reinterpret_cast<const uint8_t*>(&bml);
    out.insert(out.end(), lp, lp + 4);
    auto* gp = reinterpret_cast<const uint8_t*>(&bmg);
    out.insert(out.end(), gp, gp + 4);
    for (const auto& [lat, lng] : verts) {
        if (enc == VertexEncoding::U32_1CM) {
            uint32_t a = static_cast<uint32_t>(std::lround((lat - min_lat) / scale));
            uint32_t b = static_cast<uint32_t>(std::lround((lng - min_lng) / scale));
            out.insert(out.end(), reinterpret_cast<uint8_t*>(&a), reinterpret_cast<uint8_t*>(&a) + 4);
            out.insert(out.end(), reinterpret_cast<uint8_t*>(&b), reinterpret_cast<uint8_t*>(&b) + 4);
        } else {
            uint16_t a = static_cast<uint16_t>(std::lround((lat - min_lat) / scale));
            uint16_t b = static_cast<uint16_t>(std::lround((lng - min_lng) / scale));
            out.insert(out.end(), reinterpret_cast<uint8_t*>(&a), reinterpret_cast<uint8_t*>(&a) + 2);
            out.insert(out.end(), reinterpret_cast<uint8_t*>(&b), reinterpret_cast<uint8_t*>(&b) + 2);
        }
    }
    return offset;
}

}  // namespace

TEST(pack_polygon_matches_the_replaced_packer_for_every_encoding) {
    std::mt19937_64 rng(9);
    std::uniform_real_distribution<float> lat0(-80, 80), lng0(-179, 179);
    // Spans that land in each encoding, and the edges between them.
    const double spans[] = {0, 1e-5, 0.03, 65535.0 * 1e-6, 0.3, 65535.0 * 1e-5, 4.0, 65535.0 * 1e-4, 40.0};
    std::vector<uint8_t> want, got_float, got_double;
    for (int round = 0; round < 300; round++) {
        const double span = spans[round % 9];
        std::uniform_real_distribution<double> step(0, span);
        size_t n = 1 + rng() % 40;
        float base_lat = lat0(rng), base_lng = lng0(rng);
        std::vector<NodeCoord> nodes(n);
        std::vector<std::pair<double, double>> pairs(n);
        for (size_t k = 0; k < n; k++) {
            nodes[k] = {static_cast<float>(base_lat + step(rng)), static_cast<float>(base_lng + step(rng))};
            pairs[k] = {nodes[k].lat, nodes[k].lng};
        }
        uint32_t want_off = reference_pack(want, pairs);
        for (auto* got : {&got_float, &got_double}) {
            CHECK_EQ(got->size(), size_t(want_off));
            got->resize(want.size());
        }
        CHECK_EQ(plan_polygon(nodes.data(), n).bytes, want.size() - want_off);
        CHECK_EQ(pack_polygon_at(got_float.data() + want_off, nodes.data(), n), want.size() - want_off);
        CHECK_EQ(pack_polygon_at(got_double.data() + want_off, pairs.data(), n), want.size() - want_off);
    }
    CHECK(got_float == want);
    CHECK(got_double == want);
}

TEST(plan_polygon_sizes_the_header_and_vertex_stride) {
    const std::vector<std::pair<double, double>> small = {{10.0, 20.0}, {10.001, 20.001}};
    const std::vector<std::pair<double, double>> huge = {{-40.0, -60.0}, {30.0, 90.0}, {0.0, 0.0}};
    PolygonPacking p = plan_polygon(small.data(), small.size());
    CHECK(p.enc == VertexEncoding::U16_011M);
    CHECK_EQ(p.bytes, POLY_HEADER_BYTES + 2 * 4);
    p = plan_polygon(huge.data(), huge.size());
    CHECK(p.enc == VertexEncoding::U32_1CM);
    CHECK_EQ(p.bytes, POLY_HEADER_BYTES + 3 * 8);
}

TEST(unpack_polygon_decodes_each_vertex_to_its_grid_point) {
    std::mt19937_64 rng(11);
    std::uniform_real_distribution<float> lat0(-80, 40), lng0(-179, 139);
    const double spans[] = {0.03, 0.3, 4.0, 40.0};  // one per encoding
    for (int round = 0; round < 200; round++) {
        const double span = spans[round % 4];
        std::uniform_real_distribution<double> step(0, span);
        const size_t n = 1 + rng() % 40;
        const float base_lat = lat0(rng), base_lng = lng0(rng);
        std::vector<NodeCoord> nodes(n);
        for (auto& v : nodes) v = {static_cast<float>(base_lat + step(rng)), static_cast<float>(base_lng + step(rng))};
        const PolygonPacking p = plan_polygon(nodes.data(), n);
        std::vector<uint8_t> bytes(p.bytes);
        pack_polygon(bytes.data(), p, nodes.data(), n);
        CHECK_EQ(VERTEX_SCALE[static_cast<uint8_t>(p.enc)], p.scale);
        const std::vector<NodeCoord> got = unpack_polygon(bytes.data(), n);
        REQUIRE(got.size() == n);
        // Half a grid step, plus the f32 rounding of the minimum and of the result.
        const double tolerance = p.scale / 2 + 4e-5;
        for (size_t k = 0; k < n; k++) {
            CHECK(std::abs(got[k].lat - nodes[k].lat) <= tolerance);
            CHECK(std::abs(got[k].lng - nodes[k].lng) <= tolerance);
        }
    }
}

namespace {

// Whether every vertex packed by p decodes back to its f32 value, as
// packs_exactly says it does.
bool decodes_exactly(const std::vector<NodeCoord>& nodes, const PolygonPacking& p) {
    std::vector<uint8_t> bytes(p.bytes);
    pack_polygon(bytes.data(), p, nodes.data(), nodes.size());
    const std::vector<NodeCoord> got = unpack_polygon(bytes.data(), nodes.size());
    for (size_t k = 0; k < nodes.size(); k++) {
        if (got[k].lat != nodes[k].lat || got[k].lng != nodes[k].lng) return false;
        if (!packs_exactly(p, nodes[k])) return false;
    }
    return true;
}

}  // namespace

// The exact quality's packing: plan_polygon's where it keeps every vertex's
// f32 value, else the 1e-7 degree grid where that does (it keeps each
// coordinate of at least 1 degree in size), else the f32s themselves.
TEST(plan_polygon_exact_keeps_every_vertex_as_it_is) {
    std::mt19937_64 rng(13);
    // Where both coordinates are 16 degrees or more in size an f32 step is
    // wider than the 11 cm grid's: a building there keeps its grid.
    std::uniform_real_distribution<double> step(0, 0.003);
    for (int round = 0; round < 100; round++) {
        std::vector<NodeCoord> nodes(4 + rng() % 30);
        for (auto& v : nodes) v = {static_cast<float>(-40.0 - step(rng)), static_cast<float>(150.0 + step(rng))};
        const PolygonPacking p = plan_polygon_exact(nodes.data(), nodes.size());
        CHECK(p.enc == VertexEncoding::U16_011M);
        CHECK_EQ(p.bytes, plan_polygon(nodes.data(), nodes.size()).bytes);
        CHECK(decodes_exactly(nodes, p));
    }
    // Within 16 degrees of the prime meridian an f32 step is finer: a
    // building there, and outlines whose span takes the 1.1 m or 11 m grid
    // anywhere, go on the 1e-7 grid.
    const double spans[] = {0.003, 0.3, 4.0};
    const std::pair<float, float> places[] = {{52.0f, 4.3f}, {-33.9f, 151.2f}, {64.1f, -21.9f}};
    for (int round = 0; round < 300; round++) {
        const double span = spans[round % 3];
        const auto [lat, lng] = places[(round / 3) % 3];
        if (span == 0.003 && std::abs(lng) > 16) continue;
        std::uniform_real_distribution<double> d(0, span);
        // Enough vertices that some fall between the coarser grid's points.
        std::vector<NodeCoord> nodes(20 + rng() % 30);
        for (auto& v : nodes) v = {static_cast<float>(lat + d(rng)), static_cast<float>(lng + d(rng))};
        const PolygonPacking p = plan_polygon_exact(nodes.data(), nodes.size());
        CHECK(p.enc == VertexEncoding::U32_1CM);
        CHECK_EQ(p.bytes, POLY_HEADER_BYTES + nodes.size() * 8);
        CHECK(decodes_exactly(nodes, p));
    }
    // Spans over 730 km already take that grid.
    const std::vector<NodeCoord> huge = {{-40.0f, -60.0f}, {30.0f, 90.0f}, {1.5f, 1.25f}};
    const PolygonPacking p = plan_polygon_exact(huge.data(), huge.size());
    CHECK(p.enc == VertexEncoding::U32_1CM);
    CHECK(decodes_exactly(huge, p));
}

// Nearer 0 than 1 degree an f32 step is finer than the 1e-7 grid's, and OSM
// coordinates (e7) there fall between the grid's points from an f32 bbox
// minimum: the outline keeps its f32s themselves.
TEST(plan_polygon_exact_keeps_the_f32s_the_finest_grid_moves) {
    // 0.1000004f is 1.937e-7 degrees on from 0.1000002f: two steps of the
    // grid from it decode to 0.10000040382f.
    const std::vector<NodeCoord> rect = {
        {52.0f, 0.1000002f}, {52.0f, 0.1000004f}, {52.001f, 0.1000004f}, {52.001f, 0.1000002f}, {52.0f, 0.1000002f}};
    PolygonPacking grid = plan_polygon(rect.data(), rect.size());
    grid.enc = VertexEncoding::U32_1CM;
    grid.scale = 1e-7;
    grid.bytes = POLY_HEADER_BYTES + rect.size() * 8;
    CHECK(!decodes_exactly(rect, grid));
    const PolygonPacking p = plan_polygon_exact(rect.data(), rect.size());
    CHECK(p.enc == VertexEncoding::F32_EXACT);
    CHECK_EQ(p.bytes, POLY_HEADER_BYTES + rect.size() * 8);
    CHECK(decodes_exactly(rect, p));
    std::vector<uint8_t> bytes(p.bytes);
    pack_polygon(bytes.data(), p, rect.data(), rect.size());
    CHECK_EQ(bytes[0], uint8_t(4));
    const std::vector<NodeCoord> got = unpack_polygon(bytes.data(), rect.size());
    for (size_t k = 0; k < rect.size(); k++) {
        CHECK(got[k].lat == rect[k].lat);
        CHECK(got[k].lng == rect[k].lng);
    }

    // OSM coordinates about the equator and the prime meridian, across 0
    // and with spans that take every grid (the widest one's from
    // plan_polygon itself): each keeps every vertex, on a grid where one
    // does, and some go as f32s.
    std::mt19937_64 rng(29);
    const double spans[] = {0.0005, 0.003, 0.3, 4.0, 10.0};
    const std::pair<double, double> places[] = {{0.05, -0.02}, {-0.4, 0.7}, {0.0, 0.0}, {51.5, -0.1}};
    size_t as_f32 = 0;
    for (int round = 0; round < 400; round++) {
        const double span = spans[round % 5];
        const auto [lat, lng] = places[(round / 5) % 4];
        std::uniform_int_distribution<int64_t> d(int64_t(-span * 5e6), int64_t(span * 5e6));
        std::vector<NodeCoord> nodes(5 + rng() % 30);
        for (auto& v : nodes)
            v = {static_cast<float>((std::llround(lat * 1e7) + d(rng)) * 1e-7),
                 static_cast<float>((std::llround(lng * 1e7) + d(rng)) * 1e-7)};
        nodes.push_back(nodes.front());
        const PolygonPacking p = plan_polygon_exact(nodes.data(), nodes.size());
        CHECK(decodes_exactly(nodes, p));
        if (p.enc == VertexEncoding::F32_EXACT) {
            as_f32++;
            CHECK_EQ(p.bytes, POLY_HEADER_BYTES + nodes.size() * 8);
        }
    }
    CHECK(as_f32 > 50);
}
