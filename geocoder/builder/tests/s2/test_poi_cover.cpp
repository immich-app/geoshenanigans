// A POI outline's cells (cover_polygon, src/s2_helpers.h): the server looks a
// point up in its own cell and takes the outline as containing it when that
// cell's entry is flagged interior, or when its ray cast (lib.rs
// point_in_polygon: even-odd over the outline's straight f32 lat/lng edges,
// as the POI files store them) says so. A ring S2 refuses as a loop (it
// crosses or touches itself, or has under 3 distinct vertices) is covered by
// its straight edges instead: every point that ray cast holds must find the
// outline in its own cell, and an interior flag must hold for every point of
// its cell. A ring S2 accepts keeps S2's covering.
#include <s2/s2cell.h>
#include <s2/s2cell_id.h>
#include <s2/s2coords.h>
#include <s2/s2latlng.h>
#include <s2/s2loop.h>
#include <s2/s2polygon.h>
#include <s2/s2region_coverer.h>

#include <algorithm>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <utility>
#include <vector>

#include "s2_helpers.h"
#include "test_framework.h"
#include "types.h"
#include "vertex_pack.h"

namespace {

using Ring = std::vector<std::pair<double, double>>;
using Cells = std::vector<std::pair<S2CellId, bool>>;

constexpr int kLevels[] = {10, 11};

// The ring closed, its first vertex again at its end, as OSM closes a way.
Ring closed(Ring ring) {
    ring.push_back(ring.front());
    return ring;
}

// The vertices the server decodes from the POI file the builder packs `ring`
// into: a simplified dir's, on the grid its span takes, or with `exact` an
// exact dir's (plan_polygon_exact).
std::vector<NodeCoord> stored(const Ring& ring, bool exact = false) {
    const PolygonPacking p = exact ? plan_polygon_exact(ring.data(), ring.size()) : plan_polygon(ring.data(), ring.size());
    std::vector<uint8_t> packed(p.bytes);
    pack_polygon(packed.data(), p, ring.data(), ring.size());
    return unpack_polygon(packed.data(), ring.size());
}

// lib.rs point_in_polygon, in f32 as there: the server's test of a point
// against an outline whose own cell's entry isn't flagged interior.
bool server_contains(float lat, float lng, const std::vector<NodeCoord>& v) {
    bool inside = false;
    const size_t n = v.size();
    size_t j = n - 1;
    for (size_t i = 0; i < n; i++) {
        const NodeCoord& vi = v[i];
        const NodeCoord& vj = v[j];
        if ((vi.lng > lng) != (vj.lng > lng)) {
            const float cross = (vj.lat - vi.lat) * (lng - vi.lng) / (vj.lng - vi.lng) + vi.lat;
            if (lat < cross) inside = !inside;
        }
        j = i;
    }
    return inside;
}

S2CellId own_cell(double lat, double lng, int level) {
    return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(level);
}

// The entry of `cell` in `cells`, or null.
const std::pair<S2CellId, bool>* entry_of(const Cells& cells, S2CellId cell) {
    const auto it = std::lower_bound(cells.begin(), cells.end(), cell,
                                     [](const std::pair<S2CellId, bool>& e, S2CellId c) { return e.first < c; });
    return it != cells.end() && it->first == cell ? &*it : nullptr;
}

// Points over the ring's bounds and a margin past them, on a dense grid, and
// points along its stored edges and just off them either way.
std::vector<std::pair<double, double>> sample_points(const std::vector<NodeCoord>& v) {
    double lat_lo = 90, lat_hi = -90, lng_lo = 180, lng_hi = -180;
    for (const NodeCoord& p : v) {
        lat_lo = std::min<double>(lat_lo, p.lat), lat_hi = std::max<double>(lat_hi, p.lat);
        lng_lo = std::min<double>(lng_lo, p.lng), lng_hi = std::max<double>(lng_hi, p.lng);
    }
    constexpr double kMargin = 0.1;
    constexpr int kSteps = 500;
    std::vector<std::pair<double, double>> out;
    for (int a = 0; a <= kSteps; a++)
        for (int b = 0; b <= kSteps; b++)
            out.emplace_back(lat_lo - kMargin + (lat_hi - lat_lo + 2 * kMargin) * a / kSteps,
                             lng_lo - kMargin + (lng_hi - lng_lo + 2 * kMargin) * b / kSteps);
    constexpr double kOffsets[] = {0, 1e-7, -1e-7, 1e-6, -1e-6, 1e-5, -1e-5, 1e-4, -1e-4};
    constexpr int kAlong = 400;
    for (size_t i = 0, j = v.size() - 1; i < v.size(); j = i++) {
        for (int k = 0; k <= kAlong; k++) {
            const double t = double(k) / kAlong;
            const double lat = v[j].lat + t * (double(v[i].lat) - v[j].lat);
            const double lng = v[j].lng + t * (double(v[i].lng) - v[j].lng);
            for (double d : kOffsets) {
                out.emplace_back(lat + d, lng);
                out.emplace_back(lat, lng + d);
            }
        }
    }
    return out;
}

// Points spread over the cell, to its corners: each in the cell.
std::vector<std::pair<double, double>> points_of_cell(S2CellId id) {
    const S2Cell cell(id);
    const R2Rect uv = cell.GetBoundUV();
    constexpr double kFractions[] = {1e-9, 0.05, 0.15, 0.25, 0.35, 0.45, 0.55, 0.65, 0.75, 0.85, 0.95, 1 - 1e-9};
    std::vector<std::pair<double, double>> out;
    for (double fu : kFractions) {
        for (double fv : kFractions) {
            const double u = uv[0][0] + fu * (uv[0][1] - uv[0][0]);
            const double w = uv[1][0] + fv * (uv[1][1] - uv[1][0]);
            const S2LatLng ll(S2::FaceUVtoXYZ(cell.face(), u, w).Normalize());
            if (S2CellId(ll).parent(id.level()) != id) continue;
            out.emplace_back(ll.lat().degrees(), ll.lng().degrees());
        }
    }
    return out;
}

// `cells` hold the server's answer for the stored ring `v` at `level`:
// ascending, each once and not none; every sample point the server's ray cast
// puts inside listed in its own cell; and every point of an interior-flagged
// cell inside.
void check_cells_hold(const Cells& cells, const std::vector<NodeCoord>& v, int level) {
    REQUIRE(!cells.empty());
    CHECK(std::adjacent_find(cells.begin(), cells.end(), [](const auto& x, const auto& y) {
              return !(x.first < y.first);
          }) == cells.end());
    for (const auto& [cell, interior] : cells) CHECK(cell.level() == level);

    size_t missed = 0, false_interior = 0, inside = 0;
    for (const auto& [lat, lng] : sample_points(v)) {
        const auto* entry = entry_of(cells, own_cell(lat, lng, level));
        const bool in = server_contains(float(lat), float(lng), v);
        inside += in;
        if (in && !entry) missed++;
        if (entry && entry->second && !in) false_interior++;
    }
    for (const auto& [cell, interior] : cells) {
        if (!interior) continue;
        for (const auto& [lat, lng] : points_of_cell(cell))
            if (!server_contains(float(lat), float(lng), v)) false_interior++;
    }
    CHECK_EQ(missed, size_t(0));
    CHECK_EQ(false_interior, size_t(0));
}

// cover_polygon's cells for `ring`, which S2 refuses, hold the server's
// answer for it as a simplified dir stores it (check_cells_hold). Returns
// the cells.
Cells check_server_cover(const Ring& ring, int level) {
    bool by_edges = false;
    const Cells cells = cover_polygon(ring, level, &by_edges);
    CHECK(by_edges);
    check_cells_hold(cells, stored(ring), level);
    return cells;
}

size_t interior_count(const Cells& cells) {
    return size_t(std::count_if(cells.begin(), cells.end(), [](const auto& e) { return e.second; }));
}

// What S2RegionCoverer covers the ring with (its last vertex not repeated),
// at most MAX_S2_CELLS_PER_POLY cells, each taken to its level-`level`
// descendants, flagged where its interior covering holds them.
Cells s2_covering(const Ring& ring, int level) {
    std::vector<S2Point> points;
    for (const auto& [lat, lng] : ring) points.push_back(S2LatLng::FromDegrees(lat, lng).ToPoint());
    auto loop = std::make_unique<S2Loop>(points);
    loop->Normalize();
    const S2Polygon polygon(std::move(loop));
    S2RegionCoverer::Options options;
    options.set_max_level(level);
    options.set_max_cells(MAX_S2_CELLS_PER_POLY);
    S2RegionCoverer coverer(options);
    const S2CellUnion covering = coverer.GetCovering(polygon);
    const S2CellUnion interior = coverer.GetInteriorCovering(polygon);
    std::set<S2CellId> inner;
    for (S2CellId c : interior.cell_ids()) {
        REQUIRE(c.level() <= level);
        for (S2CellId k = c.child_begin(level); k != c.child_end(level); k = k.next()) inner.insert(k);
    }
    std::map<S2CellId, bool> out;
    for (S2CellId c : covering.cell_ids()) {
        REQUIRE(c.level() <= level);
        for (S2CellId k = c.child_begin(level); k != c.child_end(level); k = k.next()) out[k] = inner.count(k) > 0;
    }
    return Cells(out.begin(), out.end());
}

}  // namespace

TEST(a_bowtie_outline_is_covered_as_the_server_reads_it) {
    // Two triangles meeting where the diagonals cross, at (53, 6).
    const Ring ring = closed({{52.0, 5.0}, {54.0, 7.0}, {54.0, 5.0}, {52.0, 7.0}});
    for (int level : kLevels) {
        const Cells cells = check_server_cover(ring, level);
        // Both lobes hold whole cells, about their incentres (37 km from
        // their edges).
        const auto* north = entry_of(cells, own_cell(53.66, 6.0, level));
        const auto* south = entry_of(cells, own_cell(52.34, 6.0, level));
        CHECK(north && north->second);
        CHECK(south && south->second);
        // West of the crossing, 45 km from either diagonal, the ray cast
        // puts nothing inside.
        CHECK(entry_of(cells, own_cell(53.0, 5.2, level)) == nullptr);
    }
}

TEST(a_figure_eight_touching_at_one_vertex_is_covered_as_the_server_reads_it) {
    // A west and an east triangle that share the vertex (53, 6), passed
    // through twice mid-ring.
    const Ring ring = closed({{52.0, 5.0}, {54.0, 5.0}, {53.0, 6.0}, {54.0, 7.0}, {52.0, 7.0}, {53.0, 6.0}});
    for (int level : kLevels) {
        const Cells cells = check_server_cover(ring, level);
        // About the lobes' incentres, 30 km from their edges.
        const auto* west = entry_of(cells, own_cell(53.0, 5.46, level));
        const auto* east = entry_of(cells, own_cell(53.0, 6.54, level));
        CHECK(west && west->second);
        CHECK(east && east->second);
    }
}

TEST(a_ring_through_its_first_vertex_again_keeps_the_inner_loop_a_hole) {
    // A-B-C-A-D-E: the triangle ABC, then the triangle ADE inside it, which
    // the even-odd ray cast leaves out.
    const Ring ring = closed({{52.0, 5.0}, {54.0, 5.0}, {53.0, 8.0}, {52.0, 5.0}, {53.0, 6.0}, {52.7, 6.6}});
    const std::vector<NodeCoord> v = stored(ring);
    for (int level : kLevels) {
        const Cells cells = check_server_cover(ring, level);
        CHECK(interior_count(cells) > 0);
        // ADE's centroid: outside, and its cell not flagged.
        CHECK(!server_contains(52.567f, 5.867f, v));
        const auto* hole = entry_of(cells, own_cell(52.567, 5.867, level));
        CHECK(!hole || !hole->second);
        // Between the loops, inside.
        CHECK(server_contains(53.4f, 5.8f, v));
        CHECK(entry_of(cells, own_cell(53.4, 5.8, level)) != nullptr);
    }
}

TEST(a_ring_of_two_distinct_points_is_listed_along_its_edge) {
    const Ring ring = closed({{52.0, 5.0}, {52.8, 6.2}, {52.8, 6.2}});
    for (int level : kLevels) {
        const Cells cells = check_server_cover(ring, level);
        CHECK_EQ(interior_count(cells), size_t(0));
        // Both ends and the middle are in listed cells.
        CHECK(entry_of(cells, own_cell(52.0, 5.0, level)) != nullptr);
        CHECK(entry_of(cells, own_cell(52.4, 5.6, level)) != nullptr);
        CHECK(entry_of(cells, own_cell(52.8, 6.2, level)) != nullptr);
    }
}

TEST(a_ring_of_one_repeated_point_takes_that_points_cell) {
    const Ring ring = {{52.3712, 4.8936}, {52.3712, 4.8936}, {52.3712, 4.8936}, {52.3712, 4.8936}};
    for (int level : kLevels) {
        bool by_edges = false;
        const Cells cells = cover_polygon(ring, level, &by_edges);
        CHECK(by_edges);
        REQUIRE(cells.size() == 1);
        // A point POI's cell.
        CHECK(cells[0].first == own_cell(52.3712, 4.8936, level));
        CHECK(!cells[0].second);
        check_server_cover(ring, level);
    }
}

TEST(rings_s2_accepts_keep_s2s_covering) {
    const Ring square = {{52.0, 5.0}, {52.0, 5.8}, {52.8, 5.8}, {52.8, 5.0}};
    const Ring ell = {{52.0, 5.0}, {52.0, 6.0}, {52.3, 6.0}, {52.3, 5.3}, {53.0, 5.3}, {53.0, 5.0}};
    for (const Ring& ring : {square, ell}) {
        for (int level : kLevels) {
            bool by_edges = true;
            const Cells cells = cover_polygon(closed(ring), level, &by_edges);
            CHECK(!by_edges);
            const Cells expected = s2_covering(ring, level);
            CHECK(interior_count(expected) > 0);
            CHECK(cells == expected);
            // Without the out-parameter, the same.
            CHECK(cover_polygon(closed(ring), level) == expected);
        }
    }
}

TEST(an_exact_outline_s2_refuses_is_covered_as_both_qualities_store_it) {
    // A bowtie whose vertices are off the 11 m grid its 2 degree span takes:
    // a simplified dir rounds them to it, an exact dir keeps them (as their
    // f32s: the 1e-7 grid from an f32 minimum moves these doubles' f32s).
    const Ring ring = closed({{52.000031, 5.000047}, {54.000013, 7.000071}, {54.000059, 5.000023}, {52.000041, 7.000037}});
    REQUIRE(plan_polygon(ring.data(), ring.size()).enc == VertexEncoding::U16_11M);
    REQUIRE(plan_polygon_exact(ring.data(), ring.size()).enc == VertexEncoding::F32_EXACT);
    for (int level : kLevels) {
        bool by_edges = false;
        const Cells cells = cover_exact_outline(ring, level, &by_edges);
        CHECK(by_edges);
        check_cells_hold(cells, stored(ring), level);
        check_cells_hold(cells, stored(ring, true), level);
        // Every cell of the simplified form's covering, flagged only where
        // that one flags it too.
        for (const auto& [cell, interior] : cover_polygon(ring, level)) {
            const auto* entry = entry_of(cells, cell);
            REQUIRE(entry != nullptr);
            CHECK(!entry->second || interior);
        }
        CHECK(interior_count(cells) > 0);
    }
    // A ring S2 accepts keeps S2's covering.
    const Ring square = closed({{52.000031, 5.000047}, {52.000013, 5.800071}, {52.800059, 5.800023}, {52.800041, 5.000037}});
    for (int level : kLevels) {
        bool by_edges = true;
        CHECK(cover_exact_outline(square, level, &by_edges) == cover_polygon(square, level));
        CHECK(!by_edges);
    }
}
