// The simplified quality's POI outlines (poi_outlines.h): the edges a stored
// ring has in conflict, and the simplification that gives Douglas-Peucker's
// dropped vertices back until there are none.
#include "poi_outlines.h"

#include <cmath>
#include <cstdint>
#include <utility>
#include <vector>

#include "test_framework.h"

namespace {

using Ring = std::vector<std::pair<double, double>>;
using poi_outlines::conflicting_edges;
using poi_outlines::simplified_outline;
using poi_outlines::stored;

// Six vertices near (52, 4.3), about 200 m across, star-shaped round a
// point and so simple, starting at the least as a POI relation's ring does
// (canonicalize_ring_rotation), that the plain Douglas-Peucker pass at 50 m
// cuts to vertices 0, 2, 3 and 4: a ring whose first edge crosses its third.
Ring crossed_by_douglas_peucker() {
    const int32_t e7[][2] = {{519990597, 42997013}, {520007743, 43001345}, {520009680, 42999602},
                             {520001230, 42999488}, {520004742, 42993464}, {519993199, 42997148}};
    Ring ring;
    for (const auto& p : e7) ring.emplace_back(p[0] / 1e7, p[1] / 1e7);
    ring.push_back(ring.front());
    return ring;
}

std::vector<NodeCoord> f32(const Ring& ring) {
    std::vector<NodeCoord> out;
    for (const auto& [lat, lng] : ring) out.push_back({static_cast<float>(lat), static_cast<float>(lng)});
    return out;
}

bool any(const std::vector<bool>& v) {
    for (bool b : v)
        if (b) return true;
    return false;
}

// A closed ring of n vertices (the closing one counted) round a circle of
// radius_m about (52, 4.3).
Ring circle(size_t n, double radius_m) {
    Ring ring;
    for (size_t k = 0; k + 1 < n; k++) {
        const double a = 2 * M_PI * double(k) / double(n - 1);
        ring.emplace_back(52 + radius_m / 111320.0 * std::sin(a),
                          4.3 + radius_m / (111320.0 * std::cos(52 * M_PI / 180)) * std::cos(a));
    }
    ring.push_back(ring.front());
    return ring;
}

}  // namespace

TEST(poi_outline_conflicts_are_crossings_touches_vertices_passed_twice_and_fold_backs) {
    // A square has none, a vertex repeated in a row among them.
    CHECK(!any(conflicting_edges({{0, 0}, {0, 1}, {1, 1}, {1, 1}, {1, 0}, {0, 0}})));
    // A bowtie: the two edges that cross.
    CHECK((conflicting_edges({{0, 0}, {1, 1}, {1, 0}, {0, 1}, {0, 0}}) == std::vector<bool>{true, false, true, false}));
    // Two triangles meeting at a vertex the ring passes twice: the four edges
    // at it.
    CHECK((conflicting_edges({{0, 0}, {0, 2}, {1, 1}, {2, 2}, {2, 0}, {1, 1}, {0, 0}}) ==
           std::vector<bool>{false, true, true, false, true, true}));
    // A vertex on an edge that doesn't follow or come before it: that edge
    // and the two at the vertex.
    CHECK((conflicting_edges({{0, 0}, {4, 0}, {4, 4}, {2, 0}, {0, 4}, {0, 0}}) ==
           std::vector<bool>{true, false, true, true, false}));
    // A spike: the edge out to its tip, the one folding back from it, and the
    // one going on from a point of the first.
    CHECK((conflicting_edges({{0, 0}, {0, 2}, {2, 2}, {3, 2}, {2.5, 2}, {2.5, 0}, {0, 0}}) ==
           std::vector<bool>{false, false, true, true, true, false}));
    // Fewer than three edges of some length: every edge.
    CHECK((conflicting_edges({{0, 0}, {0, 1}, {0, 1}, {0, 0}}) == std::vector<bool>{true, true, true}));
}

TEST(poi_outline_douglas_peucker_alone_crosses_the_test_ring) {
    const Ring ring = crossed_by_douglas_peucker();
    const std::vector<bool> keep = dp_keep_epsilon(ring, meters_to_degrees(poi_outlines::kToleranceM, ring[0].first));
    CHECK((keep == std::vector<bool>{true, false, true, true, true, false, true}));
    Ring kept;
    for (size_t k = 0; k < ring.size(); k++)
        if (keep[k]) kept.push_back(ring[k]);
    CHECK(!any(conflicting_edges(stored(f32(ring)))));
    CHECK(any(conflicting_edges(stored(f32(kept)))));
}

TEST(poi_outline_simplification_gives_back_the_vertices_a_crossing_edge_dropped) {
    const Ring ring = crossed_by_douglas_peucker();
    poi_outlines::Repair repair;
    const Ring out = simplified_outline(ring, true, &repair);
    // The first edge's span gets vertex 1 back; vertex 5 stays dropped.
    CHECK((out == Ring{ring[0], ring[1], ring[2], ring[3], ring[4], ring[6]}));
    CHECK_EQ(repair.restored, 1u);
    CHECK(!repair.unmendable && !repair.turned);
    const std::vector<NodeCoord> kept = stored(f32(out));
    CHECK(!any(conflicting_edges(kept)));
    CHECK((poi_outlines::signed_area2(kept.data(), kept.size()) > 0) ==
          (poi_outlines::signed_area2(ring.data(), ring.size()) > 0));
}

TEST(poi_outline_simplification_gives_back_only_the_farthest_vertex_of_a_crossing_span) {
    // The test ring with a vertex near the middle of its first edge: the
    // crossing edge's span holds it and vertex 1, the farther from the edge,
    // which alone comes back.
    Ring ring = crossed_by_douglas_peucker();
    ring.insert(ring.begin() + 1, {51.9999170, 4.2999189});
    poi_outlines::Repair repair;
    const Ring out = simplified_outline(ring, true, &repair);
    CHECK((out == Ring{ring[0], ring[2], ring[3], ring[4], ring[5], ring[7]}));
    CHECK_EQ(repair.restored, 1u);
}

TEST(poi_outline_simplification_is_douglas_peucker_where_that_crosses_nothing) {
    const Ring ring = circle(601, 500);
    const Ring out = simplified_outline(ring, false);
    CHECK(!out.empty());
    CHECK(out.size() < 30);
    CHECK(out == simplify_polygon_epsilon(ring, meters_to_degrees(poi_outlines::kToleranceM, ring[0].first)));
}

TEST(poi_outline_relation_rings_and_ways_of_more_than_500_vertices_simplify) {
    CHECK(simplified_outline(circle(MAX_POLYGON_VERTICES, 500), false).empty());
    CHECK(!simplified_outline(circle(MAX_POLYGON_VERTICES + 1, 500), false).empty());
    CHECK(!simplified_outline(circle(MAX_POLYGON_VERTICES, 500), true).empty());
    // A ring Douglas-Peucker keeps whole, and a triangle, stay as they are.
    CHECK(simplified_outline({{52, 4.3}, {52, 4.31}, {52.01, 4.31}, {52.01, 4.3}, {52, 4.3}}, true).empty());
    CHECK(simplified_outline({{52, 4.3}, {52, 4.31}, {52.01, 4.31}, {52, 4.3}}, true).empty());
}

TEST(poi_outline_a_crossing_of_the_ring_itself_stays_and_the_simplification_goes_on) {
    // A lopsided bowtie OSM has (lobes of unequal area), a vertex in line on
    // each of its other two edges: Douglas-Peucker drops those, and no vertex
    // can mend the crossing, which the exact form has too.
    const Ring ring = {{52, 4.3}, {52.01, 4.31}, {52.005, 4.31}, {51.998, 4.31}, {52.01, 4.3}, {52.005, 4.3}, {52, 4.3}};
    CHECK(any(conflicting_edges(stored(f32(ring)))));
    poi_outlines::Repair repair;
    const Ring out = simplified_outline(ring, true, &repair);
    CHECK((out == Ring{ring[0], ring[1], ring[3], ring[4], ring[6]}));
    CHECK(repair.unmendable);
    CHECK_EQ(repair.restored, 0u);
    CHECK((conflicting_edges(stored(f32(out))) == std::vector<bool>{true, false, true, false}));
}

TEST(poi_outline_a_ring_that_gets_every_vertex_back_stays_as_it_is) {
    // A sliver 1 cm wide that Douglas-Peucker cuts to a triangle, which the
    // 11 cm grid folds onto one line: its first edge's span gives its vertex
    // back, and then the ring has all of them.
    poi_outlines::Repair repair;
    const Ring sliver = {{52, 4.3}, {52, 4.31}, {52, 4.32}, {52.0000001, 4.31}, {52, 4.3}};
    CHECK(simplified_outline(sliver, true, &repair).empty());
    CHECK_EQ(repair.restored, 1u);
    CHECK(!repair.turned);
}
