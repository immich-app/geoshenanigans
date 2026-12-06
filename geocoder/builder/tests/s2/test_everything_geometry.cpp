#include "everything_geometry.h"
#include "test_framework.h"

#include <algorithm>

namespace {

// A square 0.02 degrees across, lat and lng 0 to 200000 (e7), its first
// edge 200,001 points along lat 0 (past POI_SIMPLIFY_BYTES on its own):
// from `start` east to lng 200000, then the corners, the north edge through
// `north` (east to west), and lat 0 again up to `start`.
std::vector<PackedLocation> big_square(int32_t start, const std::vector<PackedLocation>& north) {
    std::vector<PackedLocation> ring;
    for (int32_t lng = start; lng <= 200000; ++lng) ring.push_back({0, lng});
    ring.push_back({200000, 200000});
    ring.insert(ring.end(), north.begin(), north.end());
    ring.push_back({200000, 0});
    for (int32_t lng = 0; lng <= start; ++lng) ring.push_back({0, lng});
    return ring;
}

bool has(const std::vector<PackedLocation>& ring, PackedLocation p) {
    return std::find(ring.begin(), ring.end(), p) != ring.end();
}

}  // namespace

TEST(large_multipart_polygons_are_simplified_as_one_geometry) {
    everything::Polygons polygons;
    for (int32_t offset : {0, 200000}) {
        NestedPolygon<PackedLocation> polygon;
        for (int32_t lon = 0; lon < 100000; ++lon) polygon.outer.push_back({offset, lon});
        polygon.outer.insert(polygon.outer.end(), {{offset + 100000, 99999}, {offset + 100000, 0}, {offset, 0}});
        polygon.holes.push_back({{offset + 2000, 2000}, {offset + 2000, 4000}, {offset + 4000, 3000},
                                 {offset + 2000, 2000}});
        polygons.push_back(std::move(polygon));
    }
    everything::Polygons one{polygons.front()};
    everything::simplify_large_polygons(one);
    CHECK(one.front().outer == polygons.front().outer);
    everything::simplify_large_polygons(polygons);
    REQUIRE(polygons.size() == 2);
    for (const auto& polygon : polygons) {
        CHECK(polygon.outer.size() == 5);
        CHECK(polygon.outer.front() == polygon.outer.back());
        REQUIRE(polygon.holes.size() == 1);
        CHECK(polygon.holes.front().size() == 4);
    }
}

TEST(failed_polygon_simplification_preserves_every_component) {
    everything::Polygons polygons;
    for (int32_t offset : {0, 200000}) {
        NestedPolygon<PackedLocation> polygon;
        for (int32_t lon = 0; lon < 100000; ++lon) polygon.outer.push_back({offset, lon});
        polygon.outer.insert(polygon.outer.end(), {{offset + 100000, 99999}, {offset + 100000, 0}, {offset, 0}});
        polygons.push_back(std::move(polygon));
    }
    polygons.back().outer.pop_back();
    const auto before = polygons;
    everything::simplify_large_polygons(polygons);
    REQUIRE(polygons.size() == before.size());
    CHECK(polygons[0].outer == before[0].outer);
    CHECK(polygons[1].outer == before[1].outer);
}

// The rings go to GEOS as closed line strings, whose ends it keeps: GEOS 3.12
// may move a polygon ring's first vertex, and before 3.12.3 that step reads
// freed memory, so outlines changed from one build to the next.
TEST(simplified_rings_keep_their_first_vertex) {
    // The ring starts in the middle of its straight south edge, a vertex a
    // polygon ring's simplification would drop.
    everything::Polygons polygons(1);
    polygons[0].outer = big_square(100000, {});
    REQUIRE(everything::simplify_large_polygons(polygons));
    const std::vector<PackedLocation> expected{
        {0, 100000}, {0, 200000}, {200000, 200000}, {200000, 0}, {0, 0}, {0, 100000}};
    CHECK(polygons[0].outer == expected);
}

// Each ring is simplified against the others: an edge that would cut
// through a hole keeps the vertex that holds it clear.
TEST(simplified_rings_stay_clear_of_their_holes) {
    // A bump 500 (e7) high on the north edge, under the 1000 tolerance, and
    // a hole whose tip sits in it, across the line the edge would straighten
    // to.
    const PackedLocation tip{200500, 100000};
    const std::vector<PackedLocation> north{{200000, 101000}, tip, {200000, 99000}};
    const std::vector<PackedLocation> hole{{199800, 99800}, {199800, 100200}, {200300, 100000}, {199800, 99800}};
    everything::Polygons alone(1);
    alone[0].outer = big_square(0, north);
    REQUIRE(everything::simplify_large_polygons(alone));
    CHECK(!has(alone[0].outer, tip));
    everything::Polygons holed(1);
    holed[0].outer = big_square(0, north);
    holed[0].holes.push_back(hole);
    REQUIRE(everything::simplify_large_polygons(holed));
    CHECK(has(holed[0].outer, tip));
    REQUIRE(holed[0].holes.size() == 1);
    CHECK(holed[0].holes[0] == hole);
}

TEST(rings_a_polygon_could_not_take_keep_every_component) {
    // Three points, closed: GEOS takes it as a line, never as a ring.
    everything::Polygons polygons(1);
    polygons[0].outer = big_square(0, {});
    polygons[0].holes.push_back({{1000, 1000}, {2000, 2000}, {1000, 1000}});
    const auto before = polygons;
    CHECK(!everything::simplify_large_polygons(polygons));
    CHECK(polygons[0].outer == before[0].outer);
    CHECK(polygons[0].holes == before[0].holes);
}
