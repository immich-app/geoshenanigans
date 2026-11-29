#include "everything_geometry.h"
#include "test_framework.h"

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
