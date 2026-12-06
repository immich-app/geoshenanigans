// The continent split (filter_by_bbox_masked, src/continent_filter.cpp) keeps
// a POI whose exact outline or simplified one has a cell the continent holds:
// a simplified outline can reach cells its exact one does not, and the
// continent's simplified dirs then list it as the planet's do.
#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

#include <algorithm>
#include <cstdint>
#include <utility>
#include <vector>

#include "continent_filter.h"
#include "parsed_data.h"
#include "s2_helpers.h"
#include "test_framework.h"
#include "types.h"

namespace {

uint64_t cell_at(double lat, double lng) {
    return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(kAdminCellLevel).id();
}

// The cell after the one at (lat, lng): one a simplified outline reaches and
// its exact one does not.
uint64_t cell_after(double lat, double lng) { return S2CellId(cell_at(lat, lng)).next().id(); }

// A square outline around (lat, lng), closed, `side` degrees across.
std::vector<NodeCoord> square(double lat, double lng, double side) {
    const float s = static_cast<float>(side / 2);
    const float la = static_cast<float>(lat), ln = static_cast<float>(lng);
    return {{la - s, ln - s}, {la - s, ln + s}, {la + s, ln + s}, {la + s, ln - s}, {la - s, ln - s}};
}

// The pairs of a sorted cell table, each with its continent mask.
struct Table {
    std::vector<CellItemPair> pairs;
    std::vector<uint8_t> masks;

    void add(uint64_t cell, uint32_t item, uint8_t mask) {
        pairs.push_back({cell, item});
        masks.push_back(mask);
    }
    void sort() {
        std::vector<size_t> order(pairs.size());
        for (size_t i = 0; i < order.size(); i++) order[i] = i;
        std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
            return pairs[a].cell_id != pairs[b].cell_id ? pairs[a].cell_id < pairs[b].cell_id
                                                        : pairs[a].item_id < pairs[b].item_id;
        });
        Table sorted;
        for (size_t i : order) sorted.add(pairs[i].cell_id, pairs[i].item_id, masks[i]);
        *this = std::move(sorted);
    }
};

}  // namespace

TEST(a_continent_keeps_a_poi_only_its_simplified_outline_reaches) {
    constexpr uint8_t kBit = 1;
    ParsedData full;
    // Three polygon POIs in the continent's boundary, each with an exact
    // outline and a simplified one after it: 0 has an exact cell the
    // continent holds, 1 only a simplified one, 2 neither.
    const double lat[] = {5.0, 5.0, 5.0}, lng[] = {4.0, 5.0, 6.0};
    for (uint32_t id = 0; id < 3; id++) {
        const auto exact = square(lat[id], lng[id], 0.002);
        const auto simplified = square(lat[id], lng[id], 0.003);
        PoiRecord p{};
        p.lat = static_cast<float>(lat[id]);
        p.lng = static_cast<float>(lng[id]);
        p.vertex_offset = static_cast<uint32_t>(full.poi_vertices.size());
        p.vertex_count = static_cast<uint32_t>(exact.size());
        p.name_id = NO_DATA;
        p.parent_poly_id = NO_DATA;
        full.poi_records.push_back(p);
        full.poi_vertices.insert(full.poi_vertices.end(), exact.begin(), exact.end());
        full.poi_vertices.insert(full.poi_vertices.end(), simplified.begin(), simplified.end());
        full.poi_simplified_counts.push_back(static_cast<uint32_t>(simplified.size()));
        full.poi_osm_ids.push_back(100 + id);
    }
    Table exact, simplified;
    exact.add(cell_at(lat[0], lng[0]), 0, kBit);
    exact.add(cell_at(lat[1], lng[1]), 1, 0);
    exact.add(cell_at(lat[2], lng[2]), 2, 0);
    simplified.add(cell_at(lat[0], lng[0]), 0, 0);
    simplified.add(cell_after(lat[1], lng[1]), 1 | INTERIOR_FLAG, kBit);
    simplified.add(cell_at(lat[2], lng[2]), 2, 0);
    exact.sort();
    simplified.sort();
    full.sorted_poi_cells = exact.pairs;
    full.sorted_poi_simplified_cells = simplified.pairs;

    const ContinentBBox bbox{"test", 0, 10, 0, 10};
    const std::vector<std::pair<double, double>> boundary = {{0, 0}, {0, 10}, {10, 10}, {10, 0}, {0, 0}};
    const std::vector<uint8_t> none;
    ParsedData out = filter_by_bbox_masked(full, bbox, kBit, none, none, none, exact.masks, simplified.masks, none,
                                           none, &boundary);

    REQUIRE(out.poi_records.size() == 2);
    CHECK(out.poi_osm_ids == (std::vector<uint64_t>{100, 101}));
    CHECK(out.poi_simplified_counts == (std::vector<uint32_t>{5, 5}));
    for (uint32_t id = 0; id < 2; id++) {
        const PoiRecord& p = out.poi_records[id];
        const PoiRecord& planet = full.poi_records[id];
        CHECK_EQ(p.vertex_count, planet.vertex_count);
        REQUIRE(size_t(p.vertex_offset) + p.vertex_count + 5 <= out.poi_vertices.size());
        for (uint32_t k = 0; k < p.vertex_count + 5; k++) {
            CHECK(out.poi_vertices[p.vertex_offset + k].lat == full.poi_vertices[planet.vertex_offset + k].lat);
            CHECK(out.poi_vertices[p.vertex_offset + k].lng == full.poi_vertices[planet.vertex_offset + k].lng);
        }
    }
    // Each table keeps the pairs the continent holds, at the continent's ids.
    REQUIRE(out.sorted_poi_cells.size() == 1);
    CHECK_EQ(out.sorted_poi_cells[0].cell_id, cell_at(lat[0], lng[0]));
    CHECK_EQ(out.sorted_poi_cells[0].item_id, 0u);
    REQUIRE(out.sorted_poi_simplified_cells.size() == 1);
    CHECK_EQ(out.sorted_poi_simplified_cells[0].cell_id, cell_after(lat[1], lng[1]));
    CHECK_EQ(out.sorted_poi_simplified_cells[0].item_id, 1u | INTERIOR_FLAG);
}
