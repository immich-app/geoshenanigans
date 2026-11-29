#include <fstream>
#include <iterator>
#include <vector>

#include "scratch_dir.h"
#include "search_files.h"
#include "test_framework.h"

TEST(capital_importance_keeps_the_highway_node_and_non_area_landuse_at_rank_thirty) {
    ScratchDir scratch("poi-capital-ranks");
    ParsedData data;
    tag_bundles::Collections tags;
    auto add = [&](const char* category, const char* type, bool area) {
        const auto osm_type = area ? gc::id_alloc::ObjectType::OSM_WAY : gc::id_alloc::ObjectType::OSM_NODE;
        const auto id = pack_osm_id(osm_type, data.poi_osm_ids.size() + 1);
        data.poi_osm_ids.push_back(id);
        data.poi_records.emplace_back();
        auto each = [&](auto visit) {
            visit("name", "Capital");
            visit("capital", "yes");
            visit(category, type);
        };
        tags.add_poi(id, each, category, area, false);
    };
    add("highway", "path", false);
    add("landuse", "meadow", false);
    add("landuse", "meadow", true);
    add("amenity", "townhall", false);
    data.search_tags->absorb(tags);
    data.search_tags->sort(1);
    data.search_importance->load_wiki("", data.search_tags->stores[size_t(tag_bundles::Use::Wiki)], 1);
    search_files::write_poi_importance(data, scratch.path(), {0, 1, 2, 3});
    std::ifstream file(scratch.path() + "/poi_imp.bin", std::ios::binary);
    const std::vector<char> bytes{std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
    REQUIRE(!bytes.empty());
    side_blocks::decode("poi_imp.bin", reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
                        [](const uint32_t* rows, size_t n) {
        REQUIRE(n == 4);
        CHECK_EQ(rows[0], 0u);
        CHECK_EQ(rows[1], 0u);
        CHECK_EQ(rows[2], IMPORTANCE_RANK_FLAG | 23);
        CHECK_EQ(rows[3], IMPORTANCE_RANK_FLAG | 29);
    });
}
