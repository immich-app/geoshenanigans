// Cities' landmarks pick (cities_landmarks.h): the major tier's landmark POIs
// with the most sitelinks, the cut floating so yesterday's rows near it stay,
// and the flags following the records through strategy 2 and the continent
// split.
#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

#include <algorithm>
#include <filesystem>
#include <string>
#include <utility>
#include <vector>

#include "captured_stderr.h"
#include "cell_index.h"
#include "cities_landmarks.h"
#include "continent_filter.h"
#include "id_allocator.h"
#include "parsed_data.h"
#include "s2_helpers.h"
#include "scratch_dir.h"
#include "test_framework.h"
#include "types.h"

using gc::id_alloc::IdAllocator;
using gc::id_alloc::ObjectType;
using gc::id_alloc::SidecarSlot;

namespace {

struct Row {
    uint16_t sitelinks = 0;
    uint8_t importance = 10;
    PoiCategory category = PoiCategory::MUSEUM;
    uint8_t tier = land::kMajorPoiTier;
    bool named = true;
    int64_t node = 0;  // OSM node id (0: the row's index + 1)
    uint64_t id = 0;   // packed osm id in place of the node's
};

// Ring `index` of relation `relation`, a row of its own as the builder
// writes each outer ring of a multipolygon.
Row ring(int64_t relation, uint16_t index, uint16_t sitelinks, uint8_t importance, uint8_t tier = land::kMajorPoiTier) {
    return {sitelinks, importance, PoiCategory::NATIONAL_PARK, tier, true, 0, admin_ring_id(relation, index)};
}

ParsedData data_of(const std::vector<Row>& rows) {
    ParsedData d;
    for (size_t i = 0; i < rows.size(); i++) {
        PoiRecord p{};
        p.lat = 1.0f + 0.01f * static_cast<float>(i);
        p.lng = 2.0f;
        p.vertex_offset = NO_DATA;
        p.name_id = rows[i].named ? static_cast<uint32_t>(i) : NO_DATA;
        p.category = static_cast<uint8_t>(rows[i].category);
        p.tier = rows[i].tier;
        p.importance = rows[i].importance;
        p.parent_poly_id = NO_DATA;
        d.poi_records.push_back(p);
        d.poi_osm_ids.push_back(rows[i].id ? rows[i].id
                                           : pack_osm_id(ObjectType::OSM_NODE, rows[i].node ? rows[i].node : int64_t(i + 1)));
        d.poi_sitelinks.push_back(rows[i].sitelinks);
    }
    return d;
}

std::vector<uint32_t> picked(const ParsedData& d) {
    std::vector<uint32_t> out;
    for (size_t i = 0; i < d.poi_cities.size(); i++)
        if (d.poi_cities[i]) out.push_back(static_cast<uint32_t>(i));
    return out;
}

uint64_t node(int64_t id) { return pack_osm_id(ObjectType::OSM_NODE, id); }

Row museum(int64_t id, uint16_t sitelinks, uint8_t importance) {
    return {sitelinks, importance, PoiCategory::MUSEUM, land::kMajorPoiTier, true, id};
}

}  // namespace

TEST(live_poi_features_keep_osm_types_separate_and_discard_deleted_slots) {
    ParsedData d;
    d.poi_osm_ids = {node(8), way_boundary_id(8), admin_ring_id(8, 0), admin_ring_id(8, 1), node(9)};
    d.poi_sidecar_blob.resize(d.poi_osm_ids.size());
    d.poi_sidecar_blob.back().flags = gc::id_alloc::SLOT_FLAG_TOMBSTONE;
    CHECK_EQ(count_poi_features(d, {0, 1, 2, 3, 4}), size_t(3));
    CHECK_EQ(count_poi_features(d, {1, 3}), size_t(2));
}

TEST(cities_landmarks_rank_by_sitelinks_then_yesterday_then_importance_then_osm_id) {
    // 0: 5 sitelinks; 1: 3, a newcomer of importance 90; 2: 3, yesterday's,
    // importance 10; 3: 3, newcomer, importance 90, a higher osm id than 1;
    // 4: 1 sitelink. Of two places: 0 and yesterday's 2.
    ParsedData d = data_of({{5, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 7}, {3, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 9}, {1, 200}});
    CitiesLandmarksPick p = pick_cities_landmarks(d, {node(3)}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 2}));
    CHECK_EQ(p.candidates, 5u);
    CHECK_EQ(p.sitelinks_at_cut, 3u);
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.entered, 1u);
    CHECK(d.poi_sitelinks.empty());
    // Of three: then importance (1 and 3 tie on it), then the osm id: 1.
    d = data_of({{5, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 7}, {3, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 9}, {1, 200}});
    pick_cities_landmarks(d, {node(3)}, 3, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2}));
    // Without yesterday: importance first, 1 and 3 by osm id.
    d = data_of({{5, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 7}, {3, 10}, {3, 90, PoiCategory::MUSEUM, 1, true, 9}, {1, 200}});
    pick_cities_landmarks(d, {}, 3, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 3}));
    // Without sitelinks importance ranks.
    d = data_of({{5, 10}, {3, 90}, {3, 10}, {3, 80}, {1, 200}});
    d.poi_sitelinks.clear();
    pick_cities_landmarks(d, {}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{1, 4}));
}

TEST(cities_landmarks_leave_out_what_names_no_landmark_and_what_the_major_tier_doesnt_hold) {
    std::vector<Row> rows;
    for (PoiCategory c : {PoiCategory::BAY, PoiCategory::CAPE, PoiCategory::ISLAND, PoiCategory::POWER_PLANT,
                          PoiCategory::GENERIC_RANK30, PoiCategory::UNKNOWN})
        rows.push_back({100, 10, c});
    rows.push_back({100, 10, PoiCategory::MUSEUM, 2});           // 6 notable
    rows.push_back({100, 10, PoiCategory::MUSEUM, 3});           // 7 all
    rows.push_back({100, 10, PoiCategory::MUSEUM, 1, false});    // 8 unnamed
    rows.push_back({100, 10, PoiCategory::MUSEUM, 1});           // 9 tombstone
    rows.push_back({1, 10, PoiCategory::NATIONAL_PARK, 1});      // 10
    rows.push_back({0, 10, PoiCategory::BUILDING, 1});           // 11
    ParsedData d = data_of(rows);
    d.poi_sidecar_blob.assign(rows.size(), SidecarSlot{uint8_t(ObjectType::OSM_NODE), 0, 1, 0, 1});
    d.poi_sidecar_blob[9] = SidecarSlot{uint8_t(ObjectType::NONE), gc::id_alloc::SLOT_FLAG_TOMBSTONE, 1, 0, 0};
    CitiesLandmarksPick p = pick_cities_landmarks(d, {}, 100, 100);
    CHECK(picked(d) == (std::vector<uint32_t>{10, 11}));
    CHECK_EQ(p.candidates, 2u);
    CHECK_EQ(p.sitelinks_at_cut, 0u);
}

TEST(cities_landmarks_take_exactly_the_limit_of_more_and_all_of_fewer) {
    std::vector<Row> rows;
    for (int i = 0; i < 10; i++) rows.push_back({static_cast<uint16_t>(i), 10});
    ParsedData d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {}, 4, 6);
    CHECK(picked(d) == (std::vector<uint32_t>{6, 7, 8, 9}));
    CHECK_EQ(p.selected, 4u);
    CHECK_EQ(p.sitelinks_at_cut, 6u);
    d = data_of(rows);
    p = pick_cities_landmarks(d, {}, 20, 22);
    CHECK_EQ(p.selected, 10u);
    CHECK_EQ(p.sitelinks_at_cut, 0u);
}

TEST(cities_landmarks_keep_yesterdays_rows_over_equal_newcomers_but_not_over_higher_ones) {
    // Yesterday's 0 and 1 (2 sitelinks); today 2 has 2 and 3 has 4.
    ParsedData d = data_of({{2, 10}, {2, 10}, {2, 200}, {4, 1}});
    CitiesLandmarksPick p = pick_cities_landmarks(d, {node(1), node(2)}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 3}));
    CHECK_EQ(p.yesterday, 2u);
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.entered, 1u);
    CHECK_EQ(p.left, 1u);
}

TEST(cities_landmarks_float_between_the_limit_and_the_stay) {
    // Ranks 0..5 by sitelinks 6..1 (rows 0..5). Limit 2, stay 4: a newcomer
    // enters at ranks 0-1; yesterday's row stays at ranks 0-3.
    std::vector<Row> rows;
    for (int i = 0; i < 6; i++) rows.push_back({static_cast<uint16_t>(6 - i), 10});
    // Yesterday's 2 (rank 2) and 3 (rank 3) stay; yesterday's 4 (rank 4)
    // leaves; newcomer 0 and 1 enter; a row gone since (node 99) has left.
    ParsedData d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {node(3), node(4), node(5), node(99)}, 2, 4);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3}));
    CHECK_EQ(p.selected, 4u);
    CHECK_EQ(p.kept, 2u);
    CHECK_EQ(p.entered, 2u);
    CHECK_EQ(p.left, 2u);
    // Without yesterday the cut is the limit.
    d = data_of(rows);
    pick_cities_landmarks(d, {}, 2, 4);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1}));
}

TEST(cities_landmarks_rank_a_relation_once_by_its_best_ring) {
    // Relation 7's three rings (rows 0-2) share their 5 sitelinks but not
    // their importance: 10, 200 and 30. Nodes 1-3 (rows 3-5) have 5
    // sitelinks and importance 100, 50 and 20. The relation ranks first,
    // by its ring of 200, and takes one rank of three, not three.
    const std::vector<Row> rows = {ring(7, 0, 5, 10), ring(7, 1, 5, 200), ring(7, 2, 5, 30),
                                   museum(1, 5, 100), museum(2, 5, 50),   museum(3, 5, 20)};
    ParsedData d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {}, 3, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3, 4}));
    CHECK_EQ(p.candidates, 4u);
    CHECK_EQ(p.selected, 3u);
    CHECK_EQ(p.records, 5u);
    CHECK_EQ(p.sitelinks_at_cut, 5u);
    // Of one: the relation, ahead of node 1 by its best ring.
    d = data_of(rows);
    p = pick_cities_landmarks(d, {}, 1, 1);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2}));
    CHECK_EQ(p.selected, 1u);
    CHECK_EQ(p.records, 3u);
    // Rows without osm ids are each a landmark of their own.
    d = data_of(rows);
    d.poi_osm_ids.clear();
    p = pick_cities_landmarks(d, {}, 3, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{1, 3, 4}));
    CHECK_EQ(p.candidates, 6u);
}

TEST(cities_landmarks_keep_every_major_tier_ring_of_a_relation_they_keep) {
    // Relation 7's rings 0-3 (rows 0-3) rank by importance 200, 5, 1 and
    // 3; nodes 1-3 (rows 5-7) by 100, 50 and 20. Of two landmarks, the
    // relation and node 1: the relation with each of its rings, those below
    // every node too. Its ring 4 (row 4) is in the notable tier, not the
    // major one Cities takes its landmarks from.
    const std::vector<Row> rows = {ring(7, 0, 5, 200), ring(7, 1, 5, 5),  ring(7, 2, 5, 1),
                                   ring(7, 3, 5, 3),   ring(7, 4, 5, 90, 2), museum(1, 5, 100),
                                   museum(2, 5, 50),   museum(3, 5, 20)};
    ParsedData d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3, 5}));
    CHECK_EQ(p.candidates, 4u);
    CHECK_EQ(p.selected, 2u);
    CHECK_EQ(p.records, 5u);
    // Yesterday held ring 2 alone: the relation was yesterday's, and comes
    // whole.
    d = data_of(rows);
    p = pick_cities_landmarks(d, {admin_ring_id(7, 2)}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3, 5}));
    CHECK_EQ(p.yesterday, 1u);
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.entered, 1u);
    CHECK_EQ(p.left, 0u);
}

TEST(cities_landmarks_float_the_cut_over_landmarks_not_rings) {
    // Relation 7 (rows 0-2, 9 sitelinks) ranks first, then nodes 1-4 (rows
    // 3-6) by sitelinks 8 to 5. Limit 2 and stay 3, in landmarks: the
    // relation and node 1 enter, yesterday's node 2 (rank 2) stays,
    // yesterday's node 3 (rank 3) leaves.
    std::vector<Row> rows = {ring(7, 0, 9, 10), ring(7, 1, 9, 10), ring(7, 2, 9, 10), museum(1, 8, 10),
                             museum(2, 7, 10),  museum(3, 6, 10),  museum(4, 5, 10)};
    ParsedData d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {node(2), node(3)}, 2, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3, 4}));
    CHECK_EQ(p.selected, 3u);
    CHECK_EQ(p.records, 5u);
    CHECK_EQ(p.sitelinks_at_cut, 8u);
    CHECK_EQ(p.yesterday, 2u);
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.entered, 2u);
    CHECK_EQ(p.left, 1u);
    // Nodes 1 and 2 (9 and 8 sitelinks) enter; yesterday's relation 7
    // (rows 2-4, 7 sitelinks, rank 2) stays, one landmark of three rings;
    // yesterday's node 3 (rank 3) leaves.
    rows = {museum(1, 9, 10), museum(2, 8, 10), ring(7, 0, 7, 10), ring(7, 1, 7, 10), ring(7, 2, 7, 10), museum(3, 6, 10)};
    d = data_of(rows);
    p = pick_cities_landmarks(d, {admin_ring_id(7, 0), admin_ring_id(7, 1), admin_ring_id(7, 2), node(3)}, 2, 3);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 2, 3, 4}));
    CHECK_EQ(p.selected, 3u);
    CHECK_EQ(p.records, 5u);
    CHECK_EQ(p.yesterday, 2u);
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.entered, 2u);
    CHECK_EQ(p.left, 1u);
}

TEST(cities_landmarks_never_split_a_relation_at_the_cut) {
    // Node 1 (4 sitelinks) first; then, of 3 sitelinks, relation 7's rings
    // of importance 60, 20 and 5 (rows 1, 3, 5) between nodes 2 (40) and 3
    // (10). At a cut of two the relation is the last landmark in, every ring
    // of it; at a cut of one no ring of it is in.
    const std::vector<Row> rows = {museum(1, 4, 100), ring(7, 0, 3, 60), museum(2, 3, 40),
                                   ring(7, 1, 3, 20), museum(3, 3, 10),  ring(7, 2, 3, 5)};
    ParsedData d = data_of(rows);
    pick_cities_landmarks(d, {}, 2, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 3, 5}));
    d = data_of(rows);
    pick_cities_landmarks(d, {}, 1, 1);
    CHECK(picked(d) == (std::vector<uint32_t>{0}));
    // Yesterday held its ring 1: below the limit but within the stay, the
    // relation stays whole.
    d = data_of(rows);
    CitiesLandmarksPick p = pick_cities_landmarks(d, {admin_ring_id(7, 1)}, 1, 2);
    CHECK(picked(d) == (std::vector<uint32_t>{0, 1, 3, 5}));
    CHECK_EQ(p.kept, 1u);
    CHECK_EQ(p.records, 4u);
}

TEST(cities_landmarks_are_the_same_at_every_thread_count) {
    // 200,000 candidates: parallel_sort sorts 2 chunks of them at 2 threads
    // and 3 at 7 and 16 (65,536 a chunk at least), then merges them.
    // Every fourth row a ring of one of 20,011 relations, three rings each.
    constexpr int kRingEvery = 4;
    constexpr int64_t kRelations = 20011;
    std::vector<Row> rows;
    for (int i = 0; i < 200000; i++) {
        rows.push_back({static_cast<uint16_t>((i * 7919) % 13), static_cast<uint8_t>((i * 31) % 7), PoiCategory::MUSEUM,
                        land::kMajorPoiTier, true, int64_t(i) * 104729 % 100003 + 1});
        if (i % kRingEvery == 0)
            rows.back().id = admin_ring_id(i / kRingEvery % kRelations + 1, static_cast<uint16_t>(i / kRingEvery / kRelations));
    }
    std::vector<uint64_t> yesterday;
    for (int64_t id = 1; id < 100003; id += 3) yesterday.push_back(node(id));
    for (int64_t relation = 1; relation <= kRelations; relation += 5) yesterday.push_back(admin_ring_id(relation, 1));
    ParsedData one = data_of(rows);
    pick_cities_landmarks(one, yesterday, 50000, 55000, 1);
    for (unsigned threads : {2u, 7u, 16u}) {
        ParsedData many = data_of(rows);
        pick_cities_landmarks(many, yesterday, 50000, 55000, threads);
        CHECK(many.poi_cities == one.poi_cities);
    }
    CHECK(picked(one).size() > 50000u);
}

TEST(cities_landmarks_read_yesterdays_rows_from_the_planets_sidecar) {
    const ScratchDir prev("cities-landmarks-prev");
    std::filesystem::create_directories(prev.path() + "/admin-minimal/poi");
    IdAllocator::write_sidecar(prev.path() + "/admin-minimal/poi/" + kCitiesLandmarksSidecar,
                               {{uint8_t(ObjectType::OSM_NODE), 0, 0, 0, 2}});
    ParsedData d = data_of({{2, 10}, {2, 10}, {2, 10}});
    std::string log;
    {
        gctest::CapturedStderr captured;
        select_cities_landmarks(d, prev.path());
        log = captured.str();
    }
    CHECK_EQ(picked(d).size(), 3u);
    CHECK(log.find("Cities landmarks: 3 of 3 candidates") != std::string::npos);
    CHECK(log.find("yesterday's 1, kept 1, entered 2, left 0") != std::string::npos);
}

TEST(cities_flags_follow_their_records_into_their_slots_and_into_a_continent) {
    // The previous build held nodes 3, 1, 2 at slots 0-2; this one holds 1
    // and 2 (picked) and 4. 3's slot becomes a tombstone, without a flag.
    const ScratchDir prev("cities-landmarks-strategy2");
    std::filesystem::create_directories(prev.path() + "/poi/all");
    IdAllocator::write_sidecar(prev.path() + "/poi/all/poi_records.osm_ids",
                               {{uint8_t(ObjectType::OSM_NODE), 0, 1, 0, 3},
                                {uint8_t(ObjectType::OSM_NODE), 0, 1, 0, 1},
                                {uint8_t(ObjectType::OSM_NODE), 0, 1, 0, 2}});
    ParsedData d = data_of({{9, 10, PoiCategory::MUSEUM, 1, true, 1}, {8, 10, PoiCategory::MUSEUM, 1, true, 2},
                            {0, 10, PoiCategory::MUSEUM, 1, true, 4}});
    d.poi_cities = {1, 1, 0};
    apply_strategy2_remaps(d, prev.path(), RunOrder::Serial);
    REQUIRE(d.poi_records.size() == 4u);
    CHECK(d.poi_cities == (std::vector<uint8_t>{0, 1, 1, 0}));
    CHECK(d.poi_sitelinks == (std::vector<uint16_t>{0, 9, 8, 0}));
    CHECK(d.poi_osm_ids[1] == node(1));

    // A continent holds slots 1 and 3 (its cells): its flags are the planet's.
    ParsedData full = data_of({{9, 10}, {8, 10}, {7, 10}});
    full.poi_cities = {0, 1, 1};
    for (uint32_t i = 0; i < 3; i++)
        full.sorted_poi_cells.push_back(CellItemPair{
            S2CellId(S2LatLng::FromDegrees(full.poi_records[i].lat, full.poi_records[i].lng)).parent(kAdminCellLevel).id(),
            i});
    std::sort(full.sorted_poi_cells.begin(), full.sorted_poi_cells.end(), cell_item_less);
    std::vector<uint8_t> masks(full.sorted_poi_cells.size(), 0);
    for (size_t k = 0; k < masks.size(); k++) masks[k] = (full.sorted_poi_cells[k].item_id != 0) ? 1 : 0;
    const std::vector<uint8_t> none;
    const ContinentBBox bbox{"test", -10, 10, -10, 10};
    ParsedData out = filter_by_bbox_masked(full, bbox, 1, none, none, none, masks, none, none, none, nullptr);
    REQUIRE(out.poi_records.size() == 2u);
    CHECK(out.poi_cities == (std::vector<uint8_t>{1, 1}));
}
