// Unit tests for object_parts.h: the parts of a multi-part object that place
// search leaves out.
#include "object_parts.h"

#include "test_framework.h"

#include <stdexcept>
#include <vector>

namespace {

AdminPolygon part(float area) {
    AdminPolygon p{};
    p.admin_level = 4;
    p.rank_address = 8;
    p.area = area;
    return p;
}

PlaceNode label_of(uint32_t polygon) {
    PlaceNode pn{};
    pn._pad1 = PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF;
    pn.parent_poly_id = polygon;
    return pn;
}

bool flagged(const AdminPolygon& p) { return p.flags & ADMIN_FLAG_SECONDARY_PART; }

std::vector<bool> flags_of(const std::vector<AdminPolygon>& polygons) {
    std::vector<bool> out;
    for (const AdminPolygon& p : polygons) out.push_back(flagged(p));
    return out;
}

// Covers nothing: no label node lies in any part.
bool nowhere(uint32_t, size_t) { return false; }

PoiRecord ring_poi() {
    PoiRecord pr{};
    pr.vertex_offset = 0;
    pr.vertex_count = 5;
    return pr;
}

uint64_t relation_poi(int64_t relation, uint16_t ring) { return admin_ring_id(relation, ring); }

}  // namespace

TEST(object_parts_a_relation_of_three_parts_flags_all_but_the_largest_and_nothing_else) {
    // Beside relation 100's parts: relation 200 of one part, of the same level
    // and rank, and closed ways 100 and 300, of the same number as a relation
    // and as each other's ring-cleared id. Each of those is an object of one
    // part.
    std::vector<AdminPolygon> polygons{part(2.0f), part(9.0f), part(1.0f), part(5.0f), part(3.0f), part(4.0f)};
    const std::vector<uint64_t> ids{admin_ring_id(100, 0), admin_ring_id(100, 1), admin_ring_id(100, 2),
                                    admin_ring_id(200, 3), way_boundary_id(100), way_boundary_id(300)};
    CHECK_EQ(flag_secondary_admin_parts(polygons, ids, {}, nowhere), 2u);
    CHECK((flags_of(polygons) == std::vector<bool>{true, false, true, false, false, false}));
}

TEST(object_parts_the_label_node_in_a_part_not_the_largest_keeps_that_part) {
    // Tokyo: the claimed node names the largest part (boundary_polygons) but
    // lies in another, the part place search shows it in.
    std::vector<AdminPolygon> polygons{part(2.0f), part(9.0f), part(1.0f)};
    const std::vector<uint64_t> ids{admin_ring_id(100, 0), admin_ring_id(100, 1), admin_ring_id(100, 2)};
    const std::vector<PlaceNode> nodes{PlaceNode{}, label_of(1)};
    const auto in_part_0 = [](uint32_t polygon, size_t node) { return polygon == 0 && node == 1; };
    CHECK_EQ(flag_secondary_admin_parts(polygons, ids, nodes, in_part_0), 2u);
    CHECK((flags_of(polygons) == std::vector<bool>{false, true, true}));
}

TEST(object_parts_a_label_node_outside_every_part_keeps_the_largest) {
    std::vector<AdminPolygon> polygons{part(2.0f), part(9.0f)};
    const std::vector<uint64_t> ids{admin_ring_id(100, 0), admin_ring_id(100, 1)};
    CHECK_EQ(flag_secondary_admin_parts(polygons, ids, {label_of(1)}, nowhere), 1u);
    CHECK((flags_of(polygons) == std::vector<bool>{true, false}));
}

TEST(object_parts_a_namesake_relation_keeps_a_part_of_its_own) {
    // Two relations of one name, level and rank (every US "Milan" township)
    // are two objects: each keeps its largest part.
    std::vector<AdminPolygon> polygons{part(1.0f), part(5.0f), part(4.0f), part(3.0f)};
    const std::vector<uint64_t> ids{admin_ring_id(100, 0), admin_ring_id(100, 1), admin_ring_id(300, 0),
                                    admin_ring_id(300, 1)};
    CHECK_EQ(flag_secondary_admin_parts(polygons, ids, {}, nowhere), 2u);
    CHECK((flags_of(polygons) == std::vector<bool>{true, false, false, true}));
}

TEST(object_parts_equal_areas_keep_the_lower_ring) {
    // Whatever order the polygons come in.
    std::vector<AdminPolygon> polygons{part(4.0f), part(4.0f), part(4.0f)};
    const std::vector<uint64_t> ids{admin_ring_id(100, 2), admin_ring_id(100, 0), admin_ring_id(100, 1)};
    CHECK_EQ(flag_secondary_admin_parts(polygons, ids, {}, nowhere), 2u);
    CHECK((flags_of(polygons) == std::vector<bool>{true, false, true}));
}

TEST(object_parts_the_record_holds_the_flag_in_its_rank_byte) {
    AdminPolygon p = part(1.0f);
    p.flags = ADMIN_FLAG_BOUNDARY;
    CHECK_EQ(admin_polygon_record(p, 0).rank_address, 8);
    p.flags |= ADMIN_FLAG_SECONDARY_PART;
    CHECK_EQ(admin_polygon_record(p, 0).rank_address, 8 | ADMIN_RANK_SECONDARY_PART);
    p.rank_address = ADMIN_RANK_SECONDARY_PART;
    CHECK(gctest::refusal_of<std::logic_error>([&] { admin_polygon_record(p, 0); }) == "a rank_address past 7 bits");
}

TEST(object_parts_a_subset_without_the_kept_part_keeps_its_largest_part_there) {
    // Relation 100 keeps its part 0 elsewhere; the subset holds its parts 1
    // and 2. Relation 200 keeps its part here, and relation 300 is whole.
    std::vector<AdminPolygon> polygons{part(1.0f), part(3.0f), part(5.0f), part(2.0f), part(4.0f)};
    for (const size_t p : {0, 1, 3}) polygons[p].flags = ADMIN_FLAG_SECONDARY_PART;
    const std::vector<uint64_t> ids{admin_ring_id(100, 1), admin_ring_id(100, 2), admin_ring_id(200, 0),
                                    admin_ring_id(200, 1), admin_ring_id(300, 0)};
    CHECK_EQ(keep_one_part_of_each(polygons, ids), 1u);
    CHECK((flags_of(polygons) == std::vector<bool>{true, false, false, true, false}));
}

TEST(object_parts_a_two_ring_poi_flags_its_second_ring) {
    // Relation 7's ring 1 is the smaller; relation 8 is of one ring, way 7 a
    // closed way of its own, and a point and a zeroed tombstone no ring.
    std::vector<PoiRecord> records{ring_poi(), ring_poi(), ring_poi(), ring_poi(), PoiRecord{}, PoiRecord{}};
    records[4].vertex_offset = NO_DATA;
    const std::vector<uint64_t> ids{relation_poi(7, 0), relation_poi(7, 1), relation_poi(8, 0),
                                    pack_osm_id(gc::id_alloc::ObjectType::OSM_WAY, 7), relation_poi(9, 0),
                                    relation_poi(9, 1)};
    const std::vector<double> areas{3.0, 2.0, 1.0, 1.0, 0.0, 0.0};
    const auto area = [&](uint32_t i) { return areas[i]; };
    CHECK((secondary_poi_rings(records, ids, area) == std::vector<uint32_t>{1}));
}

TEST(object_parts_a_poi_keeps_its_largest_ring_whichever_ring_it_is) {
    const std::vector<PoiRecord> records{ring_poi(), ring_poi(), ring_poi()};
    const std::vector<uint64_t> ids{relation_poi(7, 0), relation_poi(7, 1), relation_poi(7, 2)};
    const std::vector<double> areas{1.0, 5.0, 1.0};
    CHECK((secondary_poi_rings(records, ids, [&](uint32_t i) { return areas[i]; }) == std::vector<uint32_t>{0, 2}));
}

TEST(object_parts_each_part_left_out_names_its_own_object_s_kept_part) {
    // Relations 100 and 300 share a name, level and rank (namesakes); their
    // parts come interleaved. Relation 200 is whole, record 6 a tombstone of
    // no object.
    const std::vector<uint64_t> objects{100, 300, 100, 300, 100, 200, 0};
    const std::vector<bool> left_out{true, false, false, true, true, false, false};
    const std::vector<uint32_t> kept = kept_parts(
        objects.size(), [&](uint32_t r) { return objects[r]; }, [&](uint32_t r) { return bool(left_out[r]); });
    CHECK((kept == std::vector<uint32_t>{2, NO_DATA, NO_DATA, 1, 2, NO_DATA, NO_DATA}));
}

TEST(object_parts_an_object_left_out_without_one_kept_part_is_refused) {
    // Every part of relation 100 left out, and relation 300 of two kept parts
    // beside one left out: neither is what the flags write.
    const auto refusal = [](std::vector<bool> left_out) {
        const std::vector<uint64_t> objects{100, 100, 100};
        const auto object = [&](uint32_t r) { return objects[r]; };
        return gctest::refusal_of<std::logic_error>(
            [&] { kept_parts(objects.size(), object, [&](uint32_t r) { return bool(left_out[r]); }); });
    };
    CHECK(refusal({true, true, true}) == "object 100: 0 parts kept beside 3 left out");
    CHECK(refusal({false, false, true}) == "object 100: 2 parts kept beside 1 left out");
    CHECK(refusal({false, false, false}).empty());
}
