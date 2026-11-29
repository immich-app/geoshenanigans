#include "test_framework.h"
#include "interpolation.h"

TEST(osm_interpolation_uses_numeric_house_numbers_and_steps_one_through_nine) {
    CHECK(interpolation_number("000000") == 0u);
    CHECK(interpolation_number("999999") == 999999u);
    for (const char* invalid : {"", "1000000", "1a", " 1", "-1", "1/2"})
        CHECK(!interpolation_number(invalid).has_value());
    for (uint8_t step = 1; step <= 9; ++step)
        CHECK_EQ(interpolation_step(std::to_string(step)), step);
    CHECK_EQ(interpolation_step("all"), 1);
    CHECK_EQ(interpolation_step("odd"), 2);
    CHECK_EQ(interpolation_step("even"), 2);
    for (const char* invalid : {"", "0", "10", "alphabetic", "ALL"})
        CHECK_EQ(interpolation_step(invalid), 0);
}

TEST(osm_interpolation_clips_inner_numbers_in_geometry_order) {
    const std::vector<int64_t> refs{1, 2, 3, 4};
    const std::vector<PackedLocation> points{
        pack_location(1, 1), pack_location(1, 2), pack_location(2, 2), pack_location(2, 2)};
    std::unordered_map<int64_t, InterpolationMember> members;
    members[1].number = 10;
    members[3].number = 3;
    members[4].number = 16;
    const auto odd = interpolation_ranges(refs, points, members, "odd");
    REQUIRE(odd.size() == 1);
    CHECK_EQ(odd[0].first, 5u);
    CHECK_EQ(odd[0].last, 9u);
    REQUIRE(odd[0].nodes.size() == 3);
    CHECK_EQ(odd[0].nodes[1].lat, 1.0f);
    CHECK_EQ(odd[0].nodes[1].lng, 2.0f);
    CHECK(odd[0].nodes.front().lat > odd[0].nodes.back().lat);
    const auto even = interpolation_ranges(refs, points, members, "even");
    REQUIRE(even.size() == 1);
    CHECK_EQ(even[0].first, 4u);
    CHECK_EQ(even[0].last, 8u);
    const auto single = interpolation_ranges(refs, points, members, "4");
    REQUIRE(single.size() == 1);
    CHECK_EQ(single[0].first, 7u);
    CHECK_EQ(single[0].last, 7u);
    REQUIRE(single[0].nodes.size() == 2);
    CHECK_EQ(single[0].nodes.front().lat, single[0].nodes.back().lat);
    CHECK_EQ(single[0].nodes.front().lng, single[0].nodes.back().lng);
    CHECK(interpolation_ranges(refs, points, members, "7").empty());
    CHECK(interpolation_ranges(refs, {}, members, "all").empty());
}
