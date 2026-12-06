// Unit tests for the POI category helpers of types.h that the server mirrors.
#include "types.h"

#include <cstring>
#include <set>
#include <string>

#include "test_framework.h"

namespace {

// Every PoiCategory value, literally: the server's test
// (lib.rs landmark_categories_are_those_the_builder_names) carries the same
// list, and the first test here holds it to the enum.
constexpr uint8_t kPoiCategoryValues[] = {
    0,   1,   2,   3,   4,   5,   6,   7,   8,   9,   10,  11,  12,  13,  14,  15,  16,  17,  18,  19,  20,  21,
    22,  23,  24,  25,  26,  27,  28,  29,  30,  31,  32,  33,  34,  35,  36,  37,  38,  39,  40,  41,  42,  43,
    44,  45,  46,  47,  48,  49,  50,  51,  52,  53,  54,  55,  56,  57,  58,  59,  60,  61,  62,  63,  64,  65,
    66,  67,  68,  69,  70,  71,  72,  73,  74,  75,  76,  77,  78,  79,  80,  81,  82,  83,  84,  85,  86,  87,
    88,  89,  90,  91,  92,  93,  94,  95,  96,  97,  98,  99,  100, 105, 110, 111, 112, 113, 114, 115, 116, 117,
    118, 119, 120, 121, 130, 131, 132, 133, 134, 135, 136, 140, 141, 142, 143, 144, 145, 146, 147, 148, 149, 150,
    151, 152, 160, 161, 162, 163, 170, 171, 172, 173, 174, 175, 176, 177, 178, 179, 180, 181, 182, 183, 184, 185,
    186, 187, 188, 189, 190, 191, 192, 193, 194, 200, 201, 202, 203, 204, 205, 206, 210, 211, 215, 216, 220, 221,
    222, 223, 224, 225, 226, 227, 228, 229, 230, 231, 232, 233, 234, 235, 236, 237, 238, 239, 240, 241, 242, 243,
    244, 245, 246, 247, 248, 249, 250, 251, 252, 253, 255,
};

// The categories that never name a landmark: BAY, CAPE, ISLAND, POWER_PLANT,
// GENERIC_RANK30 and UNKNOWN, as lib.rs poi_category_to_osm_class gives
// them none (its test carries the same list).
const std::set<int> kNoLandmark = {91, 92, 93, 150, 170, 255};

}  // namespace

TEST(poi_category_values_are_the_enums) {
    // A value is the enum's where its label is its own: every other byte
    // takes the default "unknown", which UNKNOWN shares.
    std::set<int> listed(std::begin(kPoiCategoryValues), std::end(kPoiCategoryValues));
    for (int c = 0; c < 256; c++) {
        const bool named = std::strcmp(poi_category_label(static_cast<PoiCategory>(c)), "unknown") != 0;
        CHECK_EQ(listed.count(c) == 1, named || c == static_cast<int>(PoiCategory::UNKNOWN));
    }
}

TEST(names_a_landmark_is_false_for_exactly_bay_cape_island_power_plant_generic_and_unknown) {
    std::set<int> none;
    for (uint8_t c : kPoiCategoryValues)
        if (!names_a_landmark(c)) none.insert(c);
    CHECK(none == kNoLandmark);
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::BAY)));
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::CAPE)));
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::ISLAND)));
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::POWER_PLANT)));
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::GENERIC_RANK30)));
    CHECK(!names_a_landmark(static_cast<uint8_t>(PoiCategory::UNKNOWN)));
    CHECK(names_a_landmark(static_cast<uint8_t>(PoiCategory::BUILDING)));
    CHECK(names_a_landmark(static_cast<uint8_t>(PoiCategory::NATIONAL_PARK)));
}
