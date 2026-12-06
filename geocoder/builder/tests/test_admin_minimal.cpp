// Unit tests for admin_minimal_keeps (admin_rank_config.h): which admin
// polygons the smallest set carries, by the field each fills once ranked; and
// mode_keeps_place: which place nodes each mode dir carries.
#include "admin_rank_config.h"

#include "test_framework.h"

namespace {
uint8_t pt(AdminPlaceType t) { return static_cast<uint8_t>(t); }
}

TEST(admin_minimal_keeps_boundaries_of_levels_2_to_8_down_to_the_city) {
    for (uint8_t level = 3; level <= 8; level++)
        for (uint8_t rank = 1; rank <= 17; rank++) CHECK(admin_minimal_keeps(level, 0, rank));
    // A country whatever its rank.
    CHECK(admin_minimal_keeps(2, 0, 4));
    CHECK(admin_minimal_keeps(2, 0, 0));
    CHECK(!admin_minimal_keeps(POSTAL_AREA_LEVEL, 0, 0));
}

TEST(admin_minimal_leaves_out_the_polygons_below_a_city_at_any_level) {
    // A level-8 suburb: Indonesia's desa (20 by its level), a boundary labelled by its suburb
    // node; a Russian city district (18), Seoul's dong (rank 20 at level 7).
    CHECK(!admin_minimal_keeps(8, 0, 20));
    CHECK(!admin_minimal_keeps(8, pt(AdminPlaceType::SUBURB), 20));
    CHECK(!admin_minimal_keeps(8, pt(AdminPlaceType::SUBURB), 16));
    CHECK(!admin_minimal_keeps(8, 0, 18));
    CHECK(!admin_minimal_keeps(7, 0, 20));
    CHECK(!admin_minimal_keeps(6, 0, 19));
    for (AdminPlaceType t : {AdminPlaceType::SUBURB, AdminPlaceType::NEIGHBOURHOOD, AdminPlaceType::QUARTER,
                             AdminPlaceType::BOROUGH}) {
        CHECK(!admin_minimal_keeps(6, pt(t), 18));
        CHECK(!admin_minimal_keeps(15, pt(t), 20));
    }
    // A neighbourhood and a city block by their ranks.
    CHECK(!admin_minimal_keeps(8, 0, 22));
    CHECK(!admin_minimal_keeps(8, 0, 24));
    CHECK(fills_sub_city_field(0, 25));
    CHECK(!fills_sub_city_field(0, 17));
    CHECK(!fills_sub_city_field(pt(AdminPlaceType::DISTRICT), 18));
}

TEST(admin_minimal_keeps_settlement_labels_at_any_rank) {
    // A level-8 boundary linked to its town or city node lifted to 18 by the city round it (as
    // Shinjuku and Gongshu District are their answers' city): its answers' town or city.
    CHECK(admin_minimal_keeps(8, pt(AdminPlaceType::CITY), 18));
    CHECK(admin_minimal_keeps(8, pt(AdminPlaceType::TOWN), 18));
    CHECK(admin_minimal_keeps(6, pt(AdminPlaceType::VILLAGE), 20));
    CHECK(admin_minimal_keeps(6, pt(AdminPlaceType::MUNICIPALITY), 18));  // Russia's and Indonesia's
    CHECK(admin_minimal_keeps(8, pt(AdminPlaceType::HAMLET), 20));
    CHECK(admin_minimal_keeps(8, pt(AdminPlaceType::CITY), 24));
    // A district label is no field below a city.
    CHECK(admin_minimal_keeps(7, pt(AdminPlaceType::DISTRICT), 18));
}

TEST(admin_minimal_leaves_out_polygons_in_no_answer) {
    // Rank 0 (a level its country leaves unranked, a boundary repeating its parent) and past 24
    // (in an answer only beside a street), whatever the label.
    CHECK(!admin_minimal_keeps(6, 0, 0));
    CHECK(!admin_minimal_keeps(4, pt(AdminPlaceType::STATE), 0));
    CHECK(!admin_minimal_keeps(8, pt(AdminPlaceType::CITY), 0));
    CHECK(!admin_minimal_keeps(8, pt(AdminPlaceType::LOCALITY), 25));
    CHECK(!admin_minimal_keeps(8, pt(AdminPlaceType::VILLAGE), 26));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::COUNTY), 0));  // a county area in Canada or Germany
}

TEST(admin_minimal_admits_the_settlements_of_levels_9_to_12_of_rank_16_or_coarser) {
    // A level-10 boundary linked to its town node (Winsford), a Dutch woonplaats (16 by its level,
    // Driemond), a Belgian deelgemeente of level 9, a municipality of rank 14.
    CHECK(admin_minimal_keeps(10, pt(AdminPlaceType::TOWN), 16));
    CHECK(admin_minimal_keeps(10, 0, 16));
    CHECK(admin_minimal_keeps(9, 0, 16));
    CHECK(admin_minimal_keeps(11, pt(AdminPlaceType::VILLAGE), 16));
    CHECK(admin_minimal_keeps(12, pt(AdminPlaceType::CITY), 12));
    CHECK(admin_minimal_keeps(9, 0, 14));
    CHECK(admin_minimal_keeps(9, pt(AdminPlaceType::MUNICIPALITY), 15));
    // Finer than 16, or no settlement.
    CHECK(!admin_minimal_keeps(10, pt(AdminPlaceType::TOWN), 18));
    CHECK(!admin_minimal_keeps(10, 0, 17));
    CHECK(!admin_minimal_keeps(10, 0, 20));
    CHECK(!admin_minimal_keeps(9, 0, 18));
    CHECK(!admin_minimal_keeps(10, pt(AdminPlaceType::HAMLET), 16));
    CHECK(!admin_minimal_keeps(9, pt(AdminPlaceType::COUNTY), 12));
    CHECK(!admin_minimal_keeps(9, 0, 12));  // a county by its rank
    CHECK(!admin_minimal_keeps(10, pt(AdminPlaceType::SUBURB), 16));
    CHECK(!admin_minimal_keeps(13, pt(AdminPlaceType::TOWN), 16));
    CHECK(fills_settlement_field(0, 14) && fills_settlement_field(0, 17));
    CHECK(!fills_settlement_field(0, 13) && !fills_settlement_field(0, 18));
}

TEST(admin_minimal_keeps_place_areas_down_to_rank_16) {
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::CITY), 16));  // Singapore R17140517
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::TOWN), 16));
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::TOWN), 20));  // Weesp, a suburb area its town node labels
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::VILLAGE), 18));  // inside a city of 16
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::MUNICIPALITY), 14));
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::COUNTY), 12));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::HAMLET), 20));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::REGION), 6));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::NONE), 16));
    // place=province ranks 10 in Spain and 12 in Saudi Arabia, 0 elsewhere, where the server
    // leaves it out of addresses.
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::PROVINCE), 10));
    CHECK(admin_minimal_keeps(15, pt(AdminPlaceType::PROVINCE), 12));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::PROVINCE), 0));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::STATE), 8));
}

TEST(place_areas_of_rank_0_everywhere_are_no_address_areas) {
    CHECK(is_address_place_type(AdminPlaceType::CITY));
    CHECK(is_address_place_type(AdminPlaceType::COUNTY));
    CHECK(is_address_place_type(AdminPlaceType::NEIGHBOURHOOD));
    CHECK(!is_address_place_type(AdminPlaceType::STATE));
    CHECK(!is_address_place_type(AdminPlaceType::REGION));  // e.g. Mashriq
    CHECK(!is_address_place_type(AdminPlaceType::NONE));
    // place=province ranks 10 in Spain and 12 in Saudi Arabia.
    CHECK(is_address_place_type(AdminPlaceType::PROVINCE));
}

TEST(place_area_ranks_follow_the_country_levels) {
    const uint16_t ca = pack_country_code('C', 'A'), de = pack_country_code('D', 'E'), es = pack_country_code('E', 'S');
    const uint16_t sa = pack_country_code('S', 'A'), ru = pack_country_code('R', 'U'), gb = pack_country_code('G', 'B');
    CHECK_EQ(place_area_rank_address(ca, pt(AdminPlaceType::COUNTY)), uint8_t(0));
    CHECK_EQ(place_area_rank_address(de, pt(AdminPlaceType::COUNTY)), uint8_t(0));
    CHECK_EQ(place_area_rank_address(de, pt(AdminPlaceType::REGION)), uint8_t(0));
    CHECK_EQ(place_area_rank_address(es, pt(AdminPlaceType::PROVINCE)), uint8_t(10));
    CHECK_EQ(place_area_rank_address(sa, pt(AdminPlaceType::PROVINCE)), uint8_t(12));
    CHECK_EQ(place_area_rank_address(sa, pt(AdminPlaceType::MUNICIPALITY)), uint8_t(18));
    CHECK_EQ(place_area_rank_address(ru, pt(AdminPlaceType::MUNICIPALITY)), uint8_t(18));
    CHECK_EQ(place_area_rank_address(gb, pt(AdminPlaceType::COUNTY)), uint8_t(12));
    CHECK_EQ(place_area_rank_address(gb, pt(AdminPlaceType::PROVINCE)), uint8_t(0));
    CHECK_EQ(place_area_rank_address(0, pt(AdminPlaceType::CITY)), uint8_t(16));
    // A boundary's is its level's.
    CHECK_EQ(polygon_ranks(pack_country_code('A', 'U'), 6, PlaceValue::MUNICIPALITY).address, uint8_t(0));
    CHECK_EQ(polygon_ranks(gb, 6, PlaceValue::NONE).address, uint8_t(12));
    CHECK_EQ(polygon_ranks(ca, 15, PlaceValue::COUNTY).address, uint8_t(0));
}

TEST(place_values_rank_as_address_levels_place_entries) {
    // Every value of the file's place entries, a country's first, the others by its "" entry.
    const uint16_t es = pack_country_code('E', 'S'), de = pack_country_code('D', 'E'), fr = pack_country_code('F', 'R');
    CHECK(place_value_ranks(fr, place_value_of("locality")) == (PlaceRanks{25, 25}));
    CHECK(place_value_ranks(fr, place_value_of("isolated_dwelling")) == (PlaceRanks{22, 25}));
    CHECK(place_value_ranks(fr, place_value_of("farm")) == (PlaceRanks{22, 25}));
    CHECK(place_value_ranks(fr, place_value_of("croft")) == (PlaceRanks{20, 20}));
    CHECK(place_value_ranks(fr, place_value_of("allotments")) == (PlaceRanks{22, 22}));
    CHECK(place_value_ranks(fr, place_value_of("island")) == (PlaceRanks{17, 0}));
    CHECK(place_value_ranks(fr, place_value_of("houses")) == (PlaceRanks{28, 0}));
    CHECK(place_value_ranks(fr, place_value_of("house")) == (PlaceRanks{30, 30}));
    CHECK(place_value_ranks(es, place_value_of("civil_parish")) == (PlaceRanks{18, 18}));
    CHECK(place_value_ranks(fr, place_value_of("civil_parish")) == (PlaceRanks{22, 0}));
    CHECK(place_value_ranks(de, place_value_of("region")) == (PlaceRanks{10, 0}));
    CHECK(place_value_ranks(fr, place_value_of("subdistrict")) == (PlaceRanks{22, 0}));
    CHECK(place_value_of("subdistrict") == PlaceValue::OTHER);
    CHECK(place_value_of("") == PlaceValue::NONE);
    CHECK(place_value_of(nullptr) == PlaceValue::NONE);
    // The 15 that label polygons, and back: a locality's too, whose polygons rank 25.
    size_t labels = 0;
    for (int v = 0; v <= static_cast<int>(PlaceValue::CIVIL_PARISH); v++) {
        const AdminPlaceType t = place_label_of(static_cast<PlaceValue>(v));
        if (t == AdminPlaceType::NONE) continue;
        labels++;
        CHECK(place_value_of(t) == static_cast<PlaceValue>(v));
        CHECK(place_ranks(fr, pt(t)) == place_value_ranks(fr, static_cast<PlaceValue>(v)));
    }
    CHECK_EQ(labels, size_t(15));
    CHECK(place_label_of(PlaceValue::LOCALITY) == AdminPlaceType::LOCALITY);
    CHECK(place_ranks(fr, pt(AdminPlaceType::LOCALITY)) == (PlaceRanks{25, 25}));
    CHECK(!admin_minimal_keeps(15, pt(AdminPlaceType::LOCALITY), 25));
}

TEST(place_area_ranks_follow_address_levels) {
    CHECK_EQ(place_area_rank_address(pt(AdminPlaceType::CITY)), uint8_t(16));
    CHECK_EQ(place_area_rank_address(pt(AdminPlaceType::QUARTER)), uint8_t(22));
    CHECK_EQ(place_area_rank_address(pt(AdminPlaceType::NEIGHBOURHOOD)), uint8_t(24));
    CHECK_EQ(place_area_rank_address(pt(AdminPlaceType::STATE)), uint8_t(0));
}

TEST(boundary_ranks_follow_the_country_levels) {
    // Nominatim's address-levels.json: Slovakia has no levels of its own (since 2026-05-02), and
    // Brazil's administrative5 to 7 rank 0 (since 5.3.0); Australia's administrative6 too.
    const uint16_t sk = pack_country_code('S', 'K'), br = pack_country_code('B', 'R');
    for (uint8_t level = 2; level <= 10; level++)
        CHECK_EQ(admin_rank_address(sk, level), uint8_t(level * 2));
    CHECK_EQ(admin_rank_address(br, 4), uint8_t(8));
    for (uint8_t level = 5; level <= 7; level++) CHECK_EQ(admin_rank_address(br, level), uint8_t(0));
    CHECK_EQ(admin_rank_address(br, 8), uint8_t(16));
    CHECK_EQ(admin_rank_address(pack_country_code('A', 'U'), 6), uint8_t(0));
}

TEST(the_admin_mode_leaves_out_the_visible_places_of_the_address_modes_alone) {
    auto type = [](PlaceType t) { return static_cast<uint8_t>(t); };
    for (PlaceType t : {PlaceType::LOCALITY, PlaceType::ISOLATED_DWELLING, PlaceType::FARM, PlaceType::SQUARE,
                        PlaceType::BOROUGH}) {
        CHECK(mode_keeps_place(IndexMode::Full, type(t)));
        CHECK(mode_keeps_place(IndexMode::NoAddresses, type(t)));
        CHECK(!mode_keeps_place(IndexMode::AdminOnly, type(t)));
    }
    for (PlaceType t : {PlaceType::CITY, PlaceType::TOWN, PlaceType::VILLAGE, PlaceType::SUBURB, PlaceType::HAMLET,
                        PlaceType::NEIGHBOURHOOD, PlaceType::QUARTER})
        for (IndexMode mode : {IndexMode::Full, IndexMode::NoAddresses, IndexMode::AdminOnly})
            CHECK(mode_keeps_place(mode, type(t)));
}
