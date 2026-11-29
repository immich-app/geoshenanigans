#include "pbf_fixture.h"

TEST(addresses_use_the_house_then_street_then_conscription_number) {
    Fixture f;
    f.country(49, 13, 51, 16, "Czechia", "CZ");
    f.line({{50, 14}, {50, 14.1}}, {{"highway", "residential"}, {"name", "Karlova"}});
    f.node(50, 14.01, {{"addr:street", "Karlova"}, {"addr:conscriptionnumber", "699"}});
    f.square(50, 14.02, 50.0001, 14.0201, {{"addr:street", "Karlova"}, {"addr:streetnumber", "30"}});
    f.node(50, 14.03, {{"addr:streetnumber", "31"}, {"addr:conscriptionnumber", "700"}});
    f.node(50, 14.04, {{"addr:housenumber", "701/32"}, {"addr:streetnumber", "32"}, {"addr:conscriptionnumber", "701"}});
    f.area(50, 14.05, 50.001, 14.051, {{"type", "multipolygon"}, {"tourism", "museum"}, {"name", "Castle"},
                                       {"addr:street", "Karlova"}, {"addr:conscriptionnumber", "702"}});
    auto answers = answers_of(f, "address-numbers", {{50, 14.01}, {50, 14.02}, {50, 14.03},
                                                      {50, 14.04}, {50.0005, 14.0505}});
    REQUIRE(answers.size() == 5);
    CHECK(names(answers[0], "house_number", "699"));
    CHECK(names(answers[1], "house_number", "30"));
    CHECK(names(answers[2], "house_number", "31"));
    CHECK(names(answers[3], "house_number", "701/32"));
    CHECK(names(answers[4], "house_number", "702"));
}

TEST(a_numbered_multipolygon_has_an_address_without_a_named_poi) {
    Fixture f;
    f.country(49, 13, 51, 16, "Czechia", "CZ");
    f.line({{50, 14}, {50, 14.1}}, {{"highway", "residential"}, {"name", "Karlova"}});
    const auto inner = f.square(49.999, 14.015, 50.001, 14.025);
    f.area(49.998, 14.01, 50.002, 14.04,
           {{"type", "multipolygon"}, {"building", "yes"}, {"addr:housenumber", "17"},
            {"addr:street", "Karlova"}, {"addr:postcode", "11000"}}, {{OsmType::Way, inner, "inner"}});
    f.area(49.9999, 14.05, 50.0001, 14.0502,
           {{"type", "multipolygon"}, {"tourism", "museum"}, {"addr:housenumber", "21"}, {"addr:street", "Karlova"}});
    f.area(49.9999, 14.07, 50.0001, 14.0702,
           {{"type", "route"}, {"addr:housenumber", "25"}, {"addr:street", "Karlova"}});
    auto answers = answers_of(f, "multipolygon-addresses", {{50, 14.0325}, {50, 14.02}, {50, 14.0501}, {50, 14.0701}});
    REQUIRE(answers.size() == 4);
    CHECK(names(answers[0], "house_number", "17"));
    CHECK(names(answers[0], "road", "Karlova"));
    CHECK(!names(answers[1], "house_number", "17"));
    CHECK(names(answers[2], "house_number", "21"));
    CHECK(!names(answers[3], "house_number", "25"));
}
