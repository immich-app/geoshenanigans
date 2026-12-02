#include "pbf_fixture.h"
#include "tag_columns.h"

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

TEST(interpolation_splits_at_member_house_numbers_and_inherits_their_street) {
    Fixture f;
    f.country(49, 13, 51, 16, "Czechia", "CZ");
    f.line({{50, 14}, {50, 14.09}}, {{"highway", "residential"}, {"name", "Karlova"}});
    f.line({{50, 14}, {50, 14.02}, {50, 14.04}}, {{"addr:interpolation", "3"}});
    auto& refs = f.ways.back().refs;
    for (auto [id, number] : std::vector<std::pair<int64_t, std::string>>{{refs[0], "1"}, {refs[1], "25"}, {refs[2], "10"}}) {
        f.nodes[id - 1].tags = {{"addr:housenumber", number}, {"addr:street", "Karlova"}};
    }
    f.line({{50, 14.06}, {50, 14.08}}, {{"addr:street", "Karlova"}, {"addr:interpolation", "alphabetic"}});
    f.nodes[f.ways.back().refs.front() - 1].tags = {{"addr:housenumber", "1"}};
    f.nodes[f.ways.back().refs.back() - 1].tags = {{"addr:housenumber", "15"}};
    auto answers = answers_of(f, "member-interpolation", {{50, 14.01}, {50, 14.029}, {50, 14.07}});
    REQUIRE(answers.size() == 3);
    CHECK(names(answers[0], "house_number", "13"));
    CHECK(names(answers[1], "house_number", "19"));
    CHECK(answers[2].find("\"house_number\"") == std::string::npos);
}

TEST(split_interpolation_rows_keep_the_ways_own_or_inherited_address_tags) {
    Fixture f;
    f.country(49, 13, 51, 16, "Czechia", "CZ");
    for (const bool own : {false, true}) {
        Tags tags{{"addr:interpolation", "2"}};
        if (own) tags.emplace_back("addr:place", "Upper Meadow");
        const double lat = own ? 50.1 : 50.0;
        f.line({{lat, 14}, {lat, 14.02}, {lat, 14.04}}, tags);
        const auto& refs = f.ways.back().refs;
        for (size_t i = 0; i < refs.size(); ++i)
            f.nodes[refs[i] - 1].tags = {{"addr:housenumber", std::to_string(i * 10 + 1)}, {"addr:place", "Lower Meadow"}};
    }
    const ScratchDir root("interpolation-address-tags");
    const auto pbf = root.path() + "/fixture.pbf", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality", "--host-data"},
                        root.path() + "/build.log"));
    std::string payload;
    for (const auto& row : search_files::read_blob(out + "/planet/full/interp_tags.host")) payload += row + '\n';
    for (const auto* place : {"Lower Meadow", "Upper Meadow"}) {
        const std::string tag = std::string("addr:place\x1f") + place;
        const auto first = payload.find(tag);
        REQUIRE(first != std::string::npos);
        const auto second = payload.find(tag, first + tag.size());
        REQUIRE(second != std::string::npos);
        CHECK(payload.find(tag, second + tag.size()) == std::string::npos);
    }
}

TEST(a_tiger_range_keeps_its_csv_numbers_when_an_osm_address_shares_an_endpoint) {
    Fixture f;
    f.country(29, -99, 31, -97, "United States", "US");
    f.line({{30, -98}, {30, -97.98}}, {{"highway", "residential"}, {"name", "Mill Road"}});
    f.node(30, -98, {{"addr:housenumber", "902"}, {"addr:street", "Mill Road"}});
    const auto answers = answers_of(f, "tiger-endpoint", {{30, -97.99}},
        {{"48001.csv", "from;to;interpolation;street;city;state;postcode;geometry\n"
                       "2;102;even;Mill Road;;TX;;LINESTRING(-98 30,-97.98 30)\n"}},
        {"--tiger-data", "{dir}"});
    REQUIRE(answers.size() == 1);
    CHECK(names(answers[0], "house_number", "52"));
}

TEST(only_a_single_ring_address_relation_covers_its_distant_interior) {
    for (bool with_hole : {false, true}) {
        Fixture f;
        f.country(49, 13, 51, 16, "Czechia", "CZ");
        const auto outer = f.square(49.998, 14, 50.002, 14.006);
        const auto inner = f.square(49.999, 14.0014, 50.001, 14.0024);
        std::vector<std::tuple<OsmType, int64_t, std::string>> holes;
        if (with_hole) holes.emplace_back(OsmType::Way, inner, "inner");
        f.relation({{"type", "multipolygon"}, {"building", "yes"}, {"addr:housenumber", "17"},
                    {"addr:street", "Karlova"}}, {outer}, holes);
        // The point is inside the shell, 171 m from its centre. The
        // default 130 m reach can select the solid building only by its outline.
        const auto answers = answers_of(f, "relation-footprint", {{49.9988, 14.0045}});
        REQUIRE(answers.size() == 1);
        CHECK(names(answers[0], "house_number", "17") == !with_hole);
    }
}

TEST(osm_sections_use_the_numbered_nodes_postcodes_in_way_order) {
    Fixture f;
    f.country(51, 3, 53, 6, "Netherlands", "NL");
    f.line({{52, 4}, {52, 4.08}}, {{"highway", "residential"}, {"name", "Venus"}});
    f.line({{52, 4}, {52, 4.02}, {52, 4.04}, {52, 4.06}, {52, 4.08}},
           {{"addr:street", "Venus"}, {"addr:interpolation", "all"}});
    const auto& refs = f.ways.back().refs;
    for (size_t i = 0; i < refs.size(); ++i) {
        f.nodes[refs[i] - 1].tags = {{"addr:housenumber", std::to_string(90 - 20 * i)}, {"addr:street", "Venus"}};
    }
    f.nodes[refs[0] - 1].tags.emplace_back("addr:postcode", "2675lp");
    f.nodes[refs[1] - 1].tags.emplace_back("addr:postcode", "2675ln");
    f.nodes[refs[4] - 1].tags.emplace_back("addr:postcode", "2675kr");
    auto answers = answers_of(f, "section-postcodes", {{52, 4.01}, {52, 4.03}, {52, 4.05}, {52, 4.07}});
    REQUIRE(answers.size() == 4);
    for (size_t i = 0; i < answers.size(); ++i)
        CHECK(names(answers[i], "house_number", std::to_string(80 - 20 * i)));
    CHECK(names(answers[0], "postcode", "2675 LP"));
    CHECK(names(answers[1], "postcode", "2675 LN"));
    CHECK(names(answers[2], "postcode", "2675 LN"));
    CHECK(names(answers[3], "postcode", "2675 KR"));
}
