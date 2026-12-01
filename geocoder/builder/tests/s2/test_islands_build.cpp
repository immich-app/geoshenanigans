#include <filesystem>
#include "pbf_fixture.h"

TEST(named_island_polygons_answer_in_size_order_with_holes) {
    Fixture f;
    f.area(8, 20, 9, 21, {{"type", "multipolygon"}, {"place", "archipelago"}, {"name", "Group"}});
    const auto hole = f.square(8.4, 20.4, 8.6, 20.6);
    f.area(8.2, 20.2, 8.8, 20.8, {{"type", "multipolygon"}, {"place", "island"}, {"name", "Ile"}, {"name:en", "Island"}},
           {{OsmType::Way, hole, "inner"}});
    f.square(8.25, 20.25, 8.35, 20.35, {{"place", "islet"}, {"name", "Rock"}});
    f.square(8.28, 20.28, 8.32, 20.32, {{"place", "islet"}});
    f.line({{8.3, 20.29}, {8.31, 20.31}, {8.29, 20.31}}, {{"place", "island"}, {"name", "Open"}});
    const auto answers = answers_of(f, "island-areas", {{8.1,20.1}, {8.23,20.23}, {8.3,20.3}, {8.5,20.5}, {9.1,21.1}});
    REQUIRE(answers.size() == 5);
    const std::vector<std::pair<std::string, std::string>> expected =
        {{"Group","archipelago"}, {"Island","island"}, {"Rock","islet"}, {"Group","archipelago"}};
    for (size_t i = 0; i < expected.size(); ++i)
        CHECK(answers[i].find("\"island\":{\"name\":\"" + expected[i].first + "\",\"class\":\"place\",\"type\":\"" +
                              expected[i].second + "\"") != std::string::npos);
    CHECK(answers.back().find("\"island\":") == std::string::npos);
}

TEST(antarctic_country_uses_only_land_left_of_complete_treaty_coastlines) {
    Fixture f;
    const Tags coast = {{"natural", "coastline"}};
    f.square(-75, 20, -74, 21, coast);
    auto& first = f.ways.back();
    TestObject second = first;
    second.id = f.next_way++;
    second.refs.erase(second.refs.begin(), second.refs.begin() + 2);
    first.refs.resize(3);
    f.ways.push_back(second);
    f.ring({{-74.7,20.3},{-74.3,20.3},{-74.3,20.7},{-74.7,20.7}}, coast);
    f.square(-60.1, 20, -59.9, 21, coast);
    f.line({{-72,20},{-72,21},{-71,21},{-71,20}}, coast);
    f.country(-75.1, 19.9, -74.8, 20.2, "Mapped country", "XX");
    const auto answers = answers_of(f, "antarctic-land", {{-74.9,20.8}, {-74.5,20.5}, {-60.05,20.5},
                                    {-71.5,20.5}, {-75.2,20.5}, {-74.9,20.1}});
    REQUIRE(answers.size() == 6);
    CHECK(names(answers[0], "country", "Antarctica"));
    CHECK(names(answers[0], "country_code", "AQ"));
    CHECK(names(answers[0], "display_name", "Antarctica"));
    for (size_t i = 1; i < 5; ++i) CHECK(answers[i].find("\"country\"") == std::string::npos);
    CHECK(names(answers[5], "country", "Mapped country"));
}

TEST(island_and_country_dirs_patch_through_a_coast_edit_and_an_island_birth) {
    const ScratchDir scratch("land-patch");
    const auto root = scratch.path();
    Fixture f;
    f.square(-75, 20, -74, 21, {{"natural","coastline"}});
    for (const std::string day : {"old", "new"}) {
        if (day == "new") {
            f.nodes.front().lat += 1000;
            f.square(-74.8, 20.2, -74.6, 20.4, {{"place","islet"},{"name","Rock"}});
        }
        const auto pbf = root + "/" + day + ".pbf";
        write_test_pbf(pbf, f.objects(), 1000);
        std::vector<std::string> args = {GEOCODER_BUILD_INDEX_BIN, root + "/" + day, pbf, "--multi-output", "--multi-quality"};
        if (day == "new") args.insert(args.end(), {"--prev-output", root + "/old"});
        REQUIRE(gctest::run(args, root + "/build.log"));
    }
    // The islet born on day two names the location line, with no boundary
    // there: the small presets' island dirs change too.
    const std::vector<std::pair<std::string, std::vector<std::string>>> dirs = {
        {"islands", {"simplified", "exact", "admin-minimal", "admin"}}, {"antarctic-land", {"simplified", "exact"}}};
    for (const auto& [layer, tiers] : dirs) {
        for (const std::string& tier : tiers) {
            const auto path = "/planet/" + layer + "/" + tier;
            if (layer == "islands")
                CHECK(read_file(root + "/old" + path + "/admin_polygons.bin") !=
                      read_file(root + "/new" + path + "/admin_polygons.bin"));
            const auto patch = root + "/" + layer + tier + ".gcpatch";
            const auto out = root + "/patched-" + layer + tier;
            REQUIRE(gctest::run({GEOCODER_DIFF_BIN, root + "/old" + path, root + "/new" + path, "-o", patch}, root + "/diff.log"));
            REQUIRE(gctest::run({GEOCODER_PATCH_BIN, root + "/old" + path, patch, "-o", out}, root + "/patch.log"));
            for (auto& e : std::filesystem::directory_iterator(root + "/new" + path)) {
                if (e.path().extension() == ".osm_ids") continue;
                const auto patched = std::filesystem::path(out) / e.path().filename();
                REQUIRE(std::filesystem::is_regular_file(patched));
                CHECK(read_file(patched.string()) == read_file(e.path().string()));
            }
        }
    }
}

namespace {

// A client's dataset at `at`: the files of each of `dirs` of the build's
// planet dir, and of its island dir `islands` under islands/.
std::string island_dataset(const std::string& planet, const std::vector<std::string>& dirs, const std::string& islands,
                           const std::string& at) {
    namespace fs = std::filesystem;
    fs::create_directories(at + "/islands");
    for (const std::string& dir : dirs)
        for (const auto& e : fs::directory_iterator(planet + "/" + dir))
            if (e.is_regular_file())
                fs::copy_file(e.path(), at + "/" + e.path().filename().string(), fs::copy_options::overwrite_existing);
    for (const auto& e : fs::directory_iterator(planet + "/islands/" + islands))
        if (e.is_regular_file()) fs::copy_file(e.path(), at + "/islands/" + e.path().filename().string());
    return at;
}

bool has_island(const std::string& answer) { return answer.find("\"island\":") != std::string::npos; }

}  // namespace

TEST(the_small_presets_island_dirs_hold_the_islands_that_can_name_the_location_line_in_outlines) {
    // In one country: an island in a city; in a county, one alone, one under
    // a town's node and one under a named glacier, a major POI; and one in a
    // state of its name. Admin-minimal's answers have no place of their own
    // on the lone island and the glacier's, admin's (beside major POIs) on
    // the lone one alone.
    Fixture f;
    f.country(9, 9, 13, 13, "Testland", "XX");
    f.boundary(10, 10, 10.5, 10.5, 8, "Testcity");
    f.square(10.2, 10.2, 10.25, 10.25, {{"place", "island"}, {"name", "City Island"}});
    f.boundary(11, 10, 11.9, 10.9, 6, "Shire");
    f.square(11.1, 10.1, 11.3, 10.3, {{"place", "island"}, {"name", "Lonely Island"}});
    f.square(11.6, 10.1, 11.61, 10.11, {{"place", "island"}, {"name", "Town Island"}});
    f.node(11.605, 10.105, {{"place", "town"}, {"name", "Testtown"}});
    f.square(11.6, 10.6, 11.62, 10.62, {{"place", "island"}, {"name", "Ice Island"}});
    f.square(11.58, 10.58, 11.64, 10.64, {{"natural", "glacier"}, {"name", "Testgletscher"}});
    f.boundary(12, 10, 12.9, 10.9, 4, "Tasmania");
    f.square(12.2, 10.2, 12.4, 10.4, {{"place", "island"}, {"name", "Tasmania"}});
    const ScratchDir root("island-presets");
    const auto pbf = root.path() + "/islands.pbf", log = root.path() + "/build.log", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"}, log));
    // On each island, then 300 m and 3 km off the middle of the lone one's
    // north shore.
    const std::vector<std::pair<double, double>> points = {
        {10.225, 10.225}, {11.2, 10.2}, {11.605, 10.105}, {11.61, 10.61}, {12.3, 10.3}, {11.3027, 10.2}, {11.33, 10.2}};
    const std::string planet = out + "/planet";
    struct Preset {
        std::vector<std::string> dirs;
        std::string islands;
        bool ice;
    };
    for (const Preset& preset : {Preset{{"admin-minimal"}, "admin-minimal", true},
                                 Preset{{"admin", "quality/simplified"}, "admin", false}}) {
        const auto dataset = island_dataset(planet, preset.dirs, preset.islands, root.path() + "/" + preset.islands);
        const auto got = server_answers(dataset, points, root.path() + "/answers-" + preset.islands, log);
        REQUIRE(got.size() == points.size());
        CHECK(!has_island(got[0]));
        CHECK(names(got[1], "name", "Lonely Island"));
        CHECK(got[1].find("\"landmark\":true") != std::string::npos);
        CHECK(!has_island(got[2]));
        CHECK(has_island(got[3]) == preset.ice);
        CHECK(!has_island(got[4]));
        CHECK(names(got[5], "name", "Lonely Island"));
        CHECK(!has_island(got[6]));
    }
    const auto dataset = island_dataset(planet, {"admin", "quality/simplified"}, "simplified", root.path() + "/simplified");
    const auto all = server_answers(dataset, points, root.path() + "/answers-simplified", log);
    REQUIRE(all.size() == points.size());
    const char* everyone[] = {"City Island", "Lonely Island", "Town Island", "Ice Island", "Tasmania"};
    for (size_t i = 0; i < std::size(everyone); i++) CHECK(names(all[i], "name", everyone[i]));
    CHECK(!has_island(all[5]));
}

TEST(island_multipolygon_crossing_the_antimeridian_keeps_its_hole) {
    Fixture f;
    const auto h = f.square(-17.7, 179.8, -17.5, -179.8);
    f.area(-18, 179.6, -17, -179.6, {{"place","island"}, {"type","multipolygon"}, {"name","Seam Island"}},
           {{OsmType::Way, h, "inner"}});
    const auto got = answers_of(f, "island-seam", {{-17.9,179.9}, {-17.9,-179.9}, {-17.6,180}, {-17.9,0}});
    REQUIRE(got.size() == 4);
    CHECK(names(got[0], "name", "Seam Island"));
    CHECK(names(got[1], "name", "Seam Island"));
    CHECK(got[2].find("\"island\":") == std::string::npos);
    CHECK(got[3].find("\"island\":") == std::string::npos);
}

TEST(the_continent_closes_around_the_south_pole) {
    Fixture f;
    f.ring({{-70,160},{-72,70},{-74,-20},{-72,-110}}, {{"natural","coastline"}});
    const auto got = answers_of(f, "antarctic-pole", {{-80,30}, {-89,-179}, {-90,0}, {-80,180}, {-67,75}});
    REQUIRE(got.size() == 5);
    for (size_t i = 0; i < 4; ++i) CHECK(names(got[i], "country_code", "AQ"));
    CHECK(got[4].find("\"country\"") == std::string::npos);
}

static Fixture polar_coast(double bottom, bool mercator_limit) {
    Fixture f;
    f.ring({{-77,180}, {-72,90}, {-70,0}, {-73,-90}, {-77,-180},
            {bottom,-180}, {bottom,0}, {bottom,180}}, {{"natural","coastline"}});
    // The ends of the northern shore are distinct OSM nodes at the same
    // latitude on opposite map edges, joined by a second way.
    auto& shore = f.ways.back();
    TestObject cap = shore;
    cap.id = f.next_way++;
    cap.refs.erase(cap.refs.begin(), cap.refs.begin() + 4);
    shore.refs.resize(5);
    if (mercator_limit) cap.tags.emplace_back("coastline", "bogus");
    f.ways.push_back(std::move(cap));
    return f;
}

TEST(coast_ways_follow_their_nodes_on_both_sides_of_a_mapped_polar_cap) {
    auto f = polar_coast(-90, false);
    const auto got = answers_of(f, "mapped-polar-cap", {{-80,30}, {-89,-179}, {-90,0}, {-80,180}, {-67,75}});
    REQUIRE(got.size() == 5);
    for (size_t i = 0; i < 4; ++i) CHECK(names(got[i], "country_code", "AQ"));
    CHECK(got.back().find("\"country\"") == std::string::npos);
}

TEST(a_mercator_rendering_way_does_not_cut_off_antarctica) {
    auto f = polar_coast(-85.05, true);
    const auto got = answers_of(f, "mercator-limit", {{-90,0}, {-86,179}, {-80,-180}, {-67,75}});
    REQUIRE(got.size() == 4);
    for (size_t i = 0; i < 3; ++i) CHECK(names(got[i], "country_code", "AQ"));
    CHECK(got.back().find("\"country\"") == std::string::npos);
}

TEST(rings_that_close_no_land_at_the_seam_leave_the_mainland_whole) {
    Fixture f;
    const Tags coast = {{"natural", "coastline"}};
    f.ring({{-78,160}, {-78,70}, {-78,-20}, {-78,-110}}, coast);
    // Sea out at sea, and a shore round the pole with its land to the north.
    f.ring({{-70,179.5}, {-70,-179.5}, {-71,-179.5}, {-71,179.5}}, coast);
    f.ring({{-65,-110}, {-65,-20}, {-65,70}, {-65,160}}, coast);
    const ScratchDir root("bad-coastline-seam");
    const auto pbf = root.path() + "/coast.pbf", log = root.path() + "/build.log", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf}, log));
    const auto bytes = read_file(log);
    CHECK(std::string(bytes.begin(), bytes.end()).find("2 orphan holes, 1 seam rings dropped") != std::string::npos);
    const auto got = server_answers(out + "/planet", {{-80,30}, {-70.5,179.75}, {-70.5,-179.75}, {-66,0}},
                                    root.path() + "/answers", log);
    REQUIRE(got.size() == 4);
    CHECK(names(got[0], "country", "Antarctica"));
    for (size_t i = 1; i < got.size(); ++i) CHECK(got[i].find("\"country\"") == std::string::npos);
}

TEST(sea_across_the_seam_inside_the_continent_has_no_country) {
    Fixture f;
    const Tags coast = {{"natural", "coastline"}};
    f.ring({{-70,160}, {-72,70}, {-74,-20}, {-72,-110}}, coast);
    f.ring({{-80,179.5}, {-80,-179.5}, {-81,-179.5}, {-81,179.5}}, coast);
    const auto got = answers_of(f, "seam-sea", {{-80.5,179.75}, {-80.5,-179.75}, {-80.5,179}, {-80.5,-179}, {-85,0}});
    REQUIRE(got.size() == 5);
    for (size_t i = 0; i < 2; ++i) CHECK(got[i].find("\"country\"") == std::string::npos);
    for (size_t i = 2; i < got.size(); ++i) CHECK(names(got[i], "country_code", "AQ"));
}

TEST(an_archipelago_across_both_seams_holds_only_its_islands) {
    Fixture f;
    const auto greenwich = f.square(-17.5, -0.2, -17.3, 0.2);
    f.area(-18, 179.6, -17, -179.6, {{"place","archipelago"}, {"type","multipolygon"}, {"name","Both Seams"}},
           {{OsmType::Way, greenwich, "outer"}});
    const auto got = answers_of(f, "both-seams", {{-17.9,179.9}, {-17.9,-179.9}, {-17.4,0.1}, {-17.4,-0.1},
                                                  {-17.4,90}, {-17.4,-90}, {-17.4,1}, {-17.5,179}});
    REQUIRE(got.size() == 8);
    for (size_t i = 0; i < 4; ++i) CHECK(names(got[i], "name", "Both Seams"));
    for (size_t i = 4; i < got.size(); ++i) CHECK(got[i].find("\"island\":") == std::string::npos);
}

TEST(a_closed_island_across_the_antimeridian_is_cut_and_one_round_the_pole_left_out) {
    Fixture f;
    f.square(-18, 179.6, -17, -179.6, {{"place","island"}, {"name","Seam Way"}});
    f.ring({{-89,0}, {-88,90}, {-89,180}, {-88,-90}}, {{"place","island"}, {"name","Polar"}});
    const ScratchDir root("island-frames");
    const auto pbf = root.path() + "/islands.pbf", log = root.path() + "/build.log", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf}, log));
    const auto bytes = read_file(log);
    CHECK(std::string(bytes.begin(), bytes.end()).find("Islands across the antimeridian: 1 in 1 frames, 1 round a pole left out")
          != std::string::npos);
    const auto got = server_answers(out + "/planet", {{-17.5,179.9}, {-17.5,-179.9}, {-17.5,0}, {-89.5,45}},
                                    root.path() + "/answers", log);
    REQUIRE(got.size() == 4);
    CHECK(names(got[0], "name", "Seam Way"));
    CHECK(names(got[1], "name", "Seam Way"));
    for (size_t i = 2; i < got.size(); ++i) CHECK(got[i].find("\"island\":") == std::string::npos);
}
