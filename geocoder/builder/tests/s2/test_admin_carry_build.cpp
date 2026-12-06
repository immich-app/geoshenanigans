// build-index's admin carry-over (admin_carry.h): a boundary that had
// polygons in the previous build and builds none today keeps them, so a day
// whose only change is a broken boundary writes the previous day's dirs file
// for file, and the day it is fixed writes them as if it never broke. The
// build lists what it carried and lost in carried.json and its ADMIN_CHECK
// lines (a carried state with the country it lies in), and its carry record
// counts the builds in a row that carried each
// boundary from the date it was first carried. Without a previous build, its
// record or one of the same assembly version, nothing is carried and the
// broken boundaries are lost; a boundary no longer in the data is lost
// whatever.
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "admin_carry.h"
#include "pbf_test_objects.h"
#include "place_claims.h"
#include "scratch_dir.h"
#include "test_framework.h"
#include "tool_runs.h"
#include "types.h"

namespace fs = std::filesystem;

namespace {

TestObject node(int64_t id, int32_t lat, int32_t lon, std::vector<std::pair<std::string, std::string>> tags = {}) {
    TestObject o;
    o.type = OsmType::Node;
    o.id = id;
    o.lat = lat;
    o.lon = lon;
    o.tags = std::move(tags);
    return o;
}

TestObject way(int64_t id, std::vector<int64_t> refs, std::vector<std::pair<std::string, std::string>> tags = {}) {
    TestObject o;
    o.type = OsmType::Way;
    o.id = id;
    o.refs = std::move(refs);
    o.tags = std::move(tags);
    return o;
}

TestObject boundary(int64_t id, int level, const std::string& name, const std::vector<int64_t>& outer) {
    TestObject o;
    o.type = OsmType::Relation;
    o.id = id;
    o.tags = {{"admin_level", std::to_string(level)}, {"boundary", "administrative"}, {"name", name},
              {"type", "boundary"}};
    if (level == 2) o.tags.push_back({"ISO3166-1:alpha2", "CH"});
    for (int64_t w : outer) o.members.emplace_back(OsmType::Way, w, "outer");
    return o;
}

// The day's data. A country of 2 x 2 municipalities near Zurich, a region
// over them all, a village of a closed way in the fourth municipality, a city
// and a street. Broken: the way along the first municipality's south edge
// (also the country's and the region's) is gone though its relations still
// list it, and the village's way no longer closes. `gone`: relations left out;
// `bare`: relations kept, with their tags, but no member.
enum class Day { Whole, Broken };

std::vector<TestObject> data_of(Day day, std::set<int64_t> gone = {}, std::set<int64_t> bare = {}) {
    const int32_t lat0 = 470000000, lng0 = 80000000, side = 1000000;
    std::vector<TestObject> objects;
    auto corner = [](int r, int c) { return int64_t(1 + 3 * r + c); };
    for (int r = 0; r <= 2; r++)
        for (int c = 0; c <= 2; c++) objects.push_back(node(corner(r, c), lat0 + r * side, lng0 + c * side));
    int64_t next_node = 100;
    auto edge = [&](int64_t id, int64_t from, int64_t to, int32_t lat_a, int32_t lng_a, int32_t lat_b, int32_t lng_b) {
        std::vector<int64_t> refs = {from};
        for (int k = 1; k <= 5; k++) {
            const int32_t off = ((k * 7 + int(id)) % 5 - 2) * 1000;
            const int32_t lat = lat_a + (lat_b - lat_a) / 6 * k + (lat_a == lat_b ? off : 0);
            const int32_t lng = lng_a + (lng_b - lng_a) / 6 * k + (lng_a == lng_b ? off : 0);
            objects.push_back(node(next_node, lat, lng));
            refs.push_back(next_node++);
        }
        refs.push_back(to);
        if (!(day == Day::Broken && id == 1000)) objects.push_back(way(id, refs));
    };
    auto across = [](int r, int c) { return int64_t(1000 + 2 * r + c); };
    auto upward = [](int r, int c) { return int64_t(2000 + 3 * r + c); };
    for (int r = 0; r <= 2; r++)
        for (int c = 0; c < 2; c++)
            edge(across(r, c), corner(r, c), corner(r, c + 1), lat0 + r * side, lng0 + c * side, lat0 + r * side,
                 lng0 + (c + 1) * side);
    for (int r = 0; r < 2; r++)
        for (int c = 0; c <= 2; c++)
            edge(upward(r, c), corner(r, c), corner(r + 1, c), lat0 + r * side, lng0 + c * side, lat0 + (r + 1) * side,
                 lng0 + c * side);
    // The village: a square in the fourth municipality, its way open when broken.
    for (int k = 0; k < 5; k++) {
        const int32_t lat = lat0 + (k == 1 || k == 2 ? 1800000 : 1700000) + (k == 4 ? 30000 : 0);
        const int32_t lng = lng0 + (k == 2 || k == 3 ? 1800000 : 1700000);
        objects.push_back(node(500 + k, lat, lng));
    }
    objects.push_back(way(3000, {500, 501, 502, 503, day == Day::Broken ? 504 : 500},
                          {{"admin_level", "8"}, {"boundary", "administrative"}, {"name", "Weiler"}}));
    objects.push_back(node(900, lat0 + 1500000, lng0 + 1500000, {{"name", "Testville"}, {"place", "city"}}));
    objects.push_back(node(950, lat0 + 1400000, lng0 + 1400000));
    objects.push_back(node(951, lat0 + 1400000, lng0 + 1600000));
    objects.push_back(way(4000, {950, 951}, {{"highway", "residential"}, {"name", "Teststrasse"}}));
    for (int r = 0; r < 2; r++)
        for (int c = 0; c < 2; c++)
            objects.push_back(boundary(10 + 2 * r + c, 8, "Gemeinde " + std::to_string(2 * r + c),
                                       {across(r, c), upward(r, c + 1), across(r + 1, c), upward(r, c)}));
    const std::vector<int64_t> rim = {across(0, 0), across(0, 1), upward(0, 2), upward(1, 2),
                                      across(2, 1), across(2, 0), upward(1, 0), upward(0, 0)};
    objects.push_back(boundary(30, 4, "Kanton", rim));
    objects.push_back(boundary(40, 2, "Testland", rim));
    objects.erase(std::remove_if(objects.begin(), objects.end(),
                                 [&](const TestObject& o) { return o.type == OsmType::Relation && gone.count(o.id); }),
                  objects.end());
    for (TestObject& o : objects)
        if (o.type == OsmType::Relation && bare.count(o.id)) o.members.clear();
    std::stable_sort(objects.begin(), objects.end(), [](const TestObject& a, const TestObject& b) {
        return a.type != b.type ? a.type < b.type : a.id < b.id;
    });
    return objects;
}

std::vector<char> bytes_of(const fs::path& p) {
    std::ifstream f(p, std::ios::binary);
    return std::vector<char>(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
}

std::string text_of(const fs::path& p) {
    const std::vector<char> b = bytes_of(p);
    return std::string(b.begin(), b.end());
}

// Every file under dir by its path there, but the carry's own two and the
// arc fallback sidecars (a carried ring has no member ways, so an arc of
// carried rings alone has no way set).
std::map<std::string, std::vector<char>> dirs_of(const std::string& dir) {
    std::map<std::string, std::vector<char>> files;
    for (const auto& e : fs::recursive_directory_iterator(dir)) {
        if (!e.is_regular_file()) continue;
        const std::string name = fs::relative(e.path(), dir).string();
        const std::string file = e.path().filename().string();
        if (name == admin_carry::kRecordFile || name == admin_carry::kReportFile || file == "arc_index.fallback.osm_ids")
            continue;
        files[name] = bytes_of(e.path());
    }
    return files;
}

struct Builds {
    const ScratchDir root{"admin-carry-build"};
    std::map<std::string, std::string> pbfs;
    int runs = 0;

    std::string pbf(Day day, const std::set<int64_t>& gone = {}, const std::set<int64_t>& bare = {}) {
        std::string name = root.path() + "/day" + std::to_string(int(day));
        for (int64_t id : gone) name += "-g" + std::to_string(id);
        for (int64_t id : bare) name += "-b" + std::to_string(id);
        name += ".osm.pbf";
        if (!pbfs.count(name)) {
            write_test_pbf(name, data_of(day, gone, bare), 1000);
            pbfs[name] = name;
        }
        return name;
    }
    // A build of pbf into out, its log beside it; true when it exits 0.
    bool build(const std::string& pbf, const std::string& out, std::vector<std::string> extra) {
        std::vector<std::string> words = {GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"};
        words.insert(words.end(), extra.begin(), extra.end());
        return gctest::run(words, out + ".log");
    }
    std::string out(const std::string& name) const { return root.path() + "/" + name; }
};

// The ADMIN_CHECK lines of a build's log.
std::vector<std::string> check_lines(const std::string& log) {
    std::vector<std::string> out;
    std::ifstream f(log);
    for (std::string line; std::getline(f, line);)
        if (line.rfind("ADMIN_CHECK ", 0) == 0) out.push_back(line);
    return out;
}

bool has_line(const std::vector<std::string>& lines, const std::string& prefix) {
    return std::any_of(lines.begin(), lines.end(), [&](const std::string& l) { return l.rfind(prefix, 0) == 0; });
}

bool contains(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

const uint64_t kGemeinde0 = relation_boundary_id(10), kKanton = relation_boundary_id(30),
               kTestland = relation_boundary_id(40), kWeiler = way_boundary_id(3000);

}  // namespace

TEST(a_broken_boundary_keeps_the_previous_builds_polygons_until_it_is_fixed) {
    Builds b;
    const std::string one = b.out("one"), two = b.out("two"), three = b.out("three");
    REQUIRE(b.build(b.pbf(Day::Whole), one, {"--build-date", "2026-10-18"}));
    // A first build carries nothing; it lists its level 2 to 4 relations.
    const std::string first = text_of(one + "/carried.json");
    CHECK(contains(first, "\"build_date\": \"2026-10-18\""));
    CHECK(contains(first, "\"carry\": \"off\"") && contains(first, "\"status\": \"off: no previous build\""));
    CHECK(contains(first, "\"previous_known\": false,"));
    CHECK(contains(first, "\"carried\": [],\n  \"lost\": [],"));
    CHECK(contains(first, "{\"id\": 30, \"level\": 4, \"country\": \"\", \"name\": \"Kanton\"}"));
    CHECK(contains(first, "{\"id\": 40, \"level\": 2, \"country\": \"CH\", \"name\": \"Testland\"}"));
    CHECK(!contains(first, "Gemeinde"));  // level 8: not the gate's
    const std::optional<admin_carry::Record> none = admin_carry::read_record(one + "/" + admin_carry::kRecordFile);
    REQUIRE(none);
    CHECK(none->entries.empty() && none->assembly_version == admin_carry::kAssemblyVersion);

    // The next day the south edge's way is gone and the village's way open:
    // the first municipality, the region, the country and the village keep
    // their polygons, and the dirs are the first day's, file for file.
    REQUIRE(b.build(b.pbf(Day::Broken), two, {"--prev-output", one, "--build-date", "2026-10-19"}));
    CHECK(dirs_of(two) == dirs_of(one));
    const std::vector<std::string> lines = check_lines(two + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK carry=on carried=4 lost=0 status=\"on\""));
    // The country a state's tags don't give is the one it lies in: Testland, carried too.
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=relation id=10 level=8 country=CH polygons=1 days=1 "
                          "since=2026-10-19 name=\"Gemeinde 0\""));
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=relation id=30 level=4 country=CH polygons=1 days=1"));
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=relation id=40 level=2 country=CH polygons=1 days=1"));
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=way id=3000 level=8 country=CH polygons=1 days=1 "
                          "since=2026-10-19 name=\"Weiler\""));
    CHECK(has_line(lines, "ADMIN_CHECK level=2 assembled=0 carried=1 lost=0"));
    CHECK(has_line(lines, "ADMIN_CHECK level=8 assembled=3 carried=2 lost=0"));
    const std::string second = text_of(two + "/carried.json");
    CHECK(contains(second, "\"carry\": \"on\"") && contains(second, "\"previous_known\": true,"));
    CHECK(contains(second, "{\"type\": \"relation\", \"id\": 40, \"name\": \"Testland\", \"level\": 2, \"country\": "
                           "\"CH\", \"polygons\": 1, \"carried_since\": \"2026-10-19\", \"days\": 1, \"osm\": "
                           "\"https://www.openstreetmap.org/relation/40\"}"));
    CHECK(contains(second, "\"osm\": \"https://www.openstreetmap.org/way/3000\""));
    CHECK(contains(second, "{\"id\": 40, \"level\": 2, \"country\": \"CH\", \"name\": \"Testland\"}"));
    const std::optional<admin_carry::Record> record = admin_carry::read_record(two + "/" + admin_carry::kRecordFile);
    REQUIRE(record);
    std::vector<uint64_t> carried;
    for (const admin_carry::RecordEntry& e : record->entries) {
        carried.push_back(e.boundary);
        CHECK(e.since == 20261019 && e.builds == 1);
    }
    std::vector<uint64_t> expected = {kGemeinde0, kKanton, kTestland, kWeiler};
    std::sort(expected.begin(), expected.end());
    CHECK(carried == expected);

    // Fixed the day after: nothing carried, and the first day's dirs again.
    REQUIRE(b.build(b.pbf(Day::Whole), three, {"--prev-output", two, "--build-date", "2026-10-20"}));
    CHECK(dirs_of(three) == dirs_of(one));
    CHECK(bytes_of(three + "/planet/quality/exact/arc_index.fallback.osm_ids") ==
          bytes_of(one + "/planet/quality/exact/arc_index.fallback.osm_ids"));
    CHECK(has_line(check_lines(three + ".log"), "ADMIN_CHECK carry=on carried=0 lost=0"));
    const std::optional<admin_carry::Record> after = admin_carry::read_record(three + "/" + admin_carry::kRecordFile);
    REQUIRE(after);
    CHECK(after->entries.empty());
}

TEST(a_boundary_carried_build_after_build_keeps_the_date_first_carried_and_counts_the_builds) {
    Builds b;
    const std::string one = b.out("one"), two = b.out("two"), three = b.out("three"), undated = b.out("undated");
    REQUIRE(b.build(b.pbf(Day::Whole), one, {"--build-date", "2026-10-18"}));
    REQUIRE(b.build(b.pbf(Day::Broken), two, {"--prev-output", one, "--build-date", "2026-10-19"}));
    REQUIRE(b.build(b.pbf(Day::Broken), three, {"--prev-output", two, "--build-date", "2026-10-20"}));
    CHECK(dirs_of(three) == dirs_of(one));
    const std::vector<std::string> lines = check_lines(three + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=relation id=40 level=2 country=CH polygons=1 days=2 "
                          "since=2026-10-19 name=\"Testland\""));
    CHECK(contains(text_of(three + "/carried.json"), "\"carried_since\": \"2026-10-19\", \"days\": 2"));
    // A build without a date counts on; a boundary first carried then has none.
    REQUIRE(b.build(b.pbf(Day::Broken), undated, {"--prev-output", one}));
    CHECK(has_line(check_lines(undated + ".log"),
                   "ADMIN_CHECK state=carried type=relation id=40 level=2 country=CH polygons=1 days=1 since=unknown"));
    const std::string json = text_of(undated + "/carried.json");
    CHECK(contains(json, "\"build_date\": null") && contains(json, "\"carried_since\": null, \"days\": 1"));
}

TEST(without_a_previous_build_or_its_record_of_this_assembly_a_broken_boundary_is_lost_not_carried) {
    Builds b;
    const std::string one = b.out("one"), fresh = b.out("fresh"), bare = b.out("bare"), other = b.out("other");
    REQUIRE(b.build(b.pbf(Day::Whole), one, {"--build-date", "2026-10-18"}));
    // Fresh: the broken boundaries have no polygons, and none is lost (there
    // was no previous build).
    REQUIRE(b.build(b.pbf(Day::Broken), fresh, {"--build-date", "2026-10-19"}));
    CHECK(dirs_of(fresh) != dirs_of(one));
    CHECK(fs::file_size(fresh + "/planet/quality/exact/admin_polygons.bin") <
          fs::file_size(one + "/planet/quality/exact/admin_polygons.bin"));
    CHECK(has_line(check_lines(fresh + ".log"), "ADMIN_CHECK carry=off carried=0 lost=0 status=\"off: no previous build\""));
    CHECK(!contains(text_of(fresh + "/carried.json"), "Testland"));

    // On a previous build without its record: off, and each broken boundary lost.
    const std::string copy = b.out("one-without-record");
    fs::copy(one, copy, fs::copy_options::recursive);
    fs::remove(copy + "/" + admin_carry::kRecordFile);
    REQUIRE(b.build(b.pbf(Day::Broken), bare, {"--prev-output", copy, "--build-date", "2026-10-19"}));
    std::vector<std::string> lines = check_lines(bare + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK carry=off carried=0 lost=4 status=\"off: the previous build has no carry record"));
    CHECK(has_line(lines, "ADMIN_CHECK state=lost type=relation id=40 level=2 country=CH reason=uncarried name=\"Testland\""));
    CHECK(has_line(lines, "ADMIN_CHECK state=lost type=way id=3000 level=8 country=- reason=uncarried name=\"Weiler\""));
    CHECK(has_line(lines, "ADMIN_CHECK level=2 assembled=0 carried=0 lost=1"));
    const std::string json = text_of(bare + "/carried.json");
    CHECK(contains(json, "{\"type\": \"relation\", \"id\": 30, \"name\": \"Kanton\", \"level\": 4, \"country\": \"\", "
                         "\"reason\": \"uncarried\", \"osm\": \"https://www.openstreetmap.org/relation/30\"}"));
    CHECK(!contains(json.substr(json.find("\"boundaries\"")), "Kanton"));

    // A record of another assembly version: the same.
    const std::string older = b.out("one-older");
    fs::copy(one, older, fs::copy_options::recursive);
    admin_carry::Record r;
    r.assembly_version = admin_carry::kAssemblyVersion + 1;
    admin_carry::write_record(older + "/" + admin_carry::kRecordFile, r);
    REQUIRE(b.build(b.pbf(Day::Broken), other, {"--prev-output", older}));
    lines = check_lines(other + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK carry=off carried=0 lost=4 status=\"off: the previous build's carry record is "
                          "of assembly version"));
}

TEST(a_boundary_no_longer_in_the_data_is_lost_with_the_previous_builds_level_and_country) {
    Builds b;
    const std::string one = b.out("one"), two = b.out("two");
    REQUIRE(b.build(b.pbf(Day::Whole), one, {}));
    REQUIRE(b.build(b.pbf(Day::Whole, {13, 40}), two, {"--prev-output", one}));
    const std::vector<std::string> lines = check_lines(two + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK carry=on carried=0 lost=2"));
    CHECK(has_line(lines, "ADMIN_CHECK state=lost type=relation id=13 level=8 country=- reason=gone name=\"\""));
    CHECK(has_line(lines, "ADMIN_CHECK state=lost type=relation id=40 level=2 country=CH reason=gone name=\"\""));
    CHECK(has_line(lines, "ADMIN_CHECK level=2 assembled=0 carried=0 lost=1"));
    CHECK(has_line(lines, "ADMIN_CHECK level=8 assembled=4 carried=0 lost=1"));
}

TEST(a_boundary_left_with_no_way_member_is_carried_not_lost) {
    Builds b;
    const std::string one = b.out("one"), two = b.out("two"), fresh = b.out("fresh");
    REQUIRE(b.build(b.pbf(Day::Whole), one, {"--build-date", "2026-10-18"}));
    // The fourth municipality keeps its tags but loses every member (its ways
    // stay, its neighbours' and the rim's): carried, the dirs the first day's.
    REQUIRE(b.build(b.pbf(Day::Whole, {}, {13}), two, {"--prev-output", one, "--build-date", "2026-10-19"}));
    CHECK(dirs_of(two) == dirs_of(one));
    const std::vector<std::string> lines = check_lines(two + ".log");
    CHECK(has_line(lines, "ADMIN_CHECK carry=on carried=1 lost=0"));
    CHECK(has_line(lines, "ADMIN_CHECK state=carried type=relation id=13 level=8 country=CH polygons=1 days=1 "
                          "since=2026-10-19 name=\"Gemeinde 3\""));
    // With no previous build that had it, such a relation builds nothing, as before.
    REQUIRE(b.build(b.pbf(Day::Whole, {}, {13}), fresh, {"--build-date", "2026-10-19"}));
    CHECK(has_line(check_lines(fresh + ".log"), "ADMIN_CHECK carry=off carried=0 lost=0"));
    CHECK(fs::file_size(fresh + "/planet/quality/exact/admin_polygons.bin") <
          fs::file_size(one + "/planet/quality/exact/admin_polygons.bin"));
}

TEST(a_build_date_that_is_no_date_is_refused) {
    Builds b;
    CHECK(!b.build(b.pbf(Day::Whole), b.out("bad"), {"--build-date", "19-10-2026"}));
    CHECK(contains(text_of(b.out("bad") + ".log"), "--build-date takes a date as YYYY-MM-DD"));
}
