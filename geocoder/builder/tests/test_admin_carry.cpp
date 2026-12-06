// admin_carry.h: the carry record, the previous build's polygons decoded
// from its exact tier, what carry rests on, and the report's lines and JSON.
#include "admin_carry.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "admin_arcs.h"
#include "admin_polygon_files.h"
#include "geometry.h"
#include "id_allocator.h"
#include "parsed_data.h"
#include "place_claims.h"
#include "scratch_dir.h"
#include "test_framework.h"

using gctest::refusal_of;
using namespace admin_carry;

namespace {

namespace fs = std::filesystem;
using Ring = std::vector<PackedLocation>;

PackedLocation pt(int32_t lat, int32_t lng) { return {lat, lng}; }

// A closed ring, rotated as the builder stores it.
Ring stored(Ring ring) {
    ring.push_back(ring.front());
    canonicalize_ring_rotation(ring);
    return ring;
}

Ring square(int32_t lat, int32_t lng, int32_t side, bool clockwise = false) {
    Ring r = {pt(lat, lng), pt(lat, lng + side), pt(lat + side, lng + side), pt(lat + side, lng)};
    if (clockwise) std::reverse(r.begin(), r.end());
    return stored(r);
}

struct Polygon {
    uint64_t id;  // admin_osm_ids' entry
    uint8_t level;
    std::vector<Ring> rings;  // outer first
};

// Two relations and a closed way: a country of two polygons (one with a
// hole, its rings wound either way), a state in it sharing its border, and a
// municipality of a way. Their rings share vertices, so their arcs meet at
// junctions.
std::vector<Polygon> fixture() {
    const int32_t s = 1000000;
    const Ring country = stored({pt(0, 0), pt(0, 2 * s), pt(0, 4 * s), pt(4 * s, 4 * s), pt(4 * s, 2 * s), pt(4 * s, 0)});
    return {
        {admin_ring_id(100, 0), 2, {country, square(s, 5 * s / 2, s / 2, true)}},
        {admin_ring_id(100, 2), 2, {square(0, 8 * s, s, true)}},
        {admin_ring_id(200, 0), 4, {stored({pt(0, 0), pt(0, 2 * s), pt(4 * s, 2 * s), pt(4 * s, 0)})}},
        {way_boundary_id(300), 8, {square(3 * s, 3 * s, s / 4)}},
    };
}

// A previous build's root under dir: its exact tier's files and the full
// set's admin_polygons.osm_ids for the polygons, slot by slot (a tombstone at
// `tombstone`), and a carry record of `record` unless none.
void write_previous(const std::string& dir, const std::vector<Polygon>& polygons,
                    const std::optional<Record>& record = Record{}, int tombstone = -1) {
    AdminExactRings store;
    for (const Polygon& p : polygons) store.append(p.rings[0], std::vector<Ring>(p.rings.begin() + 1, p.rings.end()));
    const AdminArcs arcs = build_admin_arcs(store, std::vector<bool>(polygons.size(), true), "", 1);
    const AdminArcBlocks blocks = encode_admin_arcs(arcs, store, 1);
    const std::string exact = dir + "/planet/quality/exact";
    fs::create_directories(exact);
    size_t tier = 0;
    for (size_t t = 0; t < kArcTierCount; t++)
        if (kArcTiers[t].set == ArcSet::Full && !kArcTiers[t].simplifies()) tier = t;
    write_arc_files(exact, blocks.set(ArcSet::Full), blocks.tiers[tier]);
    std::vector<AdminPolygon> records;
    std::vector<uint32_t> polygon_of;
    std::vector<gc::id_alloc::SidecarSlot> slots;
    for (size_t p = 0; p < polygons.size(); p++) {
        if (int(p) == tombstone) {
            AdminPolygon none{};
            none.name_id = NO_DATA;
            records.push_back(none);
            polygon_of.push_back(NO_DATA);
            slots.push_back({0, gc::id_alloc::SLOT_FLAG_TOMBSTONE, 0, 0, 0});
        }
        AdminPolygon r{};
        r.admin_level = polygons[p].level;
        r.country_code = polygons[p].level == 2 ? 0x4152 : 0;  // AR
        records.push_back(r);
        polygon_of.push_back(static_cast<uint32_t>(p));
        slots.push_back({static_cast<uint8_t>(polygons[p].id >> 56), 0, 0, 0, polygons[p].id & 0x00FFFFFFFFFFFFFFull});
    }
    write_ring_files(exact, blocks, tier, records, polygon_of);
    gc::id_alloc::IdAllocator::write_sidecar(exact + "/admin_polygons.osm_ids", slots);
    if (record) write_record(dir + "/" + kRecordFile, *record);
}

std::string text_of(const std::string& path) {
    std::ifstream f(path);
    return std::string(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
}

}  // namespace

TEST(a_carry_record_reads_back_as_written_and_a_bad_one_is_refused) {
    const ScratchDir dir("carry-record");
    const std::string path = dir.path() + "/r.osm_ids";
    CHECK(!read_record(path));  // none there: no record
    Record r;
    r.entries = {{relation_boundary_id(5), 20261019, 2}, {way_boundary_id(7), 0, 1}};
    std::sort(r.entries.begin(), r.entries.end(),
              [](const RecordEntry& a, const RecordEntry& b) { return a.boundary < b.boundary; });
    write_record(path, r);
    const std::optional<Record> back = read_record(path);
    REQUIRE(back);
    CHECK_EQ(back->assembly_version, kAssemblyVersion);
    REQUIRE(back->entries.size() == 2);
    for (size_t i = 0; i < 2; i++) {
        CHECK_EQ(back->entries[i].boundary, r.entries[i].boundary);
        CHECK_EQ(back->entries[i].since, r.entries[i].since);
        CHECK_EQ(back->entries[i].builds, r.entries[i].builds);
    }
    // An empty record (a build that carried nothing) reads back empty.
    write_record(path + ".empty", Record{});
    const std::optional<Record> empty = read_record(path + ".empty");
    REQUIRE(empty);
    CHECK(empty->entries.empty());
    // Out of order: not written.
    Record bad = r;
    std::swap(bad.entries[0], bad.entries[1]);
    CHECK(!refusal_of<std::logic_error>([&] { write_record(path + ".x", bad); }).empty());
    // Cut short, or of another magic: refused.
    fs::resize_file(path, fs::file_size(path) - 3);
    CHECK(refusal_of([&] { read_record(path); }).find("entries") != std::string::npos);
    std::ofstream(path, std::ios::binary) << "not a record at all";
    CHECK(refusal_of([&] { read_record(path); }).find("no carry record") != std::string::npos);
}

TEST(a_build_date_reads_as_yyyymmdd_and_nothing_else_does) {
    CHECK_EQ(parse_date("2026-10-19"), 20261019u);
    CHECK_EQ(format_date(20261019), std::string("2026-10-19"));
    for (const char* bad : {"", "2026-1-19", "20261019", "2026-13-01", "2026-10-00", "2026/10/19", "2026-10-1x"})
        CHECK_EQ(parse_date(bad), 0u);
    // Each month's own length, leap years by the Gregorian rule.
    for (const char* bad : {"2026-02-29", "2026-02-31", "2026-04-31", "2026-06-31", "2026-09-31", "2026-11-31",
                            "1900-02-29", "2100-02-29", "1969-12-31"})
        CHECK_EQ(parse_date(bad), 0u);
    CHECK_EQ(parse_date("2028-02-29"), 20280229u);
    CHECK_EQ(parse_date("2000-02-29"), 20000229u);
    CHECK_EQ(parse_date("2026-04-30"), 20260430u);
    CHECK_EQ(parse_date("2026-12-31"), 20261231u);
}

TEST(a_point_inside_a_ring_lies_on_the_middle_meridian_of_its_box) {
    // A square: the middle meridian, half way between its two crossings.
    const std::optional<PackedLocation> in = point_in_ring({pt(0, 0), pt(0, 100), pt(80, 100), pt(80, 0), pt(0, 0)});
    REQUIRE(in);
    CHECK_EQ(in->lon_e7, 50);
    CHECK_EQ(in->lat_e7, 40);
    // A ring whose box spans nearly the whole int32 range of longitudes (one
    // across the antimeridian, stored as it is): no overflow (UBSan) and the
    // midpoint of the box.
    const Ring wide = {pt(-10000000, -1799000000), pt(-10000000, 1799000000), pt(10000000, 1799000000),
                       pt(10000000, -1799000000), pt(-10000000, -1799000000)};
    const std::optional<PackedLocation> mid = point_in_ring(wide);
    REQUIRE(mid);
    CHECK_EQ(mid->lon_e7, 0);
    CHECK_EQ(mid->lat_e7, 0);
    // Too short to be a ring: none.
    CHECK(!point_in_ring({pt(0, 0), pt(0, 100), pt(0, 0)}));
}

TEST(the_previous_builds_polygons_come_back_exactly_from_its_exact_tier) {
    const ScratchDir prev("carry-decode");
    const std::vector<Polygon> polygons = fixture();
    write_previous(prev.path(), polygons, Record{}, 1);  // a tombstone slot among them
    const Source source(prev.path());
    CHECK(source.on());
    CHECK_EQ(source.status(), std::string("on"));
    CHECK(source.knows_previous());
    // Each boundary's polygons by ring index, every ring as stored, in its
    // own direction and rotation; a hole after its outer ring.
    const std::vector<PrevPolygon> country = source.polygons(relation_boundary_id(100));
    REQUIRE(country.size() == 2);
    CHECK_EQ(country[0].ring_index, 0);
    CHECK_EQ(country[1].ring_index, 2);
    CHECK(country[0].rings == polygons[0].rings);
    CHECK(country[1].rings == polygons[1].rings);
    const std::vector<PrevPolygon> state = source.polygons(relation_boundary_id(200));
    REQUIRE(state.size() == 1);
    CHECK(state[0].rings == polygons[2].rings);
    const std::vector<PrevPolygon> way = source.polygons(way_boundary_id(300));
    REQUIRE(way.size() == 1);
    CHECK_EQ(way[0].ring_index, 0);
    CHECK(way[0].rings == polygons[3].rings);
    // What it had, at which level and in which country.
    CHECK(source.had(relation_boundary_id(100)) && source.had(way_boundary_id(300)));
    CHECK(!source.had(relation_boundary_id(300)) && !source.had(way_boundary_id(100)));
    CHECK(refusal_of([&] { source.polygons(relation_boundary_id(999)); }).find("had no polygons") != std::string::npos);
    REQUIRE(source.boundaries().size() == 3);
    for (const PrevBoundary& b : source.boundaries()) {
        if (b.boundary == relation_boundary_id(100)) CHECK(b.level == 2 && b.country_code == 0x4152);
        if (b.boundary == relation_boundary_id(200)) CHECK(b.level == 4 && b.country_code == 0);
        if (b.boundary == way_boundary_id(300)) CHECK_EQ(b.level, 8);
    }
}

TEST(carry_is_off_without_a_previous_build_its_record_of_this_assembly_version_or_its_tier) {
    CHECK_EQ(Source("").status(), std::string("off: no previous build"));
    const ScratchDir root("carry-off");
    // No record: off, the previous boundaries still known for the lost ones.
    const std::string none = root.path() + "/none";
    write_previous(none, fixture(), std::nullopt);
    const Source no_record(none);
    CHECK(!no_record.on() && no_record.knows_previous());
    CHECK(no_record.status().find("no carry record") != std::string::npos);
    CHECK(no_record.had(relation_boundary_id(100)));
    CHECK(!refusal_of<std::logic_error>([&] { no_record.polygons(relation_boundary_id(100)); }).empty());
    // A record of another assembly version.
    const std::string other = root.path() + "/other";
    Record r;
    r.assembly_version = kAssemblyVersion + 1;
    write_previous(other, fixture(), r);
    const Source old(other);
    CHECK(!old.on());
    CHECK(old.status().find("assembly version " + std::to_string(kAssemblyVersion + 1)) != std::string::npos);
    // An exact tier without its arcs.
    const std::string partial = root.path() + "/partial";
    write_previous(partial, fixture());
    fs::remove(partial + "/planet/quality/exact/arc_vertices.bin");
    const Source no_arcs(partial);
    CHECK(!no_arcs.on() && no_arcs.knows_previous());
    CHECK(no_arcs.status().find("arc_vertices.bin") != std::string::npos);
    // Records of another count than the sidecar's slots: nothing known.
    const std::string skewed = root.path() + "/skewed";
    write_previous(skewed, fixture());
    const std::string skewed_exact = skewed + "/planet/quality/exact";
    const std::vector<uint8_t> rows = admin_polygon_files::read_rows(skewed_exact);
    const auto [fewer, fewer_index] = admin_polygon_files::encode(
        rows.data(), rows.size() / admin_polygon_files::ROW - 1, uint32_t(fs::file_size(skewed_exact + "/admin_rings.bin")));
    std::ofstream(skewed_exact + "/admin_polygons.bin", std::ios::binary)
        .write(reinterpret_cast<const char*>(fewer.data()), std::streamsize(fewer.size()));
    std::ofstream(skewed_exact + "/admin_ring_index.bin", std::ios::binary)
        .write(reinterpret_cast<const char*>(fewer_index.data()), std::streamsize(fewer_index.size()));
    const Source short_records(skewed);
    CHECK(!short_records.on() && !short_records.knows_previous());
    CHECK(!short_records.had(relation_boundary_id(100)));
    CHECK(short_records.status().find("admin_ring_index.bin") != std::string::npos);
    // Records that don't decode: nothing known either.
    const std::string cut = root.path() + "/cut";
    write_previous(cut, fixture());
    fs::resize_file(cut + "/planet/quality/exact/admin_polygons.bin", admin_polygon_files::RECORD + 1);
    const Source cut_records(cut);
    CHECK(!cut_records.on() && !cut_records.knows_previous());
    // Without its rings, the records still say what it had.
    const std::string ringless = root.path() + "/ringless";
    write_previous(ringless, fixture());
    fs::remove(ringless + "/planet/quality/exact/admin_rings.bin");
    const Source no_rings(ringless);
    CHECK(!no_rings.on() && no_rings.knows_previous());
    CHECK(no_rings.had(relation_boundary_id(100)));
    CHECK(no_rings.status().find("admin_rings.bin") != std::string::npos);
    // A record that can't be read.
    const std::string broken = root.path() + "/broken";
    write_previous(broken, fixture());
    std::ofstream(broken + "/" + kRecordFile, std::ios::binary) << "x";
    const Source unreadable(broken);
    CHECK(!unreadable.on());
    CHECK(unreadable.status().find("shorter than its header") != std::string::npos);
}

TEST(a_previous_build_whose_arcs_dont_decode_carries_nothing_of_them) {
    const ScratchDir prev("carry-undecodable");
    write_previous(prev.path(), fixture());
    const std::string arcs = prev.path() + "/planet/quality/exact/arc_vertices.bin";
    fs::resize_file(arcs, fs::file_size(arcs) / 2);
    const Source source(prev.path());
    REQUIRE(source.on());
    CHECK(!refusal_of([&] { source.polygons(relation_boundary_id(100)); }).empty());
}

TEST(the_previous_record_says_since_when_and_for_how_many_builds_a_boundary_was_carried) {
    const ScratchDir prev("carry-before");
    Record r;
    r.entries = {{relation_boundary_id(200), 20261018, 3}};
    write_previous(prev.path(), fixture(), r);
    const Source source(prev.path());
    const RecordEntry* e = source.carried_before(relation_boundary_id(200));
    REQUIRE(e);
    CHECK(e->since == 20261018 && e->builds == 3);
    CHECK(!source.carried_before(relation_boundary_id(100)));
}

TEST(the_report_lists_each_boundary_carried_and_lost_in_one_line_and_in_carried_json) {
    Report report;
    report.build_date = 20261019;
    report.carry_on = true;
    report.status = "on";
    report.previous_known = true;
    ReportBoundary argentina;
    argentina.boundary = relation_boundary_id(286393);
    argentina.name = "Argentina";
    argentina.level = 2;
    argentina.country_code = 0x4152;
    argentina.polygons = 96;
    argentina.since = 20261019;
    argentina.builds = 1;
    ReportBoundary town;
    town.boundary = way_boundary_id(42);
    town.name = "Quote \"and\" back\\slash";
    town.level = 8;
    town.builds = 4;  // since unknown
    report.carried = {argentina, town};
    std::sort(report.carried.begin(), report.carried.end(),
              [](const ReportBoundary& a, const ReportBoundary& b) { return a.boundary < b.boundary; });
    ReportBoundary gone;
    gone.boundary = relation_boundary_id(7);
    gone.level = 4;
    gone.reason = "gone";
    report.lost = {gone};
    report.boundaries = {argentina};
    report.carried_count[2] = 1;
    report.carried_count[8] = 1;
    report.assembled[2] = 195;
    report.lost_count[4] = 1;

    const std::string lines = check_lines(report);
    CHECK(lines.find("ADMIN_CHECK carry=on carried=2 lost=1 status=\"on\"\n") == 0);
    CHECK(lines.find("ADMIN_CHECK state=carried type=relation id=286393 level=2 country=AR polygons=96 days=1 "
                     "since=2026-10-19 name=\"Argentina\"\n") != std::string::npos);
    CHECK(lines.find("ADMIN_CHECK state=carried type=way id=42 level=8 country=- polygons=0 days=4 since=unknown "
                     "name=\"Quote \\\"and\\\" back\\\\slash\"\n") != std::string::npos);
    CHECK(lines.find("ADMIN_CHECK state=lost type=relation id=7 level=4 country=- reason=gone name=\"\"\n") !=
          std::string::npos);
    CHECK(lines.find("ADMIN_CHECK level=2 assembled=195 carried=1 lost=0\n") != std::string::npos);
    CHECK(lines.find("ADMIN_CHECK level=4 assembled=0 carried=0 lost=1\n") != std::string::npos);
    CHECK(lines.find("ADMIN_CHECK level=3 ") == std::string::npos);  // a level of none
    for (size_t at = 0, end; (end = lines.find('\n', at)) != std::string::npos; at = end + 1)
        CHECK(lines.compare(at, 12, "ADMIN_CHECK ") == 0);

    const std::string json = report_json(report);
    CHECK(json.find("\"build_date\": \"2026-10-19\"") != std::string::npos);
    CHECK(json.find("\"status\": \"on\",\n  \"previous_known\": true,\n") != std::string::npos);
    CHECK(json.find("\"assembly_version\": " + std::to_string(kAssemblyVersion)) != std::string::npos);
    CHECK(json.find("{\"type\": \"relation\", \"id\": 286393, \"name\": \"Argentina\", \"level\": 2, \"country\": "
                    "\"AR\", \"polygons\": 96, \"carried_since\": \"2026-10-19\", \"days\": 1, \"osm\": "
                    "\"https://www.openstreetmap.org/relation/286393\"}") != std::string::npos);
    CHECK(json.find("\"carried_since\": null, \"days\": 4, \"osm\": \"https://www.openstreetmap.org/way/42\"") !=
          std::string::npos);
    CHECK(json.find("\"reason\": \"gone\"") != std::string::npos);
    CHECK(json.find("\"boundaries\": [\n    {\"id\": 286393, \"level\": 2, \"country\": \"AR\", \"name\": \"Argentina\"}\n  ]") !=
          std::string::npos);
    Report empty;
    CHECK(report_json(empty).find("\"build_date\": null") != std::string::npos);
    CHECK(report_json(empty).find("\"previous_known\": false,") != std::string::npos);
    CHECK(report_json(empty).find("\"carried\": [],\n  \"lost\": [],\n  \"boundaries\": []\n}") != std::string::npos);

    const Record record = record_of(report);
    REQUIRE(record.entries.size() == 2);
    CHECK(record.entries[0].boundary < record.entries[1].boundary);
    for (const RecordEntry& e : record.entries) {
        if (e.boundary == argentina.boundary) CHECK(e.since == 20261019 && e.builds == 1);
        if (e.boundary == town.boundary) CHECK(e.since == 0 && e.builds == 4);
    }
    CHECK_EQ(boundary_osm_id(relation_boundary_id(286393)), 286393);
    CHECK_EQ(boundary_osm_id(way_boundary_id(42)), 42);
    CHECK_EQ(std::string(boundary_type(way_boundary_id(42))), std::string("way"));
}
