// build-index's flags of the parts of a multi-part object that place search
// leaves out (object_parts.h), from a PBF to the files and the server's
// answers: of a boundary relation of three parts, the two other than the one
// its label node lies in carry ADMIN_RANK_SECONDARY_PART in their rank byte,
// beside their rank, in every tier, the kept one with its rings; a boundary
// of one part carries none; of a multipolygon POI of two rings, the smaller
// carries POI_FLAG_SECONDARY_RING in every tier's records and in Cities'
// landmarks; and the server reads a flagged part's rank as it is, so a point
// in any part is in the boundary. Each dir names the kept part of every part
// left out beside its records (kAdminKeptPartsFile), its own relation's, a
// namesake's never, and a continent the part it keeps there.
#include <algorithm>
#include <cstring>
#include <filesystem>
#include <map>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "admin_polygon_files.h"
#include "id_allocator.h"
#include "pbf_fixture.h"
#include "poi_files.h"
#include "scratch_dir.h"
#include "side_blocks.h"
#include "test_framework.h"
#include "types.h"

namespace {

// The rows of a dir's admin_polygons.bin by the stable id its sidecar gives each slot.
std::map<uint64_t, std::vector<uint8_t>> admin_rows_by_id(const std::string& dir) {
    gc::id_alloc::IdAllocator alloc;
    REQUIRE(alloc.load_previous(dir + "/admin_polygons.osm_ids"));
    const std::vector<uint8_t> rows = admin_polygon_files::read_rows(dir);
    REQUIRE(rows.size() == alloc.slots().size() * admin_polygon_files::ROW);
    std::map<uint64_t, std::vector<uint8_t>> out;
    for (size_t s = 0; s < alloc.slots().size(); s++) {
        const uint8_t* row = rows.data() + s * admin_polygon_files::ROW;
        out[alloc.slots()[s].stable_id].assign(row, row + admin_polygon_files::ROW);
    }
    return out;
}

// A record of a dir's admin_polygons.bin and the bytes of its ring block, which runs to the next
// record's offset (admin_rings.bin's end for the last).
struct AdminPart {
    std::vector<uint8_t> row;
    uint64_t ring_bytes;
};

// The records of a dir by the stable id the sidecar of `slots_dir` gives each slot.
std::map<uint64_t, AdminPart> admin_parts_by_id(const std::string& dir, std::string slots_dir) {
    gc::id_alloc::IdAllocator alloc;
    REQUIRE(alloc.load_previous((slots_dir.empty() ? dir : slots_dir) + "/admin_polygons.osm_ids"));
    const std::vector<uint8_t> rows = admin_polygon_files::read_rows(dir);
    const size_t n = alloc.slots().size(), row = admin_polygon_files::ROW;
    REQUIRE(rows.size() == n * row);
    const uint64_t rings = std::filesystem::file_size(dir + "/admin_rings.bin");
    std::map<uint64_t, AdminPart> out;
    for (size_t s = 0; s < n; s++) {
        const uint8_t* at = rows.data() + s * row;
        const uint64_t end = s + 1 < n ? admin_polygon_files::get32(at + row) : rings;
        out[alloc.slots()[s].stable_id] = {std::vector<uint8_t>(at, at + row), end - admin_polygon_files::get32(at)};
    }
    return out;
}

// The flags byte of each record of a POI dir, by the stable id of its slot in the full set's
// sidecar (poi/all/poi_records.osm_ids), the dir holding a record of every slot.
std::map<uint64_t, uint8_t> poi_flags_by_id(const std::string& dir, const std::string& sidecar) {
    gc::id_alloc::IdAllocator alloc;
    REQUIRE(alloc.load_previous(sidecar));
    const std::vector<char> rows = read_file(dir + "/poi_records.bin"), verts = read_file(dir + "/poi_vertices.bin");
    std::vector<uint8_t> flags;
    poi_files::decode(
        reinterpret_cast<const uint8_t*>(rows.data()), rows.size(), reinterpret_cast<const uint8_t*>(verts.data()),
        verts.size(), [&](const uint8_t* rec) { flags.push_back(rec[poi_files::OFF_COMBO + 2]); },
        [](const uint8_t*, size_t) {});
    REQUIRE(flags.size() == alloc.slots().size());
    std::map<uint64_t, uint8_t> out;
    for (size_t s = 0; s < flags.size(); s++) out[alloc.slots()[s].stable_id] = flags[s];
    return out;
}

// The kept part kAdminKeptPartsFile names for each slot of a dir that names one, both by the stable
// id the sidecar of `slots_dir` (the dir's own where empty) gives the slot.
std::map<uint64_t, uint64_t> kept_parts_by_id(const std::string& dir, const std::string& slots_dir) {
    gc::id_alloc::IdAllocator alloc;
    REQUIRE(alloc.load_previous((slots_dir.empty() ? dir : slots_dir) + "/admin_polygons.osm_ids"));
    const std::vector<char> bytes = read_file(dir + "/" + kAdminKeptPartsFile);
    std::vector<uint32_t> kept;
    side_blocks::decode(kAdminKeptPartsFile, reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
                        [&](const uint32_t* values, size_t count) { kept.insert(kept.end(), values, values + count); });
    REQUIRE(kept.size() == alloc.slots().size());
    std::map<uint64_t, uint64_t> out;
    for (size_t s = 0; s < kept.size(); s++)
        if (kept[s] != NO_DATA) out[alloc.slots()[s].stable_id] = alloc.slots().at(kept[s]).stable_id;
    return out;
}

uint64_t ring_of(int64_t relation, uint16_t ring) { return (static_cast<uint64_t>(relation) << 16) | ring; }

// Tokyo, a state of three parts, its label node in the middle-sized one; Single, a boundary of
// one; Big Bend, a park of two rings, the second smaller.
struct Parts {
    Fixture f;
    int64_t tokyo = 0, single = 0, park = 0;
    Parts() {
        f.country(0, 0, 10, 10, "Testland", "US");
        const int64_t label = f.node(5.5, 5.5, {{"name", "Tokyo"}, {"place", "state"}});
        tokyo = f.relation(Fixture::boundary_tags(4, "Tokyo"),
                           {f.square(1, 1, 3, 3), f.square(5, 5, 6.5, 6.5), f.square(8, 8, 8.5, 8.5)},
                           {{OsmType::Node, label, "label"}});
        single = f.boundary(1.5, 1.5, 2, 2, 8, "Single");
        park = f.relation({{"type", "multipolygon"}, {"leisure", "park"}, {"name", "Big Bend"}, {"wikidata", "Q1"}},
                          {f.square(2.2, 2.2, 2.6, 2.6), f.square(2.7, 2.7, 2.8, 2.8)});
    }
};

}  // namespace

TEST(object_parts_a_boundary_flags_its_parts_but_the_label_s_and_a_park_its_smaller_ring) {
    const Parts parts;
    const ScratchDir root("object-parts");
    const std::string pbf = root.path() + "/fixture.osm.pbf", out = root.path() + "/out";
    write_test_pbf(pbf, parts.f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"}, root.path() + "/build.log"));

    const auto admins = admin_rows_by_id(out + "/planet/quality/exact");
    // Tokyo's parts by area: 4, 2.25 (the label's) and 0.25 square degrees.
    std::vector<std::pair<float, uint8_t>> tokyo;
    for (const auto& [id, row] : admins) {
        if (id >> 16 != static_cast<uint64_t>(parts.tokyo)) continue;
        float area;
        std::memcpy(&area, row.data() + 8, 4);
        tokyo.push_back({area, row[15]});
    }
    std::sort(tokyo.begin(), tokyo.end());
    REQUIRE(tokyo.size() == 3u);
    CHECK_EQ(tokyo[0].second, ADMIN_RANK_SECONDARY_PART | 8);
    CHECK_EQ(tokyo[1].second, 8);
    CHECK_EQ(tokyo[2].second, ADMIN_RANK_SECONDARY_PART | 8);
    REQUIRE(admins.count(ring_of(parts.single, 0)));
    CHECK_EQ(admins.at(ring_of(parts.single, 0))[15] & ADMIN_RANK_SECONDARY_PART, 0);

    // The POI tiers' records by the full set's slots, and Cities' landmarks by their own rows'.
    const std::string sidecar = out + "/planet/poi/all/poi_records.osm_ids";
    for (const auto& [dir, slots] : std::vector<std::pair<std::string, std::string>>{
             {"/planet/poi/all", sidecar},
             {"/planet/poi/all/exact", sidecar},
             {"/planet/admin-minimal/poi", out + "/planet/admin-minimal/poi/cities_landmarks.osm_ids"}}) {
        const auto pois = poi_flags_by_id(out + dir, slots);
        REQUIRE(pois.count(ring_of(parts.park, 0)) && pois.count(ring_of(parts.park, 1)));
        CHECK_EQ(pois.at(ring_of(parts.park, 0)) & POI_FLAG_SECONDARY_RING, 0);
        CHECK_EQ(pois.at(ring_of(parts.park, 1)) & POI_FLAG_SECONDARY_RING, POI_FLAG_SECONDARY_RING);
    }
}

TEST(object_parts_every_tier_flags_the_parts_the_exact_tier_flags_and_keeps_one_with_rings) {
    // Place search reads a boundary in whichever tier the preset ships: each must keep the part the
    // exact tier keeps, rings and all, or the boundary answers in none of its parts there.
    const Parts parts;
    const ScratchDir root("object-parts-tiers");
    const std::string pbf = root.path() + "/fixture.osm.pbf", out = root.path() + "/out";
    write_test_pbf(pbf, parts.f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"}, root.path() + "/build.log"));

    const std::string exact = out + "/planet/quality/exact";
    for (const auto& [dir, slots] : std::vector<std::pair<std::string, std::string>>{
             {exact, exact}, {out + "/planet/quality/simplified", exact}, {out + "/planet/admin-minimal", ""}}) {
        // Tokyo's parts by area: whether each is flagged, and whether its ring block holds any rings.
        std::vector<std::tuple<float, bool, bool>> tokyo;
        for (const auto& [id, part] : admin_parts_by_id(dir, slots)) {
            if (id >> 16 != static_cast<uint64_t>(parts.tokyo)) continue;
            float area;
            std::memcpy(&area, part.row.data() + 8, 4);
            tokyo.push_back({area, (part.row[15] & ADMIN_RANK_SECONDARY_PART) != 0, part.ring_bytes > 0});
        }
        std::sort(tokyo.begin(), tokyo.end());
        REQUIRE(tokyo.size() == 3u);
        // The label's part, the middle one, kept; every part with its rings.
        for (size_t k = 0; k < 3; k++) {
            CHECK_EQ(std::get<1>(tokyo[k]), k != 1);
            CHECK(std::get<2>(tokyo[k]));
        }
    }
}

TEST(object_parts_a_point_in_every_part_of_a_boundary_is_in_it) {
    const Parts parts;
    const std::vector<std::pair<double, double>> points = {{2.9, 2.9}, {6, 6}, {8.25, 8.25}};
    const std::vector<std::string> answers = answers_of(parts.f, "object-parts-answers", points);
    REQUIRE(answers.size() == points.size());
    for (const std::string& answer : answers) CHECK(names(answer, "state", "Tokyo"));
}

TEST(object_parts_each_part_left_out_names_its_own_relation_s_kept_part_in_every_dir) {
    // Two counties named Weston, one name, country, level and rank, place search's key of a
    // boundary: each of a large part and a small one, the first's small part beside the second's
    // large one and far from its own. With Tokyo's two parts left out beside its label's.
    Fixture f;
    f.country(0, 0, 10, 10, "Testland", "US");
    const int64_t label = f.node(5.5, 5.5, {{"name", "Tokyo"}, {"place", "state"}});
    const int64_t tokyo = f.relation(Fixture::boundary_tags(4, "Tokyo"),
                                     {f.square(1, 1, 3, 3), f.square(5, 5, 6.5, 6.5), f.square(8, 8, 8.5, 8.5)},
                                     {{OsmType::Node, label, "label"}});
    const int64_t first =
        f.relation(Fixture::boundary_tags(6, "Weston"), {f.square(1, 6, 2.5, 7.5), f.square(7, 3.1, 7.4, 3.5)});
    const int64_t second =
        f.relation(Fixture::boundary_tags(6, "Weston"), {f.square(6.5, 2, 8, 3), f.square(3.5, 8, 3.8, 8.3)});
    const ScratchDir root("object-parts-kept");
    const std::string pbf = root.path() + "/fixture.osm.pbf", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--multi-output", "--multi-quality"}, root.path() + "/build.log"));

    const std::string exact = out + "/planet/quality/exact";
    for (const auto& [dir, slots] : std::vector<std::pair<std::string, std::string>>{
             {exact, ""}, {out + "/planet/quality/simplified", exact}, {out + "/planet/admin-minimal", ""}}) {
        const std::map<uint64_t, AdminPart> parts = admin_parts_by_id(dir, slots);
        // A relation's rings by area, smallest first.
        const auto by_area = [&](int64_t relation) {
            std::vector<std::pair<float, uint64_t>> rings;
            for (const auto& [id, part] : parts) {
                if (id >> 16 != static_cast<uint64_t>(relation)) continue;
                float area;
                std::memcpy(&area, part.row.data() + 8, 4);
                rings.push_back({area, id});
            }
            std::sort(rings.begin(), rings.end());
            return rings;
        };
        const auto t = by_area(tokyo), a = by_area(first), b = by_area(second);
        REQUIRE(t.size() == 3u && a.size() == 2u && b.size() == 2u);
        // Tokyo keeps its label's part, the middle one; each Weston keeps its large part.
        const std::map<uint64_t, uint64_t> expected{{t[0].second, t[1].second}, {t[2].second, t[1].second},
                                                    {a[0].second, a[1].second}, {b[0].second, b[1].second}};
        CHECK((kept_parts_by_id(dir, slots) == expected));
    }
}

TEST(object_parts_a_continent_names_the_part_it_keeps_of_an_object_whose_kept_part_lies_elsewhere) {
    // Westmark keeps its label's part, in Europe, and leaves out its two parts in South America on
    // the planet. South America holds those two alone and keeps the larger (keep_one_part_of_each):
    // each of its dirs names that one the kept part of the smaller, and Europe's name none.
    Fixture f;
    f.country(40, -5, 50, 10, "Testland", "FR");
    f.country(-15, -65, 8, -50, "Southland", "BR");
    const int64_t label = f.node(45, 1, {{"name", "Westmark"}, {"place", "state"}});
    const int64_t westmark = f.relation(
        Fixture::boundary_tags(4, "Westmark"),
        {f.square(44, 0, 47, 3), f.square(2, -54, 4, -52), f.square(-10, -60, -9.5, -59.5)},
        {{OsmType::Node, label, "label"}});
    f.node(3, -53, {{"name", "Kourou"}, {"place", "town"}});
    const ScratchDir root("object-parts-continent");
    const std::string pbf = root.path() + "/fixture.osm.pbf", out = root.path() + "/out";
    write_test_pbf(pbf, f.objects(), 1000);
    REQUIRE(gctest::run({GEOCODER_BUILD_INDEX_BIN, out, pbf, "--continents", "--multi-output", "--multi-quality"},
                        root.path() + "/build.log"));

    // Westmark's parts by area, smallest first: the small one, the large one, the label's.
    std::vector<std::pair<float, uint64_t>> parts;
    for (const auto& [id, row] : admin_rows_by_id(out + "/planet/quality/exact")) {
        if (id >> 16 != static_cast<uint64_t>(westmark)) continue;
        float area;
        std::memcpy(&area, row.data() + 8, 4);
        parts.push_back({area, id});
    }
    std::sort(parts.begin(), parts.end());
    REQUIRE(parts.size() == 3u);
    const uint64_t small = parts[0].second, large = parts[1].second, mainland = parts[2].second;
    const std::map<std::string, std::map<uint64_t, uint64_t>> expected{
        {"planet", {{small, mainland}, {large, mainland}}}, {"south-america", {{small, large}}}, {"europe", {}}};
    for (const auto& [region, kept] : expected) {
        const std::string exact = out + "/" + region + "/quality/exact";
        for (const auto& [dir, slots] : std::vector<std::pair<std::string, std::string>>{
                 {exact, ""}, {out + "/" + region + "/quality/simplified", exact}, {out + "/" + region + "/admin-minimal", ""}}) {
            const int failed = gctest::failures();
            CHECK((kept_parts_by_id(dir, slots) == kept));
            if (gctest::failures() != failed) std::printf("    in %s\n", dir.c_str());
        }
    }
}
