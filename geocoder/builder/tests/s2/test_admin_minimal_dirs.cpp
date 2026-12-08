// write_admin_minimal (cell_index.h) writes the smallest set once, on the
// minimal arc set: admin-minimal/, read without a POI tier, ships only the
// core strings its records name, in polygon slots of its own.
// write_admin_tiers writes the full set's boundary tiers, quality/simplified
// and quality/exact.
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <utility>
#include <vector>

#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>
#include <unistd.h>

#include "admin_polygon_files.h"
#include "admin_arcs.h"
#include "admin_rank_config.h"
#include "cell_index.h"
#include "landmark_circles.h"
#include "parsed_data.h"
#include "place_files.h"
#include "poi_files.h"
#include "poi_outlines.h"
#include "side_blocks.h"
#include "string_files.h"
#include "pool_strings.h"
#include "s2_helpers.h"
#include "test_framework.h"
#include "types.h"

namespace {

// A directory removed with what's in it at the end of the test.
struct TempDir {
    std::filesystem::path path =
        std::filesystem::temp_directory_path() / ("admin-minimal-dirs-test-" + std::to_string(getpid()));
    TempDir() { std::filesystem::create_directories(path); }
    ~TempDir() { std::filesystem::remove_all(path); }
};

std::vector<char> file_bytes(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>()};
}

// A string tier's pool, decoded from its FCC4 file (string_files.h).
std::vector<char> pool_bytes(const std::string& path) {
    const std::vector<char> f = file_bytes(path);
    std::vector<char> pool;
    string_files::decode(reinterpret_cast<const uint8_t*>(f.data()), f.size(),
                         [&](const char* p, size_t n) { pool.insert(pool.end(), p, p + n); });
    return pool;
}

template <class Record>
std::vector<Record> records(const std::string& path) {
    const std::vector<char> bytes = file_bytes(path);
    REQUIRE(bytes.size() % sizeof(Record) == 0);
    std::vector<Record> out(bytes.size() / sizeof(Record));
    if (!bytes.empty()) std::memcpy(out.data(), bytes.data(), bytes.size());
    return out;
}

// A dir's place nodes in their files' order (place_files.h): the visible
// ones by cell, then the hidden ones.
std::vector<PlaceNode> places_of(const std::string& dir) {
    const std::vector<char> c = file_bytes(dir + "/place_cells.bin"), n = file_bytes(dir + "/place_nodes.bin"),
                            h = file_bytes(dir + "/place_hidden.bin");
    auto u8 = [](const std::vector<char>& v) { return reinterpret_cast<const uint8_t*>(v.data()); };
    std::vector<PlaceNode> out;
    place_files::decode(u8(c), c.size(), u8(n), n.size(), u8(h), h.size(),
                        [&](const place_files::LogicalPlace& p) { out.push_back(p.node); });
    return out;
}

bool same_bytes(const AdminPolygonRecord& a, const AdminPolygonRecord& b) { return std::memcmp(&a, &b, sizeof a) == 0; }

// A dir's polygon records, as their logical rows (admin_polygon_files.h).
std::vector<AdminPolygonRecord> polygons_of(const std::string& dir) {
    const std::vector<uint8_t> rows = admin_polygon_files::read_rows(dir);
    std::vector<AdminPolygonRecord> out(rows.size() / sizeof(AdminPolygonRecord));
    if (!out.empty()) std::memcpy(out.data(), rows.data(), rows.size());
    return out;
}

// A dir's admin_own_names.bin: (slot, own name) of each polygon named by its
// place node.
std::vector<std::pair<uint32_t, uint32_t>> own_names_of(const std::string& dir) {
    std::vector<std::pair<uint32_t, uint32_t>> out;
    for (const AdminOwnName& n : records<AdminOwnName>(dir + "/" + kAdminOwnNamesFile)) out.push_back({n.slot, n.name_id});
    return out;
}

// The bytes of a record's ring block: to the next record's offset, the last
// one's to the end of admin_rings.bin.
uint32_t block_bytes(const std::vector<AdminPolygonRecord>& polygons, size_t slot, size_t rings_len) {
    const size_t end = slot + 1 < polygons.size() ? polygons[slot + 1].ring_offset : rings_len;
    REQUIRE(end >= polygons[slot].ring_offset);
    return static_cast<uint32_t>(end - polygons[slot].ring_offset);
}

uint8_t level_of(const AdminPolygonRecord& p) { return p.level_override >> 4; }

// The builder's tombstone record, wherever its empty block lies.
AdminPolygonRecord tombstone_record() { return admin_polygon_record(admin_polygon_tombstone(), 0); }

// strings_layout.json's tiers as [start, end).
std::vector<std::pair<uint32_t, uint32_t>> layout_of(const std::string& dir) {
    const std::vector<char> bytes = file_bytes(dir + "/strings_layout.json");
    const std::string json(bytes.begin(), bytes.end());
    std::vector<std::pair<uint32_t, uint32_t>> tiers;
    for (size_t at = json.find("\"start\""); at != std::string::npos; at = json.find("\"start\"", at + 1)) {
        unsigned start = 0, end = 0;
        REQUIRE(std::sscanf(json.c_str() + at, "\"start\": %u, \"end\": %u", &start, &end) == 2);
        tiers.push_back({start, end});
    }
    return tiers;
}

// What the server reads at a name id of a dir that holds only its core
// strings (StringPool::get): "" for NO_DATA or an id no tier of the dir
// holds.
std::string name_in(const std::string& dir, uint32_t id) {
    const std::vector<std::string> core = gctest::pool_strings(pool_bytes(dir + "/strings_core.bin"));
    const auto tiers = layout_of(dir);
    REQUIRE(!tiers.empty());
    if (id == NO_DATA || id < tiers[0].first || id >= tiers[0].second) return "";
    REQUIRE(id - tiers[0].first < core.size());
    return core[id - tiers[0].first];
}

// The strings of a pool, back to back.
std::vector<std::string> strings_of(const std::vector<char>& pool) {
    std::vector<std::string> out;
    for (size_t at = 0; at < pool.size(); at += out.back().size() + 1) out.emplace_back(pool.data() + at);
    return out;
}

// The level-10 cell of number n: the index holds cells of one level.
uint64_t c10(uint64_t n) { return cell_pairs::cell_of(n, 10); }

// A record but for where its ring block lies.
AdminPolygonRecord unplaced(AdminPolygonRecord p) {
    p.ring_offset = 0;
    return p;
}

uint8_t pt(PlaceType t) { return static_cast<uint8_t>(t); }

// A region: a country with a state and a city it keeps, a borough, a
// quarter and a postcode area it drops, and a polygon the previous build had
// (a strategy-2 tombstone); place nodes the city and the borough claim, a
// suburb, a hamlet and a town; and POIs in the city and
// the borough, one named like a street (a core string no admin-minimal
// record names). The city and the borough go by their nodes' English names,
// their own names Hafen and Altstadt.
struct Region {
    ParsedData data;
    TempDir tmp;
    std::string simplified_dir, exact_dir, own_dir;

    // The place nodes, in the order they are added.
    enum Places : size_t { HARBOUR_CITY, MILL_VILLAGE, DOCKS_SUBURB, FORD_HAMLET, ATLANTIS_TOWN };

    // A square 0.4 degrees wide at `lat`, its north edge bowing out; `own`
    // its own name where it goes by its node's English name.
    void add_polygon(const char* name, uint8_t level, uint8_t rank, uint64_t relation, double lat,
                     const char* own = nullptr) {
        const int32_t south = static_cast<int32_t>(lat * 1e7), side = 4000000;
        data.admin_exact_rings.append({{south, 200000000}, {south, 204000000}, {south + side, 204000000},
                                       {south + side + 130567, 202000000}, {south + side, 200000000},
                                       {south, 200000000}},
                                      {});
        AdminPolygon ap{};
        ap.name_id = data.string_pool.intern(name);
        if (own) ap.own_name_id = data.string_pool.intern(own);
        ap.admin_level = level;
        ap.rank_address = rank;
        ap.area = data.admin_exact_rings.area(static_cast<uint32_t>(data.admin_polygons.size()));
        data.admin_polygons.push_back(ap);
        data.admin_osm_ids.push_back((static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_RELATION) << 56) | (relation << 16));
    }

    void add_place(const char* name, PlaceType type, uint8_t flags, uint32_t parent) {
        PlaceNode pn{};
        pn.lat = 10.1f;
        pn.lng = 20.1f;
        pn.name_id = data.string_pool.intern(name);
        pn.place_type = pt(type);
        pn.rank_address = place_node_rank(pn.place_type);
        pn._pad1 = flags;
        pn.parent_poly_id = parent;
        data.place_nodes.push_back(pn);
    }

    void add_poi(const char* name, const char* street, uint32_t parent) {
        PoiRecord pr{};
        pr.name_id = data.string_pool.intern(name);
        pr.parent_street_id = street ? data.string_pool.intern(street) : NO_DATA;
        pr.parent_postcode_id = NO_DATA;
        pr.parent_poly_id = parent;
        pr.vertex_offset = NO_DATA;
        pr.tier = 1;
        data.poi_records.push_back(pr);
    }

    // The lighthouse's outline when it is a landmark: an L in the harbour,
    // a 400 m square arm and a 40 m wide, 1 km long one.
    static std::vector<NodeCoord> lighthouse_outline() {
        const landmark_circles::Frame f(12.2, 20.2);
        std::vector<NodeCoord> ring;
        for (const auto& [x, y] : std::vector<std::pair<double, double>>{
                 {0, 0}, {1400, 0}, {1400, 40}, {400, 40}, {400, 400}, {0, 400}, {0, 0}})
            ring.push_back({static_cast<float>(f.lat_at(y)), static_cast<float>(f.lng_at(x))});
        return ring;
    }

    // `landmarks`: both POIs are Cities landmarks (admin-minimal/poi/), the
    // borough's parent the city; the lighthouse a polygon (its record point
    // its vertices' mean, as the builder's), the market a point.
    explicit Region(bool landmarks = false) {
        // Their slots once strategy-2's tombstone is in at 3:
        add_polygon("Atlantis", 2, 4, 11, 10.0);        // 0, kept
        add_polygon("Old Town", 9, 18, 12, 11.0, "Altstadt");  // 1, a borough: dropped
        add_polygon("Harbour", 8, 16, 13, 12.0, "Hafen");      // 2, kept
        add_polygon("Quay", 10, 20, 14, 13.0);           // 4, a quarter: dropped
        add_polygon("Northern State", 4, 8, 15, 14.0);  // 5, kept
        add_polygon("1234", POSTAL_AREA_LEVEL, 0, 16, 15.0);  // 6, a postcode area: dropped
        std::vector<bool> in_minimal;
        for (const AdminPolygon& p : data.admin_polygons)
            in_minimal.push_back(admin_minimal_keeps(p.admin_level, p.place_type_override, p.rank_address));
        data.admin_arcs = encode_admin_arcs(build_admin_arcs(data.admin_exact_rings, in_minimal, "", 1),
                                            data.admin_exact_rings, 1);
        // The tombstone strategy-2 leaves at slot 3.
        data.admin_polygons.insert(data.admin_polygons.begin() + 3, admin_polygon_tombstone());
        data.admin_osm_ids.insert(data.admin_osm_ids.begin() + 3, 0);
        data.admin_arcs.polygons.insert(data.admin_arcs.polygons.begin() + 3, AdminArcPolygon{});

        add_place("Harbour", PlaceType::CITY, PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF, 2);
        add_place("Mill", PlaceType::VILLAGE, PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF, 1);
        add_place("Docks", PlaceType::SUBURB, 0, NO_DATA);
        add_place("Ford", PlaceType::HAMLET, 0, NO_DATA);
        add_place("Atlantis", PlaceType::TOWN, 0, NO_DATA);

        add_poi("Lighthouse", nullptr, 2);
        add_poi("Market", "Market", 1);
        if (landmarks) {
            data.poi_cities = {1, 1};
            data.poi_osm_ids = {(static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_NODE) << 56) | 101,
                                (static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_NODE) << 56) | 102};
            data.admin_parent_ids = {NO_DATA, 2, 0, NO_DATA, 2, 0, NO_DATA};
            data.poi_vertices = lighthouse_outline();
            PoiRecord& lighthouse = data.poi_records[0];
            lighthouse.vertex_offset = 0;
            lighthouse.vertex_count = static_cast<uint32_t>(data.poi_vertices.size());
            double lat = 0, lng = 0;
            for (const NodeCoord& v : data.poi_vertices) {
                lat += v.lat;
                lng += v.lng;
            }
            lighthouse.lat = static_cast<float>(lat / data.poi_vertices.size());
            lighthouse.lng = static_cast<float>(lng / data.poi_vertices.size());
            data.poi_records[1].lat = 12.25f;
            data.poi_records[1].lng = 20.25f;
        }

        // As compute_admin_index_cells leaves them: the kept polygons'
        // cells, in canonical order.
        data.admin_minimal_index_cells = {{c10(100), 0}, {c10(100), 2 | INTERIOR_FLAG}, {c10(200), 5},
                                          {c10(200), 0 | INTERIOR_FLAG}, {c10(300), 5 | INTERIOR_FLAG}};

        partition_strings_into_tiers(data);

        simplified_dir = (tmp.path / "quality" / "simplified").string();
        exact_dir = (tmp.path / "quality" / "exact").string();
        own_dir = (tmp.path / "admin-minimal").string();
        write_admin_tiers(data, tmp.path.string());
        write_admin_minimal(data, tmp.path.string(), "");
    }

    std::string shared_name(uint32_t offset) const {
        const char* s = data.get_string(offset);
        return s ? s : "";
    }
};

}  // namespace

TEST(admin_minimal_ships_only_the_core_strings_its_records_name) {
    const Region r;

    // Its kept polygons' and place nodes' names, the city's own name among
    // them, in the shared core's order; not the dropped borough's, quarter's
    // or suburb's, nor the POI's that a street shares.
    CHECK(strings_of(pool_bytes(r.own_dir + "/strings_core.bin")) ==
          (std::vector<std::string>{"Atlantis", "Ford", "Hafen", "Harbour", "Mill", "Northern State"}));
    const uint32_t size = static_cast<uint32_t>(strings_of(pool_bytes(r.own_dir + "/strings_core.bin")).size());
    CHECK(layout_of(r.own_dir) == (std::vector<std::pair<uint32_t, uint32_t>>{
                                  {0, size}, {size, size}, {size, size}, {size, size}, {size, size}, {size, size}, {size, size}}));

    // Every name reads as the shared strings name it: the polygons in their
    // own slots (a fresh build numbers them in id order).
    const std::vector<AdminPolygonRecord> polygons = polygons_of(r.own_dir);
    REQUIRE(polygons.size() == 3);
    const uint32_t shared_ids[] = {0, 2, 5};
    for (size_t slot = 0; slot < 3; slot++) {
        const AdminPolygon& source = r.data.admin_polygons[shared_ids[slot]];
        CHECK(name_in(r.own_dir, polygons[slot].name_id) == r.shared_name(source.name_id));
        CHECK_EQ(level_of(polygons[slot]), source.admin_level);
    }
    // The places, in one cell: the visible ones in their order, then the
    // hidden city.
    const std::vector<PlaceNode> places = places_of(r.own_dir);
    const size_t kept_places[] = {Region::MILL_VILLAGE, Region::FORD_HAMLET, Region::ATLANTIS_TOWN, Region::HARBOUR_CITY};
    REQUIRE(places.size() == std::size(kept_places));
    for (size_t k = 0; k < 3; k++)
        CHECK(name_in(r.own_dir, places[k].name_id) == r.shared_name(r.data.place_nodes[kept_places[k]].name_id));
    // The city labels its polygon in admin-minimal's own slot, and takes its name, Harbour, from
    // the polygon's record.
    CHECK_EQ(places[3].parent_poly_id, 1u);
    CHECK_EQ(places[3]._pad1, uint8_t(PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF));
    CHECK_EQ(places[3].name_id, NO_DATA);
    CHECK(name_in(r.own_dir, polygons[1].name_id) == r.shared_name(r.data.place_nodes[Region::HARBOUR_CITY].name_id));
}

TEST(cities_visible_places_use_the_snapped_coordinates_and_cell_keys) {
    Region r;
    constexpr float scale = 1 << 14;
    const auto cell_key = [](float lat, float lng) {
        return place_files::cell_key(S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(kAdminCellLevel).id());
    };
    auto& orphan = r.data.place_nodes[Region::MILL_VILLAGE];
    orphan.lat = 0;
    orphan.lng = -0.375f / scale;
    REQUIRE(cell_key(orphan.lat, orphan.lng) != cell_key(0, 0));
    auto& ford = r.data.place_nodes[Region::FORD_HAMLET];
    ford.lat = -10.1f;
    ford.lng = 20.1f;
    write_admin_minimal(r.data, r.tmp.path.string(), "");

    const auto full = (r.tmp.path / "test-full").string();
    std::filesystem::create_directories(full);
    write_place_files(full, r.data.place_nodes, [](uint32_t) { return NO_DATA; });
    for (const auto& dir : {full, r.own_dir}) {
        const bool cities = dir == r.own_dir;
        const auto cells = file_bytes(dir + "/place_cells.bin"), nodes = file_bytes(dir + "/place_nodes.bin"),
                   hidden = file_bytes(dir + "/place_hidden.bin");
        const auto u8 = [](const auto& v) { return reinterpret_cast<const uint8_t*>(v.data()); };
        const auto footer = place_files::read_footer(u8(nodes) + nodes.size() - place_files::FOOTER_BYTES, nodes.size());
        REQUIRE(footer.rows == 3);
        CHECK_EQ(int(place_files::read_entry(u8(nodes) + footer.table_at).k), cities ? 14 : 0);
        size_t visible = 0, labels = 0;
        place_files::decode(u8(cells), cells.size(), u8(nodes), nodes.size(), u8(hidden), hidden.size(),
                            [&](const place_files::LogicalPlace& row) {
            const auto& p = row.node;
            if (!place_files::is_visible(p)) {
                const auto& raw = r.data.place_nodes[p.place_type == pt(PlaceType::CITY) ? Region::HARBOUR_CITY : Region::MILL_VILLAGE];
                CHECK_EQ(place_files::bits_of(p.lat), place_files::bits_of(raw.lat));
                CHECK_EQ(place_files::bits_of(p.lng), place_files::bits_of(raw.lng));
                ++labels;
                return;
            }
            ++visible;
            CHECK_EQ(row.cell_key, cell_key(p.lat, p.lng));
            if (cities && p.place_type == pt(PlaceType::VILLAGE)) {
                CHECK_EQ(p.lat, 0.0f);
                CHECK_EQ(place_files::bits_of(p.lng), 0u);
                CHECK_EQ(row.cell_key, cell_key(0, 0));
            } else {
                const bool hamlet = p.place_type == pt(PlaceType::HAMLET);
                CHECK_EQ(p.lat, cities ? (hamlet ? -165478.0f : 165478.0f) / scale : (hamlet ? -10.1f : 10.1f));
                CHECK_EQ(p.lng, cities ? 329318.0f / scale : 20.1f);
            }
        });
        CHECK_EQ(visible, 3u);
        CHECK_EQ(labels, cities ? 1u : 2u);
    }
}

TEST(cities_place_cell_crossings_preserve_the_shared_admin_tag_dictionary) {
    Region r;
    auto& mill = r.data.place_nodes[Region::MILL_VILLAGE];
    auto& ford = r.data.place_nodes[Region::FORD_HAMLET];
    mill.lat = ford.lat = 0;
    mill.lng = 0.001f;
    ford.lng = -0.001f;
    r.data.place_osm_ids = {1, 2, 3, 4, 5};
    tag_bundles::Collections tags;
    const auto add = [&](uint64_t id, const char* alias) {
        tags.add(tag_bundles::Use::Core, id, [&](auto visit) { visit("alt_name", alias); });
    };
    add(2, "Watermill");
    add(4, "Crossing");
    add(r.data.admin_osm_ids[0], "Watermill");
    r.data.search_tags->absorb(tags);
    r.data.search_tags->sort(1);
    write_admin_minimal(r.data, r.tmp.path.string(), "");
    const auto dir = r.own_dir + "/names-all/";
    const auto dictionary = file_bytes(dir + "strings_tags_core.bin");
    REQUIRE(!dictionary.empty());
    const auto admin = file_bytes(dir + "admin_tags.bin");
    const auto place = file_bytes(dir + "place_tags.bin");

    // Both round to zero, so their records now tie on cell and take source order.
    mill.lng = 0.00002f;
    ford.lng = -0.00002f;
    write_admin_minimal(r.data, r.tmp.path.string(), "");
    CHECK(file_bytes(dir + "strings_tags_core.bin") == dictionary);
    CHECK(file_bytes(dir + "admin_tags.bin") == admin);
    CHECK(file_bytes(dir + "place_tags.bin") != place);
}

TEST(the_minimal_set_is_written_once_in_its_own_dir_with_its_own_arcs) {
    const Region r;
    std::vector<std::string> dirs;
    for (const auto& entry : std::filesystem::directory_iterator(r.tmp.path))
        if (entry.is_directory()) dirs.push_back(entry.path().filename().string());
    std::sort(dirs.begin(), dirs.end());
    CHECK(dirs == (std::vector<std::string>{"admin-minimal", "quality"}));
    for (const char* file : {"/arc_index.bin", "/arc_vertices.bin"}) {
        CHECK(!file_bytes(r.own_dir + file).empty());
        // Not the full set's: the minimal set's own arcs.
        CHECK(file_bytes(r.own_dir + file) != file_bytes(r.simplified_dir + file));
    }
    // The minimal set's slot sidecars.
    for (const char* sidecar : {"/arc_index.osm_ids", "/arc_index.fallback.osm_ids"})
        CHECK(std::filesystem::exists(r.own_dir + sidecar));
}

TEST(the_boundary_tiers_share_their_records_and_postcode_areas_are_records_there) {
    const Region r;
    // One admin_polygons.bin in both; each tier's ring blocks box its own
    // vertices, so their rings and ring index are their own.
    CHECK(file_bytes(r.simplified_dir + "/admin_polygons.bin") == file_bytes(r.exact_dir + "/admin_polygons.bin"));
    // Their arcs differ: every raw vertex in exact, fewer in simplified.
    CHECK(file_bytes(r.exact_dir + "/arc_vertices.bin").size() > file_bytes(r.simplified_dir + "/arc_vertices.bin").size());
    // Every live polygon at its own slot, its area that of its exact rings.
    const std::vector<AdminPolygonRecord> shared = polygons_of(r.exact_dir);
    const size_t rings_len = file_bytes(r.exact_dir + "/admin_rings.bin").size();
    REQUIRE(shared.size() == 7);
    for (uint32_t slot = 0; slot < 7; slot++) {
        if (slot == 3) {
            CHECK(same_bytes(unplaced(shared[slot]), tombstone_record()));
            CHECK_EQ(block_bytes(shared, slot, rings_len), 0u);
            continue;
        }
        CHECK(block_bytes(shared, slot, rings_len) > 0);
        CHECK(shared[slot].area == r.data.admin_polygons[slot].area);
        CHECK(shared[slot].name_id == r.data.admin_polygons[slot].name_id);
    }
    // The postcode area is a record of its level there; no dir has postal
    // geometry files.
    CHECK_EQ(level_of(shared[6]), POSTAL_AREA_LEVEL);
    for (const auto& entry : std::filesystem::recursive_directory_iterator(r.tmp.path)) {
        const std::string name = entry.path().filename().string();
        CHECK(name != "postal_polygons.bin" && name != "postal_vertices.bin");
    }
    // The slots' sidecars beside the exact tier only.
    for (const char* sidecar : {"/admin_polygons.osm_ids", "/arc_index.osm_ids", "/arc_index.fallback.osm_ids"}) {
        CHECK(std::filesystem::exists(r.exact_dir + sidecar));
        CHECK(!std::filesystem::exists(r.simplified_dir + sidecar));
    }
}

TEST(each_dir_of_polygons_holds_the_own_names_of_those_named_by_their_nodes) {
    // admin_own_names.bin beside each admin_polygons.bin: the slot and the own name of each
    // polygon that goes by its place node's English name, ascending by slot. The boundary tiers
    // hold the borough's and the city's at their slots, the same bytes in both; admin-minimal/
    // the city's alone at its own slot, in its own core strings.
    const Region r;
    const std::vector<std::pair<uint32_t, uint32_t>> tiers = own_names_of(r.exact_dir);
    REQUIRE(tiers.size() == 2);
    CHECK(tiers[0].first == 1 && r.shared_name(tiers[0].second) == "Altstadt");
    CHECK(tiers[1].first == 2 && r.shared_name(tiers[1].second) == "Hafen");
    CHECK(file_bytes(r.simplified_dir + "/" + kAdminOwnNamesFile) == file_bytes(r.exact_dir + "/" + kAdminOwnNamesFile));
    CHECK(r.shared_name(polygons_of(r.exact_dir)[2].name_id) == "Harbour");

    const std::vector<std::pair<uint32_t, uint32_t>> own = own_names_of(r.own_dir);
    REQUIRE(own.size() == 1);
    CHECK_EQ(own[0].first, 1u);
    CHECK_EQ(name_in(r.own_dir, own[0].second), std::string("Hafen"));
    CHECK_EQ(name_in(r.own_dir, polygons_of(r.own_dir)[1].name_id), std::string("Harbour"));
}

namespace {

// What the server reads at a name id of a dataset holding admin-minimal's
// and its landmarks' strings (StringPool::get): the core's or the POI tier's.
std::string name_through(const std::string& own_dir, uint32_t id) {
    const auto tiers = layout_of(own_dir);
    REQUIRE(tiers.size() > STR_TIER_POI);
    if (id == NO_DATA) return "";
    if (id >= tiers[0].first && id < tiers[0].second) return name_in(own_dir, id);
    if (id < tiers[STR_TIER_POI].first || id >= tiers[STR_TIER_POI].second) return "";
    const std::vector<std::string> poi = gctest::pool_strings(pool_bytes(own_dir + "/poi/strings_poi.bin"));
    REQUIRE(id - tiers[STR_TIER_POI].first < poi.size());
    return poi[id - tiers[STR_TIER_POI].first];
}

std::vector<PoiRecord> landmarks_of(const std::string& dir) {
    const std::vector<char> r = file_bytes(dir + "/poi_records.bin"), v = file_bytes(dir + "/poi_vertices.bin");
    const poi_files::Logical l = poi_files::decode(reinterpret_cast<const uint8_t*>(r.data()), r.size(),
                                                   reinterpret_cast<const uint8_t*>(v.data()), v.size());
    std::vector<PoiRecord> out(l.records.size() / sizeof(PoiRecord));
    if (!out.empty()) std::memcpy(out.data(), l.records.data(), l.records.size());
    return out;
}

std::vector<uint32_t> side_values(const std::string& path, const char* name) {
    const std::vector<char> bytes = file_bytes(path);
    std::vector<uint32_t> out;
    side_blocks::decode(name, reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size(),
                        [&](const uint32_t* values, size_t count) { out.insert(out.end(), values, values + count); });
    return out;
}

uint64_t side_count(const std::string& path, const char* name) { return side_values(path, name).size(); }

}  // namespace

TEST(cities_landmarks_are_written_beside_admin_minimal_in_one_layout) {
    const Region r(true);
    const std::string poi_dir = r.own_dir + "/poi";
    // One layout in both dirs: admin-minimal's core, then the landmarks' POI
    // names; the street name a landmark goes by is in the core now.
    CHECK(file_bytes(r.own_dir + "/strings_layout.json") == file_bytes(poi_dir + "/strings_layout.json"));
    CHECK(strings_of(pool_bytes(r.own_dir + "/strings_core.bin")) ==
          (std::vector<std::string>{"Atlantis", "Ford", "Hafen", "Harbour", "Market", "Mill", "Northern State"}));
    CHECK(strings_of(pool_bytes(poi_dir + "/strings_poi.bin")) == (std::vector<std::string>{"Lighthouse"}));
    const auto tiers = layout_of(r.own_dir);
    const uint32_t core = static_cast<uint32_t>(strings_of(pool_bytes(r.own_dir + "/strings_core.bin")).size());
    REQUIRE(tiers.size() == 7u);
    CHECK(tiers[0] == (std::pair<uint32_t, uint32_t>{0, core}));
    CHECK(tiers[STR_TIER_POI] == (std::pair<uint32_t, uint32_t>{core, core + 1}));
    CHECK_EQ(tiers[STR_TIER_TAGS_CORE].first, core + 1);

    // Every landmark reads its shared name through that layout, as a point.
    const std::vector<PoiRecord> landmarks = landmarks_of(poi_dir);
    REQUIRE(landmarks.size() == 2u);
    for (size_t k = 0; k < 2; k++) {
        CHECK(name_through(r.own_dir, landmarks[k].name_id) == r.shared_name(r.data.poi_records[k].name_id));
        CHECK_EQ(landmarks[k].vertex_count, 0u);
        CHECK_EQ(landmarks[k].parent_street_id, NO_DATA);
    }
    // Their parents in admin-minimal's slots: the city's (slot 1), the
    // dropped borough's parent's for the market.
    CHECK_EQ(landmarks[0].parent_poly_id, 1u);
    CHECK_EQ(landmarks[1].parent_poly_id, 1u);
    // The lighthouse at its outline's pole, with the circle of that outline
    // as the files store it: in its square arm, fitting it. The market at
    // its own point, a true point.
    namespace lc = landmark_circles;
    const PoiRecord& lighthouse = r.data.poi_records[0];
    const lc::Circle circle = lc::circle_of(poi_outlines::stored(Region::lighthouse_outline()), lighthouse.lat, lighthouse.lng);
    REQUIRE(circle.byte >= lc::kFirstCircle);
    CHECK(lc::radius_of(circle.byte) > 150 && lc::radius_of(circle.byte) < 260);
    const lc::Frame corner(12.2, 20.2);
    CHECK(corner.x(circle.lng) > 150 && corner.x(circle.lng) < 250);
    CHECK(corner.y(circle.lat) > 150 && corner.y(circle.lat) < 250);
    CHECK(landmarks[0].lat == circle.lat && landmarks[0].lng == circle.lng);
    CHECK(landmarks[1].lat == 12.25f && landmarks[1].lng == 20.25f);
    // A radius byte a record, no vertices but the pad, a tag row a record.
    CHECK(side_values(poi_dir + "/poi_radius.bin", "poi_radius.bin") ==
          (std::vector<uint32_t>{circle.byte, lc::kPoint}));
    CHECK_EQ(file_bytes(poi_dir + "/poi_vertices.bin").size(), poi_files::VERTEX_PAD);
    for (const char* names : {"/names-en", "/names-all"})
        CHECK_EQ(side_count(poi_dir + names + "/poi_tags.bin", "poi_tags.bin"), 2u);
    CHECK(std::filesystem::exists(poi_dir + "/poi_meta.json"));
    CHECK(std::filesystem::exists(poi_dir + "/cities_landmarks.osm_ids"));
    CHECK(!std::filesystem::exists(poi_dir + "/poi_imp.bin"));
}

TEST(admin_minimal_without_landmarks_writes_an_empty_landmarks_dir_and_its_old_layout) {
    const Region r;
    const std::string poi_dir = r.own_dir + "/poi";
    CHECK(file_bytes(r.own_dir + "/strings_layout.json") == file_bytes(poi_dir + "/strings_layout.json"));
    CHECK(landmarks_of(poi_dir).empty());
    CHECK_EQ(side_count(poi_dir + "/poi_radius.bin", "poi_radius.bin"), 0u);
    CHECK(pool_bytes(poi_dir + "/strings_poi.bin").empty());
}
