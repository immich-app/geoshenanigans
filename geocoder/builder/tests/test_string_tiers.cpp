// Unit tests for string_home_tier, string_starts, order_poi_strings_by_record
// and partition_strings_into_tiers (parsed_data.h).
#include "parsed_data.h"

#include "reorder.h"
#include "test_framework.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <string>
#include <vector>

using gctest::refusal_of;

// For test_patch_format.cpp, which can't include parsed_data.h beside
// patch_format.h.
std::vector<std::string> builder_string_tier_files() {
    return {std::begin(STR_TIER_FILENAMES), std::end(STR_TIER_FILENAMES)};
}

// --- string_home_tier ---

TEST(string_home_tier_picks_the_most_widely_downloaded_consumer_tier) {
    // Tier indices: 0 core, 1 street, 2 addr, 3 postcode, 4 poi.
    struct Case { uint8_t mask; uint8_t tier; };
    const Case cases[] = {
        {STR_TIER_BIT_CORE, 0},
        {STR_TIER_BIT_STREET, 1},
        {STR_TIER_BIT_ADDR, 2},
        {STR_TIER_BIT_POSTCODE, 3},
        {STR_TIER_BIT_POI, 4},
        // Postcodes that are also house numbers or street names: admin mode
        // downloads the postcode tier but neither of the others.
        {STR_TIER_BIT_ADDR | STR_TIER_BIT_POSTCODE, 3},
        {STR_TIER_BIT_STREET | STR_TIER_BIT_POSTCODE, 3},
        {STR_TIER_BIT_STREET | STR_TIER_BIT_ADDR, 1},
        // POI names shared outside core: the poi tier pairs with any mode.
        {STR_TIER_BIT_POI | STR_TIER_BIT_STREET, 0},
        {STR_TIER_BIT_POI | STR_TIER_BIT_ADDR, 0},
        {STR_TIER_BIT_POI | STR_TIER_BIT_POSTCODE, 0},
        {STR_TIER_BIT_POI | STR_TIER_BIT_CORE, 0},
        {STR_TIER_BIT_CORE | STR_TIER_BIT_STREET | STR_TIER_BIT_ADDR, 0},
        // A string no record uses isn't written.
        {0, STR_TIER_NONE},
        // A way's original name alone isn't written either; beside a shipped
        // consumer it weighs as a street name.
        {STR_TIER_BIT_WAY_ORIG_NAME, STR_TIER_NONE},
        {STR_TIER_BIT_WAY_ORIG_NAME | STR_TIER_BIT_STREET, 1},
        {STR_TIER_BIT_WAY_ORIG_NAME | STR_TIER_BIT_CORE, 0},
        {STR_TIER_BIT_WAY_ORIG_NAME | STR_TIER_BIT_POI, 0},
        {STR_TIER_BIT_WAY_ORIG_NAME | STR_TIER_BIT_ADDR, 1},
        {STR_TIER_BIT_WAY_ORIG_NAME | STR_TIER_BIT_POSTCODE, 3},
    };
    for (const auto& c : cases) CHECK_EQ(string_home_tier(c.mask), c.tier);
}

// --- string_starts ---

TEST(string_starts_indexes_only_string_starts) {
    const std::string bytes("ab\0\0cde\0", 8);
    const std::vector<char> pool(bytes.begin(), bytes.end());
    const RankedBits starts = string_starts(pool);
    CHECK_EQ(starts.count(), 3u);
    CHECK_EQ(starts.index(0), 0u);
    CHECK_EQ(starts.index(3), 1u);  // the empty string
    CHECK_EQ(starts.index(4), 2u);
    CHECK_EQ(starts.index(1), RankedBits::npos);
    CHECK_EQ(starts.index(7), RankedBits::npos);
    CHECK_EQ(starts.index(8), RankedBits::npos);
    CHECK_EQ(starts.index(NO_DATA), RankedBits::npos);
    CHECK(starts.ones() == std::vector<uint32_t>({0, 3, 4}));
}

TEST(string_starts_ranks_across_blocks_for_any_thread_count) {
    std::vector<char> pool;
    std::vector<uint32_t> expect;
    for (size_t i = 0; pool.size() < 3000000; i++) {
        expect.push_back(static_cast<uint32_t>(pool.size()));
        pool.insert(pool.end(), i % 150, 'x');
        pool.push_back('\0');
    }
    for (unsigned threads : {1u, 5u, 64u}) {
        const RankedBits starts = string_starts(pool, threads);
        REQUIRE(starts.count() == expect.size());
        CHECK(starts.ones(threads) == expect);
        bool all = true;
        for (size_t s = 0; s < expect.size(); s++) {
            all = all && starts.index(expect[s]) == s;
            // The previous string's terminator, unless that string is empty.
            if (s > 0 && expect[s] - 1 != expect[s - 1])
                all = all && starts.index(expect[s] - 1) == RankedBits::npos;
        }
        CHECK(all);
    }
}

// --- order_poi_strings_by_record ---

namespace {

// A build whose POI records name `names` (one record each, with its POI
// tier; "" for no name) and whose admin polygons name `core`, its strings
// partitioned as the canonical sort leaves them.
ParsedData poi_build(const std::vector<std::pair<std::string, uint8_t>>& names,
                     const std::vector<std::string>& core = {}) {
    ParsedData d;
    for (const auto& [name, tier] : names) {
        PoiRecord pr{};
        pr.name_id = name.empty() ? NO_DATA : d.string_pool.intern(name);
        pr.vertex_offset = NO_DATA;
        pr.tier = tier;
        d.poi_records.push_back(pr);
    }
    for (const auto& name : core) {
        AdminPolygon ap{};
        ap.name_id = d.string_pool.intern(name);
        d.admin_polygons.push_back(ap);
    }
    partition_strings_into_tiers(d);
    return d;
}

std::string tier_bytes(const ParsedData& d, size_t t) {
    return std::string(d.strings_tiers[t].begin(), d.strings_tiers[t].end());
}

// Each POI record's name as its id reads in the tiers ("-" for none).
std::vector<std::string> poi_names(const ParsedData& d) {
    std::vector<std::string> out;
    for (const auto& pr : d.poi_records) out.push_back(pr.name_id == NO_DATA ? "-" : std::string(d.get_string(pr.name_id)));
    return out;
}

std::string tiers_back_to_back(const ParsedData& d) {
    std::string out;
    for (size_t t = 0; t < STR_TIER_COUNT; t++) out += tier_bytes(d, t);
    return out;
}

}  // namespace

TEST(order_poi_strings_lays_names_out_by_their_first_record) {
    ParsedData d = poi_build({{"zoo", 1}, {"cafe", 3}, {"zoo", 2}, {"", 1},
                              {"bank", 3}, {"Main", 1}, {"cafe", 1}},
                             {"Main"});
    REQUIRE(tier_bytes(d, STR_TIER_POI) == std::string("bank\0cafe\0zoo\0", 14));
    const std::vector<std::string> names = poi_names(d);
    const std::string core = tier_bytes(d, 0);
    const auto bases = d.strings_tier_bases;

    order_poi_strings_by_record(d);

    // cafe's home is tier 1 (its last record); Main is a core name.
    CHECK(tier_bytes(d, STR_TIER_POI) == std::string("zoo\0cafe\0bank\0", 14));
    CHECK(d.strings_tier_starts[STR_TIER_POI] == std::vector<uint32_t>({0, 4, 9}));
    CHECK(d.poi_tier_string_ends == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 2, 2, 3}));
    CHECK(d.poi_tier_string_bytes == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 9, 9, 14}));
    CHECK(poi_names(d) == names);
    CHECK_EQ(d.poi_records[0].name_id, bases[STR_TIER_POI]);
    CHECK(tier_bytes(d, 0) == core);
    CHECK(d.strings_tier_bases == bases);
    CHECK(d.string_pool.data().empty());
}

TEST(order_poi_strings_puts_each_poi_tiers_names_first) {
    // pub's home is tier 1 (record 3), inn's tier 2, bar's tier 3: tier 1's
    // names zoo and pub come first, in the order of their tier 1 records.
    ParsedData d = poi_build({{"pub", 3}, {"inn", 2}, {"zoo", 1}, {"pub", 1}, {"bar", 3}, {"inn", 3}});
    const std::vector<std::string> names = poi_names(d);
    order_poi_strings_by_record(d);
    CHECK(tier_bytes(d, STR_TIER_POI) == std::string("zoo\0pub\0inn\0bar\0", 16));
    CHECK(d.poi_tier_string_ends == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 2, 3, 4}));
    CHECK(d.poi_tier_string_bytes == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 8, 12, 16}));
    CHECK(poi_names(d) == names);
}

TEST(order_poi_strings_homes_a_name_in_the_tier_of_its_records_water_kind) {
    // A pier (tier 3) that is a bay (tier 2) ships in poi/notable as the
    // bay, whose head of the tier then holds its name.
    ParsedData d = poi_build({{"zoo", 1}, {"Harbour Bay", 3}, {"bar", 3}});
    d.poi_records[1].category = static_cast<uint8_t>(PoiCategory::PIER);
    d.poi_records[1].flags = poi_flags_with_water(0, PoiCategory::BAY);
    const std::vector<std::string> names = poi_names(d);
    order_poi_strings_by_record(d);
    CHECK(tier_bytes(d, STR_TIER_POI) == std::string("zoo\0Harbour Bay\0bar\0", 20));
    CHECK(d.poi_tier_string_ends == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 1, 2, 3}));
    CHECK(d.poi_tier_string_bytes == (std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1>{0, 4, 16, 20}));
    CHECK(poi_names(d) == names);
}

TEST(order_poi_strings_matches_a_serial_walk_for_any_thread_count) {
    uint64_t seed = 31;
    auto rnd = [&](uint32_t n) { seed = seed * 6364136223846793005ull + 1442695040888963407ull; return (uint32_t)(seed >> 33) % n; };
    std::vector<std::pair<std::string, uint8_t>> names;
    for (int i = 0; i < 300000; i++)
        names.push_back({rnd(50) == 0 ? "" : "poi " + std::to_string(rnd(60000)), static_cast<uint8_t>(1 + rnd(3))});
    const ParsedData before = poi_build(names, {"poi 7", "poi 8"});

    // By home tier (the lowest tier of a record naming it), each name at the
    // first record of its home tier, then the ones no record names.
    const uint32_t base = before.strings_tier_bases[STR_TIER_POI];
    const uint32_t n = before.strings_tier_bases[STR_TIER_POI + 1] - base;
    std::string want;
    uint32_t placed = 0;
    std::unordered_map<uint32_t, uint32_t> moved;  // old id → new
    auto place = [&](uint32_t id) {
        if (moved.count(id)) return;
        moved[id] = base + placed++;
        want += before.get_string(id);
        want.push_back('\0');
    };
    std::unordered_map<uint32_t, uint8_t> home;
    for (const auto& pr : before.poi_records)
        if (pr.name_id != NO_DATA && pr.name_id >= base) {
            auto [it, fresh] = home.emplace(pr.name_id, pr.tier);
            if (!fresh) it->second = std::min(it->second, pr.tier);
        }
    std::array<uint32_t, POI_MAX_SHIPPED_TIER + 1> ends{}, bytes{};
    for (uint8_t t = 0; t <= POI_MAX_SHIPPED_TIER; t++) {
        for (const auto& pr : before.poi_records)
            if (pr.tier == t && pr.name_id != NO_DATA && pr.name_id >= base && home.at(pr.name_id) == t) place(pr.name_id);
        ends[t] = placed;
        bytes[t] = static_cast<uint32_t>(want.size());
    }
    for (uint32_t k = 0; k < n; k++) place(base + k);
    REQUIRE(ends[POI_MAX_SHIPPED_TIER] == n);  // no unused name

    for (unsigned threads : {1u, 3u, 8u, 64u}) {
        ParsedData d = poi_build(names, {"poi 7", "poi 8"});
        order_poi_strings_by_record(d, threads);
        CHECK(tier_bytes(d, STR_TIER_POI) == want);
        CHECK(d.poi_tier_string_ends == ends);
        CHECK(d.poi_tier_string_bytes == bytes);
        CHECK_EQ(d.strings_tier_starts[STR_TIER_POI].size(), size_t(n));
        bool all = true;
        for (size_t i = 0; i < d.poi_records.size(); i++) {
            const uint32_t old = before.poi_records[i].name_id;
            const uint32_t expect = old != NO_DATA && old >= base ? moved.at(old) : old;
            all = all && d.poi_records[i].name_id == expect;
            all = all && (old == NO_DATA || strcmp(d.get_string(expect), before.get_string(old)) == 0);
        }
        CHECK(all);
    }
}

TEST(poi_dir_strings_hold_the_names_of_the_dirs_pois) {
    // Each POI dir's head of the tier holds every name its records use, and
    // the major dir's holds no name only a less important POI uses.
    uint64_t seed = 37;
    auto rnd = [&](uint32_t n) { seed = seed * 6364136223846793005ull + 1442695040888963407ull; return (uint32_t)(seed >> 33) % n; };
    std::vector<std::pair<std::string, uint8_t>> names;
    for (int i = 0; i < 20000; i++) names.push_back({"poi " + std::to_string(rnd(5000)), static_cast<uint8_t>(rnd(4))});
    ParsedData d = poi_build(names);
    // Before the ordering every dir ships the whole tier.
    CHECK_EQ(poi_dir_strings(d, 1).size(), d.strings_tiers[STR_TIER_POI].size());
    order_poi_strings_by_record(d);
    const uint32_t base = d.strings_tier_bases[STR_TIER_POI];
    std::unordered_map<uint32_t, uint8_t> home;
    for (const auto& pr : d.poi_records) {
        auto [it, fresh] = home.emplace(pr.name_id, pr.tier);
        if (!fresh) it->second = std::min(it->second, pr.tier);
    }
    for (uint8_t t = 0; t <= POI_MAX_SHIPPED_TIER; t++) {
        const std::string_view head = poi_dir_strings(d, t);
        const uint32_t strings = d.poi_tier_string_ends[t];
        CHECK(std::string_view(d.strings_tiers[STR_TIER_POI].data(), head.size()) == head);
        CHECK_EQ(size_t(std::count(head.begin(), head.end(), '\0')), size_t(strings));
        CHECK(head.empty() || head.back() == '\0');
        bool in = true, out = true;
        for (const auto& [name_id, h] : home) {
            const bool inside = name_id - base < strings;
            if (h <= t) in = in && inside;
            else out = out && !inside;
        }
        CHECK(in);
        CHECK(out);
    }
    CHECK_EQ(poi_dir_strings(d, POI_MAX_SHIPPED_TIER).size(), d.strings_tiers[STR_TIER_POI].size());
}

TEST(order_poi_strings_puts_names_no_record_uses_last) {
    // Partitioning never leaves such a name; the order stays a permutation.
    ParsedData d;
    const std::string bytes("a\0b\0c\0", 6);
    d.strings_tiers[STR_TIER_POI].assign(bytes.begin(), bytes.end());
    d.strings_tier_starts[STR_TIER_POI] = {0, 2, 4};
    d.strings_tier_bases = {0, 0, 0, 0, 0, 3, 3, 3, 3};
    PoiRecord pr{};
    pr.name_id = 2;  // "c"
    pr.tier = 1;
    d.poi_records.push_back(pr);
    order_poi_strings_by_record(d);
    CHECK(tier_bytes(d, STR_TIER_POI) == std::string("c\0a\0b\0", 6));
    CHECK(d.strings_tier_starts[STR_TIER_POI] == std::vector<uint32_t>({0, 2, 4}));
    CHECK_EQ(d.poi_records[0].name_id, 0u);
    CHECK_EQ(d.poi_tier_string_ends[1], 1u);
}

TEST(order_poi_strings_leaves_a_build_without_poi_names_alone) {
    ParsedData d = poi_build({{"", 1}}, {"Main"});
    const std::string pool(d.string_pool.data().begin(), d.string_pool.data().end());
    order_poi_strings_by_record(d);
    CHECK(d.strings_tiers[STR_TIER_POI].empty());
    CHECK(std::string(d.string_pool.data().begin(), d.string_pool.data().end()) == pool);
}

TEST(order_poi_strings_refuses_a_tier_whose_strings_are_not_its_ids) {
    ParsedData d = poi_build({{"zoo", 1}});
    d.strings_tier_starts[STR_TIER_POI].push_back(4);
    CHECK_EQ(refusal_of<std::logic_error>([&] { order_poi_strings_by_record(d); }),
             std::string("order_poi_strings_by_record: the POI tier's strings are not its ids"));
}

TEST(order_poi_strings_refuses_a_poi_of_a_tier_no_dir_ships) {
    // classify_poi gives no POI such a tier; its name would have no place.
    ParsedData d = poi_build({{"zoo", 1}, {"bank", POI_MAX_SHIPPED_TIER + 1}});
    CHECK_EQ(refusal_of<std::logic_error>([&] { order_poi_strings_by_record(d); }),
             std::string("order_poi_strings_by_record: a POI of a tier no dir ships"));
}

TEST(order_poi_strings_refuses_a_poi_of_a_tier_no_dir_ships_with_no_poi_names) {
    // Its name is a boundary's too, so it lives in core and the POI tier is empty.
    ParsedData d = poi_build({{"Main", POI_MAX_SHIPPED_TIER + 1}}, {"Main"});
    CHECK(d.strings_tiers[STR_TIER_POI].empty());
    CHECK_EQ(refusal_of<std::logic_error>([&] { order_poi_strings_by_record(d); }),
             std::string("order_poi_strings_by_record: a POI of a tier no dir ships"));
}

// --- partition_strings_into_tiers ---

TEST(partition_writes_no_string_no_record_uses) {
    // An addr:street value parent linking replaced by its street's name:
    // still in the pool, but no record holds it.
    ParsedData d;
    d.string_pool.intern("Viale Bonatelli 43, 25032 Chiari (BS)");
    AdminPolygon ap{};
    ap.name_id = d.string_pool.intern("Chiari");
    d.admin_polygons.push_back(ap);
    partition_strings_into_tiers(d);
    CHECK(tiers_back_to_back(d) == std::string("Chiari\0", 7));
    CHECK_EQ(d.strings_tier_bases[STR_TIER_COUNT], 1u);
    CHECK_EQ(d.admin_polygons[0].name_id, 0u);
}

TEST(partition_writes_no_original_name_of_a_way) {
    // A way named by name:en keeps its original name only for the addr:street
    // match; an original name that is also a way's name stays.
    ParsedData d;
    WayHeader translated{}, untranslated{};
    translated.name_id = d.string_pool.intern("Hrushevskoho Street");
    untranslated.name_id = d.string_pool.intern("淡路坂");
    d.ways = {translated, untranslated};
    d.way_orig_name_ids = {d.string_pool.intern("вулиця Грушевського"), untranslated.name_id};
    partition_strings_into_tiers(d);
    const std::string street = std::string("Hrushevskoho Street") + '\0' + "淡路坂" + '\0';
    CHECK(tiers_back_to_back(d) == street);
    CHECK(tier_bytes(d, 1) == street);
    CHECK(d.way_orig_name_ids.empty());
}

TEST(partition_keeps_a_string_a_way_s_original_name_shares_where_a_street_name_would) {
    // Zulu names a POI and is a translated way's original name, 7 a house
    // number and another's. Equidistant POIs go to the first in record order,
    // and the records sort on their strings' ids: Zulu stays in core, so
    // its POI still comes before Alpha's.
    ParsedData d;
    WayHeader way{};
    way.name_id = d.string_pool.intern("Main Street");
    d.ways = {way, way};
    d.way_orig_name_ids = {d.string_pool.intern("Zulu"), d.string_pool.intern("7")};
    for (const char* name : {"Alpha", "Zulu"}) {
        PoiRecord pr{};
        pr.name_id = d.string_pool.intern(name);
        pr.vertex_offset = NO_DATA;
        pr.parent_street_id = way.name_id;
        pr.tier = 1;
        d.poi_records.push_back(pr);
    }
    AddrPoint a{};
    a.street_id = way.name_id;
    a.housenumber_id = d.string_pool.intern("7");
    a.vertex_offset = NO_DATA;
    d.addr_points.push_back(a);
    partition_strings_into_tiers(d);
    CHECK(tier_bytes(d, 0) == std::string("Zulu\0", 5));
    CHECK(tier_bytes(d, 1) == std::string("7\0Main Street\0", 14));
    CHECK(tier_bytes(d, 2).empty());
    CHECK(tier_bytes(d, STR_TIER_POI) == std::string("Alpha\0", 6));
    std::vector<float> elevations;
    std::vector<uint32_t> qids;
    reorder_pois(d, elevations, qids, {});
    CHECK(poi_names(d) == std::vector<std::string>({"Zulu", "Alpha"}));
}

TEST(partition_keeps_the_own_name_of_a_polygon_named_by_its_node_as_a_core_string) {
    // Сосновка's boundary goes by its town node's English name, Sosnovka, and keeps its own name
    // aside for the addr:city crosscheck and place search: a core string though no record is
    // named so, which an addr:city of that name keeps; Тамбов names nothing that ships.
    ParsedData d;
    d.string_pool.intern("Тамбов");
    AdminPolygon renamed{}, other{};
    renamed.name_id = d.string_pool.intern("Sosnovka");
    renamed.own_name_id = d.string_pool.intern("Сосновка");
    other.name_id = d.string_pool.intern("Кирсанов");
    d.admin_polygons = {renamed, other};
    WayHeader way{};
    way.name_id = d.string_pool.intern("улица Ленина");
    d.ways.push_back(way);
    for (const char* city : {"Сосновка", "Тамбов"}) {
        AddrPoint a{};
        a.street_id = way.name_id;
        a.housenumber_id = d.string_pool.intern("1");
        a.vertex_offset = NO_DATA;
        d.addr_points.push_back(a);
        d.addr_city_ids.push_back(d.string_pool.intern(city));
    }
    partition_strings_into_tiers(d);
    const std::string core = std::string("Sosnovka") + '\0' + "Кирсанов" + '\0' + "Сосновка" + '\0';
    CHECK(tier_bytes(d, 0) == core);
    CHECK_EQ(d.admin_polygons[0].name_id, 0u);
    CHECK_EQ(d.admin_polygons[0].own_name_id, 2u);  // its rank in core
    CHECK_EQ(d.admin_polygons[1].own_name_id, NO_DATA);
    REQUIRE(d.addr_city_ids.size() == size_t(2));
    CHECK_EQ(d.addr_city_ids[0], d.admin_polygons[0].own_name_id);
    CHECK_EQ(d.addr_city_ids[1], NO_DATA);
}

TEST(partition_keeps_an_addr_city_only_where_its_string_is_a_core_one_and_writes_none) {
    // Drexel Hill names a place node and Upper Darby a boundary, so both are
    // core strings; Garrett Road names only a street, Lansdowne nothing at
    // all. The values mark no tier: the tiers are the ones a build without
    // them lays out, and a value that isn't a core string is none.
    auto build = [](bool cities) {
        ParsedData d;
        PlaceNode pn{};
        pn.name_id = d.string_pool.intern("Drexel Hill");
        d.place_nodes.push_back(pn);
        AdminPolygon ap{};
        ap.name_id = d.string_pool.intern("Upper Darby");
        d.admin_polygons.push_back(ap);
        WayHeader way{};
        way.name_id = d.string_pool.intern("Garrett Road");
        d.ways.push_back(way);
        for (const char* number : {"1", "2", "3", "4", "5"}) {
            AddrPoint a{};
            a.street_id = way.name_id;
            a.housenumber_id = d.string_pool.intern(number);
            a.vertex_offset = NO_DATA;
            d.addr_points.push_back(a);
        }
        if (cities)
            for (const char* city : {"Drexel Hill", "Upper Darby", "Garrett Road", "Lansdowne"})
                d.addr_city_ids.push_back(d.string_pool.intern(city));
        if (cities) d.addr_city_ids.push_back(NO_DATA);
        partition_strings_into_tiers(d);
        return d;
    };
    const ParsedData with = build(true), without = build(false);
    CHECK(with.strings_tiers == without.strings_tiers);
    CHECK(with.strings_tier_bases == without.strings_tier_bases);
    REQUIRE(with.addr_points.size() == without.addr_points.size());
    CHECK(std::memcmp(with.addr_points.data(), without.addr_points.data(), with.addr_points.size() * sizeof(AddrPoint)) == 0);
    REQUIRE(with.addr_city_ids.size() == size_t(5));
    CHECK(tier_bytes(with, 0) == std::string("Drexel Hill\0Upper Darby\0", 24));
    CHECK_EQ(with.addr_city_ids[0], with.place_nodes[0].name_id);
    CHECK_EQ(with.addr_city_ids[1], with.admin_polygons[0].name_id);
    CHECK(with.addr_city_ids[1] != with.addr_city_ids[0]);
    for (size_t i = 2; i < 5; i++) CHECK_EQ(with.addr_city_ids[i], NO_DATA);
    CHECK(without.addr_city_ids.empty());
}

TEST(partition_keeps_no_addr_city_a_place_or_boundary_does_not_name_though_its_string_is_core) {
    // Kingsway names a street and a POI, which puts it in core though no
    // place node or boundary has it; Drexel Hill names a place node. An
    // addr:city of Kingsway is none.
    ParsedData d;
    PlaceNode pn{};
    pn.name_id = d.string_pool.intern("Drexel Hill");
    d.place_nodes.push_back(pn);
    WayHeader way{};
    way.name_id = d.string_pool.intern("Kingsway");
    d.ways.push_back(way);
    PoiRecord pr{};
    pr.name_id = way.name_id;
    pr.vertex_offset = NO_DATA;
    pr.tier = 1;
    d.poi_records.push_back(pr);
    for (const char* number : {"1", "2"}) {
        AddrPoint a{};
        a.street_id = way.name_id;
        a.housenumber_id = d.string_pool.intern(number);
        a.vertex_offset = NO_DATA;
        d.addr_points.push_back(a);
    }
    d.addr_city_ids = {way.name_id, pn.name_id};
    partition_strings_into_tiers(d);
    REQUIRE(tier_bytes(d, 0) == std::string("Drexel Hill\0Kingsway\0", 21));
    CHECK_EQ(d.addr_city_ids[0], NO_DATA);
    CHECK_EQ(d.addr_city_ids[1], d.place_nodes[0].name_id);
}
