#pragma once
// Nominatim's ranks of the boundaries and places the builder keeps:
// settings/address-levels.json as the public server ranks by it, master at
// a382252 (2026-11-21), each entry a (rank_search, rank_address) pair, a
// country's entries before the default ones. Master's next revision
// (e7e7085) ranks place=square 26 and adds subdistrict (14), plot (25) and
// archipelago (16, 0); the server doesn't rank by it yet, a square node it
// first indexed on 2026-11-22 ranking 25. Square nodes follow the newer
// node rank independently of the area table. rank_address.h gives every polygon
// and place node its final rank_address from these, and the dirs carry it;
// nothing else ranks.
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

#include "country_code.h"
#include "types.h"

// A tag's rank_search, which orders Nominatim's indexing, and rank_address.
struct PlaceRanks {
    uint8_t search = 0, address = 0;
};
inline bool operator==(const PlaceRanks& a, const PlaceRanks& b) { return a.search == b.search && a.address == b.address; }

// The ranks of boundary=administrative at admin_level in the country `cc`
// (packed upper case, 0 where unknown): address-levels.json's
// administrativeN, the country's first. A level the file has no entry for
// ranks 0.
inline PlaceRanks admin_ranks(uint16_t cc, uint8_t admin_level) {
    constexpr auto pack = pack_country_code;
    auto both = [](uint8_t rank) { return PlaceRanks{rank, rank}; };
    auto out = [](uint8_t search) { return PlaceRanks{search, 0}; };
    switch (cc) {
        case pack('A','U'): if (admin_level == 6) return out(12); break;
        case pack('B','E'): switch (admin_level) {
            case 3: return out(5); case 4: return both(6); case 5: return out(7);
            case 6: return both(8); case 7: return both(12); case 8: return both(14);
            case 9: return both(16); case 10: return both(18); default: break; } break;
        case pack('B','R'): switch (admin_level) {
            case 5: return out(10); case 6: return out(12); case 7: return out(14); default: break; } break;
        case pack('C','Z'): switch (admin_level) {
            case 5: return both(12); case 6: return out(13); case 7: return out(14);
            case 8: return both(14); case 9: return both(15); case 10: return both(16); default: break; } break;
        case pack('D','E'): if (admin_level == 5) return out(10); break;
        case pack('E','S'): switch (admin_level) {
            case 5: return out(10); case 6: return both(10); case 7: return both(12);
            case 10: return both(22); default: break; } break;
        case pack('I','D'): switch (admin_level) {
            case 5: return both(12); case 6: return both(14); case 7: return both(16);
            case 8: return both(20); case 9: return both(22); case 10: return both(24); default: break; } break;
        case pack('J','P'): switch (admin_level) {
            case 7: return both(16); case 8: return both(18); case 9: return both(20);
            case 10: return both(22); case 11: return both(24); default: break; } break;
        case pack('N','L'): switch (admin_level) {
            case 7: return out(13); case 8: return both(14); case 9: return out(15);
            case 10: return both(16); default: break; } break;
        case pack('N','O'):
        case pack('S','E'): switch (admin_level) {
            case 3: return both(8); case 4: return both(12); default: break; } break;
        case pack('R','U'): switch (admin_level) {
            case 5: return out(10); case 7: return out(13); case 8: return both(14); default: break; } break;
        default: break;
    }
    // Default: rank 2 * admin_level for levels 2..12.
    if (admin_level >= 2 && admin_level <= 12) return both(static_cast<uint8_t>(admin_level * 2));
    return {};
}

inline uint8_t admin_rank_address(uint16_t cc, uint8_t admin_level) { return admin_ranks(cc, admin_level).address; }

// A place=* value, each of address-levels.json's `place` keys its own (and
// Spain's civil_parish); OTHER for any other value, which the file's "" entry
// ranks. It is what the builder holds of a place tag; AdminPlaceType, which
// labels a polygon, holds 15 of them.
enum class PlaceValue : uint8_t {
    NONE = 0,  // no place tag
    OTHER,
    SEA, ISLAND, ISLET, CONTINENT, COUNTRY, STATE, PROVINCE, REGION, COUNTY, DISTRICT, MUNICIPALITY, CITY, TOWN,
    BOROUGH, VILLAGE, SUBURB, HAMLET, CROFT, SUBDIVISION, ALLOTMENTS, NEIGHBOURHOOD, QUARTER, ISOLATED_DWELLING,
    FARM, CITY_BLOCK, MOUNTAIN_PASS, SQUARE, LOCALITY, HOUSES, HOUSE, CIVIL_PARISH,
};

// The PlaceValue of a place tag's value; NONE for none or an empty one.
inline PlaceValue place_value_of(const char* value) {
    if (!value || !value[0]) return PlaceValue::NONE;
    static constexpr std::pair<const char*, PlaceValue> kValues[] = {
        {"sea", PlaceValue::SEA}, {"island", PlaceValue::ISLAND}, {"islet", PlaceValue::ISLET},
        {"continent", PlaceValue::CONTINENT}, {"country", PlaceValue::COUNTRY}, {"state", PlaceValue::STATE},
        {"province", PlaceValue::PROVINCE}, {"region", PlaceValue::REGION}, {"county", PlaceValue::COUNTY},
        {"district", PlaceValue::DISTRICT}, {"municipality", PlaceValue::MUNICIPALITY}, {"city", PlaceValue::CITY},
        {"town", PlaceValue::TOWN}, {"borough", PlaceValue::BOROUGH}, {"village", PlaceValue::VILLAGE},
        {"suburb", PlaceValue::SUBURB}, {"hamlet", PlaceValue::HAMLET}, {"croft", PlaceValue::CROFT},
        {"subdivision", PlaceValue::SUBDIVISION}, {"allotments", PlaceValue::ALLOTMENTS},
        {"neighbourhood", PlaceValue::NEIGHBOURHOOD}, {"quarter", PlaceValue::QUARTER},
        {"isolated_dwelling", PlaceValue::ISOLATED_DWELLING}, {"farm", PlaceValue::FARM},
        {"city_block", PlaceValue::CITY_BLOCK}, {"mountain_pass", PlaceValue::MOUNTAIN_PASS},
        {"square", PlaceValue::SQUARE}, {"locality", PlaceValue::LOCALITY}, {"houses", PlaceValue::HOUSES},
        {"house", PlaceValue::HOUSE}, {"civil_parish", PlaceValue::CIVIL_PARISH},
    };
    for (const auto& [name, v] : kValues)
        if (std::strcmp(value, name) == 0) return v;
    return PlaceValue::OTHER;
}

// The PlaceValue of the place tag of a boundary=administrative relation or
// way: Nominatim's import keeps it in the boundary's extratags, which rank,
// link and label it, but for a value beginning "isl" (island, islet), which
// makes a place row of its own instead (init.lua process_tags:740-745).
inline PlaceValue boundary_place_value(const char* value) {
    if (value && std::strncmp(value, "isl", 3) == 0) return PlaceValue::NONE;
    return place_value_of(value);
}

// The admin_level Nominatim's import reads from the tag `value` (init.lua
// :306-311): Lua's tonumber of it where that is a whole number of 1 to 15,
// else 15, which address-levels.json gives no administrative rank (the
// boundary default's [25, 0]), so that the object is in no address and
// links no place node: "5;6", "6.5", "261" and a missing tag are all 15.
// tonumber reads a number as strtod does in the C locale, with blanks round
// it.
inline uint8_t nominatim_admin_level(const char* value) {
    if (!value) return 15;
    char* end = nullptr;
    const double level = std::strtod(value, &end);
    if (end == value) return 15;
    while (*end == ' ' || (*end >= '\t' && *end <= '\r')) end++;
    if (*end != '\0' || !(level >= 1 && level <= 15) || level != std::floor(level)) return 15;
    return static_cast<uint8_t>(level);
}

// The ranks of a place tag of value `v` in the country `cc` (packed upper
// case, 0 where unknown): address-levels.json's `place` entries, the
// country's first (ca, de, es, id, ru, sa), then the defaults, a value of
// none of them taking the "" entry's. No place tag ranks nothing.
inline PlaceRanks place_value_ranks(uint16_t cc, PlaceValue v) {
    constexpr auto pack = pack_country_code;
    auto both = [](uint8_t rank) { return PlaceRanks{rank, rank}; };
    switch (v) {
        case PlaceValue::NONE: return {};
        case PlaceValue::SEA: case PlaceValue::CONTINENT: return {2, 0};
        case PlaceValue::ISLAND: return {17, 0};
        case PlaceValue::ISLET: return {20, 0};
        case PlaceValue::COUNTRY: return {4, 0};
        case PlaceValue::STATE: return {8, 0};
        case PlaceValue::PROVINCE:
            if (cc == pack('E', 'S')) return both(10);
            if (cc == pack('S', 'A')) return both(12);
            return {8, 0};
        case PlaceValue::REGION:
            if (cc == pack('D', 'E')) return {10, 0};
            return {18, 0};
        case PlaceValue::COUNTY:
            if (cc == pack('C', 'A') || cc == pack('D', 'E')) return {12, 0};
            return both(12);
        case PlaceValue::DISTRICT: return both(12);
        case PlaceValue::MUNICIPALITY:
            if (cc == pack('I', 'D') || cc == pack('R', 'U') || cc == pack('S', 'A')) return both(18);
            return both(14);
        case PlaceValue::CITY: return both(16);
        case PlaceValue::TOWN: return {18, 16};
        case PlaceValue::BOROUGH: return both(18);
        case PlaceValue::VILLAGE: return {19, 16};
        case PlaceValue::SUBURB: return {19, 20};
        case PlaceValue::HAMLET: case PlaceValue::CROFT: return both(20);
        case PlaceValue::SUBDIVISION: case PlaceValue::ALLOTMENTS: return both(22);
        case PlaceValue::NEIGHBOURHOOD: return both(24);
        case PlaceValue::QUARTER: return {20, 22};
        case PlaceValue::ISOLATED_DWELLING: case PlaceValue::FARM: return {22, 25};
        case PlaceValue::CITY_BLOCK: case PlaceValue::MOUNTAIN_PASS: case PlaceValue::SQUARE:
        case PlaceValue::LOCALITY: return both(25);
        case PlaceValue::HOUSES: return {28, 0};
        case PlaceValue::HOUSE: return both(30);
        case PlaceValue::CIVIL_PARISH:
            if (cc == pack('E', 'S')) return both(18);
            return {22, 0};
        case PlaceValue::OTHER: return {22, 0};
    }
    return {};
}

// The type that labels a polygon of a place value (get_label_tag returns the
// value itself), NONE where AdminPlaceType holds no such type; and back.
inline AdminPlaceType place_label_of(PlaceValue v) {
    switch (v) {
        case PlaceValue::CITY: return AdminPlaceType::CITY;
        case PlaceValue::TOWN: return AdminPlaceType::TOWN;
        case PlaceValue::VILLAGE: return AdminPlaceType::VILLAGE;
        case PlaceValue::SUBURB: return AdminPlaceType::SUBURB;
        case PlaceValue::NEIGHBOURHOOD: return AdminPlaceType::NEIGHBOURHOOD;
        case PlaceValue::QUARTER: return AdminPlaceType::QUARTER;
        case PlaceValue::STATE: return AdminPlaceType::STATE;
        case PlaceValue::PROVINCE: return AdminPlaceType::PROVINCE;
        case PlaceValue::REGION: return AdminPlaceType::REGION;
        case PlaceValue::COUNTY: return AdminPlaceType::COUNTY;
        case PlaceValue::DISTRICT: return AdminPlaceType::DISTRICT;
        case PlaceValue::BOROUGH: return AdminPlaceType::BOROUGH;
        case PlaceValue::HAMLET: return AdminPlaceType::HAMLET;
        case PlaceValue::MUNICIPALITY: return AdminPlaceType::MUNICIPALITY;
        case PlaceValue::LOCALITY: return AdminPlaceType::LOCALITY;
        default: return AdminPlaceType::NONE;
    }
}

inline PlaceValue place_value_of(AdminPlaceType t) {
    switch (t) {
        case AdminPlaceType::CITY: return PlaceValue::CITY;
        case AdminPlaceType::TOWN: return PlaceValue::TOWN;
        case AdminPlaceType::VILLAGE: return PlaceValue::VILLAGE;
        case AdminPlaceType::SUBURB: return PlaceValue::SUBURB;
        case AdminPlaceType::NEIGHBOURHOOD: return PlaceValue::NEIGHBOURHOOD;
        case AdminPlaceType::QUARTER: return PlaceValue::QUARTER;
        case AdminPlaceType::STATE: return PlaceValue::STATE;
        case AdminPlaceType::PROVINCE: return PlaceValue::PROVINCE;
        case AdminPlaceType::REGION: return PlaceValue::REGION;
        case AdminPlaceType::COUNTY: return PlaceValue::COUNTY;
        case AdminPlaceType::DISTRICT: return PlaceValue::DISTRICT;
        case AdminPlaceType::BOROUGH: return PlaceValue::BOROUGH;
        case AdminPlaceType::HAMLET: return PlaceValue::HAMLET;
        case AdminPlaceType::MUNICIPALITY: return PlaceValue::MUNICIPALITY;
        case AdminPlaceType::LOCALITY: return PlaceValue::LOCALITY;
        default: return PlaceValue::NONE;
    }
}

// The ranks of a place=* tag of AdminPlaceType `place_type` in the country
// `cc` (place_value_ranks). state, province and region are outside addresses
// by default.
inline PlaceRanks place_ranks(uint16_t cc, uint8_t place_type) {
    return place_value_ranks(cc, place_value_of(static_cast<AdminPlaceType>(place_type)));
}

// rank_address of a place area by its place type, outside any country's own
// ranks.
inline uint8_t place_area_rank_address(uint8_t place_type) { return place_ranks(0, place_type).address; }

// rank_address of a place area by its place type in the country `cc`.
inline uint8_t place_area_rank_address(uint16_t cc, uint8_t place_type) { return place_ranks(cc, place_type).address; }

// A node's default address rank is independent of country. A boundary of
// the same rank can promote nodes of ranks 16 through 23 (placex_triggers.sql).
inline uint8_t place_node_rank(uint8_t place_type) {
    switch (static_cast<PlaceType>(place_type)) {
        case PlaceType::CITY:
        case PlaceType::TOWN:
        case PlaceType::VILLAGE: return 16;
        case PlaceType::SUBURB:
        case PlaceType::HAMLET: return 20;
        case PlaceType::QUARTER: return 22;
        case PlaceType::BOROUGH: return 18;
        case PlaceType::LOCALITY:
        case PlaceType::ISOLATED_DWELLING:
        case PlaceType::FARM: return 25;
        case PlaceType::SQUARE: return 26;
        case PlaceType::NEIGHBOURHOOD: return 24;
        default: return 0;
    }
}

// What a promotion adds to a place node's rank, and whether a node of its
// type's rank can be promoted.
inline constexpr uint8_t PLACE_NODE_PROMOTION = 2;
inline bool place_node_promotable(uint8_t rank) { return rank >= 16 && rank <= 23; }

// Whether a place area of this type is part of addresses in some country:
// Nominatim makes an address area only of a place with rank_address > 0
// (placex_update, placex_triggers.sql:1254) and links no place node to one
// of rank 0 (find_linked_place, :285). place=state and region rank 0
// everywhere, place=province only outside Spain and Saudi Arabia.
inline bool is_address_place_type(AdminPlaceType place_type) {
    return place_area_rank_address(static_cast<uint8_t>(place_type)) > 0 || place_type == AdminPlaceType::PROVINCE;
}

// The ranks of an admin polygon in the country `cc` before any nested
// promotion, which Nominatim's compute_place_rank gives it: its own place
// value's for a place area (admin_level 15), its admin level's for a
// boundary (a boundary's own place tag doesn't rank it there). A polygon of
// rank 0 is in no address and links no place node (find_linked_place,
// placex_triggers.sql:285).
inline PlaceRanks polygon_ranks(uint16_t cc, uint8_t admin_level, PlaceValue own) {
    return admin_level == 15 ? place_value_ranks(cc, own) : admin_ranks(cc, admin_level);
}

// Whether the field an admin polygon of label `label` (its
// place_type_override) and rank_address `rank` fills in an answer lies below
// a city: suburb, neighbourhood, quarter, borough, city_district or
// city_block. The field is the server's polygon_field: its label's
// (place_type_to_field), else its rank's (rank_to_field: 18-19
// city_district, 20-21 suburb, 22-23 neighbourhood, 24-25 city_block).
inline bool fills_sub_city_field(uint8_t label, uint8_t rank) {
    switch (static_cast<AdminPlaceType>(label)) {
    case AdminPlaceType::SUBURB:
    case AdminPlaceType::NEIGHBOURHOOD:
    case AdminPlaceType::QUARTER:
    case AdminPlaceType::BOROUGH:
        return true;
    case AdminPlaceType::NONE:
        return rank >= 18 && rank <= 25;
    default:
        return false;
    }
}

// Whether that field is a settlement's: city, town, village or municipality
// (rank_to_field: 14-15 municipality, 16-17 city).
inline bool fills_settlement_field(uint8_t label, uint8_t rank) {
    switch (static_cast<AdminPlaceType>(label)) {
    case AdminPlaceType::CITY:
    case AdminPlaceType::TOWN:
    case AdminPlaceType::VILLAGE:
    case AdminPlaceType::MUNICIPALITY:
        return true;
    case AdminPlaceType::NONE:
        return rank >= 14 && rank <= 17;
    default:
        return false;
    }
}

// Admin-minimal (the Cities preset) keeps the admin polygons that can be the
// country, a state or a city of an answer, and the units between, by the
// field each fills there once linked (place_links.h) and ranked
// (rank_address.h), with `label` its place_type_override and `rank` its
// rank_address:
//   - every country (admin_level 2);
//   - no other polygon of rank 0 or past land::kAddressAreaRankMax, which is
//     in no answer (one of rank 25 only beside a street, and admin-minimal
//     has none), nor one whose field lies below a city (fills_sub_city_field):
//     the suburbs, city districts and neighbourhoods of levels 6 to 8
//     (Moscow's districts, Seoul's dong, Turkey's mahalle);
//   - of the rest, the boundaries of levels 3 to 8; those of levels 9 to 12
//     that are a settlement of rank 16 or coarser (fills_settlement_field: the
//     Dutch woonplaatsen of level 10, Driemond in Amsterdam), whose nodes they
//     claim, so that those nodes answer here as they do in the other modes;
//     and the place areas (admin_level 15) labelled by a type of rank 1 to 16
//     (a place area linked to a town node is a town there, whatever its own
//     place tag; Singapore's city is its place=city area, R17140517) or by
//     place=province, which ranks 10 in Spain and 12 in Saudi Arabia, 0
//     elsewhere.
// A city, town, village, municipality or hamlet label stays at any rank: a
// district labelled city (Shinjuku, Gongshu District) is its answers' city,
// as Nominatim's address gives it.
inline bool admin_minimal_keeps(uint8_t admin_level, uint8_t label, uint8_t rank) {
    if (admin_level == 2) return true;
    if (rank == 0 || rank > land::kAddressAreaRankMax || fills_sub_city_field(label, rank)) return false;
    if (admin_level >= 3 && admin_level <= 8) return true;
    if (admin_level >= 9 && admin_level <= kMaxBoundaryLevel)
        return rank <= land::kCityRanks[0] && fills_settlement_field(label, rank);
    if (admin_level != 15) return false;
    if (static_cast<AdminPlaceType>(label) == AdminPlaceType::PROVINCE) return true;
    const uint8_t label_rank = place_area_rank_address(label);

    return label_rank > 0 && label_rank <= land::kCityRanks[0];
}

// Whether a mode's dir holds the visible place nodes of a type; it holds
// every hidden one, a boundary's label point for place search, whatever its
// type. The admin dir, the default download, leaves out the localities,
// isolated dwellings, farms, squares and boroughs: they nearly double its
// place rows, and of them only a borough can change one of its answers (the
// others rank 25 and up, past what a place node gives an address without a
// street).
inline bool mode_keeps_place(IndexMode mode, uint8_t place_type) {
    if (mode != IndexMode::AdminOnly) return true;
    switch (static_cast<PlaceType>(place_type)) {
    case PlaceType::LOCALITY:
    case PlaceType::ISOLATED_DWELLING:
    case PlaceType::FARM:
    case PlaceType::SQUARE:
    case PlaceType::BOROUGH:
        return false;
    default:
        return true;
    }
}

// Admin-minimal's place nodes: cities, towns, villages and hamlets; no
// suburbs, neighbourhoods or quarters.
inline bool admin_minimal_keeps_place(uint8_t place_type) {
    switch (static_cast<PlaceType>(place_type)) {
    case PlaceType::CITY:
    case PlaceType::TOWN:
    case PlaceType::VILLAGE:
    case PlaceType::HAMLET:
        return true;
    default:
        return false;
    }
}
