#pragma once

#include "admin_rank_config.h"
#include "poi_classify.h"
#include "tag_bundles.h"

#include <string_view>
#include <unordered_map>
#include <vector>

namespace everything {

using Text = std::string_view;
using Tags = std::vector<std::pair<Text, Text>>;
enum class Geometry { Point, Line, Area };
enum class Rule {
    Skip,
    Always,
    Named,
    Area,
    Admin,
    Water,
    NaturalWater,
    Information,
    TourismInfo,
    Footway,
    Separate,
    Lock
};

inline Text get(const Tags &tags, Text key) {
    for (auto [k, v] : tags)
        if (k == key) return v;
    return {};
}

inline bool one_of(Text v, std::initializer_list<Text> values) {
    return std::find(values.begin(), values.end(), v) != values.end();
}

struct ImportRule {
    Rule other = Rule::Skip;
    std::unordered_map<Text, Rule> values;
};

inline const std::unordered_map<Text, ImportRule> &import_rules() {
    static const auto rules = [] {
        std::unordered_map<Text, ImportRule> m;
        auto values = [&](Text k, Rule rule, std::initializer_list<Text> vs) {
            for (auto v : vs) m[k].values[v] = rule;
        };
        for (Text k : {"aerialway", "aeroway", "amenity", "club", "craft", "emergency", "highway", "leisure",
                       "military", "office", "shop", "tourism", "mountain_pass", "place"}) {
            m[k].other = Rule::Always;
            values(k, Rule::Skip, {"no"});
        }
        for (Text k : {"building", "healthcare", "historic", "junction", "natural", "railway", "landuse", "waterway"}) {
            m[k].other = Rule::Named;
        }
        for (Text k : {"building", "healthcare", "historic", "junction", "natural", "railway"})
            values(k, Rule::Skip, {"no"});
        for (Text k : {"emergency", "healthcare", "historic", "military", "natural", "tourism"})
            values(k, Rule::Skip, {"yes"});
        values("aerialway", Rule::Skip, {"pylon"});
        values("amenity", Rule::Skip, {"parking_space", "parking_entrance", "waste_disposal", "hunting_stand"});
        values("emergency", Rule::Skip, {"fire_hydrant"});
        values("highway", Rule::Skip,
               {"turning_circle", "mini_roundabout", "noexit", "crossing", "give_way", "stop", "turning_loop",
                "passing_place"});
        values("highway", Rule::Named,
               {"street_lamp", "traffic_signals", "pedestrian", "service", "cycleway", "path", "steps", "bridleway",
                "track", "motorway_link", "trunk_link", "primary_link", "secondary_link", "tertiary_link"});
        values("highway", Rule::Footway, {"footway"});
        values("leisure", Rule::Named, {"nature_reserve", "swimming_pool", "garden", "common"});
        values("man_made", Rule::Always,
               {"pier", "tower", "bridge", "water_tower", "lighthouse", "watermill", "tunnel"});
        values("man_made", Rule::Named, {"works", "dyke", "adit"});
        values("railway", Rule::Skip,
               {"rail", "abandoned", "disused", "razed", "level_crossing", "switch", "signal", "buffer_stop"});
        values("landuse", Rule::Always, {"cemetery"});
        values("place", Rule::Named, {"plot"});
        values("place", Rule::Skip, {"cadastral_community"});
        values("natural", Rule::Skip, {"coastline"});
        values("natural", Rule::NaturalWater, {"water"});
        values("waterway", Rule::Skip, {"riverbank"});
        m["water"].other = Rule::Water;
        values("water", Rule::Skip,
               {"river", "stream", "canal", "ditch", "drain", "fish_pass", "yes", "intermittent", "tidal"});
        m["boundary"].other = Rule::Area;
        values("boundary", Rule::Skip, {"place", "land_area", "postal_code"});
        values("boundary", Rule::Admin, {"administrative"});
        values("boundary", Rule::Named, {"protected_area"});
        values("tourism", Rule::Named, {"attraction"});
        values("tourism", Rule::TourismInfo, {"information"});
        m["information"].other = Rule::Information;
        values("information", Rule::Skip, {"yes", "route_marker", "trail_blaze"});
        for (Text k : {"bridge", "tunnel"}) {
            m[k].other = Rule::Separate;
            values(k, Rule::Skip, {"no"});
        }
        values("lock", Rule::Lock, {"yes"});
        return m;
    }();
    return rules;
}

inline bool main_name(Text k) {
    if (tag_bundles::key_class(k) != tag_bundles::KeyClass::NAME) return false;
    using namespace tag_bundles::detail;
    return !one_of(
               k, {"ref", "int_ref", "nat_ref", "reg_ref", "loc_ref", "old_ref", "ISO3166-2", "iata", "icao", "faa"}) &&
           !ends_with(k, ":prefix") && !ends_with(k, ":suffix") && !starts_with(k, "name:prefix:") &&
           !starts_with(k, "name:suffix:");
}

struct Feature {
    Text key, value, name;
    uint8_t rank = POI_DEFAULT_SEARCH_RANK;
    uint8_t part = 0;
};

inline bool zero_address_rank(const Feature& f, const Tags& tags) {
    // This early scan has no country geometry. It uses default ranks, so e.g.
    // CA/DE county, ES/SA province and local admin levels can differ.
    if (f.key == "place")
        return f.value == "archipelago" || place_value_ranks(0, place_value_of(f.value.data())).address == 0;
    if (f.key == "boundary" && f.value == "administrative")
        return admin_rank_address(0, nominatim_admin_level(get(tags, "admin_level").data())) == 0;
    if (has_lower_rank_main_tag(nullptr, f.key == "landuse" ? f.value.data() : nullptr,
                               f.key == "highway" ? f.value.data() : nullptr, true)) return false;
    return search_importance::poi_rank(f.key, f.value, true, false) < POI_DEFAULT_SEARCH_RANK;
}

inline int priority(Text k, Text v) {
    if (k == "boundary" && v == "administrative") return POI_PRIO_ADMIN;
    if (k == "place") return v == "house" ? POI_PRIO_HOUSE : POI_PRIO_PLACE;
    if (k == "junction") return POI_PRIO_JUNCTION;
    if (k == "building") return POI_PRIO_BUILDING;
    if (k == "historic") return POI_PRIO_HISTORIC;
    if (k == "tourism" && v == "attraction") return POI_PRIO_ATTRACTION;
    if (k == "landuse" || k == "healthcare" || (k == "natural" && v == "saddle") ||
        (k == "boundary" && v == "protected_area"))
        return POI_PRIO_FALLBACK;
    return 0;
}

inline std::vector<Feature> classify(const Tags &tags, Geometry geometry, bool relation = false, Tags* categories = nullptr) {
    std::vector<Feature> out;
    Text name = get(tags, "name:en");
    if (name.empty()) name = get(tags, "name");
    if (name.empty()) {
        Text best;
        for (auto [k, v] : tags)
            if (!v.empty() && main_name(k) && k != "addr:housename" && (best.empty() || k < best)) {
                best = k;
                name = v;
            }
    }
    if (name.empty()) name = get(tags, "addr:housename");
    const bool named = !name.empty() || !get(tags, "addr:housenumber").empty() ||
                       !get(tags, "addr:streetnumber").empty() || !get(tags, "addr:conscriptionnumber").empty();
    Feature best;
    for (auto [k, v] : tags) {
        const auto key = import_rules().find(k);
        if (key == import_rules().end() || v.empty()) continue;
        const auto vi = key->second.values.find(v);
        switch (vi == key->second.values.end() ? key->second.other : vi->second) {
        case Rule::Skip:
            continue;
        case Rule::Always:
            break;
        case Rule::Named:
            if (!named) continue;
            break;
        case Rule::Area:
            if (geometry != Geometry::Area || !named) continue;
            break;
        case Rule::Admin: {
            const auto level = nominatim_admin_level(get(tags, "admin_level").data());
            if (geometry != Geometry::Area || !named ||
                (!relation && (level < ADMIN_WAY_MIN_LEVEL || level >= ADMIN_NO_LEVEL)))
                continue;
            break;
        }
        case Rule::Water:
            if (!named || get(tags, "natural") != "water") continue;
            break;
        case Rule::NaturalWater:
            if (!named || !one_of(get(tags, "water"), {"", "yes", "intermittent", "tidal"})) continue;
            break;
        case Rule::Information:
            if (get(tags, "tourism") != "information") continue;
            break;
        case Rule::TourismInfo:
            if (!one_of(get(tags, "information"), {"", "yes"})) continue;
            break;
        case Rule::Footway:
            if (!named || one_of(get(tags, "footway"), {"sidewalk", "crossing", "link", "traffic_aisle"})) continue;
            break;
        case Rule::Separate: {
            const auto prefix = k == "bridge" ? "bridge:name" : "tunnel:name";
            Text separate = get(tags, std::string(prefix) + ":en");
            if (separate.empty()) separate = get(tags, prefix);
            if (separate.empty())
                for (auto [key_name, n] : tags)
                    if (key_name.substr(0, k.size() + 6) == std::string(prefix) + ":") {
                        separate = n;
                        break;
                    }
            if (!separate.empty())
                out.push_back(
                    {k, v, separate, POI_DEFAULT_SEARCH_RANK, k == "bridge" ? POI_PART_BRIDGE : POI_PART_TUNNEL});
            continue;
        }
        case Rule::Lock:
            if (!get(tags, "waterway").empty() && !get(tags, "lock_name").empty())
                out.push_back({k, v, get(tags, "lock_name"), POI_DEFAULT_SEARCH_RANK, POI_PART_LOCK});
            continue;
        }
        if (categories) categories->emplace_back(k, v);
        if (best.key.empty() || priority(k, v) > priority(best.key, best.value) ||
            (priority(k, v) == priority(best.key, best.value) && k < best.key))
            best = {k, v, name};
    }
    auto [k, v, n, rank, part] = best;
    if (k.empty() || (k == "building" && n.empty())) return out;
    if (k == "boundary" && v == "administrative" &&
        admin_rank_address(0, nominatim_admin_level(get(tags, "admin_level").data())))
        return out;
    if (k == "place" && (v == "house" || has_lower_rank_main_tag(v.data(), nullptr, nullptr, false))) return out;
    if (k == "highway" && geometry != Geometry::Point && poi_highway_ranks_street(v.data())) return out;
    if (k == "landuse" && geometry == Geometry::Area && has_lower_rank_main_tag(nullptr, v.data(), nullptr, true))
        return out;

    const bool capital = get(tags, "capital") == "yes";
    if (k == "place") {
        const auto base =
            v == "archipelago" ? POI_ARCHIPELAGO_SEARCH_RANK : place_value_ranks(0, place_value_of(v.data())).search;
        best.rank = base - capital;
    } else {
        const auto base = search_importance::poi_rank(k, v, geometry == Geometry::Area, false);
        const bool fixed =
            (k == "highway" && geometry == Geometry::Point) || (k == "landuse" && geometry != Geometry::Area);
        best.rank = base - (!fixed && capital) - (relation && geometry == Geometry::Line && k == "waterway");
        // A promoted rank-30 row keeps its positive address rank.
        if (base == POI_DEFAULT_SEARCH_RANK && best.rank < base && k != "building") return out;
    }
    out.push_back(best);
    return out;
}

} // namespace everything
