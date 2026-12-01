#pragma once

#include "cell_index.h"
#include "polygon_rings.h"
#include "record_files_io.h"

namespace search_files {

using Layout = std::array<uint32_t, STR_TIER_COUNT + 1>;
using tag_bundles::LaidOutTier;
using tag_bundles::Use;

inline uint32_t tier_end(uint32_t base, size_t bytes) {
    if (bytes > UINT32_MAX - base) throw std::length_error("search strings exceed the global offset space");
    return base + static_cast<uint32_t>(bytes);
}

inline uint64_t object(const std::vector<uint64_t>& ids, size_t i) { return i < ids.size() ? ids[i] : 0; }

template <Use UseOfNames>
auto names(const ParsedData& d, uint64_t id, uint32_t name) {
    const auto bundle = d.search_tags->get(UseOfNames, id);
    if constexpr (UseOfNames == Use::CoreEn || UseOfNames == Use::PoiEn) {
        const char* stored = bundle.empty() ? nullptr : d.get_string(name);
        return tag_bundles::without_stored_english(bundle, stored ? stored : std::string_view());
    } else {
        if (tag_bundles::name_alone(bundle)) {
            const char* stored = d.get_string(name);
            if (stored && bundle.substr(bundle.find(TAG_KEY_SEP) + 1) == stored) return std::string_view();
        }
        return bundle;
    }
}

template <Use UseOfNames = Use::Core, class Place, class Admin>
LaidOutTier core(const ParsedData& d, size_t places, Place place, size_t admins, Admin admin) {
    return tag_bundles::lay_out(places + admins, 1, [&](size_t row) {
        if (row < places) {
            const auto i = place(row);
            return names<UseOfNames>(d, object(d.place_osm_ids, i), d.place_nodes[i].name_id);
        }
        const auto i = admin(row - places);
        if (i == NO_DATA) return decltype(names<UseOfNames>(d, 0, NO_DATA)){};
        return names<UseOfNames>(d, object(d.admin_osm_ids, i), d.admin_polygons[i].name_id);
    }, [](size_t) { return 0; });
}

template <Use UseOfNames = Use::Poi>
LaidOutTier poi(const ParsedData& d) {
    return tag_bundles::lay_out(d.poi_records.size(), POI_MAX_SHIPPED_TIER + 1,
        [&](size_t i) { return names<UseOfNames>(d, object(d.poi_osm_ids, i), d.poi_records[i].name_id); },
        [&](size_t i) { return poi_lowest_tier(d.poi_records[i]); });
}

inline std::string names_dir(const std::string& dir, const char* tier) {
    const auto path = dir + "/" + tier;
    std::filesystem::create_directory(path);
    return path;
}

template <class Index>
void write_rows(const std::string& dir, const std::string& kind, const LaidOutTier& tier, size_t count, Index index) {
    std::vector<uint32_t> rows(count);
    for (size_t i = 0; i < count; ++i) {
        rows[i] = tier.offsets[index(i)];
    }
    write_side_file(dir, kind + "_tags.bin", rows, kind, count);
}

// Whether an importance file's value is a score of Nominatim's Wikipedia
// importance table (a zero score among them), not a rank override or none.
inline bool wiki_score(uint32_t value) { return value && !(value & IMPORTANCE_RANK_FLAG); }

// The credit owed for the importance files write_core_importance writes of
// these rows: the table's where one of them took a score from it.
template <class Place, class Admin>
uint8_t core_importance_sources(const ParsedData& d, size_t places, Place place, size_t admins, Admin admin) {
    const auto& importance = *d.search_importance;
    if (!importance.has_wiki()) return 0;
    for (size_t i = 0; i < places; ++i)
        if (importance.wiki(object(d.place_osm_ids, place(i)))) return ATTRIBUTION_WIKIPEDIA;
    for (size_t i = 0; i < admins; ++i)
        if (wiki_score(importance.admin(object(d.admin_osm_ids, admin(i))).shipped)) return ATTRIBUTION_WIKIPEDIA;
    return 0;
}

// The same of the POI importance file write_poi_importance writes.
inline uint8_t poi_importance_sources(const ParsedData& d, const std::vector<uint32_t>& selected) {
    const auto& importance = *d.search_importance;
    if (!importance.has_wiki()) return 0;
    for (const uint32_t i : selected)
        if (importance.wiki(object(d.poi_osm_ids, i))) return ATTRIBUTION_WIKIPEDIA;
    return 0;
}

template <class At>
struct ImportanceRows {
    size_t count;
    At at;
    size_t size() const { return count; }
    uint32_t operator[](size_t i) const { return at(i); }
};

template <class At>
ImportanceRows(size_t, At) -> ImportanceRows<At>;

template <class At>
void write_importance_rows(const std::string& dir, const std::string& kind, const char* suffix, size_t count, At at) {
    write_side_file(dir, kind + suffix, ImportanceRows{count, at}, kind, count);
}

template <class Place, class Admin>
void write_core_importance(const ParsedData& d, const std::string& dir, size_t places, Place place, size_t admins, Admin admin) {
    const auto& importance = *d.search_importance;
    auto admin_row = [&](size_t row) { return importance.admin(object(d.admin_osm_ids, admin(row))); };
    write_importance_rows(dir, "place", "_imp.bin", places, [&](size_t i) {
        const auto p = place(i);
        const auto id = object(d.place_osm_ids, p);
        const auto wiki = importance.wiki(id);
        if (wiki || !importance.capital(id)) return wiki;
        return IMPORTANCE_RANK_FLAG | IMPORTANCE_CAPITAL_FLAG;
    });
    write_importance_rows(dir, "admin", "_imp.bin", admins, [&](size_t i) { return admin_row(i).shipped; });
    if (importance.raster.empty()) return;
    write_importance_rows(dir, "place", "_raster.host", places, [&](size_t i) {
        const auto& p = d.place_nodes[place(i)];
        return importance.raster.sample(p.lat, p.lng);
    });
    write_importance_rows(dir, "admin", "_raster.host", admins, [&](size_t i) { return admin_row(i).raster; });
}

inline uint16_t surface_sample(const search_importance::Raster& raster, const NodeCoord* points, uint32_t count) {
    const auto at = [&] {
        if (same_vertex(points[0], points[count - 1])) {
            const RingSpan ring{0, count};
            return interior_point(points, &ring, 1);
        }
        std::vector<NodeCoord> closed(points, points + count);
        closed.push_back(points[0]);
        const RingSpan ring{0, count + 1};
        return interior_point(closed.data(), &ring, 1);
    }();
    const auto point = point_e7(at.first, at.second);
    return raster.sample(point.lat(), point.lon());
}

inline void write_poi_importance(const ParsedData& d, const std::string& dir, const std::vector<uint32_t>& selected) {
    const auto& importance = *d.search_importance;
    write_importance_rows(dir, "poi", "_imp.bin", selected.size(), [&](size_t i) {
        const auto id = object(d.poi_osm_ids, selected[i]);
        if (const auto wiki = importance.wiki(id)) return wiki;
        const auto rank = d.search_tags->get(Use::PoiRank, id);
        return rank.empty() ? 0u : IMPORTANCE_RANK_FLAG | uint8_t(rank.front());
    });
    if (importance.raster.empty()) return;
    write_importance_rows(dir, "poi", "_raster.host", selected.size(), [&](size_t i) {
        const auto& p = d.poi_records[selected[i]];
        if (p.name_id == NO_DATA || importance.wiki(object(d.poi_osm_ids, selected[i]))) return uint16_t(0);
        return p.vertex_count ? surface_sample(importance.raster, d.poi_vertices.data() + p.vertex_offset, p.vertex_count)
                              : importance.raster.sample(p.lat, p.lng);
    });
}

inline void write_core(const std::string& dir, const LaidOutTier& tier, size_t places) {
    string_files::write_file(dir + "/" + STR_TIER_FILENAMES[STR_TIER_TAGS_CORE], tier.bytes.data(), tier.bytes.size());
    write_rows(dir, "place", tier, places, [](size_t i) { return i; });
    write_rows(dir, "admin", tier, tier.offsets.size() - places, [&](size_t i) { return places + i; });
}

inline void write_poi(const std::string& dir, const LaidOutTier& tier, size_t tier_limit,
                      const std::vector<uint32_t>& selected) {
    string_files::write_file(dir + "/" + STR_TIER_FILENAMES[STR_TIER_TAGS_POI], tier.bytes.data(), tier.group_ends[tier_limit]);
    write_rows(dir, "poi", tier, selected.size(), [&](size_t i) { return selected[i]; });
}

// A block's offsets fit u32 even when the complete planet address blob exceeds 4 GiB.
// Each block holds (rows+1) local offsets, then its UTF-8 payload. The footer
// lists the blocks' u64 starts and the u32 row count.
template <class Value>
void write_blob(const std::string& path, size_t count, Value value) {
    if (count > UINT32_MAX) throw std::length_error(path);
    std::ofstream out(path, std::ios::binary);
    std::vector<uint64_t> blocks;
    std::vector<uint32_t> offsets;
    std::string bytes;
    for (size_t first = 0; first < count; first += TAG_BLOB_BLOCK_ROWS) {
        blocks.push_back(static_cast<uint64_t>(out.tellp()));
        offsets.assign(1, 0);
        bytes.clear();
        for (size_t i = first; i < std::min(count, first + TAG_BLOB_BLOCK_ROWS); ++i) {
            bytes.append(value(i));
            offsets.push_back(tier_end(0, bytes.size()));
        }
        out.write(reinterpret_cast<const char*>(offsets.data()), offsets.size() * sizeof(uint32_t));
        out.write(bytes.data(), bytes.size());
    }
    out.write(reinterpret_cast<const char*>(blocks.data()), blocks.size() * sizeof(uint64_t));
    const auto n = static_cast<uint32_t>(count);
    out.write(reinterpret_cast<const char*>(&n), sizeof(n));
    out.close();
    if (!out) throw std::runtime_error("failed to write " + path);
}

inline void write_host_mode(const ParsedData& d, const std::string& dir, IndexMode mode) {
    if (!d.search_tags->host || mode == IndexMode::AdminOnly) return;
    auto way_id = [&](size_t i) { return i < d.way_osm_ids.size() ? way_boundary_id(d.way_osm_ids[i]) : 0; };
    const auto& importance = *d.search_importance;
    if (importance.has_wiki())
        write_importance_rows(dir, "street", "_imp.host", d.ways.size(), [&](size_t i) { return importance.wiki(way_id(i)); });
    write_blob(dir + "/street_tags.host", d.ways.size(), [&](size_t i) {
        return d.search_tags->get(Use::Street, way_id(i));
    });
    const auto& raster = d.search_importance->raster;
    if (!raster.empty()) {
        write_importance_rows(dir, "street", "_raster.host", d.ways.size(), [&](size_t i) {
            const auto& w = d.ways[i];
            if (w.node_count < 2) return uint16_t(0);
            const auto* points = d.street_nodes.data() + w.node_offset;
            auto length = [&](size_t j) {
                return std::hypot(double(points[j].lat) - points[j - 1].lat, double(points[j].lng) - points[j - 1].lng);
            };
            double half = 0;
            for (size_t j = 1; j < w.node_count; ++j) half += length(j);
            half /= 2;
            for (size_t j = 1; j < w.node_count; ++j) {
                const double segment = length(j);
                if (half > segment) { half -= segment; continue; }
                const double f = segment > 0 ? half / segment : 0;
                const auto pt = point_e7(points[j - 1].lat + f * (double(points[j].lat) - points[j - 1].lat),
                                         points[j - 1].lng + f * (double(points[j].lng) - points[j - 1].lng));
                return raster.sample(pt.lat(), pt.lon());
            }
            return uint16_t(0);
        });
    }
    if (mode != IndexMode::Full) return;
    const auto& refs = d.search_tags->numeric_refs;
    write_blob(dir + "/numeric_refs.host", refs.size(), [&](size_t i) { return std::string_view(refs[i]); });
    if (importance.has_wiki())
        write_importance_rows(dir, "addr", "_imp.host", d.addr_points.size(), [&](size_t i) {
            return importance.wiki(object(d.addr_osm_ids, i));
        });
    write_blob(dir + "/addr_tags.host", d.addr_points.size(), [&](size_t i) {
        return d.search_tags->get(Use::Address, object(d.addr_osm_ids, i));
    });
    write_blob(dir + "/interp_tags.host", d.interp_ways.size(), [&](size_t i) {
        return d.search_tags->get(Use::Interpolation, object(d.interp_osm_ids, i));
    });
    if (!raster.empty()) {
        write_importance_rows(dir, "addr", "_raster.host", d.addr_points.size(), [&](size_t i) {
            const auto& p = d.addr_points[i];
            if (p.housenumber_id == NO_DATA) return uint16_t(0);
            return p.vertex_count ? surface_sample(raster, d.addr_vertices.data() + p.vertex_offset, p.vertex_count)
                                  : raster.sample(p.lat, p.lng);
        });
    }
}

inline void write_host_poi(const ParsedData& d, const std::string& dir, const std::vector<uint32_t>& indices) {
    std::vector<uint64_t> ids;
    for (uint32_t i : indices) ids.push_back(object(d.poi_osm_ids, i));
    emit_strategy2_sidecar(dir + "/poi_rows.osm_ids", {}, ids);
    write_blob(dir + "/poi_addr.host", ids.size(), [&](size_t i) { return d.search_tags->get(Use::PoiAddress, ids[i]); });
    std::unordered_map<std::string_view, uint32_t> index;
    std::vector<std::string_view> classes;
    std::vector<uint32_t> rows;
    for (uint64_t id : ids) {
        auto cls = d.search_tags->get(Use::PoiClass, id);
        if (cls.empty()) { rows.push_back(NO_DATA); continue; }
        const auto [it, added] = index.emplace(cls, classes.size());
        if (added) classes.push_back(cls);
        rows.push_back(it->second);
    }
    write_blob(dir + "/poi_class_names.host", classes.size(), [&](size_t i) { return classes[i]; });
    write_side_file(dir, "poi_classes.host", rows, "poi_records.bin", ids.size());
}

}  // namespace search_files
