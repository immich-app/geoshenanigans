#include "cities_landmarks.h"

#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>

#include "attribution.h"
#include "cell_index.h"
#include "id_allocator.h"
#include "landmark_circles.h"
#include "object_parts.h"
#include "parallel.h"
#include "poi_files.h"
#include "poi_outlines.h"
#include "s2_helpers.h"
#include "search_files.h"

namespace {

std::vector<uint64_t> previous_rows(const std::string& planet_prev) {
    std::vector<uint64_t> rows;
    if (planet_prev.empty()) return rows;
    gc::id_alloc::IdAllocator prev;
    if (!prev.load_previous(planet_prev + "/admin-minimal/poi/" + kCitiesLandmarksSidecar)) return rows;
    for (const gc::id_alloc::SidecarSlot& s : prev.slots())
        if (!gc::id_alloc::is_tombstone(s))
            rows.push_back(gc::id_alloc::make_key(static_cast<gc::id_alloc::ObjectType>(s.object_type), s.stable_id));
    return rows;
}

}  // namespace

CitiesLandmarksPick pick_cities_landmarks(ParsedData& data, std::vector<uint64_t> previous, size_t limit,
                                          size_t stay, unsigned threads) {
    const std::vector<PoiRecord>& records = data.poi_records;
    const size_t n = records.size();
    if (!data.poi_sitelinks.empty() && data.poi_sitelinks.size() != n)
        throw std::logic_error("POI sitelinks out of step with the records");
    if (!data.poi_sidecar_blob.empty() && data.poi_sidecar_blob.size() != n)
        throw std::logic_error("POI slot table out of step with the records");
    if (stay < limit) throw std::logic_error("pick_cities_landmarks: stay below limit");
    auto sitelinks = [&](size_t i) -> uint32_t { return data.poi_sitelinks.empty() ? 0 : data.poi_sitelinks[i]; };
    auto osm_id = [&](size_t i) -> uint64_t { return i < data.poi_osm_ids.size() ? data.poi_osm_ids[i] : 0; };
    auto as_major = [&](size_t i) {
        return poi_record_in_tier(records[i], land::kMajorPoiTier,
                                  data.poi_water_importance.empty() ? 0 : data.poi_water_importance[i]);
    };

    // The landmark a row is part of: its OSM object, which every outer ring
    // of a relation shares (tag_bundles::key_of, as the tier counts count
    // landmarks); a row without an osm id is one of its own, its slot below
    // every packed id's type byte.
    auto landmark_of = [&](size_t i) -> uint64_t {
        const uint64_t id = osm_id(i);
        return id != 0 ? tag_bundles::key_of(id) : i;
    };
    for (uint64_t& id : previous) id = tag_bundles::key_of(id);
    std::sort(previous.begin(), previous.end());
    previous.erase(std::unique(previous.begin(), previous.end()), previous.end());
    auto incumbent = [&](size_t i) {
        return osm_id(i) != 0 && std::binary_search(previous.begin(), previous.end(), landmark_of(i));
    };

    std::vector<uint32_t> candidates = parallel_filter(n, [&](size_t i) {
        if (!data.poi_sidecar_blob.empty() && gc::id_alloc::is_tombstone(data.poi_sidecar_blob[i])) return false;
        const PoiRecord& pr = records[i];
        if (pr.name_id == NO_DATA || poi_lowest_tier(pr) != land::kMajorPoiTier) return false;
        return names_a_landmark(as_major(i).category);
    }, threads);

    struct Key {
        uint32_t sitelinks;
        bool incumbent;
        uint8_t importance;
        uint64_t osm_id;
        uint32_t slot;
    };
    auto ranks_before = [](const Key& a, const Key& b) {
        if (a.sitelinks != b.sitelinks) return a.sitelinks > b.sitelinks;
        if (a.incumbent != b.incumbent) return a.incumbent;
        if (a.importance != b.importance) return a.importance > b.importance;
        if (a.osm_id != b.osm_id) return a.osm_id < b.osm_id;
        return a.slot < b.slot;
    };
    struct Row {
        uint64_t landmark;
        Key key;
    };
    std::vector<Row> rows(candidates.size());
    parallel_for(candidates.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            const uint32_t i = candidates[k];
            rows[k] = Row{landmark_of(i), Key{sitelinks(i), incumbent(i), as_major(i).importance, osm_id(i), i}};
        }
    }, threads);
    // Each landmark's rows side by side, its best first, whose key is the
    // landmark's: one rank a landmark, however many rings it has.
    parallel_sort(rows.begin(), rows.end(), [&](const Row& a, const Row& b) {
        return a.landmark != b.landmark ? a.landmark < b.landmark : ranks_before(a.key, b.key);
    }, threads);
    struct Landmark {
        Key key;
        uint32_t first, last;  // its rows, rows[first, last)
    };
    std::vector<Landmark> landmarks;
    for (uint32_t k = 0; k < rows.size(); k++) {
        if (k == 0 || rows[k].landmark != rows[k - 1].landmark) landmarks.push_back({rows[k].key, k, k});
        landmarks.back().last = k + 1;
    }
    parallel_sort(landmarks.begin(), landmarks.end(),
                  [&](const Landmark& a, const Landmark& b) { return ranks_before(a.key, b.key); }, threads);

    CitiesLandmarksPick pick;
    pick.candidates = landmarks.size();
    pick.yesterday = previous.size();
    if (landmarks.size() >= limit && limit > 0) pick.sitelinks_at_cut = landmarks[limit - 1].key.sitelinks;
    data.poi_cities.assign(n, 0);
    for (size_t r = 0; r < landmarks.size(); r++) {
        const Landmark& landmark = landmarks[r];
        if (!(r < limit || (landmark.key.incumbent && r < stay))) continue;
        // Whole: a landmark in Cities answers on every ring it has.
        for (uint32_t k = landmark.first; k < landmark.last; k++) data.poi_cities[rows[k].key.slot] = 1;
        pick.records += landmark.last - landmark.first;
        pick.selected++;
        if (landmark.key.incumbent) pick.kept++;
        else pick.entered++;
    }
    pick.left = pick.yesterday - pick.kept;
    free_storage(data.poi_sitelinks);
    return pick;
}

void select_cities_landmarks(ParsedData& data, const std::string& planet_prev, unsigned threads) {
    const CitiesLandmarksPick pick =
        pick_cities_landmarks(data, previous_rows(planet_prev), kCitiesLandmarks, kCitiesLandmarksStay, threads);
    std::cerr << "  Cities landmarks: " << pick.selected << " of " << pick.candidates << " candidates ("
              << pick.records << " records), " << pick.sitelinks_at_cut << " sitelinks at rank " << kCitiesLandmarks
              << "; yesterday's " << pick.yesterday << ", kept " << pick.kept << ", entered " << pick.entered
              << ", left " << pick.left << std::endl;
}

namespace {

StringSubset poi_names_of(const ParsedData& data, const std::vector<uint32_t>& rows) {
    const std::vector<char>& tier = data.strings_tiers[STR_TIER_POI];
    const std::vector<uint32_t>& starts = data.strings_tier_starts[STR_TIER_POI];
    const uint32_t base = data.strings_tier_bases[STR_TIER_POI];
    const uint32_t core = data.strings_tier_bases[STR_TIER_CORE + 1];
    std::vector<std::atomic<uint64_t>> used(starts.size() / 64 + 1);
    parallel_for(rows.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            const uint32_t name = data.poi_records[rows[k]].name_id;
            if (name == NO_DATA || name < core) continue;
            if (name < base || name - base >= starts.size())
                throw std::logic_error("Cities landmark " + std::to_string(rows[k]) + " names string " +
                                       std::to_string(name) + " outside the core and POI strings");
            mark_bit(used, name - base);
        }
    });
    return StringSubset(starts.size(), used, [&](uint32_t rank) { return tier.data() + starts[rank]; });
}

template <tag_bundles::Use UseOfNames>
tag_bundles::LaidOutTier tags_of(const ParsedData& data, const std::vector<uint32_t>& rows) {
    return tag_bundles::lay_out(rows.size(), 1, [&](size_t k) {
        return search_files::names<UseOfNames>(data, search_files::object(data.poi_osm_ids, rows[k]),
                                               data.poi_records[rows[k]].name_id);
    }, [](size_t) { return 0; });
}

// The polygon a landmark's chain reaches first that admin-minimal keeps, in
// its slots: its own parent, else that one's parent, and so on.
uint32_t kept_parent(const ParsedData& data, uint32_t poly, const std::vector<uint32_t>& slot_of) {
    for (size_t steps = 0; poly != NO_DATA && poly < slot_of.size() && steps <= slot_of.size(); steps++) {
        if (slot_of[poly] != NO_DATA) return slot_of[poly];
        poly = poly < data.admin_parent_ids.size() ? data.admin_parent_ids[poly] : NO_DATA;
    }
    return NO_DATA;
}

}  // namespace

CitiesLandmarks cities_landmarks(const ParsedData& data) {
    if (!data.poi_cities.empty() && data.poi_cities.size() != data.poi_records.size())
        throw std::logic_error("Cities flags out of step with the POI records");
    std::vector<uint32_t> rows = parallel_filter(data.poi_cities.size(), [&](size_t i) {
        return data.poi_cities[i] != 0 &&
               (data.poi_sidecar_blob.empty() || !gc::id_alloc::is_tombstone(data.poi_sidecar_blob[i]));
    });
    StringSubset names = poi_names_of(data, rows);
    auto tags = tags_of<tag_bundles::Use::Poi>(data, rows);
    auto en = tags_of<tag_bundles::Use::PoiEn>(data, rows);
    return {std::move(rows), std::move(names), std::move(tags), std::move(en)};
}

std::string write_cities_landmarks_dir(const ParsedData& data, const std::string& dir, const CitiesLandmarks& landmarks,
                                       const std::vector<uint32_t>& admin_slot_of,
                                       const std::function<uint32_t(uint32_t)>& core_name,
                                       const std::array<uint32_t, STR_TIER_COUNT + 1>& bases) {
    namespace lc = landmark_circles;
    ensure_dir(dir);
    const std::vector<uint32_t>& rows = landmarks.rows;
    const size_t n = rows.size();
    const uint32_t core = data.strings_tier_bases[STR_TIER_CORE + 1];
    const uint32_t poi_base = data.strings_tier_bases[STR_TIER_POI];

    std::vector<uint64_t> ids(n);
    for (size_t k = 0; k < n; k++) ids[k] = search_files::object(data.poi_osm_ids, rows[k]);
    // A landmark of several rings, each a row of its own, answers place
    // search once, at its largest ring here, as in the POI tiers.
    std::vector<PoiRecord> rings(n);
    for (size_t k = 0; k < n; k++) rings[k] = data.poi_records[rows[k]];
    const std::vector<uint32_t> secondary = secondary_poi_rings(rings, ids, [&](uint32_t k) {
        const auto [at, count] = data.poi_outline(rows[k], true);
        return std::abs(poi_outlines::signed_area2(data.poi_vertices.data() + at, count));
    });

    // Each row as the major tier writes it, at its point: the pole of its
    // outline as poi/major stores it, a line's or a point's own; the flag of
    // a ring place search leaves out, which the file's flags hold free of
    // the water bits.
    std::vector<PoiRecord> records(n);
    std::vector<uint32_t> radius(n);
    std::vector<std::vector<uint64_t>> cells(n);
    const int level = kAdminCellLevel;
    parallel_for(n, [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            const uint32_t i = rows[k];
            PoiRecord pr = poi_record_in_tier(data.poi_records[i], land::kMajorPoiTier,
                                              data.poi_water_importance.empty() ? 0 : data.poi_water_importance[i]);
            uint8_t byte = lc::kPoint;
            if (pr.vertex_count > 0 && pr.vertex_offset != NO_DATA) {
                // A line has no inside: its point, and no circle.
                byte = lc::kNoCircle;
                if (!(pr.flags & POI_FLAG_LINE)) {
                    const auto [at, count] = data.poi_outline(i, false);
                    const NodeCoord* first = data.poi_vertices.data() + at;
                    const lc::Circle circle =
                        lc::circle_of(poi_outlines::stored(std::vector<NodeCoord>(first, first + count)), pr.lat, pr.lng);
                    pr.lat = circle.lat;
                    pr.lng = circle.lng;
                    byte = circle.byte;
                }
            }
            if (std::binary_search(secondary.begin(), secondary.end(), static_cast<uint32_t>(k)))
                pr.flags |= POI_FLAG_SECONDARY_RING;
            pr.vertex_offset = NO_DATA;
            pr.vertex_count = 0;
            pr.parent_street_id = NO_DATA;
            pr.parent_postcode_id = NO_DATA;
            pr.parent_poly_id = kept_parent(data, pr.parent_poly_id, admin_slot_of);
            if (pr.name_id != NO_DATA)
                pr.name_id = pr.name_id < core ? core_name(pr.name_id)
                                               : bases[STR_TIER_POI] + landmarks.poi_names.rank_of(pr.name_id - poi_base);
            records[k] = pr;
            radius[k] = byte;
            cells[k] = byte >= lc::kFirstCircle ? lc::circle_cells(pr.lat, pr.lng, lc::radius_of(byte), level)
                                                : std::vector<uint64_t>{S2CellId(S2LatLng::FromDegrees(pr.lat, pr.lng))
                                                                            .parent(level).id()};
        }
    });

    {
        std::ofstream rf(dir + "/poi_records.bin", std::ios::binary);
        std::ofstream vf(dir + "/poi_vertices.bin", std::ios::binary);
        poi_files::Writer w(
            [&](const uint8_t* p, size_t len) { rf.write(reinterpret_cast<const char*>(p), static_cast<std::streamsize>(len)); },
            [&](const uint8_t* p, size_t len) { vf.write(reinterpret_cast<const char*>(p), static_cast<std::streamsize>(len)); });
        for (const PoiRecord& pr : records) w.add(reinterpret_cast<const uint8_t*>(&pr), nullptr);
        w.finish();
        if (!rf.flush() || !vf.flush()) throw std::runtime_error("Cannot write the POI files of " + dir);
    }
    std::vector<CellItemPair> pairs;
    for (size_t k = 0; k < n; k++)
        for (uint64_t cell : cells[k]) pairs.push_back({cell, static_cast<uint32_t>(k)});
    parallel_sort(pairs.begin(), pairs.end(), cell_item_less);
    write_cell_index_sorted(dir + "/poi_cells.bin", dir + "/poi_entries.bin", cell_pairs::POI, pairs);
    write_side_file(dir, "poi_radius.bin", radius, "poi_records.bin", n);
    const std::vector<char>& names = landmarks.poi_names.bytes();
    string_files::write_file(dir + "/" + STR_TIER_FILENAMES[STR_TIER_POI], names.data(), names.size());
    std::vector<uint32_t> identity(n);
    for (size_t k = 0; k < n; k++) identity[k] = static_cast<uint32_t>(k);
    search_files::write_poi(search_files::names_dir(dir, ALL_NAMES_DIR), landmarks.tags, 0, identity);
    search_files::write_poi(search_files::names_dir(dir, EN_NAMES_DIR), landmarks.en, 0, identity);
    write_poi_meta(dir, data.poi_records, data.poi_sidecar_blob, PoiTierSelection{rows, 0, land::kMajorPoiTier});
    std::error_code ignored;
    std::filesystem::remove(dir + "/" + POI_ATTRIBUTION_FILE, ignored);
    const bool sitelinked = parallel_count(n, [&](size_t k) {
        return (data.poi_records[rows[k]].flags & POI_FLAG_SITELINKS) != 0;
    }) > 0;
    if (sitelinked) write_attribution(dir, ATTRIBUTION_WIKIDATA, POI_ATTRIBUTION_FILE);
    write_strings_layout(dir, bases);
    std::filesystem::remove(dir + "/" + kCitiesLandmarksSidecar, ignored);
    emit_strategy2_sidecar(dir + "/" + kCitiesLandmarksSidecar, {}, ids);

    size_t points = 0, circles = 0, none = 0;
    for (uint32_t r : radius) (r == lc::kPoint ? points : r == lc::kNoCircle ? none : circles)++;
    std::ostringstream line;
    line << "  " << dir << ": " << n << " Cities landmarks (" << points << " points, " << circles << " circles, "
         << none << " outlines without one), " << count_cells(pairs) << " cells, " << pairs.size() << " pairs, "
         << names.size() << " bytes of POI strings, " << landmarks.tags.bytes.size() << " bytes of tags";
    return line.str();
}
