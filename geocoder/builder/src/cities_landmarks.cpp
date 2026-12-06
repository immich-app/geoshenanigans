#include "cities_landmarks.h"

#include <algorithm>
#include <iostream>

#include "id_allocator.h"
#include "parallel.h"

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

    std::sort(previous.begin(), previous.end());
    previous.erase(std::unique(previous.begin(), previous.end()), previous.end());
    auto incumbent = [&](size_t i) {
        const uint64_t id = osm_id(i);
        return id != 0 && std::binary_search(previous.begin(), previous.end(), id);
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
    std::vector<Key> keys(candidates.size());
    parallel_for(candidates.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            const uint32_t i = candidates[k];
            keys[k] = Key{sitelinks(i), incumbent(i), as_major(i).importance, osm_id(i), i};
        }
    }, threads);
    parallel_sort(keys.begin(), keys.end(), [](const Key& a, const Key& b) {
        if (a.sitelinks != b.sitelinks) return a.sitelinks > b.sitelinks;
        if (a.incumbent != b.incumbent) return a.incumbent;
        if (a.importance != b.importance) return a.importance > b.importance;
        if (a.osm_id != b.osm_id) return a.osm_id < b.osm_id;
        return a.slot < b.slot;
    }, threads);

    CitiesLandmarksPick pick;
    pick.candidates = keys.size();
    pick.yesterday = previous.size();
    if (keys.size() >= limit && limit > 0) pick.sitelinks_at_cut = keys[limit - 1].sitelinks;
    data.poi_cities.assign(n, 0);
    for (size_t r = 0; r < keys.size(); r++) {
        if (!(r < limit || (keys[r].incumbent && r < stay))) continue;
        data.poi_cities[keys[r].slot] = 1;
        pick.selected++;
        if (keys[r].incumbent) pick.kept++;
        else pick.entered++;
    }
    pick.left = pick.yesterday - pick.kept;
    free_storage(data.poi_sitelinks);
    return pick;
}

void select_cities_landmarks(ParsedData& data, const std::string& planet_prev, unsigned threads) {
    const CitiesLandmarksPick pick =
        pick_cities_landmarks(data, previous_rows(planet_prev), kCitiesLandmarks, kCitiesLandmarksStay, threads);
    std::cerr << "  Cities landmarks: " << pick.selected << " of " << pick.candidates << " candidates, "
              << pick.sitelinks_at_cut << " sitelinks at rank " << kCitiesLandmarks << "; yesterday's "
              << pick.yesterday << ", kept " << pick.kept << ", entered " << pick.entered << ", left " << pick.left
              << std::endl;
}
