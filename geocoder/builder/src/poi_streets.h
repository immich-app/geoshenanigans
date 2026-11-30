#pragma once

#include "parent_linking.h"
#include "parsed_data.h"

struct EverythingLayer;

struct PoiStreetRequest {
    StreetBox box;
    int64_t node;
    uint32_t slot, address;
};

inline bool needs_poi_street(const PoiRecord& p) {
    if (p.tier == POI_EVERYTHING_TIER)
        return !(p.flags & (POI_FLAG_LINE | POI_FLAG_BELOW_RANK30)) && p.category != uint8_t(PoiCategory::BUILDING);
    return p.tier && !(p.flags & POI_FLAG_PLACES_ONLY);
}

inline StreetBox poi_box(const PoiRecord& p, const NodeCoord* vertices) {
    StreetBox box{p.lat, p.lat, p.lng, p.lng};
    if (p.vertex_count) box = street_box(vertices, p.vertex_count);
    return box;
}

void file_everything_streets(ParsedData& data, EverythingLayer& everything, unsigned threads);
