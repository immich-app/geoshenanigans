#pragma once

#include <cstring>

#include "water_layer.h"

namespace land {

inline uint16_t island_kind(const char* place) {
    if (!place) return 0;
    if (std::strcmp(place, "island") == 0) return kIsland;
    if (std::strcmp(place, "islet") == 0) return kIslet;
    if (std::strcmp(place, "archipelago") == 0) return kArchipelago;
    return 0;
}

struct CoastWay {
    int64_t id, first, last;
    std::vector<PackedLocation> vertices;
};

struct IslandSource;  // island_presets.h

water::Build assemble_islands(water::Collected& input, unsigned threads);
water::Build assemble_coast(std::vector<CoastWay> ways);
// Writes the layer's simplified and exact tiers (`multi`, else the exact
// one alone) for the planet and, with `continents`, each continent. With
// `source`, leaves there the objects, the simplified tier's rings and the
// polygons' identities (island_presets.h).
void write_regions(water::Build build, const char* layer, const std::string& output, const std::string& previous,
                   bool continents, bool multi, unsigned threads, IslandSource* source = nullptr);
// Writes `build`'s polygons (`identities` theirs) in the outline tier
// (kOutlineStage) at <region>/<layer>/ for the planet and, with
// `continents`, each continent.
void write_outline_layer(water::Build build, water::PolygonIdentities identities, const std::string& layer,
                         const std::string& output, const std::string& previous, bool continents, unsigned threads);

}  // namespace land
