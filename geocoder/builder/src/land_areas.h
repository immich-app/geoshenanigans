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

water::Build assemble_islands(water::Collected& input, unsigned threads);
water::Build assemble_coast(std::vector<CoastWay> ways);
void write_regions(water::Build build, const char* layer, const std::string& output, const std::string& previous,
                   bool continents, bool multi, unsigned threads);

}  // namespace land
