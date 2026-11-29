#pragma once

#include "parsed_data.h"
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

void resolve_interpolation_endpoints(ParsedData& data);

struct InterpolationMember {
    std::optional<uint32_t> number;
    std::string street, place;
};

struct InterpolationRange {
    uint32_t first, last;
    uint16_t member_index;
    std::vector<NodeCoord> nodes;
};

std::optional<uint32_t> interpolation_number(std::string_view value);
uint8_t interpolation_step(std::string_view type);
std::vector<InterpolationRange> interpolation_ranges(const std::vector<int64_t>& refs,
    const std::vector<PackedLocation>& points, const std::unordered_map<int64_t, InterpolationMember>& members,
    std::string_view type);
