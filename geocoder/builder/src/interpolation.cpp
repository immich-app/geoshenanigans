#include "interpolation.h"

#include <algorithm>
#include <cmath>

std::optional<uint32_t> interpolation_number(std::string_view value) {
    if (value.empty() || value.size() > INTERPOLATION_NUMBER_DIGITS) return {};
    uint32_t number = 0;
    for (char digit : value) {
        if (digit < '0' || digit > '9') return {};
        number = number * 10 + static_cast<unsigned>(digit - '0');
    }
    return number;
}

uint8_t interpolation_step(std::string_view type) {
    if (type == "odd" || type == "even") return 2;
    if (type == "all") return 1;
    if (type.size() == 1 && type.front() >= '1' && type.front() <= '9') return type.front() - '0';
    return 0;
}

// Clip the line at the first and last interpolated numbers. The numbered
// endpoints are separate address rows and do not belong to this range.
static std::vector<NodeCoord> clip_section(const std::vector<PackedLocation>& points,
                                           size_t a, size_t b, double from, double to) {
    const size_t n = (a < b ? b - a : a - b) + 1;
    auto point = [&](size_t i) { return points[a < b ? a + i : a - i]; };
    std::vector<double> along(n);
    for (size_t i = 1; i < n; ++i) {
        const auto p = point(i - 1), q = point(i);
        along[i] = along[i - 1] + std::hypot(q.lat() - p.lat(), q.lon() - p.lon());
    }
    if (along.back() == 0) return {};
    auto at = [&](double distance) {
        size_t i = static_cast<size_t>(std::lower_bound(along.begin() + 1, along.end(), distance) - along.begin());
        const auto p = point(i - 1), q = point(i);
        const double t = (distance - along[i - 1]) / (along[i] - along[i - 1]);
        const auto v = pack_location(p.lat() + t * (q.lat() - p.lat()), p.lon() + t * (q.lon() - p.lon()));
        return NodeCoord{static_cast<float>(v.lat()), static_cast<float>(v.lon())};
    };
    const double start = from * along.back(), end = to * along.back();
    std::vector<NodeCoord> out{at(start)};
    for (size_t i = 1; i + 1 < n; ++i) {
        if (along[i] > start && along[i] < end)
            out.push_back({static_cast<float>(point(i).lat()), static_cast<float>(point(i).lon())});
    }
    out.push_back(at(end));
    return out;
}

std::vector<InterpolationRange> interpolation_ranges(const std::vector<int64_t>& refs,
    const std::vector<PackedLocation>& points, const std::unordered_map<int64_t, InterpolationMember>& members,
    std::string_view type) {
    std::vector<InterpolationRange> ranges;
    const uint32_t step = interpolation_step(type);
    if (!step || refs.size() > MAX_NODE_COUNT || refs.size() != points.size()) return ranges;
    size_t prev = 0;
    std::optional<uint32_t> previous;
    for (size_t i = 0; i < refs.size(); ++i) {
        const auto it = members.find(refs[i]);
        if (it == members.end() || !it->second.number) continue;
        const uint32_t number = *it->second.number;
        if (previous) {
            const auto [lo, hi] = std::minmax(*previous, number);
            if (hi - lo > step) {
                uint32_t first = lo + step;
                if (type == "odd" || type == "even")
                    first = lo + ((lo % 2 == static_cast<unsigned>(type == "odd")) ? 2 : 1);
                const uint32_t last = first + (hi - 1 - first) / step * step;
                const bool ascending = *previous < number;
                auto nodes = clip_section(points, ascending ? prev : i, ascending ? i : prev,
                                          double(first - lo) / (hi - lo), double(last - lo) / (hi - lo));
                if (!nodes.empty()) {
                    ranges.push_back({first, last, static_cast<uint16_t>(prev), std::move(nodes),
                                      {members.at(refs[prev]).postcode_node, it->second.postcode_node}});
                }
            }
        }
        prev = i;
        previous = number;
    }
    return ranges;
}
