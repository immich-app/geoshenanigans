#include "interpolation.h"
#include "geometry.h"
#include "parallel.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <iostream>

void resolve_interpolation_endpoints(ParsedData& data) {
    const auto& sp = data.string_pool.data();
    auto get_str = [&](uint32_t off) -> const char* {
        return sp.data() + off;
    };

    // Deterministic ordering: compare housenumber first, then street name.
    // Guards against street_id == NO_DATA (sentinel for addr_points with
    // no addr:street, pending parent-street backfill) — dereferencing a
    // NO_DATA string offset would read out of bounds.
    auto addr_less = [&](uint32_t a, uint32_t b) -> bool {
        int cmp = strcmp(get_str(data.addr_points[a].housenumber_id),
                         get_str(data.addr_points[b].housenumber_id));
        if (cmp != 0) return cmp < 0;
        uint32_t sa = data.addr_points[a].street_id;
        uint32_t sb = data.addr_points[b].street_id;
        if (sa == NO_DATA || sb == NO_DATA) return sa < sb;
        return strcmp(get_str(sa), get_str(sb)) < 0;
    };

    // A point's coordinate bucket: lat/lng truncated to 1e-5 degrees, packed
    // so equal buckets give equal keys.
    auto key_of = [](float lat, float lng) -> uint64_t {
        auto la = static_cast<int32_t>(lat * 100000);
        auto ln = static_cast<int32_t>(lng * 100000);
        return (uint64_t(uint32_t(la)) << 32) | uint32_t(ln);
    };

    // Every address by bucket, then index: within a bucket the address that
    // stands for it is the smallest under addr_less, the earliest on ties.
    struct Keyed { uint64_t key; uint32_t index; };
    const size_t n = data.addr_points.size();
    std::vector<Keyed> keyed(n);
    parallel_for(n, [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++)
            keyed[i] = {key_of(data.addr_points[i].lat, data.addr_points[i].lng), static_cast<uint32_t>(i)};
    });
    parallel_sort(keyed.begin(), keyed.end(), [](const Keyed& x, const Keyed& y) {
        return x.key != y.key ? x.key < y.key : x.index < y.index;
    });
    // Collapse each bucket's run to its representative, in place: a run's
    // first slot takes the winner, the rest are dropped below.
    parallel_for_runs(n, [&](size_t i) { return keyed[i].key == keyed[i - 1].key; },
        [&](size_t b, size_t e, unsigned) {
            for (size_t run = b; run < e;) {
                size_t next = run + 1;
                uint32_t best = keyed[run].index;
                for (; next < e && keyed[next].key == keyed[run].key; next++)
                    if (addr_less(keyed[next].index, best)) best = keyed[next].index;
                keyed[run].index = best;
                for (size_t k = run + 1; k < next; k++) keyed[k].index = NO_DATA;
                run = next;
            }
        });
    keyed.erase(std::remove_if(keyed.begin(), keyed.end(), [](const Keyed& k) { return k.index == NO_DATA; }),
                keyed.end());
    auto find = [&](uint64_t key) -> const Keyed* {
        auto it = std::lower_bound(keyed.begin(), keyed.end(), key,
                                   [](const Keyed& k, uint64_t v) { return k.key < v; });
        return it != keyed.end() && it->key == key ? &*it : nullptr;
    };

    std::atomic<uint32_t> resolved{0};
    parallel_for(data.interp_ways.size(), [&](size_t b, size_t e, unsigned) {
        uint32_t local = 0;
        for (size_t w = b; w < e; w++) {
            auto& iw = data.interp_ways[w];
            if (iw.interpolation & OSM_INTERPOLATION_FLAG) continue;
            if (iw.node_count < 2) continue;
            const auto& start = data.interp_nodes[iw.node_offset];
            const auto& end = data.interp_nodes[iw.node_offset + iw.node_count - 1];
            if (const Keyed* s = find(key_of(start.lat, start.lng)))
                iw.start_number = parse_house_number(get_str(data.addr_points[s->index].housenumber_id));
            if (const Keyed* t = find(key_of(end.lat, end.lng)))
                iw.end_number = parse_house_number(get_str(data.addr_points[t->index].housenumber_id));
            if (iw.start_number > 0 && iw.end_number > 0) local++;
        }
        resolved += local;
    });

    std::cerr << "Resolved " << resolved << "/" << data.interp_ways.size()
              << " interpolation ways" << std::endl;
}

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
                if (!nodes.empty()) ranges.push_back({first, last, static_cast<uint16_t>(prev), std::move(nodes)});
            }
        }
        prev = i;
        previous = number;
    }
    return ranges;
}
