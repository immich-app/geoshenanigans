// geocoder-diff's string id remap: each old string id whose string the new
// pools still hold → that string's new id. Held as sorted pairs, 8
// bytes a string, where the unordered_map it was (and the string-keyed map
// that built it) cost ~125 bytes a string in every variant's diff.
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <utility>
#include <vector>

#include "parallel.h"
#include "record_match.h"

// Sorted, unique u32 keys → u32 values. A directory over the keys' high bits
// sends a lookup straight to a bucket of a few keys.
class SortedU32Map {
public:
    using Pair = std::pair<uint32_t, uint32_t>;

    SortedU32Map() = default;
    // pairs: sorted by key, keys unique.
    explicit SortedU32Map(std::vector<Pair> pairs) : pairs_(std::move(pairs)) {
        if (pairs_.empty()) return;
        uint64_t span = (uint64_t)pairs_.back().first + 1;
        uint64_t width = std::max<uint64_t>(1, 8 * span / pairs_.size());  // ~8 keys a bucket
        while ((uint64_t(2) << shift_) <= width) shift_++;
        size_t buckets = bucket(pairs_.back().first) + 1;
        dir_.resize(buckets + 1);
        size_t at = 0;
        for (size_t b = 0; b <= buckets; b++) {
            while (at < pairs_.size() && bucket(pairs_[at].first) < b) at++;
            dir_[b] = static_cast<uint32_t>(at);
        }
    }

    // The value of key, or nullptr.
    const uint32_t* find(uint32_t key) const {
        size_t b = bucket(key);
        if (b + 1 >= dir_.size()) return nullptr;
        for (uint32_t i = dir_[b], end = dir_[b + 1]; i < end; i++) {
            if (pairs_[i].first == key) return &pairs_[i].second;
            if (pairs_[i].first > key) break;
        }
        return nullptr;
    }
    // key's value, or key itself when absent.
    uint32_t map(uint32_t key) const {
        const uint32_t* v = find(key);
        return v ? *v : key;
    }

    size_t size() const { return pairs_.size(); }
    std::vector<Pair>::const_iterator begin() const { return pairs_.begin(); }
    std::vector<Pair>::const_iterator end() const { return pairs_.end(); }

private:
    // 64-bit: a sparse map can need a shift of 32 or more.
    size_t bucket(uint32_t key) const { return static_cast<size_t>(uint64_t(key) >> shift_); }

    std::vector<Pair> pairs_;
    std::vector<uint32_t> dir_;
    unsigned shift_ = 0;
};

// A string pool's bytes, its strings each ended by a NUL (the last may run
// to the pool's end), with the ids [base, base + its strings).
struct StringPoolSegment {
    const char* data;
    size_t size;
    uint32_t base;
};

// A pool's strings: its NULs, and a last string without one.
inline uint32_t pool_strings(const char* data, size_t size) {
    const size_t n = static_cast<size_t>(std::count(data, data + size, '\0')) + (size && data[size - 1] != '\0');
    if (n > UINT32_MAX) throw std::length_error("a string pool of 2^32 strings or more");
    return static_cast<uint32_t>(n);
}

// Pools laid end to end from id 0 (the string tiers' ids, each tier its
// strings wide), as segments.
inline std::vector<StringPoolSegment> string_pool_segments(const std::vector<std::pair<const char*, size_t>>& pools) {
    std::vector<StringPoolSegment> segs;
    uint32_t base = 0;
    for (const auto& [data, size] : pools) {
        if (size == 0) continue;
        segs.push_back({data, size, base});
        base += pool_strings(data, size);
    }
    return segs;
}

// The (old id, new id) pairs of every old string the new pools hold, in old
// order, each to the string's last new id: what a map from string to id
// filled in pool order and looked up by each old string gives. Segments lie
// in ascending id order; a string runs to its NUL or its segment's end.
inline std::vector<SortedU32Map::Pair> string_offset_pairs(const std::vector<StringPoolSegment>& olds,
                                                           const std::vector<StringPoolSegment>& news,
                                                           unsigned threads = 0) {
    struct Str { const char* p; size_t len; };
    // A side's strings in order, each by where it starts in the side's
    // segments laid end to end, and per segment its first string's index and
    // the bytes before it.
    struct Side {
        std::vector<uint32_t> starts;
        std::vector<size_t> first;
        std::vector<uint64_t> at;
    };
    auto side_of = [](const std::vector<StringPoolSegment>& segs) {
        Side s;
        uint64_t at = 0;
        for (const auto& seg : segs) {
            s.first.push_back(s.starts.size());
            s.at.push_back(at);
            if (at + seg.size > UINT32_MAX) throw std::length_error("string pools of 4 GiB or more");
            for (size_t pos = 0; pos < seg.size; pos += strnlen(seg.data + pos, seg.size - pos) + 1)
                s.starts.push_back(static_cast<uint32_t>(at + pos));
            at += seg.size;
        }
        return s;
    };
    // The string a side's segments hold at `start` (segments are few).
    auto str_at = [](const std::vector<StringPoolSegment>& segs, const Side& s, uint32_t start) {
        size_t k = segs.size() - 1;
        while (start < s.at[k]) k--;
        const size_t pos = start - s.at[k];
        return Str{segs[k].data + pos, strnlen(segs[k].data + pos, segs[k].size - pos)};
    };
    // The id of a side's i-th string.
    auto id_of = [](const std::vector<StringPoolSegment>& segs, const Side& s, size_t i) {
        size_t k = segs.size() - 1;
        while (i < s.first[k]) k--;
        return segs[k].base + static_cast<uint32_t>(i - s.first[k]);
    };
    auto hash = [](Str s) {
        uint64_t h = 14695981039346656037ULL;
        for (size_t i = 0; i < s.len; i++) { h ^= (uint8_t)s.p[i]; h *= 1099511628211ULL; }
        return h;
    };

    const Side ns = side_of(news);
    auto by_hash = keyed_records(ns.starts.size(), [&](size_t i) { return hash(str_at(news, ns, ns.starts[i])); }, threads);
    sort_keyed_records(by_hash, threads);

    constexpr uint32_t ABSENT = UINT32_MAX;  // no string: indices stay below 2^32
    const Side os = side_of(olds);
    std::vector<uint32_t> mapped(os.starts.size(), ABSENT);
    parallel_for(os.starts.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++) {
            Str s = str_at(olds, os, os.starts[i]);
            uint64_t h = hash(s);
            auto lo = std::lower_bound(by_hash.begin(), by_hash.end(), h,
                                       [](const KeyedRecord& r, uint64_t k) { return r.key < k; });
            auto hi = lo;
            while (hi != by_hash.end() && hi->key == h) ++hi;
            for (auto it = hi; it != lo;) {  // the last string first
                --it;
                Str n = str_at(news, ns, ns.starts[it->idx]);
                if (n.len == s.len && memcmp(n.p, s.p, s.len) == 0) { mapped[i] = it->idx; break; }
            }
        }
    }, threads);

    std::vector<SortedU32Map::Pair> pairs;
    for (size_t i = 0; i < os.starts.size(); i++)
        if (mapped[i] != ABSENT) pairs.push_back({id_of(olds, os, i), id_of(news, ns, mapped[i])});
    return pairs;
}
