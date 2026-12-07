// string_offset_map.h: the diff's string id remap must keep the exact
// mapping of a string-keyed hash map.
#include "string_offset_map.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <map>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "test_framework.h"

namespace {

using Pairs = std::vector<SortedU32Map::Pair>;

// Every string of the tiers in order with its id: the strings of the tiers
// before its own, then its rank in its tier (a tier's last string may lack
// its NUL).
std::vector<std::pair<std::string, uint32_t>> ids_of(const std::vector<std::string>& tiers) {
    std::vector<std::pair<std::string, uint32_t>> out;
    for (const auto& t : tiers)
        for (size_t pos = 0; pos < t.size();) {
            const size_t len = strnlen(t.c_str() + pos, t.size() - pos);
            out.push_back({t.substr(pos, len), static_cast<uint32_t>(out.size())});
            pos += len + 1;
        }
    return out;
}

// The remap as a string-keyed map gives it: the last id of each new string
// winning.
Pairs reference_remap(const std::vector<std::string>& old_tiers, const std::vector<std::string>& new_tiers) {
    std::unordered_map<std::string, uint32_t> new_id;
    for (const auto& [s, id] : ids_of(new_tiers)) new_id[s] = id;
    Pairs out;
    for (const auto& [s, id] : ids_of(old_tiers)) {
        auto it = new_id.find(s);
        if (it != new_id.end()) out.push_back({id, it->second});
    }
    return out;
}

// Five tiers of strings from a small alphabet, so strings repeat within and
// across tiers; some tiers empty, and with `unterminated` some lacking their
// final NUL.
std::vector<std::string> random_tiers(std::mt19937& rng, bool unterminated) {
    static const char* words[] = {"", "a", "b", "ab", "ba", "abc", "Main St", "Main", "St", "x"};
    std::vector<std::string> tiers(5);
    for (auto& t : tiers) {
        if (rng() % 4 == 0) continue;
        int n = 1 + rng() % 30;
        for (int i = 0; i < n; i++) t += std::string(words[rng() % 10]) + '\0';
        if (unterminated && rng() % 3 == 0) t += words[1 + rng() % 9];
    }
    return tiers;
}

Pairs remap_of(const std::vector<std::string>& old_tiers, const std::vector<std::string>& new_tiers, unsigned threads) {
    auto pools = [](const std::vector<std::string>& tiers) {
        std::vector<std::pair<const char*, size_t>> p;
        for (const auto& t : tiers) p.push_back({t.data(), t.size()});
        return p;
    };
    return string_offset_pairs(string_pool_segments(pools(old_tiers)), string_pool_segments(pools(new_tiers)), threads);
}

}  // namespace

TEST(string_offset_pairs_match_a_string_keyed_remap) {
    std::mt19937 rng(17);
    for (int round = 0; round < 400; round++) {
        bool unterminated = round % 2 == 1;
        auto old_tiers = random_tiers(rng, unterminated), new_tiers = random_tiers(rng, unterminated);
        Pairs expect = reference_remap(old_tiers, new_tiers);
        for (unsigned threads : {1u, 3u}) CHECK(remap_of(old_tiers, new_tiers, threads) == expect);
    }
}

TEST(string_offset_pairs_maps_moved_and_kept_strings) {
    // "b" moved from tier 0 to tier 1, "a" stayed put, "c" was deleted: ids
    // are ranks, tier 1's after tier 0's one string.
    std::vector<std::string> old_tiers = {std::string("a\0b\0c\0", 6), "", "", "", ""};
    std::vector<std::string> new_tiers = {std::string("a\0", 2), std::string("b\0", 2), "", "", ""};
    Pairs expect = {{0, 0}, {1, 1}};
    CHECK(remap_of(old_tiers, new_tiers, 2) == expect);
}

TEST(string_pool_segments_count_each_pools_strings) {
    // A pool's last string without its NUL is a string of its own, and the
    // next pool's ids start after it.
    const std::string a("x\0yz", 4), b("w\0", 2);
    const auto segs = string_pool_segments({{a.data(), a.size()}, {nullptr, 0}, {b.data(), b.size()}});
    REQUIRE(segs.size() == 2u);
    CHECK_EQ(segs[0].base, 0u);
    CHECK_EQ(segs[1].base, 2u);
    CHECK_EQ(pool_strings(a.data(), a.size()), 2u);
}

TEST(sorted_u32_map_finds_exactly_its_keys) {
    std::mt19937 rng(4);
    for (uint32_t range : {1u, 10u, 1000u, 1u << 20, 0xFFFFFFFFu}) {
        for (size_t n : {size_t(0), size_t(1), size_t(7), size_t(5000)}) {
            std::map<uint32_t, uint32_t> ref;
            while (ref.size() < std::min<size_t>(n, range)) ref[rng() % range] = rng();
            SortedU32Map m(Pairs(ref.begin(), ref.end()));
            CHECK_EQ(m.size(), ref.size());
            CHECK(Pairs(m.begin(), m.end()) == Pairs(ref.begin(), ref.end()));
            for (int q = 0; q < 3000; q++) {
                uint32_t k = q < 3 ? std::vector<uint32_t>{0u, range - 1, 0xFFFFFFFFu}[q] : rng() % range;
                auto it = ref.find(k);
                const uint32_t* got = m.find(k);
                CHECK(it == ref.end() ? got == nullptr : got != nullptr && *got == it->second);
                CHECK_EQ(m.map(k), it == ref.end() ? k : it->second);
            }
        }
    }
}
