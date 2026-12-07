// The strings of a tier or pool that some records use, back to back in their
// order there, and where each one lands: its rank among them (a dir's own
// string ids) and its offset in their bytes. The continent split's pool
// (continent_filter.cpp), admin-minimal's own core strings (cell_index.cpp),
// the Cities landmarks' names (cities_landmarks.cpp) and the water layer's
// names (water_layer.cpp).
#pragma once

#include <atomic>
#include <cstdint>
#include <cstring>
#include <vector>

#include "parallel.h"
#include "ranked_bits.h"
#include "types.h"

class StringSubset {
public:
    // The strings of the ids below n set in `used` (mark_bit, one bit per
    // id), each id's string at string_of(id).
    template <class StringOf>
    StringSubset(size_t n, const std::vector<std::atomic<uint64_t>>& used, StringOf string_of) : kept_(n, used) {
        const std::vector<uint32_t> ids = kept_.ones();
        offsets_ = parallel_offsets<uint32_t>(ids.size(), [&](size_t k) {
            return static_cast<uint32_t>(std::strlen(string_of(ids[k])) + 1);
        });
        parallel_resize(bytes_, offsets_.back());
        parallel_for(ids.size(), [&](size_t b, size_t e, unsigned) {
            for (size_t k = b; k < e; k++)
                std::memcpy(bytes_.data() + offsets_[k], string_of(ids[k]), offsets_[k + 1] - offsets_[k]);
        });
    }
    // The strings at the pool offsets set in `used` (one bit per pool byte),
    // each a string's start.
    StringSubset(const std::vector<char>& pool, const std::vector<std::atomic<uint64_t>>& used)
        : StringSubset(pool.size(), used, [&](uint32_t off) { return pool.data() + off; }) {}

    // The kept strings, back to back.
    const std::vector<char>& bytes() const { return bytes_; }
    std::vector<char> take_bytes() { return std::move(bytes_); }
    // How many there are.
    uint32_t count() const { return static_cast<uint32_t>(offsets_.size() - 1); }

    // The rank among the kept strings of the string at id; NO_DATA for one
    // not kept.
    uint32_t rank_of(uint32_t id) const {
        const size_t k = kept_.index(id);
        return k == RankedBits::npos ? NO_DATA : static_cast<uint32_t>(k);
    }
    // Where the string at id lands in bytes(); NO_DATA for one not kept.
    uint32_t offset_of(uint32_t id) const {
        const size_t k = kept_.index(id);
        return k == RankedBits::npos ? NO_DATA : offsets_[k];
    }

private:
    RankedBits kept_;
    std::vector<uint32_t> offsets_;
    std::vector<char> bytes_;
};
