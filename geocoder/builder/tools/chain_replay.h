#pragma once
#include "merge_sequence.h"
#include "patch_format.h"

namespace chain_replay {

template<class Apply>
void runs(SectionReader& patch, uint32_t old_count, uint32_t new_count, Apply apply) {
    uint32_t old = 0, next = 0;
    while (old < old_count || next < new_count) {
        const uint8_t op = patch.u8();
        const uint32_t count = patch.varint();
        if (op > OP_REPLACE_RUN || count == 0 || (op != OP_INSERT_RUN && count > old_count - old)
            || (op != OP_DELETE_RUN && count > new_count - next)) patch.malformed();
        apply(op, count, old, next);
        if (op != OP_INSERT_RUN) old += count;
        if (op != OP_DELETE_RUN) next += count;
    }
}

// The dictionary can move a whole sorted block when a polygon disappears.
// Sample its tuple boundaries so a moved block can be read in one span.
class TupleOffsets {
    MappedFile file_;
    uint32_t count_;
    std::vector<size_t> offsets_;
public:
    TupleOffsets(MappedFile file, uint32_t count) : file_(file), count_(count) {
        size_t at = 0;
        SectionReader in(file.data, file.size, at, "old chain dictionary");
        for (uint32_t i = 0; i < count; ++i) {
            if (i % CHAIN_SEEK_ROWS == 0) offsets_.push_back(at);
            skip_chain_tuple(in);
        }
        if (!in.at_end()) in.malformed();
    }
    size_t at(uint32_t row) const {
        if (row == count_) return file_.size;
        size_t offset = offsets_.at(row / CHAIN_SEEK_ROWS);
        SectionReader in(file_.data, file_.size, offset, "old chain dictionary");
        for (size_t j = 0; j < row % CHAIN_SEEK_ROWS; ++j) skip_chain_tuple(in);
        return offset;
    }
};

inline void dictionary(SectionReader& patch, MappedFile old, uint64_t new_size, FILE* out, const std::string& scratch,
                       std::optional<RecordRemap>& remap, uint32_t max_rows) {
    const uint32_t nold = patch.varint(), nnew = patch.varint();
    if (nold > old.size || nnew > new_size || nold > max_rows || nnew > max_rows || remap) patch.malformed();
    const TupleOffsets offsets(old, nold);
    std::unordered_set<uint32_t> retired;
    const uint32_t nslots = patch.varint();
    patch.require(nslots);
    for (uint32_t j = 0; j < nslots; ++j) retired.insert(patch.varint());
    std::vector<ChainAdditions> recipes;
    const uint32_t nrecipes = patch.varint();
    if (nrecipes > nnew) patch.malformed();
    for (uint32_t j = 0; j < nrecipes; ++j) {
        auto& additions = recipes.emplace_back();
        const uint32_t count = patch.varint();
        patch.require(uint64_t{count} * 2);
        for (uint32_t k = 0; k < count; ++k) {
            const uint32_t pos = patch.varint(), slot = patch.varint();
            if (!additions.empty() && additions.back().first >= pos) patch.malformed();
            additions.emplace_back(pos, slot);
        }
    }
    uint64_t bytes = 0;
    auto write = [&](const char* start, size_t length) {
        if (length > new_size - bytes) patch.malformed();
        if (fwrite(start, 1, length, out) != length) throw std::runtime_error("Cannot write chain dictionary");
        bytes += length;
    };
    std::vector<uint32_t> slots;
    std::vector<char> encoded;
    uint32_t previous_end = 0;
    for (uint32_t i = 0; i < nnew;) {
        const uint32_t kind = patch.varint(), count = patch.varint();
        if (!count || count > nnew - i) patch.malformed();
        i += count;
        if (kind == CHAIN_LITERAL) {
            const char* start = patch.take(0);
            const size_t left = patch.left();
            for (uint32_t j = 0; j < count; ++j) skip_chain_tuple(patch);
            write(start, left - patch.left());
            continue;
        }
        const uint32_t from = previous_end + unzigzag32(patch.varint());
        if (from >= nold || count > nold - from) patch.malformed();
        previous_end = from + count;
        size_t at = offsets.at(from);
        if (kind == CHAIN_COPY) {
            write(old.data + at, offsets.at(previous_end) - at);
            continue;
        }
        if (kind - CHAIN_FIRST_RECIPE >= recipes.size()) patch.malformed();
        const auto& additions = recipes[kind - CHAIN_FIRST_RECIPE];
        SectionReader source(old.data, old.size, at, "old chain dictionary");
        for (uint32_t j = 0; j < count; ++j) {
            read_chain_tuple(source, slots);
            slots.erase(std::remove_if(slots.begin(), slots.end(), [&](uint32_t s) { return retired.count(s); }), slots.end());
            const uint64_t length = uint64_t{slots.size()} + additions.size();
            if (length > UINT32_MAX || (!additions.empty() && additions.back().first >= length)) patch.malformed();
            encoded.clear();
            write_varint(encoded, length);
            size_t kept = 0, added = 0;
            for (uint32_t pos = 0; pos < length; ++pos) {
                if (added < additions.size() && additions[added].first == pos) write_varint(encoded, additions[added++].second);
                else write_varint(encoded, slots[kept++]);
            }
            write(encoded.data(), encoded.size());
        }
    }
    if (bytes != new_size) patch.malformed();
    remap.emplace(nold, scratch);
    previous_end = 0;
    for (uint32_t i = 0; i < nold;) {
        const uint32_t skipped = patch.varint();
        if (skipped > nold - i) patch.malformed();
        i += skipped;
        if (i == nold) break;
        const uint32_t count = patch.varint(), target = previous_end + unzigzag32(patch.varint());
        if (!count || count > nold - i || target >= nnew || count > nnew - target) patch.malformed();
        remap->add_match(i, target, count);
        i += count;
        previous_end = target + count;
    }
    remap->finish_runs();
}

inline void column(SectionReader& patch, SequentialFileReader& old, uint64_t new_size, FILE* out,
                   const std::optional<RecordRemap>& remap, uint32_t max_rows) {
    constexpr size_t word = sizeof(uint32_t);
    if (old.size() % word || new_size % word) patch.malformed();
    require_merge_records("chain column", old.size(), new_size, word, max_rows);
    size_t hint = 0;
    runs(patch, old.size() / word, new_size / word, [&](uint8_t op, uint32_t n, uint32_t oi, uint32_t) {
        if (op == OP_DELETE_RUN) return;
        if (op == OP_MATCH_RUN && !remap) {
            append_old_range(old, out, uint64_t{oi} * word, uint64_t{n} * word, "chain column");
            return;
        }
        std::array<uint32_t, SEQUENTIAL_READ_BUFFER_BYTES / word> buffer;
        for (uint32_t done = 0; done < n;) {
            const size_t count = std::min<size_t>(n - done, buffer.size());
            if (op == OP_MATCH_RUN) {
                old.read(uint64_t{oi + done} * word, reinterpret_cast<char*>(buffer.data()), count * word);
                for (size_t i = 0; i < count; ++i) {
                    auto& id = buffer[i];
                    if (id == UINT32_MAX) continue;
                    if (id >= remap->size()) patch.malformed();
                    id = remap->lookup(id, hint);
                }
            } else {
                for (size_t i = 0; i < count; ++i) buffer[i] = patch.varint();
            }
            if (fwrite(buffer.data(), word, count, out) != count) throw std::runtime_error("Cannot write chain column");
            done += count;
        }
    });
}

} // namespace chain_replay
