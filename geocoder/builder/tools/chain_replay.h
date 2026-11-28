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

inline void dictionary(SectionReader& patch, MappedFile old, uint64_t new_size, FILE* out, const std::string& scratch,
                       std::optional<RecordRemap>& remap, uint32_t max_rows) {
    const uint32_t nold = patch.varint(), nnew = patch.varint();
    if (nold > old.size || nnew > new_size || nold > max_rows || nnew > max_rows || remap) patch.malformed();
    remap.emplace(nold, scratch);
    size_t at = 0;
    uint64_t bytes = 0;
    SectionReader source(old.data, old.size, at, "old chain dictionary");
    runs(patch, nold, nnew, [&](uint8_t op, uint32_t n, uint32_t oi, uint32_t ni) {
        if (op == OP_REPLACE_RUN) patch.malformed();
        auto& input = op == OP_INSERT_RUN ? patch : source;
        const char* start = input.take(0);
        size_t left = input.left();
        for (uint32_t i = 0; i < n; ++i) skip_chain_tuple(input);
        if (op == OP_DELETE_RUN) return;
        if (op == OP_MATCH_RUN) remap->add_match(oi, ni, n);
        const size_t length = left - input.left();
        if (length > new_size - bytes) patch.malformed();
        if (fwrite(start, 1, length, out) != length) throw std::runtime_error("Cannot write chain dictionary");
        bytes += length;
    });
    if (!source.at_end() || bytes != new_size) patch.malformed();
    remap->finish_runs();
    const uint32_t count = patch.varint();
    SortedTable<RemapPair> moved(patch.take_items(count, sizeof(RemapPair)), count, "moved chains");
    moved.for_each([&](RemapPair p) {
        if (p.from >= nold || p.to >= nnew || (*remap)[p.from] != RecordRemap::NONE) patch.malformed();
    });
    remap->set_pairs(std::move(moved));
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
