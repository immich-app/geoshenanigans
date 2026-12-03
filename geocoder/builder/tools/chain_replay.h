#pragma once
#include <climits>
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
    PatchFile& file_;
    uint32_t count_;
    SpillArray<size_t> offsets_;
public:
    TupleOffsets(PatchFile& file, uint32_t count, const std::string& scratch)
        : file_(file), count_(count), offsets_(scratch, "chain tuple offsets") {
        size_t at = 0;
        SectionReader in(PatchBytes(file), file.size(), at, "old chain dictionary");
        for (uint32_t i = 0; i < count; ++i) {
            if (i % CHAIN_SEEK_ROWS == 0) offsets_.append(at);
            skip_chain_tuple(in);
        }
        if (!in.at_end()) in.malformed();
        offsets_.finish();
    }
    size_t at(uint32_t row) const {
        if (row == count_) return file_.size();
        size_t offset = offsets_[row / CHAIN_SEEK_ROWS];
        SectionReader in(PatchBytes(file_), file_.size(), offset, "old chain dictionary");
        for (size_t j = 0; j < row % CHAIN_SEEK_ROWS; ++j) skip_chain_tuple(in);
        return offset;
    }
};

// A sparse bitmap accepts repeated and unordered slots. The sole dirty page
// also coalesces the producer's sorted retirements into sequential writes.
class RetiredSlots {
public:
    RetiredSlots(SectionReader& patch, const std::string& scratch) {
        const uint32_t count = patch.varint();
        patch.require(count);
        if (!count) return;
        const std::string path = scratch + "/retired";
        std::unique_ptr<FILE, int (*)(FILE*)> out(fopen(path.c_str(), "w+b"), fclose);
        if (!out) throw std::runtime_error("Cannot create retired slot bitmap");
        std::array<unsigned char, PATCH_CACHE_BYTES> page;
        uint32_t start = UINT32_MAX;
        size_t end = 0;
        auto flush = [&] {
            if (start == UINT32_MAX) return;
            gcs::pwrite_all(fileno(out.get()), page.data(), page.size(), start, path);
            end = std::max(end, start + page.size());
        };
        for (uint32_t i = 0; i < count; ++i) {
            const uint32_t slot = patch.varint(), byte = slot / CHAR_BIT;
            const uint32_t base = byte - byte % page.size();
            if (start != base) {
                flush();
                if (base < end) gcs::pread_all(fileno(out.get()), page.data(), page.size(), base, path);
                else page.fill(0);
                start = base;
            }
            page[byte - base] |= 1u << (slot % CHAR_BIT);
        }
        flush();
        if (fclose(out.release()) != 0) throw std::runtime_error("Cannot write retired slot bitmap");
        bits_.emplace(path);
        if (!bits_->is_open()) throw std::runtime_error("Cannot read retired slot bitmap");
    }
    bool any() const { return bits_.has_value(); }
    bool contains(uint32_t slot) {
        const auto byte = slot / CHAR_BIT;
        return bits_ && byte < bits_->size() && (static_cast<uint8_t>(*bits_->view(byte, 1)) >> (slot % CHAR_BIT) & 1);
    }
private:
    std::optional<PatchFile> bits_;
};

inline void dictionary(SectionReader& patch, PatchFile& old, uint64_t new_size, FILE* out, const std::string& scratch,
                       std::optional<RecordRemap>& remap, uint32_t max_rows, TableCache* cache = nullptr) {
    const uint32_t nold = patch.varint(), nnew = patch.varint();
    if (nold > old.size() || nnew > new_size || nold > max_rows || nnew > max_rows || remap) patch.malformed();
    const TupleOffsets offsets(old, nold, scratch);
    RetiredSlots retired(patch, scratch);
    SpillArray<size_t> recipes(scratch, "chain recipe offsets");
    const uint32_t nrecipes = patch.varint();
    if (nrecipes > nnew) patch.malformed();
    for (uint32_t j = 0; j < nrecipes; ++j) {
        recipes.append(patch.position());
        const uint32_t count = patch.varint();
        patch.require(uint64_t{count} * 2);
        uint32_t previous = 0;
        for (uint32_t k = 0; k < count; ++k) {
            const uint32_t pos = patch.varint();
            patch.varint();
            if (k && previous >= pos) patch.malformed();
            previous = pos;
        }
    }
    recipes.finish();
    uint64_t bytes = 0;
    auto account = [&](size_t n) {
        if (n > new_size - bytes) patch.malformed();
        bytes += n;
    };
    auto emit = [&](uint32_t value) {
        uint8_t buf[(sizeof(value) * CHAR_BIT + 6) / 7];
        const size_t n = string_files::put_varint(buf, value);
        account(n);
        if (fwrite(buf, 1, n, out) != n) throw std::runtime_error("Cannot write chain dictionary");
    };
    uint32_t previous_end = 0;
    for (uint32_t i = 0; i < nnew;) {
        const uint32_t kind = patch.varint(), count = patch.varint();
        if (!count || count > nnew - i) patch.malformed();
        i += count;
        if (kind == CHAIN_LITERAL) {
            const PatchBytes start = patch.take(0);
            const size_t before = patch.position();
            for (uint32_t j = 0; j < count; ++j) skip_chain_tuple(patch);
            const size_t length = patch.position() - before;
            account(length);
            start.write(out, length);
            continue;
        }
        const uint32_t from = previous_end + unzigzag32(patch.varint());
        if (from >= nold || count > nold - from) patch.malformed();
        previous_end = from + count;
        size_t at = offsets.at(from);
        if (kind == CHAIN_COPY) {
            const size_t length = offsets.at(previous_end) - at;
            account(length);
            old.append(out, at, length);
            continue;
        }
        if (kind - CHAIN_FIRST_RECIPE >= nrecipes) patch.malformed();
        const size_t recipe = recipes[kind - CHAIN_FIRST_RECIPE];
        SectionReader source(PatchBytes(old), old.size(), at, "old chain dictionary");
        for (uint32_t j = 0; j < count; ++j) {
            size_t add_at = recipe;
            auto additions = patch.cursor(add_at);
            const uint32_t nadd = additions.varint(), slots = source.varint();
            source.require(slots);
            // The length precedes the slots. Count survivors with a second
            // cursor, then merge them with additions directly into the file.
            size_t scan_at = at;
            auto scan = source.cursor(scan_at);
            uint64_t length = uint64_t{slots} + nadd;
            if (retired.any()) {
                for (uint32_t k = 0; k < slots; ++k) length -= retired.contains(scan.varint());
            }
            if (length > UINT32_MAX) patch.malformed();
            emit(static_cast<uint32_t>(length));
            uint32_t left = nadd;
            uint32_t next = left ? additions.varint() : UINT32_MAX;
            uint32_t pos = 0;
            auto insert = [&] {
                while (left && next == pos) {
                    emit(additions.varint());
                    ++pos;
                    next = --left ? additions.varint() : UINT32_MAX;
                }
            };
            for (uint32_t k = 0; k < slots; ++k) {
                const uint32_t slot = source.varint();
                if (retired.contains(slot)) continue;
                insert();
                emit(slot);
                ++pos;
            }
            insert();
            if (left || pos != length) patch.malformed();
        }
    }
    if (bytes != new_size) patch.malformed();
    remap.emplace(nold, scratch, cache);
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
