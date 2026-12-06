// The fixed index: a non-decreasing sequence of u32 values (arc_index.bin's slot offsets,
// admin_ring_index.bin's ring offsets) in blocks of a fixed width, readable at any index with one
// directory entry and one bit field: the O(1) form beside the offset index (offset_index.h), for
// the readers whose every lookup it would slow (an admin lookup reads an arc's span per ref of its
// rings). The builder writes it, the patcher rebuilds it through Encoder, the server reads it in
// place (server/src/fixed_index.rs) and the transport decoder writes it as it packs. Integers are
// little-endian, bits LSB first.
//
//   the blocks, back to back, each from a byte: the values in blocks of BLOCK (256), the last one
//     shorter. A block of m values v_0 <= ... <= v_{m-1}, of span s = v_{m-1} - v_0, holds each
//     value's residual from the block's line, line_k = (k s 257) >> 16 (k s / 255 a little short:
//     s - ceil(s / 65536) at k = 255, and 0 at k = 0):
//       r_k = v_k - v_0 - line_k - lo, lo the least of v_k - v_0 - line_k (0 or below),
//     at w bits each, w the bits of the largest r_k (0 when every one is 0), the last byte filled
//     with zero bits (ceil(m w / 8) bytes). A block's offsets grow about as fast as its line, so
//     its residuals take fewer bits than its values less the first would (and pack no tighter to a
//     general-purpose compressor, whose window sees through a u32 array but not through bits).
//   the directory: per block an entry of ENTRY_BYTES: its origin (u32), v_0 + lo mod 2^32; s (u32);
//     the offset of its first byte (u32); w (u8). Value k is origin + line_k + r_k mod 2^32.
//   the footer, FOOTER_BYTES: the count of values (u32) and "OFX2".
// No values: the footer alone. A file's blocks end before 4 GiB. A lookup reads its block's entry
// (the directory is a small array a reader keeps cached) and one word of the block's bits.
//
// The encoding has no choices, so a sequence has one encoding, and the decoders refuse any other:
// a block other than the one its values give (its origin, span, width or residuals), bits set in
// the filling, a decreasing value, a block that doesn't start where the blocks before it end or
// that runs past the directory, blocks that don't end at the directory, a count its blocks don't
// hold.
#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

namespace fixed_index {

inline constexpr size_t BLOCK = 256, FOOTER_BYTES = 8, ENTRY_BYTES = 13;
inline constexpr size_t MAX_BLOCK_BYTES = 32 * BLOCK / 8;
inline constexpr char MAGIC[4] = {'O', 'F', 'X', '2'};

[[noreturn]] inline void malformed(const std::string& what) { throw std::runtime_error("Malformed fixed index: " + what); }

inline uint32_t get32(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return v;
}
inline void put32(uint8_t* p, uint32_t v) { std::memcpy(p, &v, 4); }

// The bits of a value up to `max` (0 for 0).
inline uint32_t width_of(uint32_t max) { return max ? 32 - uint32_t(__builtin_clz(max)) : 0; }
inline size_t blocks_of(uint64_t count) { return size_t((count + BLOCK - 1) / BLOCK); }
inline size_t values_in_block(uint64_t count, size_t block) {
    const uint64_t first = uint64_t(block) * BLOCK;
    return size_t(std::min<uint64_t>(BLOCK, count - first));
}
// The bytes of a block of m values at w bits each.
inline size_t block_bytes(size_t m, uint32_t w) { return (m * w + 7) / 8; }
// A block's line at k (k < BLOCK) for its span s.
inline uint32_t line(size_t k, uint32_t s) { return uint32_t((uint64_t(k) * s * 257) >> 16); }

// A block's directory entry.
struct Entry {
    uint32_t origin = 0, span = 0, offset = 0;
    uint32_t w = 0;
};
inline Entry read_entry(const uint8_t* p) { return Entry{get32(p), get32(p + 4), get32(p + 8), p[12]}; }
inline void put_entry(uint8_t* p, const Entry& e) {
    put32(p, e.origin);
    put32(p + 4, e.span);
    put32(p + 8, e.offset);
    p[12] = uint8_t(e.w);
}

// The w bits at bit `at` of p (w <= 32).
inline uint32_t field(const uint8_t* p, size_t at, uint32_t w) {
    uint64_t v = 0;
    for (uint32_t b = 0; b < w; b++) v |= uint64_t(p[(at + b) >> 3] >> ((at + b) & 7) & 1) << b;
    return uint32_t(v);
}

// The block of the m values v (non-decreasing, 1 <= m <= BLOCK): its entry (offset 0), and its bits
// into out (MAX_BLOCK_BYTES bytes, of which it writes block_bytes(m, w)).
inline Entry encode_block(const uint32_t* v, size_t m, uint8_t* out) {
    const uint32_t s = v[m - 1] - v[0];
    int64_t lo = 0;
    for (size_t k = 0; k < m; k++) lo = std::min<int64_t>(lo, int64_t(v[k]) - v[0] - line(k, s));
    // Every residual is at most s: v_k - v_0 - line_k lies within s of every other one.
    uint32_t top = 0;
    for (size_t k = 0; k < m; k++) top = std::max(top, uint32_t(int64_t(v[k]) - v[0] - line(k, s) - lo));
    const Entry e{uint32_t(int64_t(v[0]) + lo), s, 0, width_of(top)};
    std::memset(out, 0, block_bytes(m, e.w));
    for (size_t k = 0; k < m; k++) {
        const uint32_t r = uint32_t(int64_t(v[k]) - v[0] - line(k, s) - lo);
        for (uint32_t b = 0; b < e.w; b++)
            if (r >> b & 1) out[(k * e.w + b) >> 3] |= uint8_t(1u << ((k * e.w + b) & 7));
    }
    return e;
}
inline Entry encode_block(const uint32_t* v, size_t m, std::vector<uint8_t>& out) {
    out.resize(MAX_BLOCK_BYTES);
    const Entry e = encode_block(v, m, out.data());
    out.resize(block_bytes(m, e.w));
    return e;
}

// The block of m values whose entry is e and whose bits are at p (`avail` bytes, exactly the
// block's) decoded into v, after the value `prev` (the last of the block before it; 0 for the
// first block). Refuses one the encoder would not write.
inline void decode_block(const Entry& e, const uint8_t* p, size_t avail, size_t m, uint32_t prev, uint32_t* v) {
    if (e.w > 32) malformed("a block of " + std::to_string(e.w) + " bits a value");
    if (avail != block_bytes(m, e.w)) malformed("a block of " + std::to_string(avail) + " bytes, not its values'");
    if ((m * e.w) % 8 && p[(m * e.w) / 8] >> ((m * e.w) % 8)) malformed("bits set past a block's last value");
    for (size_t k = 0; k < m; k++) {
        v[k] = e.origin + line(k, e.span) + field(p, k * e.w, e.w);
        if (v[k] < (k ? v[k - 1] : prev)) malformed(k ? "a decreasing value" : "a block whose first value is less than the value before it");
    }
    uint8_t again[MAX_BLOCK_BYTES];
    const Entry want = encode_block(v, m, again);
    if (want.span != e.span) malformed("a block whose span is not its values'");
    if (want.origin != e.origin || want.w != e.w || std::memcmp(again, p, avail) != 0)
        malformed("a block other than its values' (its origin, width or residuals)");
}

// A file's footer, from its last FOOTER_BYTES bytes (`tail`; null for a file shorter than that)
// and its size.
struct Footer {
    uint32_t count = 0;
    size_t blocks = 0;
    uint64_t dir_at = 0;  // where the directory starts: the blocks' bytes
};
inline Footer read_footer(const uint8_t* tail, uint64_t size) {
    if (size < FOOTER_BYTES || !tail) malformed("a file shorter than its footer");
    if (std::memcmp(tail + 4, MAGIC, 4) != 0) malformed("no OFX2 in its footer");
    Footer f;
    f.count = get32(tail);
    f.blocks = blocks_of(f.count);
    const uint64_t dir = ENTRY_BYTES * uint64_t(f.blocks);
    if (size - FOOTER_BYTES < dir) malformed("a directory past the start of the file");
    f.dir_at = size - FOOTER_BYTES - dir;
    if (f.dir_at > uint64_t(f.blocks) * MAX_BLOCK_BYTES) malformed("blocks longer than their values can take");
    return f;
}

// Writes a sequence's blocks through sink as they fill: one block buffered. The directory's
// entries wait in directory() until the caller takes them (clear_directory), and go after the
// blocks (put_entry), then footer().
template <class Sink>
class Encoder {
public:
    explicit Encoder(Sink sink) : sink_(std::move(sink)) {}
    Encoder(const Encoder&) = delete;
    Encoder& operator=(const Encoder&) = delete;

    void add(uint32_t v) {
        if (finished_) throw std::logic_error("fixed_index::Encoder: add after finish");
        if (count_ && v < last_) malformed("a decreasing value");
        if (count_ == UINT32_MAX) malformed("more than 2^32 - 1 values: their count is a u32");
        last_ = v;
        count_++;
        block_[m_++] = v;
        if (m_ == BLOCK) flush();
    }
    void finish() {
        if (finished_) return;
        finished_ = true;
        flush();
    }
    std::array<uint8_t, FOOTER_BYTES> footer() const {
        std::array<uint8_t, FOOTER_BYTES> f{};
        put32(f.data(), count_);
        std::memcpy(f.data() + 4, MAGIC, 4);
        return f;
    }
    uint32_t count() const { return count_; }
    // The directory entries of the blocks written since the last clear_directory.
    const std::vector<Entry>& directory() const { return dir_; }
    void clear_directory() { dir_.clear(); }

private:
    void flush() {
        if (!m_) return;
        if (offset_ > UINT32_MAX) malformed("blocks past 4 GiB");
        Entry e = encode_block(block_.data(), m_, bytes_);
        e.offset = uint32_t(offset_);
        dir_.push_back(e);
        sink_(bytes_.data(), bytes_.size());
        offset_ += bytes_.size();
        m_ = 0;
    }

    Sink sink_;
    std::array<uint32_t, BLOCK> block_{};
    size_t m_ = 0;
    uint32_t count_ = 0, last_ = 0;
    uint64_t offset_ = 0;
    bool finished_ = false;
    std::vector<uint8_t> bytes_;
    std::vector<Entry> dir_;
};

// A whole file of `values` (the builder's, and the tests').
inline std::vector<uint8_t> encode(const std::vector<uint32_t>& values) {
    std::vector<uint8_t> out;
    Encoder enc([&](const uint8_t* p, size_t n) { out.insert(out.end(), p, p + n); });
    for (const uint32_t v : values) enc.add(v);
    enc.finish();
    for (const Entry& e : enc.directory()) {
        uint8_t b[ENTRY_BYTES];
        put_entry(b, e);
        out.insert(out.end(), b, b + ENTRY_BYTES);
    }
    const auto f = enc.footer();
    out.insert(out.end(), f.begin(), f.end());
    return out;
}

// Every value of the file in `data` (`size` bytes), in order, to emit(value), checked as the
// encoder writes it: the strict decoder.
template <class Emit>
void decode(const uint8_t* data, uint64_t size, Emit emit) {
    const Footer f = read_footer(size >= FOOTER_BYTES ? data + size - FOOTER_BYTES : nullptr, size);
    std::array<uint32_t, BLOCK> v{};
    uint64_t at = 0;
    uint32_t prev = 0;
    for (size_t b = 0; b < f.blocks; b++) {
        const Entry e = read_entry(data + f.dir_at + ENTRY_BYTES * b);
        if (e.offset != at) malformed("block " + std::to_string(b) + " is not where the blocks before it end");
        if (e.w > 32) malformed("a block of " + std::to_string(e.w) + " bits a value");
        const size_t m = values_in_block(f.count, b), n = block_bytes(m, e.w);
        if (at + n > f.dir_at) malformed("block " + std::to_string(b) + " runs past the directory");
        decode_block(e, data + at, n, m, prev, v.data());
        for (size_t i = 0; i < m; i++) emit(v[i]);
        prev = v[m - 1];
        at += n;
    }
    if (at != f.dir_at) malformed("bytes between the blocks and the directory");
}

// Random access over a file the caller holds: get(i) reads the directory entry of i's block and
// one bit field. Bounds-checked; the full checks are decode()'s.
class View {
public:
    View(const uint8_t* data, uint64_t size)
        : data_(data), f_(read_footer(size >= FOOTER_BYTES ? data + size - FOOTER_BYTES : nullptr, size)) {}
    uint32_t count() const { return f_.count; }
    uint32_t get(uint32_t i) const {
        if (i >= f_.count) throw std::out_of_range("fixed_index: an index past the count");
        const size_t b = i / BLOCK, k = i % BLOCK;
        const Entry e = read_entry(data_ + f_.dir_at + ENTRY_BYTES * b);
        if (e.w > 32 || e.offset + block_bytes(values_in_block(f_.count, b), e.w) > f_.dir_at) malformed("a block past the directory");
        return e.origin + line(k, e.span) + field(data_ + e.offset, k * e.w, e.w);
    }

private:
    const uint8_t* data_;
    Footer f_;
};

}  // namespace fixed_index
