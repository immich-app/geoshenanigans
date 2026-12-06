// The offset index: a non-decreasing sequence of u32 values (a file's slot offsets, as
// arc_index.bin will hold them) in block-wise Elias-Fano form, readable at any index with one
// directory read and a walk of one block. The builder writes it, the patcher rebuilds it through
// Encoder, the server reads it in place (server/src/offset_index.rs) and the transport decoder
// writes it as it packs. Integers are little-endian, bits LSB first.
//
//   the blocks, back to back, each from a byte: the values in blocks of BLOCK (256), the last
//     one shorter. A block of m values v_0 <= ... <= v_{m-1}:
//       base (u32): v_0;
//       l (u8): the low bits of a value, fixed by the data: with span = v_{m-1} - v_0, 0 when
//         span >> 8 is 0, else floor(log2(span >> 8)) (so span >> l < 512);
//       the low bits: each value's (v_i - base) mod 2^l in l bits, the last byte filled with
//         zero bits (ceil(m l / 8) bytes);
//       the high bits: a 1 at bit ((v_i - base) >> l) + i for each value, every other bit 0, the
//         last byte filled with zero bits: ceil(((span >> l) + m) / 8) bytes, at most 96, and
//         the last of them holds the last 1.
//   the directory: per block, the offset of its first byte (u32).
//   the footer, FOOTER_BYTES: the count of values (u32) and "OIX1".
// No values: the footer alone. A file's blocks end before 4 GiB.
//
// The encoding has no choices, so a sequence has one encoding, and the decoders refuse any
// other: an l the rule doesn't give, a first value that is not the base, a decreasing value,
// bits set in the filling, a block that doesn't end where the directory's next one starts, a
// directory that doesn't end at the footer, a count its blocks don't hold.
#pragma once

#include <array>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

namespace offset_index {

inline constexpr size_t BLOCK = 256, FOOTER_BYTES = 8, HEAD_BYTES = 5;
// A block's high bits: (span >> l) < 512 plus a bit a value.
inline constexpr size_t MAX_HIGH_BYTES = (511 + BLOCK + 7) / 8;
// A block's bytes at most: its head, 23 low bits a value (span >> 8 < 2^24), its high bits.
inline constexpr size_t MAX_BLOCK_BYTES = HEAD_BYTES + 23 * BLOCK / 8 + MAX_HIGH_BYTES;
inline constexpr char MAGIC[4] = {'O', 'I', 'X', '1'};

[[noreturn]] inline void malformed(const std::string& what) { throw std::runtime_error("Malformed offset index: " + what); }

inline uint32_t get32(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return v;
}
inline void put32(uint8_t* p, uint32_t v) { std::memcpy(p, &v, 4); }

// The low bits of a block whose values span `span` (its last less its first).
inline uint32_t low_bits(uint32_t span) {
    const uint32_t s = span >> 8;
    return s ? 31 - uint32_t(__builtin_clz(s)) : 0;
}
inline size_t blocks_of(uint64_t count) { return size_t((count + BLOCK - 1) / BLOCK); }
inline size_t values_in_block(uint64_t count, size_t block) {
    const uint64_t first = uint64_t(block) * BLOCK;
    return size_t(std::min<uint64_t>(BLOCK, count - first));
}

// The block of the m values v (non-decreasing, 1 <= m <= BLOCK) into out (replaced).
inline void encode_block(const uint32_t* v, size_t m, std::vector<uint8_t>& out) {
    const uint32_t base = v[0], span = v[m - 1] - base, l = low_bits(span);
    const size_t low_bytes = (m * l + 7) / 8, high_bits = size_t(span >> l) + m;
    out.assign(HEAD_BYTES + low_bytes + (high_bits + 7) / 8, 0);
    put32(out.data(), base);
    out[4] = uint8_t(l);
    uint8_t* low = out.data() + HEAD_BYTES;
    uint8_t* high = low + low_bytes;
    for (size_t i = 0; i < m; i++) {
        const uint32_t d = v[i] - base;
        if (l) {
            const uint64_t bits = d & ((uint64_t(1) << l) - 1);
            for (uint32_t b = 0; b < l; b++)
                if (bits >> b & 1) low[(i * l + b) >> 3] |= uint8_t(1u << ((i * l + b) & 7));
        }
        const size_t at = size_t(d >> l) + i;
        high[at >> 3] |= uint8_t(1u << (at & 7));
    }
}

// The block at p (at most `avail` bytes) of m values decoded into v, after the value `prev`
// (the last of the block before it; 0 for the first block): its length in bytes. Refuses one
// the encoder would not write.
inline size_t decode_block(const uint8_t* p, size_t avail, size_t m, uint32_t prev, uint32_t* v) {
    if (avail < HEAD_BYTES) malformed("a block shorter than its head");
    const uint32_t base = get32(p), l = p[4];
    if (base < prev) malformed("a block whose base is less than the value before it");
    if (l > 23) malformed("a block of " + std::to_string(l) + " low bits");
    const size_t low_bytes = (m * l + 7) / 8;
    if (avail - HEAD_BYTES < low_bytes) malformed("a block shorter than its low bits");
    const uint8_t* low = p + HEAD_BYTES;
    const uint8_t* high = low + low_bytes;
    if (l && (m * l) % 8 && low[low_bytes - 1] >> ((m * l) % 8)) malformed("bits set past a block's low bits");
    const size_t high_avail = std::min(avail - HEAD_BYTES - low_bytes, MAX_HIGH_BYTES);
    size_t i = 0, bit = 0;
    for (; i < m; bit++) {
        if ((bit >> 3) >= high_avail) malformed("a block whose high bits hold fewer ones than its values");
        if (!(high[bit >> 3] >> (bit & 7) & 1)) continue;
        uint64_t lo = 0;
        for (uint32_t b = 0; b < l; b++) lo |= uint64_t(low[(i * l + b) >> 3] >> ((i * l + b) & 7) & 1) << b;
        const uint64_t value = uint64_t(base) + ((uint64_t(bit - i) << l) | lo);
        if (value > UINT32_MAX) malformed("a value past 32 bits");
        if (i == 0 && value != base) malformed("a block whose first value is not its base");
        if (i && value < v[i - 1]) malformed("a decreasing value");
        v[i++] = uint32_t(value);
    }
    const size_t high_bytes = (bit + 7) / 8;
    if (high[high_bytes - 1] >> (((bit - 1) & 7) + 1)) malformed("bits set past a block's last value");
    if (l != low_bits(v[m - 1] - base)) malformed("a block of " + std::to_string(l) + " low bits, which its values don't give");
    return HEAD_BYTES + low_bytes + high_bytes;
}

// A file's footer, from its last FOOTER_BYTES bytes (`tail`; null for a file shorter than
// that) and its size.
struct Footer {
    uint32_t count = 0;
    size_t blocks = 0;
    uint64_t dir_at = 0;  // where the directory starts: the blocks' bytes
};
inline Footer read_footer(const uint8_t* tail, uint64_t size) {
    if (size < FOOTER_BYTES || !tail) malformed("a file shorter than its footer");
    if (std::memcmp(tail + 4, MAGIC, 4) != 0) malformed("no OIX1 in its footer");
    Footer f;
    f.count = get32(tail);
    f.blocks = blocks_of(f.count);
    const uint64_t dir = 4 * uint64_t(f.blocks);
    if (size - FOOTER_BYTES < dir) malformed("a directory past the start of the file");
    f.dir_at = size - FOOTER_BYTES - dir;
    if (f.blocks && f.dir_at < uint64_t(f.blocks) * (HEAD_BYTES + 1)) malformed("blocks shorter than their heads");
    if (f.dir_at > uint64_t(f.blocks) * MAX_BLOCK_BYTES) malformed("blocks longer than their values can take");
    return f;
}

// Writes a sequence's blocks through sink as they fill: one block buffered. The directory's
// entries wait in directory() until the caller takes them (clear_directory), and go after the
// blocks, then footer().
template <class Sink>
class Encoder {
public:
    explicit Encoder(Sink sink) : sink_(std::move(sink)) {}
    Encoder(const Encoder&) = delete;
    Encoder& operator=(const Encoder&) = delete;

    void add(uint32_t v) {
        if (finished_) throw std::logic_error("offset_index::Encoder: add after finish");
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
    uint64_t block_bytes() const { return offset_; }
    // The directory entries of the blocks written since the last clear_directory.
    const std::vector<uint32_t>& directory() const { return dir_; }
    void clear_directory() { dir_.clear(); }

private:
    void flush() {
        if (!m_) return;
        if (offset_ > UINT32_MAX) malformed("blocks past 4 GiB");
        encode_block(block_.data(), m_, bytes_);
        dir_.push_back(uint32_t(offset_));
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
    std::vector<uint32_t> dir_;
};

// A whole file of `values` (the builder's, and the tests').
inline std::vector<uint8_t> encode(const std::vector<uint32_t>& values) {
    std::vector<uint8_t> out;
    Encoder enc([&](const uint8_t* p, size_t n) { out.insert(out.end(), p, p + n); });
    for (const uint32_t v : values) enc.add(v);
    enc.finish();
    for (const uint32_t d : enc.directory()) {
        uint8_t b[4];
        put32(b, d);
        out.insert(out.end(), b, b + 4);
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
        const uint64_t start = get32(data + f.dir_at + 4 * b);
        const uint64_t stop = b + 1 < f.blocks ? get32(data + f.dir_at + 4 * (b + 1)) : f.dir_at;
        if (start != at) malformed("block " + std::to_string(b) + " is not where the blocks before it end");
        if (stop < start || stop > f.dir_at) malformed("block " + std::to_string(b) + " ends past the blocks or before it starts");
        const size_t m = values_in_block(f.count, b);
        const size_t n = decode_block(data + start, size_t(stop - start), m, prev, v.data());
        if (n != stop - start) malformed("block " + std::to_string(b) + " does not end where the next one starts");
        for (size_t i = 0; i < m; i++) emit(v[i]);
        prev = v[m - 1];
        at = stop;
    }
    if (at != f.dir_at) malformed("bytes between the blocks and the directory");
}

// Random access over a file the caller holds (mapped): get(i) reads the directory entry of
// i's block, its head and low bits and walks its high bits. Bounds-checked, never past `size`;
// the full checks are decode()'s.
class View {
public:
    View(const uint8_t* data, uint64_t size)
        : data_(data), size_(size), f_(read_footer(size >= FOOTER_BYTES ? data + size - FOOTER_BYTES : nullptr, size)) {}
    uint32_t count() const { return f_.count; }
    uint32_t get(uint32_t i) const {
        if (i >= f_.count) throw std::out_of_range("offset_index: an index past the count");
        const size_t b = i / BLOCK, k = i % BLOCK;
        const uint64_t start = get32(data_ + f_.dir_at + 4 * b);
        if (start + HEAD_BYTES > f_.dir_at) malformed("a block past the directory");
        const uint8_t* p = data_ + start;
        const uint32_t base = get32(p), l = p[4];
        const size_t m = values_in_block(f_.count, b), low_bytes = (m * l + 7) / 8;
        if (l > 23 || start + HEAD_BYTES + low_bytes > f_.dir_at) malformed("a block past the directory");
        const uint8_t* low = p + HEAD_BYTES;
        uint64_t lo = 0;
        for (uint32_t x = 0; x < l; x++) lo |= uint64_t(low[(k * l + x) >> 3] >> ((k * l + x) & 7) & 1) << x;
        const uint8_t* high = low + low_bytes;
        const size_t avail = size_t(std::min<uint64_t>(f_.dir_at - (start + HEAD_BYTES + low_bytes), MAX_HIGH_BYTES));
        size_t seen = 0;
        for (size_t bit = 0; bit < 8 * avail; bit++)
            if (high[bit >> 3] >> (bit & 7) & 1) {
                if (seen++ == k) return uint32_t(uint64_t(base) + ((uint64_t(bit - k) << l) | lo));
            }
        malformed("a block whose high bits hold fewer ones than its values");
    }

private:
    const uint8_t* data_;
    uint64_t size_;
    Footer f_;
};

}  // namespace offset_index
