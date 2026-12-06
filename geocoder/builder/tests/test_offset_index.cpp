// offset_index.h: the block-wise Elias-Fano offset index. The shared vectors byte for byte, the
// values at random through View, round trips of random sequences, and what the decoder refuses.
#include "offset_index.h"

#include <fstream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "test_framework.h"

using namespace offset_index;

namespace {

struct Vector {
    std::string what;
    std::vector<uint32_t> values;
    std::vector<uint8_t> file;
};

// geocoder/testdata/offset_index.tsv, which the server's tests read too.
std::vector<Vector> shared_vectors() {
    std::ifstream f(std::string(GEOCODER_TESTDATA_DIR) + "/offset_index.tsv");
    std::vector<Vector> out;
    bool header = true;
    for (std::string line; std::getline(f, line);) {
        if (line.empty() || line[0] == '#') continue;
        if (header) {
            header = false;
            continue;
        }
        std::vector<std::string> field;
        std::stringstream in(line);
        for (std::string x; std::getline(in, x, '\t');) field.push_back(x);
        if (field.size() != 3) continue;
        Vector v{field[0], {}, {}};
        std::stringstream values(field[1]);
        for (std::string item; std::getline(values, item, ',');) {
            const size_t star = item.find('*');
            const uint32_t x = uint32_t(std::stoul(item.substr(0, star)));
            const size_t k = star == std::string::npos ? 1 : std::stoul(item.substr(star + 1));
            v.values.insert(v.values.end(), k, x);
        }
        for (size_t i = 0; i + 1 < field[2].size(); i += 2) v.file.push_back(uint8_t(std::stoi(field[2].substr(i, 2), nullptr, 16)));
        out.push_back(std::move(v));
    }
    return out;
}

std::vector<uint32_t> decoded(const std::vector<uint8_t>& file) {
    std::vector<uint32_t> v;
    decode(file.data(), file.size(), [&](uint32_t x) { v.push_back(x); });
    return v;
}

// The refusal decode() gives `file`, "" for none.
std::string refusal(const std::vector<uint8_t>& file) {
    try {
        decoded(file);
    } catch (const std::runtime_error& e) {
        return e.what();
    }
    return "";
}

// A non-decreasing sequence of n values: steps of up to max_step, one in dead_one_in of them 0.
std::vector<uint32_t> random_values(std::mt19937_64& rng, size_t n, uint64_t max_step, uint32_t dead_one_in) {
    std::vector<uint32_t> v;
    uint64_t x = rng() % 1000000;
    for (size_t i = 0; i < n; i++) {
        v.push_back(uint32_t(x));
        if (!dead_one_in || rng() % dead_one_in) x = std::min<uint64_t>(x + rng() % (max_step + 1), UINT32_MAX);
    }
    return v;
}

}  // namespace

TEST(offset_index_files_are_the_shared_vectors_byte_for_byte) {
    // Each vector's values encode to its file, which decodes to them, and View reads each at
    // random; the file's size is the blocks' bytes, 4 a block and the footer.
    const std::vector<Vector> vectors = shared_vectors();
    CHECK(vectors.size() >= 15);
    for (const Vector& v : vectors) {
        CHECK(encode(v.values) == v.file);
        CHECK(decoded(v.file) == v.values);
        const View view(v.file.data(), v.file.size());
        CHECK_EQ(size_t(view.count()), v.values.size());
        bool all = true;
        for (size_t i = 0; i < v.values.size(); i++) all &= view.get(uint32_t(i)) == v.values[i];
        CHECK(all);
        Footer f = read_footer(v.file.data() + v.file.size() - FOOTER_BYTES, v.file.size());
        CHECK_EQ(f.count, uint32_t(v.values.size()));
        CHECK_EQ(f.dir_at + 4 * f.blocks + FOOTER_BYTES, uint64_t(v.file.size()));
    }
}

TEST(offset_index_low_bits_follow_the_span_of_each_block) {
    // l = floor(log2(span >> 8)), 0 below 512: span >> l < 512, so a block's high bits are at
    // most 767 bits.
    CHECK_EQ(low_bits(0), 0u);
    CHECK_EQ(low_bits(511), 0u);
    CHECK_EQ(low_bits(512), 1u);
    CHECK_EQ(low_bits(1023), 1u);
    CHECK_EQ(low_bits(1024), 2u);
    CHECK_EQ(low_bits(UINT32_MAX), 23u);
    for (uint32_t span : {0u, 1u, 511u, 512u, 70000u, 1u << 31, UINT32_MAX}) CHECK((span >> low_bits(span)) < 512);
    // A block of the widest span: 23 low bits a value.
    std::vector<uint32_t> v(256, 0);
    v.back() = UINT32_MAX;
    const std::vector<uint8_t> file = encode(v);
    CHECK_EQ(int(file[4]), 23);
    CHECK(file.size() <= MAX_BLOCK_BYTES + 4 + FOOTER_BYTES);
}

TEST(offset_index_round_trips_random_sequences) {
    std::mt19937_64 rng(20261205);
    for (int round = 0; round < 300; round++) {
        const size_t n = rng() % 3000;
        const uint64_t step = uint64_t(1) << (rng() % 33);
        const std::vector<uint32_t> v = random_values(rng, n, step, uint32_t(rng() % 5));
        const std::vector<uint8_t> file = encode(v);
        CHECK(decoded(file) == v);
        const View view(file.data(), file.size());
        bool all = true;
        for (size_t i = 0; i < v.size(); i += 1 + rng() % 7) all &= view.get(uint32_t(i)) == v[i];
        CHECK(all);
    }
}

TEST(offset_index_encoder_refuses_a_decreasing_value) {
    std::vector<uint8_t> out;
    Encoder enc([&](const uint8_t* p, size_t n) { out.insert(out.end(), p, p + n); });
    enc.add(5);
    enc.add(5);
    CHECK(gctest::refusal_of<std::runtime_error>([&] { enc.add(4); }).find("a decreasing value") != std::string::npos);
}

TEST(offset_index_decoder_refuses_what_the_encoder_never_writes) {
    // Three blocks of steps of up to 300 (l = 1 or more), a short last one.
    std::mt19937_64 rng(7);
    const std::vector<uint32_t> v = random_values(rng, 600, 300, 0);
    const std::vector<uint8_t> good = encode(v);
    REQUIRE(refusal(good).empty());
    const Footer f = read_footer(good.data() + good.size() - FOOTER_BYTES, good.size());
    REQUIRE(f.blocks == 3);
    const uint32_t b1 = get32(good.data() + f.dir_at + 4);
    REQUIRE(good[4] >= 1);

    auto with = [&](auto edit) {
        std::vector<uint8_t> f2 = good;
        edit(f2);
        return refusal(f2);
    };
    // An l the rule doesn't give, one more or one less (the bits then read as other values).
    CHECK(with([&](std::vector<uint8_t>& x) { x[4]++; }).find("Malformed offset index") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x[4]--; }).find("Malformed offset index") != std::string::npos);
    // A block of 24 low bits, which no span gives.
    CHECK(with([&](std::vector<uint8_t>& x) { x[4] = 24; }).find("a block of 24 low bits") != std::string::npos);
    // The second block's base below the first block's last value: a decreasing value.
    CHECK(with([&](std::vector<uint8_t>& x) { put32(x.data() + b1, v[255] - 1); }).find("base is less than the value before it") !=
          std::string::npos);
    // Within a block: the first value's high bit moved past the second's (it reads as the
    // second value and the first as later), so a value decreases or the first is not the base.
    CHECK(!with([&](std::vector<uint8_t>& x) {
               const size_t high = HEAD_BYTES + (256 * x[4] + 7) / 8;
               x[high] ^= 0x01;  // drops value 0's one
           }).empty());
    // A truncated directory or footer, and another magic.
    CHECK(with([&](std::vector<uint8_t>& x) { x.erase(x.end() - FOOTER_BYTES - 2, x.end() - FOOTER_BYTES); }).find("Malformed offset index") !=
          std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x.pop_back(); }).find("no OIX1 in its footer") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x.resize(5); }).find("a file shorter than its footer") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x.back() = '2'; }).find("no OIX1 in its footer") != std::string::npos);
    // A count of one value more than the blocks hold, and a directory entry off by one.
    CHECK(!with([&](std::vector<uint8_t>& x) { put32(x.data() + x.size() - 8, 601); }).empty());
    CHECK(with([&](std::vector<uint8_t>& x) { put32(x.data() + f.dir_at + 4, b1 + 1); }).find("block 0 does not end where the next one starts") !=
          std::string::npos);
    // A byte between the blocks and the directory: the last block ends before it.
    CHECK(!with([&](std::vector<uint8_t>& x) { x.insert(x.begin() + long(f.dir_at), uint8_t(0)); }).empty());
    // A filling bit set past the last value's one (when the last byte has filling).
    if (!(good[f.dir_at - 1] & 0x80))
        CHECK(with([&](std::vector<uint8_t>& x) { x[f.dir_at - 1] |= 0x80; }).find("bits set past a block's last value") != std::string::npos);
    // A filling bit set past a block's low bits: one value of 3 low bits (span 2048).
    {
        const std::vector<uint8_t> one = encode({0, 2048});
        REQUIRE(one[4] == 3);
        std::vector<uint8_t> bad = one;
        bad[HEAD_BYTES] |= 0x80;
        CHECK(refusal(bad).find("bits set past a block's low bits") != std::string::npos);
    }
}
