// fixed_index.h: arc_index.bin's and admin_ring_index.bin's blocks of residuals from a line at a
// fixed width. The shared vectors byte for byte, the values at random through View, round trips of
// random sequences, and what the decoder refuses.
#include "fixed_index.h"

#include <fstream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "test_framework.h"

using namespace fixed_index;

namespace {

struct Vector {
    std::string what;
    std::vector<uint32_t> values;
    std::vector<uint8_t> file;
};

// geocoder/testdata/fixed_index.tsv, which the server's tests read too.
std::vector<Vector> shared_vectors() {
    std::ifstream f(std::string(GEOCODER_TESTDATA_DIR) + "/fixed_index.tsv");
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

TEST(fixed_index_files_are_the_shared_vectors_byte_for_byte) {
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
        const Footer f = read_footer(v.file.data() + v.file.size() - FOOTER_BYTES, v.file.size());
        CHECK_EQ(f.count, uint32_t(v.values.size()));
        CHECK_EQ(f.dir_at + ENTRY_BYTES * f.blocks + FOOTER_BYTES, uint64_t(v.file.size()));
    }
}

TEST(fixed_index_residuals_are_the_bits_of_each_blocks_distance_from_its_line) {
    CHECK_EQ(width_of(0), 0u);
    CHECK_EQ(width_of(1), 1u);
    CHECK_EQ(width_of(255), 8u);
    CHECK_EQ(width_of(256), 9u);
    CHECK_EQ(width_of(UINT32_MAX), 32u);
    // The line: 0 at the first value, the span a little short at the last.
    CHECK_EQ(line(0, UINT32_MAX), 0u);
    CHECK_EQ(line(255, 65536), 65535u);
    CHECK_EQ(line(255, UINT32_MAX), UINT32_MAX - 65536u);
    // An even block lies on its line but for the line's rounding: a bit a value.
    std::vector<uint32_t> even(256);
    for (size_t k = 0; k < 256; k++) even[k] = uint32_t(1000 + 37 * k);
    const std::vector<uint8_t> e = encode(even);
    const Footer ef = read_footer(e.data() + e.size() - FOOTER_BYTES, e.size());
    const Entry ee = read_entry(e.data() + ef.dir_at);
    CHECK_EQ(ee.w, 1u);
    CHECK_EQ(ee.span, 37u * 255);
    CHECK_EQ(ef.dir_at, uint64_t(32));
    CHECK(decoded(e) == even);
    // The widest span: 32 bits a value, its origin wrapping below the first value.
    const std::vector<uint8_t> two = encode({0, UINT32_MAX});
    CHECK_EQ(int(read_entry(two.data() + 8).w), 32);
    std::vector<uint32_t> step(256, 5);
    step.back() = UINT32_MAX;
    const std::vector<uint8_t> wide = encode(step);
    const Entry we = read_entry(wide.data() + wide.size() - FOOTER_BYTES - ENTRY_BYTES);
    CHECK_EQ(we.w, 32u);
    CHECK(we.origin > 5);
    CHECK_EQ(wide.size(), MAX_BLOCK_BYTES + ENTRY_BYTES + FOOTER_BYTES);
    CHECK(decoded(wide) == step);
    // A block of equal values: no bits, its entry alone.
    const std::vector<uint8_t> flat = encode(std::vector<uint32_t>(256, 9));
    CHECK_EQ(int(read_entry(flat.data()).w), 0);
    CHECK_EQ(flat.size(), ENTRY_BYTES + FOOTER_BYTES);
}

TEST(fixed_index_round_trips_random_sequences) {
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

TEST(fixed_index_encoder_refuses_a_decreasing_value) {
    std::vector<uint8_t> out;
    Encoder enc([&](const uint8_t* p, size_t n) { out.insert(out.end(), p, p + n); });
    enc.add(5);
    enc.add(5);
    CHECK(gctest::refusal_of<std::runtime_error>([&] { enc.add(4); }).find("a decreasing value") != std::string::npos);
}

TEST(fixed_index_decoder_refuses_what_the_encoder_never_writes) {
    // Three blocks of steps of up to 300, a short last one.
    std::mt19937_64 rng(7);
    const std::vector<uint32_t> v = random_values(rng, 600, 300, 0);
    const std::vector<uint8_t> good = encode(v);
    REQUIRE(refusal(good).empty());
    const Footer f = read_footer(good.data() + good.size() - FOOTER_BYTES, good.size());
    REQUIRE(f.blocks == 3);
    const uint64_t e0 = f.dir_at, e1 = f.dir_at + ENTRY_BYTES;
    REQUIRE(good[e0 + 12] >= 2);
    auto with = [&](auto edit) {
        std::vector<uint8_t> x = good;
        edit(x);
        return refusal(x);
    };
    // A width the data doesn't give, one more or one less (the blocks then run elsewhere).
    CHECK(with([&](std::vector<uint8_t>& x) { x[e0 + 12]++; }).find("Malformed fixed index") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x[e0 + 12]--; }).find("Malformed fixed index") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x[e0 + 12] = 33; }).find("a block of 33 bits a value") != std::string::npos);
    // A span or a residual other than the values give (a span off by one can be the span of
    // values each off by up to one, a file of other values; a span of 0 never is).
    CHECK(with([&](std::vector<uint8_t>& x) { put32(x.data() + e0 + 4, 0); }).find("Malformed fixed index") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x[0] ^= 1; }).find("Malformed fixed index") != std::string::npos);
    // The values 10, 20 from origin 9 and residuals 1, 11: theirs, but not as the encoder writes
    // them (origin 10, residuals 0, 10).
    {
        std::vector<uint8_t> other = {0xB1};
        uint8_t entry[ENTRY_BYTES];
        put_entry(entry, Entry{9, 10, 0, 4});
        other.insert(other.end(), entry, entry + ENTRY_BYTES);
        const auto footer = std::array<uint8_t, FOOTER_BYTES>{2, 0, 0, 0, 'O', 'F', 'X', '2'};
        other.insert(other.end(), footer.begin(), footer.end());
        CHECK(refusal(other).find("a block other than its values'") != std::string::npos);
        std::vector<uint8_t> canonical = encode({10, 20});
        CHECK_EQ(int(canonical[0]), 0xA0);
        CHECK(read_entry(canonical.data() + 1).origin == 10);
    }
    // The second block's first value below the first block's last.
    CHECK(with([&](std::vector<uint8_t>& x) { put32(x.data() + e1, get32(x.data() + e1) - 400); }).find("less than the value before it") !=
          std::string::npos);
    // A truncated directory or footer, and another magic.
    CHECK(with([&](std::vector<uint8_t>& x) { x.erase(x.end() - FOOTER_BYTES - 2, x.end() - FOOTER_BYTES); }).find("Malformed fixed index") !=
          std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x.pop_back(); }).find("no OFX2 in its footer") != std::string::npos);
    CHECK(with([&](std::vector<uint8_t>& x) { x.resize(5); }).find("a file shorter than its footer") != std::string::npos);
    // A count of one value more than the blocks hold, and a directory offset off by one.
    CHECK(!with([&](std::vector<uint8_t>& x) { put32(x.data() + x.size() - 8, 601); }).empty());
    CHECK(with([&](std::vector<uint8_t>& x) { put32(x.data() + e1 + 8, get32(x.data() + e1 + 8) + 1); })
              .find("is not where the blocks before it end") != std::string::npos);
    // A filling bit set past a block's last value: two values a residual of 3 bits apart.
    {
        const std::vector<uint8_t> two = encode({0, 4});
        REQUIRE(read_entry(two.data() + 1).w == 3);
        std::vector<uint8_t> bad = two;
        bad[0] |= 0x80;
        CHECK(refusal(bad).find("bits set past a block's last value") != std::string::npos);
    }
}
