// gen_fixed_index_vectors: writes geocoder/testdata/fixed_index.tsv, fixed index files the
// builder's encoder (builder/src/fixed_index.h) gives for a fixed set of sequences, which the
// builder's and the server's tests both check (the server's decoder and encoder must agree with
// them byte for byte).
//   g++ -std=c++20 -O1 -I geocoder/builder/src geocoder/testdata/gen_fixed_index_vectors.cpp -o gen
//   ./gen > geocoder/testdata/fixed_index.tsv
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "fixed_index.h"

// v,v,... with a run of k equal values as v*k.
static std::string values_text(const std::vector<uint32_t>& v) {
    std::string s;
    for (size_t i = 0; i < v.size();) {
        size_t j = i;
        while (j < v.size() && v[j] == v[i]) j++;
        if (!s.empty()) s += ',';
        s += std::to_string(v[i]);
        if (j - i > 1) s += "*" + std::to_string(j - i);
        i = j;
    }
    return s;
}

static void row(const char* what, const std::vector<uint32_t>& v) {
    const std::vector<uint8_t> file = fixed_index::encode(v);
    std::string hex;
    char b[3];
    for (uint8_t c : file) {
        snprintf(b, sizeof b, "%02x", c);
        hex += b;
    }
    printf("%s\t%s\t%s\n", what, values_text(v).c_str(), hex.c_str());
}

int main() {
    printf("# Fixed index files as the builder's encoder writes them (builder/src/fixed_index.h): what the case covers,\n");
    printf("# the values (v,v,...; v*k for k equal ones; empty for none) and the file as hex. The builder's and the\n");
    printf("# server's tests decode each file to its values, read each value at random, and encode the values back to the\n");
    printf("# file. Regenerate with geocoder/testdata/gen_fixed_index_vectors.cpp.\n");
    printf("case\tvalues\tfile\n");
    std::mt19937_64 rng(20261205);
    auto steps = [&](size_t n, uint32_t first, uint64_t max_step, uint32_t dead_one_in) {
        std::vector<uint32_t> v;
        uint64_t x = first;
        for (size_t i = 0; i < n; i++) {
            v.push_back(uint32_t(x));
            if (!dead_one_in || rng() % dead_one_in) x = std::min<uint64_t>(x + rng() % (max_step + 1), UINT32_MAX);
        }
        return v;
    };
    row("no values", {});
    row("one value", {0});
    row("one value at the top", {UINT32_MAX});
    row("all equal, a block and more", std::vector<uint32_t>(300, 7));
    row("the widest span in one block", {0, UINT32_MAX});
    row("the widest span over a full block", [] {
        std::vector<uint32_t> v(255, 0);
        v.push_back(UINT32_MAX);
        return v;
    }());
    row("at the top of the range", steps(600, UINT32_MAX - 40000, 200, 0));
    for (size_t n : {size_t(255), size_t(256), size_t(257), size_t(511), size_t(512), size_t(513)}) {
        const std::string what = "block edges, " + std::to_string(n) + " values";
        row(what.c_str(), steps(n, 0, 64, 0));
    }
    row("a short last block", steps(300, 1000, 64, 0));
    row("steps of one", steps(600, 5, 1, 0));
    row("even steps, on each block's line", [] {
        std::vector<uint32_t> v;
        for (uint32_t k = 0; k < 700; k++) v.push_back(77 + 1013 * k);
        return v;
    }());
    row("a block below the line and one above it", [] {
        std::vector<uint32_t> v;
        for (uint32_t k = 0; k < 256; k++) v.push_back(k < 200 ? k : 100000 + k);
        for (uint32_t k = 0; k < 256; k++) v.push_back(200000 + (k < 56 ? 50000 + k : 100000 + k));
        return v;
    }());
    row("arc offsets with dead slots", steps(2000, 0, 200, 4));
    row("long dead runs", [&] {
        std::vector<uint32_t> v;
        uint32_t x = 0;
        for (int run = 0; run < 12; run++) {
            for (uint64_t k = 0, n = 1 + rng() % 400; k < n; k++) v.push_back(x);
            x += uint32_t(1 + rng() % 5000);
        }
        return v;
    }());
    row("wide steps", steps(700, 12345, 1u << 22, 0));
    row("one wide jump in a block", [&] {
        std::vector<uint32_t> v = steps(256, 0, 20, 0);
        for (size_t i = 128; i < v.size(); i++) v[i] += 3000000000u;
        return v;
    }());
    return 0;
}
