// The string tiers' codec (src/string_files.h): random pools (empty strings,
// strings of the longest length, prefixes shared across bucket cuts) round
// trip through FCC4 and cut where the rule says; the encoder given its pool in
// any pieces or a whole string at a time, the patcher's SpillWriter and the
// builder's write_file write the same file, and so do buckets put whole at
// cuts, each bucket's strings at the ranks its table entry gives; a small
// pool's file is the bytes the format gives (server/src/strings.rs reads the
// same ones); and the codec refuses each pool it can't hold and each file it
// never writes.
#include "string_files.h"
#include "string_tier_spill.h"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <functional>
#include <random>
#include <string>
#include <vector>

#include "scratch_dir.h"
#include "test_framework.h"

using gctest::refusal_of;

namespace {

std::string pool_of(const std::vector<std::string>& strings) {
    std::string p;
    for (const std::string& s : strings) p.append(s).push_back('\0');
    return p;
}

std::vector<uint8_t> encode(const std::string& pool) { return string_files::encode(pool.data(), pool.size()); }

std::string decode(const std::vector<uint8_t>& f) {
    std::string out;
    string_files::decode(f.data(), f.size(), [&](const char* p, size_t n) { out.append(p, n); });
    return out;
}

std::vector<uint8_t> hex(const char* h) {
    std::vector<uint8_t> out;
    for (size_t i = 0; h[i] && h[i + 1]; i += 2) out.push_back(uint8_t(std::stoi(std::string(h + i, 2), nullptr, 16)));
    return out;
}

// The pool's buckets by the rule, from a plain walk of its strings: each
// bucket's strings.
std::vector<uint32_t> counts_by_rule(const std::vector<std::string>& strings) {
    std::vector<uint32_t> counts;
    size_t held = 0;
    uint32_t n = 0;
    for (const std::string& s : strings) {
        const uint64_t h = string_files::fnv1a(s.data(), s.size());
        if (held && (held + s.size() + 1 > 512 || (held >= 128 && (h >> 32) % 8 == 0))) {
            counts.push_back(n);
            held = 0;
            n = 0;
        }
        held += s.size() + 1;
        n++;
    }
    if (n) counts.push_back(n);
    return counts;
}

std::vector<uint32_t> counts_of(const std::vector<uint8_t>& f) {
    const string_files::Footer ft = string_files::read_footer(f.data(), f.size());
    std::vector<uint32_t> counts;
    for (uint32_t b = 0; b < ft.buckets; b++) counts.push_back(string_files::rd16(&f[ft.body + 4 * size_t(b)]));
    return counts;
}

// A random pool: names with shared prefixes in runs (sorted or not), empty
// strings, and now and then a string of up to the longest length.
std::vector<std::string> random_strings(std::mt19937& rng, size_t n) {
    std::vector<std::string> out;
    std::string stem = "Rue";
    for (size_t i = 0; i < n; i++) {
        const uint32_t r = rng() % 100;
        if (r < 5) {
            out.emplace_back();
        } else if (r < 7) {
            const size_t len = r == 5 ? string_files::MAX_STRING - rng() % 3 : 400 + rng() % 700;
            out.emplace_back(len, char('a' + rng() % 26));
        } else {
            if (rng() % 8 == 0) stem = std::string(1, char('A' + rng() % 26)) + std::to_string(rng() % 1000);
            std::string s = stem + " " + std::to_string(rng() % (r < 50 ? 10 : 100000));
            if (rng() % 16 == 0) s += "\xC3\xA9";  // UTF-8 bytes past ASCII
            out.push_back(s);
        }
    }
    return out;
}

}  // namespace

TEST(string_files_round_trip_random_pools_and_cut_by_the_rule) {
    std::mt19937 rng(20261110);
    for (int round = 0; round < 60; round++) {
        const size_t n = round == 0 ? 0 : round < 4 ? size_t(round) : 1 + rng() % 4000;
        std::vector<std::string> strings = random_strings(rng, n);
        if (round % 3 == 1) std::sort(strings.begin(), strings.end());
        const std::string pool = pool_of(strings);
        const std::vector<uint8_t> f = encode(pool);
        REQUIRE(decode(f) == pool);
        CHECK(counts_of(f) == counts_by_rule(strings));
        const string_files::Footer ft = string_files::read_footer(f.data(), f.size());
        CHECK_EQ(ft.strings, uint32_t(strings.size()));
        CHECK_EQ(ft.raw_size, uint32_t(pool.size()));
        CHECK_EQ(f.size(), size_t(ft.body + 4 * size_t(ft.buckets) + string_files::FOOTER_BYTES));
    }
}

TEST(string_files_shared_prefixes_across_a_cut_start_the_bucket_whole) {
    // 400 names of one stem, sorted: each bucket's first string is written
    // whole though it shares the stem with the string before the cut.
    std::vector<std::string> strings;
    for (int i = 0; i < 400; i++) strings.push_back("Avenue des Champs " + std::to_string(1000 + i));
    const std::string pool = pool_of(strings);
    const std::vector<uint8_t> f = encode(pool);
    const string_files::Footer ft = string_files::read_footer(f.data(), f.size());
    REQUIRE(ft.buckets > 3);
    size_t coded = 0;
    size_t k = 0;
    for (uint32_t b = 0; b < ft.buckets; b++) {
        const uint32_t count = string_files::rd16(&f[ft.body + 4 * size_t(b)]);
        const uint32_t size = string_files::rd16(&f[ft.body + 4 * size_t(b) + 2]);
        const std::string& head = strings[k];
        // Its header: no lcp, and the 22 bytes as 15 + 7.
        CHECK_EQ(uint32_t(f[coded]), 0x0Fu);
        CHECK_EQ(uint32_t(f[coded + 1]), uint32_t(head.size() - 15));
        CHECK(std::string(reinterpret_cast<const char*>(&f[coded + 2]), head.size()) == head);
        k += count;
        coded += size;
    }
    CHECK_EQ(k, strings.size());
    CHECK(decode(f) == pool);
}

TEST(string_files_encoder_writers_and_pieces_write_one_file) {
    std::mt19937 rng(7);
    const std::string pool = pool_of(random_strings(rng, 3000));
    const std::vector<uint8_t> want = encode(pool);
    // Any pieces, a NUL or a string split between two of them included.
    for (int round = 0; round < 8; round++) {
        std::vector<uint8_t> body, table;
        string_files::Encoder e([&](const uint8_t* c, size_t n, uint32_t count) {
            body.insert(body.end(), c, c + n);
            uint8_t t[4];
            string_files::put_entry(t, n, count);
            table.insert(table.end(), t, t + 4);
        });
        for (size_t at = 0; at < pool.size();) {
            const size_t n = std::min(pool.size() - at, size_t(round == 0 ? 1 : 1 + rng() % (round * 300)));
            e.write(pool.data() + at, n);
            at += n;
        }
        e.finish();
        uint8_t ft[16];
        string_files::put_footer(ft, e.buckets(), e.strings(), e.raw_size());
        body.insert(body.end(), table.begin(), table.end());
        body.insert(body.end(), ft, ft + 16);
        CHECK(body == want);
    }
    ScratchDir dir("string-files");
    string_files::write_file(dir.path() + "/built.bin", pool.data(), pool.size());
    FILE* out = fopen((dir.path() + "/patched.bin").c_str(), "wb");
    REQUIRE(out);
    {
        string_files::SpillWriter w(out, dir.path() + "/patched.table");
        for (size_t at = 0; at < pool.size(); at += 1000) w.write(pool.data() + at, std::min<size_t>(1000, pool.size() - at));
        w.finish();
    }
    REQUIRE(fclose(out) == 0);
    // The patcher's way: one whole string at a time.
    out = fopen((dir.path() + "/put.bin").c_str(), "wb");
    REQUIRE(out);
    {
        string_files::SpillWriter w(out, dir.path() + "/put.table");
        for (size_t at = 0; at < pool.size();) {
            const size_t len = strlen(pool.data() + at);
            w.put(pool.data() + at, len);
            at += len + 1;
        }
        w.finish();
    }
    REQUIRE(fclose(out) == 0);
    auto read = [&](const std::string& name) {
        std::vector<uint8_t> v;
        FILE* f = fopen((dir.path() + "/" + name).c_str(), "rb");
        for (int c; f && (c = fgetc(f)) != EOF;) v.push_back(uint8_t(c));
        if (f) fclose(f);
        return v;
    };
    CHECK(read("built.bin") == want);
    CHECK(read("patched.bin") == want);
    CHECK(read("put.bin") == want);
    CHECK(!std::filesystem::exists(dir.path() + "/patched.table"));  // the spill is gone
    CHECK(!std::filesystem::exists(dir.path() + "/put.table"));
    // The empty pool is the footer alone.
    CHECK(encode("") == hex("000000000000000000000000" "46434334"));
    CHECK(decode(hex("000000000000000000000000" "46434334")).empty());
}

TEST(string_files_buckets_put_whole_at_cuts_write_one_file) {
    // Every bucket of a random pool's file, peeked and skipped undecoded and
    // put whole at a cut, writes the file again: each starts at a cut
    // (cut_before), its first string read from its varints and its strings
    // at the ranks its entry gives. Mixed with a decoded bucket put string by
    // string, the same. A string the rule doesn't cut before is no cut, and a
    // bucket put into another, a bucket skipped out of turn, a bucket's
    // string past its size, a bucket whose headers hold other than its count
    // and one of two strings past MAX_SPAN are refused.
    std::mt19937 rng(20261112);
    for (int round = 0; round < 40; round++) {
        std::vector<std::string> strings = random_strings(rng, 1 + rng() % 3000);
        if (round % 2) std::sort(strings.begin(), strings.end());
        const std::vector<uint8_t> f = encode(pool_of(strings));
        string_files::Decoder d(f.data(), f.size());
        string_files::BufferWriter w;
        string_files::Decoder::Entry e;
        size_t at = 0, wrong = 0;
        while (d.peek(e)) {
            const char* first;
            size_t first_len;
            d.first_of(e, first, first_len);
            wrong += std::string(first, first_len) != strings[at];
            wrong += !w.encoder().cut_before(first, first_len);
            const uint32_t n = e.count;
            wrong += e.rank_at != at;
            if (e.b % 3 == 1) {
                const uint32_t span = d.span_of(e);
                d.next();
                uint32_t k = 0;
                for (size_t o = 0; o < d.size(); o += strlen(d.data() + o) + 1, k++) w.encoder().put(d.data() + o, strlen(d.data() + o));
                wrong += k != n;
                wrong += span != d.size();
            } else {
                const uint32_t span = d.skip(e);
                w.encoder().put_bucket(e.coded, e.size, e.count, span);
            }
            wrong += d.rank_start() != at;
            at += n;
        }
        CHECK(!d.next());
        CHECK_EQ(at, strings.size());
        CHECK_EQ(wrong, size_t(0));
        CHECK(w.finish() == f);
    }
    const std::vector<std::string> strings = {"Rue 1", "Rue 2", "Rue 3"};
    const std::vector<uint8_t> f = encode(pool_of(strings));
    string_files::BufferWriter w;
    w.encoder().put("Rue 1", 5);
    CHECK(!w.encoder().cut_before("Rue 2", 5));
    string_files::Decoder d(f.data(), f.size());
    string_files::Decoder::Entry e;
    REQUIRE(d.peek(e));
    CHECK_EQ(refusal_of([&] { w.encoder().put_bucket(e.coded, e.size, e.count, d.span_of(e)); }),
             std::string("A string tier can't hold a bucket put into the middle of another"));
    string_files::Decoder::Entry later = e;
    later.b = 1;
    CHECK_EQ(refusal_of([&] { d.skip(later); }), std::string("Malformed string tier: a bucket skipped out of turn"));
    std::vector<uint8_t> past = f;
    past[0] = 0x0E;  // the first string's length past the bucket
    string_files::Decoder pd(past.data(), past.size());
    REQUIRE(pd.peek(e));
    const char* s;
    size_t len;
    CHECK_EQ(refusal_of([&] { pd.first_of(e, s, len); }), std::string("Malformed string tier: bucket 0 runs past its size"));
    CHECK_EQ(refusal_of([&] { pd.span_of(e); }), std::string("Malformed string tier: bucket 0 runs past its size"));
    // Two strings in a bucket whose entry gives one, and two strings spanning
    // 523 bytes (a cut goes before the second).
    {
        std::vector<uint8_t> two = hex("01610162" "01000400" "01000000" "01000000" "04000000" "46434334");
        string_files::Decoder td(two.data(), two.size());
        REQUIRE(td.peek(e));
        CHECK_EQ(refusal_of([&] { td.skip(e); }), std::string("Malformed string tier: bucket 0 holds other than its count of strings"));
        std::vector<uint8_t> big = hex("01610ff903");
        big.insert(big.end(), 520, 'x');
        const std::vector<uint8_t> tail = hex("02000d02" "01000000" "02000000" "0b020000" "46434334");
        big.insert(big.end(), tail.begin(), tail.end());
        string_files::Decoder bd(big.data(), big.size());
        REQUIRE(bd.peek(e));
        CHECK_EQ(refusal_of([&] { bd.skip(e); }), std::string("Malformed string tier: bucket 0 holds more than its strings can"));
    }
}

TEST(string_files_small_pool_is_the_bytes_the_format_gives) {
    // An empty string and 16 names fill bucket 0 past 128 bytes; "name 16"
    // hashes to a cut (fnv1a64 >> 32 is 0 mod 8) and starts bucket 1 whole.
    // Berlin and Paris (7 and 4) cut nothing; 520 x's would take bucket 1 past
    // 512 bytes and sit alone; "b" follows it in a bucket of its own.
    std::vector<std::string> strings{""};
    for (int i = 0; i < 32; i++) strings.push_back("name " + std::string(i < 10 ? "0" : "") + std::to_string(i));
    for (const char* s : {"Berlin", "Paris"}) strings.push_back(s);
    strings.push_back(std::string(520, 'x'));
    strings.push_back("b");
    std::vector<uint8_t> want = hex(
        "00076e616d6520303061316132613361346135613661376138613952313061316132613361346135"
        "076e616d652031366137613861395232306131613261336134613561366137613861395233306131"
        "064265726c696e055061726973"
        "0ff903");
    want.insert(want.end(), 520, 'x');
    // The table: 17, 18, 1 and 1 strings; the footer: 4 buckets, 37 strings,
    // 793 bytes.
    const std::vector<uint8_t> tail = hex("0162" "110028001200350001000b0201000200" "04000000" "25000000" "19030000" "46434334");
    want.insert(want.end(), tail.begin(), tail.end());
    CHECK(encode(pool_of(strings)) == want);
    CHECK(decode(want) == pool_of(strings));
}

TEST(string_files_headers_take_a_nibble_or_an_escape) {
    // A value below 15 is its nibble; 15 and past are the nibble 15 and an
    // escape varint of the rest, lcp's before slen's.
    auto header = [](size_t lcp, size_t slen) {
        uint8_t b[8];
        return std::vector<uint8_t>(b, b + string_files::put_header(b, lcp, slen));
    };
    CHECK(header(0, 0) == std::vector<uint8_t>{0x00});
    CHECK(header(14, 14) == std::vector<uint8_t>{0xEE});
    CHECK(header(14, 15) == (std::vector<uint8_t>{0xEF, 0x00}));
    CHECK(header(15, 14) == (std::vector<uint8_t>{0xFE, 0x00}));
    CHECK(header(16, 16) == (std::vector<uint8_t>{0xFF, 0x01, 0x01}));
    CHECK(header(300, 0) == (std::vector<uint8_t>{0xF0, 0x9D, 0x02}));
    CHECK(header(0, 300) == (std::vector<uint8_t>{0x0F, 0x9D, 0x02}));
    const size_t values[] = {0, 1, 14, 15, 16, 142, 143, 300, 16397, 16398, string_files::MAX_STRING};
    size_t wrong = 0;
    for (size_t lcp : values) {
        for (size_t slen : values) {
            const std::vector<uint8_t> h = header(lcp, slen);
            size_t at = 0;
            uint32_t l = 0, s = 0;
            wrong += !string_files::get_header(h.data(), h.size(), at, l, s) || at != h.size() || l != lcp || s != slen;
            // Cut short anywhere, it doesn't read.
            for (size_t n = 0; n < h.size(); n++) {
                at = 0;
                wrong += string_files::get_header(h.data(), n, at, l, s);
            }
        }
    }
    CHECK_EQ(wrong, size_t(0));
    // An escape in more bytes than it needs doesn't read: 15 + 0 as 0x80 0x00,
    // 15 + 1 as 0x81 0x00.
    for (const std::vector<uint8_t>& h : {std::vector<uint8_t>{0xF0, 0x80, 0x00}, std::vector<uint8_t>{0x0F, 0x81, 0x00},
                                          std::vector<uint8_t>{0xFF, 0x00, 0x80, 0x00}}) {
        size_t at = 0;
        uint32_t l = 0, s = 0;
        CHECK(!string_files::get_header(h.data(), h.size(), at, l, s));
    }
    // A bucket whose strings share 14, 15 and 16 bytes and add as many, and a
    // first string of 32: the headers the format gives, under 128 bytes so no
    // cut falls among them.
    const std::string p14(14, 'p');
    const std::vector<std::string> strings = {std::string(16, 'p') + std::string(16, 'a'), p14 + std::string(14, 'b'),
                                              p14 + "b" + std::string(15, 'c'), p14 + "bc" + std::string(16, 'd')};
    std::vector<uint8_t> want = {0x0F, 0x11};
    want.insert(want.end(), strings[0].begin(), strings[0].end());
    want.push_back(0xEE);
    want.insert(want.end(), 14, 'b');
    want.insert(want.end(), {0xFF, 0x00, 0x00});
    want.insert(want.end(), 15, 'c');
    want.insert(want.end(), {0xFF, 0x01, 0x01});
    want.insert(want.end(), 16, 'd');
    const std::vector<uint8_t> f = encode(pool_of(strings));
    REQUIRE(string_files::read_footer(f.data(), f.size()).buckets == 1u);
    CHECK(std::vector<uint8_t>(f.begin(), f.begin() + want.size()) == want);
    CHECK_EQ(f.size(), want.size() + 4 + string_files::FOOTER_BYTES);
    CHECK(decode(f) == pool_of(strings));
}

TEST(string_files_encoder_refuses_pools_it_cant_hold) {
    const std::string longest(string_files::MAX_STRING, 'q');
    CHECK(decode(encode(pool_of({"a", longest, "b"}))) == pool_of({"a", longest, "b"}));
    const std::string too_long = "A string tier can't hold a string of 65532 bytes or more (at most 65531)";
    CHECK_EQ(refusal_of([&] { encode(pool_of({"a", longest + "q"})); }), too_long);
    // In pieces, the string's bytes so far already too many.
    CHECK_EQ(refusal_of([&] {
                 string_files::Encoder e([](const uint8_t*, size_t, uint32_t) {});
                 e.write(longest.data(), longest.size());
                 e.write("q", 1);
             }),
             too_long);
    // A whole string put while a piece written leaves a string open.
    CHECK_EQ(refusal_of([&] {
                 string_files::Encoder e([](const uint8_t*, size_t, uint32_t) {});
                 e.write("ab", 2);
                 e.put("c", 1);
             }),
             "A string tier can't hold a string put into the middle of another");
    CHECK_EQ(refusal_of([&] { encode(std::string("a\0b", 3)); }),
             std::string("A string tier can't hold a pool whose last string has no NUL"));
}

namespace {

// The bytes, NULs included, of the strings whose headers the coded bytes
// hold, as far as they read.
uint64_t span_of(const std::vector<uint8_t>& coded) {
    uint64_t span = 0;
    size_t at = 0;
    uint32_t lcp = 0, sl = 0;
    while (at < coded.size() && string_files::get_header(coded.data(), coded.size(), at, lcp, sl)) {
        at += std::min<size_t>(sl, coded.size() - at);
        span += uint64_t(lcp) + sl + 1;
    }
    return span;
}

// A file of the buckets (coded bytes, count) given, the footer's counts
// computed from them unless given (its bytes at least its strings).
std::vector<uint8_t> file_of(const std::vector<std::pair<std::vector<uint8_t>, uint32_t>>& buckets, int64_t raw = -1,
                             int64_t nb = -1, int64_t strings = -1) {
    std::vector<uint8_t> f, table;
    uint64_t sum = 0, n = 0;
    for (const auto& [coded, count] : buckets) {
        f.insert(f.end(), coded.begin(), coded.end());
        uint8_t t[4];
        string_files::put_entry(t, coded.size(), count);
        table.insert(table.end(), t, t + 4);
        sum += span_of(coded);
        n += count;
    }
    f.insert(f.end(), table.begin(), table.end());
    uint8_t ft[16];
    string_files::put_footer(ft, uint32_t(nb >= 0 ? nb : int64_t(buckets.size())), uint32_t(strings >= 0 ? strings : int64_t(n)),
                             uint32_t(raw >= 0 ? raw : int64_t(std::max(sum, n))));
    f.insert(f.end(), ft, ft + 16);
    return f;
}

std::vector<uint8_t> bytes(const std::string& s) { return {s.begin(), s.end()}; }

std::string refusal(const std::vector<uint8_t>& f) {
    return refusal_of([&] { decode(f); });
}

}  // namespace

TEST(string_files_decoder_refuses_every_file_it_never_writes) {
    const std::string M = "Malformed string tier: ";
    // The canonical bytes decode: "ab", "abc" (lcp 2).
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x02" "ab\x21" "c", 5)), 2}})), std::string());
    CHECK_EQ(refusal({}), M + "a file of 0 bytes, shorter than its footer");
    std::vector<uint8_t> magic = encode(pool_of({"a"}));
    magic.back() = '3';  // FCC3, the format before
    CHECK_EQ(refusal(magic), M + "no FCC4 footer");
    CHECK_EQ(refusal(file_of({}, 0, 5)), M + "a table of 5 buckets past the file's start");
    // Footers whose counts no buckets hold: bytes and no strings, fewer bytes
    // than strings, strings and no buckets, buckets and no strings, fewer
    // strings than buckets, and fewer body bytes than strings.
    CHECK_EQ(refusal(file_of({}, 3, 0)), M + "0 buckets of 0 strings and 3 bytes in a body of 0");
    const std::vector<uint8_t> a = bytes(std::string("\x01" "a", 2)), b = bytes(std::string("\x01" "b", 2));
    CHECK_EQ(refusal(file_of({{a, 1}}, 0)), M + "1 buckets of 1 strings and 0 bytes in a body of 2");
    CHECK_EQ(refusal(file_of({}, 0, 0, 1)), M + "0 buckets of 1 strings and 0 bytes in a body of 0");
    CHECK_EQ(refusal(file_of({{a, 1}}, -1, -1, 0)), M + "1 buckets of 0 strings and 2 bytes in a body of 2");
    CHECK_EQ(refusal(file_of({{a, 1}, {b, 1}}, -1, -1, 1)), M + "2 buckets of 1 strings and 4 bytes in a body of 4");
    CHECK_EQ(refusal(file_of({{a, 1}}, 5, -1, 3)), M + "1 buckets of 3 strings and 5 bytes in a body of 2");
    // A bucket of no strings or no bytes.
    CHECK_EQ(refusal(file_of({{a, 0}}, 2, -1, 1)), M + "bucket 0 is empty");
    CHECK_EQ(refusal(file_of({{{}, 1}, {a, 1}})), M + "bucket 0 is empty");
    // A size past the body: the table entry says 3 coded bytes of 2.
    {
        std::vector<uint8_t> f = file_of({{a, 1}});
        f[2 + 2] = 3;
        CHECK_EQ(refusal(f), M + "bucket 0 runs past the body");
    }
    // A count past the footer's strings.
    CHECK_EQ(refusal(file_of({{a, 2}}, 2, -1, 1)), M + "bucket 0 runs past the pool's strings");
    CHECK_EQ(refusal(file_of({{a, 1}}, 1)), M + "bucket 0 runs past the pool's bytes");
    // An escape in more bytes than it needs: 15 + 0 as 0x80 0x00.
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x0F\x80\x00", 3) + std::string(15, 'a')), 1}})),
             M + "bucket 0 has a bad varint");
    // A header cut short by the bucket's end: its escape missing.
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x01" "a\xF0", 3)), 2}})), M + "bucket 0 has a bad varint");
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x01" "a\x20", 3)), 2}})), M + "bucket 0 shares more than the string before");
    // A bucket's first string sharing with none before it.
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x11" "a", 2)), 1}})), M + "bucket 0 shares more than the string before");
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x03" "a", 2)), 1}})), M + "bucket 0 runs past its size");
    // Headers of more strings than the bucket's count, and of fewer.
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x01" "a\x01" "b", 4)), 1}})), M + "bucket 0 holds more strings than its count");
    CHECK_EQ(refusal(file_of({{a, 2}})), M + "bucket 0 holds fewer strings than its count");
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x02" "a\0", 3)), 1}})), M + "bucket 0 holds a NUL in a string");
    // "ab" then "ac" coded as lcp 0: it shares the "a".
    CHECK_EQ(refusal(file_of({{bytes(std::string("\x02" "ab\x02" "ac", 6)), 2}})),
             M + "bucket 0 shares less than the string before");
    // Two buckets where the rule cuts nowhere, and one where it cuts past 512.
    CHECK_EQ(refusal(file_of({{a, 1}, {b, 1}})), M + "bucket 1 starts where no cut is");
    {
        std::vector<uint8_t> big = bytes(std::string("\x01" "a\x0F\xF9\x03", 5));
        big.insert(big.end(), 520, 'x');
        CHECK_EQ(refusal(file_of({{big, 2}})), M + "bucket 0 goes past a cut");
    }
    // The buckets' strings and bytes short of the footer's, and a body byte no
    // bucket takes.
    {
        std::vector<uint8_t> f = file_of({{a, 1}});
        string_files::wr32(&f[f.size() - 12], 2);
        CHECK_EQ(refusal(f), M + "buckets of 1 strings where the footer gives 2");
        f = file_of({{a, 1}});
        string_files::wr32(&f[f.size() - 8], 3);
        CHECK_EQ(refusal(f), M + "buckets of 2 bytes where the footer gives 3");
        std::vector<uint8_t> extra = file_of({{a, 1}});
        extra.insert(extra.begin() + 2, 0);
        CHECK_EQ(refusal(extra), M + "a body of 3 bytes whose buckets take 2");
    }
    // The patcher names the file.
    CHECK_EQ(refusal_of([] { string_files::Decoder d(nullptr, 0, "old strings_core.bin"); }),
             std::string("Malformed old strings_core.bin: a file of 0 bytes, shorter than its footer"));
}
