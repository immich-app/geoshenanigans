// Unit tests for the patcher's side of its codecs (tools/gcs_patch.h,
// gcs_async.h): a codec thread drains what it was handed, and a run that fails
// with an encoded output still open ends with main's status, without waiting
// on the open file or flushing into destroyed encoders.
#include "gcs_patch.h"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <future>
#include <iostream>
#include <new>
#include <random>
#include <string>
#include <sys/mman.h>
#include <unistd.h>
#include <vector>

#include "child_process.h"
#include "scratch_dir.h"
#include "test_framework.h"

using gctest::exit_status_in_child;

namespace {

// Counts and drops what it is handed.
struct CountingEnc : gcs::Encoder {
    uint64_t seen = 0;
    CountingEnc() : Encoder("count", "/nonexistent", 2) {}
    void pump() override {
        for (auto& q : in) {
            seen += q.size();
            q.pop(q.size());
        }
    }
    void finish() override {}
};

// The status a failed run exits with here: main's catch returns 1, but 1 is
// also how ASan and UBSan end a process after a report, so a use-after-free
// as exit() destroys the open sink would pass for it.
constexpr int FAILED_RUN_STATUS = 3;

// A replay error with street_ways.bin open: bytes past the sink's buffer
// (its encoder, and with threads its worker, started), more still buffered,
// then exit(FAILED_RUN_STATUS) as main's catch returns its status.
[[noreturn]] void fail_with_open_sink(bool threads) {
    gcs::Store& s = gcs::store();
    const size_t F = gcs::families().size();
    s.threads = threads;
    s.dec.resize(F);
    s.enc.resize(F);
    s.adec.resize(F);
    s.aenc.resize(F);
    s.file_port["street_ways.bin"] = {0, 0};
    s.file_port["street_nodes.bin"] = {0, 1};
    s.enc[0].reset(new CountingEnc);
    if (threads) s.aenc[0].reset(new gcs::AsyncEnc(s.enc[0].get()));
    FILE* f = s.open_sink("street_ways.bin");
    std::vector<char> b(64 << 10, 1);
    fwrite(b.data(), 1, b.size(), f);
    fwrite(b.data(), 1, 100, f);
    std::cerr << "replay error with street_ways.bin open" << std::endl;
    exit(FAILED_RUN_STATUS);
}

// Refuses whatever it is handed, and counts the bytes handed to it.
struct RefusingEnc : gcs::Encoder {
    uint64_t handed = 0;
    RefusingEnc() : Encoder("refuse", "/nonexistent", 2) {}
    void pump() override {
        handed = got[0] + got[1];
        gcs::die("refuse: no unit takes these bytes");
    }
    void finish() override {}
};

// street_nodes.bin's sink over a RefusingEnc, and 1 MiB written to it in one
// write from bytes that end where a page without access starts. 0 when the
// write fails with the encoder handed one piece of it, and a second write and
// a flush hand it nothing more; a read past the bytes ends the process.
int write_to_a_refusing_sink(bool threads) {
    gcs::Store& s = gcs::store();
    const size_t F = gcs::families().size();
    s.threads = threads;
    s.dec.resize(F);
    s.enc.resize(F);
    s.adec.resize(F);
    s.aenc.resize(F);
    s.file_port["street_ways.bin"] = {0, 0};
    s.file_port["street_nodes.bin"] = {0, 1};
    RefusingEnc* enc = new RefusingEnc;
    s.enc[0].reset(enc);
    if (threads) s.aenc[0].reset(new gcs::AsyncEnc(enc));
    FILE* f = s.open_sink("street_nodes.bin");
    const size_t n = size_t(1) << 20, page = size_t(sysconf(_SC_PAGESIZE));
    char* bytes = static_cast<char*>(mmap(nullptr, n + page, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
    if (bytes == MAP_FAILED || mprotect(bytes + n, page, PROT_NONE)) return 4;
    const size_t written = fwrite(bytes, 1, n, f);
    if (written == n || !ferror(f)) return 5;
    const uint64_t handed = enc->handed;
    if (handed == 0 || handed > gcs::ENCODER_PIECE) return 6;
    fwrite(bytes, 1, n, f);
    fflush(f);
    if (enc->handed != handed) return 7;
    return s.sink_error.find("refuse: no unit takes these bytes") == std::string::npos ? 8 : 0;
}

}  // namespace

// A child whose body throws (a bad_alloc from an unchecked size, say) ends
// there with its own status: the cases here run in children what may hang or
// end the process.
TEST(exit_status_in_child_ends_a_child_whose_body_throws) {
    CHECK_EQ(exit_status_in_child([]() -> int { throw std::bad_alloc(); }, 5), gctest::EXCEPTION_ESCAPED);
    CHECK_EQ(exit_status_in_child([] { return 7; }, 5), 7);
}

TEST(gcs_async_encoder_drains_every_file_before_the_last_close) {
    static char buf[300000] = {};
    CountingEnc e;
    gcs::AsyncEnc a(&e);
    a.write(0, buf, sizeof buf);
    a.write(1, buf, 1234);
    CHECK(!a.close(0));
    CHECK(a.close(1));
    CHECK_EQ(e.seen, uint64_t(sizeof buf + 1234));
}

TEST(gcs_async_encoder_destroyed_with_a_file_open_does_not_wait_for_its_close) {
    // A replay error with a file still open destroys the AsyncEnc.
    const int status = exit_status_in_child(
        [] {
            static char buf[100] = {};
            CountingEnc e;
            {
                gcs::AsyncEnc a(&e);
                a.write(0, buf, sizeof buf);
            }
            return 0;
        },
        5);
    CHECK_EQ(status, 0);
}

TEST(gcs_store_run_failing_with_an_open_sink_exits_with_its_status) {
    for (bool threads : {false, true}) {
        const int status = exit_status_in_child([threads]() -> int { fail_with_open_sink(threads); }, 10);
        if (status != FAILED_RUN_STATUS) std::printf("    threads=%d: status %d\n", int(threads), status);
        CHECK_EQ(status, FAILED_RUN_STATUS);
    }
}

// An encoder that refuses its input fails the write that brought it, in the
// patcher's thread and with --threads: the stream reads nothing past the
// writer's bytes (a write function that answers a failed write with a
// negative number makes stdio go on from past them), the run sees the error
// on the stream and the refusal in sink_error, and no later write or flush
// hands the encoder another byte.
TEST(gcs_store_sink_fails_the_write_its_encoder_refuses_and_takes_no_more) {
    for (bool threads : {false, true}) {
        const int status = exit_status_in_child([threads] { return write_to_a_refusing_sink(threads); }, 10);
        if (status != 0) std::printf("    threads=%d: status %d\n", int(threads), status);
        CHECK_EQ(status, 0);
    }
}

namespace {

// The family of `name` among the patcher's encoded families; null for none.
const gcs::FamilyDesc* family_named(const std::string& name) {
    for (const gcs::FamilyDesc& f : gcs::families())
        if (name == f.name) return &f;
    return nullptr;
}

std::vector<char> file_bytes(const std::string& path) {
    std::FILE* f = std::fopen(path.c_str(), "rb");
    std::vector<char> v;
    if (!f) return v;
    char b[4096];
    for (size_t n; (n = std::fread(b, 1, sizeof b, f)) > 0;) v.insert(v.end(), b, b + n);
    std::fclose(f);
    return v;
}

void write_bytes(const std::string& path, const std::vector<char>& bytes) {
    std::FILE* out = std::fopen(path.c_str(), "wb");
    if (!out) return;
    if (!bytes.empty()) std::fwrite(bytes.data(), 1, bytes.size(), out);
    std::fclose(out);
}

// Port 0 of a one-port decoder read in odd pieces to its end.
std::vector<char> read_all(gcs::Decoder& dec, std::mt19937& rng) {
    dec.state[0] = 1;
    std::vector<char> out, piece(6000);
    for (size_t k; (k = dec.read(0, piece.data(), 1 + rng() % piece.size())) > 0;) out.insert(out.end(), piece.data(), piece.data() + k);
    return out;
}

// bytes written to port 0 of a one-port encoder in odd pieces, then closed and finished.
void write_all(gcs::Encoder& enc, const std::vector<char>& bytes, std::mt19937& rng) {
    enc.state[0] = 1;
    for (size_t at = 0; at < bytes.size();) {
        const size_t k = std::min<size_t>(bytes.size() - at, 1 + rng() % 7000);
        enc.write(0, bytes.data() + at, k);
        at += k;
    }
    enc.state[0] = 2;
    enc.pump();
    enc.finish();
}

// The entries of dir other than `file`.
size_t entries_besides(const std::string& dir, const std::string& file) {
    size_t n = 0;
    for (const auto& e : std::filesystem::directory_iterator(dir)) n += e.path().filename() != file;
    return n;
}

}  // namespace

// admin_polygons.bin is an encoded family whose logical stream is the file as
// it sits: a file of 0, 1, a piece less one, a piece, a piece and one and
// 200,000 bytes is decoded by the family's decoder to its bytes (its decoded
// size the file's, from the dir alone and from the decoder), and those bytes
// written to its encoder in odd pieces give the file back byte for byte, with
// nothing else in the dir. A dir without the file decodes to none.
TEST(gcs_polygons_family_decodes_and_encodes_its_file_as_it_sits) {
    std::mt19937 rng(20261205);
    const std::string family = "polygons", file = "admin_polygons.bin";
    const gcs::FamilyDesc* f = family_named(family);
    REQUIRE(f != nullptr);
    REQUIRE(f->today.size() == 1);
    CHECK_EQ(std::string(f->today[0]), file);
    CHECK(f->beside.empty());
    for (const size_t n : {size_t(0), size_t(1), gcs::raw::BUF - 1, gcs::raw::BUF, gcs::raw::BUF + 1, size_t(200000)}) {
        ScratchDir old_dir("gcs-raw-old"), new_dir("gcs-raw-new");
        std::vector<char> bytes(n);
        for (char& c : bytes) c = static_cast<char>(rng());
        write_bytes(old_dir.path() + "/" + file, bytes);
        CHECK_EQ(f->decoded_size(old_dir.path(), 0), uint64_t(n));
        std::unique_ptr<gcs::Decoder> dec(f->decoder(old_dir.path()));
        CHECK_EQ(dec->decoded_size(0), uint64_t(n));
        CHECK(read_all(*dec, rng) == bytes);
        std::unique_ptr<gcs::Encoder> enc(f->encoder(new_dir.path(), {{file, n}}));
        write_all(*enc, bytes, rng);
        CHECK(file_bytes(new_dir.path() + "/" + file) == bytes);
        CHECK_EQ(entries_besides(new_dir.path(), file), size_t(0));
    }
    ScratchDir none("gcs-raw-none");
    CHECK_EQ(f->decoded_size(none.path(), 0), uint64_t(0));
    std::unique_ptr<gcs::Decoder> dec(f->decoder(none.path()));
    CHECK_EQ(dec->decoded_size(0), uint64_t(0));
    CHECK(read_all(*dec, rng).empty());
}

// arc_index.bin is an encoded family whose logical stream is each arc slot's
// u32 block offset: the file of 0, 1, 255, 256, 257 and 50,000 slots (dead
// ones among them) and its end, the size of arc_vertices.bin beside it,
// decodes to the slots' offsets alone (4 bytes a slot, from the dir alone and
// from the decoder), and those written to the encoder in odd pieces, the end
// taken from the client list's arc_vertices.bin, give the builder's file back
// byte for byte, with nothing else in the dir (the directory's scratch file
// gone). An end other than arc_vertices.bin's size, a patch that lists no
// arc_vertices.bin and a decreasing offset are refused; a dir without the
// file decodes to none.
TEST(gcs_arc_index_family_carries_the_slots_offsets_and_writes_the_fixed_index) {
    std::mt19937 rng(20261205);
    const gcs::FamilyDesc* f = family_named("arc_index");
    REQUIRE(f != nullptr);
    REQUIRE(f->today.size() == 1);
    CHECK_EQ(std::string(f->today[0]), std::string("arc_index.bin"));
    CHECK(f->beside.empty());
    auto u32_bytes = [](const std::vector<uint32_t>& v) {
        std::vector<char> b(4 * v.size());
        if (!v.empty()) std::memcpy(b.data(), v.data(), b.size());
        return b;
    };
    for (const size_t slots : {size_t(0), size_t(1), size_t(255), size_t(256), size_t(257), size_t(50000)}) {
        ScratchDir old_dir("gcs-arcidx-old"), new_dir("gcs-arcidx-new");
        std::vector<uint32_t> offsets;
        uint32_t at = 0;
        for (size_t s = 0; s < slots; s++) {
            offsets.push_back(at);
            if (rng() % 5) at += 9 + rng() % 200;
        }
        std::vector<uint32_t> with_end = offsets;
        with_end.push_back(at);
        const std::vector<uint8_t> file = fixed_index::encode(with_end);
        write_bytes(old_dir.path() + "/arc_index.bin", std::vector<char>(file.begin(), file.end()));
        write_bytes(old_dir.path() + "/arc_vertices.bin", std::vector<char>(at, 'v'));
        CHECK_EQ(f->decoded_size(old_dir.path(), 0), uint64_t(4 * slots));
        std::unique_ptr<gcs::Decoder> dec(f->decoder(old_dir.path()));
        CHECK_EQ(dec->decoded_size(0), uint64_t(4 * slots));
        const std::vector<char> logical = read_all(*dec, rng);
        CHECK(logical == u32_bytes(offsets));
        std::unique_ptr<gcs::Encoder> enc(f->encoder(new_dir.path(), {{"arc_index.bin", file.size()}, {"arc_vertices.bin", at}}));
        write_all(*enc, logical, rng);
        CHECK(file_bytes(new_dir.path() + "/arc_index.bin") == std::vector<char>(file.begin(), file.end()));
        CHECK_EQ(entries_besides(new_dir.path(), "arc_index.bin"), size_t(0));
        // The old dir's arc_vertices.bin a byte longer than the index's end.
        write_bytes(old_dir.path() + "/arc_vertices.bin", std::vector<char>(at + 1, 'v'));
        std::unique_ptr<gcs::Decoder> off(f->decoder(old_dir.path()));
        CHECK(gctest::refusal_of<std::runtime_error>([&] { read_all(*off, rng); }).find("arc_index.bin ends at " + std::to_string(at)) !=
              std::string::npos);
    }
    // A first block of dead slots alone, of width 0 and so no bytes, read before any other: the
    // decoder takes none from its reader (the 0-slot file above is such a block too).
    {
        ScratchDir dead("gcs-arcidx-dead");
        std::vector<uint32_t> offsets(256, 0);
        for (uint32_t s = 0; s < 44; s++) offsets.push_back(7 * s);
        const uint32_t end = 7 * 44;
        std::vector<uint32_t> with_end = offsets;
        with_end.push_back(end);
        const std::vector<uint8_t> file = fixed_index::encode(with_end);
        REQUIRE(fixed_index::read_entry(file.data() + file.size() - fixed_index::FOOTER_BYTES - 2 * fixed_index::ENTRY_BYTES).w == 0);
        write_bytes(dead.path() + "/arc_index.bin", std::vector<char>(file.begin(), file.end()));
        write_bytes(dead.path() + "/arc_vertices.bin", std::vector<char>(end, 'v'));
        std::unique_ptr<gcs::Decoder> d(f->decoder(dead.path()));
        CHECK(read_all(*d, rng) == u32_bytes(offsets));
    }
    ScratchDir none("gcs-arcidx-none"), out("gcs-arcidx-out");
    CHECK_EQ(f->decoded_size(none.path(), 0), uint64_t(0));
    std::unique_ptr<gcs::Decoder> dec(f->decoder(none.path()));
    CHECK_EQ(dec->decoded_size(0), uint64_t(0));
    CHECK(read_all(*dec, rng).empty());
    CHECK(gctest::refusal_of<std::runtime_error>([&] { delete f->encoder(out.path(), {{"arc_index.bin", 20}}); })
              .find("the patch lists no arc_vertices.bin") != std::string::npos);
    std::unique_ptr<gcs::Encoder> enc(f->encoder(out.path(), {{"arc_index.bin", 20}, {"arc_vertices.bin", 50}}));
    CHECK(gctest::refusal_of<std::runtime_error>([&] { write_all(*enc, u32_bytes({10, 9}), rng); }).find("a decreasing value") != std::string::npos);
}
