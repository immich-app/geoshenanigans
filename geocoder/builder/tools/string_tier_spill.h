#pragma once
#include "gcs_io.h"
#include "patch_scratch_observer.h"
#include "sequential_file_reader.h"
#include "string_files.h"

namespace string_files {

// Writes a pool given in pieces as FCC4 to out, holding one bucket: the
// table goes to a scratch file at spill_path until finish appends it (the
// patcher's constant memory). on_bucket, if given, sees each bucket as it
// goes out.
class SpillWriter {
public:
    SpillWriter(FILE* out, std::string spill_path, Encoder::OnBucket on_bucket = nullptr)
        : out_(out), fd_(fileno(out)), table_(spill_path), on_bucket_(std::move(on_bucket)),
          enc_([this](const uint8_t* c, size_t n, uint32_t count) {
              ok_ &= fwrite(c, 1, n, out_) == n;
              body_written_ += n;
              writeback_.through(fd_, body_written_);
              uint8_t t[ENTRY_BYTES];
              put_entry(t, n, count);
              table_.put(t, ENTRY_BYTES);
              if (on_bucket_) on_bucket_(c, n, count);
          }) {}
    SpillWriter(const SpillWriter&) = delete;
    SpillWriter& operator=(const SpillWriter&) = delete;
    ~SpillWriter() {
        sample_patch_scratch();
        remove(table_.path.c_str());
    }

    void write(const char* p, size_t n) { enc_.write(p, n); }
    // One whole string (Encoder::put).
    void put(const char* s, size_t len) { enc_.put(s, len); }
    // The pool's end: appends the table and footer to out (which stays open).
    void finish() {
        enc_.finish();
        table_.finish();
        SequentialFileReader input(SequentialFileReader::RAW, table_.path);
        if (!input.is_open()) throw std::runtime_error("Cannot read " + table_.path);
        append_old_range(input, out_, 0, input.size(), table_.path.c_str());
        uint8_t ft[FOOTER_BYTES];
        put_footer(ft, enc_.buckets(), enc_.strings(), enc_.raw_size());
        ok_ &= fwrite(ft, 1, FOOTER_BYTES, out_) == FOOTER_BYTES;
        if (!ok_ || ferror(out_)) throw std::runtime_error("Cannot write a string tier through " + table_.path);
    }
    uint32_t raw_size() const { return enc_.raw_size(); }
    uint32_t strings() const { return enc_.strings(); }
    uint32_t buckets() const { return enc_.buckets(); }
    // Strings and whole buckets (Encoder::cut_before, put_bucket).
    Encoder& encoder() { return enc_; }

private:
    FILE* out_;
    int fd_;
    uint64_t body_written_ = 0;
    gcs::Writeback writeback_;
    gcs::Writer table_;
    bool ok_ = true;
    Encoder::OnBucket on_bucket_;
    Encoder enc_;
};

}  // namespace string_files
