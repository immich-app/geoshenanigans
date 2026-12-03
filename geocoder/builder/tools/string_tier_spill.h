#pragma once
#include "gcs_io.h"
#include "sequential_file_reader.h"
#include "string_files.h"

namespace string_files {

// Start writeback before a low-memory cgroup has to throttle a bucket write.
constexpr size_t TIER_WRITEBACK_BYTES = 512 << 10;

// Writes a pool given in pieces as FCC2 to out, holding one bucket: the
// table goes to a scratch file at spill_path until finish appends it (the
// patcher's constant memory). on_bucket, if given, sees each bucket as it
// goes out.
class SpillWriter {
public:
    SpillWriter(FILE* out, std::string spill_path, Encoder::OnBucket on_bucket = nullptr)
        : out_(out), table_(spill_path), on_bucket_(std::move(on_bucket)),
          enc_([this](const uint8_t* c, size_t n, uint32_t span) {
              ok_ &= fwrite(c, 1, n, out_) == n;
              body_written_ += n;
              if (body_written_ - submitted_ >= 2 * TIER_WRITEBACK_BYTES) submit_body();
              uint8_t t[ENTRY_BYTES];
              put_entry(t, n, span);
              table_.put(t, ENTRY_BYTES);
              if (on_bucket_) on_bucket_(c, n, span);
          }) {}
    SpillWriter(const SpillWriter&) = delete;
    SpillWriter& operator=(const SpillWriter&) = delete;
    ~SpillWriter() { remove(table_.path.c_str()); }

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
        put_footer(ft, enc_.buckets(), enc_.raw_size());
        ok_ &= fwrite(ft, 1, FOOTER_BYTES, out_) == FOOTER_BYTES;
        if (!ok_ || ferror(out_)) throw std::runtime_error("Cannot write a string tier through " + table_.path);
    }
    uint32_t raw_size() const { return enc_.raw_size(); }
    uint32_t buckets() const { return enc_.buckets(); }
    // Strings and whole buckets (Encoder::cut_before, put_bucket).
    Encoder& encoder() { return enc_; }

private:
    void submit_body() {
#ifdef __linux__
        const int fd = fileno(out_);
        if (fd >= 0 && sync_file_range(fd, submitted_, TIER_WRITEBACK_BYTES, SYNC_FILE_RANGE_WRITE) < 0) {
            const int error = errno;
            // A device or sandbox may omit the hint. Preserve late write
            // errors that the kernel reports here before the final close.
            if (error == EIO || error == ENOSPC || error == EDQUOT)
                throw std::runtime_error("Cannot write string tier: " + std::string(strerror(error)));
        }
#endif
        submitted_ += TIER_WRITEBACK_BYTES;
    }
    FILE* out_;
    uint64_t body_written_ = 0, submitted_ = 0;
    gcs::Writer table_;
    bool ok_ = true;
    Encoder::OnBucket on_bucket_;
    Encoder enc_;
};

}  // namespace string_files
