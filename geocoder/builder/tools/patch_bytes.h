#pragma once

#include "sequential_file_reader.h"

#include <array>

// Independent cursors over a patch frequently alternate between a parent,
// its geometry and its fixups. Keep a few recent windows across those reads.
constexpr size_t PATCH_CACHE_WINDOWS = 6;
constexpr size_t PATCH_CACHE_BYTES = 8 << 10;

class PatchFile {
public:
    explicit PatchFile(const std::string& path)
        : input_(SequentialFileReader::RAW, path) {}
    PatchFile(int fd, size_t size, const std::string& name) : input_(fd, size, name) {}
    size_t size() const {
        if (input_.size() > SIZE_MAX) throw std::runtime_error("File too large: " + input_.path());
        return static_cast<size_t>(input_.size());
    }
    bool is_open() const { return input_.is_open(); }
    const char* view(size_t off, size_t n) {
        const Window& w = windows_[recent_];
        if (contains(w, off, n)) return w.bytes.get() + (off - w.start);
        return refill(off, n);
    }
    template <class Sink>
    void stream(size_t off, size_t n, Sink sink) { input_.stream(off, n, sink); }
    void read(size_t off, char* dst, size_t n) { input_.read(off, dst, n); }
    void append(FILE* out, size_t off, size_t n) {
        append_old_range(input_, out, off, n, input_.path().c_str());
    }
    size_t available(size_t off) {
        view(off, 1);
        return windows_[recent_].end - off;
    }

private:
    struct Window {
        size_t start = 0, end = 0;
        std::unique_ptr<char[]> bytes;
    };
    static bool contains(const Window& w, size_t off, size_t n) {
        return off >= w.start && off < w.end && n <= w.end - off;
    }
    [[gnu::noinline]] const char* refill(size_t off, size_t n) {
        if (n > PATCH_CACHE_BYTES || off > size() || n > size() - off)
            throw std::runtime_error("Invalid read from " + input_.path());
        if (!n) return "";
        for (size_t i = 0; i < windows_.size(); ++i) {
            if (contains(windows_[i], off, n)) {
                recent_ = i;
                return windows_[i].bytes.get() + (off - windows_[i].start);
            }
        }
        recent_ = next_;
        next_ = (next_ + 1) % windows_.size();
        Window& w = windows_[recent_];
        if (!w.bytes) w.bytes.reset(new char[PATCH_CACHE_BYTES]);
        // Align small random lookups so entries on either side of a binary
        // search share a window. A straddling record must fit in one view.
        w.start = off - off % PATCH_CACHE_BYTES;
        if (off - w.start + n > PATCH_CACHE_BYTES) w.start = off;
        w.end = w.start + std::min(PATCH_CACHE_BYTES, size() - w.start);
        input_.read(w.start, w.bytes.get(), w.end - w.start);
        return w.bytes.get() + (off - w.start);
    }
    SequentialFileReader input_;
    std::array<Window, PATCH_CACHE_WINDOWS> windows_;
    size_t recent_ = 0, next_ = 0;
};

// An offset into file-backed or already resident bytes. Copies remain valid
// across refills. A pointer from view() lasts only until the next file read.
class PatchBytes {
public:
    PatchBytes(const char* data = nullptr) : memory_(data) {}
    explicit PatchBytes(PatchFile& file) : file_(&file) {}
    PatchBytes operator+(size_t n) const {
        PatchBytes at = *this;
        if (n > SIZE_MAX - at.offset_) throw std::runtime_error("Patch offset overflow");
        at.offset_ += n;
        return at;
    }
    PatchBytes& operator+=(size_t n) { return *this = *this + n; }
    const char* view(size_t n) const {
        if (file_) return file_->view(offset_, n);
        return memory_ ? memory_ + offset_ : nullptr;
    }
    char operator[](size_t i) const { return *(*this + i).view(1); }
    template <class Sink>
    void stream(size_t n, Sink sink) const {
        if (file_ && n >= SEQUENTIAL_READ_BUFFER_BYTES) {
            file_->stream(offset_, n, sink);
            return;
        }
        PatchBytes at = *this;
        while (n) {
            const size_t k = std::min(n, file_ ? file_->available(at.offset_) : SEQUENTIAL_READ_BUFFER_BYTES);
            sink(at.view(k), k);
            at += k;
            n -= k;
        }
    }
    const char* resident() const { return memory_ ? memory_ + offset_ : nullptr; }
    void read_into(char* dst, size_t n) const {
        if (!file_) { if (n) memcpy(dst, resident(), n); return; }
        for (size_t i = 0; i < n;) {
            const size_t k = std::min(n - i, SEQUENTIAL_READ_BUFFER_BYTES);
            file_->read(offset_ + i, dst + i, k);
            i += k;
        }
    }
    void read(void* dst, size_t n) const {
        if (n <= PATCH_CACHE_BYTES) {
            if (n) memcpy(dst, view(n), n);
            return;
        }
        auto* out = static_cast<char*>(dst);
        stream(n, [&](const char* p, size_t k) { memcpy(out, p, k); out += k; });
    }
    void write(FILE* out, size_t n) const {
        stream(n, [&](const char* p, size_t k) {
            if (fwrite(p, 1, k, out) != k) throw std::runtime_error("Cannot write patch bytes");
        });
    }
    // Searches existing window contents without reading beyond the section.
    size_t string_length(size_t limit) const {
        size_t n = 0;
        while (n < limit) {
            const PatchBytes at = *this + n;
            const size_t k = file_ ? std::min(limit - n, file_->available(at.offset_)) : limit - n;
            const char* p = at.view(k);
            if (auto* z = static_cast<const char*>(memchr(p, 0, k))) return n + (z - p);
            n += k;
        }
        return limit;
    }
    bool operator==(PatchBytes other) const {
        if (file_ || other.file_) return file_ == other.file_ && offset_ == other.offset_;
        return view(0) == other.view(0);
    }

private:
    const char* memory_ = nullptr;
    PatchFile* file_ = nullptr;
    size_t offset_ = 0;
};
