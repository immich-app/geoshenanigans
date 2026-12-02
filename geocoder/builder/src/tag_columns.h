#pragma once

// The search crate's host tag columns (its tags/blob.rs): the format's one
// writer and reader, linked in from its library.

#include <cstddef>
#include <cstdint>
#include <exception>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "parallel.h"

extern "C" bool geocoder_write_tag_blob(const char* path, size_t count,
                                        const uint8_t* (*row)(void* ctx, size_t row, size_t* len), void* ctx,
                                        size_t threads);
extern "C" bool geocoder_read_tag_blob(const char* path,
                                       void (*each)(void* ctx, size_t row, const uint8_t* bytes, size_t len),
                                       void* ctx);

namespace search_files {

// The first exception of the callbacks, kept to rethrow once the search crate
// has returned: none may unwind through it.
struct CallbackFailure {
    std::mutex mutex;
    std::exception_ptr first;
    void keep() {
        std::lock_guard<std::mutex> lock(mutex);
        if (!first) first = std::current_exception();
    }
};

// Writes rows 0..count, value(i) each, as a host tag column. value is called from
// several threads at once, and returns a std::string or a std::string_view whose bytes
// outlive the call.
template <class Value>
void write_blob(const std::string& path, size_t count, Value value) {
    using Row = decltype(value(size_t{}));
    static_assert(std::is_same_v<Row, std::string> || std::is_same_v<Row, std::string_view>,
                  "a row is a std::string or a std::string_view");
    if (count > UINT32_MAX) throw std::length_error(path);
    struct Rows {
        Value& value;
        CallbackFailure failure;
    } rows{value, {}};
    auto row = [](void* ctx, size_t i, size_t* len) -> const uint8_t* {
        thread_local std::string held;
        auto& rows = *static_cast<Rows*>(ctx);
        try {
            auto v = rows.value(i);
            std::string_view bytes;
            if constexpr (std::is_same_v<decltype(v), std::string>) {
                held = std::move(v);
                bytes = held;
            } else {
                bytes = v;
            }
            *len = bytes.size();
            return reinterpret_cast<const uint8_t*>(bytes.data());
        } catch (...) {
            rows.failure.keep();
            *len = SIZE_MAX;
            return nullptr;
        }
    };
    const bool written = geocoder_write_tag_blob(path.c_str(), count, row, &rows, parallel_threads());
    if (rows.failure.first) std::rethrow_exception(rows.failure.first);
    if (!written) throw std::runtime_error("failed to write " + path);
}

// Every row of the host tag column at path; nothing for a file that is not one.
inline std::vector<std::string> read_blob(const std::string& path) {
    struct Rows {
        std::vector<std::string> rows;
        CallbackFailure failure;
    } read;
    auto each = [](void* ctx, size_t, const uint8_t* bytes, size_t len) {
        auto& read = *static_cast<Rows*>(ctx);
        try {
            read.rows.emplace_back(reinterpret_cast<const char*>(bytes), len);
        } catch (...) {
            read.failure.keep();
        }
    };
    const bool ok = geocoder_read_tag_blob(path.c_str(), each, &read);
    if (read.failure.first) std::rethrow_exception(read.failure.first);
    if (!ok) read.rows.clear();
    return std::move(read.rows);
}

}  // namespace search_files
