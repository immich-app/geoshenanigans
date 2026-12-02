#pragma once

// The search crate's host tag columns (its tags/blob.rs): the format's one
// writer and reader, linked in from its library.

#include <cstddef>
#include <cstdint>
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

// Writes rows 0..count, value(i) each, as a host tag column. value is called from
// several threads at once.
template <class Value>
void write_blob(const std::string& path, size_t count, Value value) {
    if (count > UINT32_MAX) throw std::length_error(path);
    auto row = [](void* ctx, size_t i, size_t* len) -> const uint8_t* {
        thread_local std::string held;
        auto v = (*static_cast<Value*>(ctx))(i);
        std::string_view bytes;
        if constexpr (std::is_same_v<decltype(v), std::string>) {
            held = std::move(v);
            bytes = held;
        } else {
            bytes = v;
        }
        *len = bytes.size();
        return reinterpret_cast<const uint8_t*>(bytes.data());
    };
    if (!geocoder_write_tag_blob(path.c_str(), count, row, &value, parallel_threads()))
        throw std::runtime_error("failed to write " + path);
}

// Every row of the host tag column at path; nothing for a file that is not one.
inline std::vector<std::string> read_blob(const std::string& path) {
    std::vector<std::string> rows;
    auto each = [](void* ctx, size_t, const uint8_t* bytes, size_t len) {
        static_cast<std::vector<std::string>*>(ctx)->emplace_back(reinterpret_cast<const char*>(bytes), len);
    };
    if (!geocoder_read_tag_blob(path.c_str(), each, &rows)) rows.clear();
    return rows;
}

}  // namespace search_files
