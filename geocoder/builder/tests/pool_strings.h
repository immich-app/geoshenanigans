// A decoded string pool's strings in order (string_files::decode gives the
// bytes, each string ended by a NUL), so a string's rank in its tier, or its
// id over tiers decoded back to back from the first, indexes them.
#pragma once

#include <cstddef>
#include <cstring>
#include <string>
#include <vector>

namespace gctest {

inline std::vector<std::string> pool_strings(const char* pool, size_t size) {
    std::vector<std::string> out;
    for (size_t at = 0; at < size;) {
        const size_t n = strnlen(pool + at, size - at);
        out.emplace_back(pool + at, n);
        at += n + 1;
    }
    return out;
}

template <class Pool>
std::vector<std::string> pool_strings(const Pool& pool) {
    return pool_strings(pool.data(), pool.size());
}

// The string at index id of strings, "" past them.
inline std::string string_at(const std::vector<std::string>& strings, size_t id) {
    return id < strings.size() ? strings[id] : std::string();
}

}  // namespace gctest
