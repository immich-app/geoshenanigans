#pragma once

// Only publisher verification installs an observer. Consumers keep anonymous
// scratch files and never walk the patcher's working directories.
inline void (*patch_scratch_observer)() noexcept = nullptr;

inline void sample_patch_scratch() noexcept {
    if (patch_scratch_observer) patch_scratch_observer();
}
