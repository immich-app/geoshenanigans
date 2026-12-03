// Verification measures simultaneous logical bytes beyond the final client files.
// Scratch grows between file removals and truncations. Observe immediately before
// each decrease, including the decoder's reservation and the last live remap runs.
#pragma once
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <map>
#include <mutex>
#include <string>
#include <exception>
#include "patch_scratch_observer.h"

class PatchScratchMeter {
    using Path = std::filesystem::path;
    Path scratch_, output_;
    std::map<Path, uintmax_t> final_sizes_;
    uintmax_t peak_ = 0;
    std::exception_ptr failure_;
    std::mutex mutex_;
    inline static PatchScratchMeter* active_ = nullptr;

    void observe() {
        uintmax_t bytes = 0;
        for (const auto& file : std::filesystem::directory_iterator(scratch_))
            bytes += file.file_size();
        for (const auto& file : std::filesystem::directory_iterator(output_)) {
            const auto size = file.file_size();
            const auto it = final_sizes_.find(file.path().filename());
            const auto final = it == final_sizes_.end() ? 0 : it->second;
            if (size > final) bytes += size - final;
        }
        peak_ = std::max(peak_, bytes);
    }

public:
    PatchScratchMeter(const Path& scratch, const Path& output, const Path& target)
        : scratch_(scratch), output_(output) {
        for (const auto& file : std::filesystem::directory_iterator(target))
            if (file.is_regular_file()) final_sizes_.emplace(file.path().filename(), file.file_size());
        active_ = this;
        patch_scratch_observer = []() noexcept {
            std::lock_guard<std::mutex> lock(active_->mutex_);
            try {
                active_->observe();
            } catch (...) {
                active_->failure_ = std::current_exception();
            }
        };
    }
    ~PatchScratchMeter() {
        patch_scratch_observer = nullptr;
        active_ = nullptr;
    }
    uintmax_t peak() {
        sample_patch_scratch();
        if (failure_) std::rethrow_exception(failure_);
        return peak_;
    }
};
