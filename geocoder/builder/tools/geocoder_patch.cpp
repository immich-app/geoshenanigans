// geocoder-patch: Low-memory streaming patch application.
//
// Key design: old files stream front to back through pread (SequentialFileReader);
// the string tiers and the decompressed patch, read at random, stay mmapped.
// Long unchanged runs and unchanged files are copied in the kernel
// (copy_file_range). Output streams via fwrite (never accumulate), the entry
// pipeline goes cell-by-cell. Target: <1 GiB peak RSS for planet.
//
// Usage: geocoder-patch <current-dir> <patch-file> -o <output-dir> [--threads] [--file-records-max N]
//
// Reads GCPATCH v19 (REPLACE runs, street remap derived from the
// street_ways replay, PARALLEL_DELTA_STRIDE side files, unmapped ids dropped
// from street / addr / interp cell lists, a cell index delta for every admin /
// POI index and none for places, remap pairs ascending, the MATCH records'
// string fixups, the admin geometry files merged by slot, with admin slots
// kept, cell list deltas as runs, 16-byte admin polygon records, an old
// file's hash by file id, the address footprints in 2-byte units, and the
// postcode centroids merged as logical rows).
//
// The encoded families' old files (the way, address, POI, place, postcode
// centroid and side files, see gcs_patch.h) are decoded and their new files
// encoded in process.
// A family's records and their child stream replay together (JointChild); a
// family the patch leaves unchanged is copied as its files sit, those the
// patch gives a hash of held to it first. A way pair
// replays on its files as they sit, the groups a day leaves whole copied
// (way_replay.h), and so do the address files, the footprint blobs a day
// leaves whole copied (addr_replay.h).
// --threads runs each family's decoder and encoder in a thread of its own.

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <fstream>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <iomanip>
#include <iostream>
#include <iterator>
#ifdef __GLIBC__
#include <malloc.h>
#endif
#include <map>
#include <memory>

#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unordered_map>
#include <unordered_set>
#include <unistd.h>
#include <vector>

#include "addr_replay.h"
#include "checked_size.h"
#include "child_ops.h"
#include "geo_index.h"
#include "merge_sequence.h"
#include "patch_format.h"
#include "chain_replay.h"
#include "scratch_dir.h"
#include "sequential_file_reader.h"
#include "gcs_patch.h"
#include "patch_decompress.h"
#include "patch_scratch_meter.h"
#include "poi_replay.h"
#include "way_replay.h"


// --- Helpers ---
static double now_ms() {
    struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}
// Anonymous resident memory (heap, buffers). Unlike statm's RSS it leaves
// out the page cache of mapped old files, which the kernel reclaims freely.
static size_t get_rss_anon_mb() {
    FILE* f = fopen("/proc/self/status", "r");
    if (!f) return 0;
    char line[128];
    size_t kb = 0;
    while (fgets(line, sizeof line, f))
        if (sscanf(line, "RssAnon: %zu kB", &kb) == 1) break;
    fclose(f);
    return kb / 1024;
}
// Page faults and storage reads so far. A read taken inside a page fault
// counts in majflt, a pread only in read_bytes, so a phase needs both to
// show where its old-file I/O went.
struct IoCounters { uint64_t majflt = 0, minflt = 0, read_bytes = 0; };
static IoCounters get_io_counters() {
    IoCounters c;
    struct rusage ru;
    if (getrusage(RUSAGE_SELF, &ru) == 0) { c.majflt = ru.ru_majflt; c.minflt = ru.ru_minflt; }
    if (FILE* f = fopen("/proc/self/io", "r")) {
        char line[128];
        unsigned long long v;
        while (fgets(line, sizeof line, f))
            if (sscanf(line, "read_bytes: %llu", &v) == 1) { c.read_bytes = v; break; }
        fclose(f);
    }
    return c;
}
// "maj 12, min 3400, read 1.5 MiB" between two snapshots.
static std::string io_delta(const IoCounters& from, const IoCounters& to) {
    char s[96];
    snprintf(s, sizeof s, "maj %llu, min %llu, read %.1f MiB",
             (unsigned long long)(to.majflt - from.majflt), (unsigned long long)(to.minflt - from.minflt),
             (to.read_bytes - from.read_bytes) / 1048576.0);
    return s;
}
// Elapsed time, anonymous RSS, and the faults and reads since the previous
// phase line.
static void log_phase(const char* label, double start) {
    static IoCounters last;
    IoCounters now = get_io_counters();
    std::cerr << "  [" << std::fixed << std::setprecision(1) << (now_ms() - start) / 1000.0
              << "s, " << get_rss_anon_mb() << " MiB anon, " << std::setprecision(2) << gcs::heap_in_use() / 1048576.0
              << std::setprecision(1) << " MiB heap, " << io_delta(last, now) << "] " << label << std::endl;
    last = now;
}
// Every old-file read is forward only on today's layouts; a rewind means a
// layout changed and the file is being read more than once.
static void log_rewinds(const SequentialFileReader& r) {
    if (r.rewinds()) std::cerr << "  " << r.path() << ": read backwards " << r.rewinds() << " times" << std::endl;
}

// The child stream replayed along a parent record file (UINT32_MAX: none).
static uint32_t joint_child_of(uint32_t fid) {
    switch ((PatchFileId)fid) {
    case PatchFileId::STREET_WAYS: return (uint32_t)PatchFileId::STREET_NODES;
    case PatchFileId::INTERP_WAYS: return (uint32_t)PatchFileId::INTERP_NODES;
    case PatchFileId::ADDR_POINTS: return (uint32_t)PatchFileId::ADDR_VERTICES;
    case PatchFileId::POI_RECORDS: return (uint32_t)PatchFileId::POI_VERTICES;
    default: return UINT32_MAX;
    }
}

// The bytes a run of a child stream's merge section counts by: a node's lat and lng, the unit of
// an address's vertex_offset, or a byte of a vertex stream.
static uint32_t joint_child_stride(uint32_t child_fid, uint64_t old_bytes = 0, uint64_t new_bytes = 0) {
    switch ((PatchFileId)child_fid) {
    case PatchFileId::STREET_NODES:
    case PatchFileId::INTERP_NODES: return 8;
    case PatchFileId::ADDR_VERTICES: return ADDR_VERTEX_STRIDE;
    case PatchFileId::POI_VERTICES: return poi_files::patch_vertex_unit(old_bytes, new_bytes);
    default: return 1;
    }
}

// A child section (the one right after its parent's) replayed on demand: produce(n) writes the
// next n bytes of the new child file, taking MATCH bytes from the old child file, INSERT / REPLACE
// bytes from the patch, and skipping DELETE runs as it meets them. A merge at another stride than
// the child's (joint_child_stride) is refused.
struct JointChild {
    enum Kind { MERGE, COPY_OLD, FULL };
    Kind kind = MERGE;
    uint32_t fid = 0, stride = 1;
    uint64_t old_size = 0, new_size = 0;
    const char* P = nullptr;
    size_t q = 0, seq = 0, seq_end = 0, section_end = 0, data = 0;
    std::unique_ptr<SequentialFileReader> old;
    FILE* out = nullptr;
    FILE* parent = nullptr;
    std::string name;
    uint8_t op = 0xFF;
    uint64_t left = 0, old_bytes = 0, written = 0;
    bool started = false;
    size_t scan_q = 0;    // hint(): the sequence position past the next MATCH op found
    uint64_t scan_t = 0;  // and that op's old offset

    void parse(const char* p, size_t size, size_t at, uint32_t want_fid, uint32_t file_records_max) {
        P = p;
        SectionReader in(P, size, at, "patch: child section");
        fid = in.u32();
        if (fid != want_fid)
            throw std::runtime_error(std::string("Encoded family: ") + patch_file_names[want_fid] + " does not follow its parent in the patch");
        stride = in.u32();
        old_size = in.u64();
        new_size = in.u64();
        if (stride == COPY_OLD_STRIDE || stride == 0) {
            in.u32();
            const uint64_t ds = in.u64();
            kind = stride == 0 ? FULL : COPY_OLD;
            data = at;
            in.take(ds);
            if (kind == FULL && ds != new_size) throw std::runtime_error("Malformed child full replacement");
            if (kind == COPY_OLD) require_copy_old_sizes(patch_file_names[fid], old_size, new_size);
            stride = 1;
        } else if (stride != joint_child_stride(want_fid, old_size, new_size)) {
            throw std::runtime_error("Encoded family: unexpected section kind for a child stream");
        } else {
            require_merge_records(patch_file_names[fid], old_size, new_size, stride, file_records_max);
            const uint32_t n_runs = in.u32(), n_values = in.u32(), runs_size = in.u32(), values_size = in.u32();
            if (n_runs || n_values || runs_size || values_size)
                throw std::runtime_error("Encoded family: a child stream with offset fixups");
            const uint32_t n_string_fixups = in.u32(), string_fixups_size = in.u32();
            if (n_string_fixups || string_fixups_size) throw std::runtime_error("Encoded family: a child stream with string fixups");
            const uint64_t ss = in.u64();
            seq = q = at;
            in.take(ss);
            seq_end = at;
        }
        section_end = at;
    }
    // Moves to the next op that writes bytes, skipping DELETE runs; false at the end.
    bool fetch() {
        if (kind != MERGE) {
            if (started) return false;
            started = true;
            op = kind == FULL ? OP_INSERT_RUN : OP_MATCH_RUN;
            left = kind == FULL ? new_size : old->size();
            return left > 0;
        }
        for (;;) {
            if (q >= seq_end) return false;
            if (q + 5 > seq_end) throw std::runtime_error("Malformed merge sequence: " + name);
            const uint8_t o = (uint8_t)P[q++];
            uint32_t count; memcpy(&count, P + q, 4); q += 4;
            const uint64_t bytes = (uint64_t)count * stride;
            if (o == OP_DELETE_RUN) { old_bytes += bytes; continue; }
            if (bytes == 0) continue;
            if (o == OP_MATCH_RUN) { op = o; left = bytes; return true; }
            if (o == OP_INSERT_RUN || o == OP_REPLACE_RUN) {
                if (q + bytes > seq_end) throw std::runtime_error("Malformed merge sequence: " + name);
                op = o; data = q; q += bytes; left = bytes;
                return true;
            }
            throw std::runtime_error("Malformed merge sequence: " + name);
        }
    }
    uint8_t peek() {
        while (left == 0)
            if (!fetch()) throw std::runtime_error(name + " ends before its records do");
        if (op == OP_MATCH_RUN) {
            if (old_bytes >= old->size()) throw std::runtime_error("Malformed merge sequence: " + name);
            return (uint8_t)*old->at(old_bytes, 1);
        }
        return (uint8_t)P[data];
    }
    static bool may_flush(FILE* file, uint64_t n) {
#ifdef __GLIBC__
        return __fpending(file) + n > gcs::Store::SINK_BUF;
#else
        // Without a buffered byte count, flush the companion before every write.
        (void)file;
        return n != 0;
#endif
    }
    void produce(uint64_t n) {
        // A child unit that would flush the child's buffer sends the parent's first (its records,
        // this one included), so the encoder never holds child bytes for records it doesn't have.
        if (parent && may_flush(out, n)) fflush(parent);
        while (n) {
            while (left == 0)
                if (!fetch()) throw std::runtime_error(name + " ends before its records do");
            const uint64_t k = std::min(n, left);
            if (op == OP_MATCH_RUN) {
                if (old_bytes + k > old->size()) throw std::runtime_error("Malformed merge sequence: " + name);
                append_old_range(*old, out, old_bytes, k, name.c_str());
                old_bytes += k;
            } else {
                fwrite(P + data, 1, k, out);
                data += k;
                if (op == OP_REPLACE_RUN) old_bytes += k;
            }
            left -= k;
            n -= k;
            written += k;
        }
    }
    void finish() {
        while (left == 0 && fetch()) {}
        if (left) throw std::runtime_error(name + " has bytes past its last record");
    }
    // Called before the parent reads an old record: the old child bytes this replay will never read
    // (those of deleted or replaced parents, DELETE and REPLACE runs) are dropped as the shared
    // decoder produces them, so the parent's read doesn't queue them for the child. Everything
    // before the next MATCH op's start is such: MATCH runs read the old file in order.
    void hint() {
        if (kind == COPY_OLD) return;  // every old byte is read, in order
        if (kind == FULL) { old->skip_to(old->size()); return; }
        if (left && op == OP_MATCH_RUN) return;  // reading at old_bytes now
        if (q >= scan_q) {  // the MATCH op of the last scan has been fetched: scan on from here
            uint64_t t = old_bytes + (left && op == OP_REPLACE_RUN ? left : 0);
            size_t s = q;
            while (s < seq_end) {
                if (s + 5 > seq_end) throw std::runtime_error("Malformed merge sequence: " + name);
                const uint8_t o = (uint8_t)P[s];
                uint32_t count; memcpy(&count, P + s + 1, 4);
                s += 5;
                const uint64_t bytes = (uint64_t)count * stride;
                if (o == OP_MATCH_RUN) {
                    if (bytes) break;
                } else if (o == OP_DELETE_RUN) {
                    t += bytes;
                } else if (o == OP_INSERT_RUN || o == OP_REPLACE_RUN) {
                    if (s + bytes > seq_end) throw std::runtime_error("Malformed merge sequence: " + name);
                    s += bytes;
                    if (o == OP_REPLACE_RUN) t += bytes;
                } else {
                    throw std::runtime_error("Malformed merge sequence: " + name);
                }
            }
            scan_q = s;
            scan_t = std::min<uint64_t>(t, old->size());
        }
        old->skip_to(scan_t);
    }
    // Before the parent's buffer flushes, the child's goes out: the encoder then always has the
    // child bytes of every record it is handed (else a run of records without children, which
    // never fills the child's buffer, piles up behind the last record that has one).
    void before_parent_write(FILE* parent, size_t n) {
        if (may_flush(parent, n)) fflush(out);
    }
};

// A joint parent's record size (the stride its merge sections give).
static size_t joint_parent_stride(uint32_t fid) {
    switch ((PatchFileId)fid) {
    case PatchFileId::STREET_WAYS: return WAY_HEADER_STRIDE;
    case PatchFileId::INTERP_WAYS: return INTERP_WAY_STRIDE;
    case PatchFileId::ADDR_POINTS: return ADDR_POINT_STRIDE;
    case PatchFileId::POI_RECORDS: return POI_RECORD_STRIDE;
    default: throw std::runtime_error("No child stream");
    }
}

// The child bytes a new parent record owns: its nodes, its footprint or its vertex block (whose
// size depends on the block's encoding byte, the next child byte to write).
static uint64_t child_bytes_of(uint32_t fid, const char* rec, JointChild& jc) {
    switch ((PatchFileId)fid) {
    case PatchFileId::STREET_WAYS:
    case PatchFileId::INTERP_WAYS: return (uint64_t)record_node_count(rec) * 8;
    case PatchFileId::ADDR_POINTS: {
        uint32_t vc; memcpy(&vc, rec + 24, 4);
        if (!vc) return 0;
        return 10 + (uint64_t)vc * (jc.peek() == 3 ? 8 : 4);
    }
    case PatchFileId::POI_RECORDS: {
        uint32_t vc; memcpy(&vc, rec + 12, 4);
        if (!vc) return 0;
        return 10 + (uint64_t)vc * 2 * (jc.peek() == 3 ? 4 : 2);
    }
    default: throw std::runtime_error("No child stream");
    }
}

// A cell index's added and removed cells, where they sit in the patch.
struct CellChanges {
    AscendingIds added, removed;
};

static uintptr_t page_size() {
    static const uintptr_t page = static_cast<uintptr_t>(sysconf(_SC_PAGESIZE));
    return page;
}

// madvise over the pages that hold [p, p + n).
static void advise_pages(const char* p, size_t n, int advice) {
    if (!n) return;
    const uintptr_t start = reinterpret_cast<uintptr_t>(p) & ~(page_size() - 1);
    madvise(reinterpret_cast<void*>(start), reinterpret_cast<uintptr_t>(p) + n - start, advice);
}

// Readahead over bytes of the patch a walk is about to read front to back:
// the patch is mapped MADV_RANDOM, which faults it in a page at a time.
static void advise_sequential(const char* p, size_t n) { advise_pages(p, n, MADV_SEQUENTIAL); }
static void advise_sequential(const CellChanges& c) {
    advise_sequential(c.added.data(), c.added.bytes());
    advise_sequential(c.removed.data(), c.removed.bytes());
}

// A file mapping read front to back, whose whole pages behind the reader go
// back (MADV_DONTNEED) as it passes them. File mappings only: on anonymous
// memory MADV_DONTNEED drops the bytes.
class PagesBehind {
public:
    explicit PagesBehind(const char* base) : base_(base) {}
    // The reader reads nothing before base + off again.
    void passed(size_t off) {
        const size_t to = off & ~(page_size() - 1);
        if (to <= dropped_) return;
        madvise(const_cast<char*>(base_) + dropped_, to - dropped_, MADV_DONTNEED);
        dropped_ = to;
    }

private:
    const char* base_;
    size_t dropped_ = 0;  // a page multiple
};

// The old dir's `file` read front to back through a window and held to `hash`, the one the
// patch gives for it. For old files no replay hashes as it passes them: those of a family
// copied as its files sit, and those the codecs replay, since a decoder takes a damaged
// record that is still a record.
static void require_old_file_hash(const std::string& cur_dir, PatchFileId file, uint64_t hash) {
    const std::string name = patch_file_names[static_cast<uint32_t>(file)];
    SequentialFileReader in(SequentialFileReader::RAW, cur_dir + "/" + name);
    if (!in.is_open()) throw std::runtime_error("Old " + name + " is missing");
    LaneHasher hasher(in.size());
    for (uint64_t at = 0; at < in.size();) {
        const size_t n = static_cast<size_t>(std::min<uint64_t>(in.size() - at, SEQUENTIAL_READ_BUFFER_BYTES));
        hasher.update(in.at(at, n), n);
        at += n;
    }
    if (hasher.hash() != hash) throw std::runtime_error("Old " + name + " is not the one the patch was made from");
}

// The POI records' merge section at P[seq_at, seq_end) and the vertex section after it, replayed
// on R2 + V2 as they sit (poi_replay.h), the MATCH records' fields moved as the generic replay
// moves them; their MATCH and REPLACE runs go to remap (when given). The old R2 and V2 files must
// hash to hashes. Out of run() and never inlined into it: run()'s own record loops keep the code
// they had. Writes its log line and the codecs' reports.
[[gnu::noinline]] static poi_replay::Result replay_poi_section(
    const char* P, size_t patch_size, size_t seq_at, size_t seq_end, const std::string& cur_dir, const std::string& to,
    uint64_t old_size, uint64_t new_size, uint32_t file_records_max, const poi_replay::Hashes& hashes, bool has_fixups,
    size_t fixup_off, OffsetFixupReader& fixups, StringFixupReader& string_fixups, const StringRemap& str_remap,
    const std::vector<size_t>& remap_offs, std::vector<size_t>& remap_hints, RecordRemap* remap) {
    auto fix = [&](uint8_t* rec, uint64_t old_index, uint32_t k, uint64_t run_first, uint32_t run_count) {
        if (has_fixups && k < OffsetFixupReader::reach(run_first, run_count)) {
            uint32_t old_off;
            memcpy(&old_off, rec + fixup_off, 4);
            const uint32_t new_off = fixups.apply(static_cast<uint32_t>(old_index), old_off);
            memcpy(rec + fixup_off, &new_off, 4);
        }
        const uint64_t slot = old_index * remap_offs.size();
        for (size_t f = 0; f < remap_offs.size(); f++) {
            uint32_t v;
            memcpy(&v, rec + remap_offs[f], 4);
            const uint32_t nv = string_fixups.fixes(slot + f) ? string_fixups.take() : str_remap.lookup(v, remap_hints[f]);
            memcpy(rec + remap_offs[f], &nv, 4);
        }
    };
    const poi_replay::Result r = poi_replay::replay(
        P, patch_size, seq_at, seq_end, cur_dir, to, old_size, new_size, file_records_max, hashes, fix,
        [&](uint64_t o, uint64_t n, uint32_t count) {
            if (remap) remap->add_match(static_cast<uint32_t>(o), static_cast<uint32_t>(n), count);
        });
    std::cerr << "  poi_vertices.bin: " << r.vertex_bytes << " bytes, replayed with poi_records.bin: blocks " << r.copied
              << " copied, " << r.encoded << " encoded; old vertex bytes " << r.at_hand << " at hand, " << r.by_cursor
              << " by the cursor" << std::endl;
    gcs::store().report.push_back("decode poi: queue peaks " + std::to_string(r.decode_peaks[0]) + " " +
                                  std::to_string(r.decode_peaks[1]) + " B");
    gcs::store().report.push_back("encode poi: queue peaks " + std::to_string(r.encode_peaks[0]) + " " +
                                  std::to_string(r.encode_peaks[1]) + " B");
    return r;
}

// A way pair's records' merge sequence seq[0, seq_size) (one MATCH of every record for a section
// sent as unchanged) and the nodes' section at P[child_at, patch_size), replayed on the pair's two
// files as they sit (way_replay.h), the MATCH records' fields moved as the generic replay moves
// them; their MATCH and REPLACE runs go to remap (when given). The replay copies from both old
// files undecoded, so the patch must have given the hash of each (old_file_hashes), and no other
// section reads or writes the pair. Out of run() and never inlined into it, as replay_poi_section
// is. Writes its log line and the codecs' reports.
[[gnu::noinline]] static way_replay::Result replay_way_section(
    const way_files::Kind& kind, const char* seq, size_t seq_size, const char* P, size_t patch_size, size_t child_at,
    const std::string& cur_dir, const std::string& to, uint64_t old_size, uint64_t new_size, uint32_t file_records_max,
    const std::map<uint32_t, uint64_t>& old_file_hashes, bool has_fixups, OffsetFixupReader& fixups,
    StringFixupReader& string_fixups, const StringRemap& str_remap, const std::vector<size_t>& remap_offs,
    std::vector<size_t>& remap_hints, RecordRemap* remap) {
    auto hash_of = [&](PatchFileId file) {
        const auto hash = old_file_hashes.find(static_cast<uint32_t>(file));
        if (hash == old_file_hashes.end())
            throw std::runtime_error(std::string("Malformed patch: ") + kind.ways_file + " replayed without the old " +
                                     patch_file_names[static_cast<uint32_t>(file)] + "'s hash");
        return hash->second;
    };
    const way_replay::Hashes hashes{hash_of(way_replay::ways_id(kind)), hash_of(way_replay::nodes_id(kind))};
    for (const char* file : {kind.ways_file, kind.nodes_file}) {
        if (!gcs::store().opened_old.insert(file).second) gcs::die("old %s opened twice", file);
        if (!gcs::store().opened_new.insert(file).second) gcs::die("new %s opened twice", file);
    }
    auto fix = [&](uint8_t* rec, uint64_t old_index, uint32_t k, uint64_t run_first, uint32_t run_count) {
        if (has_fixups && k < OffsetFixupReader::reach(run_first, run_count)) {
            uint32_t old_off;
            memcpy(&old_off, rec + way_files::NODE_OFFSET_AT, 4);
            const uint32_t new_off = fixups.apply(static_cast<uint32_t>(old_index), old_off);
            memcpy(rec + way_files::NODE_OFFSET_AT, &new_off, 4);
        }
        const uint64_t slot = old_index * remap_offs.size();
        for (size_t f = 0; f < remap_offs.size(); f++) {
            uint32_t v;
            memcpy(&v, rec + remap_offs[f], 4);
            const uint32_t nv = string_fixups.fixes(slot + f) ? string_fixups.take() : str_remap.lookup(v, remap_hints[f]);
            memcpy(rec + remap_offs[f], &nv, 4);
        }
    };
    const way_replay::Result r = way_replay::replay(
        kind, seq, seq_size, P, patch_size, child_at, cur_dir, to, old_size, new_size, file_records_max, hashes, fix,
        [&](uint64_t o, uint64_t n, uint32_t count) {
            if (remap) remap->add_match(static_cast<uint32_t>(o), static_cast<uint32_t>(n), count);
        });
    std::cerr << "  " << kind.nodes_file << ": " << r.nodes_bytes << " bytes, replayed with " << kind.ways_file << ": groups "
              << r.copied << " copied, " << r.encoded << " encoded; old node bytes " << r.at_hand << " at hand, " << r.passed
              << " read again, " << r.by_cursor << " by the cursor" << std::endl;
    const std::string family = gcs::ways::family_of(kind);
    gcs::store().report.push_back("decode " + family + ": queue peaks " + std::to_string(r.decode_peaks[0]) + " " +
                                  std::to_string(r.decode_peaks[1]) + " B");
    gcs::store().report.push_back("encode " + family + ": queue peaks " + std::to_string(r.encode_peaks[0]) + " " +
                                  std::to_string(r.encode_peaks[1]) + " B");
    return r;
}

// The address points' merge sequence seq[0, seq_size) and the footprint section at child_at,
// replayed on the address files as they sit (addr_replay.h), fix moving the MATCH records' fields;
// their MATCH and REPLACE runs go to remap (when given). The old addr_points.bin and
// addr_vertices.bin must hash to hashes. Out of run() and never inlined into it, as the POI replay
// is. Writes its log line and the codecs' reports.
template <typename Fix>
[[gnu::noinline]] static addr_replay::Result replay_addr_section(
    const char* seq, size_t seq_size, const char* P, size_t patch_size, size_t child_at, const std::string& cur_dir,
    const std::string& to, uint64_t old_size, uint64_t new_size, uint32_t file_records_max, const addr_replay::Hashes& hashes, Fix fix,
    RecordRemap* remap) {
    const addr_replay::Result r = addr_replay::replay(
        seq, seq_size, P, patch_size, child_at, cur_dir, to, old_size, new_size, file_records_max, hashes, fix,
        [&](uint64_t o, uint64_t n, uint32_t count) {
            if (remap) remap->add_match(static_cast<uint32_t>(o), static_cast<uint32_t>(n), count);
        });
    std::cerr << "  addr_vertices.bin: " << r.vertex_bytes << " bytes, replayed with addr_points.bin: blobs " << r.copied
              << " copied, " << r.encoded << " encoded; old footprint bytes " << r.at_hand << " at hand, " << r.read_again
              << " read again, " << r.by_cursor << " by the cursor" << std::endl;
    gcs::store().report.push_back("decode addr: queue peaks " + std::to_string(r.decode_peaks[0]) + " " +
                                  std::to_string(r.decode_peaks[1]) + " B");
    gcs::store().report.push_back("encode addr: queue peaks " + std::to_string(r.encode_peaks[0]) + " " +
                                  std::to_string(r.encode_peaks[1]) + " B");
    return r;
}

// The old geo index read front to back (geo_index.h): its top file, and its blocks file through
// two readers, the second ahead of the first at each group's footer.
using GeoIndexReader = geo_index::Reader<SequentialFileReader, SequentialFileReader, SequentialFileReader>;

// The geo index walk: old_geo's cells merged with the ones the patch adds (cells.added), less the
// ones it removes, in cell id order, each old cell's lists remapped by its table's record remap
// (no_remap for a file sent unchanged: its ids keep their values) and each cell's corrected where
// the diff sent a correction (deltas); the new index written to top and blocks through a
// geo_index::Writer, the builder's bytes for the same rows. Returns the cells written. Out of
// run() and never inlined into it, as the replays are: the loop runs for each of planet's 361M
// cells, and in run(), which main() calls once, GCC kept its state in run()'s frame and divided
// by the progress interval with a div, and the loop's place moved with each change to run().
[[gnu::noinline]] static uint64_t walk_geo_index(GeoIndexReader& old_geo, CellChanges& cells,
                                                 std::array<GeoListDeltaCursor, geo_index::TABLES>& deltas,
                                                 const std::array<const RecordRemap*, geo_index::TABLES>& remaps,
                                                 const RecordRemap& no_remap, FILE* top, FILE* blocks) {
    AscendingIds& added = cells.added;
    AscendingIds& removed = cells.removed;
    std::vector<uint32_t> scratch;
    geo_index::Writer geo_out([top](const char* p, size_t n) { fwrite(p, 1, n, top); },
                              [blocks](const char* p, size_t n) { fwrite(p, 1, n, blocks); });

    auto remap = [&](std::vector<uint32_t>& ids, const RecordRemap& rm) {
        constexpr uint32_t NO2 = 0xFFFFFFFF;
        if (&rm != &no_remap) {
            // v8: an old id the replay doesn't map is a deleted record.
            size_t w = 0;
            for (uint32_t id : ids) { uint32_t n = rm[id]; if (n != NO2) ids[w++] = n; }
            ids.resize(w);
        } else {
            for (auto& id : ids) if (id < rm.size() && rm[id] != NO2) id = rm[id];
        }
        std::sort(ids.begin(), ids.end());
    };

    // A cell's lists: the old ones (none for a new cell) with their ids
    // remapped, then corrected by the diff where it sent a correction.
    // An old cell's lists are remapped where the reader gave them: its
    // next row replaces them (the reader codes each against its own copy
    // of the row before), so they aren't copied first.
    geo_index::RowLists old_lists, new_cell_lists;
    uint64_t cells_written = 0;
    auto process_cell = [&](uint64_t cid, geo_index::RowLists& lists) {
        bool any = false;
        for (size_t t = 0; t < geo_index::TABLES; t++) {
            std::vector<uint32_t>& ids = lists[t];
            if (!ids.empty()) remap(ids, *remaps[t]);
            if (deltas[t].at(cid)) deltas[t].apply(ids, scratch);
            any |= !ids.empty();
        }
        if (!any) throw std::runtime_error("Malformed patch: geo cell " + std::to_string(cid) + " left without lists");
        geo_out.add(cid, geo_index::ids_of(lists));
        cells_written++;
    };

    // Merge-walk: old cells + added cells in sorted order
    // Both are sorted by cell_id. Merge them, skip removed.
    uint64_t old_cid = 0;
    bool have_old = old_geo.next(old_cid, old_lists);
    while (have_old || !added.done()) {
        const uint64_t at_old = have_old ? old_cid : UINT64_MAX, add_cid = added.done() ? UINT64_MAX : added.front();
        if (at_old <= add_cid) {
            if (!removed.skip_to(at_old)) process_cell(at_old, old_lists);
            have_old = old_geo.next(old_cid, old_lists);
            if (!added.done() && at_old == add_cid) added.pop(); // skip duplicate add
        } else {
            for (std::vector<uint32_t>& l : new_cell_lists) l.clear();
            process_cell(add_cid, new_cell_lists);
            added.pop();
        }

        if (cells_written % 10000000 == 0 && cells_written > 0) {
            std::cerr << "    " << cells_written << " cells, " << geo_out.blocks_bytes() / 1024 / 1024
                      << "M blocks, anon=" << get_rss_anon_mb() << "M" << std::endl;
        }
    }
    removed.require_ascending();
    geo_out.finish();
    return cells_written;
}

static int run(int argc, char* argv[]) {
    if (argc < 5 || std::string(argv[3]) != "-o") {
        std::cerr << "Usage: geocoder-patch <current-dir> <patch-file> -o <output-dir> [--threads] [--file-records-max N]"
                  << std::endl;
        return 1;
    }
    std::string cur_dir = argv[1], patch_path = argv[2], out_dir = argv[4];
    // Fixed thresholds: a buffer of 128 KiB or more is its own mapping and goes back to the kernel
    // when freed (glibc's dynamic threshold otherwise moves such buffers onto the heap after the
    // first one is freed, and the heap keeps their pages), and the heap top is trimmed early.
    std::filesystem::path scratch_root, measure_against;
#ifdef __GLIBC__
    mallopt(M_MMAP_THRESHOLD, 128 << 10);
    mallopt(M_TRIM_THRESHOLD, 256 << 10);
#endif
    // The most records a merged file may hold. Lower for tests.
    uint32_t file_records_max = FILE_RECORDS_MAX;
    for (int i = 5; i < argc; i++) {
        const std::string a = argv[i];
        if (a == "--threads") {
            gcs::store().threads = true;
#ifdef __GLIBC__
            mallopt(M_ARENA_MAX, 1);  // one heap for the codec threads too
#endif
        } else if (a == "--measure-scratch" && i + 1 < argc) {
            measure_against = argv[++i];
        } else if (a == "--scratch" && i + 1 < argc) {
            scratch_root = argv[++i];
        } else if (a == "--file-records-max" && i + 1 < argc) {
            if (!u32_option(a, argv[++i], FILE_RECORDS_MAX, file_records_max)) return 1;
        } else {
            std::cerr << "Unknown option " << a << std::endl;
            return 1;
        }
    }
    ensure_dir(out_dir);
    // Output files are truncated while the current files are still
    // read as the patch base, so in-place application corrupts both.
    {
        char cur_real[PATH_MAX], out_real[PATH_MAX];
        if (realpath(cur_dir.c_str(), cur_real) && realpath(out_dir.c_str(), out_real) &&
            std::strcmp(cur_real, out_real) == 0) {
            std::cerr << "Output dir must differ from the current dir: " << out_real << std::endl;
            return 1;
        }
    }
    // The output is exactly the patch's file set, so stale files can't stay.
    if (!std::filesystem::is_empty(out_dir)) throw std::runtime_error("Output dir is not empty: " + out_dir);
    // The encoded families' old files are decoded and their new ones encoded in process: the way,
    // address, POI, place and side files.
    gcs::store().init(cur_dir, out_dir);
    stream_source_factory() = [](const std::string& p) { return gcs::store().open_source(p); };
    virtual_size_hook() = [](const std::string& dir, const std::string& name, uint64_t expected) -> bool {
        gcs::Store& s = gcs::store();
        if (dir != s.cur_dir || !s.is_encoded(name)) return false;
        s.check_old_size(name, expected);
        return true;
    };
    ScratchDir scratch("geocoder-patch", scratch_root);
    const std::string& tmpdir = scratch.path();
    std::optional<PatchScratchMeter> meter;
    if (!measure_against.empty()) meter.emplace(tmpdir, out_dir, measure_against);
    double t_start = now_ms();

    // --- Phase 1: Decompress + mmap patch ---
    std::string raw_path = tmpdir + "/patch.raw";
    if (!decompress_to_file(patch_path, raw_path)) { std::cerr << "Failed to decompress" << std::endl; return 1; }
    MappedFile patch_map = mmap_file(raw_path);
    if (!patch_map.data) { std::cerr << "Failed to mmap patch" << std::endl; return 1; }
    // Don't remove temp file yet (mmap needs backing file for page eviction under memory pressure)
    // madvise random — we access sections non-sequentially but release pages after each section
    madvise(const_cast<char*>(patch_map.data), patch_map.size, MADV_RANDOM);
    const char* P = patch_map.data;
    size_t patch_size = patch_map.size;
    std::cerr << "Patch: " << patch_size << " bytes" << std::endl;
    log_phase("Decompress", t_start);

    size_t pos = 0;
    SectionReader patch(P, patch_size, pos, "patch", PastEnd::TRUNCATED_AT);

    // Header
    if (memcmp(patch.take(8, "magic"), GCPATCH_MAGIC, 8) != 0) { std::cerr << "Bad magic" << std::endl; return 1; }
    uint32_t ver = patch.u32(); if (ver != GCPATCH_VERSION) { std::cerr << "Bad version" << std::endl; return 1; }
    patch.u32(); // flags

    // The exact file set out_dir must hold after the apply. Outputs the
    // variant does not ship (sections for files it lacks) are built in
    // scratch instead.
    const std::vector<ClientFile> client_files = parse_client_files(P, patch_size, pos);
    std::unordered_set<std::string> listed;
    for (const auto& f : client_files) {
        listed.insert(f.name);
        gcs::store().expect_out[f.name] = f.size;
    }
    gcs::store().plan_outputs();
    for (const auto& f : client_files)
        if (is_inline_client_file(f.name) && !write_file(out_dir + "/" + f.name, f.bytes, f.size))
            throw std::runtime_error("Cannot write " + f.name);
    auto out_path = [&](const std::string& name) {
        return (listed.count(name) ? out_dir : tmpdir) + "/" + name;
    };
    auto open_out = [&](const std::string& name) -> FILE* {
        if (gcs::store().is_encoded(name) && listed.count(name)) return gcs::store().open_sink(name);
        std::string p = out_path(name);
        FILE* f = fopen(p.c_str(), "wb");
        if (!f) throw std::runtime_error("Cannot write " + p);
        gcs::single_writer(f);  // one thread writes each output: no lock per fwrite
        return f;
    };

    check_old_file_sizes(P, patch_size, pos, cur_dir);

    // --- Phase 2: String rebuild ---
    // Offsets are global across the build's tiers (tier t at the sum of the
    // sizes before it), so one remap covers every tier. The dir rebuilds the
    // tiers it ships from its own old ones and derives their runs; the diff
    // sends the runs of the tiers it doesn't ship but references. The runs
    // spill to the scratch dir.
    StringRemap str_remap(tmpdir);
    std::array<StringTierPlace, STRING_TIER_COUNT> side_tiers{};
    {
        // The section is read front to back, by its parse and then by the
        // tiers' walks, each of which reads its old pool once.
        const size_t strings_at = pos;
        advise_pages(P + strings_at, patch_size - strings_at, MADV_SEQUENTIAL);
        PagesBehind patch_behind(P);
        const StringsSection strings = parse_strings_section(P, patch_size, pos);
        require_shipped_tiers_listed(strings.shipped, listed);
        for (int t = 0; t < STRING_TIER_COUNT; ++t) side_tiers[t] = strings.place(t);
        uint32_t total_added = 0, total_deleted = 0;
        uint64_t buckets_copied = 0, buckets_decoded = 0;
        load_string_remap(strings, str_remap, [&](int t) {
            const char* name = STRING_TIER_FILES[t];
            const StringTierEdit& edit = strings.edits[t];
            total_added += edit.n_added;
            total_deleted += edit.n_deleted;
            // The tier's file is FCC2 (string_files.h): the walk copies the old
            // buckets the edit leaves whole and decodes the others, and the
            // new pool is encoded as it is written, its bucket table put aside
            // in the scratch dir. Both files hash as the walk passes them.
            struct stat st;
            if (stat((cur_dir + "/" + name).c_str(), &st) != 0)
                throw std::runtime_error(std::string("Old ") + name + " is not the one the patch was made from (missing)");
            MappedFile old_file = mmap_file(cur_dir + "/" + name);
            string_files::Decoder old_pool(reinterpret_cast<const uint8_t*>(old_file.data), old_file.size,
                                           std::string("old ") + name);
            if (old_pool.raw_size() != strings.old_size(t))
                throw std::runtime_error(std::string("Old ") + name + " is not the one the patch was made from (a pool of " +
                                         std::to_string(old_pool.raw_size()) + " bytes, the patch expects " +
                                         std::to_string(strings.old_size(t)) + ")");
            advise_pages(old_file.data, old_file.size, MADV_SEQUENTIAL);
            // The body's pages and the bucket table's (after the body) go back
            // as the walk passes them; the table's from the page it starts in.
            PagesBehind old_behind(old_file.data);
            const size_t table_at = static_cast<size_t>(old_pool.table_offset());
            const size_t table_page = table_at & ~(page_size() - 1);
            PagesBehind table_behind(old_file.data + table_page);
            FILE* fp = open_out(name);
            StringTierHasher new_hash(strings.new_size(t));
            string_files::SpillWriter out(fp, tmpdir + "/" + name + ".table",
                                          [&](const uint8_t* c, size_t n, uint32_t span) { new_hash.bucket(c, n, span); });
            StringTierRebuild rebuilt = rebuild_string_tier(old_pool, edit, strings.place(t), str_remap, out.encoder(),
                                                            [&](size_t coded, size_t table) {
                                                                old_behind.passed(coded);
                                                                table_behind.passed(table_at - table_page + table);
                                                            });
            out.finish();
            rebuilt.new_hash = new_hash.finish(out.buckets(), out.raw_size());
            close_patch_outputs({{fp, name}});
            buckets_copied += rebuilt.copied;
            buckets_decoded += rebuilt.decoded;
            require_string_tier_rebuilt(rebuilt, edit, strings.place(t), name);
            unmap_file(old_file);
            patch_behind.passed(static_cast<size_t>(edit.end() - P));
        });
        gcs::trim_heap();
        std::cerr << "  Strings: +" << total_added << " -" << total_deleted << ", old buckets " << buckets_copied
                  << " copied, " << buckets_decoded << " decoded, " << str_remap.run_count() << " remap runs, "
                  << strings.pairs.size() << " moved-string pairs" << std::endl;
        // The moved strings' pairs, at the section's end, are looked up at
        // random from here on.
        advise_pages(P + strings_at, patch_size - strings_at, MADV_RANDOM);
    }
    // Release patch pages read so far (string section)
    madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
    log_phase("Strings", t_start);

    auto str_remap_lookup = [&](uint32_t old_off) { return str_remap.lookup(old_off); };

    // --- Phase 3: Merge replays (streaming output) ---
    // ID remaps: file_id → vector<uint32_t> where remap[old_idx] = new_idx
    // Old → new record ids of the replayed files the entry pipeline remaps by.
    std::unordered_map<uint32_t, RecordRemap> record_remaps;
    // The rebuilds' cell changes and per-cell corrections, read in place
    // as their walks reach them.
    CellChanges geo_cells, admin_cells, poi_cells;
    EntriesFileSections geo_deltas("geo entry delta", GEO_ENTRIES_FILES);
    EntriesFileSections cell_index_deltas("cell index delta", CELL_INDEX_ENTRIES_FILES);
    // The parent-id remap's street leg (POI_PARENT_REMAP_MARKER), read where
    // it sits: the moved street ways, which complete the street replay's
    // remap the address replay moves parent_way_id by.
    SortedTable<RemapPair> poi_street_remap;
    bool saw_parent_remap = false;  // a patch gives one
    // The old files' hashes (OLD_FILE_HASH_MARKER) by file id, which a replay checks the bytes it
    // copies undecoded by, and the records it copies them under: the POI replay the old blocks
    // and rows, a way replay the old pair's rows and node blocks, the address replay the old blobs
    // and blocks.
    std::map<uint32_t, uint64_t> old_file_hashes;
    // The hash the patch gave of an old file that the replay of `records` checks: refused without.
    auto old_hash_of = [&](PatchFileId file, const char* records) {
        const auto hash = old_file_hashes.find((uint32_t)file);
        if (hash == old_file_hashes.end())
            throw std::runtime_error(std::string("Malformed patch: ") + records + " without the old " + patch_file_names[(uint32_t)file] +
                                     "'s hash");
        return hash->second;
    };
    auto poi_remap_lookup = [](const SortedTable<RemapPair>& t, uint32_t old_id) {
        const std::optional<RemapPair> p = t.find(old_id);
        return p ? p->to : old_id;
    };
    // The section that gave the street ways' moved pairs, the parent-id
    // remap's street leg or the secondary remap: a patch gives them in one.
    const char* street_pairs_from = nullptr;
    auto take_street_pairs = [&](const char* section) {
        if (street_pairs_from)
            throw std::runtime_error(std::string("Malformed ") + section + ": street_ways.bin's moved pairs came in the " +
                                     street_pairs_from + " already");
        street_pairs_from = section;
    };
    // The files a secondary remap gave pairs for, replayed or sent unchanged:
    // a patch gives a file's pairs in one list.
    std::unordered_set<uint32_t> secondary_pairs_for;

    // Where each replayed file's merge sequence sits in the patch (v8 side
    // files replay along it).
    struct SeqRef { size_t start, size; size_t stride; };
    std::unordered_map<uint32_t, SeqRef> merge_seqs;

    // An encoded family's records and their child stream (ways and their nodes, address points
    // and their footprints, POI records and their vertices) come from one decoder and go to one
    // encoder, so the two sections replay together: each new record, then its child bytes. The
    // child section (at `at`) must follow the parent's.
    auto open_joint_child = [&](uint32_t parent_fid, FILE* parent_out, size_t at) {
        std::unique_ptr<JointChild> jc(new JointChild());
        jc->parse(P, patch_size, at, joint_child_of(parent_fid), file_records_max);
        const char* cname = patch_file_names[jc->fid];
        require_old_file_size(cur_dir, cname, jc->old_size);
        jc->old.reset(new SequentialFileReader(cur_dir + "/" + cname));
        jc->out = open_out(cname);
        jc->parent = parent_out;
        jc->name = cname;
        return jc;
    };
    // After the parent's output is closed: the child's last bytes, its checks, and the patch
    // position moves past its section.
    auto close_joint_child = [&](std::unique_ptr<JointChild>& jc, const char* parent_name) {
        jc->finish();
        close_patch_outputs({{jc->out, jc->name}});
        if (jc->written != jc->new_size)
            throw std::runtime_error(std::string("Rebuilt ") + jc->name + " does not match the new build");
        if (jc->kind == JointChild::MERGE) merge_seqs[jc->fid] = {jc->seq, jc->seq_end - jc->seq, jc->stride};
        std::cerr << "  " << jc->name << ": " << jc->written << " bytes, replayed with " << parent_name << std::endl;
        pos = jc->section_end;
        jc.reset();
    };
    // An encoded family the patch leaves unchanged, its every section COPY_OLD: its files are the
    // one encoding of their logical form (way_files.h, addr_files.h, poi_files.h, place_files.h,
    // side_blocks.h), so the new dir's are the old dir's, copied as they sit with those no section
    // names (Store::copied_files). No codec runs, and nothing is read of the files but the footers
    // their sections' old sizes were checked by. They go where the family's encoder writes: the
    // output dir when the patch lists the family, else the scratch dir. False, said, when the old
    // dir lacks one.
    auto copy_old_family = [&](const gcs::FamilyDesc& family, uint64_t old_size, const IoCounters& section_start) {
        const std::string& to = listed.count(family.today[0]) ? out_dir : tmpdir;
        for (const std::string& name : gcs::store().copied_files(family)) {
            SequentialFileReader in(SequentialFileReader::RAW, cur_dir + "/" + name);
            if (!in.is_open()) {
                std::cerr << "  ERROR: " << name << ": copy-old failed (src MISSING)" << std::endl;
                return false;
            }
            // No codec reads a copied file: one the patch gives a hash of (a family with
            // records) is held to it before a byte of it is written.
            for (const PatchFileId file : HASHED_OLD_FILES) {
                if (old_size > 0 && name == patch_file_names[static_cast<uint32_t>(file)])
                    require_old_file_hash(cur_dir, file, old_hash_of(file, family.name));
            }
            const std::string path = to + "/" + name;
            FILE* out = fopen(path.c_str(), "wb");
            if (!out) throw std::runtime_error("Cannot write " + path);
            gcs::single_writer(out);
            append_old_range(in, out, 0, in.size(), name.c_str());
            close_patch_outputs({{out, name}});
            std::cerr << "  " << name << ": unchanged (copied " << in.size() << " bytes from old) ["
                      << io_delta(section_start, get_io_counters()) << "]" << std::endl;
        }
        return true;
    };
    // The address points' section, its merge sequence at seq (one MATCH of every record for points
    // sent unchanged), with the footprints' section at child_at, through the address replay
    // (replay_addr_section). It copies old blobs undecoded, each under its old record's point, so
    // the patch must have given the hashes of the old addr_points.bin and addr_vertices.bin; and it
    // writes the family's files itself, so they count as opened and the patch lists the index, as
    // for a family copied (Store::copied_files). The patch position moves past the footprints'
    // section.
    auto replay_addresses = [&](const char* seq, size_t seq_size, size_t child_at, uint64_t old_size, uint64_t new_size, auto fix,
                                RecordRemap* remap) {
        const addr_replay::Hashes hashes{old_hash_of(PatchFileId::ADDR_POINTS, "address points"),
                                         old_hash_of(PatchFileId::ADDR_VERTICES, "address points")};
        gcs::store().copied_files(*gcs::store().family_of(addr_files::POINTS_FILE));
        const addr_replay::Result r =
            replay_addr_section(seq, seq_size, P, patch_size, child_at, cur_dir, listed.count(addr_files::POINTS_FILE) ? out_dir : tmpdir,
                                old_size, new_size, file_records_max, hashes, fix, remap);
        if (r.child.kind == ChildOps::MERGE)
            merge_seqs[(uint32_t)PatchFileId::ADDR_VERTICES] = {r.child.seq, r.child.seq_end - r.child.seq, r.child.stride};
        pos = r.child.section_end;
        madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
        gcs::trim_heap();
        return r;
    };
    // A cell changes section's lists, where they sit (the label names them in the log).
    auto read_cell_changes = [&](const char* label) {
        uint32_t na = patch.u32(), nr = patch.u32();
        patch.require(((uint64_t)na + nr) * 8, "cell changes");
        CellChanges c;
        c.added = AscendingIds(patch.take_items(na, 8, "cell changes"), na, "cell changes");
        c.removed = AscendingIds(patch.take_items(nr, 8, "cell changes"), nr, "cell changes");
        std::cerr << "  " << label << " cells: +" << na << " -" << nr << std::endl;
        return c;
    };

    bool saw_end = false;
    std::optional<RecordRemap> chain_remap;
    while (pos < patch_size) {
        uint32_t file_id = patch.u32();
        if (file_id == SECTION_END_MARKER) { saw_end = true; break; }

        // --- Metadata sections ---
        if (file_id == CELL_CHANGES_GEO_MARKER) { geo_cells = read_cell_changes("Geo"); continue; }
        if (file_id == CELL_CHANGES_ADMIN_MARKER) { admin_cells = read_cell_changes("Admin"); continue; }
        if (file_id == CELL_CHANGES_POI_MARKER) { poi_cells = read_cell_changes("POI"); continue; }
        if (file_id == GEO_ENTRY_DELTA_MARKER) {
            uint32_t fid = patch.u32(), c = patch.u32();
            geo_deltas.add(fid, scan_geo_list_deltas(P, patch_size, pos, c));
            std::cerr << "  Geo entry deltas " << fid << ": " << c << " cells" << std::endl;
            continue;
        }
        if (file_id == SECONDARY_REMAP_MARKER) {
            // Secondary matches complete the remap of a file already replayed
            // (the diff emits them after the merges), read where they sit; a
            // file sent unchanged has no remap and keeps its ids. Pairs for a
            // file the patcher keeps no remap of, and a second list with pairs
            // for a file, are refused either way.
            uint32_t nf = patch.u32();
            for (uint32_t f = 0; f < nf; f++) {
                uint32_t fid = patch.u32(), np = patch.u32();
                SortedTable<RemapPair> pairs(patch.take_items(np, sizeof(RemapPair), "secondary remap"), np, "secondary remap");
                if (np > 0) {
                    if (!is_remapped_record_file(fid))
                        throw std::runtime_error("Malformed secondary remap: pairs for " +
                                                 (fid < (uint32_t)PatchFileId::COUNT ? std::string(patch_file_names[fid])
                                                                                     : "file " + std::to_string(fid)) +
                                                 ", which has none");
                    if (!secondary_pairs_for.insert(fid).second)
                        throw std::runtime_error(std::string("Malformed secondary remap: a second one for ") + patch_file_names[fid]);
                    if (fid == (uint32_t)PatchFileId::STREET_WAYS) take_street_pairs("secondary remap");
                    auto it = record_remaps.find(fid);
                    if (it != record_remaps.end()) it->second.set_pairs(std::move(pairs));
                }
                std::cerr << "  Secondary remap " << fid << ": " << np << " pairs" << std::endl;
            }
            continue;
        }
        if (file_id == POI_PARENT_REMAP_MARKER) {
            if (saw_parent_remap) throw std::runtime_error("Malformed POI parent-id remap: a second one");
            saw_parent_remap = true;
            poi_street_remap = parse_parent_id_remap(P, patch_size, pos);
            if (!poi_street_remap.empty()) take_street_pairs("POI parent-id remap");
            std::cerr << "  POI parent-id remap: street_pairs=" << poi_street_remap.size() << std::endl;
            continue;
        }
        if (file_id == OLD_FILE_HASH_MARKER) {
            const uint32_t fid = patch.u32();
            const uint64_t hash = patch.u64();
            const std::string name = fid < (uint32_t)PatchFileId::COUNT ? std::string(patch_file_names[fid]) : "file " + std::to_string(fid);
            if (!is_hashed_old_file(fid)) throw std::runtime_error("Malformed patch: a hash of the old " + name + ", which no replay checks");
            if (!old_file_hashes.emplace(fid, hash).second) throw std::runtime_error("Malformed patch: a second hash of the old " + name);
            continue;
        }
        if (file_id == CELL_INDEX_DELTA_MARKER) {
            uint32_t fid = patch.u32();
            uint64_t n = patch.u64();
            patch.require(n, "cell index delta");
            cell_index_deltas.add(fid, {pos, static_cast<size_t>(n)});
            patch.take(n, "cell index delta");
            std::cerr << "  Cell index delta " << fid << ": " << n << " bytes" << std::endl;
            continue;
        }

        // --- Merge sequence replay (streaming) ---
        const IoCounters section_start = get_io_counters();
        auto section_io = [&] { return " [" + io_delta(section_start, get_io_counters()) + "]"; };
        uint32_t stride = patch.u32();
        uint64_t old_size = patch.u64(), new_size = patch.u64();
        // No patch sends the legacy strings.bin (file 0), nor a file for an id that names none (the geo
        // index's lists, the postcode centroid cells and entries).
        if (file_id >= (uint32_t)PatchFileId::COUNT || names_no_file(file_id)) {
            std::cerr << "Unknown file " << file_id << std::endl;
            return 1;
        }
        const char* fname = patch_file_names[file_id];
        require_old_file_size(cur_dir, fname, old_size);

        if (stride == CHAIN_DELTA_STRIDE) {
            const auto id = static_cast<PatchFileId>(file_id);
            const bool dict = id == PatchFileId::SEARCH_CHAINS;
            if (!dict && std::find(std::begin(CHAIN_COLUMNS), std::end(CHAIN_COLUMNS), id) == std::end(CHAIN_COLUMNS))
                throw std::runtime_error(std::string("Malformed record stride: ") + fname);
            FILE* out = open_out(fname);
            if (dict) {
                auto old = mmap_file(cur_dir + "/" + fname);
                if (old.size != old_size) throw std::runtime_error("Cannot read old chain dictionary");
                // Request the physical prefixes together. Otherwise footer and block reads
                // split a small chain directory into many tiny I/Os on a cold device.
                if (old.size) advise_pages(old.data, std::min(old.size, CHAIN_READ_AHEAD_BYTES), MADV_WILLNEED);
                for (const auto col : CHAIN_COLUMNS) {
                    const char* name = patch_file_names[static_cast<uint32_t>(col)];
                    if (!listed.count(name)) continue;
                    int fd = open((cur_dir + "/" + name).c_str(), O_RDONLY);
                    if (fd < 0) continue;
#ifdef POSIX_FADV_WILLNEED
                    posix_fadvise(fd, 0, CHAIN_READ_AHEAD_BYTES, POSIX_FADV_WILLNEED);
#endif
                    close(fd);
                }
                chain_replay::dictionary(patch, old, new_size, out, tmpdir, chain_remap, file_records_max);
                unmap_file(old);
            } else {
                SequentialFileReader old(cur_dir + "/" + fname);
                chain_replay::column(patch, old, new_size, out, chain_remap, file_records_max);
            }
            close_patch_outputs({{out, fname}});
            continue;
        }
        if (stride == 0) {
            // Full replacement — write directly from patch mmap
            uint32_t nf = patch.u32(); (void)nf; uint64_t ds = patch.u64();
            const char* data = patch.take(ds, "full replacement");
            if (gcs::store().is_encoded(fname) && joint_child_of(file_id) != UINT32_MAX)
                throw std::runtime_error(std::string("Encoded family: a full replacement of ") + fname + " is not replayed with its child yet");
            if (gcs::store().is_encoded(fname)) {
                FILE* f = open_out(fname);
                fwrite(data, 1, ds, f);
                close_patch_outputs({{f, fname}});
            } else if (!write_file(out_path(fname), data, ds)) throw std::runtime_error(std::string("Cannot write ") + fname);
            std::cerr << "  " << fname << ": full replace " << ds << " bytes" << std::endl;
            continue;
        }
        if (stride == COPY_OLD_STRIDE) {
            // Unchanged file: the diff verified old==new and emitted no
            // data. Reproduce by copying the old (current) file verbatim.
            uint32_t nf = patch.u32(); (void)nf; patch.take(patch.u64(), "copy-old payload"); // empty
            require_copy_old_sizes(fname, old_size, new_size);
            // An encoded family is unchanged when this section is all of it (a side file, the place
            // files), or its parent's with the child's, the next one, COPY_OLD too.
            if (const gcs::FamilyDesc* family = gcs::store().family_of(fname)) {
                bool unchanged = family->today.size() == 1;
                size_t family_end = pos;
                if (const uint32_t child_fid = joint_child_of(file_id); child_fid != UINT32_MAX) {
                    ChildOps child(static_cast<PatchFileId>(child_fid), joint_child_stride(child_fid));
                    child.parse(P, patch_size, pos, file_records_max);
                    if (child.kind == ChildOps::COPY_OLD) {
                        require_old_file_size(cur_dir, child.name, child.old_size);
                        unchanged = true;
                        family_end = child.section_end;
                    }
                }
                if (unchanged) {
                    if (!copy_old_family(*family, old_size, section_start)) return 1;
                    pos = family_end;
                    continue;
                }
            }
            // An unchanged parent of a way pair whose nodes change: one MATCH of every way, replayed on
            // the pair's files as they sit (way_replay.h).
            if (const way_files::Kind* kind = old_size > 0 ? way_replay::kind_of(file_id) : nullptr) {
                char every_way[5] = {static_cast<char>(OP_MATCH_RUN)};
                const uint32_t ways = static_cast<uint32_t>(old_size / kind->stride);
                memcpy(every_way + 1, &ways, 4);
                OffsetFixupReader no_fixups(nullptr, 0, 0, nullptr, 0, 0);
                StringFixupReader no_string_fixups(nullptr, 0, 0);
                std::vector<size_t> no_hints;
                const way_replay::Result r =
                    replay_way_section(*kind, every_way, sizeof every_way, P, patch_size, pos, cur_dir, listed.count(fname) ? out_dir : tmpdir,
                                       old_size, new_size, file_records_max, old_file_hashes, false, no_fixups, no_string_fixups,
                                       str_remap, {}, no_hints, nullptr);
                if (r.child.kind == ChildOps::MERGE) merge_seqs[r.child.fid] = {r.child.seq, r.child.seq_end - r.child.seq, r.child.stride};
                pos = r.child.section_end;
                std::cerr << "  " << fname << ": unchanged (copied " << r.ways_bytes << " bytes from old)" << section_io() << std::endl;
                madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
                gcs::trim_heap();
                continue;
            }
            // Address points sent unchanged over footprints that change: the address replay, every
            // record a MATCH as it is.
            if (file_id == (uint32_t)PatchFileId::ADDR_POINTS && old_size > 0) {
                char every_record[5] = {(char)OP_MATCH_RUN};
                const uint32_t n_records = static_cast<uint32_t>(old_size / ADDR_POINT_STRIDE);
                memcpy(every_record + 1, &n_records, 4);
                replay_addresses(every_record, sizeof every_record, pos, old_size, new_size,
                                 [](uint8_t*, uint64_t, uint32_t, uint64_t, uint32_t) {}, nullptr);
                std::cerr << "  " << fname << ": unchanged (" << old_size << " bytes, replayed with addr_vertices.bin)" << section_io()
                          << std::endl;
                continue;
            }
            SequentialFileReader in(cur_dir + "/" + fname);
            if (!in.is_open()) {
                // The diff only emits COPY_OLD for a file that existed (and was
                // byte-identical) at diff time, so a missing source here is a
                // real error — surface it loudly instead of silently writing a
                // truncated/empty file and logging a false success.
                std::cerr << "  ERROR: " << fname << ": copy-old failed (src MISSING)" << std::endl;
                return 1;
            }
            FILE* out = open_out(fname);
            if (gcs::store().is_encoded(fname) && joint_child_of(file_id) != UINT32_MAX) {
                // An unchanged parent of an encoded family whose child section changes the child:
                // one MATCH of every record, each followed by its child bytes.
                const size_t rs = joint_parent_stride(file_id);
                if (in.size() % rs) throw std::runtime_error(std::string("Old ") + fname + " is not whole records");
                // POI records sent unchanged over blocks that change: both old files are held
                // to their hashes before the codecs use a byte of them.
                if (file_id == (uint32_t)PatchFileId::POI_RECORDS && old_size > 0) {
                    for (const PatchFileId file : {PatchFileId::POI_RECORDS, PatchFileId::POI_VERTICES})
                        require_old_file_hash(cur_dir, file, old_hash_of(file, "POI records"));
                }
                std::unique_ptr<JointChild> jc = open_joint_child(file_id, out, pos);
                for (uint64_t off = 0; off < in.size(); off += rs) {
                    jc->hint();
                    const char* rec = in.at(off, rs);
                    jc->before_parent_write(out, rs);
                    fwrite(rec, 1, rs, out);
                    jc->produce(child_bytes_of(file_id, rec, *jc));
                }
                close_patch_outputs({{out, fname}});
                std::cerr << "  " << fname << ": unchanged (copied " << in.size() << " bytes from old)" << section_io() << std::endl;
                close_joint_child(jc, fname);
                continue;
            }
            append_old_range(in, out, 0, in.size(), fname);
            close_patch_outputs({{out, fname}});
            const uint64_t written = in.size();
            std::cerr << "  " << fname << ": unchanged (copied " << written
                      << " bytes from old)" << section_io() << std::endl;
            continue;
        }
        if (stride == PARALLEL_DELTA_STRIDE || stride == DETACHED_PARALLEL_STRIDE) {
            // v8 side file: the parent's merge replayed at one value per
            // record, then the changed values (see PARALLEL_DELTA_STRIDE).
            uint32_t parent_fid = patch.u32(), value_stride = patch.u32(), remap_kind = patch.u32();
            check_parallel_delta_header(file_id, parent_fid, value_stride, remap_kind);
            const bool detached = stride == DETACHED_PARALLEL_STRIDE;
            uint32_t n_runs = 0;
            const char* runs = nullptr;
            if (detached) {
                if (file_id != static_cast<uint32_t>(PatchFileId::PLACE_TAGS) && file_id != static_cast<uint32_t>(PatchFileId::POI_TAGS))
                    throw std::runtime_error("Detached parallel delta requires a place or POI tag column");
                n_runs = patch.u32();
                runs = patch.take_items(n_runs, DETACHED_RUN_BYTES, "detached parallel runs");
            }
            uint32_t n_ins = patch.u32();
            const char* ins = patch.take_items(n_ins, 4, "parallel values");
            uint32_t n_changes = patch.u32();
            const char* changes = patch.take_items(n_changes, 8, "parallel changes");
            constexpr uint32_t NO_DATA_VAL = 0xFFFFFFFFu;
            auto remap_value = [&](uint32_t v) -> uint32_t {
                return remap_side_value(static_cast<PatchFileId>(file_id), v, remap_kind, side_tiers, str_remap_lookup);
            };
            SequentialFileReader old(cur_dir + "/" + std::string(fname));
            FILE* out = open_out(fname);
            std::vector<uint32_t> buf;
            buf.reserve(1 << 14);  // 64 KiB
            uint64_t ni = 0, oi = 0;
            uint32_t ci = 0, ii = 0;
            uint32_t next_change = n_changes ? 0 : NO_DATA_VAL;
            if (n_changes) memcpy(&next_change, changes, 4);
            auto put = [&](uint32_t v) {
                if (ni == next_change && ci < n_changes) {
                    memcpy(&v, changes + (size_t)ci * 8 + 4, 4);
                    ci++;
                    next_change = NO_DATA_VAL;
                    if (ci < n_changes) memcpy(&next_change, changes + (size_t)ci * 8, 4);
                }
                buf.push_back(v);
                ni++;
                if (buf.size() == buf.capacity()) { fwrite(buf.data(), 4, buf.size(), out); buf.clear(); }
            };
            auto walk = [&](uint8_t op, uint32_t count) {
                if (op == OP_MATCH_RUN || op == OP_REPLACE_RUN) {
                    if ((oi + count) * 4 > old.size()) throw std::runtime_error("Malformed parallel delta");
                    for (uint32_t k = 0; k < count; k++) {
                        uint32_t v; memcpy(&v, old.at((oi + k) * 4, 4), 4);
                        put(remap_value(v));
                    }
                    oi += count;
                } else if (op == OP_INSERT_RUN) {
                    if ((uint64_t)ii + count > n_ins) throw std::runtime_error("Malformed parallel delta");
                    for (uint32_t k = 0; k < count; k++) { uint32_t v; memcpy(&v, ins + (size_t)(ii + k) * 4, 4); put(v); }
                    ii += count;
                } else if (op == OP_DELETE_RUN) {
                    oi += count;
                } else {
                    throw std::runtime_error("Malformed parallel delta");
                }
            };
            auto sit = merge_seqs.find(parent_fid);
            if (detached) {
                for (uint32_t i = 0; i < n_runs; ++i, runs += DETACHED_RUN_BYTES) {
                    const uint8_t op = static_cast<uint8_t>(runs[0]);
                    uint32_t count;
                    memcpy(&count, runs + 1, sizeof(count));
                    if (!count || (op != OP_MATCH_RUN && op != OP_INSERT_RUN && op != OP_DELETE_RUN) ||
                        (op != OP_INSERT_RUN && oi + count > old_size / value_stride) ||
                        (op != OP_DELETE_RUN && ni + count > new_size / value_stride))
                        throw std::runtime_error("Malformed detached parallel run");
                    walk(op, count);
                }
                if (oi * value_stride != old_size)
                    throw std::runtime_error("Detached parallel delta does not consume the old column");
            } else if (sit == merge_seqs.end()) {
                walk(OP_MATCH_RUN, static_cast<uint32_t>(new_size / 4));  // parent sent unchanged
            } else {
                size_t q = sit->second.start, qend = q + sit->second.size;
                while (q < qend) {
                    uint8_t op = P[q++];
                    uint32_t count; memcpy(&count, P + q, 4); q += 4;
                    if (op == OP_INSERT_RUN || op == OP_REPLACE_RUN) q += (size_t)count * sit->second.stride;
                    walk(op, count);
                }
            }
            if (!buf.empty()) fwrite(buf.data(), 4, buf.size(), out);
            close_patch_outputs({{out, fname}});
            if (ni * 4 != new_size || ci != n_changes || ii != n_ins)
                throw std::runtime_error(std::string("Parallel delta does not match the new build: ") + fname);
            log_rewinds(old);
            std::cerr << "  " << fname << ": parallel delta along " << patch_file_names[parent_fid] << ", "
                      << n_ins << " inserted, " << n_changes << " changes (" << new_size << " bytes)" << section_io() << std::endl;
            continue;
        }
        if (stride == SPARSE_DELTA_STRIDE) {
            // SPARSE_DELTA: position-keyed delta. Format already decoded
            // old_size + new_size above; next fields are value_stride,
            // remap_kind, n_changes, then the (pos, value) pairs.
            uint32_t value_stride = patch.u32();
            uint32_t remap_kind = patch.u32();
            uint32_t n_changes = patch.u32();
            check_sparse_delta_header(file_id, value_stride, remap_kind);
            // Whole records only: a change writes its record whole, so one in
            // a part record would write past the file.
            if (new_size % value_stride) throw std::runtime_error("Malformed sparse delta");
            const size_t change_size = 4 + value_stride;
            const char* changes = patch.take_items(n_changes, change_size, "sparse changes");

            // OLD bytes with the same remap the diff applied before computing
            // the delta, then each (pos, value) pair overwritten, give NEW.
            // Streamed through a 1 MiB buffer (the changes come sorted by
            // position): holding the whole file cost ~700 MiB of client
            // memory for planet addr_postcodes.
            SequentialFileReader old(cur_dir + "/" + std::string(fname));
            const size_t copy_n = std::min<uint64_t>({old_size, new_size, old.size()});
            const auto id = static_cast<PatchFileId>(file_id);
            auto remap_value = [&](uint32_t v) { return remap_side_value(id, v, remap_kind, side_tiers, str_remap_lookup); };
            const bool remapped = remap_kind == 2 && (!str_remap.empty() || tag_tier_of(id) >= 0);

            FILE* out = open_out(fname);
            constexpr size_t CHUNK = 64 << 10;  // a multiple of the value stride
            std::vector<char> buf(CHUNK);
            uint32_t ci = 0;
            uint64_t prev_pos = 0;
            for (size_t at = 0; at < (size_t)new_size; at += CHUNK) {
                size_t n = std::min(CHUNK, (size_t)new_size - at);
                size_t from_old = at < copy_n ? std::min(n, copy_n - at) : 0;
                old.read(at, buf.data(), from_old);
                if (from_old < n) memset(buf.data() + from_old, 0, n - from_old);
                if (remapped) {
                    for (size_t r = 0; r + value_stride <= from_old; r += value_stride) {
                        uint32_t v; memcpy(&v, buf.data() + r, 4);
                        uint32_t nv = remap_value(v);
                        if (nv != v) memcpy(buf.data() + r, &nv, 4);
                    }
                }
                for (; ci < n_changes; ci++) {
                    uint32_t arr_pos; memcpy(&arr_pos, changes + (size_t)ci * change_size, 4);
                    if (ci > 0 && arr_pos <= prev_pos) throw std::runtime_error("Malformed sparse delta");
                    size_t byte_off = (size_t)arr_pos * value_stride;
                    if (byte_off >= at + n) break;
                    prev_pos = arr_pos;
                    memcpy(buf.data() + (byte_off - at), changes + (size_t)ci * change_size + 4, value_stride);
                }
                fwrite(buf.data(), 1, n, out);
            }
            close_patch_outputs({{out, fname}});
            if (ci != n_changes) throw std::runtime_error(std::string("Malformed sparse delta: changes past the end of ") + fname);

            std::cerr << "  " << fname << ": sparse delta " << n_changes
                      << " changes (" << new_size << " bytes)" << section_io() << std::endl;
            continue;
        }

        // The record buffer below is sized by it.
        if (stride > MAX_RECORD_STRIDE) throw std::runtime_error(std::string("Malformed record stride: ") + fname);
        size_t actual_stride = stride;
        require_merge_records(fname, old_size, new_size, actual_stride, file_records_max);
        // The old postcode grid is held to its hash before its runs are replayed: one of other
        // postcodes, as many runs, decodes as well as the one the patch was made from, and its
        // MATCH runs would go to the new grid. So are the postal cities, of their names.
        if (file_id == (uint32_t)PatchFileId::POSTCODE_GRID && old_size > 0)
            require_old_file_hash(cur_dir, PatchFileId::POSTCODE_GRID, old_hash_of(PatchFileId::POSTCODE_GRID, "the postcode grid's runs"));
        if (file_id == (uint32_t)PatchFileId::POSTAL_CITIES && old_size > 0)
            require_old_file_hash(cur_dir, PatchFileId::POSTAL_CITIES, old_hash_of(PatchFileId::POSTAL_CITIES, "the postal cities' rows"));

        // Records with string offset fields are rewritten one at a time.
        const std::vector<size_t> string_fields = string_field_offsets(static_cast<PatchFileId>(file_id));
        for (size_t off : string_fields)
            if (off + 4 > actual_stride) throw std::runtime_error(std::string("Malformed record stride: ") + fname);
        // An encoded family's parent replays with its child stream (open_joint_child): its records go
        // to the encoder whole, and each sizes its child bytes from fields up to its last byte (an
        // address's vertex_count at 24), so its merge is at its records' stride, with records or
        // without. A parent without records, old or new, has no child bytes to replay with it: the
        // diff sends an empty addr_points.bin's addr_vertices.bin later, as a section of its own.
        const bool family_parent = gcs::store().is_encoded(fname) && joint_child_of(file_id) != UINT32_MAX;
        if (family_parent && actual_stride != joint_parent_stride(file_id))
            throw std::runtime_error(std::string("Malformed record stride: ") + fname);
        const bool joint = family_parent && (old_size || new_size);
        bool needs_remap = !string_fields.empty();

        // Offset fixups, decoded lazily during merge replay (zero allocation).
        uint32_t n_fixup_runs = patch.u32(), n_fixup_values = patch.u32();
        uint32_t fixup_runs_size = patch.u32(), fixup_values_size = patch.u32();
        const char* fixup_runs = patch.take(fixup_runs_size, "fixup runs");
        const char* fixup_values = patch.take(fixup_values_size, "fixup values");
        OffsetFixupReader fixups(fixup_runs, fixup_runs_size, n_fixup_runs,
                                 fixup_values, fixup_values_size, n_fixup_values);
        const bool has_fixups = n_fixup_runs > 0 || n_fixup_values > 0;
        // node_offset / vertex_offset: byte 0 for most types, byte 8 for POI
        // records, byte 20 for AddrPoint (after lat/lng/hn_id/st_id/pw_id).
        const size_t fixup_off =
            (file_id == (uint32_t)PatchFileId::POI_RECORDS) ? POI_RECORD_VERTEX_OFFSET_OFF :
            (file_id == (uint32_t)PatchFileId::ADDR_POINTS)  ? ADDR_POINT_VERTEX_OFFSET_OFF : (size_t)0;
        if (has_fixups && fixup_off + 4 > actual_stride) throw std::runtime_error("Malformed offset fixups");
        // String fixups: the new values of the MATCH records' string fields
        // that hold a string the strings section moved without a pair, read
        // in record order (a slot per string field).
        const uint32_t n_string_fixups = patch.u32(), string_fixups_size = patch.u32();
        StringFixupReader string_fixups(patch.take(string_fixups_size, "string fixups"), string_fixups_size, n_string_fixups);

        std::vector<size_t> remap_offs;
        if (!str_remap.empty() || n_string_fixups > 0) remap_offs = string_fields;
        // A run hint per field: a field whose offsets ascend in record order
        // (POI names, the POI tier's order) mostly skips the run search.
        std::vector<size_t> remap_hints(remap_offs.size(), 0);

        // A way pair's records and their nodes replay on the pair's files as they sit
        // (way_replay.h): a group of ways whose nodes the day leaves whole is copied, the rest
        // decoded and encoded again.
        if (const way_files::Kind* kind = joint && old_size > 0 ? way_replay::kind_of(file_id) : nullptr) {
            const uint64_t seq_size = patch.u64();
            patch.require(seq_size, "merge sequence");
            const size_t seq_at = pos;
            merge_seqs[file_id] = {seq_at, (size_t)seq_size, actual_stride};
            const uint64_t n_old_records = old_size / actual_stride;
            const bool track = is_remapped_record_file(file_id);
            RecordRemap remap(track ? static_cast<uint32_t>(n_old_records) : 0, tmpdir);
            const way_replay::Result r =
                replay_way_section(*kind, P + seq_at, (size_t)seq_size, P, patch_size, seq_at + (size_t)seq_size, cur_dir,
                                   listed.count(fname) ? out_dir : tmpdir, old_size, new_size, file_records_max, old_file_hashes,
                                   has_fixups, fixups, string_fixups, str_remap, remap_offs, remap_hints, track ? &remap : nullptr);
            fixups.finish(n_old_records);
            string_fixups.finish();
            if (r.child.kind == ChildOps::MERGE) merge_seqs[r.child.fid] = {r.child.seq, r.child.seq_end - r.child.seq, r.child.stride};
            pos = r.child.section_end;
            if (track) remap.finish_runs();
            // The moved ways' pairs (parent-id remap, street leg) complete the street remap the
            // address replay reads.
            if (track && file_id == (uint32_t)PatchFileId::STREET_WAYS) remap.set_pairs(poi_street_remap);
            const std::string fixed_strings =
                n_string_fixups > 0 ? ", " + std::to_string(n_string_fixups) + " string fixups" : std::string();
            std::cerr << "  " << fname << ": " << r.ways_bytes << " bytes (remap of " << n_old_records << " records, "
                      << remap.run_count() << " runs" << fixed_strings << ")" << section_io() << std::endl;
            if (track) record_remaps[file_id] = std::move(remap);
            madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
            gcs::trim_heap();
            continue;
        }

        // The address points and their footprints replay on the address files as they sit
        // (addr_replay.h): a blob the day leaves whole is copied, the rest encoded again.
        if (joint && file_id == (uint32_t)PatchFileId::ADDR_POINTS && old_size > 0) {
            const uint64_t seq_size = patch.u64();
            patch.require(seq_size, "merge sequence");
            merge_seqs[file_id] = {pos, (size_t)seq_size, actual_stride};
            const uint64_t n_old_records = old_size / actual_stride;
            RecordRemap remap(static_cast<uint32_t>(n_old_records), tmpdir);
            // v8: parent_way_id moves by the street replay's remap (MATCH / REPLACE runs plus the
            // parent-id remap's moved pairs).
            const auto street = record_remaps.find((uint32_t)PatchFileId::STREET_WAYS);
            const addr_replay::Result r = replay_addresses(
                P + pos, (size_t)seq_size, pos + (size_t)seq_size, old_size, new_size,
                addr_replay::FieldMoves{has_fixups, fixups, string_fixups, str_remap, remap_offs, remap_hints,
                                        street == record_remaps.end() ? nullptr : &street->second, poi_street_remap},
                &remap);
            fixups.finish(n_old_records);
            string_fixups.finish();
            remap.finish_runs();
            const std::string fixed_strings =
                n_string_fixups > 0 ? ", " + std::to_string(n_string_fixups) + " string fixups" : std::string();
            std::cerr << "  " << fname << ": " << r.records_bytes << " bytes (remap of " << n_old_records << " records, "
                      << remap.run_count() << " runs" << fixed_strings << ")" << section_io() << std::endl;
            record_remaps[file_id] = std::move(remap);
            continue;
        }

        // The POI records and their blocks replay on R2 + V2 as they sit (poi_replay.h): a block
        // the day leaves whole is copied, the rest decoded and encoded again.
        if (joint && file_id == (uint32_t)PatchFileId::POI_RECORDS && old_size > 0) {
            const poi_replay::Hashes hashes{old_hash_of(PatchFileId::POI_RECORDS, "POI records"),
                                            old_hash_of(PatchFileId::POI_VERTICES, "POI records")};
            const uint64_t seq_size = patch.u64();
            patch.require(seq_size, "merge sequence");
            const size_t seq_at = pos, seq_end = pos + seq_size;
            merge_seqs[file_id] = {seq_at, (size_t)seq_size, actual_stride};
            const uint64_t n_old_records = old_size / actual_stride;
            const bool track = is_remapped_record_file(file_id);
            RecordRemap remap(track ? static_cast<uint32_t>(n_old_records) : 0, tmpdir);
            const poi_replay::Result r = replay_poi_section(
                P, patch_size, seq_at, seq_end, cur_dir, listed.count(fname) ? out_dir : tmpdir, old_size, new_size,
                file_records_max, hashes, has_fixups, fixup_off, fixups, string_fixups, str_remap, remap_offs,
                remap_hints, track ? &remap : nullptr);
            fixups.finish(n_old_records);
            string_fixups.finish();
            if (r.child.kind == ChildOps::MERGE)
                merge_seqs[(uint32_t)PatchFileId::POI_VERTICES] = {r.child.seq, r.child.seq_end - r.child.seq, r.child.stride};
            pos = r.child.section_end;
            if (track) remap.finish_runs();
            const std::string fixed_strings =
                n_string_fixups > 0 ? ", " + std::to_string(n_string_fixups) + " string fixups" : std::string();
            std::cerr << "  " << fname << ": " << r.records_bytes << " bytes (remap of " << n_old_records << " records, "
                      << remap.run_count() << " runs" << fixed_strings << ")" << section_io() << std::endl;
            if (track) record_remaps[file_id] = std::move(remap);
            madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
            gcs::trim_heap();
            continue;
        }

        // The old file, read front to back (DELETE runs skip forward).
        SequentialFileReader old(cur_dir + "/" + std::string(fname));
        size_t n_old_records = old.size() / actual_stride;

        // Replay merge sequence — stream output, apply remap/fixups per-record inline
        uint64_t seq_size = patch.u64();
        patch.require(seq_size, "merge sequence");
        size_t seq_end = pos + seq_size;
        merge_seqs[file_id] = {pos, (size_t)seq_size, actual_stride};
        FILE* outf = open_out(fname);

        std::unique_ptr<JointChild> jc;
        if (joint) jc = open_joint_child(file_id, outf, seq_end);
        auto child_bytes = [&](const char* rec) { return child_bytes_of(file_id, rec, *jc); };
        auto write_literal_run = [&](const char* data, uint32_t count) {
            if (!jc) {
                fwrite(data, actual_stride, count, outf);
                return;
            }
            const auto unit = file_id == uint32_t(PatchFileId::POI_RECORDS)
                              ? poi_files::patch_vertex_unit(jc->old_size, jc->new_size) : 1;
            for (uint32_t k = 0; k < count; ++k) {
                const char* rec = data + size_t(k) * actual_stride;
                uint8_t bytes[poi_files::LOGICAL_STRIDE];
                if (unit != 1) {
                    memcpy(bytes, rec, sizeof(bytes));
                    auto* offset = bytes + poi_files::OFF_VERTEX_OFFSET;
                    poi_files::wr32(offset, poi_files::byte_offset_of_patch_vertex(poi_files::rd32(offset), unit));
                    rec = reinterpret_cast<const char*>(bytes);
                }
                jc->before_parent_write(outf, actual_stride);
                fwrite(rec, 1, actual_stride, outf);
                jc->produce(child_bytes(rec));
            }
        };

        // Record the old → new record ids of the files whose remap the entry
        // pipeline reads back (geo and POI indexes).
        const bool track = is_remapped_record_file(file_id);
        RecordRemap remap(track ? static_cast<uint32_t>(n_old_records) : 0, tmpdir);
        // v8: addresses' parent_way_id moves by the street replay's remap
        // (MATCH / REPLACE runs plus the parent-id remap's moved pairs).
        const RecordRemap* street_rm = nullptr;
        if (file_id == (uint32_t)PatchFileId::ADDR_POINTS) {
            auto it = record_remaps.find((uint32_t)PatchFileId::STREET_WAYS);
            if (it != record_remaps.end()) street_rm = &it->second;
        }
        size_t street_hint = 0;

        // Per-record buffer for applying remap/fixups inline (avoid copying entire file)
        std::vector<char> rec_buf(actual_stride);
        // A MATCH run's records, rewritten one at a time, gather in batch and go out in one fwrite per
        // RECORD_BATCH_BYTES. A joint parent's records go out one by one: its child's replay keys off
        // the parent's buffered bytes.
        std::vector<char> batch;
        size_t batched = 0;
        auto flush_batch = [&] {
            if (batched) fwrite(batch.data(), 1, batched, outf);
            batched = 0;
        };
        auto write_record = [&](const char* rec) {
            if (jc) {
                jc->before_parent_write(outf, actual_stride);
                fwrite(rec, 1, actual_stride, outf);
                jc->produce(child_bytes(rec));
                return;
            }
            if (batch.empty()) batch.resize(RECORD_BATCH_BYTES);
            memcpy(batch.data() + batched, rec, actual_stride);
            batched += actual_stride;
            if (batched + actual_stride > batch.size()) flush_batch();
        };

        size_t old_rec = 0, new_rec = 0;
        uint64_t old_bytes = 0, written = 0;
        while (pos < seq_end) {
            if (pos + 5 > seq_end) throw std::runtime_error(std::string("Malformed merge sequence: ") + fname);
            uint8_t op = P[pos++];
            uint32_t count; memcpy(&count, P+pos, 4); pos += 4;
            if (op == OP_MATCH_RUN) {
                // Fast path: files with no per-record transform (the
                // *_vertices byte streams, street_nodes / interp_nodes)
                // copy the whole run from old at once. The record loop
                // below costs one fwrite per record: one per byte of
                // planet/full's 3.4 GiB addr_vertices, one per node of its
                // 600M street_nodes.
                // Every record of the run is an old one, whole range checked before any is written
                // (in 64 bits: a 32-bit size_t wraps count * stride into a run that fits).
                const auto run = old_bytes <= old.size() ? checked_size<uint64_t>(0, count, actual_stride, old.size() - old_bytes)
                                                         : std::nullopt;
                if (!run)
                    throw std::runtime_error(std::string("Malformed merge sequence: ") + fname + " (a MATCH run past the old file)");
                const uint64_t run_bytes = *run;
                if (!jc && !needs_remap && remap_offs.empty() && !has_fixups) {
                    append_old_range(old, outf, old_bytes, run_bytes, fname);
                    written += run_bytes;
                    old_rec += count; new_rec += count; old_bytes += run_bytes;
                    continue;
                }
                // The offset fixups reach the run's records below the last u32 record index
                // (OffsetFixupReader::reach); any past it, in a file of more than 0xFFFFFFFF records,
                // keep their offsets. Checked once per run, not per record: the records go through the
                // loop below in at most two parts, those the fixups reach with them, the rest without.
                const uint32_t reached = has_fixups ? OffsetFixupReader::reach(old_rec, count) : 0;
                for (uint32_t k = 0; k < count;) {
                    const bool fix = k < reached;
                    const uint32_t part_end = fix ? reached : count;
                    for (; k < part_end; k++) {
                        const uint64_t rec_off = old_bytes + uint64_t(k) * actual_stride;
                        if (jc) jc->hint();
                        const char* rec = old.at(rec_off, actual_stride);

                        bool modified = false;
                        // Check if this record needs any modification
                        if (!remap_offs.empty()) modified = true;
                        // AddrPoint parent_way_id (byte 16) shifts with street id-space.
                        if (file_id == (uint32_t)PatchFileId::ADDR_POINTS &&
                            actual_stride >= 20 && (street_rm || !poi_street_remap.empty()))
                            modified = true;
                        uint32_t old_off = 0, new_off = 0;
                        if (fix) {
                            memcpy(&old_off, rec + fixup_off, 4);
                            new_off = fixups.apply(static_cast<uint32_t>(old_rec + k), old_off);
                        }
                        bool has_fixup = new_off != old_off;
                        if (has_fixup) modified = true;

                        if (modified) {
                            memcpy(rec_buf.data(), rec, actual_stride);
                            // Apply string remap, or the field's string fixup
                            const uint64_t slot = uint64_t(old_rec + k) * remap_offs.size();
                            for (size_t f = 0; f < remap_offs.size(); f++) {
                                const size_t off = remap_offs[f];
                                uint32_t v; memcpy(&v, rec_buf.data() + off, 4);
                                uint32_t nv = string_fixups.fixes(slot + f) ? string_fixups.take() : str_remap.lookup(v, remap_hints[f]);
                                if (nv != v) memcpy(rec_buf.data() + off, &nv, 4);
                            }
                            // AddrPoint parent_way_id at byte 16 (20+ stride).
                            if (file_id == (uint32_t)PatchFileId::ADDR_POINTS &&
                                actual_stride >= 20 && (street_rm || !poi_street_remap.empty())) {
                                constexpr uint32_t NO_DATA = 0xFFFFFFFFu;
                                uint32_t pw; memcpy(&pw, rec_buf.data() + ADDR_POINT_PARENT_WAY_ID_OFF, 4);
                                if (pw != NO_DATA) {
                                    uint32_t npw;
                                    if (street_rm) {
                                        npw = street_rm->lookup(pw, street_hint);
                                        if (npw == RecordRemap::NONE) npw = pw;
                                    } else {
                                        npw = poi_remap_lookup(poi_street_remap, pw);
                                    }
                                    if (npw != pw) memcpy(rec_buf.data() + ADDR_POINT_PARENT_WAY_ID_OFF, &npw, 4);
                                }
                            }
                            if (has_fixup) memcpy(rec_buf.data() + fixup_off, &new_off, 4);
                            write_record(rec_buf.data());
                        } else {
                            write_record(rec);  // no modification needed: the record as read
                        }
                    }
                }
                flush_batch();
                if (track) remap.add_match(static_cast<uint32_t>(old_rec), static_cast<uint32_t>(new_rec), count);
                written += run_bytes;
                old_rec += count; new_rec += count; old_bytes += run_bytes;
            } else if (op == OP_INSERT_RUN) {
                const auto run = checked_size(0, count, actual_stride, seq_end - pos);
                if (!run) throw std::runtime_error(std::string("Malformed merge sequence: ") + fname);
                const size_t bytes = *run;
                write_literal_run(P + pos, count);
                written += bytes; pos += bytes; new_rec += count;
            } else if (op == OP_DELETE_RUN) {
                old_rec += count; old_bytes += uint64_t(count) * actual_stride;
                old.skip_to(old_bytes);  // an encoded family's decoder drops them
            } else if (op == OP_REPLACE_RUN) {
                // Same entities, new bytes: written like an INSERT, mapped like a MATCH.
                const auto run = checked_size(0, count, actual_stride, seq_end - pos);
                if (!run) throw std::runtime_error(std::string("Malformed merge sequence: ") + fname);
                const size_t bytes = *run;
                // The old records are never read: an encoded family's decoder drops them as the
                // children's MATCH reads below make it produce them.
                old.skip_to(old_bytes + bytes);
                write_literal_run(P + pos, count);
                if (track) remap.add_match(static_cast<uint32_t>(old_rec), static_cast<uint32_t>(new_rec), count);
                written += bytes; pos += bytes;
                old_rec += count; new_rec += count; old_bytes += bytes;
            } else {
                throw std::runtime_error(std::string("Malformed merge sequence: ") + fname);
            }
        }
        fixups.finish(n_old_records);
        string_fixups.finish();
        close_patch_outputs({{outf, fname}});
        log_rewinds(old);
        if (jc) close_joint_child(jc, fname);

        if (track) remap.finish_runs();
        // The moved ways' pairs (parent-id remap, street leg) complete the
        // street remap the address replay reads.
        if (track && file_id == (uint32_t)PatchFileId::STREET_WAYS) remap.set_pairs(poi_street_remap);
        const std::string fixed_strings =
            n_string_fixups > 0 ? ", " + std::to_string(n_string_fixups) + " string fixups" : std::string();
        if (track) {
            std::cerr << "  " << fname << ": " << written << " bytes (remap of " << n_old_records << " records, "
                      << remap.run_count() << " runs" << fixed_strings << ")" << section_io() << std::endl;
            record_remaps[file_id] = std::move(remap);
        } else {
            std::cerr << "  " << fname << ": " << written << " bytes" << fixed_strings << section_io() << std::endl;
        }
        // Release patch pages used by this section
        madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
        gcs::trim_heap();
    }
    if (!saw_end) throw std::runtime_error("Truncated patch: no end marker");
    log_phase("Merge replays", t_start);

    // Free string remap + release all processed patch pages
    str_remap = StringRemap();
    madvise(const_cast<char*>(patch_map.data), pos, MADV_DONTNEED);
    gcs::trim_heap();

    // --- Phase 4: Streaming entry pipeline ---
    // Walk the old geo index, remap IDs, apply corrections, write the new one directly to its files.
    {
        double t_entry = now_ms();
        std::cerr << "Entry pipeline (lean streaming)..." << std::endl;

        // A file sent unchanged has no remap: its ids keep their values.
        const RecordRemap no_remap;
        auto remap_of = [&](PatchFileId fid) -> const RecordRemap& {
            auto it = record_remaps.find((uint32_t)fid);
            return it != record_remaps.end() ? it->second : no_remap;
        };
        const RecordRemap& w_rm = remap_of(PatchFileId::STREET_WAYS);
        const RecordRemap& a_rm = remap_of(PatchFileId::ADDR_POINTS);
        const RecordRemap& i_rm = remap_of(PatchFileId::INTERP_WAYS);

        // The geo walk's old files and outputs close at the end of this
        // block, before the admin / POI / place rebuilds.
        {
        // The old geo index (GeoIndexReader). The top file and the footers
        // are read an entry (12 bytes) and a footer (768) at a time, so
        // their readers read a page each instead of a 64 KiB window.
        constexpr size_t GEO_TOP_AND_FOOTER_READ_BYTES = 4 << 10;
        static_assert(GEO_TOP_AND_FOOTER_READ_BYTES >= geo_index::GROUP_BLOCKS * geo_index::ENTRY_BYTES);
        SequentialFileReader old_top(cur_dir + "/geo_cells.bin", GEO_TOP_AND_FOOTER_READ_BYTES);
        SequentialFileReader old_blocks(cur_dir + "/geo_entries.bin");
        SequentialFileReader old_footers(cur_dir + "/geo_entries.bin", GEO_TOP_AND_FOOTER_READ_BYTES);
        GeoIndexReader old_geo(old_top, old_blocks, old_footers);

        // Added and removed cells and the diff's per-cell corrections, in
        // cell id order like the walk, read where they sit through forward
        // cursors: a hash lookup plus three binary searches per cell cost
        // ~17 s of client CPU on planet's ~380M cells.
        advise_sequential(geo_cells);
        auto cursor_of = [&](PatchFileId fid) {
            const PatchRef* ref = geo_deltas.find(fid);
            if (!ref) return GeoListDeltaCursor();
            advise_sequential(P + ref->pos, ref->size);
            return GeoListDeltaCursor(P, *ref);
        };
        std::array<GeoListDeltaCursor, geo_index::TABLES> deltas = {
            cursor_of(GEO_ENTRIES_FILES[0]), cursor_of(GEO_ENTRIES_FILES[1]), cursor_of(GEO_ENTRIES_FILES[2])};
        const std::array<const RecordRemap*, geo_index::TABLES> remaps = {&w_rm, &a_rm, &i_rm};
        log_phase("  Setup", t_entry);

        FILE* f_top = open_out("geo_cells.bin");
        FILE* f_blocks = open_out("geo_entries.bin");
        const uint64_t cells_written = walk_geo_index(old_geo, geo_cells, deltas, remaps, no_remap, f_top, f_blocks);

        close_patch_outputs({{f_top, "geo_cells.bin"}, {f_blocks, "geo_entries.bin"}});
        for (const SequentialFileReader* r : {&old_top, &old_blocks, &old_footers}) log_rewinds(*r);
        std::cerr << "  Geo: " << cells_written << " cells written" << std::endl;
        gcs::trim_heap();
        log_phase("  Geo entries complete", t_entry);
        }  // geo walk

        // An admin / POI index the old dir holds or the new one lists
        // is rebuilt and corrected by its cell index delta in one streaming
        // pass over the old files, holding one cell and the ids of the runs
        // over it (at most 0xFFFF lost and 0xFFFF gained) at a time.
        auto rebuild_cell_index = [&](const char* label, PatchFileId entries_fid, const std::string& prefix,
                                      const CellChanges& changes, auto remap) {
            const std::string cells_name = prefix + "_cells.bin", entries_name = prefix + "_entries.bin";
            struct stat st;
            if (const PatchRef* delta = cell_index_deltas.find(entries_fid)) {
                advise_sequential(changes);
                advise_sequential(P + delta->pos, delta->size);
                SequentialFileReader old_c(cur_dir + "/" + cells_name);
                SequentialFileReader old_e(cur_dir + "/" + entries_name);
                FILE* fc = open_out(cells_name);
                FILE* fe = open_out(entries_name);
                const CellIndexWritten written =
                    stream_cell_index(old_c, old_e, cell_pairs::format_of(prefix), changes.added, changes.removed, remap,
                                      P + delta->pos, delta->size,
                                      [&](const char* p, size_t len) { fwrite(p, 1, len, fc); },
                                      [&](const char* p, size_t len) { fwrite(p, 1, len, fe); });
                close_patch_outputs({{fc, cells_name}, {fe, entries_name}});
                log_rewinds(old_c);
                log_rewinds(old_e);
                std::cerr << "  " << label << ": " << written.rows << " cells, cell index delta" << std::endl;
            } else if (listed.count(cells_name) || stat((cur_dir + "/" + cells_name).c_str(), &st) == 0) {
                throw std::runtime_error("Patch has no cell index delta for " + prefix);
            }
            log_phase((std::string("  ") + label).c_str(), t_entry);
        };
        // Admin polygons keep their slots: the old index's ids are the new ones.
        rebuild_cell_index("Admin", PatchFileId::ADMIN_ENTRIES, "admin", admin_cells, [](uint32_t id) { return id; });
        // POI ids move by their replay's record remap, read in place by the
        // streaming pass (by id, so not as a sequential stream).
        rebuild_cell_index("POI", PatchFileId::POI_ENTRIES, "poi", poi_cells,
                           [&rm = remap_of(PatchFileId::POI_RECORDS)](uint32_t id) { uint32_t v = rm[id]; return v == 0xFFFFFFFFu ? id : v; });
    }

    unmap_file(patch_map);

    for (const auto& f : client_files) {
        std::string p = out_dir + "/" + f.name;
        struct stat st;
        if (stat(p.c_str(), &st) != 0) {
            if (f.size == 0 && write_file(p, nullptr, 0)) continue;
            throw std::runtime_error("Patch did not produce " + f.name);
        }
        if (static_cast<uint64_t>(st.st_size) != f.size)
            throw std::runtime_error("Output size mismatch: " + f.name + " is " + std::to_string(st.st_size) +
                                     " bytes, the patch lists " + std::to_string(f.size));
    }
    gcs::store().finish_outputs();
    for (const auto& r : gcs::store().report) std::cerr << "  " << r << std::endl;
    if (meter) std::cerr << "Peak scratch: " << meter->peak() << " bytes\n";
    log_phase("Total", t_start);
    std::cerr << "Patch applied. Output in " << out_dir << std::endl;
    return 0;
}

// The one error edge: a throw anywhere in run() unwinds its scratch dir.
int main(int argc, char* argv[]) {
    try {
        return run(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
        if (!gcs::store().sink_error.empty()) std::cerr << "  encoder: " << gcs::store().sink_error << std::endl;
        return 1;
    }
}
