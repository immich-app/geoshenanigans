// Admin boundary carry-over (admin_carry.h): the previous build's polygons
// from its exact tier, the carry record and the report.
#include "admin_carry.h"

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <sys/stat.h>

#include <fcntl.h>
#include <unistd.h>

#include "admin_polygon_files.h"
#include "arc_blocks.h"
#include "exact_pip.h"
#include "fixed_index.h"
#include "geometry.h"
#include "id_allocator.h"
#include "place_claims.h"
#include "types.h"

namespace admin_carry {

namespace {

using gc::id_alloc::ObjectType;

constexpr uint64_t kRelationType = static_cast<uint64_t>(ObjectType::OSM_RELATION);
constexpr uint64_t kWayType = static_cast<uint64_t>(ObjectType::OSM_WAY);

bool exists(const std::string& path, uint64_t* size = nullptr) {
    struct stat st;
    if (::stat(path.c_str(), &st) != 0) return false;
    if (size) *size = static_cast<uint64_t>(st.st_size);
    return S_ISREG(st.st_mode);
}

template <class T>
bool read_whole(const std::string& path, std::vector<T>& out) {
    std::ifstream f(path, std::ios::binary | std::ios::ate);
    if (!f) return false;
    const std::streamoff size = f.tellg();
    if (size < 0 || size % static_cast<std::streamoff>(sizeof(T)) != 0) return false;
    out.resize(static_cast<size_t>(size) / sizeof(T));
    f.seekg(0);
    f.read(reinterpret_cast<char*>(out.data()), size);
    return static_cast<bool>(f);
}

// A dir's admin polygon records (admin_polygon_files.h): its admin_polygons.bin's rows with their
// ring offsets from its admin_ring_index.bin, whose end is its admin_rings.bin's size (the index's
// own end when there are no rings: the records still say what it had). False when they don't read.
bool read_records(const std::string& dir, std::vector<AdminPolygonRecord>& out) {
    out.clear();
    std::vector<uint8_t> polygons, index;
    if (!read_whole(dir + "/" + admin_polygon_files::FILE_NAME, polygons) ||
        !read_whole(dir + "/" + admin_polygon_files::RING_INDEX, index))
        return false;
    try {
        uint64_t rings_end = 0;
        if (!exists(dir + "/admin_rings.bin", &rings_end)) {
            const fixed_index::View view(index.data(), index.size());
            if (view.count() == 0) return false;
            rings_end = view.get(view.count() - 1);
        }
        admin_polygon_files::decode(polygons.data(), polygons.size(), index.data(), index.size(), rings_end,
                                    [&](const uint8_t* row) {
                                        AdminPolygonRecord r;
                                        std::memcpy(&r, row, sizeof r);
                                        out.push_back(r);
                                    });
    } catch (const std::exception&) {
        out.clear();
        return false;
    }
    return true;
}

// A file read in pieces from many places.
struct ReadFile {
    int fd = -1;
    uint64_t size = 0;
    ~ReadFile() {
        if (fd >= 0) ::close(fd);
    }
    bool open(const std::string& path) {
        fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) return false;
        struct stat st;
        if (::fstat(fd, &st) != 0) return false;
        size = static_cast<uint64_t>(st.st_size);
        return true;
    }
    // Bytes [begin, end) into out; false past the file or on a failed read.
    bool read(uint64_t begin, uint64_t end, std::vector<uint8_t>& out) const {
        if (begin > end || end > size) return false;
        out.resize(end - begin);
        size_t done = 0;
        while (done < out.size()) {
            const ssize_t n = ::pread(fd, out.data() + done, out.size() - done, static_cast<off_t>(begin + done));
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) return false;
            done += static_cast<size_t>(n);
        }
        return true;
    }
};

std::string json_string(const std::string& s) {
    std::string out = "\"";
    for (const char c : s) {
        if (c == '"' || c == '\\') {
            out += '\\';
            out += c;
        } else if (static_cast<unsigned char>(c) < 0x20) {
            char buf[8];
            std::snprintf(buf, sizeof buf, "\\u%04x", static_cast<unsigned>(static_cast<unsigned char>(c)));
            out += buf;
        } else {
            out += c;
        }
    }
    return out + "\"";
}

std::string country_text(uint16_t cc) {
    if (cc == 0) return "";
    return std::string{static_cast<char>(cc >> 8), static_cast<char>(cc & 0xFF)};
}

std::string osm_url(uint64_t boundary) {
    return std::string("https://www.openstreetmap.org/") + boundary_type(boundary) + "/" +
           std::to_string(boundary_osm_id(boundary));
}

}  // namespace

const char* boundary_type(uint64_t boundary) {
    return boundary >> 56 == kRelationType ? "relation" : boundary >> 56 == kWayType ? "way" : "object";
}

int64_t boundary_osm_id(uint64_t boundary) {
    const uint64_t id = boundary & 0x00FFFFFFFFFFFFFFull;
    return static_cast<int64_t>(boundary >> 56 == kRelationType ? id >> 16 : id);
}

void write_record(const std::string& path, const Record& record) {
    for (size_t i = 1; i < record.entries.size(); i++)
        if (record.entries[i - 1].boundary >= record.entries[i].boundary)
            throw std::logic_error("a carry record's boundaries out of order");
    std::ofstream f(path, std::ios::binary);
    const uint32_t header[4] = {kRecordMagic, kRecordVersion, record.assembly_version,
                                static_cast<uint32_t>(record.entries.size())};
    f.write(reinterpret_cast<const char*>(header), sizeof header);
    f.write(reinterpret_cast<const char*>(record.entries.data()),
            static_cast<std::streamsize>(record.entries.size() * sizeof(RecordEntry)));
    f.flush();
    if (!f) throw std::runtime_error("failed to write " + path);
}

std::optional<Record> read_record(const std::string& path) {
    if (!exists(path)) return std::nullopt;
    std::vector<uint8_t> bytes;
    if (!read_whole(path, bytes)) throw std::runtime_error("can't read " + path);
    uint32_t header[4] = {};
    if (bytes.size() < sizeof header) throw std::runtime_error(path + " is shorter than its header");
    std::memcpy(header, bytes.data(), sizeof header);
    if (header[0] != kRecordMagic || header[1] != kRecordVersion)
        throw std::runtime_error(path + " is no carry record of version " + std::to_string(kRecordVersion));
    if (bytes.size() != sizeof header + size_t(header[3]) * sizeof(RecordEntry))
        throw std::runtime_error(path + " doesn't hold the " + std::to_string(header[3]) + " entries its header says");
    Record r;
    r.assembly_version = header[2];
    r.entries.resize(header[3]);
    if (!r.entries.empty())
        std::memcpy(r.entries.data(), bytes.data() + sizeof header, r.entries.size() * sizeof(RecordEntry));
    for (size_t i = 1; i < r.entries.size(); i++)
        if (r.entries[i - 1].boundary >= r.entries[i].boundary)
            throw std::runtime_error(path + "'s boundaries are out of order");
    return r;
}

uint32_t parse_date(const std::string& text) {
    if (text.size() != 10 || text[4] != '-' || text[7] != '-') return 0;
    uint32_t v = 0;
    for (size_t i = 0; i < text.size(); i++) {
        if (i == 4 || i == 7) continue;
        if (text[i] < '0' || text[i] > '9') return 0;
        v = v * 10 + static_cast<uint32_t>(text[i] - '0');
    }
    const uint32_t year = v / 10000, month = v / 100 % 100, day = v % 100;
    if (year < 1970 || month < 1 || month > 12 || day < 1) return 0;
    static constexpr uint8_t kDays[12] = {31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31};
    const bool leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    if (day > kDays[month - 1] + (month == 2 && leap ? 1u : 0u)) return 0;
    return v;
}

std::optional<PackedLocation> point_in_ring(const std::vector<PackedLocation>& ring) {
    if (ring.size() < 4) return std::nullopt;
    const ExactRingBox box = exact_ring_box(ring.data(), static_cast<uint32_t>(ring.size()));
    // In 64 bits: a box can span more than half the int32 range (a ring
    // across the antimeridian spans nearly 360 degrees).
    const int32_t lon = static_cast<int32_t>(int64_t(box.lng_lo) + (int64_t(box.lng_hi) - box.lng_lo) / 2);
    std::vector<double> lats;
    for (size_t k = 1; k < ring.size(); k++) {
        const PackedLocation a = ring[k - 1], b = ring[k];
        if ((a.lon_e7 > lon) == (b.lon_e7 > lon)) continue;
        lats.push_back(a.lat_e7 + double(int64_t(lon) - a.lon_e7) * (int64_t(b.lat_e7) - a.lat_e7) /
                                      double(int64_t(b.lon_e7) - a.lon_e7));
    }
    if (lats.size() < 2) return std::nullopt;
    std::partial_sort(lats.begin(), lats.begin() + 2, lats.end());
    return PackedLocation{static_cast<int32_t>(std::llround((lats[0] + lats[1]) / 2)), lon};
}

std::string format_date(uint32_t date) {
    char buf[16];
    std::snprintf(buf, sizeof buf, "%04u-%02u-%02u", date / 10000, date / 100 % 100, date % 100);
    return buf;
}

// The exact tier's files, opened when the build first decodes.
struct Source::Files {
    std::vector<AdminPolygonRecord> records;
    std::vector<uint32_t> arc_index;  // each arc slot's block offset, then where the last block ends
    ReadFile rings, arcs;
    bool opened = false;
};

Source::Source(const std::string& prev_output_dir) : files_(std::make_unique<Files>()) {
    if (prev_output_dir.empty()) {
        status_ = "off: no previous build";
        return;
    }
    // The full set's tier of every raw vertex (cell_index.h admin_sidecar_path's dir).
    for (const ArcTier& tier : kArcTiers)
        if (tier.set == ArcSet::Full && !tier.simplifies()) exact_dir_ = prev_output_dir + "/planet/" + tier.dir;
    std::string off;
    try {
        record_ = read_record(prev_output_dir + "/" + kRecordFile);
        if (!record_)
            off = std::string("off: the previous build has no carry record (") + kRecordFile + ")";
        else if (record_->assembly_version != kAssemblyVersion)
            off = "off: the previous build's carry record is of assembly version " +
                  std::to_string(record_->assembly_version) + ", this build's " + std::to_string(kAssemblyVersion);
    } catch (const std::exception& e) {
        off = std::string("off: ") + e.what();
    }

    // The previous polygons' boundaries and records.
    gc::id_alloc::IdAllocator alloc;
    const std::string sidecar = exact_dir_ + "/admin_polygons.osm_ids";
    if (!alloc.load_previous(sidecar)) {
        status_ = "off: the previous build has no readable " + sidecar;
        return;
    }
    if (!read_records(exact_dir_, files_->records) || files_->records.size() != alloc.slots().size()) {
        status_ = "off: the previous build's records in " + exact_dir_ +
                  " (admin_polygons.bin, admin_ring_index.bin) are missing, don't decode or aren't a record for each of its sidecar's " +
                  std::to_string(alloc.slots().size()) + " slots";
        files_->records.clear();
        return;
    }
    const std::vector<gc::id_alloc::SidecarSlot>& slots = alloc.slots();
    for (size_t s = 0; s < slots.size(); s++) {
        if (!gc::id_alloc::is_reclaimable(slots[s])) continue;
        const uint64_t key = gc::id_alloc::make_key(static_cast<ObjectType>(slots[s].object_type), slots[s].stable_id);
        const uint64_t type = key >> 56;
        if (type != kRelationType && type != kWayType) continue;
        slots_.push_back({admin_boundary_id(key), static_cast<uint32_t>(s),
                          static_cast<uint16_t>(type == kRelationType ? key & 0xFFFF : 0)});
    }
    std::sort(slots_.begin(), slots_.end(), [](const Slot& a, const Slot& b) {
        return a.boundary != b.boundary ? a.boundary < b.boundary : a.ring_index < b.ring_index;
    });
    for (const Slot& s : slots_) {
        if (!boundaries_.empty() && boundaries_.back().boundary == s.boundary) continue;
        const AdminPolygonRecord& r = files_->records[s.slot];
        boundaries_.push_back({s.boundary, static_cast<uint8_t>(r.level_override >> 4), r.country_code});
    }
    knows_previous_ = true;
    if (!off.empty()) {
        status_ = off;
        return;
    }
    for (const char* f : {"admin_rings.bin", "arc_index.bin", "arc_vertices.bin"})
        if (!exists(exact_dir_ + "/" + f)) {
            status_ = "off: the previous build has no " + exact_dir_ + "/" + f;
            return;
        }
    on_ = true;
    status_ = "on";
}

Source::~Source() = default;

bool Source::had(uint64_t boundary) const {
    const auto it = std::lower_bound(slots_.begin(), slots_.end(), boundary,
                                     [](const Slot& s, uint64_t b) { return s.boundary < b; });
    return it != slots_.end() && it->boundary == boundary;
}

const RecordEntry* Source::carried_before(uint64_t boundary) const {
    if (!record_) return nullptr;
    const auto& e = record_->entries;
    const auto it = std::lower_bound(e.begin(), e.end(), boundary,
                                     [](const RecordEntry& r, uint64_t b) { return r.boundary < b; });
    return it != e.end() && it->boundary == boundary ? &*it : nullptr;
}

std::vector<PrevPolygon> Source::polygons(uint64_t boundary) const {
    if (!on_) throw std::logic_error("carry polygons asked of a previous build carry is off for");
    Files& f = *files_;
    auto fail = [&](const std::string& what) {
        throw std::runtime_error(std::string("the previous build's ") + boundary_type(boundary) + " " +
                                 std::to_string(boundary_osm_id(boundary)) + " " + what);
    };
    if (!f.opened) {
        std::vector<uint8_t> index;
        if (!read_whole(exact_dir_ + "/arc_index.bin", index) || !f.rings.open(exact_dir_ + "/admin_rings.bin") ||
            !f.arcs.open(exact_dir_ + "/arc_vertices.bin"))
            throw std::runtime_error("can't read the previous build's exact tier in " + exact_dir_);
        // A fixed index (fixed_index.h) of each slot's offset and the end.
        std::vector<uint32_t> offsets;
        try {
            fixed_index::decode(index.data(), index.size(), [&](uint32_t v) { offsets.push_back(v); });
        } catch (const std::exception& e) {
            throw std::runtime_error("the previous build's " + exact_dir_ + "/arc_index.bin doesn't decode: " + e.what());
        }
        if (offsets.empty() || offsets.back() != f.arcs.size)
            throw std::runtime_error("the previous build's " + exact_dir_ + "/arc_index.bin doesn't end where its arc_vertices.bin does");
        f.arc_index = std::move(offsets);
        f.opened = true;
    }
    std::vector<PrevPolygon> out;
    std::vector<uint8_t> block, arc_block;
    std::vector<std::vector<arc_blocks::SlotRef>> rings;
    arc_blocks::DecodedArc decoded;
    const auto first = std::lower_bound(slots_.begin(), slots_.end(), boundary,
                                        [](const Slot& s, uint64_t b) { return s.boundary < b; });
    for (auto it = first; it != slots_.end() && it->boundary == boundary; ++it) {
        const uint32_t slot = it->slot;
        const uint64_t begin = f.records[slot].ring_offset;
        const uint64_t end = slot + 1 < f.records.size() ? f.records[slot + 1].ring_offset : f.rings.size;
        if (!f.rings.read(begin, end, block) || !arc_blocks::decode_rings(block.data(), block.size(), rings) ||
            rings.empty())
            fail("has no ring block that decodes at slot " + std::to_string(slot));
        PrevPolygon p;
        p.ring_index = it->ring_index;
        for (const auto& refs : rings) {
            std::vector<PackedLocation> ring;
            for (const arc_blocks::SlotRef& ref : refs) {
                if (uint64_t(ref.slot) + 1 >= f.arc_index.size()) fail("refers to arc slot " + std::to_string(ref.slot) + ", past the arcs");
                const uint64_t a_begin = f.arc_index[ref.slot], a_end = f.arc_index[ref.slot + 1];
                if (!f.arcs.read(a_begin, a_end, arc_block) ||
                    !arc_blocks::decode_arc(arc_block.data(), arc_block.size(), decoded) || decoded.k != 0)
                    fail("refers to arc slot " + std::to_string(ref.slot) + ", which doesn't decode at e7");
                const size_t n = decoded.vertices.size();
                for (size_t i = 0; i < n; i++) {
                    const PackedLocation v = decoded.vertices[ref.reversed ? n - 1 - i : i];
                    if (i == 0 && !ring.empty()) {
                        if (ring.back() != v) fail("has arcs that don't chain at slot " + std::to_string(slot));
                        continue;
                    }
                    ring.push_back(v);
                }
            }
            if (ring.size() < 4 || ring.front() != ring.back()) fail("has a ring that doesn't close at slot " + std::to_string(slot));
            canonicalize_ring_rotation(ring);
            p.rings.push_back(std::move(ring));
        }
        out.push_back(std::move(p));
    }
    if (out.empty()) fail("had no polygons");
    return out;
}

std::string check_lines(const Report& report) {
    std::ostringstream o;
    o << "ADMIN_CHECK carry=" << (report.carry_on ? "on" : "off") << " carried=" << report.carried.size()
      << " lost=" << report.lost.size() << " status=" << json_string(report.status) << "\n";
    for (const ReportBoundary& b : report.carried)
        o << "ADMIN_CHECK state=carried type=" << boundary_type(b.boundary) << " id=" << boundary_osm_id(b.boundary)
          << " level=" << int(b.level) << " country=" << (b.country_code ? country_text(b.country_code) : "-")
          << " polygons=" << b.polygons << " days=" << b.builds
          << " since=" << (b.since ? format_date(b.since) : "unknown") << " name=" << json_string(b.name) << "\n";
    for (const ReportBoundary& b : report.lost)
        o << "ADMIN_CHECK state=lost type=" << boundary_type(b.boundary) << " id=" << boundary_osm_id(b.boundary)
          << " level=" << int(b.level) << " country=" << (b.country_code ? country_text(b.country_code) : "-")
          << " reason=" << b.reason << " name=" << json_string(b.name) << "\n";
    for (int level = 2; level <= kMaxBoundaryLevel; level++) {
        if (!report.assembled[level] && !report.carried_count[level] && !report.lost_count[level]) continue;
        o << "ADMIN_CHECK level=" << level << " assembled=" << report.assembled[level]
          << " carried=" << report.carried_count[level] << " lost=" << report.lost_count[level] << "\n";
    }
    return o.str();
}

std::string report_json(const Report& report) {
    std::ostringstream o;
    o << "{\n  \"build_date\": " << (report.build_date ? json_string(format_date(report.build_date)) : "null")
      << ",\n  \"assembly_version\": " << kAssemblyVersion << ",\n  \"carry\": " << json_string(report.carry_on ? "on" : "off")
      << ",\n  \"status\": " << json_string(report.status)
      << ",\n  \"previous_known\": " << (report.previous_known ? "true" : "false") << ",\n  \"carried\": [";
    for (size_t i = 0; i < report.carried.size(); i++) {
        const ReportBoundary& b = report.carried[i];
        o << (i ? ",\n" : "\n") << "    {\"type\": \"" << boundary_type(b.boundary) << "\", \"id\": " << boundary_osm_id(b.boundary)
          << ", \"name\": " << json_string(b.name) << ", \"level\": " << int(b.level)
          << ", \"country\": " << json_string(country_text(b.country_code)) << ", \"polygons\": " << b.polygons
          << ", \"carried_since\": " << (b.since ? json_string(format_date(b.since)) : "null") << ", \"days\": " << b.builds
          << ", \"osm\": " << json_string(osm_url(b.boundary)) << "}";
    }
    o << (report.carried.empty() ? "" : "\n  ") << "],\n  \"lost\": [";
    for (size_t i = 0; i < report.lost.size(); i++) {
        const ReportBoundary& b = report.lost[i];
        o << (i ? ",\n" : "\n") << "    {\"type\": \"" << boundary_type(b.boundary) << "\", \"id\": " << boundary_osm_id(b.boundary)
          << ", \"name\": " << json_string(b.name) << ", \"level\": " << int(b.level)
          << ", \"country\": " << json_string(country_text(b.country_code)) << ", \"reason\": " << json_string(b.reason)
          << ", \"osm\": " << json_string(osm_url(b.boundary)) << "}";
    }
    o << (report.lost.empty() ? "" : "\n  ") << "],\n  \"boundaries\": [";
    for (size_t i = 0; i < report.boundaries.size(); i++) {
        const ReportBoundary& b = report.boundaries[i];
        o << (i ? ",\n" : "\n") << "    {\"id\": " << boundary_osm_id(b.boundary) << ", \"level\": " << int(b.level)
          << ", \"country\": " << json_string(country_text(b.country_code)) << ", \"name\": " << json_string(b.name) << "}";
    }
    o << (report.boundaries.empty() ? "" : "\n  ") << "]\n}\n";
    return o.str();
}

Record record_of(const Report& report) {
    Record r;
    for (const ReportBoundary& b : report.carried) r.entries.push_back({b.boundary, b.since, b.builds});
    std::sort(r.entries.begin(), r.entries.end(),
              [](const RecordEntry& a, const RecordEntry& b) { return a.boundary < b.boundary; });
    return r;
}

}  // namespace admin_carry
