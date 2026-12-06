// Admin boundary carry-over. An admin boundary (a boundary=administrative
// relation, or a closed administrative way) that had polygons in the previous
// build and is still in OSM as one, but builds no area today (a member way
// gone, an open ring, rings crossing: ring_assembly.h AreaFailure), keeps the
// previous build's polygons: the same rings, under the same relation id and
// ring index (or way id), so their slots stay where they were, with today's
// tags. Nominatim's replicating instances do the same for large areas: the
// place_delete trigger defers the delete of a broken boundary
// (lib-sql/functions/place_triggers.sql place_delete) and keeps it until an
// operator cleans it up.
//
// The polygons come from the previous build's exact tier
// (<prev>/planet/quality/exact): admin_polygons.osm_ids names each polygon
// slot's boundary and ring, admin_polygons.bin its record,
// admin_ring_index.bin and admin_rings.bin its rings as refs to arc slots,
// and arc_index.bin and arc_vertices.bin those arcs' raw vertices, which chain back into the rings exactly
// (admin_arc_blocks.cpp check_lossless proves that of every build). A carried
// polygon is in today's exact tier the same way, so a breakage of several
// days carries on from one build to the next.
//
// Every build writes beside its dirs:
// - admin_carry.osm_ids, the carry record: the assembly version
//   (kAssemblyVersion) and, for each boundary it carried, the date it was
//   first carried and the builds in a row that carried it. The next build
//   carries only from a previous build with a record of its own assembly
//   version, so carry never hides an intended change of the assembly. Its
//   suffix keeps it out of the client files and has the nightly fetch it
//   with the strategy-2 sidecars, before the build.
// - carried.json, what is carried and lost, for people and the publish gate
//   (tools/admin_gate.py): every boundary carried (its type, id, name, level,
//   country (its own ISO code, else that of the level 2 boundary it lies
//   in), the date first carried, the builds in a row and its OSM page),
//   every one lost (had polygons in the previous build, has none now, not
//   carried) and the level 2 to 4 relations with polygons now, which the next
//   gate compares the build after it with.
// - ADMIN_CHECK lines on stderr: one per boundary carried or lost, and the
//   assembled, carried and lost boundaries of each level (o11y_report.py).
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "packed_location.h"

namespace admin_carry {

// Bump whenever what ring assembly builds from the same OSM data changes
// (ring_assembly.cpp, polygon_rings.h, the relation and closed-way rules of
// build_index.cpp): a build carries only from a previous build of its own
// version.
constexpr uint32_t kAssemblyVersion = 1;

inline constexpr const char* kRecordFile = "admin_carry.osm_ids";
inline constexpr const char* kReportFile = "carried.json";

// admin_carry.osm_ids: a header of u32 magic, u32 version, u32 assembly
// version and u32 count, then each carried boundary's RecordEntry (16 B),
// ascending by boundary.
constexpr uint32_t kRecordMagic = 0x52414347;  // "GCAR"
constexpr uint32_t kRecordVersion = 1;

#pragma pack(push, 4)
struct RecordEntry {
    uint64_t boundary = 0;  // admin_boundary_id: a relation's (ring 0) or a closed way's
    uint32_t since = 0;     // YYYYMMDD of the first build that carried it, 0 when unknown
    uint32_t builds = 0;    // builds in a row that carried it, this one's included
};
#pragma pack(pop)
static_assert(sizeof(RecordEntry) == 16, "a carry record entry is 16 bytes");

struct Record {
    uint32_t assembly_version = kAssemblyVersion;
    std::vector<RecordEntry> entries;  // ascending by boundary
};

void write_record(const std::string& path, const Record& record);
// The record at path; none when there is no file. One that doesn't read
// whole as a record is refused (std::runtime_error).
std::optional<Record> read_record(const std::string& path);

// A date of --build-date, YYYY-MM-DD, as YYYYMMDD; 0 for anything else.
uint32_t parse_date(const std::string& text);
// YYYYMMDD as YYYY-MM-DD.
std::string format_date(uint32_t date);

// One polygon of the previous build: its ring index (0 for a closed way)
// and its rings, the outer one first, each closed and rotated as
// canonicalize_ring_rotation puts it.
struct PrevPolygon {
    uint16_t ring_index = 0;
    std::vector<std::vector<PackedLocation>> rings;
};

// A boundary with polygons in the previous build, the level and country code
// of its first polygon.
struct PrevBoundary {
    uint64_t boundary = 0;
    uint8_t level = 0;
    uint16_t country_code = 0;
};

// The previous build a build carries from.
class Source {
public:
    // The previous build under prev_output_dir; "" for none. Reads its
    // record and the full set's admin_polygons.osm_ids; the exact tier's
    // files open when it first decodes. Never throws for a previous build it
    // can't use: carry is then off, and status() says why.
    explicit Source(const std::string& prev_output_dir);
    ~Source();
    Source(const Source&) = delete;
    Source& operator=(const Source&) = delete;

    // Whether the build carries: the previous build has a record of
    // kAssemblyVersion, its polygons' boundaries and the exact tier's files.
    bool on() const { return on_; }
    // What on() rests on, for the log: "on", or why carry is off.
    const std::string& status() const { return status_; }
    // Whether the previous build's boundaries are known (its sidecar and
    // records read), so lost ones can be told.
    bool knows_previous() const { return knows_previous_; }
    // Whether the boundary had polygons in the previous build (false with
    // carry off). Safe from many threads.
    bool had(uint64_t boundary) const;
    // The boundary's polygons in the previous build, by ring index. Throws
    // std::runtime_error where the exact tier's blocks don't chain into
    // closed rings.
    std::vector<PrevPolygon> polygons(uint64_t boundary) const;
    // Every boundary with polygons in the previous build, ascending.
    const std::vector<PrevBoundary>& boundaries() const { return boundaries_; }
    // The previous record's entry of the boundary, or null.
    const RecordEntry* carried_before(uint64_t boundary) const;
    const std::optional<Record>& previous_record() const { return record_; }

private:
    struct Slot {
        uint64_t boundary;
        uint32_t slot;
        uint16_t ring_index;
    };
    struct Files;
    bool on_ = false;
    bool knows_previous_ = false;
    std::string status_;
    std::string exact_dir_;
    std::vector<Slot> slots_;  // live slots, ascending by (boundary, ring_index)
    std::vector<PrevBoundary> boundaries_;
    std::optional<Record> record_;
    std::unique_ptr<Files> files_;
};

// One boundary of a report: carried, lost, or one of today's level 2 to 4
// relations.
struct ReportBoundary {
    uint64_t boundary = 0;
    std::string name;  // "" when unknown (a lost boundary no longer in the data)
    uint8_t level = 0;
    uint16_t country_code = 0;  // carried: its own, else the level 2 boundary's it lies in (build_index.cpp)
    uint32_t polygons = 0;   // carried: its polygons
    uint32_t since = 0;      // carried: YYYYMMDD first carried, 0 when unknown
    uint32_t builds = 0;     // carried: builds in a row
    std::string reason;      // lost: "gone" (not in the data as a boundary) or why it wasn't carried
};

// What a build carried and lost, its per-level counts and the boundaries the
// next gate compares with.
struct Report {
    uint32_t build_date = 0;  // YYYYMMDD, 0 when not given
    bool carry_on = false;
    std::string status;
    // Whether the previous build's boundaries were read (Source::knows_previous):
    // only then does `lost` hold every boundary it had that has no polygon now.
    bool previous_known = false;
    std::vector<ReportBoundary> carried, lost;  // ascending by boundary
    std::vector<ReportBoundary> boundaries;     // level 2-4 relations with polygons now, ascending
    // Per admin level (index 0-15): boundaries assembled today, carried, lost.
    uint32_t assembled[16] = {}, carried_count[16] = {}, lost_count[16] = {};
};

// A point inside a closed ring: on the meridian through the middle of its
// box, half way between the two southernmost crossings of its edges with
// that meridian (as exact_edge_crosses tells a crossing). None for a ring
// the meridian crosses less than twice. What build_index.cpp looks up the
// country of a carried boundary with no country tag at.
std::optional<PackedLocation> point_in_ring(const std::vector<PackedLocation>& ring);

// The OSM type word of a boundary id ("relation" or "way") and its OSM id.
const char* boundary_type(uint64_t boundary);
int64_t boundary_osm_id(uint64_t boundary);

// The report's ADMIN_CHECK lines: a line for the carry's state, one for each
// boundary carried and lost, then the counts of each level 2 to 12 with any.
std::string check_lines(const Report& report);
// carried.json's text.
std::string report_json(const Report& report);
// The record of the boundaries the report carried.
Record record_of(const Report& report);

}  // namespace admin_carry
