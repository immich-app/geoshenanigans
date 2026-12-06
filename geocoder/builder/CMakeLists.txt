cmake_minimum_required(VERSION 3.16)
project(traccar-geocoder-build LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)


find_package(Threads REQUIRED)
find_package(ZLIB REQUIRED)
find_package(EXPAT REQUIRED)
# libdeflate inflates the PBF's blobs, and pbf-apply deflates them, faster
# than zlib (src/zlib_blob.h). Older packages ship no CMake config.
find_path(LIBDEFLATE_INCLUDE_DIR libdeflate.h)
find_library(LIBDEFLATE_LIBRARY NAMES deflate)
if(NOT LIBDEFLATE_INCLUDE_DIR OR NOT LIBDEFLATE_LIBRARY)
    message(FATAL_ERROR "libdeflate not found (Debian/Ubuntu: libdeflate-dev, Homebrew: libdeflate)")
endif()
add_library(libdeflate::libdeflate UNKNOWN IMPORTED)
set_target_properties(libdeflate::libdeflate PROPERTIES
    IMPORTED_LOCATION "${LIBDEFLATE_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${LIBDEFLATE_INCLUDE_DIR}")
find_path(GEOS_C_INCLUDE_DIR geos_c.h)
find_library(GEOS_C_LIBRARY NAMES geos_c)
if(NOT GEOS_C_INCLUDE_DIR OR NOT GEOS_C_LIBRARY)
    message(FATAL_ERROR "GEOS C library not found (Debian/Ubuntu: libgeos-dev, Homebrew: geos). For a separate installation, set CMAKE_PREFIX_PATH.")
endif()
add_library(GEOS::C UNKNOWN IMPORTED)
set_target_properties(GEOS::C PROPERTIES
    IMPORTED_LOCATION "${GEOS_C_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${GEOS_C_INCLUDE_DIR}")
# GEOCODER_S2_PREFIX links the static S2 and abseil that tools/build_s2.sh
# installed there (both without their debug checks, as CI builds them).
# Without it the system S2 (and abseil) are used; they are only looked up
# then, so a system absl_DIR can't shadow the prefix's abseil. A build dir
# switched between the two looks them up again: the cached absl_DIR would
# link the other abseil beside this one.
set(GEOCODER_S2_PREFIX "" CACHE PATH "Prefix of a static S2 and abseil from tools/build_s2.sh")
if(NOT "${GEOCODER_S2_PREFIX}" STREQUAL "${GEOCODER_S2_PREFIX_CONFIGURED}")
    unset(absl_DIR CACHE)
    unset(s2_DIR CACHE)
endif()
set(GEOCODER_S2_PREFIX_CONFIGURED "${GEOCODER_S2_PREFIX}" CACHE INTERNAL "GEOCODER_S2_PREFIX at the last configure")
if(NOT GEOCODER_S2_PREFIX)
    find_package(s2 QUIET)
    find_package(absl QUIET)
endif()

# --- Generate embedded_polys.h from data/*.poly ---
#
# Continent boundary .poly files are embedded directly into the build-index
# binary so they can't be misplaced at runtime (see continent_boundaries.cpp).
# Each file becomes a byte array in the generated header, exposed via an
# array of (name, data_ptr, size) entries.
set(POLY_NAMES africa antarctica asia australia-oceania central-america europe north-america south-america)
set(EMBEDDED_POLY_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
set(EMBEDDED_POLY_HEADER "${EMBEDDED_POLY_DIR}/embedded_polys.h")
file(MAKE_DIRECTORY "${EMBEDDED_POLY_DIR}")

# Re-run configure if any .poly changes
foreach(_pname ${POLY_NAMES})
    set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS
        "${CMAKE_CURRENT_SOURCE_DIR}/data/${_pname}.poly")
endforeach()

set(_hdr "// Auto-generated from data/*.poly — do not edit\n#pragma once\n\n#include <cstddef>\n\nnamespace embedded_polys {\n\n")
foreach(_pname ${POLY_NAMES})
    set(_fp "${CMAKE_CURRENT_SOURCE_DIR}/data/${_pname}.poly")
    file(READ "${_fp}" _hex HEX)
    string(REGEX REPLACE "(..)" "0x\\1," _bytes "${_hex}")
    string(REPLACE "-" "_" _var "${_pname}")
    string(APPEND _hdr "static constexpr unsigned char k_${_var}[] = { ${_bytes} 0 };\n")
endforeach()

string(APPEND _hdr "\nstruct Entry { const char* name; const unsigned char* data; size_t size; };\n\n")
string(APPEND _hdr "inline const Entry* entries() {\n    static const Entry arr[] = {\n")
foreach(_pname ${POLY_NAMES})
    string(REPLACE "-" "_" _var "${_pname}")
    string(APPEND _hdr "        {\"${_pname}\", k_${_var}, sizeof(k_${_var}) - 1},\n")
endforeach()
string(APPEND _hdr "    };\n    return arr;\n}\n\n")
list(LENGTH POLY_NAMES _count)
string(APPEND _hdr "inline constexpr size_t kCount = ${_count};\n\n}  // namespace embedded_polys\n")

file(WRITE "${EMBEDDED_POLY_HEADER}" "${_hdr}")

add_executable(build-index
    src/build_index.cpp
    src/admin_carry.cpp
    src/cities_landmarks.cpp
    src/landmark_circles.cpp
    src/poi_streets.cpp
    src/everything.cpp
    src/everything_geometry.cpp
    src/poi_categories.cpp
    src/search_importance.cpp
    src/search_chains.cpp
    src/pbf_reader.cpp
    src/s2_helpers.cpp
    src/admin_arcs.cpp
    src/admin_arc_blocks.cpp
    src/admin_arc_tiers.cpp
    src/admin_cover.cpp
    src/admin_links.cpp
    src/ring_assembly.cpp
    src/continent_filter.cpp
    src/continent_boundaries.cpp
    src/cell_index.cpp
    src/interpolation.cpp
    src/rank_address.cpp
    src/place_links.cpp
    src/land_areas.cpp
    src/island_outlines.cpp
    src/island_presets.cpp
    src/water_layer.cpp
    src/water_names_s2.cpp
)

# Patch tools (no S2 dependency)

add_executable(geocoder-diff tools/geocoder_diff.cpp)
target_link_libraries(geocoder-diff PRIVATE Threads::Threads)
target_include_directories(geocoder-diff PRIVATE tools src)
# patch_format.h includes sequential_file_reader.h, whose pread offsets must
# pass 4 GiB on 32-bit glibc too.
target_compile_definitions(geocoder-diff PRIVATE _FILE_OFFSET_BITS=64)

add_executable(geocoder-patch tools/geocoder_patch.cpp)
target_link_libraries(geocoder-patch PRIVATE Threads::Threads)
target_include_directories(geocoder-patch PRIVATE tools src)
# pread offsets past 4 GiB on 32-bit glibc too (sequential_file_reader.h).
target_compile_definitions(geocoder-patch PRIVATE _FILE_OFFSET_BITS=64)
# The codecs (gcs_codec.h) round floats and must give the builder's bytes on
# every architecture: no fused multiply-adds.
target_compile_options(geocoder-patch PRIVATE -ffp-contract=off)
# geocoder-patch decompresses the patch with libzstd in process: no zstd CLI
# process beside it with its window buffer (the patcher's memory figures).
# GEOCODER_PATCH_LIBZSTD=OFF builds it on the zstd on PATH instead
# (GEOCODER_PATCH_ZSTD_CLI), for a host without libzstd.
option(GEOCODER_PATCH_LIBZSTD "Link libzstd into geocoder-patch (OFF: it runs the zstd CLI)" ON)
if(GEOCODER_PATCH_LIBZSTD)
    find_path(GEOCODER_ZSTD_INCLUDE_DIR zstd.h)
    # The static library only, never a shared libzstd: the patcher's decoder
    # calls are zstd's ZSTD_STATIC_LINKING_ONLY API, which may change between
    # versions and which a shared libzstd needn't export.
    find_library(GEOCODER_ZSTD_STATIC_LIBRARY NAMES libzstd.a)
    if(NOT GEOCODER_ZSTD_INCLUDE_DIR OR NOT GEOCODER_ZSTD_STATIC_LIBRARY)
        message(FATAL_ERROR "geocoder-patch links the static libzstd: libzstd.a or zstd.h not found "
                            "(Debian/Ubuntu: libzstd-dev; Fedora: libzstd-static); "
                            "-DGEOCODER_PATCH_LIBZSTD=OFF builds it on the zstd command instead")
    endif()
    target_include_directories(geocoder-patch PRIVATE "${GEOCODER_ZSTD_INCLUDE_DIR}")
    target_link_libraries(geocoder-patch PRIVATE "${GEOCODER_ZSTD_STATIC_LIBRARY}")
else()
    target_compile_definitions(geocoder-patch PRIVATE GEOCODER_PATCH_ZSTD_CLI)
endif()

# osmium apply-changes for the nightly planet update, blob by blob.
add_executable(pbf-apply tools/pbf_apply.cpp src/pbf_reader.cpp)
target_link_libraries(pbf-apply PRIVATE ZLIB::ZLIB libdeflate::libdeflate EXPAT::EXPAT Threads::Threads)
target_include_directories(pbf-apply PRIVATE tools src)
target_compile_definitions(pbf-apply PRIVATE _FILE_OFFSET_BITS=64)

add_executable(namecensus EXCLUDE_FROM_ALL tools/namecensus.cpp src/pbf_reader.cpp)
target_link_libraries(namecensus PRIVATE ZLIB::ZLIB libdeflate::libdeflate Threads::Threads)
target_include_directories(namecensus PRIVATE src)
target_compile_definitions(namecensus PRIVATE _FILE_OFFSET_BITS=64)

target_include_directories(build-index PRIVATE "${EMBEDDED_POLY_DIR}")

if(GEOCODER_S2_PREFIX)
    find_package(absl REQUIRED PATHS "${GEOCODER_S2_PREFIX}" NO_DEFAULT_PATH)
    find_package(OpenSSL REQUIRED)
endif()
# Links S2 (and abseil) into a target, the prefix's or the system's.
function(geocoder_link_s2 target)
    if(EXISTS /opt/homebrew/include)
        target_include_directories(${target} PRIVATE /opt/homebrew/include)
    endif()
    if(GEOCODER_S2_PREFIX)
        target_include_directories(${target} PRIVATE "${GEOCODER_S2_PREFIX}/include")
        target_link_libraries(${target} PRIVATE
            "${GEOCODER_S2_PREFIX}/lib/libs2.a"
            absl::flat_hash_map
            absl::str_format
            absl::strings
            absl::synchronization
            OpenSSL::Crypto
        )
    elseif(s2_FOUND)
        target_link_libraries(${target} PRIVATE s2::s2)
    else()
        target_include_directories(${target} PRIVATE /usr/include/s2)
        target_link_libraries(${target} PRIVATE s2)
    endif()
    # main() switches off absl's Mutex deadlock detection, S2's dependency:
    # the distro abseil is built without NDEBUG (the prefix's is a release
    # build and already links absl::synchronization).
    if(NOT GEOCODER_S2_PREFIX)
        if(absl_FOUND)
            target_link_libraries(${target} PRIVATE absl::synchronization)
        else()
            target_link_libraries(${target} PRIVATE absl_synchronization)
        endif()
    endif()
endfunction()
geocoder_link_s2(build-index)
target_link_libraries(build-index PRIVATE GEOS::C)
target_link_libraries(build-index PRIVATE
    ZLIB::ZLIB
    libdeflate::libdeflate
    Threads::Threads
)

# --- Unit tests (geocoder-tests) ---
#
# Unit tests for the builder's pure logic and the tools (no S2 needed — the
# helpers under test need at most zlib, libdeflate, expat and protozero).
# Every tests/*.cpp is auto-discovered; run with `ctest` or by executing the
# geocoder-tests binary directly.
enable_testing()
file(GLOB GEOCODER_TEST_SRCS CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp")
add_executable(geocoder-tests
    ${GEOCODER_TEST_SRCS}
    src/admin_carry.cpp
    src/admin_arcs.cpp
    src/admin_arc_blocks.cpp
    src/admin_arc_tiers.cpp
    src/ring_assembly.cpp
    src/interpolation.cpp
    src/pbf_reader.cpp
    src/rank_address.cpp
    src/place_links.cpp
    src/poi_categories.cpp
    src/search_importance.cpp
)
target_include_directories(geocoder-tests PRIVATE src tools tests)
target_compile_definitions(geocoder-tests PRIVATE
    GEOCODER_TEMPLATE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/configurations.template.json"
    GEOCODER_TESTDATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../testdata"
    GEOCODER_DIFF_BIN="$<TARGET_FILE:geocoder-diff>"
    GEOCODER_PATCH_BIN="$<TARGET_FILE:geocoder-patch>"
    GEOCODER_NAMECENSUS_BIN="$<TARGET_FILE:namecensus>"
    _FILE_OFFSET_BITS=64)
# tests/test_patch_roundtrip.cpp, test_patch_lowmem.cpp and test_namecensus.cpp run the tools.
add_dependencies(geocoder-tests geocoder-diff geocoder-patch namecensus)
target_link_libraries(geocoder-tests PRIVATE ZLIB::ZLIB libdeflate::libdeflate EXPAT::EXPAT Threads::Threads)
# As geocoder-patch compiles the codecs.
set_source_files_properties(tests/test_gcs_codec.cpp tests/test_gcs_patch.cpp tests/test_gcs_poi_io.cpp tests/test_poi_replay.cpp
    PROPERTIES COMPILE_OPTIONS -ffp-contract=off)
# The tests of the patcher's decompression (tools/patch_decompress.h) expect the
# zstd CLI build's, or run the libzstd one in process.
if(NOT GEOCODER_PATCH_LIBZSTD)
    target_compile_definitions(geocoder-tests PRIVATE GEOCODER_PATCH_ZSTD_CLI)
else()
    target_include_directories(geocoder-tests PRIVATE "${GEOCODER_ZSTD_INCLUDE_DIR}")
    target_link_libraries(geocoder-tests PRIVATE "${GEOCODER_ZSTD_STATIC_LIBRARY}")
endif()
add_test(NAME geocoder-tests COMMAND geocoder-tests)

# Unit tests of the builder code that runs on S2 (tests/s2/*.cpp), linked
# like build-index: geocoder-tests stays free of S2 for the sanitizer job.
file(GLOB GEOCODER_S2_TEST_SRCS CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/tests/s2/*.cpp")
add_executable(geocoder-s2-tests
    tests/test_main.cpp
    ${GEOCODER_S2_TEST_SRCS}
    src/admin_carry.cpp
    src/cities_landmarks.cpp
    src/landmark_circles.cpp
    src/everything_geometry.cpp
    src/admin_arcs.cpp
    src/admin_arc_blocks.cpp
    src/admin_arc_tiers.cpp
    src/admin_cover.cpp
    src/admin_links.cpp
    src/cell_index.cpp
    src/continent_filter.cpp
    src/continent_boundaries.cpp
    src/poi_categories.cpp
    src/search_importance.cpp
    src/island_outlines.cpp
    src/island_presets.cpp
    src/s2_helpers.cpp
    src/ring_assembly.cpp
    src/water_layer.cpp
    src/water_names_s2.cpp
)
target_link_libraries(geocoder-s2-tests PRIVATE GEOS::C)
target_include_directories(geocoder-s2-tests PRIVATE src tools tests "${EMBEDDED_POLY_DIR}")
# tests/s2/test_admin_dirs_build.cpp runs build-index on a PBF it writes.
target_compile_definitions(geocoder-s2-tests PRIVATE GEOCODER_BUILD_INDEX_BIN="$<TARGET_FILE:build-index>"
    GEOCODER_DIFF_BIN="$<TARGET_FILE:geocoder-diff>" GEOCODER_PATCH_BIN="$<TARGET_FILE:geocoder-patch>"
    GEOCODER_TESTDATA_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../testdata")
add_dependencies(geocoder-s2-tests build-index geocoder-diff geocoder-patch)
# It loads what build-index writes with the server's read path too: the
# query-server crate's grid_query example, which cargo builds here (with the
# server's Cargo.lock, into this build dir). Without cargo that test fails.
find_program(GEOCODER_CARGO cargo HINTS "$ENV{HOME}/.cargo/bin")
if(NOT GEOCODER_CARGO)
    message(FATAL_ERROR "build-index links the search crate: cargo is required")
endif()
# Use the search engine's point and ranked polygon rules on the emitted geometry.
# Cargo tracks the Rust sources, including files pulled in by include_bytes!.
set(CHAIN_TARGET_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../search/target" CACHE PATH "Cargo target for the builder's chain writer")
set(CHAIN_LIBRARY "${CHAIN_TARGET_DIR}/release/libplace_search.a")
add_custom_target(chain-writer
    COMMAND "${CMAKE_COMMAND}" -E env --unset=MAKEFLAGS --unset=MFLAGS
            "${GEOCODER_CARGO}" rustc --locked --release --features chain-writer --lib --crate-type staticlib
            --manifest-path "${CMAKE_CURRENT_SOURCE_DIR}/../search/Cargo.toml" --target-dir "${CHAIN_TARGET_DIR}"
    BYPRODUCTS "${CHAIN_LIBRARY}")
add_dependencies(build-index chain-writer)
target_link_libraries(build-index PRIVATE "${CHAIN_LIBRARY}" ${CMAKE_DL_LIBS})
# The host tag columns' writer and reader are the search crate's too (src/tag_columns.h).
add_dependencies(geocoder-s2-tests chain-writer)
target_link_libraries(geocoder-s2-tests PRIVATE "${CHAIN_LIBRARY}" ${CMAKE_DL_LIBS})

if(GEOCODER_CARGO)
    set(GEOCODER_GRID_QUERY_TARGET_DIR "${CMAKE_CURRENT_BINARY_DIR}/grid-query")
    set(GEOCODER_GRID_QUERY_BIN "${GEOCODER_GRID_QUERY_TARGET_DIR}/debug/examples/grid_query")
    # Not under make's jobserver, whose descriptors the command doesn't get.
    add_custom_target(grid-query
        COMMAND "${CMAKE_COMMAND}" -E env --unset=MAKEFLAGS --unset=MFLAGS
                "${GEOCODER_CARGO}" build --locked --example grid_query
                --manifest-path "${CMAKE_CURRENT_SOURCE_DIR}/../server/Cargo.toml"
                --target-dir "${GEOCODER_GRID_QUERY_TARGET_DIR}"
        BYPRODUCTS "${GEOCODER_GRID_QUERY_BIN}"
        COMMENT "Building the server's grid_query example")
    add_dependencies(geocoder-s2-tests grid-query)
    target_compile_definitions(geocoder-s2-tests PRIVATE GEOCODER_GRID_QUERY_BIN="${GEOCODER_GRID_QUERY_BIN}")
endif()
geocoder_link_s2(geocoder-s2-tests)
target_link_libraries(geocoder-s2-tests PRIVATE ZLIB::ZLIB libdeflate::libdeflate Threads::Threads)
add_test(NAME geocoder-s2-tests COMMAND geocoder-s2-tests)

# GEOCODER_SANITIZE=ON builds the unit tests and the tools they run with ASan
# + UBSan, undefined behaviour failing the run (CI's sanitizer job). Not
# build-index: it links the prebuilt S2, whose absl containers change layout
# under ASan.
option(GEOCODER_SANITIZE "Build geocoder-tests and its tools with ASan and UBSan" OFF)
if(GEOCODER_SANITIZE)
    set(GEOCODER_SANITIZE_FLAGS -fsanitize=address,undefined -fno-sanitize-recover=undefined -fno-omit-frame-pointer)
    # A tool ended by the sanitizer report it is asked for: such a run fails
    # the tests (tests/test_sanitizer_report.cpp).
    add_executable(geocoder-sanitizer-reports tests/fixtures/sanitizer_reports.cpp)
    target_compile_definitions(geocoder-tests PRIVATE GEOCODER_SANITIZER_REPORTS_BIN="$<TARGET_FILE:geocoder-sanitizer-reports>")
    add_dependencies(geocoder-tests geocoder-sanitizer-reports)
    foreach(target geocoder-tests geocoder-diff geocoder-patch geocoder-sanitizer-reports namecensus)
        target_compile_options(${target} PRIVATE ${GEOCODER_SANITIZE_FLAGS})
        target_link_options(${target} PRIVATE ${GEOCODER_SANITIZE_FLAGS})
    endforeach()
endif()

# The heap shim the patcher's memory tests preload into it
# (tests/heap_peak_shim.c, run through tests/tool_runs.h), and the probe its
# own test runs, built as the tools are. Not under the sanitizers, whose
# allocator the shim can't stand in for: those tests skip there. The shim's
# file is named as the target, like the tools tools/ci_build_tools.sh caches
# for the tests.
if(NOT GEOCODER_SANITIZE)
    enable_language(C)
    add_library(heap-peak-shim SHARED tests/heap_peak_shim.c)
    set_target_properties(heap-peak-shim PROPERTIES PREFIX "" SUFFIX "")
    add_executable(heap-peak-probe tests/heap_peak_probe.c)
    target_compile_definitions(heap-peak-probe PRIVATE _FILE_OFFSET_BITS=64)
    add_dependencies(geocoder-tests heap-peak-shim heap-peak-probe)
    target_compile_definitions(geocoder-tests PRIVATE
        GEOCODER_HEAP_PEAK_SHIM="$<TARGET_FILE:heap-peak-shim>"
        GEOCODER_HEAP_PEAK_PROBE="$<TARGET_FILE:heap-peak-probe>")
endif()
