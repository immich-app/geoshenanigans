use query_server::Stamps;
use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::Path;

// The device build visits the records by entity, following their references into the
// geometry and names. The reverse lookup shares these mappings and needs MADV_RANDOM.
const SCAN_FILES: &[&str] = &[
    "place_nodes.bin", "place_hidden.bin", "admin_polygons.bin", query_server::ADMIN_RING_INDEX_FILE,
    "admin_rings.bin", "arc_index.bin", "arc_vertices.bin", "strings_core.bin",
    "poi_records.bin", "strings_poi.bin",
];
const MAX_CACHE_BYTES: u64 = 128 << 20;
const CACHE_SHARE: u64 = 8;
// Linux can truncate a single WILLNEED request to the device's readahead window.
const READ_AHEAD_BYTES: u64 = 128 << 10;

pub(super) fn prefetch(dir: &Path, loaded: &Stamps) {
    prefetch_files(dir, loaded, query_server::memory_cap(), |file, offset, len| {
        // Advisory only. A cache miss still reads from the original mapping.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), offset as _, len as _, libc::POSIX_FADV_WILLNEED) };
    });
}

fn prefetch_files(dir: &Path, loaded: &Stamps, cap: Option<u64>, mut advise: impl FnMut(&File, u64, u64)) {
    let inputs = SCAN_FILES.iter().filter_map(|&name| Some((name, loaded.0.get(name)?.size)));
    let budget = MAX_CACHE_BYTES.min(cap.unwrap_or(u64::MAX) / CACHE_SHARE);
    let total = inputs.clone().fold(0u64, |sum, (_, size)| sum.saturating_add(size));
    if total > budget {
        return;
    }
    for (name, size) in inputs {
        let Ok(file) = File::open(dir.join(name)) else { continue };
        for offset in (0..size).step_by(READ_AHEAD_BYTES as usize) {
            advise(&file, offset, READ_AHEAD_BYTES.min(size - offset));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hints_cover_the_scanned_files_in_bounded_contiguous_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let size = 2 * READ_AHEAD_BYTES + 1;
        for (name, len) in [
            ("place_nodes.bin", size),
            ("arc_vertices.bin", 1),
            ("place_hidden.bin", 0),
            ("place_cells.bin", 100),
        ] {
            File::create(dir.path().join(name)).unwrap().set_len(len).unwrap();
        }
        let stamps = Stamps::of(dir.path()).unwrap();
        let collect = |cap| {
            let mut ranges = Vec::new();
            prefetch_files(dir.path(), &stamps, cap, |file, offset, len| {
                ranges.push((file.metadata().unwrap().len(), offset, len));
            });
            ranges.sort_unstable();
            ranges
        };
        let expected = [
            (1, 0, 1),
            (size, 0, READ_AHEAD_BYTES),
            (size, READ_AHEAD_BYTES, READ_AHEAD_BYTES),
            (size, 2 * READ_AHEAD_BYTES, 1),
        ];
        let cap = (size + 1) * CACHE_SHARE;
        assert_eq!(collect(None), expected);
        assert_eq!(collect(Some(cap)), expected);
        assert!(collect(Some(cap - 1)).is_empty());
        std::fs::remove_file(dir.path().join("arc_vertices.bin")).unwrap();
        assert_eq!(collect(None), expected[1..]);
    }

    #[test]
    fn large_inputs_skip_read_ahead_even_without_a_memory_cap() {
        let dir = tempfile::tempdir().unwrap();
        File::create(dir.path().join("strings_core.bin")).unwrap().set_len(1).unwrap();
        File::create(dir.path().join("arc_vertices.bin")).unwrap().set_len(MAX_CACHE_BYTES + 1).unwrap();
        let stamps = Stamps::of(dir.path()).unwrap();
        prefetch_files(dir.path(), &stamps, None, |_, _, _| panic!("oversized scan"));
    }
}
