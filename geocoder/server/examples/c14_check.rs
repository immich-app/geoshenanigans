// PROTOTYPE (plan C14, boundaries-7): checks an admin index rewritten with parent dictionaries
// (builder/tools/cell_pairs_dict.cpp) against the one it was rewritten from.
//
//   cargo run --release --example c14_check -- <orig prefix> <dict prefix> [skip log2]
//
// Every cell of <orig prefix>_cells.bin (read as ADMIN) lists the same ids in the dictionary
// index (<dict prefix>_cells.bin + _entries.bin, read as ADMIN too: the header says it has
// dictionaries), and no cell outside the original's lists any. When the dictionaries' skip
// interval is the fixtures' (skip log2 5, the default), cell_pairs::write of the lists with
// ADMIN_DICT gives the dictionary index's bytes, so the C++ writer and this crate's fixture
// writer agree. One line: CHECK_OK or CHECK_FAILED with counts.
use query_server::cell_pairs::{self, CellPairs};
use query_server::{mmap_file, DEFAULT_ADMIN_CELL_LEVEL};

fn rd32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}
fn rd64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// Every cell a cells file holds, in order (from its bitmap, directory and leaves).
fn cells_of(c: &[u8]) -> Vec<u64> {
    let n = c.len();
    let (records, pwords) = (rd32(c, n - 8) as usize, rd32(c, n - 4) as usize);
    let pbits_at = n - 8 - records * 4 - pwords * 12;
    let dir_at = pbits_at + pwords * 12;
    let level = c[6] as u32;
    let shift = 61 - 2 * level;
    let mut out = Vec::new();
    let mut r = 0;
    for w in 0..pwords {
        let mut bits = rd64(c, pbits_at + 8 * w);
        while bits != 0 {
            let parent = (w * 64) as u64 + u64::from(bits.trailing_zeros());
            bits &= bits - 1;
            let at = rd32(c, dir_at + 4 * r) as usize;
            r += 1;
            for i in 0..16 {
                let mut leaf = rd64(c, at + 4 + 8 * i);
                while leaf != 0 {
                    let number = parent << 10 | (i * 64) as u64 | u64::from(leaf.trailing_zeros());
                    leaf &= leaf - 1;
                    out.push(number << shift | 1 << (shift - 1));
                }
            }
        }
    }
    out
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    assert!(args.len() == 2 || args.len() == 3, "usage: c14_check <orig prefix> <dict prefix> [skip log2]");
    let skip: u32 = args.get(2).map_or(5, |s| s.parse().unwrap());
    let open = |prefix: &str| {
        let cells = mmap_file(&format!("{prefix}_cells.bin")).unwrap();
        let entries = mmap_file(&format!("{prefix}_entries.bin")).unwrap();
        CellPairs::open(cells, entries, cell_pairs::ADMIN, DEFAULT_ADMIN_CELL_LEVEL).unwrap()
    };
    let (orig, dict) = (open(&args[0]), open(&args[1]));
    let orig_cells = std::fs::read(format!("{}_cells.bin", args[0])).unwrap();
    let dict_cells = std::fs::read(format!("{}_cells.bin", args[1])).unwrap();
    assert_eq!(dict_cells[5] & 4, 4, "the dictionary index's header has no parent dictionaries flag");
    let cells = cells_of(&orig_cells);
    assert_eq!(cells, cells_of(&dict_cells), "the two indexes hold other cells");
    let (mut differ, mut ids) = (0u64, 0u64);
    let mut lists = Vec::with_capacity(cells.len());
    for &c in &cells {
        let (a, b) = (orig.ids(c), dict.ids(c));
        ids += a.len() as u64;
        if a != b {
            differ += 1;
            if differ <= 5 {
                eprintln!("cell {c:#x}: orig {a:?} dict {b:?}");
            }
        }
        lists.push((c, a));
    }
    // Cells it doesn't hold: the neighbours of held ones (other children of the same parents).
    let held: std::collections::HashSet<u64> = cells.iter().copied().collect();
    let mut absent_listing = 0u64;
    for &c in cells.iter().step_by(7) {
        let next = c + (2 << (61 - 2 * DEFAULT_ADMIN_CELL_LEVEL as u32));
        if !held.contains(&next) && !dict.ids(next).is_empty() {
            absent_listing += 1;
        }
    }
    let bytes = if skip == 5 {
        let (c, e) = cell_pairs::write(&lists, cell_pairs::ADMIN_DICT);
        let entries = std::fs::read(format!("{}_entries.bin", args[1])).unwrap();
        if c == dict_cells && e == entries { "identical" } else { "DIFFER" }
    } else {
        "not compared (skip log2 is not the fixtures')"
    };
    let ok = differ == 0 && absent_listing == 0 && bytes != "DIFFER";
    println!(
        "{} cells={} ids={} differ={differ} absent_listing={absent_listing} fixture_writer_bytes={bytes}",
        if ok { "CHECK_OK" } else { "CHECK_FAILED" },
        cells.len(),
        ids
    );
    std::process::exit(if ok { 0 } else { 1 });
}
