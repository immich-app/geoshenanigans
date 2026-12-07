use super::*;
use crate::test_rng::Rng;
use crate::{cell_id_at_level, DEFAULT_ADMIN_CELL_LEVEL};

fn files(f: &PlaceFileBytes) -> PlaceFiles {
    PlaceFiles::open(FileBytes::Owned(f.cells.clone()), FileBytes::Owned(f.nodes.clone()), FileBytes::Owned(f.hidden.clone())).unwrap()
}

/// A visible node of its type's rank.
fn node(lat: f32, lng: f32, name_id: u32, place_type: u8) -> PlaceNode {
    PlaceNode { lat, lng, name_id, place_type, _pad1: 0, rank_address: base_rank(place_type), parent_poly_id: NO_DATA }
}

fn same(a: &PlaceNode, b: &PlaceNode) -> bool {
    a.lat.to_bits() == b.lat.to_bits() && a.lng.to_bits() == b.lng.to_bits() && a.name_id == b.name_id
        && a.place_type == b.place_type && a._pad1 == b._pad1 && a.rank_address == b.rank_address
        && a.parent_poly_id == b.parent_poly_id
}

/// Nodes around a few towns (many to a cell, more than a block to some), a few far away, some
/// promoted, labels and other hidden nodes among them, names up to 2^27 and both zeros.
fn random_nodes(rng: &mut Rng, n: usize) -> Vec<PlaceNode> {
    let towns = [(52.37f64, 4.89f64), (-33.87, 151.21), (0.0, 0.0), (64.1, -21.9), (-0.0, -179.99)];
    (0..n)
        .map(|i| {
            let (lat, lng) = towns[(rng.next() % towns.len() as u64) as usize];
            let spread = if rng.next() % 8 == 0 { 20.0 } else { 0.3 };
            let mut pn = node(
                (lat + rng.range(-spread, spread)).clamp(-89.9, 89.9) as f32,
                (lng + rng.range(-spread, spread)).clamp(-179.99, 179.99) as f32,
                (rng.next() % (1 << 27)) as u32 >> (rng.next() % 27),
                (rng.next() % 7) as u8,
            );
            if i % 11 == 3 {
                pn.lat = if i % 2 == 0 { 0.0 } else { -0.0 };
            }
            if rng.next() % 3 == 0 && PROMOTABLE_RANKS.contains(&pn.rank_address) {
                pn.rank_address += PLACE_NODE_PROMOTION;
            }
            match rng.next() % 10 {
                0 => {
                    pn._pad1 = PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF;
                    pn.parent_poly_id = (rng.next() % 5000) as u32;
                    pn.rank_address = 0;
                    // Most labels carry their polygon's name.
                    if rng.next() % 4 != 0 {
                        pn.name_id = NO_DATA;
                    }
                }
                1 => {
                    pn._pad1 = PLACE_FLAG_HIDDEN;
                    pn.rank_address = 0;
                }
                _ => {}
            }
            pn
        })
        .collect()
}

#[test]
fn every_node_reads_back_at_its_id_and_every_visible_one_in_its_cell() {
    let mut rng = Rng::new(20261113);
    for n in [0usize, 1, 63, 64, 65, 200, 3000] {
        let nodes = random_nodes(&mut rng, n);
        let (bytes, ids) = encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
        let f = files(&bytes);
        assert_eq!(f.count() as usize, n);
        let visible = nodes.iter().filter(|pn| pn._pad1 == 0).count();
        assert_eq!(f.visible() as usize, visible);
        for (i, pn) in nodes.iter().enumerate() {
            assert_eq!((ids[i] < f.visible()), pn._pad1 == 0, "node {i}");
            assert!(same(&f.node(ids[i]).unwrap(), pn), "node {i} of {n}");
            if pn._pad1 == 0 {
                let (first, end) = f.cell_rows(cell_id_at_level(pn.lat as f64, pn.lng as f64, DEFAULT_ADMIN_CELL_LEVEL));
                assert!(first <= ids[i] && ids[i] < end, "node {i}'s cell holds it");
            }
        }
        assert!(f.node(f.count()).is_none());
        // A cell's rows, all of them in it, read in one pass.
        let mut seen = 0;
        for (i, pn) in nodes.iter().enumerate().filter(|(_, pn)| pn._pad1 == 0) {
            let cell = cell_id_at_level(pn.lat as f64, pn.lng as f64, DEFAULT_ADMIN_CELL_LEVEL);
            let (first, end) = f.cell_rows(cell);
            let mut rows = Vec::new();
            f.for_rows(first, end, |row, got| {
                assert_eq!(cell_id_at_level(got.lat as f64, got.lng as f64, DEFAULT_ADMIN_CELL_LEVEL), cell);
                rows.push(row);
            });
            assert_eq!(rows, (first..end).collect::<Vec<_>>());
            assert!(rows.contains(&ids[i]));
            seen += 1;
        }
        assert_eq!(seen, visible);
    }
}

#[test]
fn cells_rows_gives_each_asked_cells_rows_once_in_row_order() {
    let mut rng = Rng::new(20261207);
    for n in [0usize, 1, 63, 64, 65, 200, 3000] {
        let nodes = random_nodes(&mut rng, n);
        let (bytes, _) = encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
        let f = files(&bytes);
        // The cells and their rows, as the strict decoder reads them.
        let (cells, rows) = decode_cells(&bytes.cells).unwrap();
        let rows_of: Vec<(u64, (u32, u32))> = cells.iter().enumerate()
            .map(|(k, &(key, first))| ((key as u64) << 32, (first, cells.get(k + 1).map_or(rows, |c| c.1))))
            .collect();
        let mut asked: Vec<u64> = rows_of.iter().map(|c| c.0).collect();
        // Cells without nodes, and ids of no level-10 cell.
        asked.push(cell_id_at_level(10.0, 10.0, DEFAULT_ADMIN_CELL_LEVEL));
        asked.push(cell_id_at_level(52.37, 4.89, 20));
        asked.push(1);
        for take in [1usize, 2, 7, 40, 200, asked.len()] {
            // Repeats, in any order: neighbours in a sample's cells walk on from the one before.
            let pick: Vec<u64> = (0..take).map(|_| asked[(rng.next() % asked.len() as u64) as usize]).collect();
            let mut want: Vec<(u32, u32)> = pick.iter().filter_map(|c| rows_of.iter().find(|r| r.0 == *c).map(|r| r.1)).collect();
            want.sort_unstable();
            want.dedup();
            let mut got = Vec::new();
            f.cells_rows(pick.iter().copied(), |first, end| got.push((first, end)));
            assert_eq!(got, want, "{n} nodes, {take} cells");
            for c in &pick {
                assert_eq!(f.cell_rows(*c), rows_of.iter().find(|r| r.0 == *c).map_or((0, 0), |r| r.1));
            }
        }
    }
}

#[test]
fn skip_gammas_sums_the_codes_gamma_at_reads() {
    // Codes of every length to 63 bits, at every bit of a byte.
    let mut rng = Rng::new(5);
    let values: Vec<u32> = (0..3000)
        .map(|k| match k % 5 {
            0 => (rng.next() as u32).max(1),
            1 => (rng.next() % 300) as u32 + 1,
            2 => ((rng.next() as u32) >> (rng.next() % 32)).max(1),
            _ => (rng.next() % 4) as u32 + 1,
        })
        .collect();
    let mut bits: Vec<bool> = Vec::new();
    for &v in &values {
        let n = 31 - v.leading_zeros();
        bits.extend(std::iter::repeat(false).take(n as usize));
        bits.push(true);
        bits.extend((0..n).map(|i| v >> i & 1 != 0));
    }
    let b: Vec<u8> = bits.chunks(8).map(|c| c.iter().enumerate().fold(0u8, |a, (i, &x)| a | (x as u8) << i)).collect();
    let mut starts = vec![0usize];
    for &v in &values {
        starts.push(starts.last().unwrap() + 2 * (31 - v.leading_zeros() as usize) + 1);
    }
    for from in (0..values.len()).step_by(7) {
        for r in [0usize, 1, 2, 5, 31, 63, 64, 200] {
            let r = r.min(values.len() - from);
            let want: u64 = values[from..from + r].iter().map(|&v| u64::from(v)).sum();
            assert_eq!(skip_gammas(&b, starts[from], r, 9), Some((9 + want, starts[from + r])), "from {from}, {r} codes");
        }
    }
    // A code past 32 bits: 40 zeros first.
    assert_eq!(skip_gammas(&[0, 0, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF], 0, 1, 0), None);
}

#[test]
fn each_label_gives_its_polygon_name_and_position_in_row_order() {
    let mut rng = Rng::new(20261123);
    for n in [0usize, 1, 200, 3000] {
        let nodes = random_nodes(&mut rng, n);
        let (bytes, ids) = encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
        let f = files(&bytes);
        let mut want: Vec<(u32, u32, u32, u32, u32)> = nodes.iter().zip(&ids)
            .filter(|(pn, _)| pn._pad1 & PLACE_FLAG_LABEL_OF != 0)
            .map(|(pn, &id)| (id, pn.parent_poly_id, pn.name_id, pn.lat.to_bits(), pn.lng.to_bits()))
            .collect();
        want.sort_unstable();
        let mut got = Vec::new();
        f.for_each_label(|polygon, pn| got.push((polygon, pn.name_id, pn.lat.to_bits(), pn.lng.to_bits())));
        assert_eq!(got, want.iter().map(|&(_, polygon, name, lat, lng)| (polygon, name, lat, lng)).collect::<Vec<_>>(), "{n} nodes");
    }
}

#[test]
fn a_cell_without_nodes_has_no_rows() {
    let nodes = [node(52.37, 4.89, 1, 0), node(52.38, 4.90, 2, 1)];
    let (bytes, _) = encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
    let f = files(&bytes);
    assert_eq!(f.cell_rows(cell_id_at_level(-33.87, 151.21, DEFAULT_ADMIN_CELL_LEVEL)), (0, 0));
    // An id that is no level-10 cell's.
    assert_eq!(f.cell_rows(cell_id_at_level(52.37, 4.89, 20)), (0, 0));
}

#[test]
fn files_no_builder_writes_are_refused_at_open() {
    let (bytes, _) = encode(&random_nodes(&mut Rng::new(7), 100), DEFAULT_ADMIN_CELL_LEVEL);
    let open = |cells: &[u8], nodes: &[u8], hidden: &[u8]| {
        PlaceFiles::open(FileBytes::Owned(cells.to_vec()), FileBytes::Owned(nodes.to_vec()), FileBytes::Owned(hidden.to_vec()))
    };
    assert!(open(&bytes.cells, &bytes.nodes, &bytes.hidden).is_ok());
    assert!(open(&bytes.cells, &bytes.nodes[..bytes.nodes.len() - 1], &bytes.hidden).is_err());
    assert!(open(&bytes.cells, &bytes.nodes[..4], &bytes.hidden).is_err());
    assert!(open(&bytes.cells[..bytes.cells.len() - 3], &bytes.nodes, &bytes.hidden).is_err());
    assert!(open(&bytes.cells, &bytes.nodes, &bytes.hidden[..bytes.hidden.len() - 1]).is_err());
    // A footer counting more rows than the table holds entries for.
    let mut more = bytes.nodes.clone();
    let at = more.len() - 8;
    more[at..at + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(open(&bytes.cells, &more, &bytes.hidden).is_err());
}

#[test]
fn damaged_blocks_and_cells_read_without_a_panic() {
    let mut rng = Rng::new(99);
    let (bytes, _) = encode(&random_nodes(&mut rng, 500), DEFAULT_ADMIN_CELL_LEVEL);
    let read = |f: &PlaceFiles| {
        f.for_rows(0, f.visible(), |_, _| {});
        for id in 0..f.count() + 2 {
            let _ = f.node(id);
        }
        for pn in [node(52.37, 4.89, 0, 0), node(0.0, 0.0, 0, 0), node(-33.87, 151.21, 0, 0)] {
            let (first, end) = f.cell_rows(cell_id_at_level(pn.lat as f64, pn.lng as f64, DEFAULT_ADMIN_CELL_LEVEL));
            assert!(first <= end && end <= f.visible());
            f.for_rows(first, end, |_, _| {});
        }
    };
    for _ in 0..2000 {
        let (mut cells, mut nodes, mut hidden) = (bytes.cells.clone(), bytes.nodes.clone(), bytes.hidden.clone());
        for _ in 0..1 + rng.next() % 4 {
            // Keep the footers, so the files open with whole cells and hidden rows.
            let at = (rng.next() % (nodes.len() as u64 - 8)) as usize;
            nodes[at] = rng.next() as u8;
            let c = (rng.next() % (cells.len() - CELLS_FOOTER_BYTES) as u64) as usize;
            cells[c] = rng.next() as u8;
            let h = (rng.next() % (hidden.len() - HIDDEN_FOOTER_BYTES) as u64) as usize;
            hidden[h] = rng.next() as u8;
        }
        let open = |cells: &[u8]| PlaceFiles::open(FileBytes::Owned(cells.to_vec()), FileBytes::Owned(nodes.clone()), FileBytes::Owned(hidden.clone()));
        read(&open(&bytes.cells).unwrap());
        // Damaged cells may not open (the keys' footer or directory); when they do, they read.
        if let Ok(f) = open(&cells) {
            read(&f);
        }
    }
}

#[test]
fn place_cells_round_trip_through_the_strict_decoder_which_refuses_any_other_file() {
    let mut rng = Rng::new(20261206);
    for n in [0usize, 1, 2, 63, 64, 65, 255, 256, 257, 1000, 5000] {
        let shift = 1 + (rng.next() % 12) as u32;
        let (mut cells, mut key, mut first) = (Vec::new(), 0u64, 0u32);
        for _ in 0..n {
            key += 1 + rng.next() % 40;
            cells.push(((key << shift | 1 << (shift - 1)) as u32, first));
            first += 1 + ((rng.next() % 3000) as u32 >> (rng.next() % 12));
        }
        let file = encode_cells(&cells, first).unwrap();
        assert_eq!(decode_cells(&file).unwrap(), (cells.clone(), first), "{n} cells");
        let f = Cells::read(&file, first).unwrap();
        assert_eq!((f.n, f.shift), (n, if n == 0 { 0 } else { shift }));
        for _ in 0..200 {
            let mut bad = file.clone();
            let at = (rng.next() % file.len() as u64) as usize;
            bad[at] ^= 1 << (rng.next() % 8);
            // A flip is refused, or is another set's encoding (a key's low bit, say).
            if let Ok((c, rows)) = decode_cells(&bad) {
                assert_ne!((&c, rows), (&cells, first), "{n} cells, byte {at}");
                assert_eq!(encode_cells(&c, rows).unwrap(), bad, "{n} cells, byte {at}");
            }
        }
        assert!(decode_cells(&file[..file.len() - 1]).is_err());
        let mut longer = file.clone();
        longer.insert(0, 0);
        assert!(decode_cells(&longer).is_err());
    }
    // What the encoder refuses.
    let out = |cells: &[(u32, u32)], rows: u32| encode_cells(cells, rows).map(|_| ()).map_err(|e| e.to_string());
    assert!(out(&[(0x300, 0), (0x100, 1)], 2).unwrap_err().contains("key order"));
    assert!(out(&[(0x100, 0), (0x300, 0)], 2).unwrap_err().contains("without rows"));
    assert!(out(&[(0x100, 0), (0x280, 1)], 2).unwrap_err().contains("two levels"));
    assert!(out(&[(0x100, 0)], 0).unwrap_err().contains("without rows"));
    assert!(out(&[(0, 0)], 1).unwrap_err().contains("no cell"));
    assert!(out(&[], 1).unwrap_err().contains("without a cell"));
}

#[test]
fn order_keys_order_the_floats_and_come_back() {
    let floats = [f32::NEG_INFINITY, -180.0, -1.5, -f32::MIN_POSITIVE, -0.0, 0.0, f32::MIN_POSITIVE, 1.5, 180.0, f32::INFINITY];
    for w in floats.windows(2) {
        assert!(order_key(w[0].to_bits()) < order_key(w[1].to_bits()), "{} < {}", w[0], w[1]);
    }
    for f in floats {
        assert_eq!(from_order_key(order_key(f.to_bits())), f.to_bits());
    }
}

fn hex(s: &str) -> Vec<u8> {
    (0..s.len() / 2).map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap()).collect()
}

#[test]
fn place_grid_vector_contains_an_aligned_block_and_an_off_grid_block() {
    let rows = crate::exact_pip::tests::testdata_rows("place_files.tsv");
    let row = rows.iter().find(|r| r[0] == "rows on the place grid and a block off it").unwrap();
    let f = PlaceFiles::open(FileBytes::Owned(hex(&row[2])), FileBytes::Owned(hex(&row[3])), FileBytes::Owned(hex(&row[4]))).unwrap();
    let exponents: Vec<_> = (0..(f.visible() as usize).div_ceil(BLOCK_ROWS))
        .map(|b| f.block(b).unwrap().k)
        .collect();
    assert_eq!(exponents, [GRID_K, 0]);
}

#[test]
fn place_files_read_as_the_shared_vectors_say_and_the_test_encoder_writes_them() {
    let rows = crate::exact_pip::tests::testdata_rows("place_files.tsv");
    for r in &rows {
        assert_eq!(r.len(), 5, "{r:?}");
        let logical: Vec<(PlaceNode, u32)> = r[1]
            .split(';')
            .filter(|s| !s.is_empty())
            .map(|s| {
                let f: Vec<&str> = s.split(',').collect();
                let n = |k: usize| f[k].parse::<u32>().unwrap();
                let pn = PlaceNode {
                    lat: f32::from_bits(u32::from_str_radix(f[0], 16).unwrap()),
                    lng: f32::from_bits(u32::from_str_radix(f[1], 16).unwrap()),
                    name_id: n(2),
                    place_type: n(3) as u8,
                    _pad1: n(4) as u8,
                    rank_address: n(7) as u8,
                    parent_poly_id: n(5),
                };
                (pn, n(6))
            })
            .collect();
        let (cells, nodes, hidden) = (hex(&r[2]), hex(&r[3]), hex(&r[4]));
        let ours = encode_logical(&logical);
        assert_eq!((&ours.cells, &ours.nodes, &ours.hidden), (&cells, &nodes, &hidden), "{}", r[0]);
        let f = PlaceFiles::open(FileBytes::Owned(cells), FileBytes::Owned(nodes), FileBytes::Owned(hidden)).unwrap();
        assert_eq!(f.count() as usize, logical.len(), "{}", r[0]);
        for (id, (pn, key)) in logical.iter().enumerate() {
            assert!(same(&f.node(id as u32).unwrap(), pn), "{} node {id}", r[0]);
            if *key != NO_DATA {
                let (first, end) = f.cell_rows((*key as u64) << 32);
                assert!(first <= id as u32 && (id as u32) < end, "{} node {id}'s cell", r[0]);
            }
        }
    }
    assert!(rows.len() >= 9);
}

#[test]
fn the_last_block_of_the_most_rows_ends_at_the_read_end() {
    // 2^32 - 1 rows: the last block, 2^26 - 1, would end at 2^32, past u32.
    let last = (u32::MAX as usize) / BLOCK_ROWS;
    assert_eq!(block_end(last, u32::MAX), u32::MAX);
    assert_eq!(block_end(last - 1, u32::MAX), (last * BLOCK_ROWS) as u32);
    assert_eq!(block_end(0, 10), 10);
    assert_eq!(block_end(0, 64), 64);
    assert_eq!(block_end(1, 200), 128);
}

#[test]
fn a_visible_rows_top_type_bit_promotes_the_node_by_2() {
    // A promoted village ranks 18 and a quarter 24; the bit is all that differs from the rows of
    // the unpromoted ones.
    for (place_type, rank) in [(2u8, 18u8), (6, 24)] {
        let plain = node(1.0, 1.0, 3, place_type);
        let promoted = PlaceNode { rank_address: rank, ..plain };
        let (a, _) = encode(&[plain], DEFAULT_ADMIN_CELL_LEVEL);
        let (b, _) = encode(&[promoted], DEFAULT_ADMIN_CELL_LEVEL);
        // One row: the block's mask holds its one type field, the bit 16 fields up.
        assert_eq!(u32_at(&a.nodes, 0), 1 << place_type);
        assert_eq!(u32_at(&b.nodes, 0), 1 << (place_type + 16));
        assert_eq!(a.nodes[MASK_BYTES..], b.nodes[MASK_BYTES..]);
        assert_eq!(files(&b).node(0).unwrap().rank_address, rank);
        assert_eq!(files(&a).node(0).unwrap().rank_address, rank - PLACE_NODE_PROMOTION);
    }
}

#[test]
fn a_row_promoting_a_node_no_relation_promotes_is_left_out() {
    // A neighbourhood (24) and a node of no place type (15, rank 0) with the promoted bit: no
    // builder writes either (place_files.h refuses them), and the reader reads neither.
    for place_type in [5u8, 15] {
        let (mut f, _) = encode(&[node(1.0, 1.0, 3, place_type)], DEFAULT_ADMIN_CELL_LEVEL);
        assert_eq!(u32_at(&f.nodes, 0), 1 << place_type);
        f.nodes[..MASK_BYTES].copy_from_slice(&(1u32 << (place_type + 16)).to_le_bytes());
        let p = files(&f);
        assert!(p.node(0).is_none(), "type {place_type}");
        let mut rows = 0;
        p.for_rows(0, 1, |_, _| rows += 1);
        assert_eq!(rows, 0, "type {place_type}");
    }
}

#[test]
fn a_block_of_grid_coordinates_holds_their_units_and_one_off_it_its_order_keys() {
    let unit = 1.0 / 65536.0;
    let on = [node(52.0 + 3.0 * unit, 4.5, 1, 0), node(52.0, 4.5 + 7.0 * unit, 2, 1)];
    let (a, _) = encode(&on, DEFAULT_ADMIN_CELL_LEVEL);
    let table = a.nodes.len() - FOOTER_BYTES - TABLE_ENTRY_BYTES;
    assert_eq!(a.nodes[table + 15], GRID_K as u8);
    assert_eq!(u32_at(&a.nodes, table), (52 + 90) << 16);
    assert_eq!(a.nodes[table + 12..table + 14], [2, 3]);
    let off = [on[0], node(52.0 + unit / 2.0, 4.5, 2, 1)];
    let (b, _) = encode(&off, DEFAULT_ADMIN_CELL_LEVEL);
    assert_eq!(b.nodes[b.nodes.len() - FOOTER_BYTES - 1], 0);
    for (bytes, nodes) in [(&a, &on), (&b, &off)] {
        let f = files(bytes);
        for (id, pn) in nodes.iter().enumerate() {
            assert!(same(&f.node(id as u32).unwrap(), pn));
        }
    }
    // -0.0 is off the grid (its units would read back as 0.0).
    assert_eq!(grid_units(-0.0, LAT_OFFSET), None);
    assert_eq!(grid_units(0.0, LAT_OFFSET), Some(90 << 16));
    assert_eq!(grid_units(-90.0, LAT_OFFSET), Some(0));
    assert_eq!(grid_units(90.0, LAT_OFFSET), Some(180 << 16));
    assert_eq!(grid_units(180.0, LNG_OFFSET), Some(360 << 16));
    assert_eq!(grid_units(90.0 + unit, LAT_OFFSET), None);
}

#[test]
fn place_hidden_round_trips_through_the_strict_decoder_which_refuses_any_other_file() {
    let mut rng = Rng::new(20261207);
    for n in [0usize, 1, 2, 50, 700] {
        let rows: Vec<HiddenRow> = (0..n)
            .map(|i| {
                let parent = if rng.next() % 3 == 0 { 0 } else { 1 + (rng.next() % 40_000) as u32 };
                let name = if parent != 0 && rng.next() % 4 != 0 { NO_DATA } else { (rng.next() as u32) >> (2 + rng.next() % 30) };
                HiddenRow { lat: (i as f32 * 0.5).to_bits(), lng: rng.next() as u32, parent, place_type: (rng.next() % 12) as u32, name }
            })
            .collect();
        let file = encode_hidden(&rows).unwrap();
        let (back, wp, wt) = decode_hidden(&file).unwrap();
        assert_eq!(back, rows, "{n} rows");
        assert_eq!((wp, wt), hidden_widths(&rows));
        let h = Hidden::read(&file).unwrap();
        assert_eq!(h.rows as usize, n);
        assert_eq!(h.names, rows.iter().filter(|r| r.name != NO_DATA).count());
        for _ in 0..200 {
            let mut bad = file.clone();
            let at = (rng.next() % file.len() as u64) as usize;
            bad[at] ^= 1 << (rng.next() % 8);
            // A flip is refused, or is another set's encoding (a coordinate's bit, say).
            if let Ok((r, _, _)) = decode_hidden(&bad) {
                assert_ne!(r, rows, "{n} rows, byte {at}");
                assert_eq!(encode_hidden(&r).unwrap(), bad, "{n} rows, byte {at}");
            }
        }
        assert!(decode_hidden(&file[..file.len() - 1]).is_err());
    }
    // A node that labels no polygon names itself.
    let unnamed = HiddenRow { lat: 0, lng: 0, parent: 0, place_type: 1, name: NO_DATA };
    assert!(encode_hidden(&[unnamed]).unwrap_err().to_string().contains("labels no polygon"));
    // The footer alone, for none.
    assert_eq!(encode_hidden(&[]).unwrap(), [&[0u8; 12][..], HIDDEN_MAGIC].concat());
}

#[test]
fn a_label_of_its_polygons_name_reads_no_name_in_every_walk() {
    let mut nodes = vec![node(52.37, 4.89, 1, 0)];
    for (i, name) in [NO_DATA, 7, NO_DATA, 9].into_iter().enumerate() {
        nodes.push(PlaceNode { _pad1: PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF, parent_poly_id: 10 + i as u32, rank_address: 0, name_id: name, ..node(1.0, 2.0, 0, 3) });
    }
    nodes.push(PlaceNode { _pad1: PLACE_FLAG_HIDDEN, rank_address: 0, ..node(3.0, 4.0, 11, 2) });
    let (bytes, ids) = encode(&nodes, DEFAULT_ADMIN_CELL_LEVEL);
    let f = files(&bytes);
    for (pn, &id) in nodes.iter().zip(&ids) {
        assert!(same(&f.node(id).unwrap(), pn), "node {id}");
    }
    let mut walked = Vec::new();
    f.for_nodes(0, f.count(), |id, pn| walked.push((id, pn.name_id)));
    assert_eq!(walked.iter().map(|w| w.1).collect::<Vec<_>>(), [1, NO_DATA, 7, NO_DATA, 9, 11]);
    let mut from_third = Vec::new();
    f.for_nodes(3, f.count(), |_, pn| from_third.push(pn.name_id));
    assert_eq!(from_third, [NO_DATA, 9, 11]);
    let mut labels = Vec::new();
    f.for_each_label(|polygon, pn| labels.push((polygon, pn.name_id)));
    assert_eq!(labels, [(10, NO_DATA), (11, 7), (12, NO_DATA), (13, 9)]);
}
