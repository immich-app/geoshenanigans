use super::*;
use crate::exact_pip::tests::testdata_rows;
use crate::test_rng::Rng;

struct Vector {
    what: String,
    values: Vec<u32>,
    file: Vec<u8>,
}

/// geocoder/testdata/offset_index.tsv, written by the builder's encoder.
fn shared_vectors() -> Vec<Vector> {
    testdata_rows("offset_index.tsv")
        .into_iter()
        .map(|r| {
            assert_eq!(r.len(), 3, "{r:?}");
            let mut values = Vec::new();
            for item in r[1].split(',').filter(|s| !s.is_empty()) {
                let (v, k) = match item.split_once('*') {
                    Some((v, k)) => (v.parse::<u32>().unwrap(), k.parse::<usize>().unwrap()),
                    None => (item.parse::<u32>().unwrap(), 1),
                };
                values.extend(std::iter::repeat_n(v, k));
            }
            let file = (0..r[2].len() / 2).map(|i| u8::from_str_radix(&r[2][2 * i..2 * i + 2], 16).unwrap()).collect();
            Vector { what: r[0].clone(), values, file }
        })
        .collect()
}

fn decoded(file: &[u8]) -> Result<Vec<u32>, String> {
    let mut v = Vec::new();
    decode(file, |x| v.push(x))?;
    Ok(v)
}

fn random_values(rng: &mut Rng, n: usize, max_step: u64, dead_one_in: u64) -> Vec<u32> {
    let mut x = rng.next() % 1_000_000;
    (0..n)
        .map(|_| {
            let v = x as u32;
            if dead_one_in == 0 || rng.next() % dead_one_in != 0 {
                x = (x + rng.next() % (max_step + 1)).min(u32::MAX as u64);
            }
            v
        })
        .collect()
}

#[test]
fn files_are_the_shared_vectors_byte_for_byte() {
    // Each vector's file decodes to its values, which encode back to it, and every value and pair
    // of neighbours reads at random.
    let vectors = shared_vectors();
    assert!(vectors.len() >= 15);
    for v in &vectors {
        assert_eq!(encode(&v.values).unwrap(), v.file, "{}", v.what);
        assert_eq!(decoded(&v.file).unwrap(), v.values, "{}", v.what);
        let ix = OffsetIndex::parse(&v.file).unwrap_or_else(|| panic!("{}", v.what));
        assert_eq!(ix.len(), v.values.len());
        for (i, &x) in v.values.iter().enumerate() {
            assert_eq!(ix.get(i), Some(x), "{} value {i}", v.what);
            if i + 1 < v.values.len() {
                assert_eq!(ix.pair(i), Some((x, v.values[i + 1])), "{} pair {i}", v.what);
            }
        }
        assert_eq!(ix.get(v.values.len()), None);
        assert_eq!(ix.pair(v.values.len().saturating_sub(1)), None);
    }
}

#[test]
fn select_finds_every_set_bit_of_a_word() {
    let mut rng = Rng::new(9);
    for _ in 0..2000 {
        let w = rng.next() & rng.next();
        let mut k = 0;
        for bit in 0..64 {
            if w >> bit & 1 != 0 {
                assert_eq!(select64(w, k), bit);
                k += 1;
            }
        }
    }
}

#[test]
fn random_sequences_round_trip_and_read_at_random() {
    let mut rng = Rng::new(20261205);
    for _ in 0..300 {
        let n = (rng.next() % 3000) as usize;
        let step = 1u64 << (rng.next() % 33);
        let dead = rng.next() % 5;
        let v = random_values(&mut rng, n, step, dead);
        let file = encode(&v).unwrap();
        assert_eq!(decoded(&file).unwrap(), v);
        let ix = OffsetIndex::parse(&file).unwrap();
        for i in 0..v.len() {
            assert_eq!(ix.get(i), Some(v[i]));
            if i + 1 < v.len() {
                assert_eq!(ix.pair(i), Some((v[i], v[i + 1])));
            }
        }
    }
}

/// The index of a value asked alone.
fn find(ix: &OffsetIndex, v: u32) -> Option<usize> {
    ix.find_ascending(v, &mut Ascending::default())
}

#[test]
fn find_gives_the_first_index_of_each_value_held_and_none_for_the_rest() {
    let mut rng = Rng::new(20261206);
    for round in 0..300 {
        let n = (rng.next() % 3000) as usize;
        let step = 1u64 << (rng.next() % 33);
        let dead = rng.next() % 5;
        let v = random_values(&mut rng, n, step, dead);
        let file = encode(&v).unwrap();
        let ix = OffsetIndex::parse(&file).unwrap();
        for (i, &x) in v.iter().enumerate() {
            let first = v.partition_point(|&y| y < x);
            assert_eq!(find(&ix, x), Some(first), "round {round} value {i}");
            for miss in [x.wrapping_sub(1), x.wrapping_add(1)] {
                if v.binary_search(&miss).is_err() {
                    assert_eq!(find(&ix, miss), None, "round {round} near value {i}");
                }
            }
        }
        for _ in 0..50 {
            let x = rng.next() as u32;
            assert_eq!(find(&ix, x), v.binary_search(&x).ok().map(|_| v.partition_point(|&y| y < x)), "round {round}");
        }
        for x in [0, u32::MAX] {
            assert_eq!(find(&ix, x), v.binary_search(&x).ok().map(|_| v.partition_point(|&y| y < x)), "round {round}");
        }
        // Ascending values, held or not, near each other or far apart, asked with one Ascending.
        let mut asked: Vec<u32> = (0..200)
            .map(|_| match rng.next() % 3 {
                0 if !v.is_empty() => v[(rng.next() % v.len() as u64) as usize],
                1 if !v.is_empty() => v[(rng.next() % v.len() as u64) as usize].wrapping_add(1),
                _ => rng.next() as u32,
            })
            .collect();
        asked.extend([0, u32::MAX]);
        asked.sort_unstable();
        asked.dedup();
        let mut at = Ascending::default();
        for &x in &asked {
            assert_eq!(ix.find_ascending(x, &mut at), v.binary_search(&x).ok().map(|_| v.partition_point(|&y| y < x)), "round {round} value {x}");
        }
        // Runs of neighbouring values, in a bucket or the next few.
        let mut at = Ascending::default();
        let mut x = v.first().copied().unwrap_or(0);
        for _ in 0..300 {
            assert_eq!(ix.find_ascending(x, &mut at), v.binary_search(&x).ok().map(|_| v.partition_point(|&y| y < x)), "round {round} value {x}");
            x = match x.checked_add(1 + (rng.next() % 4) as u32 * (step.min(1 << 20) as u32 / 2)) {
                Some(y) => y,
                None => break,
            };
        }
    }
    // Damaged files find without a panic.
    let v = random_values(&mut rng, 2000, 1000, 3);
    let file = encode(&v).unwrap();
    for _ in 0..3000 {
        let mut bad = file.clone();
        for _ in 0..1 + rng.next() % 4 {
            let at = (rng.next() % (file.len() as u64 - FOOTER_BYTES as u64)) as usize;
            bad[at] = rng.next() as u8;
        }
        if let Some(ix) = OffsetIndex::parse(&bad) {
            for _ in 0..20 {
                let _ = find(&ix, v[(rng.next() % v.len() as u64) as usize]);
                let _ = find(&ix, rng.next() as u32);
            }
        }
    }
}

#[test]
fn encoder_refuses_a_decreasing_value() {
    assert!(encode(&[5, 5, 4]).unwrap_err().to_string().contains("a decreasing value"));
}

#[test]
fn decoder_refuses_what_the_encoder_never_writes() {
    let mut rng = Rng::new(7);
    let v = random_values(&mut rng, 600, 300, 0);
    let good = encode(&v).unwrap();
    assert_eq!(decoded(&good).unwrap(), v);
    let dir_at = good.len() - FOOTER_BYTES - 12;
    let b1 = u32::from_le_bytes(good[dir_at + 4..dir_at + 8].try_into().unwrap()) as usize;
    assert!(good[4] >= 1);
    let with = |edit: &dyn Fn(&mut Vec<u8>)| {
        let mut f = good.clone();
        edit(&mut f);
        decoded(&f).err().unwrap_or_default()
    };
    // An l the rule doesn't give.
    assert!(!with(&|x| x[4] += 1).is_empty());
    assert!(!with(&|x| x[4] -= 1).is_empty());
    assert_eq!(with(&|x| x[4] = 24), "a block of 24 low bits");
    // The second block's base below the first block's last value.
    let below = (v[255] - 1).to_le_bytes();
    assert_eq!(with(&|x| x[b1..b1 + 4].copy_from_slice(&below)), "a block whose base is less than the value before it");
    // A truncated directory or footer, and another magic.
    assert!(!with(&|x| {
        let n = x.len();
        x.drain(n - FOOTER_BYTES - 2..n - FOOTER_BYTES);
    })
    .is_empty());
    assert_eq!(with(&|x| {
        x.pop();
    }), "no OIX1 in its footer");
    assert_eq!(with(&|x| x.truncate(5)), "a file shorter than its footer");
    // A directory entry off by one.
    let off = (b1 as u32 + 1).to_le_bytes();
    assert_eq!(with(&|x| x[dir_at + 4..dir_at + 8].copy_from_slice(&off)), "block 0 does not end where the next one starts");
    // A count of one more than the blocks hold.
    assert!(!with(&|x| {
        let n = x.len();
        x[n - 8..n - 4].copy_from_slice(&601u32.to_le_bytes());
    })
    .is_empty());
    // A filling bit past a block's low bits.
    let mut one = encode(&[0, 2048]).unwrap();
    assert_eq!(one[4], 3);
    one[HEAD_BYTES] |= 0x80;
    assert_eq!(decoded(&one).unwrap_err(), "bits set past a block's low bits");
    // parse refuses what its footer can't be; get and pair read a malformed block as None or a
    // value, never past the file.
    assert!(OffsetIndex::parse(&good[..good.len() - 1]).is_none());
    let mut wild = good.clone();
    for b in wild[..dir_at].iter_mut() {
        *b = 0xff;
    }
    if let Some(ix) = OffsetIndex::parse(&wild) {
        for i in 0..600 {
            let _ = ix.get(i);
            let _ = ix.pair(i);
        }
    }
}

/// The microbench of `get` and `pair` against a plain u32 array (arc_index.bin before the offset
/// index), warm and cold, over the u32 offsets of OFFSET_INDEX_BENCH_SRC (an arc_index.bin of
/// today's form: a fixed index, fixed_index.rs, whose values it decodes). Run by hand on a quiet
/// core:
///   OFFSET_INDEX_BENCH_SRC=.../arc_index.bin cargo test --release offset_index::tests::bench -- --ignored --nocapture
/// Warm: every page of both files resident, 2M random slots, best of 5 rounds, ns a lookup.
/// Cold: both files evicted from the page cache (posix_fadvise DONTNEED), 20k random slots in
/// one pass, ns a lookup and the major faults it took.
#[test]
#[ignore]
fn bench_against_a_u32_array() {
    use std::hint::black_box;
    use std::time::Instant;
    let Ok(src) = std::env::var("OFFSET_INDEX_BENCH_SRC") else {
        eprintln!("OFFSET_INDEX_BENCH_SRC not set");
        return;
    };
    // Each slot's offset and the end, and the plain u32 array of them.
    let mut offsets: Vec<u32> = Vec::new();
    crate::fixed_index::decode(&std::fs::read(&src).unwrap(), |v| offsets.push(v)).unwrap();
    let raw: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
    let n = offsets.len();
    let dir = std::env::var("TMPDIR").unwrap_or_else(|_| ".".into());
    let ef_path = format!("{dir}/offset_index_bench.oix");
    let u32_path = format!("{dir}/offset_index_bench.u32");
    std::fs::write(&ef_path, encode(&offsets).unwrap()).unwrap();
    std::fs::write(&u32_path, &raw).unwrap();
    let map = |p: &str| {
        let f = std::fs::File::open(p).unwrap();
        // SAFETY: the bench's own files, which nothing writes while they are mapped.
        (unsafe { memmap2::Mmap::map(&f) }.unwrap(), f)
    };
    let evict = |f: &std::fs::File| {
        use std::os::unix::io::AsRawFd;
        // SAFETY: a plain advice call on an open descriptor.
        unsafe {
            libc::fdatasync(f.as_raw_fd());
            libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
        }
    };
    let majflt = || {
        // SAFETY: getrusage fills the struct it is given.
        let mut r: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut r) };
        r.ru_majflt as u64
    };
    let mut rng = Rng::new(20261205);
    let warm_slots: Vec<usize> = (0..2_000_000).map(|_| (rng.next() % (n as u64 - 1)) as usize).collect();
    let cold_slots: Vec<usize> = (0..20_000).map(|_| (rng.next() % (n as u64 - 1)) as usize).collect();
    let u32_get = |b: &[u8], i: usize| u32::from_le_bytes([b[4 * i], b[4 * i + 1], b[4 * i + 2], b[4 * i + 3]]);
    let time = |slots: &[usize], f: &dyn Fn(usize) -> u64| {
        let t = Instant::now();
        let mut acc = 0u64;
        for &s in slots {
            acc = acc.wrapping_add(f(s));
        }
        black_box(acc);
        t.elapsed().as_nanos() as f64 / slots.len() as f64
    };
    println!("offsets {n}: u32 {} B, offset index {} B ({:.2} bits a slot)", raw.len(), std::fs::metadata(&ef_path).unwrap().len(),
        8.0 * std::fs::metadata(&ef_path).unwrap().len() as f64 / n as f64);
    {
        let (ef, _f1) = map(&ef_path);
        let (u, _f2) = map(&u32_path);
        let ix = OffsetIndex::parse(&ef).unwrap();
        for (i, &o) in offsets.iter().enumerate() {
            assert_eq!(ix.get(i), Some(o));
        }
        let mut best = [f64::MAX; 4];
        for _ in 0..5 {
            let r = [
                time(&warm_slots, &|s| u32_get(&u, s) as u64),
                time(&warm_slots, &|s| ix.get(s).unwrap() as u64),
                time(&warm_slots, &|s| (u32_get(&u, s) as u64) << 32 | u32_get(&u, s + 1) as u64),
                time(&warm_slots, &|s| {
                    let (a, b) = ix.pair(s).unwrap();
                    (a as u64) << 32 | b as u64
                }),
            ];
            for k in 0..4 {
                best[k] = best[k].min(r[k]);
            }
        }
        println!("warm ns a lookup: u32 get {:.2}, offset index get {:.2} ({:.2}x); u32 span {:.2}, offset index pair {:.2} ({:.2}x)",
            best[0], best[1], best[1] / best[0], best[2], best[3], best[3] / best[2]);
    }
    for round in 0..3 {
        let (ef, f1) = map(&ef_path);
        let (u, f2) = map(&u32_path);
        evict(&f1);
        evict(&f2);
        let m0 = majflt();
        let tu = time(&cold_slots, &|s| (u32_get(&u, s) as u64) << 32 | u32_get(&u, s + 1) as u64);
        let m1 = majflt();
        let ix = OffsetIndex::parse(&ef).unwrap();
        let te = time(&cold_slots, &|s| {
            let (a, b) = ix.pair(s).unwrap();
            (a as u64) << 32 | b as u64
        });
        let m2 = majflt();
        println!("cold round {round} ns a span: u32 {tu:.0} ({} major faults), offset index {te:.0} ({} major faults)", m1 - m0, m2 - m1);
    }
    let _ = std::fs::remove_file(&ef_path);
    let _ = std::fs::remove_file(&u32_path);
}
