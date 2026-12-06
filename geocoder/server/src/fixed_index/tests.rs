use super::*;
use crate::exact_pip::tests::testdata_rows;
use crate::test_rng::Rng;

struct Vector {
    what: String,
    values: Vec<u32>,
    file: Vec<u8>,
}

/// geocoder/testdata/fixed_index.tsv, written by the builder's encoder.
fn shared_vectors() -> Vec<Vector> {
    testdata_rows("fixed_index.tsv")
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
    let vectors = shared_vectors();
    assert!(vectors.len() >= 15);
    for v in &vectors {
        assert_eq!(encode(&v.values).unwrap(), v.file, "{}", v.what);
        assert_eq!(decoded(&v.file).unwrap(), v.values, "{}", v.what);
        let ix = FixedIndex::parse(&v.file).unwrap_or_else(|| panic!("{}", v.what));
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
fn random_sequences_round_trip_and_read_at_random() {
    let mut rng = Rng::new(20261205);
    for _ in 0..300 {
        let n = (rng.next() % 3000) as usize;
        let step = 1u64 << (rng.next() % 33);
        let dead = rng.next() % 5;
        let v = random_values(&mut rng, n, step, dead);
        let file = encode(&v).unwrap();
        assert_eq!(decoded(&file).unwrap(), v);
        let ix = FixedIndex::parse(&file).unwrap();
        for i in 0..v.len() {
            assert_eq!(ix.get(i), Some(v[i]));
            if i + 1 < v.len() {
                assert_eq!(ix.pair(i), Some((v[i], v[i + 1])));
            }
        }
    }
}

#[test]
fn encoder_refuses_a_decreasing_value() {
    assert!(encode(&[5, 5, 4]).unwrap_err().to_string().contains("a decreasing value"));
}

#[test]
fn even_blocks_lie_on_their_line_and_take_a_bit_a_value() {
    assert_eq!(line(0, u32::MAX), 0);
    assert_eq!(line(255, 65536), 65535);
    assert_eq!(line(255, u32::MAX), u32::MAX - 65536);
    let even: Vec<u32> = (0..256).map(|k| 1000 + 37 * k).collect();
    let file = encode(&even).unwrap();
    let e = Entry::read(file[32..].first_chunk().unwrap());
    assert_eq!((e.w, e.span, e.offset), (1, 37 * 255, 0));
    assert_eq!(file.len(), 32 + ENTRY_BYTES + FOOTER_BYTES);
    assert_eq!(decoded(&file).unwrap(), even);
    // Equal values: no bits, the entry alone.
    assert_eq!(encode(&[9; 256]).unwrap().len(), ENTRY_BYTES + FOOTER_BYTES);
}

#[test]
fn decoder_refuses_what_the_encoder_never_writes() {
    let mut rng = Rng::new(7);
    let v = random_values(&mut rng, 600, 300, 0);
    let good = encode(&v).unwrap();
    assert_eq!(decoded(&good).unwrap(), v);
    let dir_at = good.len() - FOOTER_BYTES - 3 * ENTRY_BYTES;
    let (e0, e1) = (dir_at, dir_at + ENTRY_BYTES);
    assert!(good[e0 + 12] >= 2);
    let with = |edit: &dyn Fn(&mut Vec<u8>)| {
        let mut f = good.clone();
        edit(&mut f);
        decoded(&f).err().unwrap_or_default()
    };
    let add32 = |x: &mut Vec<u8>, at: usize, d: i64| {
        let v = u32::from_le_bytes(x[at..at + 4].try_into().unwrap());
        x[at..at + 4].copy_from_slice(&((v as i64 + d) as u32).to_le_bytes());
    };
    // A width one more or one less than the data gives, and one past 32 bits.
    assert!(!with(&|x| x[e0 + 12] += 1).is_empty());
    assert!(!with(&|x| x[e0 + 12] -= 1).is_empty());
    assert_eq!(with(&|x| x[e0 + 12] = 33), "a block of 33 bits a value");
    // A span or a residual other than the values give (a span off by one can be the span of
    // values each off by up to one, a file of other values; a span of 0 never is).
    assert!(!with(&|x| x[e0 + 4..e0 + 8].copy_from_slice(&[0; 4])).is_empty());
    assert!(!with(&|x| x[0] ^= 1).is_empty());
    // The second block's first value below the first block's last.
    assert_eq!(with(&|x| add32(x, e1, -400)), "a block whose first value is less than the value before it");
    // A directory offset off by one.
    assert_eq!(with(&|x| add32(x, e1 + 8, 1)), "block 1 is not where the blocks before it end");
    assert_eq!(with(&|x| {
        x.pop();
    }), "no OFX2 in its footer");
    assert_eq!(with(&|x| x.truncate(5)), "a file shorter than its footer");
    assert!(!with(&|x| {
        let n = x.len();
        x[n - 8..n - 4].copy_from_slice(&601u32.to_le_bytes());
    })
    .is_empty());
    // The values 10, 20 from origin 9 and residuals 1, 11: theirs, but not as the encoder writes
    // them (origin 10, residuals 0, 10).
    let mut other = vec![0xB1];
    other.extend(Entry { origin: 9, span: 10, offset: 0, w: 4 }.bytes());
    other.extend([2, 0, 0, 0]);
    other.extend(MAGIC);
    assert_eq!(decoded(&other).unwrap_err(), "a block other than its values' (its origin, width or residuals)");
    assert_eq!(encode(&[10, 20]).unwrap()[0], 0xA0);
    // A filling bit set past a block's last value: two values a residual of 3 bits apart.
    let mut two = encode(&[0, 4]).unwrap();
    assert_eq!(Entry::read(two[1..].first_chunk().unwrap()).w, 3);
    two[0] |= 0x80;
    assert_eq!(decoded(&two).unwrap_err(), "bits set past a block's last value");
    // parse refuses what its footer can't be; get and pair read a malformed block as None or a
    // value, never past the file.
    assert!(FixedIndex::parse(&good[..good.len() - 1]).is_none());
    let mut wild = good.clone();
    for b in wild[..].iter_mut().take(good.len() - FOOTER_BYTES) {
        *b = 0xff;
    }
    if let Some(ix) = FixedIndex::parse(&wild) {
        for i in 0..600 {
            let _ = ix.get(i);
            let _ = ix.pair(i);
            ix.prefetch(i);
        }
    }
}
