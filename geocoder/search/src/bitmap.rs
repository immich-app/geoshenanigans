use std::io::{self, Write};

const WORD_BITS: usize = u64::BITS as usize;
const BLOCK_WORDS: usize = 4;
const BLOCK_BITS: usize = BLOCK_WORDS * WORD_BITS;
const BLOCK_BYTES: usize = 4 + BLOCK_WORDS * 8;

pub(crate) struct BitmapBuilder {
    words: Vec<u64>,
    len: usize,
}

impl BitmapBuilder {
    pub fn new(len: usize) -> Self {
        Self { words: vec![0; len.div_ceil(WORD_BITS)], len }
    }

    pub fn insert(&mut self, i: usize) {
        let mask = 1 << (i % WORD_BITS);
        assert!(i < self.len);
        assert_eq!(self.words[i / WORD_BITS] & mask, 0, "duplicate polygon slot");
        self.words[i / WORD_BITS] |= mask;
    }

    pub fn write(&self, out: &mut impl Write) -> io::Result<()> {
        let mut rank = 0;
        for words in self.words.chunks(BLOCK_WORDS) {
            write_block(out, words, &mut rank)?;
        }
        Ok(())
    }
}

fn write_block(out: &mut impl Write, words: &[u64], rank: &mut u32) -> io::Result<()> {
    let mut bytes = [0; BLOCK_BYTES];
    bytes[..4].copy_from_slice(&rank.to_le_bytes());
    for (word, buf) in words.iter().zip(bytes[4..].chunks_exact_mut(8)) {
        buf.copy_from_slice(&word.to_le_bytes());
        *rank += word.count_ones();
    }
    out.write_all(&bytes)
}

pub(crate) struct BitmapStream<W> {
    out: W,
    words: [u64; BLOCK_WORDS],
    bits: usize,
    rank: u32,
}

impl<W: Write> BitmapStream<W> {
    pub fn new(out: W) -> Self {
        Self { out, words: [0; BLOCK_WORDS], bits: 0, rank: 0 }
    }

    pub fn push(&mut self, set: bool) -> io::Result<()> {
        self.words[self.bits / WORD_BITS] |= u64::from(set) << (self.bits % WORD_BITS);
        self.bits += 1;
        if self.bits == BLOCK_BITS {
            write_block(&mut self.out, &self.words, &mut self.rank)?;
            self.words = [0; BLOCK_WORDS];
            self.bits = 0;
        }
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<W> {
        if self.bits != 0 {
            write_block(&mut self.out, &self.words, &mut self.rank)?;
        }
        Ok(self.out)
    }
}

/// Keeping a cumulative rank beside its words bounds a lookup to one small block.
#[derive(Clone, Copy)]
pub(crate) struct Bitmap<'a> {
    bytes: &'a [u8],
    len: usize,
}

impl<'a> Bitmap<'a> {
    pub fn bytes(len: usize) -> usize {
        len.div_ceil(BLOCK_BITS) * BLOCK_BYTES
    }

    pub fn new(bytes: &'a [u8], len: usize) -> Option<Self> {
        Some(Self { bytes: bytes.get(..Self::bytes(len))?, len })
    }

    fn block(self, i: usize) -> &'a [u8] {
        &self.bytes[i * BLOCK_BYTES..][..BLOCK_BYTES]
    }

    fn sample(block: &[u8]) -> usize {
        u32::from_le_bytes(block[..4].try_into().unwrap()) as usize
    }

    fn word(block: &[u8], i: usize) -> u64 {
        u64::from_le_bytes(block[4 + i * 8..][..8].try_into().unwrap())
    }

    pub fn rank(self, i: usize) -> Option<(usize, bool)> {
        if i >= self.len {
            return None;
        }
        let block = self.block(i / BLOCK_BITS);
        let index = i / WORD_BITS % BLOCK_WORDS;
        let mask = 1 << (i % WORD_BITS);
        let word = Self::word(block, index);
        let mut within = (word & (mask - 1)).count_ones() as usize;
        for j in 0..index {
            within += Self::word(block, j).count_ones() as usize;
        }
        Some((Self::sample(block).checked_add(within)?, word & mask != 0))
    }

    pub fn select(self, rank: usize) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.len.div_ceil(BLOCK_BITS));
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if Self::sample(self.block(mid)) <= rank {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let i = lo.checked_sub(1)?;
        let block = self.block(i);
        let mut within = rank.checked_sub(Self::sample(block))?;
        for j in 0..BLOCK_WORDS {
            let mut w = Self::word(block, j);
            let count = w.count_ones() as usize;
            if within < count {
                for _ in 0..within {
                    w &= w - 1;
                }
                let bit = i * BLOCK_BITS + j * WORD_BITS + w.trailing_zeros() as usize;
                return (bit < self.len).then_some(bit);
            }
            within -= count;
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rank_and_select_across_empty_blocks_and_a_partial_word() {
        let len = 1203;
        let mut writer = BitmapBuilder::new(len);
        let ids = [0, 7, 63, 64, 255, 256, 1109, 1202];
        for id in ids {
            writer.insert(id);
        }
        let mut bytes = Vec::new();
        writer.write(&mut bytes).unwrap();
        let bits = Bitmap::new(&bytes, len).unwrap();
        for id in 0..len {
            assert_eq!(bits.rank(id), Some((ids.partition_point(|&x| x < id), ids.contains(&id))));
        }
        for (i, id) in ids.into_iter().enumerate() {
            assert_eq!(bits.select(i), Some(id));
        }
        assert_eq!(bits.select(ids.len()), None);
        assert_eq!(bits.rank(len), None);
    }

    #[test]
    fn streamed_blocks_match_ranked_bitmap_bytes() {
        for len in [0, 1, BLOCK_BITS - 1, BLOCK_BITS, BLOCK_BITS + 1, 4 * BLOCK_BITS + 3] {
            let mut expected = BitmapBuilder::new(len);
            let mut stream = BitmapStream::new(Vec::new());
            for i in 0..len {
                let set = i / BLOCK_BITS % 2 == 0 && i % 7 == 0;
                if set {
                    expected.insert(i);
                }
                stream.push(set).unwrap();
            }
            let mut bytes = Vec::new();
            expected.write(&mut bytes).unwrap();
            assert_eq!(stream.finish().unwrap(), bytes);
        }
    }

    #[test]
    fn a_full_block_is_spilled_on_the_last_bit() {
        struct BrokenSink;
        impl Write for BrokenSink {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> io::Result<()> { Ok(()) }
        }

        let mut stream = BitmapStream::new(BrokenSink);
        for _ in 1..BLOCK_BITS {
            stream.push(false).unwrap();
        }
        assert_eq!(stream.push(true).unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    #[should_panic(expected = "duplicate polygon slot")]
    fn a_second_slot_of_the_same_polygon_in_a_table_is_refused() {
        let mut table = BitmapBuilder::new(4);
        table.insert(3);
        table.insert(3);
    }
}
