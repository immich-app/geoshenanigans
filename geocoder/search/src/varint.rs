//! LEB128 unsigned varints (postings, prefix table, extra names).

pub fn put(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// The varint at `*pos`, read within `buf`, moving past it: None for one cut short by the end of
/// `buf` or over 64 bits (a tenth byte of more than the 64th bit).
pub fn try_get(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        if shift == 63 && b > 1 {
            return None;
        }
        // The shift stays below 64: a tenth byte that gets here is 0 or 1, the varint's last.
        v |= ((b & 0x7F) as u64) << shift;
        if b < 0x80 {
            return Some(v);
        }
        shift += 7;
    }
}

/// A signed value as its magnitude and a low sign bit.
pub fn signed(v: i64) -> u64 {
    (v.unsigned_abs() << 1) | u64::from(v < 0)
}

/// The value `signed` wrote; None for one past the i64 range.
pub fn from_signed(v: u64) -> Option<i64> {
    let magnitude = i64::try_from(v >> 1).ok()?;
    Some(if v & 1 != 0 { -magnitude } else { magnitude })
}

/// The bits the largest of some values takes: 0 when they are all zero.
pub fn width(max: u32) -> u8 {
    (u32::BITS - max.leading_zeros()) as u8
}

/// Values of `width` bits each, the first in the low bits of the first byte, in as many bytes as
/// they fill.
pub fn put_bits(out: &mut Vec<u8>, values: impl IntoIterator<Item = u32>, width: u8) {
    let (mut acc, mut held) = (0u64, 0u32);
    for v in values {
        acc |= u64::from(v) << held;
        held += u32::from(width);
        while held >= u8::BITS {
            out.push(acc as u8);
            acc >>= u8::BITS;
            held -= u8::BITS;
        }
    }
    if held > 0 {
        out.push(acc as u8);
    }
}

/// The `index`th value that put_bits wrote at `width` bits; None past the end of `bytes`.
pub fn get_bits(bytes: &[u8], index: usize, width: u8) -> Option<u32> {
    if width == 0 {
        return Some(0);
    }
    let bit = index.checked_mul(usize::from(width))?;
    let span = bytes.get(bit / 8..=(bit + usize::from(width) - 1) / 8)?;
    let acc = span.iter().rev().fold(0u64, |acc, &b| (acc << u8::BITS) | u64::from(b));
    u32::try_from((acc >> (bit % 8)) & ((1u64 << width) - 1)).ok()
}

/// Reads one unsigned 32-bit LEB128 from a buffered stream without reading ahead into the next value.
pub(crate) fn read_u32(r: &mut impl std::io::Read) -> std::io::Result<u32> {
    let mut value = 0;
    for shift in (0..u32::BITS).step_by(7) {
        let mut byte = [0];
        r.read_exact(&mut byte)?;
        let byte = u32::from(byte[0]);
        if byte > u32::MAX >> shift {
            break;
        }
        value |= (byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
    }
    Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "varint exceeds u32"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_values_stop_at_the_next_value_and_reject_overflow() {
        let mut bytes = Vec::new();
        put(&mut bytes, u64::from(u32::MAX));
        put(&mut bytes, 0);
        let mut reader = bytes.as_slice();
        assert_eq!(read_u32(&mut reader).unwrap(), u32::MAX);
        assert_eq!(read_u32(&mut reader).unwrap(), 0);
        assert_eq!(read_u32(&mut &[0x80][..]).unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        assert_eq!(read_u32(&mut &[0xff; 5][..]).unwrap_err().kind(), std::io::ErrorKind::InvalidData);
    }

    #[test]
    fn packed_values_round_trip_at_every_width() {
        for width in 0..=u32::BITS as u8 {
            let max = if width == 0 { 0 } else { u32::MAX >> (u32::BITS - u32::from(width)) };
            let values: Vec<u32> =
                (0..67u32).map(|i| if i % 3 == 0 { max } else { i.wrapping_mul(2_654_435_761) & max }).collect();
            assert_eq!(super::width(*values.iter().max().unwrap()), width);
            let mut b = vec![0xAA];
            put_bits(&mut b, values.iter().copied(), width);
            assert_eq!(b.len() - 1, (values.len() * usize::from(width)).div_ceil(8));
            for (i, &v) in values.iter().enumerate() {
                assert_eq!(get_bits(&b[1..], i, width), Some(v), "width {width} value {i}");
            }
            assert_eq!(get_bits(&b[1..], values.len() + usize::from(width > 0) * 8, width), (width == 0).then_some(0));
        }
    }

    #[test]
    fn signed_values_round_trip() {
        for v in [0i64, 1, -1, 63, -64, i64::MAX, -i64::MAX] {
            assert_eq!(from_signed(signed(v)), Some(v));
        }
        assert_eq!(signed(-3), 7);
    }

    #[test]
    fn round_trips() {
        let mut b = Vec::new();
        for v in [0u64, 1, 127, 128, 300, 1 << 40, u64::MAX] {
            put(&mut b, v);
        }
        let mut p = 0;
        for v in [0u64, 1, 127, 128, 300, 1 << 40, u64::MAX] {
            assert_eq!(try_get(&b, &mut p), Some(v));
        }
        assert_eq!(p, b.len());
    }

    #[test]
    fn try_get_stops_at_the_end_of_its_buffer() {
        let mut b = Vec::new();
        put(&mut b, 300);
        let (mut at, mut cut) = (0, 0);
        assert_eq!(try_get(&b, &mut at), Some(300));
        assert_eq!(try_get(&b[..1], &mut cut), None);
        assert_eq!(try_get(&[0x80; 11], &mut 0), None);
    }

    #[test]
    fn try_get_refuses_a_value_past_64_bits() {
        let tenth = |b: u8| [[0xFF; 9].as_slice(), &[b]].concat();
        // The tenth byte holds the 64th bit alone.
        assert_eq!(try_get(&tenth(0x01), &mut 0), Some(u64::MAX));
        assert_eq!(try_get(&[[0x80; 9].as_slice(), &[0x01]].concat(), &mut 0), Some(1 << 63));
        assert_eq!(try_get(&tenth(0x00), &mut 0), Some(u64::MAX >> 1));
        // More than that is no value, whatever its low bits.
        for b in [0x02, 0x03, 0x7F, 0x81] {
            assert_eq!(try_get(&[tenth(b), vec![0x00]].concat(), &mut 0), None, "{b:#x}");
        }
    }
}
