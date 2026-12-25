// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./encoding/integer/rle_v2/delta.rs), Apache-2.0; see NOTICE.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Integer RLE v2 DELTA sub-encoding: a base, a delta base and bit-packed deltas.

use std::io::Read;

use crate::orc::error::OptionExt;

use crate::orc::encoding::integer::EncodingSign;
use crate::orc::encoding::integer::SignedEncoding;
#[cfg(test)]
use crate::orc::encoding::integer::VarintSerde;
use crate::orc::encoding::integer::util::extract_run_length_from_header;
use crate::orc::encoding::integer::util::read_ints;
use crate::orc::encoding::integer::util::read_varint_zigzagged;
use crate::orc::encoding::integer::util::rle_v2_decode_bit_width;
#[cfg(test)]
use crate::orc::encoding::integer::util::rle_v2_encode_bit_width;
#[cfg(test)]
use crate::orc::encoding::integer::util::write_aligned_packed_ints;
#[cfg(test)]
use crate::orc::encoding::integer::util::write_varint_zigzagged;
use crate::orc::encoding::util::read_u8;
use crate::orc::error::OrcError;
use crate::orc::error::OutOfSpecSnafu;
use crate::orc::error::Result;
#[cfg(test)]
use bytes::BufMut;

use super::NInt;
#[cfg(test)]
use crate::orc::encoding::integer::rle_v2::EncodingType;
#[cfg(test)]
use crate::orc::encoding::integer::rle_v2::MAX_RUN_LENGTH;
#[cfg(test)]
use bytes::BytesMut;

/// We use i64 and u64 for delta to make things easier and to avoid edge cases,
/// as for example for i16, the delta may be too large to represent in an i16.
// TODO: expand on the above
pub(crate) fn read_delta_values<N: NInt, R: Read, S: EncodingSign>(
    reader: &mut R,
    out_ints: &mut Vec<N>,
    deltas: &mut Vec<i64>,
    header: u8,
) -> Result<()> {
    // Encoding format:
    // 2 bytes header
    //   - 2 bits for encoding type (constant 3)
    //   - 5 bits for encoded delta bitwidth (0 to 64)
    //   - 9 bits for run length (1 to 512)
    // Base value (signed or unsigned) varint
    // Delta value signed varint
    // Sequence of delta values

    let encoded_delta_bit_width = (header >> 1) & 0x1f;
    // Uses same encoding table as for direct & patched base,
    // but special case where 0 indicates 0 width (for fixed delta)
    let delta_bit_width = if encoded_delta_bit_width == 0 {
        encoded_delta_bit_width as usize
    } else {
        rle_v2_decode_bit_width(encoded_delta_bit_width)
    };

    let second_byte = read_u8(reader)?;
    let length = extract_run_length_from_header(header, second_byte);

    let base_value = read_varint_zigzagged::<N, _, S>(reader)?;
    out_ints.push(base_value);

    // Always signed since can be decreasing sequence. Its sign gives the direction of every
    // later delta; the later deltas are unsigned magnitudes (ORC Java `readDeltaValues`).
    let delta_base = read_varint_zigzagged::<i64, _, SignedEncoding>(reader)?;
    let negative = delta_base < 0;
    let first = delta_base.unsigned_abs();

    if delta_bit_width == 0 {
        // If width is 0 then all values have fixed delta of delta_base
        // Skip first value since that's base_value
        (1..length).try_fold(base_value, |acc, _| {
            let acc = step(acc, negative, first)?;
            out_ints.push(acc);
            Ok::<_, OrcError>(acc)
        })?;
    } else {
        deltas.clear();
        // Add delta base and first value
        let second_value = step(base_value, negative, first)?;
        out_ints.push(second_value);
        // Run length includes base value and first delta, so skip them
        let length = length.checked_sub(2).context(OutOfSpecSnafu {
            msg: "delta run with a delta width needs a length of at least 2",
        })?;

        // Unpack the delta values
        read_ints(deltas, length, delta_bit_width, reader)?;
        let mut acc = second_value;
        // Each element is the delta, so find actual value using running accumulator
        for delta in deltas {
            // The packed bits are an unsigned magnitude; `i64` only carries them.
            acc = step(acc, negative, u64::from_ne_bytes(delta.to_ne_bytes()))?;
            out_ints.push(acc);
        }
    }
    Ok(())
}

/// `acc` moved by `magnitude` in the run's direction; a result outside `N` is out of spec.
fn step<N: NInt>(acc: N, negative: bool, magnitude: u64) -> Result<N> {
    let magnitude = i128::from(magnitude);
    let exact = i128::from(acc.as_i64()) + if negative { -magnitude } else { magnitude };
    let next = i64::try_from(exact).ok().map(N::from_i64);
    next.filter(|v| i128::from(v.as_i64()) == exact)
        .context(OutOfSpecSnafu {
            msg: "over/underflow when decoding delta integer",
        })
}

#[cfg(test)]
pub(crate) fn write_varying_delta<N: NInt, S: EncodingSign>(
    writer: &mut BytesMut,
    base_value: N,
    first_delta: i64,
    max_delta: i64,
    subsequent_deltas: &[i64],
) {
    debug_assert!(
        max_delta > 0,
        "varying deltas must have at least one non-zero delta"
    );
    let bit_width = max_delta.closest_aligned_bit_width();
    // We can't have bit width of 1 for delta as that would get decoded as
    // 0 bit width on reader, which indicates fixed delta, so bump 1 to 2
    // in this case.
    let bit_width = if bit_width == 1 { 2 } else { bit_width };
    // Add 2 to len for the base_value and first_delta
    let header = derive_delta_header(bit_width, subsequent_deltas.len() + 2);
    writer.put_slice(&header);

    write_varint_zigzagged::<_, S>(writer, base_value);
    // First delta always signed to indicate increasing/decreasing sequence
    write_varint_zigzagged::<_, SignedEncoding>(writer, first_delta);

    // Bitpacked deltas
    write_aligned_packed_ints(writer, bit_width, subsequent_deltas);
}

#[cfg(test)]
pub(crate) fn write_fixed_delta<N: NInt, S: EncodingSign>(
    writer: &mut BytesMut,
    base_value: N,
    fixed_delta: i64,
    subsequent_deltas_len: usize,
) {
    // Assuming len excludes base_value and first delta
    let header = derive_delta_header(0, subsequent_deltas_len + 2);
    writer.put_slice(&header);

    write_varint_zigzagged::<_, S>(writer, base_value);
    // First delta always signed to indicate increasing/decreasing sequence
    write_varint_zigzagged::<_, SignedEncoding>(writer, fixed_delta);
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    reason = "test-only ORC writer forked from orc-rust: run lengths and bit widths are bounded by the encoder's own limits"
)]
fn derive_delta_header(delta_width: usize, run_length: usize) -> [u8; 2] {
    debug_assert!(
        (1..=MAX_RUN_LENGTH).contains(&run_length),
        "delta run length cannot exceed 512 values"
    );
    // [1, 512] to [0, 511]
    let run_length = run_length as u16 - 1;
    // 0 is special value to indicate fixed delta
    let delta_width = if delta_width == 0 {
        0
    } else {
        rle_v2_encode_bit_width(delta_width)
    };
    // No need to mask as we guarantee max length is 512
    let encoded_length_high_bit = (run_length >> 8) as u8;
    let encoded_length_low_bits = (run_length & 0xFF) as u8;

    let header1 = EncodingType::Delta.to_header() | (delta_width << 1) | encoded_length_high_bit;
    let header2 = encoded_length_low_bits;

    [header1, header2]
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use crate::orc::encoding::integer::UnsignedEncoding;

    use super::*;

    // TODO: figure out how to write proptests for these

    #[test]
    fn length_one_run_with_a_delta_width_is_an_error_not_a_panic() {
        // Delta, width 2, run length 1: `length - 2` underflowed.
        let bytes = [0x00, 0x00, 0x02];
        let mut out: Vec<i64> = vec![];
        let mut deltas = vec![];
        let r = read_delta_values::<i64, _, UnsignedEncoding>(
            &mut Cursor::new(&bytes[..]),
            &mut out,
            &mut deltas,
            0xC2,
        );
        assert!(r.is_err());
    }

    fn decode_signed(buf: &BytesMut) -> Result<Vec<i64>> {
        let mut out = vec![];
        let mut scratch = vec![];
        read_delta_values::<i64, _, SignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut scratch,
            buf[0],
        )?;
        Ok(out)
    }

    #[test]
    fn fixed_first_delta_of_i64_min_is_applied_signed() {
        let mut buf = BytesMut::new();
        write_fixed_delta::<i64, SignedEncoding>(&mut buf, 0, i64::MIN, 0);
        assert_eq!(decode_signed(&buf).unwrap(), vec![0, i64::MIN]);
    }

    /// A run of three with 64-bit packed deltas: base, first delta, one magnitude.
    fn wide_run(base: i64, first: i64, magnitude: u64) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.put_slice(&derive_delta_header(64, 3));
        write_varint_zigzagged::<_, SignedEncoding>(&mut buf, base);
        write_varint_zigzagged::<_, SignedEncoding>(&mut buf, first);
        buf.put_slice(&magnitude.to_be_bytes());
        buf
    }

    #[test]
    fn a_magnitude_with_the_high_bit_set_keeps_the_run_direction() {
        // i64::MIN + 1 + 2^63 = 1.
        let buf = wide_run(i64::MIN, 1, 1 << 63);
        assert_eq!(
            decode_signed(&buf).unwrap(),
            vec![i64::MIN, i64::MIN + 1, 1]
        );
    }

    #[test]
    fn a_magnitude_past_the_type_is_out_of_spec() {
        // -1 - 2^63 is below i64::MIN.
        let buf = wide_run(0, -1, 1 << 63);
        assert!(decode_signed(&buf).is_err());
        // i32 has the same check after narrowing.
        let mut buf = BytesMut::new();
        write_fixed_delta::<i32, SignedEncoding>(&mut buf, 0, 1 << 40, 0);
        let mut out: Vec<i32> = vec![];
        let mut scratch = vec![];
        let r = read_delta_values::<i32, _, SignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut scratch,
            buf[0],
        );
        assert!(r.is_err());
    }

    #[test]
    fn test_fixed_delta_positive() {
        let mut buf = BytesMut::new();
        let mut out = vec![];
        let mut deltas = vec![];
        write_fixed_delta::<i64, UnsignedEncoding>(&mut buf, 0, 10, 100 - 2);
        let header = buf[0];
        read_delta_values::<i64, _, UnsignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut deltas,
            header,
        )
        .unwrap();

        let expected = (0..100).map(|i| i * 10).collect::<Vec<i64>>();
        assert_eq!(expected, out);
    }

    #[test]
    fn test_fixed_delta_negative() {
        let mut buf = BytesMut::new();
        let mut out = vec![];
        let mut deltas = vec![];
        write_fixed_delta::<i64, UnsignedEncoding>(&mut buf, 10_000, -63, 150 - 2);
        let header = buf[0];
        read_delta_values::<i64, _, UnsignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut deltas,
            header,
        )
        .unwrap();

        let expected = (0..150).map(|i| 10_000 - i * 63).collect::<Vec<i64>>();
        assert_eq!(expected, out);
    }

    #[test]
    fn test_varying_delta_positive() {
        let deltas = [
            1, 6, 98, 12, 65, 9, 0, 0, 1, 128, 643, 129, 469, 123, 4572, 124,
        ];
        let max = *deltas.iter().max().unwrap();

        let mut buf = BytesMut::new();
        let mut out = vec![];
        let mut scratch = vec![];
        write_varying_delta::<i64, UnsignedEncoding>(&mut buf, 0, 10, max, &deltas);
        let header = buf[0];
        read_delta_values::<i64, _, UnsignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut scratch,
            header,
        )
        .unwrap();

        let mut expected = vec![0, 10];
        for (i, d) in deltas.into_iter().enumerate() {
            expected.push(d + expected[i + 1]);
        }
        assert_eq!(expected, out);
    }

    #[test]
    fn test_varying_delta_negative() {
        let deltas = [
            1, 6, 98, 12, 65, 9, 0, 0, 1, 128, 643, 129, 469, 123, 4572, 124,
        ];
        let max = *deltas.iter().max().unwrap();

        let mut buf = BytesMut::new();
        let mut out = vec![];
        let mut scratch = vec![];
        write_varying_delta::<i64, UnsignedEncoding>(&mut buf, 10_000, -1, max, &deltas);
        let header = buf[0];
        read_delta_values::<i64, _, UnsignedEncoding>(
            &mut Cursor::new(&buf[1..]),
            &mut out,
            &mut scratch,
            header,
        )
        .unwrap();

        let mut expected = vec![10_000, 9_999];
        for (i, d) in deltas.into_iter().enumerate() {
            expected.push(expected[i + 1] - d);
        }
        assert_eq!(expected, out);
    }

    #[test]
    fn test_i32_add_sub_i64() {
        let v = i32::MIN;
        let i = i64::from(i32::MAX) * 2;
        let add_result = v.add_i64(i);
        assert_eq!(add_result, Some(2147483646));

        let v = i32::MIN;
        let i = -i64::from(i32::MAX) * 2;
        let sub_result = v.sub_i64(i);
        assert_eq!(sub_result, Some(2147483646));
    }

    #[test]
    fn test_i16_add_sub_i64() {
        let v = i16::MIN;
        let i = i64::from(i16::MAX) * 2;
        let add_result = v.add_i64(i);
        assert_eq!(add_result, Some(32766i16));

        let v = i16::MIN;
        let i = -i64::from(i16::MAX) * 2;
        let sub_result = v.sub_i64(i);
        assert_eq!(sub_result, Some(32766i16));
    }
}
