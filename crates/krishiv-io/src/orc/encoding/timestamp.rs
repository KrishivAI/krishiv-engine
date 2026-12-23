// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./encoding/timestamp.rs), Apache-2.0; see NOTICE.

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

//! Timestamp streams: seconds since the ORC epoch (2015-01-01) and scaled nanoseconds.

use std::marker::PhantomData;

use arrow_array::types::ArrowTimestampType;

use crate::orc::{
    encoding::PrimitiveValueDecoder,
    error::{DecodeTimestampSnafu, OptionExt, OutOfSpecSnafu, Result},
};
#[cfg(test)]
use crate::orc::{
    encoding::PrimitiveValueEncoder,
    error::{EncodeTimestampSnafu, ensure},
    memory::EstimateMemory,
};
use arrow_schema::TimeUnit;
#[cfg(test)]
use bytes::Bytes;

const NANOSECONDS_IN_SECOND: i64 = 1_000_000_000;

/// Encodes Arrow timestamps into the two integer streams used by ORC timestamps.
/// Krishiv: test-only (the reader's round-trip tests); the fork has no writer.
#[cfg(test)]
pub(crate) struct TimestampEncoder<T: ArrowTimestampType> {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueEncoder<i64>>,
    secondary: Box<dyn PrimitiveValueEncoder<i64>>,
    _marker: PhantomData<T>,
}

#[cfg(test)]
impl<T: ArrowTimestampType> TimestampEncoder<T> {
    pub(crate) fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueEncoder<i64>>,
        secondary: Box<dyn PrimitiveValueEncoder<i64>>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
            _marker: PhantomData,
        }
    }

    pub(crate) fn encode(&mut self, values: &[T::Native]) -> Result<()> {
        let (units_per_second, nanoseconds_per_unit) = match T::UNIT {
            TimeUnit::Second => (1, NANOSECONDS_IN_SECOND),
            TimeUnit::Millisecond => (1_000, 1_000_000),
            TimeUnit::Microsecond => (1_000_000, 1_000),
            TimeUnit::Nanosecond => (NANOSECONDS_IN_SECOND, 1),
        };

        let mut data = Vec::with_capacity(values.len());
        let mut secondary = Vec::with_capacity(values.len());
        for &value in values {
            let mut seconds = value.div_euclid(units_per_second);
            let nanoseconds = value.rem_euclid(units_per_second) * nanoseconds_per_unit;

            // ORC-763 makes this interval immediately before the Unix epoch
            // impossible to represent without changing the decoded value.
            ensure!(
                seconds != -1 || nanoseconds <= 999_999,
                EncodeTimestampSnafu {
                    value,
                    time_unit: T::UNIT,
                }
            );
            if seconds < 0 && nanoseconds > 999_999 {
                seconds += 1;
            }
            let Some(seconds) = seconds.checked_sub(self.base_from_epoch) else {
                return EncodeTimestampSnafu {
                    value,
                    time_unit: T::UNIT,
                }
                .fail();
            };

            // The last three bits store how many trailing decimal zeros were removed.
            let encoded_nanoseconds = if nanoseconds == 0 {
                0
            } else if nanoseconds % 100 != 0 {
                nanoseconds << 3
            } else {
                let mut nanoseconds = nanoseconds / 100;
                let mut trailing = 1;
                while nanoseconds % 10 == 0 && trailing < 7 {
                    nanoseconds /= 10;
                    trailing += 1;
                }
                (nanoseconds << 3) | trailing
            };

            data.push(seconds);
            secondary.push(encoded_nanoseconds);
        }

        self.data.write_slice(&data);
        self.secondary.write_slice(&secondary);
        Ok(())
    }

    pub(crate) fn take_inner(&mut self) -> (Bytes, Bytes) {
        (self.data.take_inner(), self.secondary.take_inner())
    }
}

#[cfg(test)]
impl<T: ArrowTimestampType> EstimateMemory for TimestampEncoder<T> {
    fn estimate_memory_size(&self) -> usize {
        self.data.estimate_memory_size() + self.secondary.estimate_memory_size()
    }
}

pub(crate) struct TimestampDecoder<T: ArrowTimestampType> {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    _marker: PhantomData<T>,
}

impl<T: ArrowTimestampType> TimestampDecoder<T> {
    pub(crate) fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
        secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
            _marker: PhantomData,
        }
    }
}

impl<T: ArrowTimestampType> PrimitiveValueDecoder<T::Native> for TimestampDecoder<T> {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.data.skip(n)?;
        self.secondary.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [T::Native]) -> Result<()> {
        // TODO: can probably optimize, reuse buffers?
        let mut data = vec![0; out.len()];
        let mut secondary = vec![0; out.len()];
        self.data.decode(&mut data)?;
        self.secondary.decode(&mut secondary)?;
        for (index, (&seconds_since_orc_base, &nanoseconds)) in
            data.iter().zip(secondary.iter()).enumerate()
        {
            out[index] =
                decode_timestamp::<T>(self.base_from_epoch, seconds_since_orc_base, nanoseconds)?;
        }
        Ok(())
    }
}

/// Arrow TimestampNanosecond type cannot represent the full datetime range of
/// the ORC Timestamp type, so this iterator provides the ability to decode the
/// raw nanoseconds without restricting it to the Arrow TimestampNanosecond range.
pub(crate) struct TimestampNanosecondAsDecimalDecoder {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
}

impl TimestampNanosecondAsDecimalDecoder {
    pub(crate) fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
        secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
        }
    }
}

impl PrimitiveValueDecoder<i128> for TimestampNanosecondAsDecimalDecoder {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.data.skip(n)?;
        self.secondary.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [i128]) -> Result<()> {
        // TODO: can probably optimize, reuse buffers?
        let mut data = vec![0; out.len()];
        let mut secondary = vec![0; out.len()];
        self.data.decode(&mut data)?;
        self.secondary.decode(&mut secondary)?;
        for (index, (&seconds_since_orc_base, &nanoseconds)) in
            data.iter().zip(secondary.iter()).enumerate()
        {
            out[index] = decode_timestamp_as_i128(
                self.base_from_epoch,
                seconds_since_orc_base,
                nanoseconds,
            )?;
        }
        Ok(())
    }
}

fn decode(base: i64, seconds_since_orc_base: i64, nanoseconds: i64) -> Result<(i128, i64, u64)> {
    let data = seconds_since_orc_base;
    let encoded = nanoseconds.cast_unsigned();
    // Last 3 bits indicate how many trailing zeros were truncated
    let zeros = encoded & 0x7;
    // Krishiv: file input; the restored fraction must be a nanosecond of one second.
    let nanoseconds = if zeros == 0 {
        Some(encoded >> 3)
    } else {
        // `zeros` is at most 7, so the exponent is at most 8.
        (encoded >> 3).checked_mul(10_u64.pow(u32::try_from(zeros).unwrap_or(7) + 1))
    }
    .filter(|&n| n < NANOSECONDS_IN_SECOND.cast_unsigned())
    .context(OutOfSpecSnafu {
        msg: "timestamp nanoseconds are not a fraction of one second",
    })?;
    let seconds_since_epoch = data.checked_add(base).context(OutOfSpecSnafu {
        msg: "timestamp seconds overflow",
    })?;
    // Timestamps below the UNIX epoch with nanoseconds > 999_999 need to be
    // adjusted to have 1 second subtracted due to ORC-763:
    // https://issues.apache.org/jira/browse/ORC-763
    let seconds = if seconds_since_epoch < 0 && nanoseconds > 999_999 {
        seconds_since_epoch.checked_sub(1).context(OutOfSpecSnafu {
            msg: "timestamp seconds overflow",
        })?
    } else {
        seconds_since_epoch
    };
    // Convert into nanoseconds since epoch, which Arrow uses as native representation
    // of timestamps. i128 holds every (i64 seconds, nanoseconds) pair.
    let nanoseconds_since_epoch =
        (i128::from(seconds) * i128::from(NANOSECONDS_IN_SECOND)) + i128::from(nanoseconds);
    // Returning seconds & nanoseconds only for error message
    Ok((nanoseconds_since_epoch, seconds, nanoseconds))
}

fn decode_timestamp<T: ArrowTimestampType>(
    base: i64,
    seconds_since_orc_base: i64,
    nanoseconds: i64,
) -> Result<i64> {
    let (nanoseconds_since_epoch, seconds, nanoseconds) =
        decode(base, seconds_since_orc_base, nanoseconds)?;

    let nanoseconds_in_timeunit = match T::UNIT {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };

    // Krishiv: a finer fraction is floored to the unit, as Spark 4.2's ORC readers do
    // (`DateTimeUtils.fromJavaTimestamp` / `OrcUtils.fromOrcNTZ`: floor millis plus
    // `nanos / 1000 % 1000`), on both sides of the epoch.
    // Convert to i64 and error if overflow
    let num_since_epoch = nanoseconds_since_epoch
        .div_euclid(nanoseconds_in_timeunit)
        .try_into()
        .or_else(|_| {
            DecodeTimestampSnafu {
                seconds,
                nanoseconds,
                to_time_unit: T::UNIT,
            }
            .fail()
        })?;

    Ok(num_since_epoch)
}

fn decode_timestamp_as_i128(
    base: i64,
    seconds_since_orc_base: i64,
    nanoseconds: i64,
) -> Result<i128> {
    decode(base, seconds_since_orc_base, nanoseconds).map(|(n, _, _)| n)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::types::TimestampMicrosecondType;

    use arrow_array::types::TimestampMillisecondType;

    use arrow_array::types::TimestampNanosecondType;

    use arrow_array::types::TimestampSecondType;

    use crate::orc::encoding::integer::{
        SignedEncoding, UnsignedEncoding,
        rle_v2::{RleV2Decoder, RleV2Encoder},
    };

    use super::*;

    const ORC_EPOCH_SECONDS: i64 = 1_420_070_400;

    fn encoder<T: ArrowTimestampType>() -> TimestampEncoder<T> {
        TimestampEncoder::new(
            ORC_EPOCH_SECONDS,
            Box::new(RleV2Encoder::<i64, SignedEncoding>::new()),
            Box::new(RleV2Encoder::<i64, UnsignedEncoding>::new()),
        )
    }

    fn roundtrip<T: ArrowTimestampType>(values: &[i64]) {
        let mut encoder = encoder::<T>();
        encoder.encode(values).unwrap();
        let (data, secondary) = encoder.take_inner();

        let data = Box::new(RleV2Decoder::<i64, _, SignedEncoding>::new(Cursor::new(
            data,
        )));
        let secondary = Box::new(RleV2Decoder::<i64, _, UnsignedEncoding>::new(Cursor::new(
            secondary,
        )));
        let mut decoder = TimestampDecoder::<T>::new(ORC_EPOCH_SECONDS, data, secondary);
        let mut actual = vec![0; values.len()];
        decoder.decode(&mut actual).unwrap();
        assert_eq!(values, actual);
    }

    #[test]
    fn test_timestamp_encoder_roundtrip() {
        roundtrip::<TimestampSecondType>(&[-2, -1, 0, 1, 2, 1_420_070_400]);
        roundtrip::<TimestampMillisecondType>(&[-2_001, -2_000, -1_999, -1_000, 0, 1_001, 1_234]);
        roundtrip::<TimestampMicrosecondType>(&[
            -2_000_001, -1_001_001, -1_000_000, -999_999, 0, 1_001_001, 1_234_567,
        ]);
        roundtrip::<TimestampNanosecondType>(&[
            -2_000_000_001,
            -1_001_001_001,
            -1_000_000_000,
            -999_999_999,
            0,
            1_001_001_001,
            1_234_567_890,
        ]);
    }

    #[test]
    fn test_timestamp_encoder_rejects_orc_epoch_overflow() {
        let mut encoder = encoder::<TimestampSecondType>();
        assert!(encoder.encode(&[i64::MIN]).is_err());
    }

    #[test]
    fn test_timestamp_encoder_rejects_orc_763_gap() {
        let mut milliseconds = encoder::<TimestampMillisecondType>();
        assert!(milliseconds.encode(&[-1_000]).is_ok());
        assert!(milliseconds.encode(&[-999]).is_err());
        assert!(milliseconds.encode(&[-1]).is_err());
        assert!(milliseconds.encode(&[0]).is_ok());

        let mut microseconds = encoder::<TimestampMicrosecondType>();
        assert!(microseconds.encode(&[-999_001]).is_ok());
        assert!(microseconds.encode(&[-999_000]).is_err());

        let mut nanoseconds = encoder::<TimestampNanosecondType>();
        assert!(nanoseconds.encode(&[-999_000_001]).is_ok());
        assert!(nanoseconds.encode(&[-999_000_000]).is_err());
    }

    #[test]
    fn sub_microsecond_fractions_floor_on_both_sides_of_the_epoch() {
        let ns = |n: i64| n << 3;
        // 1.123456789 s
        let after = decode_timestamp::<TimestampMicrosecondType>(0, 1, ns(123_456_789));
        assert_eq!(after.unwrap(), 1_123_456);
        // -1.876543211 s (stored as seconds -1 with ORC-763's adjustment)
        let before = decode_timestamp::<TimestampMicrosecondType>(0, -1, ns(123_456_789));
        assert_eq!(before.unwrap(), -1_876_544);
        // Microsecond-aligned values stay exact.
        let exact = decode_timestamp::<TimestampMicrosecondType>(0, -1, ns(123_456_000));
        assert_eq!(exact.unwrap(), -1_876_544);
        let exact = decode_timestamp::<TimestampMicrosecondType>(0, 1, ns(123_456_000));
        assert_eq!(exact.unwrap(), 1_123_456);
    }

    #[test]
    fn out_of_range_components_are_errors_not_overflows() {
        // 10 * 10^8 is a whole second, not a fraction of one.
        let wide = (10 << 3) | 7;
        assert!(decode_timestamp::<TimestampMicrosecondType>(0, 0, wide).is_err());
        assert!(decode_timestamp_as_i128(0, 0, wide).is_err());
        // A huge mantissa with seven dropped zeros overflows u64 when restored.
        assert!(decode_timestamp_as_i128(0, 0, i64::MAX & !7 | 7).is_err());
        assert!(decode_timestamp::<TimestampSecondType>(1, i64::MAX, 0).is_err());
        assert!(decode_timestamp_as_i128(-1, i64::MIN, 0).is_err());
        // The decimal path still holds the full ORC range.
        assert_eq!(
            decode_timestamp_as_i128(0, i64::MAX, 0).unwrap(),
            i128::from(i64::MAX) * 1_000_000_000
        );
    }
}
