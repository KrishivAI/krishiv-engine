// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/timestamp.rs), Apache-2.0; see NOTICE.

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

//! Timestamp column decoders: seconds and nanoseconds streams to Arrow timestamps, writer zone or
//! instant.

use std::sync::Arc;

use crate::orc::{
    array_decoder::ArrowDataType,
    column::Column,
    encoding::{
        PrimitiveValueDecoder,
        integer::{get_signed_int_decoder, get_unsigned_int_decoder},
        timestamp::{TimestampDecoder, TimestampNanosecondAsDecimalDecoder},
    },
    error::{MismatchedSchemaSnafu, Result},
    proto::stream::Kind,
    stripe::Stripe,
};
use arrow_array::ArrayRef;
use arrow_array::types::ArrowTimestampType;
use arrow_array::types::Decimal128Type;
use arrow_array::types::DecimalType;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::types::TimestampMillisecondType;
use arrow_array::types::TimestampNanosecondType;
use arrow_array::types::TimestampSecondType;
use arrow_buffer::NullBuffer;
use arrow_schema::TimeUnit;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::ZoneRef;

use super::{
    ArrayBatchDecoder, PresentDecoder, PrimitiveArrayDecoder, decimal::DecimalArrayDecoder,
};
use crate::orc::error::UnsupportedTypeVariantSnafu;

const NANOSECONDS_IN_SECOND: i128 = 1_000_000_000;
const NANOSECOND_DIGITS: i8 = 9;

/// Seconds from ORC epoch of 1 January 2015, which serves as the 0
/// point for all timestamp values, to the UNIX epoch of 1 January 1970.
pub(crate) const ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH: i64 = 1_420_070_400;

fn get_inner_timestamp_decoder<T: ArrowTimestampType + Send>(
    column: &Column,
    stripe: &Stripe,
    seconds_since_unix_epoch: i64,
) -> PrimitiveArrayDecoder<T> {
    let data = stripe.stream_map().get(column, Kind::Data);
    let data = get_signed_int_decoder(data, column.rle_version());

    let secondary = stripe.stream_map().get(column, Kind::Secondary);
    let secondary = get_unsigned_int_decoder(secondary, column.rle_version());

    let present = PresentDecoder::from_stripe(stripe, column);

    let iter = Box::new(TimestampDecoder::<T>::new(
        seconds_since_unix_epoch,
        data,
        secondary,
    ));
    PrimitiveArrayDecoder::<T>::new(iter, present)
}

fn get_timestamp_decoder<T: ArrowTimestampType + Send>(
    column: &Column,
    stripe: &Stripe,
    seconds_since_unix_epoch: i64,
) -> Box<dyn ArrayBatchDecoder> {
    // Krishiv: Spark reads an ORC TIMESTAMP as the instant of the writer's wall time in the
    // writer zone, which the base (the ORC epoch in that zone) already gives; orc-rust shifted it
    // back to the wall time here (goldens: `tests/fixtures/orc/spark-4.2.0/`, `spark_tests.rs`).
    Box::new(get_inner_timestamp_decoder::<T>(
        column,
        stripe,
        seconds_since_unix_epoch,
    ))
}

fn get_timestamp_instant_decoder<T: ArrowTimestampType + Send>(
    column: &Column,
    stripe: &Stripe,
) -> Box<dyn ArrayBatchDecoder> {
    // TIMESTAMP_INSTANT is encoded as UTC so we don't check writer timezone in stripe
    let inner =
        get_inner_timestamp_decoder::<T>(column, stripe, ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH);
    Box::new(TimestampInstantArrayDecoder(inner))
}

fn decimal128_decoder(
    column: &Column,
    stripe: &Stripe,
    seconds_since_unix_epoch: i64,
    writer_tz: Option<ZoneRef>,
) -> DecimalArrayDecoder {
    let data = stripe.stream_map().get(column, Kind::Data);
    let data = get_signed_int_decoder(data, column.rle_version());

    let secondary = stripe.stream_map().get(column, Kind::Secondary);
    let secondary = get_unsigned_int_decoder(secondary, column.rle_version());

    let present = PresentDecoder::from_stripe(stripe, column);

    let iter = TimestampNanosecondAsDecimalDecoder::new(seconds_since_unix_epoch, data, secondary);

    let iter: Box<dyn PrimitiveValueDecoder<i128> + Send> = match writer_tz {
        None => Box::new(iter),
        Some(writer_tz) => Box::new(TimestampNanosecondAsDecimalWithTzDecoder(iter, writer_tz)),
    };

    DecimalArrayDecoder::new(
        Decimal128Type::MAX_PRECISION,
        NANOSECOND_DIGITS,
        iter,
        present,
    )
}

/// Decodes a TIMESTAMP column stripe into batches of Timestamp{Nano,Micro,Milli,}secondArrays
/// with no timezone. Will convert timestamps from writer timezone to UTC if a writer timezone
/// is specified for the stripe.
pub(crate) fn new_timestamp_decoder(
    column: &Column,
    field_type: ArrowDataType,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    let seconds_since_unix_epoch = match stripe.writer_tz() {
        Some(writer_tz) => {
            // If writer timezone exists then we must take the ORC epoch according
            // to that timezone, and find seconds since UTC UNIX epoch for the base.
            // Krishiv: the UTC instant of that wall time, from the zone's offset there.
            let guess = ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH
                - offset_seconds(&writer_tz, ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH);
            ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH - offset_seconds(&writer_tz, guess)
        }
        None => {
            // No writer timezone, we can assume UTC, so we can use known fixed value
            // for the base offset.
            ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH
        }
    };

    match field_type {
        ArrowDataType::Timestamp(TimeUnit::Second, None) => {
            Ok(get_timestamp_decoder::<TimestampSecondType>(
                column,
                stripe,
                seconds_since_unix_epoch,
            ))
        }
        ArrowDataType::Timestamp(TimeUnit::Millisecond, None) => {
            Ok(get_timestamp_decoder::<TimestampMillisecondType>(
                column,
                stripe,
                seconds_since_unix_epoch,
            ))
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            Ok(get_timestamp_decoder::<TimestampMicrosecondType>(
                column,
                stripe,
                seconds_since_unix_epoch,
            ))
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, None) => {
            Ok(get_timestamp_decoder::<TimestampNanosecondType>(
                column,
                stripe,
                seconds_since_unix_epoch,
            ))
        }
        ArrowDataType::Decimal128(Decimal128Type::MAX_PRECISION, NANOSECOND_DIGITS) => {
            Ok(Box::new(decimal128_decoder(
                column,
                stripe,
                seconds_since_unix_epoch,
                stripe.writer_tz(),
            )))
        }
        _ => MismatchedSchemaSnafu {
            orc_type: column.data_type().clone(),
            arrow_type: field_type,
        }
        .fail(),
    }
}

/// Decodes a TIMESTAMP_INSTANT column stripe into batches of
/// Timestamp{Nano,Micro,Milli,}secondArrays with UTC timezone.
pub(crate) fn new_timestamp_instant_decoder(
    column: &Column,
    field_type: ArrowDataType,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    match field_type {
        ArrowDataType::Timestamp(TimeUnit::Second, Some(tz)) if tz.as_ref() == "UTC" => Ok(
            get_timestamp_instant_decoder::<TimestampSecondType>(column, stripe),
        ),
        ArrowDataType::Timestamp(TimeUnit::Millisecond, Some(tz)) if tz.as_ref() == "UTC" => Ok(
            get_timestamp_instant_decoder::<TimestampMillisecondType>(column, stripe),
        ),
        ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC" => Ok(
            get_timestamp_instant_decoder::<TimestampMicrosecondType>(column, stripe),
        ),
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some(tz)) if tz.as_ref() == "UTC" => Ok(
            get_timestamp_instant_decoder::<TimestampNanosecondType>(column, stripe),
        ),
        ArrowDataType::Timestamp(_, Some(_)) => UnsupportedTypeVariantSnafu {
            msg: "Non-UTC Arrow timestamps",
        }
        .fail(),
        ArrowDataType::Decimal128(Decimal128Type::MAX_PRECISION, NANOSECOND_DIGITS) => {
            Ok(Box::new(decimal128_decoder(
                column,
                stripe,
                ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH,
                None,
            )))
        }
        _ => MismatchedSchemaSnafu {
            orc_type: column.data_type().clone(),
            arrow_type: field_type,
        }
        .fail()?,
    }
}

/// Seconds east of UTC of `zone` at the instant `utc_seconds`.
fn offset_seconds(zone: &ZoneRef, utc_seconds: i64) -> i64 {
    i64::from(zone.offset_at_utc(utc_seconds))
}

/// Wrapper around PrimitiveArrayDecoder to allow specifying the timezone of the output
/// timestamp array as UTC.
struct TimestampInstantArrayDecoder<T: ArrowTimestampType>(PrimitiveArrayDecoder<T>);

impl<T: ArrowTimestampType> ArrayBatchDecoder for TimestampInstantArrayDecoder<T> {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let array = self
            .0
            .next_primitive_batch(batch_size, parent_present)?
            .with_timezone("UTC");
        let array = Arc::new(array) as ArrayRef;
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        self.0.skip_values(n, parent_present)
    }
}

struct TimestampNanosecondAsDecimalWithTzDecoder(TimestampNanosecondAsDecimalDecoder, ZoneRef);

impl TimestampNanosecondAsDecimalWithTzDecoder {
    fn next_inner(&self, ts: i128) -> i128 {
        let seconds = ts.div_euclid(NANOSECONDS_IN_SECOND);
        let seconds =
            i64::try_from(seconds).unwrap_or(if seconds < 0 { i64::MIN } else { i64::MAX });
        ts + i128::from(offset_seconds(&self.1, seconds)) * NANOSECONDS_IN_SECOND
    }
}

impl PrimitiveValueDecoder<i128> for TimestampNanosecondAsDecimalWithTzDecoder {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.0.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [i128]) -> Result<()> {
        self.0.decode(out)?;
        for x in out.iter_mut() {
            *x = self.next_inner(*x);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    //! Every Arrow type a timestamp column can be asked for, over the first stripe of Apache ORC's
    //! `testUnionAndTimestamp` (its first column is a `timestamp`).
    use std::sync::Arc;

    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;
    use bytes::Bytes;

    use super::*;
    use crate::orc::error::OrcError;
    use crate::orc::projection::ProjectionMask;
    use crate::orc::reader::metadata::read_metadata;

    const UNION: &[u8] = include_bytes!(
        "../../../../../tests/fixtures/orc/apache-orc/TestOrcFile.testUnionAndTimestamp.orc"
    );

    type New = fn(&Column, ArrowDataType, &Stripe) -> Result<Box<dyn ArrayBatchDecoder>>;

    fn stripe() -> Stripe {
        let mut file = Bytes::from_static(UNION);
        let meta = read_metadata(&mut file).unwrap();
        let root = meta.root_data_type().project(&ProjectionMask::all());
        Stripe::new(&mut file, &meta, &root, &meta.stripe_metadatas()[0]).unwrap()
    }

    /// The first `rows` rows after skipping `skip`, asked for as `asked`.
    fn read(new: New, asked: DataType, skip: usize, rows: usize) -> ArrayRef {
        let stripe = stripe();
        let mut decoder = new(&stripe.columns()[0], asked, &stripe).unwrap();
        decoder.skip_values(skip, None).unwrap();
        decoder.next_batch(rows, None).unwrap()
    }

    fn timestamp(unit: TimeUnit, tz: Option<&str>) -> DataType {
        DataType::Timestamp(unit, tz.map(Arc::from))
    }

    fn nanos(array: &ArrayRef) -> Vec<Option<i128>> {
        let (unit, raw): (TimeUnit, Vec<Option<i64>>) = match array.data_type() {
            DataType::Timestamp(unit @ TimeUnit::Second, _) => (
                *unit,
                array.as_primitive::<TimestampSecondType>().iter().collect(),
            ),
            DataType::Timestamp(unit @ TimeUnit::Millisecond, _) => (
                *unit,
                array
                    .as_primitive::<TimestampMillisecondType>()
                    .iter()
                    .collect(),
            ),
            DataType::Timestamp(unit @ TimeUnit::Microsecond, _) => (
                *unit,
                array
                    .as_primitive::<TimestampMicrosecondType>()
                    .iter()
                    .collect(),
            ),
            DataType::Timestamp(unit @ TimeUnit::Nanosecond, _) => (
                *unit,
                array
                    .as_primitive::<TimestampNanosecondType>()
                    .iter()
                    .collect(),
            ),
            other => panic!("not a timestamp: {other}"),
        };
        let scale = match unit {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        };
        raw.into_iter()
            .map(|v| v.map(|v| i128::from(v) * scale))
            .collect()
    }

    /// Each unit holds the same instants, to its own precision.
    fn units_agree(new: New, tz: Option<&str>) {
        let micros = nanos(&read(new, timestamp(TimeUnit::Microsecond, tz), 0, 100));
        assert_eq!(micros.len(), 100);
        assert!(micros.iter().any(Option::is_some));
        for (unit, step) in [
            (TimeUnit::Second, 1_000_000_000),
            (TimeUnit::Millisecond, 1_000_000),
            (TimeUnit::Nanosecond, 1),
        ] {
            let got = nanos(&read(new, timestamp(unit, tz), 0, 100));
            for (got, want) in got.iter().zip(&micros) {
                assert_eq!(got.is_some(), want.is_some(), "{unit:?}");
                if let (Some(got), Some(want)) = (got, want) {
                    assert!(
                        (got - want).abs() < step.max(1_000),
                        "{unit:?}: {got} {want}"
                    );
                }
            }
        }
        let skipped = nanos(&read(new, timestamp(TimeUnit::Microsecond, tz), 10, 90));
        assert_eq!(skipped, micros[10..]);
    }

    #[test]
    fn every_unit_of_a_timestamp_reads_the_same_instants() {
        units_agree(new_timestamp_decoder, None);
    }

    #[test]
    fn every_unit_of_an_instant_reads_the_same_instants() {
        units_agree(new_timestamp_instant_decoder, Some("UTC"));
    }

    /// The decimal form is seconds with nine digits; with a writer zone it differs from the
    /// timestamp form by that zone's offset, a whole number of seconds under a day.
    #[test]
    fn a_timestamp_reads_as_decimal_seconds() {
        let decimal = DataType::Decimal128(38, NANOSECOND_DIGITS);
        for new in [new_timestamp_decoder as New, new_timestamp_instant_decoder] {
            let micros = nanos(&read(
                new_timestamp_decoder,
                timestamp(TimeUnit::Microsecond, None),
                0,
                100,
            ));
            let all = read(new, decimal.clone(), 0, 100);
            let all = all.as_primitive::<Decimal128Type>();
            assert_eq!(all.data_type(), &decimal);
            for (got, want) in all.iter().zip(&micros) {
                assert_eq!(got.is_some(), want.is_some());
                if let (Some(got), Some(want)) = (got, want) {
                    let apart = got / 1_000 - want / 1_000;
                    assert!(apart.abs() < 86_400_000_000, "{got} {want}");
                }
            }
            let skipped = read(new, decimal.clone(), 10, 90);
            let skipped = skipped.as_primitive::<Decimal128Type>();
            assert_eq!(
                skipped.iter().collect::<Vec<_>>(),
                all.iter().skip(10).collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn other_arrow_types_are_refused() {
        let stripe = stripe();
        let column = &stripe.columns()[0];
        for new in [new_timestamp_decoder as New, new_timestamp_instant_decoder] {
            let err = new(column, DataType::Int32, &stripe).err().unwrap();
            assert!(matches!(err, OrcError::MismatchedSchema { .. }), "{err:?}");
        }
        let zoned = timestamp(TimeUnit::Microsecond, Some("+01:00"));
        let err = new_timestamp_instant_decoder(column, zoned, &stripe)
            .err()
            .unwrap();
        assert!(err.to_string().contains("Non-UTC"), "{err}");
    }
}
