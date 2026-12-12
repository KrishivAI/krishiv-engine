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

//! Timestamp column decoders: seconds and nanoseconds streams to Arrow microsecond timestamps,
//! writer zone or instant.
//!
//! Krishiv: the reader asks only for microseconds (Spark's precision, `format.rs`), so orc-rust's
//! second, millisecond, nanosecond and decimal outputs were not kept.

use std::sync::Arc;

use crate::orc::{
    array_decoder::ArrowDataType,
    column::Column,
    encoding::{
        integer::{get_signed_int_decoder, get_unsigned_int_decoder},
        timestamp::TimestampDecoder,
    },
    error::{MismatchedSchemaSnafu, Result},
    proto::stream::Kind,
    stripe::Stripe,
};
use arrow_array::ArrayRef;
use arrow_array::types::TimestampMicrosecondType;
use arrow_buffer::NullBuffer;
use arrow_schema::TimeUnit;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::datetime::ZoneRef;

use super::{ArrayBatchDecoder, PresentDecoder, PrimitiveArrayDecoder};

/// Seconds from ORC epoch of 1 January 2015, which serves as the 0
/// point for all timestamp values, to the UNIX epoch of 1 January 1970.
const ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH: i64 = 1_420_070_400;

fn micros_decoder(
    column: &Column,
    stripe: &Stripe,
    seconds_since_unix_epoch: i64,
    writer_tz: Option<ZoneRef>,
) -> PrimitiveArrayDecoder<TimestampMicrosecondType> {
    let data = stripe.stream_map().get(column, Kind::Data);
    let data = get_signed_int_decoder(data, column.rle_version());

    let secondary = stripe.stream_map().get(column, Kind::Secondary);
    let secondary = get_unsigned_int_decoder(secondary, column.rle_version());

    let present = PresentDecoder::from_stripe(stripe, column);

    let iter = Box::new(TimestampDecoder::<TimestampMicrosecondType>::new(
        seconds_since_unix_epoch,
        writer_tz,
        data,
        secondary,
    ));
    PrimitiveArrayDecoder::new(iter, present)
}

fn mismatch<T>(column: &Column, field_type: ArrowDataType) -> Result<T> {
    MismatchedSchemaSnafu {
        orc_type: column.data_type().clone(),
        arrow_type: field_type,
    }
    .fail()
}

/// Decodes a TIMESTAMP column stripe into batches of `TimestampMicrosecondArray`s with no zone.
///
/// Krishiv: Spark reads an ORC TIMESTAMP as the writer's wall clock in the JVM default zone, for
/// which Krishiv stands in UTC; the decoder adds the writer zone's offset to the stored instant
/// (`encoding::timestamp::decode`; goldens `tests/fixtures/orc/spark-4.2.0/`).
pub(crate) fn new_timestamp_decoder(
    column: &Column,
    field_type: ArrowDataType,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    if field_type != ArrowDataType::Timestamp(TimeUnit::Microsecond, None) {
        return mismatch(column, field_type);
    }
    let writer_tz = stripe.writer_tz();
    let seconds_since_unix_epoch = match &writer_tz {
        Some(writer_tz) => {
            // If writer timezone exists then we must take the ORC epoch according
            // to that timezone, and find seconds since UTC UNIX epoch for the base.
            // Krishiv: the UTC instant of that wall time, from the zone's offset there.
            let guess = ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH
                - offset_seconds(writer_tz, ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH);
            ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH - offset_seconds(writer_tz, guess)
        }
        // No writer timezone: the ORC epoch in UTC.
        None => ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH,
    };
    Ok(Box::new(micros_decoder(
        column,
        stripe,
        seconds_since_unix_epoch,
        writer_tz,
    )))
}

/// Decodes a TIMESTAMP_INSTANT column stripe into batches of `TimestampMicrosecondArray`s in UTC.
pub(crate) fn new_timestamp_instant_decoder(
    column: &Column,
    field_type: ArrowDataType,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    match &field_type {
        ArrowDataType::Timestamp(TimeUnit::Microsecond, Some(tz)) if tz.as_ref() == "UTC" => {
            // TIMESTAMP_INSTANT is encoded as UTC so we don't check writer timezone in stripe
            let inner =
                micros_decoder(column, stripe, ORC_EPOCH_UTC_SECONDS_SINCE_UNIX_EPOCH, None);
            Ok(Box::new(TimestampInstantArrayDecoder(inner)))
        }
        _ => mismatch(column, field_type),
    }
}

/// Seconds east of UTC of `zone` at the instant `utc_seconds`.
fn offset_seconds(zone: &ZoneRef, utc_seconds: i64) -> i64 {
    i64::from(zone.offset_at_utc(utc_seconds))
}

/// Wrapper around PrimitiveArrayDecoder to allow specifying the timezone of the output
/// timestamp array as UTC.
struct TimestampInstantArrayDecoder(PrimitiveArrayDecoder<TimestampMicrosecondType>);

impl ArrayBatchDecoder for TimestampInstantArrayDecoder {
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
