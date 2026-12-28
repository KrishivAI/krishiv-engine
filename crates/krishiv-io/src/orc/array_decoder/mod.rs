// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/mod.rs), Apache-2.0; see NOTICE.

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

//! Column decoders from ORC streams to Arrow arrays, one per ORC type, built from the stripe's
//! column encodings.

use std::sync::Arc;

use arrow_array::ArrayRef;

use arrow_array::BooleanArray;

use arrow_buffer::BooleanBufferBuilder;

use crate::orc::error::{ResultExt, ensure};
use arrow_array::ArrowNativeTypeOp;
use arrow_array::PrimitiveArray;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_array::types::ArrowPrimitiveType;
use arrow_array::types::Date32Type;
use arrow_array::types::Float32Type;
use arrow_array::types::Float64Type;
use arrow_array::types::Int8Type;
use arrow_array::types::Int16Type;
use arrow_array::types::Int32Type;
use arrow_array::types::Int64Type;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::SchemaRef;

use crate::orc::RowSelection;
use crate::orc::column::Column;
use crate::orc::encoding::PrimitiveValueDecoder;
use crate::orc::encoding::boolean::BooleanDecoder;
use crate::orc::encoding::byte::ByteRleDecoder;
use crate::orc::encoding::float::FloatDecoder;
use crate::orc::encoding::integer::get_signed_int_decoder;
use crate::orc::error::{
    self, MismatchedSchemaSnafu, Result, UnexpectedSnafu, UnsupportedTypeVariantSnafu,
};
use crate::orc::proto::stream::Kind;
use crate::orc::schema::DataType;
use crate::orc::stripe::Stripe;

use self::decimal::new_decimal_decoder;
use self::list::ListArrayDecoder;
use self::map::MapArrayDecoder;
use self::string::{new_binary_decoder, new_string_decoder};
use self::struct_decoder::StructArrayDecoder;
use self::timestamp::{new_timestamp_decoder, new_timestamp_instant_decoder};
use self::union::UnionArrayDecoder;

mod budget;
mod decimal;
mod list;
mod map;
mod string;
mod struct_decoder;
pub(crate) mod timestamp;
mod union;

use budget::Ceiling;
pub(crate) use budget::{BatchBytes, next_rows};

pub(crate) trait ArrayBatchDecoder: Send {
    /// Used as base for decoding ORC columns into Arrow arrays. Provide an input `batch_size`
    /// which specifies the upper limit of the number of values returned in the output array.
    ///
    /// If parent nested type (e.g. Struct) indicates a null in it's PRESENT stream,
    /// then the child doesn't have a value (similar to other nullability). So we need
    /// to take care to insert these null values as Arrow requires the child to hold
    /// data in the null slot of the child.
    // TODO: encode nullability in generic -> for a given column in a stripe, we will always know
    //       upfront if we need to bother with nulls or not, so we don't need to keep checking this
    //       for every invocation of next_batch
    // NOTE: null parent may have non-null child, so would still have to account for this
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef>;

    /// Skip the next `n` values without decoding them, failing if it cannot skip the enough values.
    /// If parent nested type (e.g. Struct) indicates a null in it's PRESENT stream,
    /// then the child doesn't have a value (similar to other nullability). So we need
    /// to take care to insert these null values as Arrow requires the child to hold
    /// data in the null slot of the child.
    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()>;
}

struct PrimitiveArrayDecoder<T: ArrowPrimitiveType> {
    iter: Box<dyn PrimitiveValueDecoder<T::Native> + Send>,
    present: Option<PresentDecoder>,
}

impl<T: ArrowPrimitiveType> PrimitiveArrayDecoder<T> {
    pub(crate) fn new(
        iter: Box<dyn PrimitiveValueDecoder<T::Native> + Send>,
        present: Option<PresentDecoder>,
    ) -> Self {
        Self { iter, present }
    }

    fn next_primitive_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<PrimitiveArray<T>> {
        let present =
            derive_present_vec(&mut self.present, parent_present, batch_size).transpose()?;
        let mut data = vec![T::Native::ZERO; batch_size];
        match present {
            Some(present) => {
                self.iter.decode_spaced(data.as_mut_slice(), &present)?;
                let array = PrimitiveArray::<T>::new(data.into(), Some(present));
                Ok(array)
            }
            None => {
                self.iter.decode(data.as_mut_slice())?;
                let array = PrimitiveArray::<T>::from_iter_values(data);
                Ok(array)
            }
        }
    }
}

impl<T: ArrowPrimitiveType> ArrayBatchDecoder for PrimitiveArrayDecoder<T> {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let array = self.next_primitive_batch(batch_size, parent_present)?;
        let array = Arc::new(array) as ArrayRef;
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        let non_null_count =
            skip_present_and_get_non_null_count(&mut self.present, parent_present, n)?;
        self.iter.skip(non_null_count)
    }
}

type Int64ArrayDecoder = PrimitiveArrayDecoder<Int64Type>;
type Int32ArrayDecoder = PrimitiveArrayDecoder<Int32Type>;
type Int16ArrayDecoder = PrimitiveArrayDecoder<Int16Type>;
type Int8ArrayDecoder = PrimitiveArrayDecoder<Int8Type>;
type Float32ArrayDecoder = PrimitiveArrayDecoder<Float32Type>;
type Float64ArrayDecoder = PrimitiveArrayDecoder<Float64Type>;
type DateArrayDecoder = PrimitiveArrayDecoder<Date32Type>; // TODO: does ORC encode as i64 or i32?

struct BooleanArrayDecoder {
    iter: Box<dyn PrimitiveValueDecoder<bool> + Send>,
    present: Option<PresentDecoder>,
}

impl BooleanArrayDecoder {
    pub(crate) fn new(
        iter: Box<dyn PrimitiveValueDecoder<bool> + Send>,
        present: Option<PresentDecoder>,
    ) -> Self {
        Self { iter, present }
    }
}

impl ArrayBatchDecoder for BooleanArrayDecoder {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let present =
            derive_present_vec(&mut self.present, parent_present, batch_size).transpose()?;
        let mut data = vec![false; batch_size];
        let array = match present {
            Some(present) => {
                self.iter.decode_spaced(data.as_mut_slice(), &present)?;
                BooleanArray::new(data.into(), Some(present))
            }
            None => {
                self.iter.decode(data.as_mut_slice())?;
                BooleanArray::from(data)
            }
        };
        Ok(Arc::new(array))
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        let non_null_count =
            skip_present_and_get_non_null_count(&mut self.present, parent_present, n)?;
        self.iter.skip(non_null_count)
    }
}

struct PresentDecoder {
    // TODO: ideally directly reference BooleanDecoder, doing this way to avoid
    //       the generic propagation that would be required (BooleanDecoder<R: Read>)
    inner: Box<dyn PrimitiveValueDecoder<bool> + Send>,
}

impl PresentDecoder {
    fn from_stripe(stripe: &Stripe, column: &Column) -> Option<Self> {
        stripe
            .stream_map()
            .get_opt(column, Kind::Present)
            .map(|stream| {
                let inner = Box::new(BooleanDecoder::new(stream));
                PresentDecoder { inner }
            })
    }

    fn next_buffer(&mut self, size: usize) -> Result<NullBuffer> {
        let mut data = vec![false; size];
        self.inner.decode(&mut data)?;
        Ok(NullBuffer::from(data))
    }
}

fn merge_parent_present(
    parent_present: &NullBuffer,
    present: Result<NullBuffer>,
) -> Result<NullBuffer> {
    let present = present?;
    let non_null_count = parent_present.len() - parent_present.null_count();
    debug_assert!(present.len() == non_null_count);
    let mut builder = BooleanBufferBuilder::new(parent_present.len());
    builder.append_n(parent_present.len(), false);
    for (idx, p) in parent_present.valid_indices().zip(present.iter()) {
        builder.set_bit(idx, p);
    }
    Ok(builder.finish().into())
}

/// Krishiv: a batch's lengths (lists, maps, strings) from the file, checked: none negative and
/// their total within Arrow's `i32` offsets. Returns the lengths and their total.
fn checked_lengths(lengths: &[i64], batch_size: usize) -> Result<(Vec<usize>, usize)> {
    let mut total: i64 = 0;
    let mut out = Vec::with_capacity(lengths.len());
    for &length in lengths {
        let Ok(length_usize) = usize::try_from(length) else {
            return error::OutOfSpecSnafu {
                msg: format!("negative length {length}"),
            }
            .fail();
        };
        total = total.saturating_add(length);
        ensure!(
            total <= i64::from(i32::MAX),
            error::OffsetOverflowSnafu {
                total_length: total,
                max_size: i32::MAX,
                batch_size,
            }
        );
        out.push(length_usize);
    }
    Ok((out, usize::try_from(total).unwrap_or(0)))
}

/// Krishiv: how many values a skip decodes at a time: a skip under a list is as long as the
/// list says (up to 2^31 values), so it never reads them into one vector (review of b59ea8cc3,
/// P2: a union skip took 136 MB for one row).
pub(super) const SKIP_CHUNK: usize = 4096;

/// Krishiv: the total of `count` lengths read `SKIP_CHUNK` at a time by `decode`, checked as
/// [`checked_lengths`] checks a batch's.
fn skipped_total(
    count: usize,
    batch_size: usize,
    mut decode: impl FnMut(&mut [i64]) -> Result<()>,
) -> Result<usize> {
    let mut chunk = vec![0_i64; count.min(SKIP_CHUNK)];
    let (mut left, mut total) = (count, 0_i64);
    while left > 0 {
        let part = &mut chunk[..left.min(SKIP_CHUNK)];
        decode(part)?;
        let (_, sum) = checked_lengths(part, batch_size)?;
        total = total.saturating_add(i64::try_from(sum).unwrap_or(i64::MAX));
        ensure!(
            total <= i64::from(i32::MAX),
            error::OffsetOverflowSnafu {
                total_length: total,
                max_size: i32::MAX,
                batch_size,
            }
        );
        left -= part.len();
    }
    Ok(usize::try_from(total).unwrap_or(0))
}

fn derive_present_vec(
    present: &mut Option<PresentDecoder>,
    parent_present: Option<&NullBuffer>,
    batch_size: usize,
) -> Option<Result<NullBuffer>> {
    let present = match (present, parent_present) {
        (Some(present), Some(parent_present)) => {
            let element_count = parent_present.len() - parent_present.null_count();
            let present = present.next_buffer(element_count);
            Some(merge_parent_present(parent_present, present))
        }
        (Some(present), None) => Some(present.next_buffer(batch_size)),
        (None, Some(parent_present)) => Some(Ok(parent_present.clone())),
        (None, None) => None,
    };

    // omit the null buffer if there are no nulls; a PRESENT read error is reported, never
    // taken as "all valid"
    match present {
        Some(Ok(present)) if present.null_count() == 0 => None,
        other => other,
    }
}

/// Skip n values and return the non-null count for the data stream
fn skip_present_and_get_non_null_count(
    present: &mut Option<PresentDecoder>,
    parent_present: Option<&NullBuffer>,
    n: usize,
) -> Result<usize> {
    match (present, parent_present) {
        (Some(present), Some(parent_present)) => {
            // Parent has nulls, so we need to decode parent present to know how many
            // of our present values to skip
            let non_null_in_parent = parent_present.len() - parent_present.null_count();

            // Skip our present values for non-null parents and count non-nulls
            let mut our_present = vec![false; non_null_in_parent];
            present.inner.decode(&mut our_present)?;
            let our_non_null_count = our_present.iter().filter(|&&v| v).count();

            Ok(our_non_null_count)
        }
        (Some(present), None) => {
            // No parent present, skip n values and count non-nulls
            let mut present_values = vec![false; n];
            present.inner.decode(&mut present_values)?;
            Ok(present_values.iter().filter(|&&v| v).count())
        }
        (None, Some(parent_present)) => {
            // No our present stream, all non-null parents have data
            Ok(parent_present.len() - parent_present.null_count())
        }
        (None, None) => {
            // No nulls at all, all n values have data
            Ok(n)
        }
    }
}

pub(crate) struct NaiveStripeDecoder {
    stripe: Stripe,
    schema_ref: SchemaRef,
    decoders: Vec<Box<dyn ArrayBatchDecoder>>,
    index: usize,
    batch_size: usize,
    /// Krishiv: the rows of the next batch, at most `batch_size`: chosen from the bytes per row
    /// the last batch took ([`budget::next_rows`]).
    rows: usize,
    /// Krishiv: the most rows a batch of this stripe asks for: `batch_size`, lowered to the
    /// rows a batch was cut to and raised again as batches fit ([`budget::Ceiling`]).
    ceiling: Ceiling,
    /// Krishiv: how many times a batch of this stripe was read again in fewer rows.
    rereads: usize,
    number_of_rows: usize,
    row_selection: Option<RowSelection>,
    selection_index: usize,
    /// Rows of the current selector already skipped or returned.
    selection_consumed: usize,
    /// A decode failed: column streams are out of step, so no further rows are returned.
    failed: bool,
}

impl NaiveStripeDecoder {
    /// Advance according to the configured row selection and return the next batch, if any.
    ///
    /// Behavior:
    /// - Iterates `RowSelection` segments (skip/select) starting at `selection_index`.
    /// - For skip segments: clamp to remaining rows in this stripe, advance decoders via
    ///   `skip_rows(actual_skip)`, and advance `index`. If the segment is fully consumed,
    ///   increment `selection_index`.
    /// - For select segments: decode up to `min(row_count, batch_size, remaining_in_stripe)`,
    ///   advance `index`, update `selection_index` if fully consumed, and return the batch.
    /// - If a segment requests rows beyond the end of the stripe, it is skipped (advancing
    ///   `selection_index`) without touching decoders.
    fn next_with_row_selection(&mut self) -> Option<Result<RecordBatch>> {
        // Process selectors until we produce a batch or exhaust selection
        loop {
            let (is_skip, run_rows) = {
                let selectors = self.row_selection.as_ref()?.selectors();
                if self.selection_index >= selectors.len() {
                    return None;
                }
                let selector = selectors[self.selection_index];
                (selector.skip, selector.row_count)
            };
            // Rows of this run not yet skipped or returned (a run can span batches).
            let row_count = run_rows.saturating_sub(self.selection_consumed);
            let remaining = self.number_of_rows - self.index;
            // Skips go in batch-sized chunks too, so one step never allocates for a whole stripe.
            let step = if is_skip { self.batch_size } else { self.rows };
            let actual = row_count.min(step).min(remaining);

            if actual == 0 {
                // Nothing left of this selector in this stripe; try the next one
                self.selection_index += 1;
                self.selection_consumed = 0;
                continue;
            }

            let record = if is_skip {
                // Keep decoders in sync by skipping values per column
                self.skip_rows(actual).map(|()| (actual, None))
            } else {
                self.decode_fitting(actual)
            };
            let (actual, record) = match record {
                Ok(record) => record,
                Err(e) => {
                    // Column streams may now sit at different positions: end the stripe.
                    self.failed = true;
                    return Some(Err(e));
                }
            };
            self.index += actual;
            self.selection_consumed += actual;
            if self.selection_consumed >= run_rows {
                self.selection_index += 1;
                self.selection_consumed = 0;
            }
            if let Some(record) = record {
                return Some(Ok(record));
            }
        }
    }
}

impl Iterator for NaiveStripeDecoder {
    type Item = Result<RecordBatch>;

    // TODO: check if we can make this more efficient
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if self.index < self.number_of_rows {
            // Handle row selection if present
            if self.row_selection.is_some() {
                self.next_with_row_selection()
            } else {
                // No row selection - decode normally
                let asked = self.rows.min(self.number_of_rows - self.index);
                match self.decode_fitting(asked) {
                    Ok((actual, record)) => {
                        self.index += actual;
                        record.map(Ok)
                    }
                    Err(e) => {
                        // Column streams may now sit at different positions: end the stripe.
                        self.failed = true;
                        Some(Err(e))
                    }
                }
            }
        } else {
            None
        }
    }
}

pub(crate) fn array_decoder_factory(
    column: &Column,
    hinted_arrow_type: &ArrowDataType,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    let decoder: Box<dyn ArrayBatchDecoder> = match (column.data_type(), hinted_arrow_type) {
        // TODO: try make branches more generic, reduce duplication
        (DataType::Boolean { .. }, ArrowDataType::Boolean) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = Box::new(BooleanDecoder::new(iter));
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(BooleanArrayDecoder::new(iter, present))
        }
        (DataType::Byte { .. }, ArrowDataType::Int8) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = Box::new(ByteRleDecoder::new(iter));
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Int8ArrayDecoder::new(iter, present))
        }
        (DataType::Short { .. }, ArrowDataType::Int16) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = get_signed_int_decoder(iter, column.rle_version());
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Int16ArrayDecoder::new(iter, present))
        }
        (DataType::Int { .. }, ArrowDataType::Int32) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = get_signed_int_decoder(iter, column.rle_version());
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Int32ArrayDecoder::new(iter, present))
        }
        (DataType::Long { .. }, ArrowDataType::Int64) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = get_signed_int_decoder(iter, column.rle_version());
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Int64ArrayDecoder::new(iter, present))
        }
        (DataType::Float { .. }, ArrowDataType::Float32) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = Box::new(FloatDecoder::new(iter));
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Float32ArrayDecoder::new(iter, present))
        }
        (DataType::Double { .. }, ArrowDataType::Float64) => {
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = Box::new(FloatDecoder::new(iter));
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(Float64ArrayDecoder::new(iter, present))
        }
        (
            DataType::String { .. } | DataType::Varchar { .. } | DataType::Char { .. },
            ArrowDataType::Utf8,
        ) => new_string_decoder(column, stripe)?,
        (DataType::Binary { .. }, ArrowDataType::Binary) => new_binary_decoder(column, stripe)?,
        (
            DataType::Decimal {
                precision, scale, ..
            },
            ArrowDataType::Decimal128(a_precision, a_scale),
        ) if precision == a_precision && scale == a_scale => {
            new_decimal_decoder(column, stripe, *precision, *scale)
        }
        (DataType::Timestamp { .. }, field_type) => {
            new_timestamp_decoder(column, field_type.clone(), stripe)?
        }
        (DataType::TimestampWithLocalTimezone { .. }, field_type) => {
            new_timestamp_instant_decoder(column, field_type.clone(), stripe)?
        }
        (DataType::Date { .. }, ArrowDataType::Date32) => {
            // TODO: allow Date64
            let iter = stripe.stream_map().get(column, Kind::Data);
            let iter = get_signed_int_decoder(iter, column.rle_version());
            let present = PresentDecoder::from_stripe(stripe, column);
            Box::new(DateArrayDecoder::new(iter, present))
        }
        (DataType::Struct { .. }, ArrowDataType::Struct(fields)) => {
            Box::new(StructArrayDecoder::new(column, fields.clone(), stripe)?)
        }
        (DataType::List { .. }, ArrowDataType::List(field)) => {
            // TODO: add support for ArrowDataType::LargeList
            Box::new(ListArrayDecoder::new(
                column,
                std::sync::Arc::<arrow_schema::Field>::clone(field),
                stripe,
            )?)
        }
        (DataType::Map { .. }, ArrowDataType::Map(entries, sorted)) => {
            ensure!(!sorted, UnsupportedTypeVariantSnafu { msg: "Sorted map" });
            let ArrowDataType::Struct(entries) = entries.data_type() else {
                UnexpectedSnafu {
                    msg: "arrow Map with non-Struct entry type".to_owned(),
                }
                .fail()?
            };
            ensure!(
                entries.len() == 2,
                UnexpectedSnafu {
                    msg: format!(
                        "arrow Map with {} columns per entry (expected 2)",
                        entries.len()
                    )
                }
            );
            let keys_field = std::sync::Arc::<arrow_schema::Field>::clone(&entries[0]);
            let values_field = std::sync::Arc::<arrow_schema::Field>::clone(&entries[1]);

            Box::new(MapArrayDecoder::new(
                column,
                keys_field,
                values_field,
                stripe,
            )?)
        }
        (DataType::Union { .. }, ArrowDataType::Union(fields, _)) => {
            Box::new(UnionArrayDecoder::new(column, fields.clone(), stripe)?)
        }
        (data_type, field_type) => {
            return MismatchedSchemaSnafu {
                orc_type: data_type.clone(),
                arrow_type: field_type.clone(),
            }
            .fail();
        }
    };

    Ok(budget::Charged::wrap(
        decoder,
        hinted_arrow_type,
        Arc::clone(stripe.bytes()),
    ))
}

impl NaiveStripeDecoder {
    /// The next `rows` rows of every column. Krishiv: the stripe's byte count starts again for
    /// the batch, and what the batch took picks the next batch's rows.
    fn inner_decode_next_batch(&mut self, rows: usize) -> Result<Vec<ArrayRef>> {
        let mut fields = Vec::with_capacity(self.stripe.columns().len());

        let bytes = Arc::clone(self.stripe.bytes());
        bytes.start_batch();
        for decoder in &mut self.decoders {
            let array = decoder.next_batch(rows, None)?;
            if array.is_empty() {
                break;
            } else {
                fields.push(array);
            }
        }
        if rows > 0 {
            self.rows = bytes.next_rows(bytes.batch().div_ceil(rows), self.ceiling.rows());
        }

        Ok(fields)
    }

    /// The next `rows` rows as a batch; `None` for none.
    fn decode_next_batch(&mut self, rows: usize) -> Result<Option<RecordBatch>> {
        let fields = self.inner_decode_next_batch(rows)?;

        if fields.is_empty() {
            if rows == 0 {
                Ok(None)
            } else {
                // In case of empty projection, we need to create a RecordBatch with `row_count` only
                // to reflect the row number
                Ok(Some(
                    RecordBatch::try_new_with_options(
                        Arc::clone(&self.schema_ref),
                        fields,
                        &RecordBatchOptions::new().with_row_count(Some(rows)),
                    )
                    .context(error::ConvertRecordBatchSnafu)?,
                ))
            }
        } else {
            //TODO(weny): any better way?
            let fields = self
                .schema_ref
                .fields
                .into_iter()
                .map(|field| field.name())
                .zip(fields)
                .collect::<Vec<_>>();

            Ok(Some(
                RecordBatch::try_from_iter(fields).context(error::ConvertRecordBatchSnafu)?,
            ))
        }
    }

    pub(crate) fn new(stripe: Stripe, schema_ref: SchemaRef, batch_size: usize) -> Result<Self> {
        Self::new_with_selection(stripe, schema_ref, batch_size, None)
    }

    pub(crate) fn new_with_selection(
        stripe: Stripe,
        schema_ref: SchemaRef,
        batch_size: usize,
        row_selection: Option<RowSelection>,
    ) -> Result<Self> {
        let number_of_rows = stripe.number_of_rows();
        let decoders = stripe
            .columns()
            .iter()
            .zip(schema_ref.fields.iter())
            .map(|(col, field)| array_decoder_factory(col, field.data_type(), &stripe))
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            stripe,
            schema_ref,
            decoders,
            index: 0,
            batch_size,
            rows: batch_size,
            ceiling: Ceiling::new(batch_size),
            rereads: 0,
            number_of_rows,
            row_selection,
            selection_index: 0,
            selection_consumed: 0,
            failed: false,
        })
    }

    /// Krishiv: read the first batch as `rows` rows (at most the batch size), as a caller that
    /// expects large rows estimates; later batches follow the bytes per row they measure.
    /// Fewer when the entries of the stripe's dictionaries, already read, are large: a dictionary
    /// stores a value once however many rows repeat it, so the file's size does not show it.
    pub(crate) fn with_first_rows(mut self, rows: usize) -> Self {
        let bytes = self.stripe.bytes();
        let fit = bytes.next_rows(bytes.entry_bytes(), self.batch_size);
        self.rows = rows.clamp(1, fit);
        self
    }

    /// Krishiv: how many times a batch of this stripe was read again in fewer rows.
    #[cfg(test)]
    pub(crate) fn rereads(&self) -> usize {
        self.rereads
    }

    /// Krishiv: the bytes the stripe holds (dictionaries) and the last batch took.
    pub(crate) fn decoded_bytes(&self) -> usize {
        let bytes = self.stripe.bytes();
        bytes.held().saturating_add(bytes.batch())
    }

    /// Krishiv: the next batch of at most `rows` rows and the rows it holds. A batch that would
    /// pass [`budget::MAX_BATCH_BYTES`] is read again as half the rows, from decoders built
    /// again at its first row (the failed one left the column streams out of step), until it
    /// fits or is one row: the rows are picked from the bytes the last batch took, and well
    /// compressed or skewed rows can take far more (review of 2b3592bf9, finding 1). The rows
    /// a batch was cut to bound the next batches, and the bound rises slowly while they fit
    /// ([`budget::Ceiling`]), so a stripe whose rows keep turning is not read again at each turn
    /// (review of d53ccab35, finding 2).
    fn decode_fitting(&mut self, rows: usize) -> Result<(usize, Option<RecordBatch>)> {
        let mut rows = rows;
        loop {
            match self.decode_next_batch(rows) {
                Err(error::OrcError::BatchTooLarge { .. }) if rows > 1 => {
                    self.rebuild_at(self.index)?;
                    rows /= 2;
                    self.ceiling.cut(rows);
                    self.rereads += 1;
                }
                Err(error::OrcError::BatchTooLarge { bytes, limit }) => {
                    return error::RowTooLargeSnafu { bytes, limit }.fail();
                }
                Ok(record) => {
                    self.ceiling.fit();
                    return Ok((rows, record));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Krishiv: the stripe's decoders built again from its bytes (held in memory) and moved to
    /// `row`, a batch at a time. The old decoders and what they hold (dictionaries) go first.
    fn rebuild_at(&mut self, row: usize) -> Result<()> {
        self.decoders.clear();
        self.stripe.bytes().reset();
        self.decoders = self
            .stripe
            .columns()
            .iter()
            .zip(self.schema_ref.fields.iter())
            .map(|(col, field)| array_decoder_factory(col, field.data_type(), &self.stripe))
            .collect::<Result<Vec<_>>>()?;
        let mut left = row;
        while left > 0 {
            let step = left.min(self.batch_size.max(1));
            self.skip_rows(step)?;
            left -= step;
        }
        Ok(())
    }

    /// Skip the specified number of rows by calling skip_values on each decoder
    fn skip_rows(&mut self, count: usize) -> Result<()> {
        // Call skip_values on each decoder to efficiently skip rows
        // Top-level decoders don't have parent_present
        for decoder in &mut self.decoders {
            decoder.skip_values(count, None)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod length_tests {
    use super::checked_lengths;

    #[test]
    fn lengths_are_checked() {
        assert_eq!(checked_lengths(&[1, 0, 3], 3).unwrap(), (vec![1, 0, 3], 4));
        assert!(checked_lengths(&[1, -1], 2).is_err());
        assert!(checked_lengths(&[i64::from(i32::MAX), 1], 2).is_err());
        assert!(checked_lengths(&[i64::MAX, i64::MAX], 2).is_err());
        assert_eq!(checked_lengths(&[], 0).unwrap(), (vec![], 0));
    }
}

#[cfg(test)]
mod stripe_tests {
    //! The stripe decoder over the first stripe (5,000 rows) of Apache ORC's `testUnionAndTimestamp`, of
    //! `struct<time:timestamp,union:uniontype<int,string>,decimal:decimal(38,18)>`).
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{Array, ArrayRef};
    use bytes::Bytes;

    use super::{NaiveStripeDecoder, error};
    use crate::orc::projection::ProjectionMask;
    use crate::orc::reader::metadata::read_metadata;
    use crate::orc::row_selection::{RowSelection, RowSelector};
    use crate::orc::schema::{ArrowSchemaOptions, TimestampPrecision};
    use crate::orc::stripe::Stripe;
    use arrow_schema::SchemaRef;

    const UNION: &[u8] = include_bytes!(
        "../../../../../tests/fixtures/orc/apache-orc/TestOrcFile.testUnionAndTimestamp.orc"
    );

    const LIST_BOMB: &[u8] =
        include_bytes!("../../../../../tests/fixtures/orc/crafted/list-length-bomb.orc");

    #[test]
    fn a_list_bomb_is_refused_before_its_child_allocates() {
        let mut d = decoder(LIST_BOMB, 4096, None);
        let e = d.next().unwrap().unwrap_err().to_string();
        // The row (struct 1 byte, list 13) and the child's 134,217,850 values at 9 bytes each,
        // refused before the vector is made.
        assert!(e.contains("1207960663 bytes"), "{e}");
        assert!(e.contains("268435456 bytes"), "{e}");
        assert!(d.next().is_none());
    }

    #[test]
    fn batches_follow_the_rows_chosen_and_read_every_row_once() {
        let all = rows(decoder(UNION, 1024, None));
        let mut d = decoder(UNION, 1024, None).with_first_rows(7);
        let sizes: Vec<usize> = d.by_ref().take(3).map(|b| b.unwrap().num_rows()).collect();
        // A first batch of 7 rows, then the measured bytes per row allow the whole batch size.
        assert_eq!(sizes, [7, 1024, 1024]);
        assert!(d.decoded_bytes() > 0);
        let rest = rows(d);
        assert_eq!(7 + 2048 + rest.len(), all.len());
        for (got, want) in rest.iter().zip(&all[2055..]) {
            for (g, e) in got.iter().zip(want) {
                assert_eq!(g.to_data(), e.to_data());
            }
        }
    }

    /// Rows that decode to far more than they store, or turn long within a stripe, are read as
    /// smaller batches, the same rows as one row a batch (review of 2b3592bf9, finding 1).
    #[test]
    fn a_batch_past_the_limit_is_read_again_as_fewer_rows() {
        for (name, bytes) in &LARGE_ROWS[..4] {
            let want = rows(decoder(bytes, 1, None));
            let mut d = limited(bytes, 1024, 256 << 10);
            let mut got = Vec::new();
            let mut batches = 0;
            for batch in d.by_ref() {
                let batch = batch.unwrap_or_else(|e| panic!("{name}: {e}"));
                batches += 1;
                got.extend((0..batch.num_rows()).map(|i| {
                    batch
                        .columns()
                        .iter()
                        .map(|c| c.slice(i, 1))
                        .collect::<Vec<_>>()
                }));
            }
            assert_eq!(got.len(), want.len(), "{name}");
            // Batches were cut: more than the batch size alone gives.
            assert!(
                batches > want.len().div_ceil(1024),
                "{name}: {batches} batches"
            );
            for (g, w) in got.iter().zip(&want) {
                for (g, w) in g.iter().zip(w) {
                    assert_eq!(g.to_data(), w.to_data(), "{name}");
                }
            }
        }
    }

    /// A row selection reads the same rows when its batches are cut.
    #[test]
    fn a_selected_batch_past_the_limit_is_read_again_as_fewer_rows() {
        let bytes = LARGE_ROWS[3].1;
        let selection = || {
            Some(RowSelection::from(vec![
                RowSelector::skip(1000),
                RowSelector::select(200),
                RowSelector::skip(50),
                RowSelector::select(74),
            ]))
        };
        let want: usize = decoder(bytes, 1, selection())
            .map(|b| b.unwrap().num_rows())
            .sum();
        let got: usize = limited_with(bytes, 1024, 256 << 10, selection())
            .map(|b| b.unwrap().num_rows())
            .sum();
        assert_eq!((got, want), (274, 274));
    }

    /// One row past the limit is an error that names the limit, not a corrupt file.
    #[test]
    fn one_row_past_the_limit_names_the_limit() {
        let bytes = LARGE_ROWS[4].1;
        let mut d = limited(bytes, 1024, 32 << 10);
        let e = d.next().unwrap().unwrap_err();
        assert!(
            matches!(e, error::OrcError::RowTooLarge { limit, .. } if limit == 32 << 10),
            "{e:?}"
        );
        assert!(d.next().is_none());
    }

    /// A stripe whose rows turn long four times returns every row, and is read again at most
    /// log2(batch rows) times per turn (review of d53ccab35, finding 2).
    #[test]
    fn a_stripe_whose_rows_turn_is_read_again_a_few_times() {
        let want = rows(decoder(TURNS, 1, None));
        let mut d = limited(TURNS, 1024, 256 << 10);
        let mut got = 0;
        // The rows of the first batch that was cut, and whether a later one was larger.
        let (mut cut, mut rose) = (None, false);
        while let Some(batch) = d.next() {
            let rows = batch.unwrap().num_rows();
            got += rows;
            match cut {
                None if d.rereads() > 0 => cut = Some(rows),
                Some(cut) => rose |= rows > cut,
                None => {}
            }
        }
        assert_eq!(got, want.len());
        assert!(rose, "no batch grew past the {cut:?} rows of the first cut");
        assert!((1..=40).contains(&d.rereads()), "{} re-reads", d.rereads());
    }

    /// A dictionary is held at its bytes, not its buffers' capacity: one just over half the
    /// limit reads, and batches beside it aim at what it leaves (review of d53ccab35,
    /// finding 1).
    #[test]
    fn a_dictionary_is_held_at_its_bytes() {
        let bytes = LARGE_ROWS[0].1;
        let want = rows(decoder(bytes, 1, None));
        // Three strings of 8,000 bytes and four offsets.
        let d = limited(bytes, 1024, 40_000);
        assert_eq!(d.stripe.bytes().held(), 24_016);
        let got: usize = d.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(got, want.len());
    }

    /// A dictionary past the limit is named, when the stripe's decoders are built.
    #[test]
    fn a_dictionary_past_the_limit_is_named() {
        let (stripe, schema) = stripe_of(LARGE_ROWS[0].1);
        stripe.bytes().set_limit(24_015);
        let e = NaiveStripeDecoder::new(stripe, schema, 1024).err().unwrap();
        assert!(
            matches!(e, error::OrcError::DictionaryTooLarge { limit: 24_015, .. }),
            "{e:?}"
        );
        assert!(e.to_string().contains("dictionaries"), "{e}");
    }

    const TURNS: &[u8] = include_bytes!("../../../../../tests/fixtures/orc/large-rows/turns.orc");

    /// `tests/scripts/gen_orc_large_rows.py`: dictionary, direct, list, skew, one row.
    const LARGE_ROWS: [(&str, &[u8]); 5] = [
        (
            "dict",
            include_bytes!("../../../../../tests/fixtures/orc/large-rows/dict.orc"),
        ),
        (
            "direct",
            include_bytes!("../../../../../tests/fixtures/orc/large-rows/direct.orc"),
        ),
        (
            "list",
            include_bytes!("../../../../../tests/fixtures/orc/large-rows/list.orc"),
        ),
        (
            "skew",
            include_bytes!("../../../../../tests/fixtures/orc/large-rows/skew.orc"),
        ),
        (
            "one-row",
            include_bytes!("../../../../../tests/fixtures/orc/large-rows/one-row.orc"),
        ),
    ];

    /// [`decoder`] with the stripe's batch limit lowered to `limit`.
    fn limited(bytes: &[u8], batch: usize, limit: usize) -> NaiveStripeDecoder {
        limited_with(bytes, batch, limit, None)
    }

    fn limited_with(
        bytes: &[u8],
        batch: usize,
        limit: usize,
        selection: Option<RowSelection>,
    ) -> NaiveStripeDecoder {
        let (stripe, schema) = stripe_of(bytes);
        stripe.bytes().set_limit(limit);
        NaiveStripeDecoder::new_with_selection(stripe, schema, batch, selection).unwrap()
    }

    /// The first stripe of `bytes` and its Arrow schema.
    fn stripe_of(bytes: &[u8]) -> (Stripe, SchemaRef) {
        let mut file = Bytes::copy_from_slice(bytes);
        let meta = read_metadata(&mut file).unwrap();
        let root = meta.root_data_type().project(&ProjectionMask::all());
        let options =
            ArrowSchemaOptions::new().with_timestamp_precision(TimestampPrecision::Microsecond);
        let schema = Arc::new(root.create_arrow_schema_with_options(&HashMap::new(), &options));
        let stripe = Stripe::new(&mut file, &meta, &root, &meta.stripe_metadatas()[0]).unwrap();
        (stripe, schema)
    }

    /// A decoder over the first stripe of `bytes`, `batch` rows a batch, keeping `selection`.
    fn decoder(bytes: &[u8], batch: usize, selection: Option<RowSelection>) -> NaiveStripeDecoder {
        let mut file = Bytes::copy_from_slice(bytes);
        let meta = read_metadata(&mut file).unwrap();
        let root = meta.root_data_type().project(&ProjectionMask::all());
        let options =
            ArrowSchemaOptions::new().with_timestamp_precision(TimestampPrecision::Microsecond);
        let schema = Arc::new(root.create_arrow_schema_with_options(&HashMap::new(), &options));
        let stripe = Stripe::new(&mut file, &meta, &root, &meta.stripe_metadatas()[0]).unwrap();
        NaiveStripeDecoder::new_with_selection(stripe, schema, batch, selection).unwrap()
    }

    /// Each decoded row, as one-row slices of each column.
    fn rows(decoder: NaiveStripeDecoder) -> Vec<Vec<ArrayRef>> {
        let mut out = vec![];
        for batch in decoder {
            let batch = batch.unwrap();
            for i in 0..batch.num_rows() {
                out.push(batch.columns().iter().map(|c| c.slice(i, 1)).collect());
            }
        }
        out
    }

    #[test]
    fn skipped_union_rows_advance_only_their_own_variants() {
        let all = rows(decoder(UNION, 1024, None));
        assert_eq!(all.len(), 5000);
        // Rows 0 (an int) and 1 (a string) carry different tags: skipping row 0 must leave the
        // string variant's first value for row 1. Then every third row, across batch edges.
        let ranges = [1..2, 5..1100, 2000..2001, 2003..2004, 4999..5000];
        let selection = RowSelection::from_consecutive_ranges(ranges.iter().cloned(), all.len());
        let picked = rows(decoder(UNION, 1024, Some(selection)));
        let expected: Vec<_> = ranges.iter().flat_map(Clone::clone).collect();
        assert_eq!(picked.len(), expected.len());
        for (got, &at) in picked.iter().zip(&expected) {
            for (g, e) in got.iter().zip(&all[at]) {
                assert_eq!(g.to_data(), e.to_data(), "row {at}");
            }
        }
    }

    #[test]
    fn a_failed_decode_ends_the_stripe() {
        // Corrupt one byte at a time inside the stripe until a batch after the first fails; the
        // decoder must then return nothing more, since its column streams are out of step.
        let mut bytes = UNION.to_vec();
        let mut seen = false;
        for at in 3..bytes.len() / 2 {
            bytes[at] ^= 0xff;
            let mut file = Bytes::copy_from_slice(&bytes);
            if let Ok(meta) = read_metadata(&mut file) {
                let root = meta.root_data_type().project(&ProjectionMask::all());
                let options = ArrowSchemaOptions::new()
                    .with_timestamp_precision(TimestampPrecision::Microsecond);
                let schema =
                    Arc::new(root.create_arrow_schema_with_options(&HashMap::new(), &options));
                if let Ok(stripe) =
                    Stripe::new(&mut file, &meta, &root, &meta.stripe_metadatas()[0])
                    && let Ok(mut d) =
                        NaiveStripeDecoder::new_with_selection(stripe, schema, 256, None)
                {
                    let mut batches = 0;
                    while let Some(next) = d.next() {
                        if next.is_err() {
                            if batches > 0 {
                                seen = true;
                            }
                            assert!(d.next().is_none(), "a batch after a failure, byte {at}");
                            break;
                        }
                        batches += 1;
                    }
                }
            }
            bytes[at] ^= 0xff;
            if seen {
                break;
            }
        }
        assert!(seen, "no corrupt byte made a later batch fail");
    }
}

#[cfg(test)]
mod skip_chunk_tests {
    use super::*;

    #[test]
    fn a_long_skip_decodes_a_chunk_at_a_time() {
        let mut largest = 0;
        let total = skipped_total(1_000_000, 4096, |part| {
            largest = largest.max(part.len());
            part.fill(2);
            Ok(())
        })
        .unwrap();
        assert_eq!((total, largest), (2_000_000, SKIP_CHUNK));
        // The total stays within Arrow's offsets across chunks.
        let e = skipped_total(3 * SKIP_CHUNK, 4096, |part| {
            part.fill(1 << 20);
            Ok(())
        });
        assert!(e.is_err());
        assert!(
            skipped_total(1, 1, |part| {
                part.fill(-1);
                Ok(())
            })
            .is_err()
        );
    }
}
