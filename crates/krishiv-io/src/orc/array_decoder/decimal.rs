// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/decimal.rs), Apache-2.0; see NOTICE.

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

//! Decimal column decoder: unbounded varint values rescaled to the column's precision and scale.

use std::cmp::Ordering;
use std::sync::Arc;

use crate::orc::error::ResultExt;
use arrow_array::ArrayRef;
use arrow_array::types::{Decimal128Type, DecimalType};
use arrow_buffer::NullBuffer;

use crate::orc::encoding::PrimitiveValueDecoder;
use crate::orc::encoding::decimal::UnboundedVarintStreamDecoder;
use crate::orc::encoding::integer::get_signed_int_decoder;
use crate::orc::error::{ArrowSnafu, OrcError, OutOfSpecSnafu};
use crate::orc::proto::stream::Kind;
use crate::orc::stripe::Stripe;
use crate::orc::{column::Column, error::Result};

use super::{ArrayBatchDecoder, PresentDecoder, PrimitiveArrayDecoder};

pub(crate) fn new_decimal_decoder(
    column: &Column,
    stripe: &Stripe,
    precision: u8,
    scale: i8,
) -> Box<dyn ArrayBatchDecoder> {
    // `scale` is 0..=precision (checked when the schema was read).
    let fixed_scale = u32::try_from(scale).unwrap_or(0);
    let varint_iter = stripe.stream_map().get(column, Kind::Data);
    let varint_iter = Box::new(UnboundedVarintStreamDecoder::new(varint_iter));

    // Scale is specified on a per varint basis (in addition to being encoded in the type)
    let scale_iter = stripe.stream_map().get(column, Kind::Secondary);
    let scale_iter = get_signed_int_decoder::<i32>(scale_iter, column.rle_version());

    let present = PresentDecoder::from_stripe(stripe, column);

    let iter = DecimalScaleRepairDecoder {
        varint_iter,
        scale_iter,
        fixed_scale,
    };
    let iter = Box::new(iter);

    Box::new(DecimalArrayDecoder::new(precision, scale, iter, present))
}

/// Wrapper around PrimitiveArrayDecoder to allow specifying the precision and scale
/// of the output decimal array.
pub(crate) struct DecimalArrayDecoder {
    precision: u8,
    scale: i8,
    inner: PrimitiveArrayDecoder<Decimal128Type>,
}

impl DecimalArrayDecoder {
    pub(crate) fn new(
        precision: u8,
        scale: i8,
        iter: Box<dyn PrimitiveValueDecoder<i128> + Send>,
        present: Option<PresentDecoder>,
    ) -> Self {
        let inner = PrimitiveArrayDecoder::<Decimal128Type>::new(iter, present);
        Self {
            precision,
            scale,
            inner,
        }
    }
}

impl ArrayBatchDecoder for DecimalArrayDecoder {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let array = self
            .inner
            .next_primitive_batch(batch_size, parent_present)?
            .with_precision_and_scale(self.precision, self.scale)
            .context(ArrowSnafu)?;
        // Krishiv: the type check above is on the parameters only; a value wider than the
        // declared precision fails the read as Spark's does (`Decimal.toPrecision` after Hive's
        // reader, NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION).
        if let Some(v) = array
            .iter()
            .flatten()
            .find(|v| !Decimal128Type::is_valid_decimal_precision(*v, self.precision))
        {
            return Err(out_of_range(v, self.precision, self.scale));
        }
        let array = Arc::new(array) as ArrayRef;
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        self.inner.skip_values(n, parent_present)
    }
}

/// The error for `value` (unscaled, at `scale`) that does not fit DECIMAL(`precision`, `scale`),
/// with Spark's two renderings of the value.
fn out_of_range(value: i128, precision: u8, scale: i8) -> OrcError {
    let rounded = Decimal128Type::format_decimal(value, precision, scale);
    let original = if rounded.contains('.') {
        rounded
            .trim_end_matches('0')
            .trim_end_matches('.')
            .to_owned()
    } else {
        rounded.clone()
    };
    OrcError::DecimalOutOfRange {
        rounded,
        original,
        precision,
        scale,
    }
}

/// This iter fixes the scales of the varints decoded as scale is specified on a per
/// varint basis, and needs to align with type specified scale
struct DecimalScaleRepairDecoder {
    varint_iter: Box<dyn PrimitiveValueDecoder<i128> + Send>,
    scale_iter: Box<dyn PrimitiveValueDecoder<i32> + Send>,
    fixed_scale: u32,
}

impl PrimitiveValueDecoder<i128> for DecimalScaleRepairDecoder {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.varint_iter.skip(n)?;
        self.scale_iter.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [i128]) -> Result<()> {
        // TODO: can probably optimize, reuse buffers?
        let mut varint = vec![0; out.len()];
        let mut scale = vec![0; out.len()];
        self.varint_iter.decode(&mut varint)?;
        self.scale_iter.decode(&mut scale)?;
        for (slot, (&varint, &scale)) in out.iter_mut().zip(varint.iter().zip(scale.iter())) {
            *slot = fix_i128_scale(varint, self.fixed_scale, scale)?;
        }
        Ok(())
    }
}

/// `i` at scale `varying_scale` (from the file's scale stream) rescaled to `fixed_scale`.
/// Krishiv: checked arithmetic, so a corrupt scale stream is an error rather than an overflow.
/// Narrowing truncates as orc-rust does (ORC Java rounds half up; see the F7 goldens).
fn fix_i128_scale(i: i128, fixed_scale: u32, varying_scale: i32) -> Result<i128> {
    let Ok(varying_scale) = u32::try_from(varying_scale) else {
        return OutOfSpecSnafu {
            msg: format!("negative decimal scale {varying_scale} in the scale stream"),
        }
        .fail();
    };
    match fixed_scale.cmp(&varying_scale) {
        Ordering::Less => {
            // The value has more fractional digits than the column: divide them away. Past
            // 10^38 every i128 decimal rounds to 0.
            Ok(10_i128
                .checked_pow(varying_scale - fixed_scale)
                .map_or(0, |factor| i / factor))
        }
        Ordering::Equal => Ok(i),
        Ordering::Greater => 10_i128
            .checked_pow(fixed_scale - varying_scale)
            .and_then(|factor| i.checked_mul(factor))
            .map_or_else(
                || {
                    OutOfSpecSnafu {
                        msg: format!(
                            "decimal value {i} at scale {varying_scale} overflows at scale {fixed_scale}"
                        ),
                    }
                    .fail()
                },
                Ok,
            ),
    }
}

#[cfg(test)]
mod tests {
    use super::fix_i128_scale;
    use super::{ArrayBatchDecoder, DecimalArrayDecoder};
    use crate::orc::encoding::PrimitiveValueDecoder;
    use crate::orc::error::Result;

    struct Values(Vec<i128>);

    impl PrimitiveValueDecoder<i128> for Values {
        fn skip(&mut self, n: usize) -> Result<()> {
            self.0.drain(..n);
            Ok(())
        }

        fn decode(&mut self, out: &mut [i128]) -> Result<()> {
            out.copy_from_slice(&self.0[..out.len()]);
            self.0.drain(..out.len());
            Ok(())
        }
    }

    #[test]
    fn a_value_wider_than_the_declared_precision_is_an_error() {
        // DECIMAL(4,1): 999.9 fits, 1234.5 does not.
        let mut ok = DecimalArrayDecoder::new(4, 1, Box::new(Values(vec![9_999, -9_999])), None);
        assert_eq!(ok.next_batch(2, None).unwrap().len(), 2);
        let mut wide = DecimalArrayDecoder::new(4, 1, Box::new(Values(vec![9_999, 12_345])), None);
        assert!(wide.next_batch(2, None).is_err());
    }

    #[test]
    fn rescales_up_down_and_refuses_corrupt_scales() {
        assert_eq!(fix_i128_scale(12_345, 2, 2).unwrap(), 12_345);
        assert_eq!(fix_i128_scale(12_345, 4, 2).unwrap(), 1_234_500);
        assert_eq!(fix_i128_scale(12_345, 1, 3).unwrap(), 123);
        assert_eq!(fix_i128_scale(-12_345, 1, 3).unwrap(), -123);
        // A scale far past i128's digits: narrowing gives 0, widening is an error, never a panic.
        assert_eq!(fix_i128_scale(12_345, 0, 1_000).unwrap(), 0);
        assert!(fix_i128_scale(1, 38, 0).is_ok());
        assert!(fix_i128_scale(i128::MAX / 10, 38, 0).is_err());
        assert!(fix_i128_scale(1, 2, -1).is_err());
    }
}
