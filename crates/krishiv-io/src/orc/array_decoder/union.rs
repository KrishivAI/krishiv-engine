// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/union.rs), Apache-2.0; see NOTICE.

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

//! Union column decoder: tag stream plus one child decoder per variant, as an Arrow sparse union.

use std::sync::Arc;

use arrow_array::ArrayRef;

use arrow_buffer::BooleanBufferBuilder;

use crate::orc::error::ResultExt;
use arrow_array::UnionArray;
use arrow_buffer::Buffer;
use arrow_buffer::NullBuffer;
use arrow_schema::UnionFields;

use crate::orc::column::Column;
use crate::orc::encoding::PrimitiveValueDecoder;
use crate::orc::encoding::byte::ByteRleDecoder;
use crate::orc::error::ArrowSnafu;
use crate::orc::error::OrcError;
use crate::orc::error::Result;
use crate::orc::proto::stream::Kind;
use crate::orc::stripe::Stripe;

use super::{ArrayBatchDecoder, PresentDecoder, array_decoder_factory, derive_present_vec};

/// Decode ORC Union column into batches of Arrow Sparse UnionArrays.
pub(crate) struct UnionArrayDecoder {
    // fields and variants should have same length
    // TODO: encode this assumption into types
    fields: UnionFields,
    variants: Vec<Box<dyn ArrayBatchDecoder>>,
    tags: Box<dyn PrimitiveValueDecoder<i8> + Send>,
    present: Option<PresentDecoder>,
}

impl UnionArrayDecoder {
    pub(crate) fn new(column: &Column, fields: UnionFields, stripe: &Stripe) -> Result<Self> {
        let present = PresentDecoder::from_stripe(stripe, column);

        let tags = stripe.stream_map().get(column, Kind::Data);
        let tags = Box::new(ByteRleDecoder::new(tags));

        let variants = column
            .children()
            .iter()
            .zip(fields.iter())
            .map(|(child, (_, field))| array_decoder_factory(child, field.data_type(), stripe))
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            fields,
            variants,
            tags,
            present,
        })
    }
}

impl ArrayBatchDecoder for UnionArrayDecoder {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let present =
            derive_present_vec(&mut self.present, parent_present, batch_size).transpose()?;
        let mut tags = vec![0; batch_size];
        match &present {
            Some(present) => {
                // Since UnionArrays don't have nullability, we rely on child arrays.
                // So we default to first child (tag 0) for any nulls from this parent Union.
                self.tags.decode_spaced(&mut tags, present)?;
            }
            None => {
                self.tags.decode(&mut tags)?;
            }
        }

        // Calculate nullability for children
        let mut children_nullability = (0..self.variants.len())
            .map(|index| {
                let mut child_present = BooleanBufferBuilder::new(batch_size);
                child_present.append_n(batch_size, false);
                for idx in tags
                    .iter()
                    .enumerate()
                    // Where the parent expects the value of the child, we set to non-null.
                    // Otherwise for the sparse spots, we leave as null in children.
                    .filter_map(|(idx, &tag)| {
                        (usize::try_from(tag).ok() == Some(index)).then_some(idx)
                    })
                {
                    child_present.set_bit(idx, true);
                }
                child_present
            })
            .collect::<Vec<_>>();
        // If parent says a slot is null, we need to ensure the first child (0-index) also
        // encodes this information, since as mentioned before, Arrow UnionArrays don't store
        // nullability and rely on their children. We default to first child to encode this
        // information so need to enforce that here.
        if let Some(present) = &present
            && let Some(first_child) = children_nullability.first_mut()
        {
            for idx in present
                .iter()
                .enumerate()
                .filter_map(|(idx, parent_present)| (!parent_present).then_some(idx))
            {
                first_child.set_bit(idx, false);
            }
        }

        let child_arrays = self
            .variants
            .iter_mut()
            .zip(children_nullability)
            .map(|(decoder, mut present)| {
                let present = NullBuffer::from(present.finish());
                decoder.next_batch(batch_size, Some(&present))
            })
            .collect::<Result<Vec<_>>>()?;

        // Currently default to decoding as Sparse UnionArray so no value offsets
        let type_ids = Buffer::from_vec(tags.clone()).into();
        let array = UnionArray::try_new(self.fields.clone(), type_ids, None, child_arrays)
            .context(ArrowSnafu)?;
        let array = Arc::new(array);
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        use super::derive_present_vec;

        // Derive the combined present buffer like in next_batch
        let present = derive_present_vec(&mut self.present, parent_present, n).transpose()?;

        // Determine how many non-null values we need to skip from tags stream
        let non_null_count = if let Some(present) = &present {
            present.len() - present.null_count()
        } else {
            n
        };

        // Read the skipped tags (only non-null values have one): each variant's stream holds
        // values only for the rows tagged with it, so each variant skips its own count.
        // They are read `SKIP_CHUNK` at a time.
        let mut counts = vec![0_usize; self.variants.len()];
        let mut chunk = [0_i8; super::SKIP_CHUNK];
        let mut left = non_null_count;
        while left > 0 {
            let tags = &mut chunk[..left.min(super::SKIP_CHUNK)];
            self.tags.decode(tags)?;
            for &tag in &*tags {
                let slot = usize::try_from(tag)
                    .ok()
                    .and_then(|index| counts.get_mut(index))
                    .ok_or_else(|| OrcError::OutOfSpec {
                        msg: format!("union tag {tag} names no variant"),
                    })?;
                *slot += 1;
            }
            left -= tags.len();
        }
        for (decoder, count) in self.variants.iter_mut().zip(counts) {
            decoder.skip_values(count, None)?;
        }

        Ok(())
    }
}
