// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/list.rs), Apache-2.0; see NOTICE.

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

//! List column decoder: lengths from the parent stream, child values decoded as one flat array.

use std::sync::Arc;

use arrow_array::ArrayRef;

use crate::orc::error::ResultExt;
use arrow_array::ListArray;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;
use arrow_schema::FieldRef;

use crate::orc::array_decoder::{checked_lengths, derive_present_vec};
use crate::orc::column::Column;
use crate::orc::encoding::PrimitiveValueDecoder;
use crate::orc::encoding::integer::get_unsigned_int_decoder;
use crate::orc::proto::stream::Kind;

use crate::orc::error::{ArrowSnafu, Result};
use crate::orc::stripe::Stripe;

use super::{ArrayBatchDecoder, PresentDecoder, array_decoder_factory};

pub(crate) struct ListArrayDecoder {
    inner: Box<dyn ArrayBatchDecoder>,
    present: Option<PresentDecoder>,
    lengths: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    field: FieldRef,
}

impl ListArrayDecoder {
    pub(crate) fn new(column: &Column, field: Arc<Field>, stripe: &Stripe) -> Result<Self> {
        let present = PresentDecoder::from_stripe(stripe, column);

        let child = &column.children()[0];
        let inner = array_decoder_factory(child, field.data_type(), stripe)?;

        let reader = stripe.stream_map().get(column, Kind::Length);
        let lengths = get_unsigned_int_decoder(reader, column.rle_version());

        Ok(Self {
            inner,
            present,
            lengths,
            field,
        })
    }
}

impl ArrayBatchDecoder for ListArrayDecoder {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let present =
            derive_present_vec(&mut self.present, parent_present, batch_size).transpose()?;

        let mut lengths = vec![0; batch_size];
        if let Some(present) = &present {
            self.lengths.decode_spaced(&mut lengths, present)?;
        } else {
            self.lengths.decode(&mut lengths)?;
        }
        let (lengths, total_length) = checked_lengths(&lengths, batch_size)?;
        // Fetch child array as one Array with total_length elements
        let child_array = self.inner.next_batch(total_length, None)?;
        let offsets = OffsetBuffer::from_lengths(lengths);
        let null_buffer = present;

        let array = ListArray::try_new(
            std::sync::Arc::<arrow_schema::Field>::clone(&self.field),
            offsets,
            child_array,
            null_buffer,
        )
        .context(ArrowSnafu)?;
        let array = Arc::new(array);
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        use super::skip_present_and_get_non_null_count;

        let non_null_count =
            skip_present_and_get_non_null_count(&mut self.present, parent_present, n)?;

        // Decode lengths to determine how many child values to skip
        let mut lengths = vec![0; non_null_count];
        self.lengths.decode(&mut lengths)?;
        let (_, total_length) = checked_lengths(&lengths, n)?;

        // Skip the child values (children don't have parent_present from list)
        self.inner.skip_values(total_length, None)?;

        Ok(())
    }
}
