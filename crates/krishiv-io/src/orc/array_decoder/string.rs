// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./array_decoder/string.rs), Apache-2.0; see NOTICE.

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

//! String and binary column decoders for the direct and dictionary encodings.

use std::io::Read;
use std::marker::PhantomData;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef};

use arrow_array::GenericByteArray;

use crate::orc::error::ResultExt;
use arrow_array::StringArray;
use arrow_array::builder::StringBuilder;
use arrow_array::types::ByteArrayType;
use arrow_array::types::GenericBinaryType;
use arrow_array::types::GenericStringType;
use arrow_buffer::Buffer;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_select::take::take;

use crate::orc::array_decoder::{BatchBytes, checked_lengths, derive_present_vec};

/// The most string bytes reserved before they are read.
const MAX_PREALLOCATED_BYTES: usize = 8 << 20;
use crate::orc::column::Column;
use crate::orc::compression::Decompressor;
use crate::orc::encoding::PrimitiveValueDecoder;
use crate::orc::encoding::integer::get_unsigned_int_decoder;
use crate::orc::error::{ArrowSnafu, IoSnafu, OrcError, OutOfSpecSnafu, Result, ensure};
use crate::orc::proto::column_encoding::Kind as ColumnEncodingKind;
use crate::orc::proto::stream::Kind;
use crate::orc::stripe::Stripe;

use super::{ArrayBatchDecoder, Int64ArrayDecoder, PresentDecoder};

// TODO: reduce duplication with string below
pub(crate) fn new_binary_decoder(
    column: &Column,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    let present = PresentDecoder::from_stripe(stripe, column);

    let lengths = stripe.stream_map().get(column, Kind::Length);
    let lengths = get_unsigned_int_decoder(lengths, column.rle_version());

    let bytes = Box::new(stripe.stream_map().get(column, Kind::Data));
    Ok(Box::new(
        BinaryArrayDecoder::new(bytes, lengths, present).charging(stripe.bytes()),
    ))
}

pub(crate) fn new_string_decoder(
    column: &Column,
    stripe: &Stripe,
) -> Result<Box<dyn ArrayBatchDecoder>> {
    let kind = column.encoding().kind();
    let present = PresentDecoder::from_stripe(stripe, column);

    let lengths = stripe.stream_map().get(column, Kind::Length);
    let lengths = get_unsigned_int_decoder(lengths, column.rle_version());

    match kind {
        ColumnEncodingKind::Direct | ColumnEncodingKind::DirectV2 => {
            let bytes = Box::new(stripe.stream_map().get(column, Kind::Data));
            Ok(Box::new(
                DirectStringArrayDecoder::new(bytes, lengths, present).charging(stripe.bytes()),
            ))
        }
        ColumnEncodingKind::Dictionary | ColumnEncodingKind::DictionaryV2 => {
            let bytes = Box::new(stripe.stream_map().get(column, Kind::DictionaryData));
            // TODO: is this always guaranteed to be set for all dictionaries?
            let dictionary_size = column.dictionary_size();
            // Krishiv: the size is file input; read the entries in bounded chunks so a short
            // dictionary fails before slots are allocated for entries that never arrive.
            let dictionary_strings = read_dictionary(
                DirectStringArrayDecoder::new(bytes, lengths, None),
                dictionary_size,
                stripe.bytes(),
            )?;
            stripe
                .bytes()
                .add_dictionary(dictionary_bytes(&dictionary_strings), dictionary_size);
            let dictionary_strings = Arc::new(dictionary_strings);

            let indexes = stripe.stream_map().get(column, Kind::Data);
            let indexes = get_unsigned_int_decoder(indexes, column.rle_version());
            let indexes = Int64ArrayDecoder::new(indexes, present);

            Ok(Box::new(DictionaryStringArrayDecoder::new(
                indexes,
                dictionary_strings,
                Arc::clone(stripe.bytes()),
            )?))
        }
    }
}

/// Dictionary entries read per chunk.
const DICTIONARY_CHUNK: usize = 8192;

/// `size` dictionary entries in their stored order, read `DICTIONARY_CHUNK` at a time and
/// appended to one array, so the peak is the dictionary plus one chunk (not two copies).
/// Krishiv: the dictionary is held for the stripe's life. Each chunk's bytes are charged to the
/// stripe's count before the chunk is read (its lengths come first), so a chunk is refused when
/// it and everything the stripe holds already (other dictionaries) would pass the limit; then
/// it moves to `held` ([`BatchBytes::hold`]). Review of 2b3592bf9, finding 3.
fn read_dictionary(
    decoder: DirectStringArrayDecoder,
    size: usize,
    held: &Arc<BatchBytes>,
) -> Result<StringArray> {
    let mut decoder = decoder.charging(held);
    let mut read_chunk = |n: usize| -> Result<StringArray> {
        held.start_batch();
        let chunk = decoder.next_byte_batch(n, None).map_err(too_large)?;
        held.start_batch();
        // What the chunk's values and offsets take, not its buffers' capacity: a value buffer
        // grown by doubling would count up to twice its bytes (review of d53ccab35, finding 1).
        held.hold(dictionary_bytes(&chunk)).map_err(too_large)?;
        Ok(chunk)
    };
    if size <= DICTIONARY_CHUNK {
        return read_chunk(size);
    }
    // `size` is file input: grow with the entries read, never reserve it up front.
    let mut out = StringBuilder::with_capacity(DICTIONARY_CHUNK, 0);
    let mut bytes = 0_usize;
    let mut left = size;
    while left > 0 {
        let n = left.min(DICTIONARY_CHUNK);
        let chunk = read_chunk(n)?;
        // The builder's i32 offsets would overflow (a panic) past i32::MAX bytes.
        bytes = bytes.saturating_add(chunk.value_data().len());
        ensure!(
            i32::try_from(bytes).is_ok(),
            OutOfSpecSnafu {
                msg: "a string dictionary over 2 GiB",
            }
        );
        out.extend(chunk.iter());
        left -= n;
    }
    Ok(out.finish())
}

/// The bytes a dictionary chunk holds: its string bytes and its offsets.
fn dictionary_bytes(chunk: &StringArray) -> usize {
    chunk
        .value_data()
        .len()
        .saturating_add(chunk.offsets().inner().inner().len())
}

/// A dictionary past the limit is [`OrcError::DictionaryTooLarge`], a resource limit, not a
/// batch to read again in fewer rows.
fn too_large(e: OrcError) -> OrcError {
    match e {
        OrcError::BatchTooLarge { bytes, limit } => OrcError::DictionaryTooLarge { bytes, limit },
        e => e,
    }
}

// TODO: check this offset size type
pub(crate) type DirectStringArrayDecoder = GenericByteArrayDecoder<GenericStringType<i32>>;
pub(crate) type BinaryArrayDecoder = GenericByteArrayDecoder<GenericBinaryType<i32>>;

pub(crate) struct GenericByteArrayDecoder<T: ByteArrayType> {
    bytes: Box<Decompressor>,
    lengths: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    present: Option<PresentDecoder>,
    phantom: PhantomData<T>,
    /// Krishiv: the batch's string bytes are counted here before they are read.
    charged: Arc<BatchBytes>,
}

impl<T: ByteArrayType> GenericByteArrayDecoder<T> {
    fn new(
        bytes: Box<Decompressor>,
        lengths: Box<dyn PrimitiveValueDecoder<i64> + Send>,
        present: Option<PresentDecoder>,
    ) -> Self {
        Self {
            bytes,
            lengths,
            present,
            phantom: Default::default(),
            charged: Arc::default(),
        }
    }

    /// The same decoder, counting its string bytes in the stripe's `bytes`.
    fn charging(mut self, bytes: &Arc<BatchBytes>) -> Self {
        self.charged = Arc::clone(bytes);
        self
    }

    fn next_byte_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<GenericByteArray<T>> {
        let present =
            derive_present_vec(&mut self.present, parent_present, batch_size).transpose()?;

        let mut lengths = vec![0; batch_size];
        if let Some(present) = &present {
            self.lengths.decode_spaced(&mut lengths, present)?;
        } else {
            self.lengths.decode(&mut lengths)?;
        }
        let (lengths, total_length) = checked_lengths(&lengths, batch_size)?;
        self.charged.charge(total_length)?;
        // Fetch all data bytes at once. Krishiv: capacity grows with the bytes actually read, so a
        // corrupt length cannot allocate ahead of the data.
        let mut bytes = Vec::with_capacity(total_length.min(MAX_PREALLOCATED_BYTES));
        self.bytes
            .by_ref()
            .take(u64::try_from(total_length).unwrap_or(u64::MAX))
            .read_to_end(&mut bytes)
            .context(IoSnafu)?;
        let bytes = Buffer::from(bytes);
        let offsets = OffsetBuffer::<T::Offset>::from_lengths(lengths);

        let null_buffer = match present {
            // Edge case where keys of map cannot have a null buffer
            Some(present) if present.null_count() == 0 => None,
            _ => present,
        };
        let array =
            GenericByteArray::<T>::try_new(offsets, bytes, null_buffer).context(ArrowSnafu)?;
        Ok(array)
    }
}

impl<T: ByteArrayType> ArrayBatchDecoder for GenericByteArrayDecoder<T> {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let array = self.next_byte_batch(batch_size, parent_present)?;
        let array = Arc::new(array) as ArrayRef;
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        use crate::orc::array_decoder::skip_present_and_get_non_null_count;

        let non_null_count =
            skip_present_and_get_non_null_count(&mut self.present, parent_present, n)?;

        // Decode lengths to determine how many bytes to skip
        let total_bytes =
            super::skipped_total(non_null_count, n, |part| self.lengths.decode(part))?;

        // Skip the data bytes
        // TODO: can we use the decompressor to skip the bytes?
        let wanted = u64::try_from(total_bytes).unwrap_or(u64::MAX);
        let skipped = std::io::copy(&mut self.bytes.by_ref().take(wanted), &mut std::io::sink())
            .context(IoSnafu)?;
        // Krishiv: a DATA stream that ends inside a skipped value is truncated, not skipped.
        if skipped != wanted {
            return OutOfSpecSnafu {
                msg: "string DATA stream ends inside a skipped value",
            }
            .fail();
        }

        Ok(())
    }
}

pub(crate) struct DictionaryStringArrayDecoder {
    indexes: Int64ArrayDecoder,
    dictionary: Arc<StringArray>,
    /// Krishiv: the batch's copied entries are counted here before `take` copies them.
    charged: Arc<BatchBytes>,
}

impl DictionaryStringArrayDecoder {
    fn new(
        indexes: Int64ArrayDecoder,
        dictionary: Arc<StringArray>,
        charged: Arc<BatchBytes>,
    ) -> Result<Self> {
        Ok(Self {
            indexes,
            dictionary,
            charged,
        })
    }
}

impl ArrayBatchDecoder for DictionaryStringArrayDecoder {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        let keys = self
            .indexes
            .next_primitive_batch(batch_size, parent_present)?;
        // TODO: ORC spec states: For dictionary encodings the dictionary is sorted
        //       (in lexicographical order of bytes in the UTF-8 encodings).
        //       So we can set the is_ordered property here?
        // Krishiv: materialise the dictionary as a plain StringArray (every stripe yields the same
        // type), by `take` on the dictionary values rather than a dictionary cast.
        // Krishiv: keys are file input; one outside the dictionary is an error, not a panic.
        let size = i64::try_from(self.dictionary.len()).unwrap_or(i64::MAX);
        if keys.iter().flatten().any(|k| !(0..size).contains(&k)) {
            return OutOfSpecSnafu {
                msg: format!("a dictionary key outside a {size}-entry dictionary"),
            }
            .fail();
        }
        if size == 0 {
            return Ok(arrow_array::new_null_array(
                self.dictionary.data_type(),
                keys.len(),
            ));
        }
        // Krishiv: every key copies its entry, so a batch of keys naming a large entry is large;
        // count the copy before making it.
        let copied = keys.iter().flatten().fold(0_usize, |sum, k| {
            let entry = usize::try_from(k).map_or(0, |k| self.dictionary.value_length(k));
            sum.saturating_add(usize::try_from(entry).unwrap_or(usize::MAX))
        });
        self.charged.charge(copied)?;
        let array = take(self.dictionary.as_ref(), &keys, None).context(ArrowSnafu)?;
        Ok(array)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        self.indexes.skip_values(n, parent_present)
    }
}

#[cfg(test)]
mod skip_tests {
    use bytes::Bytes;

    use super::DirectStringArrayDecoder;
    use crate::orc::array_decoder::ArrayBatchDecoder;
    use crate::orc::compression::Decompressor;
    use crate::orc::encoding::integer::RleVersion;
    use crate::orc::encoding::integer::get_unsigned_int_decoder;

    fn decoder(data: &'static [u8]) -> DirectStringArrayDecoder {
        // RLE v1 lengths: one literal, 4.
        let lengths =
            get_unsigned_int_decoder(std::io::Cursor::new([0xFF_u8, 0x04]), RleVersion::V1);
        let bytes = Decompressor::new(Bytes::from_static(data), None, vec![]);
        DirectStringArrayDecoder::new(Box::new(bytes), lengths, None)
    }

    #[test]
    fn a_skip_past_the_end_of_data_is_an_error() {
        assert!(decoder(b"abcd").skip_values(1, None).is_ok());
        assert!(decoder(b"ab").skip_values(1, None).is_err());
    }
}

#[cfg(test)]
mod dictionary_tests {
    use arrow_array::Array;
    use std::sync::Arc;

    use bytes::Bytes;

    use super::{BatchBytes, DirectStringArrayDecoder, read_dictionary};
    use crate::orc::compression::Decompressor;
    use crate::orc::encoding::integer::{RleVersion, get_unsigned_int_decoder};

    /// `runs` RLE v1 runs of 130 lengths of 1, and 130 * `runs` bytes `a`.
    fn decoder(runs: usize) -> DirectStringArrayDecoder {
        let lengths = [127u8, 0, 1].repeat(runs);
        let lengths = Decompressor::new(Bytes::from(lengths), None, vec![]);
        let lengths = get_unsigned_int_decoder(lengths, RleVersion::V1);
        let data = Decompressor::new(Bytes::from(vec![b'a'; 130 * runs]), None, vec![]);
        DirectStringArrayDecoder::new(Box::new(data), lengths, None)
    }

    #[test]
    fn a_dictionary_past_one_chunk_keeps_its_order() {
        let held = Arc::new(BatchBytes::default());
        let dict = read_dictionary(decoder(80), 10_000, &held).unwrap();
        assert!(held.held() >= 10_000, "{}", held.held());
        assert_eq!(dict.len(), 10_000);
        assert_eq!(dict.value(9_999), "a");
    }

    #[test]
    fn a_short_dictionary_fails_without_allocating_its_declared_size() {
        let held = Arc::new(BatchBytes::default());
        assert!(read_dictionary(decoder(80), usize::MAX / 2, &held).is_err());
    }

    /// A chunk is refused before it is read when it and what the stripe already holds (another
    /// dictionary) would pass the limit (review of 2b3592bf9, finding 3).
    #[test]
    fn a_dictionary_chunk_counts_what_the_stripe_holds_before_it_is_read() {
        let held = Arc::new(BatchBytes::default());
        held.set_limit(20_000);
        held.hold(15_000).unwrap();
        assert!(read_dictionary(decoder(80), 10_000, &held).is_err());
        assert_eq!(held.held(), 15_000);
        assert!(held.batch() <= 5_000, "{}", held.batch());
    }
}
