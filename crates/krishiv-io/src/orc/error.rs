// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./error.rs), Apache-2.0; see NOTICE.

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

//! The ORC reader's internal error, and selectors with the call shapes the forked code was written
//! against (`XSnafu { .. }.fail()`, `.build()`, `result.context(XSnafu)`, `option.context(XSnafu { .. })`,
//! `ensure!`). Krishiv: snafu replaced by `thiserror` (no source locations); the format boundary maps an
//! `OrcError` to a Spark error class.

use std::io;

use arrow_schema::ArrowError;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::TimeUnit;

use crate::orc::schema::DataType;

/// A failure reading an ORC file.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OrcError {
    #[error("Failed to read, source: {source}")]
    IoError { source: io::Error },

    #[error("Empty file")]
    EmptyFile,

    #[error("Out of spec, message: {msg}")]
    OutOfSpec { msg: String },

    /// A decimal value with more digits than its column's precision. Spark's ORC reader fails the
    /// same read with `NUMERIC_VALUE_OUT_OF_RANGE.WITHOUT_SUGGESTION` (Spark 4.2.0 golden
    /// `decimal_overflow`); the format boundary maps it to that class.
    #[error(
        "The {rounded} rounded half up from {original} cannot be represented as Decimal({precision}, {scale})"
    )]
    DecimalOutOfRange {
        /// The value at the column's scale (Spark's `roundedValue`).
        rounded: String,
        /// The value with trailing fractional zeros dropped, as Hive's `HiveDecimal` normalises
        /// it (Spark's `originalValue`).
        original: String,
        precision: u8,
        scale: i8,
    },

    #[error("Failed to decode float, source: {source}")]
    DecodeFloat { source: io::Error },

    #[error(
        "Overflow while decoding timestamp (seconds={seconds}, nanoseconds={nanoseconds}) to {to_time_unit:?}"
    )]
    DecodeTimestamp {
        seconds: i64,
        nanoseconds: u64,
        to_time_unit: TimeUnit,
    },

    #[cfg(test)]
    #[error("Cannot encode timestamp value {value} in {time_unit:?} as an ORC timestamp")]
    EncodeTimestamp { value: i64, time_unit: TimeUnit },

    #[error(
        "String/Binary data size ({total_length} bytes) exceeds maximum offset size ({max_size}) \
         with current batch size {batch_size}. Please reduce the batch size to avoid offset overflow."
    )]
    OffsetOverflow {
        total_length: i64,
        max_size: i32,
        batch_size: usize,
    },

    /// Krishiv: a batch (with what its stripe holds) would allocate more than the reader allows
    /// one batch; lengths in the file say so before any of it is allocated.
    #[error(
        "a batch of this ORC stripe needs at least {bytes} bytes, more than the {limit} bytes \
         the reader decodes in one batch: a corrupt file or a single row too large to read"
    )]
    BatchTooLarge { bytes: usize, limit: usize },

    /// Krishiv: one row alone needs more than the batch limit.
    #[error(
        "one row of this ORC stripe needs at least {bytes} bytes, more than the {limit} bytes \
         the reader decodes in one batch"
    )]
    RowTooLarge { bytes: usize, limit: usize },

    /// Krishiv: a stripe's string dictionaries alone need more than the batch limit.
    #[error(
        "the string dictionaries of this ORC stripe need at least {bytes} bytes, more than the \
         {limit} bytes the reader holds for a stripe"
    )]
    DictionaryTooLarge { bytes: usize, limit: usize },

    /// Krishiv: the file footer inflates or decodes past what the reader holds.
    #[error("{reason}")]
    FooterTooLarge { reason: String, limit: usize },

    #[error("Failed to decode proto, source: {source}")]
    DecodeProto {
        source: crate::orc::proto::wire::ProtoError,
    },

    #[error("No types found")]
    NoTypes,

    #[error("unsupported type variant: {msg}")]
    UnsupportedTypeVariant { msg: &'static str },

    #[error("Cannot decode ORC type {orc_type:?} into Arrow type {arrow_type:?}")]
    MismatchedSchema {
        orc_type: DataType,
        arrow_type: ArrowDataType,
    },

    #[error("Failed to convert to record batch: {source}")]
    ConvertRecordBatch { source: ArrowError },

    #[error("Varint being decoded is too large")]
    VarintTooLarge,

    #[error("unexpected: {msg}")]
    Unexpected { msg: String },

    #[error("Failed to build zstd decoder: {source}")]
    BuildZstdDecoder { source: io::Error },

    #[error("Failed to build snappy decoder: {source}")]
    BuildSnappyDecoder { source: snap::Error },

    #[error("Failed to build lzo decoder: {source}")]
    BuildLzoDecoder { source: crate::orc::lzo::LzoError },

    #[error("Failed to build lz4 decoder: {source}")]
    BuildLz4Decoder {
        source: lz4_flex::block::DecompressError,
    },

    #[error("Arrow error: {source}")]
    Arrow { source: ArrowError },
}

/// The ORC reader's result.
pub(crate) type Result<T, E = OrcError> = std::result::Result<T, E>;

impl From<OrcError> for ArrowError {
    fn from(value: OrcError) -> Self {
        ArrowError::ExternalError(Box::new(value))
    }
}

/// A selector that becomes an [`OrcError`] given the failure's source.
pub(crate) trait IntoError<S> {
    /// The error with `source` as its cause.
    fn into_error(self, source: S) -> OrcError;
}

/// The source a selector without one receives (from an `Option` or a failed condition).
pub(crate) struct NoneError;

/// `result.context(Selector)`: wrap the error of a `Result`.
pub(crate) trait ResultExt<T, E> {
    /// The result with its error wrapped by `selector`.
    fn context<C: IntoError<E>>(self, selector: C) -> Result<T>;
}

impl<T, E> ResultExt<T, E> for std::result::Result<T, E> {
    fn context<C: IntoError<E>>(self, selector: C) -> Result<T> {
        self.map_err(|source| selector.into_error(source))
    }
}

/// `option.context(Selector { .. })`: a `None` becomes the selector's error.
pub(crate) trait OptionExt<T> {
    /// The value, or the selector's error when there is none.
    fn context<C: IntoError<NoneError>>(self, selector: C) -> Result<T>;
}

impl<T> OptionExt<T> for Option<T> {
    fn context<C: IntoError<NoneError>>(self, selector: C) -> Result<T> {
        self.ok_or_else(|| selector.into_error(NoneError))
    }
}

/// `ensure!(condition, Selector { .. })`: return the selector's error when the condition is false.
macro_rules! ensure {
    ($cond:expr, $selector:expr $(,)?) => {
        if !$cond {
            return ::std::result::Result::Err(
                $crate::orc::error::IntoError::into_error($selector, $crate::orc::error::NoneError)
                    .into(),
            );
        }
    };
}
pub(crate) use ensure;

/// Selectors of variants that wrap a source error.
macro_rules! source_selectors {
    ($($selector:ident => $variant:ident($source:ty)),* $(,)?) => {$(
        #[doc = concat!("Selector of [`OrcError::", stringify!($variant), "`].")]
        #[derive(Debug, Clone, Copy)]
        pub(crate) struct $selector;

        impl IntoError<$source> for $selector {
            fn into_error(self, source: $source) -> OrcError {
                OrcError::$variant { source }
            }
        }
    )*};
}

source_selectors! {
    IoSnafu => IoError(io::Error),
    DecodeFloatSnafu => DecodeFloat(io::Error),
    DecodeProtoSnafu => DecodeProto(crate::orc::proto::wire::ProtoError),
    ConvertRecordBatchSnafu => ConvertRecordBatch(ArrowError),
    BuildZstdDecoderSnafu => BuildZstdDecoder(io::Error),
    BuildSnappyDecoderSnafu => BuildSnappyDecoder(snap::Error),
    BuildLzoDecoderSnafu => BuildLzoDecoder(crate::orc::lzo::LzoError),
    BuildLz4DecoderSnafu => BuildLz4Decoder(lz4_flex::block::DecompressError),
    ArrowSnafu => Arrow(ArrowError),
}

/// `fail` and `build` for selectors of variants without a source.
macro_rules! leaf_methods {
    ($selector:ty $(, $param:ident: $bound:path)?) => {
        impl$(<$param: $bound>)? $selector {
            /// The error this selector names.
            pub(crate) fn build(self) -> OrcError {
                IntoError::into_error(self, NoneError)
            }

            /// `Err` of the error this selector names.
            pub(crate) fn fail<T>(self) -> Result<T> {
                Err(self.build())
            }
        }
    };
}

/// Selector of [`OrcError::EmptyFile`].
pub(crate) struct EmptyFileSnafu;
impl IntoError<NoneError> for EmptyFileSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::EmptyFile
    }
}
leaf_methods!(EmptyFileSnafu);

/// Selector of [`OrcError::NoTypes`].
pub(crate) struct NoTypesSnafu;
impl IntoError<NoneError> for NoTypesSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::NoTypes
    }
}
leaf_methods!(NoTypesSnafu);

/// Selector of [`OrcError::VarintTooLarge`].
pub(crate) struct VarintTooLargeSnafu;
impl IntoError<NoneError> for VarintTooLargeSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::VarintTooLarge
    }
}
leaf_methods!(VarintTooLargeSnafu);

/// Selector of [`OrcError::OutOfSpec`].
pub(crate) struct OutOfSpecSnafu<M> {
    pub(crate) msg: M,
}
impl<M: Into<String>> IntoError<NoneError> for OutOfSpecSnafu<M> {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::OutOfSpec {
            msg: self.msg.into(),
        }
    }
}
leaf_methods!(OutOfSpecSnafu<M>, M: Into<String>);

/// Selector of [`OrcError::Unexpected`].
pub(crate) struct UnexpectedSnafu<M> {
    pub(crate) msg: M,
}
impl<M: Into<String>> IntoError<NoneError> for UnexpectedSnafu<M> {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::Unexpected {
            msg: self.msg.into(),
        }
    }
}
leaf_methods!(UnexpectedSnafu<M>, M: Into<String>);

/// Selector of [`OrcError::UnsupportedTypeVariant`].
pub(crate) struct UnsupportedTypeVariantSnafu {
    pub(crate) msg: &'static str,
}
impl IntoError<NoneError> for UnsupportedTypeVariantSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::UnsupportedTypeVariant { msg: self.msg }
    }
}
leaf_methods!(UnsupportedTypeVariantSnafu);

/// Selector of [`OrcError::DecodeTimestamp`].
pub(crate) struct DecodeTimestampSnafu {
    pub(crate) seconds: i64,
    pub(crate) nanoseconds: u64,
    pub(crate) to_time_unit: TimeUnit,
}
impl IntoError<NoneError> for DecodeTimestampSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::DecodeTimestamp {
            seconds: self.seconds,
            nanoseconds: self.nanoseconds,
            to_time_unit: self.to_time_unit,
        }
    }
}
leaf_methods!(DecodeTimestampSnafu);

/// Selector of [`OrcError::OffsetOverflow`].
pub(crate) struct OffsetOverflowSnafu {
    pub(crate) total_length: i64,
    pub(crate) max_size: i32,
    pub(crate) batch_size: usize,
}
impl IntoError<NoneError> for OffsetOverflowSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::OffsetOverflow {
            total_length: self.total_length,
            max_size: self.max_size,
            batch_size: self.batch_size,
        }
    }
}
leaf_methods!(OffsetOverflowSnafu);

/// Selector of [`OrcError::RowTooLarge`].
pub(crate) struct RowTooLargeSnafu {
    pub(crate) bytes: usize,
    pub(crate) limit: usize,
}
impl IntoError<NoneError> for RowTooLargeSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::RowTooLarge {
            bytes: self.bytes,
            limit: self.limit,
        }
    }
}

/// Selector of [`OrcError::BatchTooLarge`].
pub(crate) struct BatchTooLargeSnafu {
    pub(crate) bytes: usize,
    pub(crate) limit: usize,
}
impl IntoError<NoneError> for BatchTooLargeSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::BatchTooLarge {
            bytes: self.bytes,
            limit: self.limit,
        }
    }
}
leaf_methods!(BatchTooLargeSnafu);
leaf_methods!(RowTooLargeSnafu);

/// Selector of [`OrcError::MismatchedSchema`].
pub(crate) struct MismatchedSchemaSnafu {
    pub(crate) orc_type: DataType,
    pub(crate) arrow_type: ArrowDataType,
}
impl IntoError<NoneError> for MismatchedSchemaSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::MismatchedSchema {
            orc_type: self.orc_type,
            arrow_type: self.arrow_type,
        }
    }
}
leaf_methods!(MismatchedSchemaSnafu);

/// Selector of [`OrcError::EncodeTimestamp`] (test-only encoder).
#[cfg(test)]
pub(crate) struct EncodeTimestampSnafu {
    pub(crate) value: i64,
    pub(crate) time_unit: TimeUnit,
}
#[cfg(test)]
impl IntoError<NoneError> for EncodeTimestampSnafu {
    fn into_error(self, _: NoneError) -> OrcError {
        OrcError::EncodeTimestamp {
            value: self.value,
            time_unit: self.time_unit,
        }
    }
}
#[cfg(test)]
leaf_methods!(EncodeTimestampSnafu);
