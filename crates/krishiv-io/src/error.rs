// SPDX-License-Identifier: Apache-2.0
//! Errors of the I/O layer. Every error is a [`KrishivError`]:
//!
//! | Situation | Error class |
//! |---|---|
//! | footer / metadata cannot be decoded | `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` |
//! | data cannot be decoded | `FAILED_READ_FILE.NO_HINT` |
//! | a compressed chunk inflates past the reader's limit | `KRISHIV_COMPRESSED_CHUNK_TOO_LARGE` |
//! | a `STRING` value is not valid UTF-8 | `INVALID_UTF8_STRING` |
//! | the store failed (after retries, or with a non-retryable error) | `KRISHIV_OBJECT_STORE_REQUEST_FAILED` |
//! | the file was deleted after listing | `FAILED_READ_FILE.FILE_NOT_EXIST` |
//! | a stored type cannot be read as the requested type | `FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH` |
//! | case-insensitive resolution matched several fields | `FAILED_READ_FILE.NO_HINT` caused by `_LEGACY_ERROR_TEMP_2093` |
//! | the file changed between planning and reading | `KRISHIV_FILE_CHANGED_DURING_READ` |
//! | an upload or an encoder failed | `TASK_WRITE_FAILED` |
//! | unknown / invalid format option | `KRISHIV_UNKNOWN_FORMAT_OPTION` / `KRISHIV_INVALID_FORMAT_OPTION_VALUE` |
//! | the scan was cancelled | `OPERATION_CANCELED` |
//!
//! Spark wraps reader failures as `FAILED_READ_FILE.NO_HINT` with the detail in
//! the Java cause. The error carries it as its [`cause`](KrishivError::cause):
//! the classified condition where Spark's cause has one (the duplicate-field
//! error), `KRISHIV_FILE_NOT_DECODED` with the decoder's reason for a damaged
//! file. The reason is also logged with the redacted path.

use std::fmt;

use crate::scan_path;

use krishiv_common::error::{
    FailedReadFileCannotReadFileFooter, FailedReadFileFileNotExist, FailedReadFileNoHint,
    FailedReadFileParquetColumnDataTypeMismatch, InternalError, InvalidUtf8String,
    KrishivCompressedChunkTooLarge, KrishivError, KrishivFileChangedDuringRead,
    KrishivFileNotDecoded, KrishivObjectStoreAccessDenied, KrishivObjectStoreRequestFailed,
    KrishivRowTooLargeToRead, KrishivUnsupportedFeature, OperationCanceled, TaskWriteFailed,
};

/// Result alias for this crate.
pub type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// Result of a [`FileFormat`](crate::FileFormat) or decoder call.
pub type FormatResult<T> = Result<T, FormatError>;

/// An error a format reports without knowing the file's printable path: the
/// framework adds the redacted path ([`Self::into_error`]), so a format can
/// neither forget the path nor leak credentials in it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum FormatError {
    /// The footer or file metadata cannot be decoded (truncated, bad magic,
    /// lengths out of range, wrong decryption key).
    CorruptFooter(String),
    /// Data cannot be decoded (truncated column chunk, bad checksum).
    Corrupt(String),
    /// One chunk of a compressed file inflates past what the reader holds at
    /// once: a resource limit, not [`Self::Corrupt`] (the file may be valid),
    /// so `ignoreCorruptFiles` does not skip it.
    ChunkTooLarge {
        /// The codec's file suffix without the dot, e.g. `zst`.
        codec: String,
        /// The most bytes held.
        limit: usize,
    },
    /// One row, one stripe's string dictionaries or a file footer decodes past
    /// what the reader decodes at once: a resource limit, not [`Self::Corrupt`] (the file may be valid), so
    /// `ignoreCorruptFiles` does not skip it.
    RowTooLarge {
        /// The format's name, e.g. `ORC`.
        format: &'static str,
        /// The most bytes one batch decodes.
        limit: usize,
    },
    /// A column's stored type cannot be read as the requested type.
    TypeMismatch {
        /// The column, e.g. `[a, b]`.
        column: String,
        /// The requested Spark type, e.g. `bigint`.
        expected: String,
        /// The stored type, e.g. `BINARY`.
        actual: String,
    },
    /// A `STRING` value holds invalid UTF-8: Krishiv strings are always
    /// valid UTF-8, so the scan fails (the reason says where).
    InvalidUtf8(String),
    /// A file cannot be written (the encoder failed); the reason is logged.
    WriteFailed(String),
    /// A record or file Spark fails with `FAILED_READ_FILE.NO_HINT` caused
    /// by this classified error (a malformed CSV record in `FAILFAST` mode).
    Failed(KrishivError),
    /// Any other error, already classified (I/O through the
    /// [`IoContext`](crate::IoContext), memory, options, unsupported features).
    Other(KrishivError),
}

impl FormatError {
    /// The classified error for the file printed as `path` (already
    /// redacted, see [`FileRef::display_path`](crate::FileRef::display_path)).
    #[must_use]
    pub fn into_error(self, path: &str) -> KrishivError {
        match self {
            Self::CorruptFooter(reason) => {
                tracing::warn!(path, reason, "cannot read file footer");
                KrishivError::from(FailedReadFileCannotReadFileFooter {
                    path: path.to_owned(),
                })
                .with_cause(not_decoded(&reason))
            }
            Self::Corrupt(reason) => {
                tracing::warn!(path, reason, "cannot decode file");
                KrishivError::from(FailedReadFileNoHint {
                    path: scan_path(path).into_owned(),
                })
                .with_cause(not_decoded(&reason))
            }
            Self::ChunkTooLarge { codec, limit } => KrishivCompressedChunkTooLarge {
                codec,
                path: path.to_owned(),
                limit: limit.to_string(),
            }
            .into(),
            Self::RowTooLarge { format, limit } => KrishivRowTooLargeToRead {
                format: format.to_owned(),
                path: path.to_owned(),
                limit: limit.to_string(),
            }
            .into(),
            Self::InvalidUtf8(reason) => InvalidUtf8String {
                str: format!("a STRING value in {path} ({reason})"),
            }
            .into(),
            Self::WriteFailed(reason) => write_failed(path, &reason),
            Self::Failed(cause) => KrishivError::from(FailedReadFileNoHint {
                path: scan_path(path).into_owned(),
            })
            .with_cause(cause),
            Self::TypeMismatch {
                column,
                expected,
                actual,
            } => FailedReadFileParquetColumnDataTypeMismatch {
                path: scan_path(path).into_owned(),
                column,
                expected_type: expected,
                actual_type: actual,
            }
            .into(),
            Self::Other(e) => e,
        }
    }

    /// This error classified for the file printed as `path`, so that a caller
    /// labelling errors with another file of a read (schema inference over
    /// several files) leaves it as it is.
    #[must_use]
    pub(crate) fn at(self, path: &str) -> Self {
        match self {
            Self::Other(_) => self,
            e => Self::Other(e.into_error(path)),
        }
    }
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CorruptFooter(r) => write!(f, "cannot read footer: {r}"),
            Self::Corrupt(r) => write!(f, "corrupt data: {r}"),
            Self::ChunkTooLarge { codec, limit } => {
                write!(f, "a {codec} chunk inflates past {limit} bytes")
            }
            Self::RowTooLarge { format, limit } => {
                write!(
                    f,
                    "reading a {format} file needs more than {limit} bytes at once"
                )
            }
            Self::InvalidUtf8(r) => write!(f, "invalid UTF-8 in a string: {r}"),
            Self::WriteFailed(r) => write!(f, "cannot write: {r}"),
            Self::Failed(e) => write!(f, "cannot read: {e}"),
            Self::TypeMismatch {
                column,
                expected,
                actual,
            } => write!(f, "column {column}: expected {expected}, found {actual}"),
            Self::Other(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for FormatError {}

impl From<KrishivError> for FormatError {
    fn from(e: KrishivError) -> Self {
        Self::Other(e)
    }
}

/// The cause of a file that cannot be decoded: what the decoder found, as a
/// client may see it. A decoder's text can quote a store's, so it is redacted.
fn not_decoded(reason: &str) -> KrishivError {
    KrishivFileNotDecoded {
        reason: krishiv_common::redact::redact(reason)
            .trim_end_matches('.')
            .to_owned(),
    }
    .into()
}

/// `FAILED_READ_FILE.NO_HINT` with the reason logged.
pub(crate) fn read_failed(path: &str, reason: &str) -> KrishivError {
    let reason = krishiv_common::redact::redact(reason);
    tracing::warn!(path, reason = &*reason, "file read failed");
    FailedReadFileNoHint {
        path: path.to_owned(),
    }
    .into()
}

/// `KRISHIV_OBJECT_STORE_REQUEST_FAILED`: a storage failure, never treated
/// as corruption (`ignoreCorruptFiles` does not skip it). The reason is
/// logged: the class is operator-only, so a client sees its parameters
/// redacted, and the server log is where the operator finds why (SK3 E2). The reason is object_store's
/// own text, which can hold the request URL with a presigned query (an Azure SAS `sig=`), so it goes
/// through [`krishiv_common::redact::redact`] before it is logged or kept.
pub(crate) fn store_failed(path: &str, attempts: u32, reason: &str) -> KrishivError {
    let reason = krishiv_common::redact::redact(reason);
    tracing::warn!(
        path,
        attempts,
        reason = &*reason,
        "object store request failed"
    );
    KrishivObjectStoreRequestFailed {
        path: path.to_owned(),
        attempts: attempts.to_string(),
        reason: reason.into_owned(),
    }
    .into()
}

/// The error of a request the store did not complete. A refused request (HTTP 401 or 403) is
/// `KRISHIV_OBJECT_STORE_ACCESS_DENIED`, which has no parameters, so a client learns the kind of
/// failure and nothing else; its path and reason are logged. Any other failure is [`store_failed`].
pub(crate) fn request_error(
    path: &str,
    attempts: u32,
    error: &object_store::Error,
    reason: &str,
) -> KrishivError {
    if matches!(
        error,
        object_store::Error::PermissionDenied { .. } | object_store::Error::Unauthenticated { .. }
    ) {
        tracing::warn!(
            path,
            reason = &*krishiv_common::redact::redact(reason),
            "object store denied access"
        );
        return KrishivObjectStoreAccessDenied {}.into();
    }
    store_failed(path, attempts, reason)
}

/// `FAILED_READ_FILE.FILE_NOT_EXIST`.
pub(crate) fn not_found(path: &str) -> KrishivError {
    FailedReadFileFileNotExist {
        path: scan_path(path).into_owned(),
    }
    .into()
}

/// `FAILED_READ_FILE.FILE_NOT_EXIST`, as the read of `file` would fail if it is gone.
#[must_use]
pub fn file_not_exist(file: &crate::FileRef) -> KrishivError {
    not_found(&file.display_path())
}

/// `KRISHIV_FILE_CHANGED_DURING_READ`.
pub(crate) fn changed(path: &str, version: &str) -> KrishivError {
    KrishivFileChangedDuringRead {
        path: path.to_owned(),
        version: version.to_owned(),
    }
    .into()
}

/// `TASK_WRITE_FAILED` with the reason logged and carried as the cause (Spark's `Caused by:` line),
/// so an operator finds the OS error (`Permission denied`, `No space left on device`) in the server log
/// and the cause chain; a client sees the class, the SQLSTATE and the `error_id` (the cause's audience
/// is `Operator`, so its text is redacted for clients).
pub(crate) fn write_failed(path: &str, reason: &str) -> KrishivError {
    tracing::warn!(path, reason, "file write failed");
    KrishivError::from(TaskWriteFailed {
        path: path.to_owned(),
    })
    .with_cause(internal(reason))
}

/// [`write_failed`] for a write the store itself refused or failed. When it denied access (HTTP 401 or 403) the
/// cause is `KRISHIV_OBJECT_STORE_ACCESS_DENIED`, which has no parameters, so a client learns that the
/// write lacked a right; the path and the store's text are logged.
pub(crate) fn store_write_failed(path: &str, error: &object_store::Error) -> KrishivError {
    let reason = error.to_string();
    if !matches!(
        error,
        object_store::Error::PermissionDenied { .. } | object_store::Error::Unauthenticated { .. }
    ) {
        return write_failed(path, &reason);
    }
    tracing::warn!(
        path,
        reason = &*krishiv_common::redact::redact(&reason),
        "object store denied a write"
    );
    KrishivError::from(TaskWriteFailed {
        path: path.to_owned(),
    })
    .with_cause(KrishivObjectStoreAccessDenied {}.into())
}

/// `KRISHIV_UNSUPPORTED_FEATURE`.
pub(crate) fn unsupported(feature: impl Into<String>) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.into(),
    }
    .into()
}

/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` for column `f` of a `format` file.
pub(crate) fn unsupported_column(format: &str, f: &arrow_schema::Field) -> FormatError {
    let column_type = krishiv_types::DataType::from_arrow_field(f)
        .map_or_else(|_| f.data_type().to_string(), |t| t.sql());
    FormatError::Other(
        krishiv_common::error::UnsupportedDataTypeForDatasource {
            format: format.to_owned(),
            column_name: format!("`{}`", f.name()),
            column_type: format!("\"{column_type}\""),
        }
        .into(),
    )
}

/// Refuses a calendar interval at any depth of `schema`: no data source stores
/// one (`DataSourceUtils.verifySchema`).
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` naming the first such column.
pub(crate) fn refuse_calendar_intervals(
    format: &str,
    schema: &arrow_schema::Schema,
) -> FormatResult<()> {
    fn holds(t: &arrow_schema::DataType) -> bool {
        use arrow_schema::DataType as D;
        match t {
            D::Interval(arrow_schema::IntervalUnit::MonthDayNano) => true,
            t if krishiv_types::arrow::is_calendar_struct(t) => true,
            D::Struct(f) => f.iter().any(|c| holds(c.data_type())),
            D::List(e) | D::LargeList(e) | D::Map(e, _) => holds(e.data_type()),
            _ => false,
        }
    }
    match schema.fields().iter().find(|f| holds(f.data_type())) {
        Some(f) => Err(unsupported_column(format, f)),
        None => Ok(()),
    }
}

/// `refuse_calendar_intervals` by provider name, for a declared schema: a
/// table's columns or a reader's schema.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` naming the first such column.
pub fn check_declared_schema(provider: &str, schema: &arrow_schema::Schema) -> Result<()> {
    let format = match provider.to_ascii_lowercase().as_str() {
        "parquet" => "Parquet",
        "csv" => "CSV",
        "json" => "JSON",
        "orc" => "ORC",
        "text" => "Text",
        "avro" => "Avro",
        "xml" => "XML",
        _ => return Ok(()),
    };
    refuse_calendar_intervals(format, schema).map_err(|e| match e {
        FormatError::Other(e) => e,
        other => internal(other.to_string()),
    })
}

/// `INTERNAL_ERROR`, for a broken invariant (not a user error).
pub(crate) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// `OPERATION_CANCELED`.
pub(crate) fn cancelled() -> KrishivError {
    OperationCanceled {}.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_damaged_file_names_its_reason_as_the_cause() {
        for (e, class) in [
            (
                FormatError::CorruptFooter("bad magic.".to_owned()),
                "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
            ),
            (
                FormatError::Corrupt("bad magic.".to_owned()),
                "FAILED_READ_FILE.NO_HINT",
            ),
        ] {
            let e = e.into_error("file:/t/a.parquet");
            assert_eq!(e.error_class().name(), class);
            let cause = e.cause().expect("cause");
            assert_eq!(cause.error_class().name(), "KRISHIV_FILE_NOT_DECODED");
            assert!(
                cause.message().contains("decoded: bad magic. It may"),
                "{cause}"
            );
            assert!(cause.cause().is_none());
        }
    }

    #[test]
    fn the_cause_of_a_damaged_file_hides_a_signed_url() {
        let e = FormatError::Corrupt("GET https://h/c/x?sig=SECRETVALUE failed".to_owned())
            .into_error("file:/t/a.parquet");
        let cause = e.cause().expect("cause");
        assert!(!cause.message().contains("SECRETVALUE"), "{cause}");
    }
}
