// SPDX-License-Identifier: Apache-2.0
//! The schema of XML files: every record of every file read as
//! `schema_of_xml` reads a document, the types merged.

use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;

use super::charset;
use super::env::env;
use super::options::{Mode, XmlOptions};
use super::records::split_records;
use crate::error::{FormatError, FormatResult, internal};
use crate::io::{ByteRange, FileRef, IoContext};
use crate::options::FormatOptions;

/// The whole bytes of `file`, decompressed when its suffix names a codec;
/// `None` when `skip_corrupt` and they cannot be decompressed. A storage
/// failure is always raised.
async fn read_file(
    io: &IoContext,
    file: &FileRef,
    o: &FormatOptions,
    skip_corrupt: bool,
) -> FormatResult<Option<Vec<u8>>> {
    let m = crate::text::TextMetadata::of(file, o).map_err(FormatError::Other)?;
    let mut r = crate::text::reader::WholeReader::new(file.size, ByteRange::whole(file.size))
        .compressed(m.codec);
    loop {
        if let Some(need) = r.need() {
            let got = io.get_ranges(file, std::slice::from_ref(&need)).await?;
            let bytes = got
                .into_iter()
                .next()
                .ok_or_else(|| FormatError::Other(internal("no bytes for a range")))?;
            match r.push(&need, &bytes) {
                Ok(()) => continue,
                Err(e) if skip_corrupt => {
                    tracing::warn!(error = %e, path = %file.display_path(), "skipped a corrupt file in schema inference");
                    return Ok(None);
                }
                Err(e) => return Err(e.at(&file.display_path())),
            }
        }
        return Ok(Some(r.take().unwrap_or_default()));
    }
}

/// The schema of `files`: each file is read, its records merged into the
/// type and the file dropped before the next.
pub(crate) fn infer<'a>(
    io: &'a IoContext,
    files: &'a [FileRef],
    o: &'a FormatOptions,
) -> BoxFuture<'a, FormatResult<SchemaRef>> {
    Box::pin(async move {
        let opts = XmlOptions::new(o, false)?;
        let legacy = crate::text::legacy_parser(o);
        // Inference reads `inferSchema` itself; the parse mode is this
        // function's (the kernel's inference has none).
        let pairs: Vec<(String, String)> = opts
            .pairs
            .iter()
            .filter(|(k, _)| k != "mode" && k != "columnNameOfCorruptRecord")
            .cloned()
            .collect();
        let charset = crate::text::file_charset(o, "XML").map_err(FormatError::Other)?;
        // The session's zone and policies are validated as a read validates them.
        env(o)?;
        let mut acc = crate::xml::InferAcc::new(&pairs, legacy, &opts.corrupt_column)
            .map_err(FormatError::Other)?;
        acc.set_time_type(crate::text::infers_time(o));
        let skip_corrupt = o.bool("ignoreCorruptFiles").unwrap_or(false);
        for f in files {
            let Some(bytes) = read_file(io, f, o, skip_corrupt).await? else {
                continue;
            };
            let text = charset::decode(bytes, charset)?;
            for r in split_records(&text, &opts.row_tag, opts.ignore_namespace) {
                if r.broken {
                    match opts.mode {
                        Mode::Permissive => acc.add_malformed(),
                        Mode::DropMalformed => {}
                        Mode::FailFast => {
                            return Err(FormatError::Failed(
                                krishiv_kernels::error::KernelError::malformed_record(
                                    0,
                                    &text[r.range],
                                )
                                .error()
                                .clone(),
                            ));
                        }
                    }
                } else if !acc.add(&text[r.range.clone()]) {
                    match opts.mode {
                        Mode::Permissive | Mode::DropMalformed => {}
                        Mode::FailFast => {
                            return Err(FormatError::Failed(
                                krishiv_kernels::error::KernelError::malformed_record(
                                    0,
                                    &text[r.range],
                                )
                                .error()
                                .clone(),
                            ));
                        }
                    }
                }
            }
        }
        let ddl = acc.finish(opts.mode == Mode::Permissive);
        let fields = fields_of(&ddl, &opts.corrupt_column)?;
        Ok(Arc::new(Schema::new(fields)))
    })
}

/// The fields of the inferred struct `ddl`. A field of the data named as the
/// corrupt-record column must be a string, as Spark checks it.
fn fields_of(ddl: &str, corrupt_column: &str) -> FormatResult<Vec<Field>> {
    let parsed = krishiv_types::parse_data_type_in(ddl, krishiv_types::TypeGrammar::V4_3Nanos)
        .map_err(FormatError::Other)?;
    let krishiv_types::DataType::Struct(s) = parsed else {
        return Err(FormatError::Corrupt(
            "XML schema is not a struct".to_owned(),
        ));
    };
    if let Some(f) = s.fields().iter().find(|f| f.name() == corrupt_column)
        && *f.data_type() != krishiv_types::DataType::String
    {
        return Err(FormatError::Other(
            krishiv_common::error::InvalidCorruptRecordType {
                column_name: format!("`{}`", corrupt_column.replace('`', "``")),
                actual_type: format!("\"{}\"", f.data_type().sql()),
            }
            .into(),
        ));
    }
    Ok(s.fields()
        .iter()
        .map(|f| {
            let arrow =
                krishiv_types::arrow::client_arrow_type(&f.data_type().as_nullable().to_arrow());
            Field::new(f.name().to_owned(), arrow, true)
        })
        .collect())
}
