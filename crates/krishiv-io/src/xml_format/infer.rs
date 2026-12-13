// SPDX-License-Identifier: Apache-2.0
//! The schema of XML files: every record of every file read as
//! `schema_of_xml` reads a document, the types merged.

use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;

use super::options::XmlOptions;
use super::records::split_records;
use crate::error::{FormatError, FormatResult};
use crate::io::{FileRef, IoContext};
use crate::options::FormatOptions;

/// The schema of `files`.
pub(crate) fn infer<'a>(
    io: &'a IoContext,
    files: &'a [FileRef],
    o: &'a FormatOptions,
) -> BoxFuture<'a, FormatResult<SchemaRef>> {
    Box::pin(async move {
        let opts = XmlOptions::new(o)?;
        let legacy = crate::text::legacy_parser(o);
        let pairs: Vec<(String, String)> = opts
            .pairs
            .iter()
            .filter(|(k, _)| k != "mode" && k != "columnNameOfCorruptRecord")
            .cloned()
            .collect();
        let mut texts: Vec<String> = Vec::new();
        for f in files {
            let mut got = io
                .get_ranges(
                    f,
                    &[std::ops::Range {
                        start: 0,
                        end: f.size,
                    }],
                )
                .await?;
            let bytes = got.pop().unwrap_or_default();
            let text = String::from_utf8(bytes.to_vec())
                .unwrap_or_else(|e| crate::text::Charset::Utf8.decode(e.as_bytes()).into_owned());
            let (ranges, _) = split_records(&text, &opts.row_tag);
            texts.extend(ranges.into_iter().map(|r| text[r].to_owned()));
        }
        // `inferSchema=false` is read by the inference itself (every leaf a string).
        let ddl = crate::xml::infer_rows_ddl(
            texts.iter().map(String::as_str),
            &pairs,
            legacy,
            &opts.corrupt_column,
        )
        .map_err(FormatError::Other)?;
        let fields = fields_of(&ddl)?;
        Ok(Arc::new(Schema::new(fields)))
    })
}

fn fields_of(ddl: &str) -> FormatResult<Vec<Field>> {
    let parsed = krishiv_types::parse_data_type_in(ddl, krishiv_types::TypeGrammar::V4_3Nanos)
        .map_err(FormatError::Other)?;
    let krishiv_types::DataType::Struct(s) = parsed else {
        return Err(FormatError::Corrupt(
            "XML schema is not a struct".to_owned(),
        ));
    };
    Ok(s.fields()
        .iter()
        .map(|f| {
            let arrow =
                krishiv_types::arrow::client_arrow_type(&f.data_type().as_nullable().to_arrow());
            Field::new(f.name().to_owned(), arrow, true)
        })
        .collect())
}
