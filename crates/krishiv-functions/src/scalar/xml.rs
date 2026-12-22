// SPDX-License-Identifier: Apache-2.0
//! `from_xml` and `to_xml`: the binding of the XML functions. The reader, converter, writer and schema
//! inference live in `krishiv_io::xml` (the XML data source reads files through the same code).

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Fields};
use krishiv_common::error::KrishivError;
use krishiv_io::xml::{XmlEnv, XmlReader, XmlWriter};

pub use krishiv_io::xml::schema_of_xml_ddl;

use super::args::{Inputs, is_string};
use super::csv::{literal_string, map_pairs, struct_fields, struct_type};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["from_xml", "to_xml"];

/// The session settings the XML code reads.
fn env(opts: &BindOptions) -> XmlEnv {
    XmlEnv {
        time_zone: Arc::clone(&opts.time_zone),
        time_zone_name: Arc::clone(&opts.time_zone_name),
        binary_style: opts.binary_style,
        spark_version: opts.kernel.spark_version(),
        legacy_time_parser: opts.legacy_time_parser,
        exception_time_parser: opts.exception_time_parser,
        query_start_micros: opts.query_start_micros,
        timestamp_write_default: opts.timestamp_write_default(),
    }
}

/// Binds `from_xml(xmlStr, schema[, options])`.
fn bind_from_xml(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    if !(2..=3).contains(&args.len()) || !is_string(&args[0].data_type()) {
        return Err(bad_types("from_xml", args));
    }
    let ddl = literal_string(&args[1])?;
    let fields = struct_fields(&ddl)?;
    let mut pairs = Vec::new();
    if args.len() == 3 {
        if !matches!(args[2].data_type(), DataType::Map(_, _)) {
            return Err(bad_types("from_xml", args));
        }
        pairs = map_pairs(&args[2])?;
    }
    let reader = XmlReader::new("from_xml", fields.clone(), &pairs, &env(opts))?
        .with_read_fields(tagged_fields(&ddl, &fields)?);
    // The corrupt-record column: the last top-level field of that name.
    let corrupt = reader.corrupt_column();
    if fields.iter().any(|f| f.name() == corrupt) {
        let declared = struct_type(&ddl)?;
        if let Some(field) = declared.fields().iter().rfind(|f| f.name() == corrupt) {
            super::json::check_corrupt_column(corrupt, field.data_type())?;
        }
    }
    // Fail at bind for a field type the reader cannot hold.
    reader.check_types()?;
    Ok(Binding::new(
        DataType::Struct(fields),
        move |x: &Inputs<'_>| reader.read(&x.strings(0)?),
    ))
}

/// The schema's top-level `fields` as `from_xml` reads them: each with its Spark type tag (a
/// nanosecond timestamp's precision), which [`struct_fields`] leaves to the nested fields only.
fn tagged_fields(ddl: &str, fields: &Fields) -> Result<Fields, KrishivError> {
    let declared = struct_type(ddl)?;
    Ok(fields
        .iter()
        .zip(declared.fields())
        .map(|(f, d)| {
            let tag = d
                .data_type()
                .as_nullable()
                .to_arrow_field(f.name().clone(), true);
            f.as_ref().clone().with_metadata(tag.metadata().clone())
        })
        .collect())
}

/// Binds `to_xml(struct[, options])`.
fn bind_to_xml(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    if args.is_empty() || args.len() > 2 || !matches!(args[0].data_type(), DataType::Struct(_)) {
        return Err(bad_types("to_xml", args));
    }
    let mut pairs = Vec::new();
    if args.len() == 2 {
        if !matches!(args[1].data_type(), DataType::Map(_, _)) {
            return Err(bad_types("to_xml", args));
        }
        pairs = map_pairs(&args[1])?;
    }
    let writer = XmlWriter::new("to_xml", &pairs, &env(opts))?;
    Ok(Binding::new(DataType::Utf8, move |x: &Inputs<'_>| {
        let col: ArrayRef = x.plain_column(0)?;
        writer.write(col.as_struct())
    }))
}

/// Binds the XML function `name`.
pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let result = match listed {
        "from_xml" => bind_from_xml(args, opts),
        _ => bind_to_xml(args, opts),
    };
    Some((listed, result))
}
