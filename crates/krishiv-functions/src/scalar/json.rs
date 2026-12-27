// SPDX-License-Identifier: Apache-2.0
//! JSON functions: `from_json` and `to_json` (nested documents),
//! `schema_of_json` (inference), `get_json_object` (JSONPath),
//! `json_array_length` and `json_object_keys` (structural queries).
//!
//! The analyzer types every call (the schema must be a string literal,
//! the options a string map); the binding only re-reads those values, so
//! a mismatch here is unreachable. The schema parses once per binding and
//! the options map compiles once per binding; every row then streams
//! through the kernels.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::DataType as ArrowDataType;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_kernels::json::{
    JsonOptions, get_json_object, infer_json, json_array_length, json_object_keys,
    json_table_exists, json_table_rows, json_table_value, read_json, write_json,
};
use krishiv_types::{ArrayType, DataType};

use super::args::{Inputs, is_string, to_utf8};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &[
    "from_json",
    "to_json",
    "schema_of_json",
    "get_json_object",
    "json_array_length",
    "json_object_keys",
    "__json_table_rows",
    "__json_table_value",
    "__json_table_exists",
];

/// `INTERNAL_ERROR`.
fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// `KRISHIV_UNSUPPORTED_FEATURE`.
fn unsupported(feature: String) -> KrishivError {
    krishiv_common::error::KrishivUnsupportedFeature { feature }.into()
}

/// Binds the JSON function `name`.
pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let binding = match listed {
        "json_array_length" => array_length(args),
        "json_object_keys" => object_keys(args),
        "get_json_object" => get_object(args),
        "schema_of_json" => schema_of(args, opts),
        "from_json" => from(args, opts),
        "to_json" => to(args, opts),
        "__json_table_rows" => table_rows(args),
        "__json_table_value" => table_value(args),
        "__json_table_exists" => table_exists(args),
        _ => return Some((listed, Err(bad_types(listed, args)))),
    };
    Some((listed, binding))
}

/// `json_array_length(json)`: an `INT` per row.
fn array_length(args: &[BindArg]) -> Result<Binding, KrishivError> {
    let [json] = args else {
        return Err(bad_types("json_array_length", args));
    };
    if !is_string(&json.data_type()) {
        return Err(bad_types("json_array_length", args));
    }
    Ok(Binding::new(ArrowDataType::Int32, |x: &Inputs<'_>| {
        json_array_length(&x.strings(0)?)
    }))
}

/// `json_object_keys(json)`: an array of the top-level keys per row.
fn object_keys(args: &[BindArg]) -> Result<Binding, KrishivError> {
    let [json] = args else {
        return Err(bad_types("json_object_keys", args));
    };
    if !is_string(&json.data_type()) {
        return Err(bad_types("json_object_keys", args));
    }
    let element = DataType::Array(ArrayType::new(DataType::String, false).into()).to_arrow();
    Ok(Binding::new(element, |x: &Inputs<'_>| {
        json_object_keys(&x.strings(0)?)
    }))
}

/// `__json_table_rows(json, row path, error on error)`: the row texts of each document, from `JSON_TABLE`'s lowering
/// (the path and the flag are literals).
fn table_rows(args: &[BindArg]) -> Result<Binding, KrishivError> {
    let [json, BindArg::Literal(path), BindArg::Literal(flag)] = args else {
        return Err(bad_types("__json_table_rows", args));
    };
    if !is_string(&json.data_type())
        || !is_string(path.data_type())
        || *flag.data_type() != ArrowDataType::Boolean
    {
        return Err(bad_types("__json_table_rows", args));
    }
    let path = to_utf8(path.as_ref())?;
    let path = if path.is_valid(0) {
        path.value(0).to_owned()
    } else {
        String::new()
    };
    let error_on_error = flag.as_boolean().is_valid(0) && flag.as_boolean().value(0);
    let element = DataType::Array(ArrayType::new(DataType::String, false).into()).to_arrow();
    Ok(Binding::new(element, move |x: &Inputs<'_>| {
        json_table_rows(&x.strings(0)?, &path, error_on_error)
    }))
}

/// `__json_table_value(row, path)`: a column's value in a row text.
fn table_value(args: &[BindArg]) -> Result<Binding, KrishivError> {
    // The third argument is the call's text for a cast error of the analyzer: not read.
    let ([row, path] | [row, path, _]) = args else {
        return Err(bad_types("__json_table_value", args));
    };
    if !is_string(&row.data_type()) || !is_string(&path.data_type()) {
        return Err(bad_types("__json_table_value", args));
    }
    Ok(Binding::new(ArrowDataType::Utf8, |x: &Inputs<'_>| {
        json_table_value(&x.strings(0)?, &x.strings(1)?)
    }))
}

/// `__json_table_exists(row, path)`: whether a column's path exists in a row text.
fn table_exists(args: &[BindArg]) -> Result<Binding, KrishivError> {
    // The third argument is the call's text for a cast error of the analyzer: not read.
    let ([row, path] | [row, path, _]) = args else {
        return Err(bad_types("__json_table_exists", args));
    };
    if !is_string(&row.data_type()) || !is_string(&path.data_type()) {
        return Err(bad_types("__json_table_exists", args));
    }
    Ok(Binding::new(ArrowDataType::Boolean, |x: &Inputs<'_>| {
        json_table_exists(&x.strings(0)?, &x.strings(1)?)
    }))
}

/// `get_json_object(json, path)`: the JSONPath lookup per row.
fn get_object(args: &[BindArg]) -> Result<Binding, KrishivError> {
    let [json, path] = args else {
        return Err(bad_types("get_json_object", args));
    };
    if !is_string(&json.data_type()) || !is_string(&path.data_type()) {
        return Err(bad_types("get_json_object", args));
    }
    Ok(Binding::new(ArrowDataType::Utf8, |x: &Inputs<'_>| {
        get_json_object(&x.strings(0)?, &x.strings(1)?)
    }))
}

/// `schema_of_json(json[, options])`: the inferred type's `sql` form per
/// row (`NULL` for SQL `NULL` input and for types deeper than 1000
/// (Jackson's default `MAX_JSON_DEPTH`), which no DDL string could name
/// back; malformed JSON fails with `KRISHIV_MALFORMED_JSON`, as Spark
/// raises a parse error instead of returning `NULL`).
fn schema_of(args: &[BindArg], _opts: &BindOptions) -> Result<Binding, KrishivError> {
    let (json, options) = match args {
        [json] => (json, None),
        [json, options] => (json, Some(options)),
        _ => return Err(bad_types("schema_of_json", args)),
    };
    if !is_string(&json.data_type()) {
        return Err(bad_types("schema_of_json", args));
    }
    // Inference reads no date pattern unless asked (`inferTimestamp`), and
    // then the corrected one, as Spark's inference does.
    let options = read_options(options, false, false)?;
    let drop = options.drop_field_if_all_null;
    Ok(Binding::new(ArrowDataType::Utf8, move |x: &Inputs<'_>| {
        let inferred = infer_json(&x.strings(0)?, &options)?;
        let mut out = Vec::with_capacity(inferred.len());
        for ty in inferred {
            match ty {
                None => out.push(None),
                Some(arrow) => match render_schema(&arrow, drop) {
                    Some(rendered) => match DataType::from_arrow(&rendered) {
                        Ok(parsed) => out.push(Some(parsed.sql())),
                        Err(_) => out.push(None),
                    },
                    None => out.push(None),
                },
            }
        }
        Ok(Arc::new(StringArray::from(out)) as ArrayRef)
    }))
}

/// The DDL `schema_of_json(json[, options])` evaluates to for one
/// constant JSON text, for the analyzer to fold (`None`: the type is
/// deeper than Jackson's limit, so no DDL names it).
///
/// The options are read as under `spark.sql.legacy.timeParserPolicy=LEGACY`
/// when `legacy`; `session` holds the other session settings string
/// inference reads (`inferTimestamp`: the `TIME` gate, the default
/// timestamp type, the zone).
///
/// # Errors
/// `KRISHIV_MALFORMED_JSON` for malformed text and the option errors of
/// the JSON data source.
pub fn schema_of_json_ddl(
    json: &str,
    pairs: &[(String, String)],
    legacy: bool,
    session: &krishiv_kernels::json::InferSession<'_>,
    names: krishiv_common::names::NameRule,
) -> Result<Option<String>, KrishivError> {
    let options = JsonOptions::from_map_with(&pairs.iter().cloned().collect(), legacy)?;
    let drop = options.drop_field_if_all_null;
    let text = StringArray::from(vec![Some(json)]);
    let inferred = krishiv_kernels::json::infer_json_with(&text, &options, session)?;
    Ok(inferred
        .into_iter()
        .next()
        .flatten()
        .and_then(|ty| render_schema(&ty, drop))
        .and_then(|rendered| DataType::from_arrow(&rendered).ok())
        .map(|parsed| parsed.sql_with(names)))
}

/// The schema `schema_of_json` renders: a `VOID` reads as `STRING`,
/// recursively, as Spark renders an all-null field or element; with
/// `dropFieldIfAllNull` void struct fields are dropped instead (structs
/// left without fields stay empty). A void array element or map entry is
/// not a field and still canonicalizes. `None` is a void top-level type
/// with dropping on.
fn render_schema(ty: &ArrowDataType, drop: bool) -> Option<ArrowDataType> {
    match ty {
        ArrowDataType::Null => {
            if drop {
                None
            } else {
                Some(ArrowDataType::Utf8View)
            }
        }
        ArrowDataType::Struct(fields) => Some(ArrowDataType::Struct(
            fields
                .iter()
                .filter_map(|f| render_field(f, drop))
                .collect::<Vec<_>>()
                .into(),
        )),
        ArrowDataType::List(field) => {
            Some(ArrowDataType::List(Arc::new(render_element(field, drop))))
        }
        ArrowDataType::LargeList(field) => Some(ArrowDataType::LargeList(Arc::new(
            render_element(field, drop),
        ))),
        ArrowDataType::Map(field, sorted) => Some(ArrowDataType::Map(
            Arc::new(render_element(field, drop)),
            *sorted,
        )),
        _ => Some(ty.clone()),
    }
}

/// One struct, list-element or map-entries field rendered for
/// `schema_of_json` (`None` is a void field with dropping on).
fn render_field(f: &arrow_schema::Field, drop: bool) -> Option<arrow_schema::Field> {
    render_schema(f.data_type(), drop)
        .map(|t| arrow_schema::Field::new(f.name(), t, f.is_nullable()))
}

/// An array element or map-entries field: a void there is not a struct
/// field, so it canonicalizes to `STRING` instead of dropping.
fn render_element(f: &arrow_schema::Field, drop: bool) -> arrow_schema::Field {
    render_field(f, drop).unwrap_or_else(|| {
        arrow_schema::Field::new(f.name(), ArrowDataType::Utf8View, f.is_nullable())
    })
}

/// `from_json(json, schema[, options])`: the schema's Arrow type per row.
/// `PERMISSIVE` (the default) maps malformed input to `NULL` (a struct
/// field to `NULL`; a struct target keeps a row of the values that read and
/// the record's text in its corrupt-record column); `FAILFAST` fails with
/// `MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION`; `DROPMALFORMED` is
/// rejected with `PARSE_MODE_UNSUPPORTED` (Spark only supports
/// `PERMISSIVE` and `FAILFAST` here).
fn from(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    let (json, schema, options) = match args {
        [json, schema] => (json, schema, None),
        [json, schema, options] => (json, schema, Some(options)),
        _ => return Err(bad_types("from_json", args)),
    };
    if !is_string(&json.data_type()) {
        return Err(bad_types("from_json", args));
    }
    let declared = read_schema(schema)?.as_nullable();
    let target = krishiv_types::arrow::client_arrow_type(&declared.to_arrow());
    let options = read_options(options, opts.legacy_time_parser, opts.exception_time_parser)?;
    if matches!(
        options.mode,
        krishiv_kernels::json::ParseMode::DropMalformed
    ) {
        // Spark's `from_json` only supports PERMISSIVE and FAILFAST.
        return Err(krishiv_common::error::ParseModeUnsupported {
            func_name: "from_json".to_owned(),
            mode: "DROPMALFORMED".to_owned(),
        }
        .into());
    }
    if let DataType::Struct(fields) = &declared {
        let name = options.corrupt_column_name();
        if let Some(field) = fields.fields().iter().rfind(|f| f.name() == name) {
            check_corrupt_column(name, field.data_type())?;
        }
    }
    let zone = Arc::clone(&opts.time_zone);
    let start = opts.query_start_micros;
    // The reader never cuts a value to the declared `TIME(p)` (lane runs of Spark 4.2.0 and
    // 4.3.0: `from_json('{"a":"12:00:00.123456789"}', 'a time(3)')` is `12:00:00.123456` and
    // `12:00:00.123456789`): Spark 4.2 reads microseconds, Spark 4.3 nanoseconds.
    let mut options = options;
    options.time_micros_only = opts.kernel.spark_version() < krishiv_kernels::SparkVersion::V4_3;
    Ok(Binding::new(target.clone(), move |x: &Inputs<'_>| {
        read_json(&x.strings(0)?, &target, &options, zone.as_ref(), start)
    }))
}

/// Fails unless the corrupt-record column `name` is a string
/// (`INVALID_CORRUPT_RECORD_TYPE`).
pub(super) fn check_corrupt_column(name: &str, data_type: &DataType) -> Result<(), KrishivError> {
    if matches!(data_type, DataType::String | DataType::CollatedString(_)) {
        return Ok(());
    }
    Err(krishiv_common::error::InvalidCorruptRecordType {
        column_name: format!("`{}`", name.replace('`', "``")),
        actual_type: format!("\"{}\"", data_type.sql()),
    }
    .into())
}

/// `to_json(value[, options])`: compact JSON text per row.
fn to(args: &[BindArg], opts: &BindOptions) -> Result<Binding, KrishivError> {
    let (value, options) = match args {
        [value] => (value, None),
        [value, options] => (value, Some(options)),
        _ => return Err(bad_types("to_json", args)),
    };
    if value.data_type() == ArrowDataType::Null {
        // `to_json(NULL)` is NULL; the analyzer has checked the options.
        return Ok(Binding::new(ArrowDataType::Utf8View, |x: &Inputs<'_>| {
            Ok(arrow_array::new_null_array(
                &ArrowDataType::Utf8View,
                x.rows(),
            ))
        }));
    }
    if krishiv_types::arrow::is_variant_struct(&value.data_type()) {
        // A variant prints itself; the options do not apply.
        let zone = Arc::clone(&opts.time_zone);
        return Ok(Binding::new(
            ArrowDataType::Utf8View,
            move |x: &Inputs<'_>| {
                krishiv_kernels::variant::to_json(x.column(0)?.as_ref(), zone.as_ref())
            },
        ));
    }
    if !matches!(
        value.data_type(),
        ArrowDataType::Struct(_)
            | ArrowDataType::List(_)
            | ArrowDataType::LargeList(_)
            | ArrowDataType::Map(..)
    ) {
        return Err(bad_types("to_json", args));
    }
    let mut options = read_options_with(options, opts.legacy_time_parser, false, true)?;
    if options.timestamp_output.is_none() {
        // Unset outside LEGACY: the session's default (`commonTimestampFormat`).
        options.timestamp_output = Some(krishiv_kernels::datetime_pattern::DateTimePattern::new(
            opts.timestamp_write_default(),
            krishiv_kernels::datetime_pattern::Purpose::Format,
        )?);
    }
    options.validate_for_write()?;
    let zone = Arc::clone(&opts.time_zone);
    Ok(Binding::new(ArrowDataType::Utf8, move |x: &Inputs<'_>| {
        write_json(&x.column(0)?, &options, zone.as_ref())
    }))
}

/// The schema argument's value, parsed as Spark parses a `from_json`
/// schema (a data type, or a bare struct field list).
fn read_schema(arg: &BindArg) -> Result<DataType, KrishivError> {
    let BindArg::Literal(a) = arg else {
        return Err(unsupported(
            "a JSON schema that is not a literal".to_owned(),
        ));
    };
    let schema = to_utf8(a.as_ref())?;
    if !schema.is_valid(0) {
        return Err(internal("a null JSON schema".to_owned()));
    }
    // The analyzer checked the schema under the session's grammar; a nanosecond type here was enabled.
    let grammar = krishiv_types::TypeGrammar::V4_3Nanos;
    crate::registry::parse_json_schema_in(schema.value(0), grammar)
        .or_else(|e| crate::registry::json_schema(schema.value(0), grammar).ok_or(e))
        .map_err(|e| internal(format!("a JSON schema the analyzer accepted: {e}")))
}

/// The options argument's compiled form (absent is the defaults), checked under
/// `timeParserPolicy=EXCEPTION` when `exception` ([`JsonOptions::with_exception_check`]).
fn read_options(
    arg: Option<&BindArg>,
    legacy: bool,
    exception: bool,
) -> Result<JsonOptions, KrishivError> {
    read_options_with(arg, legacy, exception, false)
}

/// [`read_options`], compiled for `to_json` when `writing` (formatting patterns only).
fn read_options_with(
    arg: Option<&BindArg>,
    legacy: bool,
    exception: bool,
    writing: bool,
) -> Result<JsonOptions, KrishivError> {
    let build = |map: &BTreeMap<String, String>| {
        if writing {
            JsonOptions::from_map_for_write(map, legacy)
        } else if exception {
            JsonOptions::from_map_with(map, legacy).map(|o| o.with_exception_check(map))
        } else {
            JsonOptions::from_map_with(map, legacy)
        }
    };
    let none = || build(&BTreeMap::new());
    let Some(arg) = arg else {
        return none();
    };
    let BindArg::Literal(a) = arg else {
        return Err(unsupported(
            "JSON options that are not a literal".to_owned(),
        ));
    };
    if !matches!(a.data_type(), ArrowDataType::Map(..)) {
        return Err(internal("JSON options that are not a map".to_owned()));
    }
    let map = a.as_map();
    let entries = map.entries();
    let keys = to_utf8(entries.column(0).as_ref())?;
    let values = to_utf8(entries.column(1).as_ref())?;
    // One map row: the entry range of row 0 (`value_offsets`), not one
    // entry per row (a literal is one row with every entry in it).
    let offsets = map.value_offsets();
    let (start, end) = match (offsets.first(), offsets.get(1)) {
        (Some(start), Some(end)) => (*start, *end),
        _ => {
            return Err(internal(
                "a JSON options map without a first row".to_owned(),
            ));
        }
    };
    if map.is_null(0) {
        return none();
    }
    let mut options = BTreeMap::new();
    for row in start..end {
        let row = usize::try_from(row)
            .map_err(|_| internal("a JSON options map past the entry limit".to_owned()))?;
        if keys.is_null(row) || values.is_null(row) {
            return Err(internal("a null JSON option".to_owned()));
        }
        options.insert(keys.value(row).to_owned(), values.value(row).to_owned());
    }
    build(&options)
}
