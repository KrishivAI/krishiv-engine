// SPDX-License-Identifier: Apache-2.0
//! `decode=typed`: each message's payload decoded into a `message` struct
//! column, in place of the `payload` bytes.
//!
//! Every channel a read selects (by `topics`) must carry one schema: the
//! same message encoding, schema encoding, name and bytes. Protobuf channels
//! (`protobuf` messages, a `protobuf` schema holding a `FileDescriptorSet`)
//! decode with the engine's `from_protobuf` decoder; JSON channels (`json`
//! messages, a `jsonschema` schema or none) with the reader behind
//! `from_json`, into the struct `messageSchema` names or one mapped from the
//! JSON Schema. A malformed payload fails the read (`FAILFAST`), the
//! decoder's own error as the cause.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{
    Array, ArrayRef, BinaryArray, Decimal64Array, FixedSizeListArray, LargeListArray, ListArray,
    MapArray, StringArray, StructArray,
};
use arrow_schema::{ArrowError, DataType as ArrowType};
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};
use krishiv_kernels::json::{JsonOptions, ParseMode, read_json};
use krishiv_types::{ArrayType, DataType, MapType, StructField, StructType};
use serde_json::Value;

use super::meta::{Catalog, SchemaInfo};
use super::options::McapOptions;
use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::protobuf::{self, DescriptorSet};
use crate::text::invalid_option;

/// How deep a JSON Schema is mapped; deeper values read as JSON text.
const MAX_DEPTH: usize = 32;

/// How the payloads of a typed read decode.
pub(crate) enum Typed {
    /// Protobuf messages of one descriptor.
    Protobuf {
        decoder: protobuf::Decoder,
        /// The length of the encoded descriptor set it was parsed from.
        descriptor_bytes: usize,
    },
    /// JSON documents read into `target` (the Arrow form of a Spark struct).
    Json {
        /// The struct a document reads into.
        target: ArrowType,
        /// Whether a selected channel set `target` (false: the file has no
        /// selected channel, and `target` is `messageSchema` or empty).
        from_channel: bool,
        /// The bytes of the widest element of a list, and of the widest
        /// entry of a map, in `target` ([`width`]).
        widest: (usize, usize),
    },
}

impl fmt::Debug for Typed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protobuf { decoder, .. } => {
                write!(f, "Typed::Protobuf({:?})", decoder.arrow_type())
            }
            Self::Json { target, .. } => write!(f, "Typed::Json({target:?})"),
        }
    }
}

/// Now, in microseconds since the epoch (0 if the clock is before it): the
/// start of a read, taken as each file is opened, never cached with its
/// metadata.
pub(crate) fn read_start() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0)
}

fn bad(reason: impl Into<String>) -> FormatError {
    FormatError::Other(invalid_option("mcap", "decode", "typed", &reason.into()))
}

impl Typed {
    /// The decoding of the channels `opts` selects from `catalog` (complete).
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when the selected channels carry
    /// different schemas, or a JSON channel has no schema to read into;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for another message encoding; the
    /// descriptor errors of `from_protobuf`.
    pub(crate) fn of(catalog: &Catalog, opts: &McapOptions) -> FormatResult<Self> {
        // Each distinct (message encoding, schema) the selected channels use,
        // with the topics that use it.
        let mut kinds: BTreeMap<(String, Option<&SchemaInfo>), BTreeSet<String>> = BTreeMap::new();
        for ch in catalog.channels.values() {
            if opts
                .topics
                .as_ref()
                .is_some_and(|t| !t.iter().any(|x| **x == *ch.topic))
            {
                continue;
            }
            let schema = catalog.schema_of(ch);
            kinds
                .entry((ch.message_encoding.to_string(), schema))
                .or_default()
                .insert(ch.topic.to_string());
        }
        let mut each = kinds.into_iter();
        let Some(((encoding, schema), topics)) = each.next() else {
            // No channel: an empty read, its message the struct the user
            // named or an empty one.
            return Ok(Self::json(json_target(None, opts)?.to_arrow(), false));
        };
        if let Some((_, other)) = each.next() {
            let list = |t: BTreeSet<String>| t.into_iter().collect::<Vec<_>>().join(", ");
            return Err(bad(format!(
                "the selected channels have different schemas (topics {} and topics {}); \
                 choose channels with one schema with the topics option",
                list(topics),
                list(other)
            )));
        }
        match encoding.as_str() {
            "protobuf" => {
                if opts.message_schema.is_some() {
                    return Err(FormatError::Other(invalid_option(
                        "mcap",
                        "messageSchema",
                        opts.message_schema.as_deref().unwrap_or_default(),
                        "messageSchema applies to JSON channels; protobuf channels carry their schema",
                    )));
                }
                let Some(s) = schema.filter(|s| &*s.encoding == "protobuf") else {
                    return Err(bad(
                        "protobuf channels without a protobuf schema cannot be decoded",
                    ));
                };
                let set = DescriptorSet::parse(&s.data).map_err(FormatError::Other)?;
                let decoder = protobuf::Decoder::for_full_name(&set, &s.name, std::iter::empty())
                    .map_err(FormatError::Other)?;
                Ok(Self::Protobuf {
                    decoder,
                    descriptor_bytes: s.data.len(),
                })
            }
            "json" => {
                let mapped = match schema {
                    _ if opts.message_schema.is_some() => None,
                    None => {
                        return Err(bad(
                            "JSON channels without a schema need the struct to read into, given with messageSchema",
                        ));
                    }
                    Some(s) if &*s.encoding == "jsonschema" => Some(s),
                    Some(s) => {
                        return Err(FormatError::Other(unsupported(format!(
                            "typed MCAP JSON channels with a '{}' schema (jsonschema is read, or give messageSchema)",
                            s.encoding
                        ))));
                    }
                };
                Ok(Self::json(json_target(mapped, opts)?.to_arrow(), true))
            }
            other => Err(FormatError::Other(unsupported(format!(
                "decode=typed on MCAP '{other}' messages (protobuf and json are decoded; read the others with decode=envelope)"
            )))),
        }
    }

    fn json(target: ArrowType, from_channel: bool) -> Self {
        let widest = widest(&target);
        Self::Json {
            target,
            from_channel,
            widest,
        }
    }

    /// The Arrow type of the `message` column.
    pub(crate) fn arrow_type(&self) -> ArrowType {
        match self {
            Self::Protobuf { decoder, .. } => decoder.arrow_type().clone(),
            Self::Json { target, .. } => target.clone(),
        }
    }

    /// An upper bound, roughly, on the memory decoding the message
    /// `payload` takes, for its row of the `message` column: the row's
    /// fields (each value and validity), and each element of a list or map
    /// the payload holds, at any depth, and the payload's length, which
    /// bounds the text of its strings and binary values.
    ///
    /// A protobuf message is walked with its descriptor
    /// ([`protobuf::Decoder::decode_bytes`], which also counts the
    /// decoder's own cells). A JSON document is not parsed: each list
    /// element is the first of its array or follows a comma, and each map
    /// entry the first of its object or follows a comma, so the `[`, `{`
    /// and `,` bytes bound them (more, as those in strings and between
    /// struct fields count too), each at the widest element of its kind.
    pub(crate) fn message_bytes(&self, payload: &[u8]) -> usize {
        match self {
            Self::Protobuf { decoder, .. } => decoder.decode_bytes(payload),
            Self::Json {
                target,
                widest: (list, map),
                ..
            } => {
                // The text of its strings is at most the payload.
                let row = width(target).saturating_add(payload.len());
                if *list == 0 && *map == 0 {
                    return row;
                }
                let (mut arrays, mut objects, mut commas) = (0usize, 0usize, 0usize);
                for b in payload {
                    match b {
                        b'[' => arrays += 1,
                        b'{' => objects += 1,
                        b',' => commas += 1,
                        _ => {}
                    }
                }
                row.saturating_add(arrays.saturating_mul(*list))
                    .saturating_add(objects.saturating_mul(*map))
                    .saturating_add(commas.saturating_mul((*list).max(*map)))
            }
        }
    }

    /// An upper bound, roughly, on the memory decoding the message
    /// `payload` holds while it reads it, beyond its row
    /// ([`Self::message_bytes`]), and gives back once the message is read.
    ///
    /// A JSON object is read by first noting each of its keys, with where
    /// its value starts and ends, and then reading the fields the struct
    /// selects: the keys of a message's objects, nested ones too, are held
    /// at once, each a `:` of the text (more, as those in strings count too),
    /// the notes' list growing to at most twice their size, with the keys'
    /// text, at most the payload. A protobuf message holds nothing past
    /// its row.
    pub(crate) fn scratch_bytes(&self, payload: &[u8]) -> usize {
        match self {
            Self::Protobuf { .. } => 0,
            Self::Json { .. } => {
                let keys = payload.iter().filter(|b| **b == b':').count();
                keys.saturating_mul(KEY_NOTE_BYTES.saturating_mul(2))
                    .saturating_add(payload.len())
            }
        }
    }

    /// Memory the decoder holds, roughly: for each node of the type its
    /// Spark and Arrow forms and its conversion plan, and for protobuf the
    /// parsed descriptor set, a few times the size of its encoding.
    pub(crate) fn heap_size(&self) -> usize {
        let types = nodes(&self.arrow_type()).saturating_mul(TYPE_NODE_BYTES);
        match self {
            Self::Protobuf {
                descriptor_bytes, ..
            } => types.saturating_add(descriptor_bytes.saturating_mul(4)),
            Self::Json { .. } => types,
        }
    }

    /// Whether the type comes from a channel the read selects, rather than
    /// from a file without one.
    pub(crate) fn has_channel(&self) -> bool {
        match self {
            Self::Protobuf { .. } => true,
            Self::Json { from_channel, .. } => *from_channel,
        }
    }

    /// Decodes a batch of payloads (NULL stays NULL) in the time zone `zone`,
    /// for a read that started at `start` (microseconds since the epoch):
    /// a JSON time without a date takes that day, Spark's current date.
    ///
    /// # Errors
    /// A malformed payload: the decoder's error as the cause of
    /// `FAILED_READ_FILE.NO_HINT`.
    pub(crate) fn decode(
        &self,
        payloads: &BinaryArray,
        zone: &str,
        start: i64,
    ) -> FormatResult<ArrayRef> {
        match self {
            Self::Protobuf { decoder, .. } => {
                let rows: Vec<Option<&[u8]>> = payloads.iter().collect();
                decoder.decode(&rows).map_err(FormatError::Failed)
            }
            Self::Json { target, .. } => {
                let text = utf8(payloads)?;
                for (i, doc) in text.iter().enumerate() {
                    // The kernel reads empty text as NULL; a payload that is
                    // there but holds no document is malformed.
                    if doc.is_some_and(|d| d.trim_ascii().is_empty()) {
                        return Err(FormatError::Corrupt(format!(
                            "an empty JSON message payload (row {i} of a batch)"
                        )));
                    }
                    if doc.is_some_and(|d| !one_document(d)) {
                        return Err(FormatError::Corrupt(format!(
                            "a JSON message payload with text after its document (row {i} of a batch)"
                        )));
                    }
                }
                let zone: ZoneRef = resolve_zone(zone).map_err(FormatError::Other)?;
                let opts = JsonOptions {
                    mode: ParseMode::FailFast,
                    // The kernel keeps a column of this name for the text of
                    // a malformed record; a malformed message fails the read
                    // instead, so name one the message does not have, and a
                    // field called `_corrupt_record` reads its value.
                    corrupt_column: Some(unused_field_name(target)),
                    ..JsonOptions::new()
                };
                // The reader builds each decimal on `Decimal128`; a
                // `Decimal64` of the target is narrowed back from it.
                let read = krishiv_types::arrow::client_arrow_type(target);
                let column =
                    read_json(&text, &read, &opts, &zone, start).map_err(FormatError::Failed)?;
                to_carriers(column, target)
            }
        }
    }
}

/// Bytes [`Typed::heap_size`] counts for each node of the type.
const TYPE_NODE_BYTES: usize = 256;

/// Bytes the JSON reader notes for each key of an object it reads: the key
/// and where its value starts and ends ([`Typed::scratch_bytes`]).
const KEY_NOTE_BYTES: usize = size_of::<(String, usize, usize)>();

/// `a`, read into [`krishiv_types::arrow::client_arrow_type`] of `t`, on
/// `t`'s own carriers: each `Decimal64` of `t`, nested ones too, narrowed
/// from its `Decimal128`. A part already of its type is kept as it is.
fn to_carriers(a: ArrayRef, t: &ArrowType) -> FormatResult<ArrayRef> {
    if a.data_type() == t {
        return Ok(a);
    }
    let arrow = |e: ArrowError| FormatError::Other(internal(format!("a typed MCAP column: {e}")));
    let column: ArrayRef = match t {
        ArrowType::Decimal64(p, s) => {
            let wide = a
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            // In range: the reader keeps a value to its precision, 18 digits
            // at most on `Decimal64`.
            let values = wide
                .values()
                .iter()
                .enumerate()
                .map(|(i, &v)| match i64::try_from(v) {
                    Ok(n) => Ok(n),
                    Err(_) if wide.is_null(i) => Ok(0),
                    Err(_) => Err(arrow(ArrowError::CastError(format!(
                        "the decimal {v} past {t}"
                    )))),
                })
                .collect::<FormatResult<Vec<i64>>>()?;
            Arc::new(
                Decimal64Array::try_new(values.into(), wide.nulls().cloned())
                    .and_then(|d| d.with_precision_and_scale(*p, *s))
                    .map_err(arrow)?,
            )
        }
        ArrowType::Struct(fields) => {
            let s = a
                .as_struct_opt()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            let columns = s
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(c, f)| to_carriers(Arc::clone(c), f.data_type()))
                .collect::<FormatResult<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), columns, s.nulls().cloned()).map_err(arrow)?,
            )
        }
        ArrowType::List(f) => {
            let l = a
                .as_list_opt::<i32>()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            let values = to_carriers(Arc::clone(l.values()), f.data_type())?;
            Arc::new(
                ListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(arrow)?,
            )
        }
        ArrowType::LargeList(f) => {
            let l = a
                .as_list_opt::<i64>()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            let values = to_carriers(Arc::clone(l.values()), f.data_type())?;
            Arc::new(
                LargeListArray::try_new(
                    Arc::clone(f),
                    l.offsets().clone(),
                    values,
                    l.nulls().cloned(),
                )
                .map_err(arrow)?,
            )
        }
        ArrowType::FixedSizeList(f, n) => {
            let l = a
                .as_fixed_size_list_opt()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            let values = to_carriers(Arc::clone(l.values()), f.data_type())?;
            Arc::new(
                FixedSizeListArray::try_new(Arc::clone(f), *n, values, l.nulls().cloned())
                    .map_err(arrow)?,
            )
        }
        ArrowType::Map(f, sorted) => {
            let m = a
                .as_map_opt()
                .ok_or_else(|| arrow(ArrowError::CastError(format!("{} to {t}", a.data_type()))))?;
            let entries = to_carriers(Arc::new(m.entries().clone()), f.data_type())?;
            let entries = entries.as_struct().clone();
            Arc::new(
                MapArray::try_new(
                    Arc::clone(f),
                    m.offsets().clone(),
                    entries,
                    m.nulls().cloned(),
                    *sorted,
                )
                .map_err(arrow)?,
            )
        }
        _ => {
            return Err(arrow(ArrowError::CastError(format!(
                "{} to {t}",
                a.data_type()
            ))));
        }
    };
    Ok(column)
}

/// The bytes ([`width`]) of the widest element of a list (`.0`), and of the
/// widest entry of a map (`.1`), in `t`.
fn widest(t: &ArrowType) -> (usize, usize) {
    let max = |a: (usize, usize), b: (usize, usize)| (a.0.max(b.0), a.1.max(b.1));
    match t {
        ArrowType::Struct(fields) => fields
            .iter()
            .map(|f| widest(f.data_type()))
            .fold((0, 0), max),
        ArrowType::List(f) | ArrowType::LargeList(f) => {
            max((width(f.data_type()), 0), widest(f.data_type()))
        }
        ArrowType::Map(f, _) => max((0, width(f.data_type())), widest(f.data_type())),
        _ => (0, 0),
    }
}

/// The nodes of the type `t`: itself and every field and element under it.
fn nodes(t: &ArrowType) -> usize {
    let under = match t {
        ArrowType::Struct(fields) => fields
            .iter()
            .map(|f| nodes(f.data_type()))
            .fold(0, usize::saturating_add),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::Map(f, _)
        | ArrowType::FixedSizeList(f, _) => nodes(f.data_type()),
        _ => 0,
    };
    under.saturating_add(1)
}

/// Bytes a value of `t` takes in a column, roughly (see
/// [`Typed::message_bytes`]): one element per list or map.
fn width(t: &ArrowType) -> usize {
    let child = match t {
        ArrowType::Null => return 0,
        ArrowType::Struct(fields) => {
            return fields
                .iter()
                .map(|f| width(f.data_type()))
                .fold(1, usize::saturating_add);
        }
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::Map(f, _) => width(f.data_type()),
        ArrowType::FixedSizeList(f, n) => {
            return width(f.data_type()).saturating_mul(usize::try_from(*n).unwrap_or(0));
        }
        _ => 0,
    };
    let value = match t {
        // A view, NULL ones too.
        ArrowType::Utf8View | ArrowType::BinaryView => 16,
        // Read on `Decimal128` first, then narrowed ([`to_carriers`]).
        ArrowType::Decimal64(..) => 8 + 16,
        // An offset, or the value itself.
        _ => t.primitive_width().unwrap_or(8),
    };
    // And a validity byte, rounded up.
    value.saturating_add(1).saturating_add(child)
}

/// A top-level field name of `target` (a struct) does not have:
/// `_corrupt_record`, with underscores added until it is free.
fn unused_field_name(target: &ArrowType) -> String {
    let mut name = "_corrupt_record".to_owned();
    if let ArrowType::Struct(fields) = target {
        while fields.iter().any(|f| *f.name() == name) {
            name.push('_');
        }
    }
    name
}

/// Whether `doc` holds at most one object and only JSON whitespace after
/// it. The kernel reads the first value and ignores the rest; any other
/// first token, or a malformed object, is left for it to refuse. Strings in
/// double or single quotes (the kernel reads both) may hold brackets.
fn one_document(doc: &str) -> bool {
    const WS: &[char] = &[' ', '\t', '\n', '\r'];
    let rest = doc.trim_start_matches(WS);
    if !rest.starts_with('{') {
        return true;
    }
    let mut depth = 0_usize;
    let mut quote: Option<u8> = None;
    let mut escaped = false;
    for (i, b) in rest.bytes().enumerate() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                quote = None;
            }
            continue;
        }
        match b {
            b'"' | b'\'' => quote = Some(b),
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return rest
                        .get(i + 1..)
                        .is_none_or(|tail| tail.trim_start_matches(WS).is_empty());
                }
            }
            _ => {}
        }
    }
    // An object that never closes: malformed, which the kernel refuses.
    true
}

/// The payloads as text, or a corrupt-data error naming the first that is
/// not UTF-8.
fn utf8(payloads: &BinaryArray) -> FormatResult<StringArray> {
    let (offsets, values, nulls) = payloads.clone().into_parts();
    for i in 0..payloads.len() {
        if payloads.is_valid(i) && std::str::from_utf8(payloads.value(i)).is_err() {
            return Err(FormatError::Corrupt(format!(
                "a JSON message payload that is not UTF-8 (row {i} of a batch)"
            )));
        }
    }
    StringArray::try_new(offsets, values, nulls)
        .map_err(|e| FormatError::Corrupt(format!("JSON message payloads: {e}")))
}

/// The struct a JSON message reads into: `messageSchema`, else the mapped
/// JSON Schema `schema`, else (no channel is selected) an empty struct.
fn json_target(schema: Option<&SchemaInfo>, opts: &McapOptions) -> FormatResult<DataType> {
    if let Some(ddl) = &opts.message_schema {
        return message_schema(ddl);
    }
    let Some(s) = schema else {
        return Ok(DataType::Struct(StructType::new(Vec::new())));
    };
    let doc: Value = serde_json::from_slice(&s.data)
        .map_err(|e| bad(format!("the JSON Schema '{}' does not parse: {e}", s.name)))?;
    match json_schema_type(&doc, 0) {
        t @ DataType::Struct(_) => Ok(t),
        _ => Err(bad(format!(
            "the JSON Schema '{}' is not an object with properties; give its struct with messageSchema",
            s.name
        ))),
    }
}

/// `messageSchema` as a struct: a struct type, or a list of fields as a
/// table schema (`x DOUBLE, label STRING`).
fn message_schema(ddl: &str) -> FormatResult<DataType> {
    let refuse =
        |reason: String| FormatError::Other(invalid_option("mcap", "messageSchema", ddl, &reason));
    if ddl.trim().is_empty() {
        return Err(refuse("the schema has no fields".to_owned()));
    }
    match krishiv_types::parse_data_type(ddl) {
        Ok(t @ DataType::Struct(_)) => return Ok(t),
        Ok(t) => {
            if !ddl.contains(' ') {
                return Err(refuse(format!("a {} is not a struct", t.sql())));
            }
        }
        Err(_) => {}
    }
    match krishiv_types::parse_data_type(&format!("struct<{ddl}>")) {
        Ok(t @ DataType::Struct(_)) => Ok(t),
        Ok(t) => Err(refuse(format!("a {} is not a struct", t.sql()))),
        Err(e) => Err(refuse(e.to_string())),
    }
}

/// The Spark type of the JSON Schema `v`. Fields follow the order of their
/// names, as Spark's JSON inference orders them; what the mapping cannot
/// type (a union, a reference, a schema past [`MAX_DEPTH`]) reads as the
/// value's JSON text.
fn json_schema_type(v: &Value, depth: usize) -> DataType {
    if depth > MAX_DEPTH {
        return DataType::String;
    }
    let types: Vec<&str> = match v.get("type") {
        Some(Value::String(t)) => vec![t.as_str()],
        Some(Value::Array(ts)) => ts
            .iter()
            .filter_map(Value::as_str)
            .filter(|t| *t != "null")
            .collect(),
        _ => Vec::new(),
    };
    match types.as_slice() {
        ["object"] => {
            match v.get("properties").and_then(Value::as_object) {
                Some(props) => DataType::Struct(StructType::new(props.iter().map(|(name, p)| {
                    StructField::new(name, json_schema_type(p, depth + 1), true)
                }))),
                None => DataType::Map(std::sync::Arc::new(MapType::new(
                    DataType::String,
                    DataType::String,
                    true,
                ))),
            }
        }
        ["array"] => {
            let item = v
                .get("items")
                .map_or(DataType::String, |i| json_schema_type(i, depth + 1));
            DataType::Array(std::sync::Arc::new(ArrayType::new(item, true)))
        }
        ["integer"] => DataType::Long,
        ["number"] => DataType::Double,
        ["boolean"] => DataType::Boolean,
        _ => DataType::String,
    }
}

/// The `message` column of a batch whose payloads are `payload`.
pub(crate) fn message_column(
    typed: &Typed,
    payload: &ArrayRef,
    zone: &str,
    start: i64,
) -> FormatResult<ArrayRef> {
    typed.decode(payload.as_binary::<i32>(), zone, start)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_document_allows_only_whitespace_after_the_object() {
        for ok in [
            "",
            "  ",
            "{}",
            " {\"a\":1}\r\n\t ",
            r#"{"s":"}]{"}"#,
            r#"{'s':"'}"}"#,
            r#"{"s":"\"}"}"#,
            r#"{"l":[{"m":[]}]}"#,
            // Left for the kernel to refuse.
            "[1] 2",
            "{\"a\":",
        ] {
            assert!(one_document(ok), "{ok:?}");
        }
        for bad in ["{} x", "{}{}", "{}]", "{} \u{a0}", r#"{"s":"\\"} x"#] {
            assert!(!one_document(bad), "{bad:?}");
        }
    }

    #[test]
    fn the_corrupt_record_column_takes_a_name_the_message_lacks() {
        use arrow_schema::{Field, Fields};
        let s = |names: &[&str]| {
            ArrowType::Struct(Fields::from(
                names
                    .iter()
                    .map(|n| Field::new(*n, ArrowType::Utf8, true))
                    .collect::<Vec<_>>(),
            ))
        };
        assert_eq!(unused_field_name(&s(&["a"])), "_corrupt_record");
        assert_eq!(
            unused_field_name(&s(&["_corrupt_record", "_corrupt_record_"])),
            "_corrupt_record__"
        );
    }

    #[test]
    fn json_schemas_map_to_spark_types() {
        let v: Value = serde_json::json!({
            "type": "object",
            "properties": {
                "b": {"type": "boolean"},
                "a": {"type": ["number", "null"]},
                "n": {"type": "integer"},
                "s": {"type": "string", "format": "date-time"},
                "l": {"type": "array", "items": {"type": "integer"}},
                "o": {"type": "object"},
                "u": {"anyOf": [{"type": "string"}, {"type": "integer"}]},
                "w": {"type": "object", "properties": {"x": {"type": "number"}}}
            }
        });
        assert_eq!(
            json_schema_type(&v, 0).sql(),
            "STRUCT<a: DOUBLE, b: BOOLEAN, l: ARRAY<BIGINT>, n: BIGINT, o: MAP<STRING, STRING>, \
             s: STRING, u: STRING, w: STRUCT<x: DOUBLE>>"
        );
        let mut deep = serde_json::json!({"type": "integer"});
        for _ in 0..100 {
            deep = serde_json::json!({"type": "array", "items": deep});
        }
        let deep = json_schema_type(&deep, 0).sql();
        assert!(
            deep.contains("ARRAY<STRING>") && !deep.contains("BIGINT"),
            "{deep}"
        );
    }

    #[test]
    fn message_schemas_are_structs_or_field_lists() {
        for ddl in ["x DOUBLE, label STRING", "struct<x: double, label: string>"] {
            assert_eq!(
                message_schema(ddl).unwrap().sql(),
                "STRUCT<x: DOUBLE, label: STRING>"
            );
        }
        for bad in ["int", "x", "x NOPE", ""] {
            let e = message_schema(bad).unwrap_err().into_error("f");
            assert_eq!(
                e.error_class(),
                krishiv_common::error::ErrorClass::KrishivInvalidFormatOptionValue,
                "{bad}: {e}"
            );
        }
    }
}
