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
use arrow_schema::{ArrowError, DataType as ArrowType, Field, Fields};
use krishiv_common::error::MalformedRecordInParsingWithoutSuggestion;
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
        /// The bytes of the full names of that set.
        descriptor_name_bytes: usize,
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

#[cfg(test)]
thread_local! {
    /// The clock a test fixes for the reads opened on its thread.
    pub(crate) static FIXED_READ_START: std::cell::Cell<Option<i64>> =
        const { std::cell::Cell::new(None) };
}

/// Now, in microseconds since the epoch (0 if the clock is before it): the
/// start of a read, taken as each file is opened, never cached with its
/// metadata.
pub(crate) fn read_start() -> i64 {
    #[cfg(test)]
    if let Some(start) = FIXED_READ_START.get() {
        return start;
    }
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
        for ch in catalog
            .channels
            .values()
            .filter(|ch| selected(&ch.topic, opts))
        {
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
                too_big(s)?;
                let set = DescriptorSet::parse_bounded(&s.data, PROTOBUF_NAME_BYTES)
                    .map_err(FormatError::Other)?;
                let decoder = protobuf::Decoder::for_full_name(
                    &set,
                    &s.name,
                    std::iter::empty(),
                    PROTOBUF_MAX_FIELDS,
                    PROTOBUF_FIELD_NAME_BYTES,
                )
                .map_err(FormatError::Other)?;
                Ok(Self::Protobuf {
                    decoder,
                    descriptor_bytes: s.data.len(),
                    descriptor_name_bytes: set.name_bytes(),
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
                    Some(s) if &*s.encoding == "jsonschema" => {
                        too_big(s)?;
                        Some(s)
                    }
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

    /// An upper bound, roughly, on the memory [`Self::of`] takes to parse
    /// the schema of the channels `opts` selects: the parsed protobuf
    /// descriptor set or JSON Schema document, and the type built from it,
    /// many times the size of the schema's data
    /// ([`PROTOBUF_PARSE_BYTES`], [`JSON_PARSE_BYTES`]), for a schema of at
    /// most [`MAX_SCHEMA_BYTES`] (a larger one is refused by [`Self::of`]).
    /// The caller reserves it before [`Self::of`].
    pub(crate) fn build_bytes(catalog: &Catalog, opts: &McapOptions) -> usize {
        // A `messageSchema` is parsed whatever the channels are.
        let ddl = opts
            .message_schema
            .as_ref()
            .map_or(0, |d| d.len().saturating_mul(DDL_SCHEMA_BYTES));
        catalog
            .channels
            .values()
            .filter(|ch| selected(&ch.topic, opts))
            .filter_map(|ch| catalog.schema_of(ch))
            .map(|s| match &*s.encoding {
                "protobuf" => s
                    .data
                    .len()
                    .min(MAX_SCHEMA_BYTES)
                    .saturating_mul(PROTOBUF_PARSE_BYTES)
                    .saturating_add(PROTOBUF_NAME_BYTES.saturating_mul(2))
                    .saturating_add(PROTOBUF_MAX_FIELDS.saturating_mul(PROTOBUF_FIELD_BYTES))
                    .saturating_add(PROTOBUF_FIELD_NAME_BYTES.saturating_mul(PROTOBUF_NAME_COPIES)),
                "jsonschema" if opts.message_schema.is_none() => s
                    .data
                    .len()
                    .min(MAX_SCHEMA_BYTES)
                    .saturating_mul(JSON_PARSE_BYTES),
                _ => 0,
            })
            .max()
            .unwrap_or(0)
            .max(ddl)
    }

    /// Refuses a schema above [`MAX_SCHEMA_BYTES`] that [`Self::of`] would parse, before anything is reserved for the parse (so a small
    /// pool reports the limit, not `UNABLE_TO_ACQUIRE_MEMORY` for the 4 MiB it would have asked for).
    pub(crate) fn refuse_oversized(catalog: &Catalog, opts: &McapOptions) -> FormatResult<()> {
        for s in catalog
            .channels
            .values()
            .filter(|ch| selected(&ch.topic, opts))
            .filter_map(|ch| catalog.schema_of(ch))
        {
            match &*s.encoding {
                "protobuf" => too_big(s)?,
                "jsonschema" if opts.message_schema.is_none() => too_big(s)?,
                _ => {}
            }
        }
        Ok(())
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
    /// struct fields count too), each at the widest element of its kind. A
    /// JSON message also counts its corrupt-record cell: a view, and the
    /// copy of its text if it is malformed ([`Self::decode`]).
    pub(crate) fn message_bytes(&self, payload: &[u8]) -> usize {
        match self {
            Self::Protobuf { decoder, .. } => decoder.decode_bytes(payload),
            Self::Json {
                target,
                widest: (list, map),
                ..
            } => {
                // The text of its strings is at most the payload, and so is
                // the copy the reader keeps of a malformed message, with a
                // view of the corrupt-record column for each row.
                let row = width(target)
                    .saturating_add(payload.len().saturating_mul(2))
                    .saturating_add(CORRUPT_VIEW_BYTES);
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
    /// Spark and Arrow forms and its conversion plan, the fields' names, and
    /// for protobuf the parsed descriptor set, which the decoder keeps whole: at most
    /// [`PROTOBUF_SCHEMA_BYTES`] for each byte of its encoding, and its full
    /// names, which a long package name makes much larger than the encoding.
    pub(crate) fn heap_size(&self) -> usize {
        let arrow = self.arrow_type();
        // The field names are kept twice, by the Spark and the Arrow form.
        let types = nodes(&arrow)
            .saturating_mul(TYPE_NODE_BYTES)
            .saturating_add(name_bytes(&arrow).saturating_mul(2));
        match self {
            Self::Protobuf {
                descriptor_bytes,
                descriptor_name_bytes,
                ..
            } => types
                .saturating_add(descriptor_bytes.saturating_mul(PROTOBUF_SCHEMA_BYTES))
                .saturating_add(*descriptor_name_bytes),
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
                // The reader builds each decimal on `Decimal128`; a
                // `Decimal64` of the target is narrowed back from it.
                let read = krishiv_types::arrow::client_arrow_type(target);
                let ArrowType::Struct(fields) = &read else {
                    return Err(FormatError::Other(internal(
                        "a typed JSON message read into a type that is not a struct",
                    )));
                };
                // A malformed message fails the read. `FAILFAST` would name
                // the message's partial row, lexing it again for that, which
                // takes many times its size; so the messages are read
                // `PERMISSIVE`, with the text of a malformed one kept in a
                // column the message does not have (a field named
                // `_corrupt_record` reads its value), and any text there
                // fails the read.
                let corrupt = unused_field_name(&read);
                let mut with = fields.to_vec();
                with.push(Arc::new(Field::new(&corrupt, ArrowType::Utf8View, true)));
                let opts = JsonOptions {
                    mode: ParseMode::Permissive,
                    corrupt_column: Some(corrupt),
                    ..JsonOptions::new()
                };
                let read_with = ArrowType::Struct(with.into());
                let column = read_json(&text, &read_with, &opts, &zone, start)
                    .map_err(FormatError::Failed)?;
                let column = without_corrupt(&column, fields)?;
                to_carriers(column, target)
            }
        }
    }
}

/// `column`, read with the corrupt-record column after `fields`, without
/// it. A row it holds text for is a malformed message, which fails the
/// read as the JSON reader's `FAILFAST` does, naming the message's text.
fn without_corrupt(column: &ArrayRef, fields: &Fields) -> FormatResult<ArrayRef> {
    let rows = column.as_struct();
    let len = rows.len();
    let (_, mut columns, nulls) = rows.clone().into_parts();
    let Some(corrupt) = columns.pop() else {
        return Err(FormatError::Other(internal(
            "the JSON reader returned no corrupt-record column",
        )));
    };
    if let Some(i) = (0..corrupt.len()).find(|&i| corrupt.is_valid(i)) {
        let bad_record = corrupt.as_string_view().value(i).to_owned();
        return Err(FormatError::Failed(
            MalformedRecordInParsingWithoutSuggestion {
                bad_record,
                fail_fast_mode: "FAILFAST".to_owned(),
            }
            .into(),
        ));
    }
    let rows = StructArray::try_new_with_length(fields.clone(), columns, nulls, len)
        .map_err(|e| FormatError::Other(internal(e.to_string())))?;
    Ok(Arc::new(rows))
}

/// Whether a channel on `topic` is read under `opts`' `topics`.
fn selected(topic: &str, opts: &McapOptions) -> bool {
    opts.topics
        .as_ref()
        .is_none_or(|t| t.iter().any(|x| **x == *topic))
}

/// Bytes a protobuf descriptor set takes resident, with the decoder built
/// from it, for each byte of its encoding: a set of many empty
/// messages, or one message of many fields, takes about 60 (measured).
const PROTOBUF_SCHEMA_BYTES: usize = 64;

/// Bytes of memory the parse of a protobuf descriptor set takes at its
/// peak for each byte of its encoding, at most: items of 2 bytes (`22 00`,
/// an empty message) take 155 (measured, 2,000,000 of them).
const PROTOBUF_PARSE_BYTES: usize = 160;

/// Bytes of memory the parse of a JSON Schema takes at its peak for each
/// byte of its text, at most: an `enum` of `{"":1}` takes 94 and one of `{"":{"":1}}` 107 (measured).
const JSON_PARSE_BYTES: usize = 112;

/// The most bytes the full names of a protobuf schema's messages may total, each counted twice (a package or message name repeats
/// in the name of every message below it, so a small descriptor can name gigabytes): far above a real schema. Reserved twice over
/// by [`Typed::build_bytes`].
pub(super) const PROTOBUF_NAME_BYTES: usize = 4 << 20;

/// The most fields a protobuf schema may expand to, counted over every field path (a message reached by two paths counts twice):
/// far above a real schema.
pub(super) const PROTOBUF_MAX_FIELDS: usize = 16 * 1024;

/// The most bytes the names of a protobuf schema's expanded fields may total (one long field name reached by many paths is
/// copied for each).
pub(super) const PROTOBUF_FIELD_NAME_BYTES: usize = 1 << 20;

/// Copies of a field's name the Spark type, the plan and the Arrow type hold, at most.
const PROTOBUF_NAME_COPIES: usize = 4;

/// Bytes the type and plan built for one expanded field take, besides its name, at most (measured at about 450).
const PROTOBUF_FIELD_BYTES: usize = 1024;

/// The largest schema (protobuf descriptor set or JSON Schema) a typed read
/// parses, in bytes: far above any real one, and the ceiling of what
/// [`Typed::build_bytes`] reserves.
pub(super) const MAX_SCHEMA_BYTES: usize = 4 << 20;

/// Refuses a schema above [`MAX_SCHEMA_BYTES`].
fn too_big(s: &SchemaInfo) -> FormatResult<()> {
    if s.data.len() > MAX_SCHEMA_BYTES {
        return Err(bad(format!(
            "the {} schema '{}' is {} bytes, past the {MAX_SCHEMA_BYTES} a typed read parses; \
             read the messages as envelopes (decode=envelope)",
            s.encoding,
            s.name,
            s.data.len()
        )));
    }
    Ok(())
}

/// Bytes a `messageSchema` DDL takes parsed, with the type built from it,
/// for each byte of its text, at most: many short columns take about 20
/// (measured, 1 MiB of nodes from 50 KB).
const DDL_SCHEMA_BYTES: usize = 48;

/// Bytes of a row of the corrupt-record column the JSON reader builds
/// ([`Typed::decode`]): a string view and its validity bit, rounded up.
const CORRUPT_VIEW_BYTES: usize = size_of::<u128>() + 1;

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

/// Bytes of the field names of `t`, nested ones too.
fn name_bytes(t: &ArrowType) -> usize {
    let field = |f: &Field| f.name().len().saturating_add(name_bytes(f.data_type()));
    match t {
        ArrowType::Struct(fields) => fields
            .iter()
            .map(|f| field(f))
            .fold(0, usize::saturating_add),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::Map(f, _)
        | ArrowType::FixedSizeList(f, _) => field(f),
        _ => 0,
    }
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
mod tests;
