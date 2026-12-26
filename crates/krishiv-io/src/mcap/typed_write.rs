// SPDX-License-Identifier: Apache-2.0
//! The MCAP writer, typed mode: each row's `message` struct is written as a
//! Protobuf message, under a descriptor built from the struct's Spark type
//! (`protobuf/build.rs`) and stored as the channel's schema.

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use krishiv_types::DataType as SparkType;

use super::encode::{McapEncoder, Message, nanos, refuse, sequence, text};
use crate::error::{FormatError, FormatResult};
use crate::format::{Encoder, WrittenFile};
use crate::options::FormatOptions;
use crate::protobuf::{self, DescriptorSet};

const PACKAGE: &str = "krishiv";
const NAME: &str = "Message";
const FULL_NAME: &str = "krishiv.Message";
const ENCODING: &str = "protobuf";

const COLUMNS: &[&str] = &["topic", "log_time", "publish_time", "sequence", "message"];

/// Whether rows of `schema` are typed messages rather than payload bytes.
pub(super) fn is_typed(schema: &Schema) -> bool {
    schema.column_with_name("message").is_some() && schema.column_with_name("payload").is_none()
}

/// The descriptor set and message writer of the `message` column.
fn plan(schema: &Schema, o: &FormatOptions) -> FormatResult<(Vec<u8>, protobuf::Encoder)> {
    if o.str("table").is_some_and(|t| t != "messages") {
        return Err(refuse("a side table (only `table` = messages is written)"));
    }
    for f in schema.fields() {
        let name = f.name().as_str();
        if !COLUMNS.contains(&name) {
            return Err(refuse(format!(
                "with the column `{name}` beside `message` (the columns are {})",
                COLUMNS.join(", ")
            )));
        }
        let t = f.data_type();
        let fits = match name {
            "topic" => super::encode::is_text(t),
            "log_time" | "publish_time" => super::encode::is_time(t),
            "sequence" => matches!(t, DataType::Int32 | DataType::Int64),
            _ => true,
        };
        if !fits {
            return Err(crate::error::unsupported_column("MCAP", f));
        }
    }
    if schema.column_with_name("log_time").is_none() {
        return Err(refuse("without the column `log_time`"));
    }
    match (schema.column_with_name("topic"), o.str("topic")) {
        (None, None) => {
            return Err(refuse("without a `topic` column or the `topic` option"));
        }
        (Some(_), Some(_)) => {
            return Err(refuse("with both a `topic` column and the `topic` option"));
        }
        _ => {}
    }
    let Some((_, field)) = schema.column_with_name("message") else {
        return Err(refuse("without the column `message`"));
    };
    let spark = SparkType::from_arrow_field(field)
        .map_err(|_| crate::error::unsupported_column("MCAP", field))?;
    let SparkType::Struct(fields) = &spark else {
        return Err(refuse("a `message` that is not a struct"));
    };
    let set = protobuf::descriptor_set(PACKAGE, NAME, fields, "message")
        .map_err(|why| refuse(format!("the column {why}")))?;
    let parsed = DescriptorSet::parse(&set).map_err(FormatError::Other)?;
    let encoder = protobuf::Encoder::new(&parsed, FULL_NAME, &spark).map_err(FormatError::Other)?;
    Ok((set, encoder))
}

/// Checks that rows of `schema` can be written.
pub(super) fn check(schema: &Schema, o: &FormatOptions) -> FormatResult<()> {
    plan(schema, o).map(drop)
}

/// Writes one file of typed messages.
pub(super) struct TypedEncoder {
    inner: McapEncoder,
    messages: protobuf::Encoder,
    descriptor: Vec<u8>,
    topic: Option<String>,
}

impl TypedEncoder {
    pub(super) fn new(schema: &Schema, o: &FormatOptions) -> FormatResult<Self> {
        let (descriptor, messages) = plan(schema, o)?;
        Ok(Self {
            inner: McapEncoder::open(o)?,
            messages,
            descriptor,
            topic: o.str("topic").map(str::to_owned),
        })
    }
}

impl Encoder for TypedEncoder {
    fn write(&mut self, batch: &RecordBatch) -> FormatResult<()> {
        let col = |name: &str| batch.column_by_name(name);
        let messages = col("message").ok_or_else(|| refuse("without the column `message`"))?;
        if messages.as_struct_opt().is_none() {
            return Err(refuse("a `message` that is not a struct"));
        }
        let payloads = self.messages.encode(messages).map_err(FormatError::Other)?;
        for (row, payload) in payloads.iter().enumerate() {
            let topic = self
                .topic
                .as_deref()
                .or_else(|| text(col("topic"), row))
                .ok_or_else(|| refuse("a NULL `topic`"))?;
            let payload = payload
                .as_deref()
                .ok_or_else(|| refuse("a NULL `message`"))?;
            let log_time = nanos(col("log_time"), "log_time", row)?
                .ok_or_else(|| refuse("a NULL `log_time`"))?;
            self.inner.put(&Message {
                topic,
                encoding: ENCODING,
                schema: Some((FULL_NAME, ENCODING, &self.descriptor)),
                sequence: sequence(col("sequence"), row)?,
                log_time,
                publish_time: nanos(col("publish_time"), "publish_time", row)?.unwrap_or(log_time),
                payload,
            })?;
        }
        Ok(())
    }

    fn flush(&mut self) -> FormatResult<()> {
        self.inner.flush()
    }

    fn take_bytes(&mut self) -> Option<Bytes> {
        self.inner.take_bytes()
    }

    fn finish(self: Box<Self>) -> FormatResult<WrittenFile> {
        Box::new(self.inner).finish()
    }

    fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    fn written_bytes(&self) -> u64 {
        self.inner.written_bytes()
    }
}
