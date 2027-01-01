// SPDX-License-Identifier: Apache-2.0
//! Rows to Kafka records, as Spark's `KafkaWriter.validateQuery` and `KafkaRowWriter` do it: the
//! columns `topic`, `key`, `value`, `headers` and `partition`, found by their exact names.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, BinaryViewArray, Int32Array, ListArray, StringViewArray};
use arrow_schema::{DataType as ArrowType, Field, Fields};
use krafka::{Headers, Record};
use krishiv_common::error::{KafkaNullTopicInData, KrishivError, LegacyErrorTemp3080};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::{DataType, StructType};

use crate::factory::headers_type;
use crate::sink::internal;

/// Where a record's topic comes from.
#[derive(Debug, Clone)]
enum Topic {
    /// The option `topic`, which wins over a column.
    Fixed(String),
    /// The column at this index.
    Column(usize),
}

/// Which columns of the rows make the records.
#[derive(Debug, Clone)]
pub(crate) struct RowLayout {
    topic: Topic,
    key: Option<usize>,
    value: usize,
    headers: Option<usize>,
    partition: Option<usize>,
}

/// Spark's `_LEGACY_ERROR_TEMP_3080`.
fn refused(msg: String) -> KrishivError {
    LegacyErrorTemp3080 { msg }.into()
}

/// Spark's text for a column of a type the sink does not take.
fn wrong_type(name: &str, found: &DataType, wanted: &[DataType]) -> KrishivError {
    let wanted: Vec<String> = wanted.iter().map(DataType::catalog_string).collect();
    refused(format!(
        "{name} attribute unsupported type {}. {name} must be a(n) {}",
        found.catalog_string(),
        wanted.join(" or ")
    ))
}

impl RowLayout {
    /// Checks the query's columns in Spark's order: topic, key, value, headers, partition.
    ///
    /// # Errors
    /// `_LEGACY_ERROR_TEMP_3080` with Spark's messages.
    pub(crate) fn new(schema: &StructType, topic: Option<&str>) -> Result<Self> {
        let find = |name: &str, wanted: &[DataType]| -> Result<Option<usize>> {
            let Some((at, field)) = schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, f)| f.name() == name)
            else {
                return Ok(None);
            };
            let found = field.data_type();
            if wanted.iter().any(|w| same_type(found, w)) {
                Ok(Some(at))
            } else {
                Err(wrong_type(name, found, wanted))
            }
        };
        let text = [DataType::String];
        let bytes = [DataType::String, DataType::Binary];
        let topic = match topic {
            Some(topic) => Topic::Fixed(topic.to_owned()),
            None => Topic::Column(find("topic", &text)?.ok_or_else(|| {
                refused(
                    "topic option required when no 'topic' attribute is present. Use the topic \
                     option for setting a topic."
                        .to_owned(),
                )
            })?),
        };
        Ok(Self {
            topic,
            key: find("key", &bytes)?,
            value: find("value", &bytes)?
                .ok_or_else(|| refused("Required attribute 'value' not found".to_owned()))?,
            headers: find("headers", &[headers_type()])?,
            partition: find("partition", &[DataType::Integer])?,
        })
    }

    /// The topic every record goes to, when the option names one.
    pub(crate) fn fixed_topic(&self) -> Option<&str> {
        match &self.topic {
            Topic::Fixed(topic) => Some(topic),
            Topic::Column(_) => None,
        }
    }

    /// The columns of `batch` as the records are read from them.
    ///
    /// # Errors
    /// An internal error for a batch with weights or without the checked columns.
    pub(crate) fn rows(&self, batch: &Batch) -> Result<Rows> {
        if !batch.is_unweighted() {
            return Err(internal("the Kafka sink got rows with weights"));
        }
        let column = |at: usize, to: &ArrowType| -> Result<ArrayRef> {
            let array = batch
                .data()
                .columns()
                .get(at)
                .ok_or_else(|| internal("the Kafka sink got fewer columns than it checked"))?;
            if array.data_type() == to {
                return Ok(Arc::clone(array));
            }
            arrow_cast::cast(array, to).map_err(|e| internal(&format!("the Kafka sink: {e}")))
        };
        let binary = |at: usize| -> Result<BinaryViewArray> {
            Ok(column(at, &ArrowType::BinaryView)?.as_binary_view().clone())
        };
        let topic = match &self.topic {
            Topic::Fixed(topic) => TopicOf::Fixed(topic.clone()),
            Topic::Column(at) => {
                TopicOf::Column(column(*at, &ArrowType::Utf8View)?.as_string_view().clone())
            }
        };
        let headers = self
            .headers
            .map(|at| Ok::<_, KrishivError>(column(at, &headers_carrier())?.as_list().clone()))
            .transpose()?;
        let partition = self
            .partition
            .map(|at| {
                let array = column(at, &ArrowType::Int32)?;
                Ok::<_, KrishivError>(array.as_primitive::<Int32Type>().clone())
            })
            .transpose()?;
        Ok(Rows {
            len: batch.num_rows(),
            topic,
            key: self.key.map(binary).transpose()?,
            value: binary(self.value)?,
            headers,
            partition,
        })
    }
}

/// Spark's `DataTypeUtils.sameType`: equal apart from what may be null.
fn same_type(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Array(a), DataType::Array(b)) => same_type(a.element_type(), b.element_type()),
        (DataType::Struct(a), DataType::Struct(b)) => {
            a.fields().len() == b.fields().len()
                && a.fields()
                    .iter()
                    .zip(b.fields())
                    .all(|(a, b)| a.name() == b.name() && same_type(a.data_type(), b.data_type()))
        }
        _ => a == b,
    }
}

/// The carrier the headers are read from.
fn headers_carrier() -> ArrowType {
    let fields = Fields::from(vec![
        Field::new("key", ArrowType::Utf8View, true),
        Field::new("value", ArrowType::BinaryView, true),
    ]);
    ArrowType::List(Arc::new(Field::new_list_field(
        ArrowType::Struct(fields),
        true,
    )))
}

enum TopicOf {
    Fixed(String),
    Column(StringViewArray),
}

/// The columns of one batch, ready to make records from.
pub(crate) struct Rows {
    len: usize,
    topic: TopicOf,
    key: Option<BinaryViewArray>,
    value: BinaryViewArray,
    headers: Option<ListArray>,
    partition: Option<Int32Array>,
}

impl Rows {
    /// The number of rows.
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// The record of row `row`.
    ///
    /// # Errors
    /// `KAFKA_NULL_TOPIC_IN_DATA` for a null topic, and an error for a null header key,
    /// which Kafka cannot hold.
    pub(crate) fn record(&self, row: usize) -> Result<Record> {
        let topic = match &self.topic {
            TopicOf::Fixed(topic) => topic.clone(),
            TopicOf::Column(topics) if topics.is_null(row) => {
                return Err(KafkaNullTopicInData {}.into());
            }
            TopicOf::Column(topics) => topics.value(row).to_owned(),
        };
        let mut record = Record::new(topic, Vec::<u8>::new());
        record.key = self
            .key
            .as_ref()
            .and_then(|k| bytes(k, row))
            .map(Into::into);
        record.value = bytes(&self.value, row).map(Into::into);
        record.partition = self
            .partition
            .as_ref()
            .and_then(|p| p.is_valid(row).then(|| p.value(row)));
        if let Some(headers) = self.headers.as_ref().filter(|h| h.is_valid(row)) {
            record.headers = read_headers(&headers.value(row))?;
        }
        Ok(record)
    }
}

fn bytes(array: &BinaryViewArray, row: usize) -> Option<Vec<u8>> {
    array.is_valid(row).then(|| array.value(row).to_vec())
}

fn read_headers(entries: &ArrayRef) -> Result<Headers> {
    let entries = entries.as_struct();
    let (Some(keys), Some(values)) = (
        entries.column_by_name("key"),
        entries.column_by_name("value"),
    ) else {
        return Err(internal("the Kafka headers have no key or value"));
    };
    let (keys, values) = (keys.as_string_view(), values.as_binary_view());
    let mut headers = Headers::with_capacity(entries.len());
    for at in 0..entries.len() {
        if entries.is_null(at) || keys.is_null(at) {
            // Spark fails here too, with a NullPointerException or Kafka's own refusal.
            return Err(refused(
                "headers attribute holds a null header or a header with a null key".to_owned(),
            ));
        }
        headers.append(keys.value(at).to_owned(), bytes(values, at).map(Into::into));
    }
    Ok(headers)
}

#[cfg(test)]
mod tests;
