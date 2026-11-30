// SPDX-License-Identifier: Apache-2.0
//! One Arrow IPC stream, handed to JavaScript a message at a time: the schema,
//! then one chunk per record batch, then the end-of-stream marker. Arrow JS's
//! `RecordBatchReader.from` reads the concatenation of the chunks.
//!
//! String and binary views go out as `Utf8` and `Binary` (nested ones too): the package's Arrow JS peer range
//! starts at 15, and older releases in that range (21.0.0 among them) cannot decode a view type.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use krishiv_common::error::KrishivError;

use crate::error::internal;

/// The IPC stream of one result.
pub(crate) struct Encoder {
    writer: StreamWriter<Vec<u8>>,
    /// The schema written, when it differs from the batches' (views replaced).
    wire: Option<SchemaRef>,
}

impl std::fmt::Debug for Encoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Encoder").finish_non_exhaustive()
    }
}

impl Encoder {
    /// A stream of `schema`, and its first chunk (the schema message).
    pub(crate) fn start(schema: &Schema) -> Result<(Self, Vec<u8>), KrishivError> {
        let wire = js_schema(schema);
        let mut writer =
            StreamWriter::try_new(Vec::new(), &wire).map_err(|e| internal("IPC schema", e))?;
        let head = std::mem::take(writer.get_mut());
        let wire = (wire != *schema).then(|| Arc::new(wire));
        Ok((Self { writer, wire }, head))
    }

    /// The chunk of one record batch.
    pub(crate) fn batch(&mut self, batch: &RecordBatch) -> Result<Vec<u8>, KrishivError> {
        match &self.wire {
            None => self.writer.write(batch),
            Some(wire) => to_wire(batch, wire).and_then(|batch| self.writer.write(&batch)),
        }
        .map_err(|e| internal("IPC batch", e))?;
        Ok(std::mem::take(self.writer.get_mut()))
    }

    /// The last chunk: the end-of-stream marker.
    pub(crate) fn finish(&mut self) -> Result<Vec<u8>, KrishivError> {
        self.writer.finish().map_err(|e| internal("IPC end", e))?;
        Ok(std::mem::take(self.writer.get_mut()))
    }
}

/// `schema` with every view type replaced by the type Arrow JS reads.
fn js_schema(schema: &Schema) -> Schema {
    Schema::new_with_metadata(js_fields(schema.fields()), schema.metadata().clone())
}

fn js_fields(fields: &Fields) -> Fields {
    fields.iter().map(js_field).collect()
}

fn js_field(field: &FieldRef) -> FieldRef {
    let t = js_type(field.data_type());
    if t == *field.data_type() {
        Arc::clone(field)
    } else {
        Arc::new(Field::clone(field).with_data_type(t))
    }
}

fn js_type(t: &DataType) -> DataType {
    match t {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::List(f) => DataType::List(js_field(f)),
        DataType::LargeList(f) => DataType::LargeList(js_field(f)),
        DataType::FixedSizeList(f, n) => DataType::FixedSizeList(js_field(f), *n),
        DataType::Struct(fields) => DataType::Struct(js_fields(fields)),
        DataType::Map(f, sorted) => DataType::Map(js_field(f), *sorted),
        other => other.clone(),
    }
}

/// `batch` cast to the `wire` schema (its views as offset arrays).
fn to_wire(batch: &RecordBatch, wire: &SchemaRef) -> Result<RecordBatch, arrow_schema::ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .zip(wire.fields())
        .map(|(column, field)| {
            if column.data_type() == field.data_type() {
                Ok(Arc::clone(column))
            } else {
                arrow_cast::cast(column, field.data_type())
            }
        })
        .collect::<Result<Vec<ArrayRef>, _>>()?;
    RecordBatch::try_new_with_options(
        Arc::clone(wire),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, StringArray};
    use arrow_ipc::reader::StreamReader;
    use arrow_schema::{DataType, Field};

    use super::*;

    #[test]
    fn the_chunks_read_back_as_one_stream() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = |ids: Vec<i64>, names: Vec<Option<&str>>| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(names)),
                ],
            )
            .unwrap()
        };
        let (mut encoder, mut bytes) = Encoder::start(&schema).unwrap();
        let batches = [
            batch(vec![1, 2], vec![Some("a"), None]),
            batch(vec![3], vec![Some("c")]),
        ];
        for b in &batches {
            let chunk = encoder.batch(b).unwrap();
            assert!(!chunk.is_empty(), "every batch is its own chunk");
            bytes.extend(chunk);
        }
        bytes.extend(encoder.finish().unwrap());
        let read: Vec<RecordBatch> = StreamReader::try_new(bytes.as_slice(), None)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(read, batches);
    }

    #[test]
    fn an_empty_result_is_a_schema_and_the_end() {
        let schema = Schema::new(vec![Field::new("x", DataType::Int64, true)]);
        let (mut encoder, mut bytes) = Encoder::start(&schema).unwrap();
        bytes.extend(encoder.finish().unwrap());
        let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        assert_eq!(reader.schema().as_ref(), &schema);
        assert_eq!(reader.count(), 0);
        assert_eq!(format!("{encoder:?}"), "Encoder { .. }");
    }

    #[test]
    fn views_go_out_as_offset_arrays_nested_ones_too() {
        use arrow_array::Array as _;
        use arrow_array::builder::{ListBuilder, StringViewBuilder};
        use arrow_array::cast::AsArray as _;
        use arrow_array::{BinaryViewArray, StringViewArray};

        let mut list = ListBuilder::new(StringViewBuilder::new());
        list.values()
            .append_value("a long string past twelve bytes");
        list.values().append_null();
        list.append(true);
        list.append(false);
        let list = list.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8View, true),
            Field::new("b", DataType::BinaryView, true),
            Field::new("l", list.data_type().clone(), true),
            Field::new("i", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec![Some("x"), None])),
                Arc::new(BinaryViewArray::from(vec![Some(&b"yz"[..]), None])),
                Arc::new(list),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let (mut encoder, mut bytes) = Encoder::start(&schema).unwrap();
        bytes.extend(encoder.batch(&batch).unwrap());
        bytes.extend(encoder.finish().unwrap());

        let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        let read = reader.schema();
        assert_eq!(read.field(0).data_type(), &DataType::Utf8);
        assert_eq!(read.field(1).data_type(), &DataType::Binary);
        assert_eq!(
            read.field(2).data_type(),
            &DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
        );
        assert_eq!(read.field(3).data_type(), &DataType::Int64);
        let got: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        assert_eq!(got.len(), 1);
        let s: Vec<_> = got[0].column(0).as_string::<i32>().iter().collect();
        assert_eq!(s, [Some("x"), None]);
        let b: Vec<_> = got[0].column(1).as_binary::<i32>().iter().collect();
        assert_eq!(b, [Some(&b"yz"[..]), None]);
        let l = got[0].column(2).as_list::<i32>();
        assert!(l.is_null(1));
        let first = l.value(0);
        let inner: Vec<_> = first.as_string::<i32>().iter().collect();
        assert_eq!(inner, [Some("a long string past twelve bytes"), None]);
    }

    #[test]
    fn a_schema_without_views_is_written_as_is() {
        let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
        let (encoder, _) = Encoder::start(&schema).unwrap();
        assert!(encoder.wire.is_none());
    }
}
