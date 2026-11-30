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
        DataType::Dictionary(k, v) => DataType::Dictionary(k.clone(), Box::new(js_type(v))),
        DataType::Union(fields, mode) => DataType::Union(
            fields.iter().map(|(id, f)| (id, js_field(f))).collect(),
            *mode,
        ),
        other => other.clone(),
    }
}

/// `column` as type `to` ([`js_type`] of its own): a column that already matches keeps its buffers; a
/// union is rebuilt from its converted children (`arrow_cast` casts no union), a struct too, so a union
/// inside a struct converts; everything else is `arrow_cast`'s cast.
fn to_js(column: &ArrayRef, to: &DataType) -> Result<ArrayRef, arrow_schema::ArrowError> {
    use arrow_array::cast::AsArray as _;
    use arrow_array::{Array as _, StructArray, UnionArray};
    if column.data_type() == to {
        return Ok(Arc::clone(column));
    }
    match to {
        DataType::Union(fields, _) => {
            let union = column
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| {
                    arrow_schema::ArrowError::CastError(format!(
                        "{} is not a union",
                        column.data_type()
                    ))
                })?;
            let children = fields
                .iter()
                .map(|(id, f)| to_js(union.child(id), f.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            let offsets = union.offsets().cloned();
            Ok(Arc::new(UnionArray::try_new(
                fields.clone(),
                union.type_ids().clone(),
                offsets,
                children,
            )?))
        }
        DataType::Struct(fields) => {
            let st = column.as_struct_opt().ok_or_else(|| {
                arrow_schema::ArrowError::CastError(format!(
                    "{} is not a struct",
                    column.data_type()
                ))
            })?;
            let children = st
                .columns()
                .iter()
                .zip(fields.iter())
                .map(|(c, f)| to_js(c, f.data_type()))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Arc::new(StructArray::try_new(
                fields.clone(),
                children,
                st.nulls().cloned(),
            )?))
        }
        _ => arrow_cast::cast(column, to),
    }
}

/// `batch` cast to the `wire` schema (its views as offset arrays).
fn to_wire(batch: &RecordBatch, wire: &SchemaRef) -> Result<RecordBatch, arrow_schema::ArrowError> {
    let columns = batch
        .columns()
        .iter()
        .zip(wire.fields())
        .map(|(column, field)| to_js(column, field.data_type()))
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
    fn views_inside_dictionaries_and_unions_go_out_as_offset_arrays() {
        use arrow_array::cast::AsArray as _;
        use arrow_array::types::Int32Type;
        use arrow_array::{Array as _, DictionaryArray, StringViewArray, UnionArray};
        use arrow_schema::{UnionFields, UnionMode};

        let dict = DictionaryArray::<Int32Type>::try_new(
            vec![1, 0, 1].into(),
            Arc::new(StringViewArray::from(vec![
                "a",
                "a value past twelve bytes",
            ])),
        )
        .unwrap();
        let union_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("s", DataType::Utf8View, true),
                Field::new("i", DataType::Int64, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            union_fields,
            vec![0_i8, 1, 0].into(),
            None,
            vec![
                Arc::new(StringViewArray::from(vec![Some("x"), None, Some("z")])),
                Arc::new(Int64Array::from(vec![None, Some(7), None])),
            ],
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("d", dict.data_type().clone(), true),
            Field::new("u", union.data_type().clone(), false),
        ]));
        let batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(dict), Arc::new(union)])
                .unwrap();
        let (mut encoder, mut bytes) = Encoder::start(&schema).unwrap();
        bytes.extend(encoder.batch(&batch).unwrap());
        bytes.extend(encoder.finish().unwrap());

        let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        let read = reader.schema();
        assert_eq!(
            read.field(0).data_type(),
            &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
        );
        assert_eq!(
            read.field(1).data_type(),
            &DataType::Union(
                UnionFields::try_new(
                    [0, 1],
                    [
                        Field::new("s", DataType::Utf8, true),
                        Field::new("i", DataType::Int64, true),
                    ],
                )
                .unwrap(),
                UnionMode::Sparse
            )
        );
        let got: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        let d = got[0].column(0).as_dictionary::<Int32Type>();
        let values = d.values().as_string::<i32>();
        let keys: Vec<_> = d
            .keys()
            .iter()
            .map(|k| values.value(usize::try_from(k.unwrap()).unwrap()))
            .collect();
        assert_eq!(
            keys,
            [
                "a value past twelve bytes",
                "a",
                "a value past twelve bytes"
            ]
        );
        let u = got[0].column(1).as_union();
        assert_eq!(u.type_ids().as_ref(), &[0, 1, 0]);
        let s: Vec<_> = u.child(0).as_string::<i32>().iter().collect();
        assert_eq!(s, [Some("x"), None, Some("z")]);
        assert_eq!(
            u.child(1)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(1),
            7
        );
    }

    #[test]
    fn a_dense_union_inside_a_struct_converts_its_views() {
        use arrow_array::cast::AsArray as _;
        use arrow_array::{Array as _, StringViewArray, StructArray, UnionArray};
        use arrow_schema::{Fields, UnionFields, UnionMode};

        let view_fields = UnionFields::try_new(
            [0, 1],
            [
                Field::new("s", DataType::Utf8View, true),
                Field::new("i", DataType::Int64, true),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            view_fields,
            vec![1_i8, 0, 0].into(),
            Some(vec![0_i32, 0, 1].into()),
            vec![
                Arc::new(StringViewArray::from(vec![
                    "a value past twelve bytes",
                    "b",
                ])),
                Arc::new(Int64Array::from(vec![5])),
            ],
        )
        .unwrap();
        let st = StructArray::try_new(
            Fields::from(vec![Field::new("u", union.data_type().clone(), false)]),
            vec![Arc::new(union)],
            Some(vec![true, false, true].into()),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "st",
            st.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(st)]).unwrap();
        let (mut encoder, mut bytes) = Encoder::start(&schema).unwrap();
        bytes.extend(encoder.batch(&batch).unwrap());
        bytes.extend(encoder.finish().unwrap());

        let reader = StreamReader::try_new(bytes.as_slice(), None).unwrap();
        let want = DataType::Union(
            UnionFields::try_new(
                [0, 1],
                [
                    Field::new("s", DataType::Utf8, true),
                    Field::new("i", DataType::Int64, true),
                ],
            )
            .unwrap(),
            UnionMode::Dense,
        );
        assert_eq!(
            reader.schema().field(0).data_type(),
            &DataType::Struct(Fields::from(vec![Field::new("u", want, false)]))
        );
        let got: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
        let st = got[0].column(0).as_struct();
        assert!(st.is_null(1), "the struct's nulls are kept");
        let u = st.column(0).as_union();
        assert_eq!(u.type_ids().as_ref(), &[1, 0, 0]);
        assert_eq!(u.offsets().unwrap().as_ref(), &[0, 0, 1]);
        let s: Vec<_> = u.child(0).as_string::<i32>().iter().collect();
        assert_eq!(s, [Some("a value past twelve bytes"), Some("b")]);
    }

    #[test]
    fn a_schema_without_views_is_written_as_is() {
        let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
        let (encoder, _) = Encoder::start(&schema).unwrap();
        assert!(encoder.wire.is_none());
    }
}
