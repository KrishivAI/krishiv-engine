// SPDX-License-Identifier: Apache-2.0
//! The Arrow IPC streams a guest reads and writes.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_cast::cast;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, DataType, Field, FieldRef, Schema};
use krishiv_exec::result_ipc::{decode_column, stream_schema};

/// `t` with every string and binary view, also a nested one, as its plain type.
pub(crate) fn plain(t: &DataType) -> DataType {
    let field = |f: &FieldRef| -> FieldRef {
        Arc::new(Field::clone(f).with_data_type(plain(f.data_type())))
    };
    match t {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        DataType::List(f) => DataType::List(field(f)),
        DataType::Map(f, sorted) => DataType::Map(field(f), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        other => other.clone(),
    }
}

/// `args` as one IPC stream, its strings and binaries plain.
pub(crate) fn encode(args: &RecordBatch) -> Result<Vec<u8>, ArrowError> {
    let schema = args.schema();
    let mut fields = Vec::with_capacity(args.num_columns());
    let mut columns = Vec::with_capacity(args.num_columns());
    for (field, column) in schema.fields().iter().zip(args.columns()) {
        let to = plain(column.data_type());
        columns.push(if to == *column.data_type() {
            Arc::clone(column)
        } else {
            cast(column, &to)?
        });
        fields.push(Field::clone(field).with_data_type(to));
    }
    let schema = Arc::new(Schema::new(fields));
    let options = RecordBatchOptions::new().with_row_count(Some(args.num_rows()));
    let batch = RecordBatch::try_new_with_options(Arc::clone(&schema), columns, &options)?;
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &schema)?;
    writer.write(&batch)?;
    writer.finish()?;
    drop(writer);
    Ok(bytes)
}

/// The one column of a guest's result: `rows` values of type `to`, or of its plain form.
pub(crate) fn decode(bytes: Buffer, to: &DataType, rows: usize) -> Result<ArrayRef, String> {
    let from = plain(to);
    let returned = stream_schema(bytes.as_slice())?;
    let is_plain = from != *to
        && returned
            .as_ref()
            .and_then(|s| s.fields().first())
            .is_some_and(|f| plain(f.data_type()) == *f.data_type());
    if !is_plain {
        return decode_column(bytes, to, rows);
    }
    let column = decode_column(bytes, &from, rows)?;
    cast(&column, to).map_err(|e| e.to_string())
}
