// SPDX-License-Identifier: Apache-2.0
//! The `_metadata` column and row-id schemas of a file scan, and the file paths and names as
//! Spark prints them (`_metadata.file_path`, `_metadata.file_name`, a directory in an error).

use std::sync::Arc;

use arrow_array::builder::make_view;
use arrow_array::{ArrayRef, StringViewArray};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use krishiv_io::{FileRef, MetadataCols, ROW_INDEX_COLUMN, StoreId, uri_path};
use object_store::path::Path;

use super::{METADATA_COLUMN, PathRoots, ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use crate::error::{Result, internal};

pub(super) fn any_metadata(c: &MetadataCols) -> bool {
    c.file_path
        || c.file_name
        || c.file_size
        || c.file_block_start
        || c.file_block_length
        || c.file_modification_time
        || c.row_index
}

/// `mapped` with the decoder's row-index column replaced by the row id.
pub(super) fn with_row_id(mapped: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<FieldRef> = mapped
        .fields()
        .iter()
        .filter(|f| f.name() != ROW_INDEX_COLUMN)
        .cloned()
        .collect();
    fields.push(Arc::new(Field::new(
        ROW_FILE_COLUMN,
        DataType::BinaryView,
        false,
    )));
    fields.push(Arc::new(Field::new(
        ROW_POSITION_COLUMN,
        DataType::Int64,
        false,
    )));
    Arc::new(Schema::new_with_metadata(fields, mapped.metadata().clone()))
}

/// `mapped` with the decoder's row-index column replaced by a `_metadata`
/// struct of the requested fields (Spark's order and types, not null).
pub(super) fn with_metadata_column(mapped: &SchemaRef, c: &MetadataCols) -> SchemaRef {
    if !any_metadata(c) {
        return Arc::clone(mapped);
    }
    let string = krishiv_types::DataType::String.to_arrow();
    let timestamp = krishiv_types::DataType::Timestamp.to_arrow();
    let mut children = Vec::new();
    for (wanted, name, dt) in [
        (c.file_path, "file_path", &string),
        (c.file_name, "file_name", &string),
        (c.file_size, "file_size", &DataType::Int64),
        (c.file_block_start, "file_block_start", &DataType::Int64),
        (c.file_block_length, "file_block_length", &DataType::Int64),
        (
            c.file_modification_time,
            "file_modification_time",
            &timestamp,
        ),
        (c.row_index, "row_index", &DataType::Int64),
    ] {
        if wanted {
            children.push(Field::new(name, dt.clone(), false));
        }
    }
    let mut fields: Vec<Field> = mapped
        .fields()
        .iter()
        .filter(|f| f.name() != ROW_INDEX_COLUMN)
        .map(|f| f.as_ref().clone())
        .collect();
    fields.push(Field::new(
        METADATA_COLUMN,
        DataType::Struct(Fields::from(children)),
        false,
    ));
    Arc::new(Schema::new_with_metadata(fields, mapped.metadata().clone()))
}

/// `value` repeated `rows` times, sharing one copy of its bytes.
pub(super) fn constant_string(value: &str, rows: usize) -> Result<ArrayRef> {
    let bytes = value.as_bytes();
    let len = u32::try_from(bytes.len())
        .map_err(|_| internal("a _metadata string over 4 GiB".to_owned()))?;
    let view = make_view(bytes, 0, 0);
    let buffers = if len > 12 {
        vec![Buffer::from(bytes)]
    } else {
        Vec::new()
    };
    let views = ScalarBuffer::from(vec![view; rows]);
    let array = StringViewArray::try_new(views, buffers, None)
        .map_err(|e| internal(format!("invalid _metadata string: {e}")))?;
    Ok(Arc::new(array))
}

/// The file's URI as Spark prints `_metadata.file_path`: `file:/dir/f` for
/// local files, `<scheme>://<authority>/key` otherwise (under the root the
/// read's path was written with, else the store id), the path quoted as
/// `java.net.URI` quotes it (Spark 4.2: `file:/tmp/données%20x/é%2541/...`
/// for `/tmp/données x/é%41/...`).
pub(super) fn spark_file_path(file: &FileRef, roots: &PathRoots) -> String {
    spark_location(
        &file.store,
        &file.path,
        roots,
        &uri_path(file.path.as_ref()),
    )
}

/// [`spark_file_path`] as Spark's `SparkPath.urlEncoded` prints it: a local file is `file:///dir/f`.
pub(super) fn spark_file_uri(file: &FileRef, roots: &PathRoots) -> String {
    let path = spark_file_path(file, roots);
    match path.strip_prefix("file:/") {
        Some(rest) if !rest.starts_with('/') => format!("file:///{rest}"),
        _ => path,
    }
}

/// The directory `dir` of `store` as Spark's errors print a Hadoop `Path` (`Path.toString`): as
/// [`spark_file_path`] prints a file, the path not quoted (`file:/tmp/données x/k=1`).
pub(crate) fn spark_dir_text(store: &StoreId, dir: &Path, roots: &PathRoots) -> String {
    spark_location(store, dir, roots, dir.as_ref())
}

/// `path` (the key `key` of `store`, as the store names it) under the root Spark prints it with.
pub(super) fn spark_location(store: &StoreId, key: &Path, roots: &PathRoots, path: &str) -> String {
    let store = roots
        .root(store, key)
        .map_or_else(|| store.to_string(), str::to_owned);
    // A local store names itself `file://` or, for a session's tables, `file`.
    match store
        .strip_prefix("file://")
        .or_else(|| (store == "file").then_some(""))
    {
        Some(rest) => format!("file:{}/{path}", rest.trim_end_matches('/')),
        None => format!("{}/{path}", store.trim_end_matches('/')),
    }
}

/// `_metadata.file_name`: the last segment of the file's URI path, still quoted (Spark 4.2.0
/// `FileFormat`: `filePath.toUri.getRawPath` split on `/`; a run prints `with%20space%25.parquet`
/// for the key `with space%.parquet`).
pub(super) fn spark_file_name(file: &FileRef) -> String {
    uri_path(file.path.filename().unwrap_or(""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decoded() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new(ROW_INDEX_COLUMN, DataType::Int64, false),
        ]))
    }

    #[test]
    fn no_metadata_field_keeps_the_mapped_schema() {
        let mapped = decoded();
        let out = with_metadata_column(&mapped, &MetadataCols::default());
        assert!(Arc::ptr_eq(&out, &mapped));
    }

    #[test]
    fn the_metadata_struct_has_sparks_order_and_types_and_replaces_the_row_index() {
        let wanted = MetadataCols {
            row_index: true,
            file_modification_time: true,
            file_path: true,
            file_size: true,
            ..MetadataCols::default()
        };
        let out = with_metadata_column(&decoded(), &wanted);
        let names: Vec<&str> = out.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, ["a", METADATA_COLUMN]);
        let meta = out.field(1);
        assert!(!meta.is_nullable());
        let DataType::Struct(children) = meta.data_type() else {
            panic!("_metadata is a struct, got {}", meta.data_type());
        };
        let got: Vec<(&str, &DataType, bool)> = children
            .iter()
            .map(|f| (f.name().as_str(), f.data_type(), f.is_nullable()))
            .collect();
        let string = krishiv_types::DataType::String.to_arrow();
        let timestamp = krishiv_types::DataType::Timestamp.to_arrow();
        assert_eq!(
            got,
            [
                ("file_path", &string, false),
                ("file_size", &DataType::Int64, false),
                ("file_modification_time", &timestamp, false),
                ("row_index", &DataType::Int64, false),
            ]
        );
    }

    #[test]
    fn the_row_id_replaces_the_row_index_with_two_columns() {
        let out = with_row_id(&decoded());
        let got: Vec<(&str, &DataType)> = out
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), f.data_type()))
            .collect();
        assert_eq!(
            got,
            [
                ("a", &DataType::Int32),
                (ROW_FILE_COLUMN, &DataType::BinaryView),
                (ROW_POSITION_COLUMN, &DataType::Int64),
            ]
        );
    }

    #[test]
    fn a_constant_string_repeats_short_and_long_values() {
        for value in ["short", "a value longer than twelve bytes"] {
            let array = constant_string(value, 3).unwrap_or_else(|e| panic!("{e}"));
            let strings = array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap_or_else(|| panic!("a string view array"));
            assert_eq!(strings.iter().collect::<Vec<_>>(), [Some(value); 3]);
        }
    }
}
