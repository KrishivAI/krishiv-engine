// SPDX-License-Identifier: Apache-2.0
//! How a Parquet file stores its decimals, for resolving a table's types
//! against the file's: Spark reads a decimal column as another type by its
//! physical type, which the Arrow schema does not say.

use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Fields, Schema, SchemaRef};
use parquet::basic::Type as PhysicalType;
use parquet::schema::types::SchemaDescriptor;

use crate::schema_map::{
    CARRIER_BYTES, CARRIER_INT32, CARRIER_INT64, DECIMAL_CARRIER_KEY, DECIMAL_WIDTH_KEY,
    PARQUET_RULES_KEY,
};

/// A file leaf's physical type and, for `FIXED_LEN_BYTE_ARRAY`, its width.
type Leaf = (PhysicalType, Option<i32>);

/// `schema` (one field per root column of `descr`) marked for the Parquet
/// type rules, each decimal leaf tagged with its physical type. A column
/// whose leaves do not line up with the file's stays untagged, so only
/// decimal reads are allowed on it.
pub(super) fn typed(schema: &SchemaRef, descr: &SchemaDescriptor) -> SchemaRef {
    let mut roots: Vec<Vec<Leaf>> = vec![Vec::new(); schema.fields().len()];
    for (j, column) in descr.columns().iter().enumerate() {
        if let Some(leaves) = roots.get_mut(descr.get_column_root_idx(j)) {
            let physical = column.physical_type();
            let width =
                (physical == PhysicalType::FIXED_LEN_BYTE_ARRAY).then(|| column.type_length());
            leaves.push((physical, width));
        }
    }
    let fields: Fields = schema
        .fields()
        .iter()
        .zip(&roots)
        .map(|(field, physical)| {
            if leaf_count(field) == physical.len() {
                tag(field, &mut physical.iter().copied())
            } else {
                Arc::clone(field)
            }
        })
        .collect();
    let mut metadata = schema.metadata().clone();
    metadata.insert(PARQUET_RULES_KEY.to_owned(), String::new());
    Arc::new(Schema::new_with_metadata(fields, metadata))
}

fn leaf_count(field: &FieldRef) -> usize {
    match field.data_type() {
        DataType::Struct(children) => children.iter().map(leaf_count).sum(),
        DataType::List(e) | DataType::LargeList(e) | DataType::Map(e, _) => leaf_count(e),
        _ => 1,
    }
}

fn tag(field: &FieldRef, leaves: &mut impl Iterator<Item = Leaf>) -> FieldRef {
    let data_type = match field.data_type() {
        DataType::Struct(children) => {
            DataType::Struct(children.iter().map(|c| tag(c, leaves)).collect())
        }
        DataType::List(e) => DataType::List(tag(e, leaves)),
        DataType::LargeList(e) => DataType::LargeList(tag(e, leaves)),
        DataType::Map(e, sorted) => DataType::Map(tag(e, leaves), *sorted),
        leaf => {
            let next = leaves.next();
            let carrier = match next.map(|(physical, _)| physical) {
                Some(PhysicalType::INT32) => CARRIER_INT32,
                Some(PhysicalType::INT64) => CARRIER_INT64,
                _ => CARRIER_BYTES,
            };
            if !matches!(
                leaf,
                DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..)
            ) {
                return Arc::clone(field);
            }
            let mut metadata = field.metadata().clone();
            metadata.insert(DECIMAL_CARRIER_KEY.to_owned(), carrier.to_owned());
            if let Some(width) = next.and_then(|(_, width)| width) {
                metadata.insert(DECIMAL_WIDTH_KEY.to_owned(), width.to_string());
            }
            return Arc::new(field.as_ref().clone().with_metadata(metadata));
        }
    };
    Arc::new(field.as_ref().clone().with_data_type(data_type))
}
