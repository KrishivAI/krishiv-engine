// SPDX-License-Identifier: Apache-2.0
//! A finished data file as a sink's staged files and deferral records hold it.
//!
//! iceberg-rust's own JSON form of a data file does not keep binary, decimal and uuid partition
//! values, so this is a separate one. Partition values and bounds are Iceberg's single-value
//! bytes, in hexadecimal. The schema and the spec are not here: a section
//! ([`Files`](super::defer::Files)) names them once for all of its files.

use std::collections::BTreeMap;

use iceberg::spec::{Datum, Literal, Struct, TableMetadata};
use krishiv_common::error::{InternalError, KrishivError};
use serde::{Deserialize, Serialize};

use super::super::data_file::WrittenDataFile;
use super::super::scan::primitive_bytes;
use super::super::storage::from_iceberg;
use crate::plan::file_metrics::FileMetrics;

/// Bytes, written as lower-case hexadecimal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
struct Hex(Vec<u8>);

impl From<Hex> for String {
    fn from(hex: Hex) -> Self {
        let digit = |n: u8| char::from_digit(u32::from(n), 16).unwrap_or('0');
        let bytes = hex.0.iter();
        bytes.flat_map(|b| [digit(b >> 4), digit(b & 15)]).collect()
    }
}

impl TryFrom<String> for Hex {
    type Error = String;

    fn try_from(text: String) -> Result<Self, String> {
        let digit = |b: u8| {
            char::from(b)
                .to_digit(16)
                .and_then(|n| u8::try_from(n).ok())
        };
        let pair = |p: &[u8]| match p {
            [high, low] => Some((digit(*high)? << 4) | digit(*low)?),
            _ => None,
        };
        let bytes: Option<Vec<u8>> = text.as_bytes().chunks(2).map(pair).collect();
        bytes
            .map(Self)
            .ok_or_else(|| format!("not hexadecimal bytes: {text:?}"))
    }
}

type Counts = BTreeMap<i32, u64>;
type Bounds = BTreeMap<i32, Hex>;

/// One finished data file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StagedFile {
    location: String,
    size: u64,
    rows: u64,
    /// One value per field of the section's spec.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    partition: Vec<Option<Hex>>,
    /// Bytes per column in the file.
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    column_sizes: Counts,
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    values: Counts,
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    nulls: Counts,
    #[serde(default, skip_serializing_if = "Counts::is_empty")]
    nans: Counts,
    #[serde(default, skip_serializing_if = "Bounds::is_empty")]
    lower: Bounds,
    #[serde(default, skip_serializing_if = "Bounds::is_empty")]
    upper: Bounds,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    split_offsets: Option<Vec<i64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sort_order: Option<i32>,
}

impl StagedFile {
    /// # Errors
    /// An internal error for a partition value that is not a primitive one.
    pub(crate) fn new(file: WrittenDataFile) -> Result<Self, KrishivError> {
        let value = |literal: Option<&Literal>| match literal {
            None => Ok(None),
            Some(literal) => literal
                .as_primitive_literal()
                .and_then(|p| primitive_bytes(&p))
                .map(|bytes| Some(Hex(bytes)))
                .ok_or_else(|| internal(&file.location, "a partition value is not primitive")),
        };
        let partition = file.partition.iter().map(value).collect::<Result<_, _>>()?;
        let hex = |bounds: BTreeMap<i32, Vec<u8>>| {
            let bounds = bounds.into_iter();
            bounds.map(|(id, bytes)| (id, Hex(bytes))).collect()
        };
        Ok(Self {
            location: file.location,
            size: file.size,
            rows: file.rows,
            partition,
            column_sizes: file.metrics.column_sizes,
            values: file.metrics.value_counts,
            nulls: file.metrics.null_counts,
            nans: file.metrics.nan_counts,
            lower: hex(file.metrics.lower_bounds),
            upper: hex(file.metrics.upper_bounds),
            split_offsets: file.split_offsets,
            sort_order: file.sort_order_id,
        })
    }

    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    /// The file's size in bytes.
    pub(crate) fn size(&self) -> u64 {
        self.size
    }

    /// The file as the writer made it, with the schema and the spec of its section.
    ///
    /// # Errors
    /// An internal error when the table no longer has that schema or spec, or when the partition
    /// does not fit the spec.
    pub(crate) fn written(
        &self,
        metadata: &TableMetadata,
        schema_id: i32,
        spec_id: i32,
    ) -> Result<WrittenDataFile, KrishivError> {
        let missing = |what: &str, id: i32| {
            internal(&self.location, &format!("the table has no {what} {id}"))
        };
        let schema = metadata
            .schema_by_id(schema_id)
            .ok_or_else(|| missing("schema", schema_id))?;
        let spec = metadata
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| missing("partition spec", spec_id))?;
        let ty = spec.partition_type(schema).map_err(from_iceberg)?;
        if ty.fields().len() != self.partition.len() {
            let message = format!(
                "{} partition values for the {} fields of partition spec {spec_id}",
                self.partition.len(),
                ty.fields().len()
            );
            return Err(internal(&self.location, &message));
        }
        let mut partition = Vec::with_capacity(self.partition.len());
        for (field, value) in ty.fields().iter().zip(&self.partition) {
            let Some(Hex(bytes)) = value else {
                partition.push(None);
                continue;
            };
            let ty = field.field_type.as_primitive_type().ok_or_else(|| {
                internal(
                    &self.location,
                    "a partition field is not of a primitive type",
                )
            })?;
            let datum = Datum::try_from_bytes(bytes, ty.clone()).map_err(from_iceberg)?;
            partition.push(Some(Literal::Primitive(datum.literal().clone())));
        }
        let bytes = |bounds: &Bounds| bounds.iter().map(|(id, b)| (*id, b.0.clone())).collect();
        Ok(WrittenDataFile {
            location: self.location.clone(),
            size: self.size,
            rows: self.rows,
            metrics: FileMetrics {
                column_sizes: self.column_sizes.clone(),
                value_counts: self.values.clone(),
                null_counts: self.nulls.clone(),
                nan_counts: self.nans.clone(),
                lower_bounds: bytes(&self.lower),
                upper_bounds: bytes(&self.upper),
            },
            partition: Struct::from_iter(partition),
            spec_id,
            split_offsets: self.split_offsets.clone(),
            sort_order_id: self.sort_order,
            // A streaming sink refuses an encrypted table.
            key_metadata: None,
        })
    }
}

fn internal(location: &str, message: &str) -> KrishivError {
    let message = format!("staged Iceberg data file {location}: {message}");
    KrishivError::from(InternalError { message })
}

#[cfg(test)]
mod tests;
