// SPDX-License-Identifier: Apache-2.0
//! Liquid clustering (delta-spark 4.4.1): a table's clustering columns, the
//! `delta.clustering` domain they are stored in, and the checks of `CLUSTER BY`.
//!
//! The columns live in the domain by their physical names; commands, errors and
//! `commitInfo` use the logical ones, joined by dots.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, PrimitiveType, StructField, StructType};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::{KernelResult, SnapshotRef};
use krishiv_common::error::{
    DeltaClusterByInvalidNumColumns, DeltaClusteringColumnMissingStats,
    DeltaClusteringColumnsDatatypeNotSupported, DeltaColumnNotFoundInSchema,
    DeltaDuplicateColumnsFoundClusterBy, InternalError, KrishivError,
    UnsupportedFeaturePartitionWithNestedColumnIsUnsupported,
};
use serde_json::{Value, json};

use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::optimize::columns::{Column, find, simple_string};
use crate::table::DeltaTable;

/// The writer feature of a clustered table.
pub(crate) const FEATURE: &str = "clustering";
/// The metadata domain that holds the clustering columns.
pub(crate) const DOMAIN: &str = "delta.clustering";
/// `delta.clustering.maxNumClusteringColumns`' default: the most columns `CLUSTER BY` takes.
const MAX_COLUMNS: usize = 4;
/// The leaf columns delta-spark collects statistics on when the table does not say.
const INDEXED_COLUMNS: i64 = 32;

/// One clustering column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClusteringColumn {
    /// Its path by the schema's names.
    pub(crate) logical: Vec<String>,
    /// Its path as the domain stores it.
    pub(crate) physical: Vec<String>,
}

impl From<Column> for ClusteringColumn {
    fn from(c: Column) -> Self {
        Self {
            logical: c.logical,
            physical: c.physical,
        }
    }
}

/// The statement that names the columns: its errors differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Clause {
    /// `CREATE TABLE` and `REPLACE TABLE`, whose names Spark's analyzer resolves.
    Create,
    /// `ALTER TABLE .. CLUSTER BY`, whose names Delta resolves.
    Alter,
}

/// The clustering columns of `snapshot`: `None` when the table does not support clustering or
/// never had any, an empty list after `CLUSTER BY NONE`.
pub(crate) fn read(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
) -> KernelResult<Option<Vec<ClusteringColumn>>> {
    let columns = snapshot.get_clustering_column_infos(engine)?;
    Ok(columns.map(|columns| {
        columns
            .into_iter()
            .map(|c| ClusteringColumn {
                logical: c.logical_column.into_inner(),
                physical: c.physical_column.into_inner(),
            })
            .collect()
    }))
}

impl DeltaTable {
    /// [`read`] of the table's snapshot, on the log pool.
    pub(crate) async fn clustering(&self) -> Result<Option<Vec<ClusteringColumn>>, KrishivError> {
        let snapshot = Arc::clone(self.snapshot());
        self.engine()
            .delta_blocking(move |e| read(e, &snapshot))
            .await?
            .map_err(|e| from_kernel(&e, self.name()))
    }

    /// The table's liquid clustering columns by their logical names joined by dots, as
    /// `DESCRIBE DETAIL` lists them; empty after `CLUSTER BY NONE`, `None` for a table without the
    /// clustering feature.
    ///
    /// # Errors
    /// A log that cannot be read, or a clustering domain that does not match the schema.
    pub async fn clustering_columns(&self) -> Result<Option<Vec<String>>, KrishivError> {
        Ok(self.clustering().await?.as_deref().map(names))
    }
}

/// The columns' logical names, joined by dots.
pub(crate) fn names(columns: &[ClusteringColumn]) -> Vec<String> {
    columns.iter().map(|c| c.logical.join(".")).collect()
}

/// `commitInfo`'s `clusterBy`: the names as a JSON list.
pub(crate) fn cluster_by(names: &[String]) -> String {
    Value::from(names.to_vec()).to_string()
}

/// The domain's `configuration`: the columns' physical paths.
pub(crate) fn configuration<'a>(physical: impl IntoIterator<Item = &'a [String]>) -> String {
    let columns: Vec<&[String]> = physical.into_iter().collect();
    json!({ "clusteringColumns": columns, "domainName": DOMAIN }).to_string()
}

/// The body of the `domainMetadata` action that sets the clustering columns.
pub(crate) fn domain<'a>(physical: impl IntoIterator<Item = &'a [String]>) -> Value {
    json!({
        "domain": DOMAIN,
        "configuration": configuration(physical),
        "removed": false,
    })
}

/// Resolves the names of a `CLUSTER BY` clause and checks them as delta-spark does: their
/// number, that each exists once, their types and that the table collects statistics on them.
pub(crate) fn resolve(
    clause: Clause,
    schema: &StructType,
    names: &[Vec<String>],
    case_sensitive: bool,
    mapping: ColumnMappingMode,
    properties: &BTreeMap<String, String>,
) -> Result<Vec<ClusteringColumn>, KrishivError> {
    if names.len() > MAX_COLUMNS {
        return Err(DeltaClusterByInvalidNumColumns {
            num_columns_limit: MAX_COLUMNS.to_string(),
            actual_num_columns: names.len().to_string(),
        }
        .into());
    }
    let mut columns: Vec<Column> = Vec::with_capacity(names.len());
    let mut repeated: Vec<String> = Vec::new();
    for parts in names {
        let found = find(schema, parts, case_sensitive, |f| {
            f.physical_name(mapping).to_owned()
        });
        let Some(column) = found else {
            return Err(missing(clause, schema, parts));
        };
        if columns.iter().any(|c| c.logical == column.logical) {
            let name = quoted(&column.logical);
            if !repeated.contains(&name) {
                repeated.push(name);
            }
        } else {
            columns.push(column);
        }
    }
    if !repeated.is_empty() {
        return Err(DeltaDuplicateColumnsFoundClusterBy {
            duplicate_cols: repeated.join(", "),
        }
        .into());
    }
    let refused: Vec<String> = columns
        .iter()
        .filter(|c| !clusterable(&c.data_type))
        .map(|c| {
            let data_type = simple_string(&c.data_type).to_uppercase();
            format!("{} : {data_type}", c.logical.join("."))
        })
        .collect();
    if !refused.is_empty() {
        return Err(DeltaClusteringColumnsDatatypeNotSupported {
            columns_with_data_types: refused.join(", "),
        }
        .into());
    }
    let indexed = indexed_schema(schema, properties)?;
    let without: Vec<String> = columns
        .iter()
        .filter(|c| find(&indexed, &c.logical, true, |f| f.name().clone()).is_none())
        .map(|c| c.logical.join("."))
        .collect();
    if !without.is_empty() {
        return Err(DeltaClusteringColumnMissingStats {
            columns: without.join(", "),
            schema: tree_string(&indexed),
        }
        .into());
    }
    Ok(columns.into_iter().map(ClusteringColumn::from).collect())
}

fn missing(clause: Clause, schema: &StructType, parts: &[String]) -> KrishivError {
    match clause {
        Clause::Create => UnsupportedFeaturePartitionWithNestedColumnIsUnsupported {
            cols: quoted(parts),
        }
        .into(),
        Clause::Alter => DeltaColumnNotFoundInSchema {
            column_name: parts.join("."),
            table_schema: tree_string(schema),
        }
        .into(),
    }
}

fn quoted(parts: &[String]) -> String {
    let parts: Vec<String> = parts
        .iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect();
    parts.join(".")
}

/// Whether the type has the minimum and maximum clustering needs (delta-spark's
/// `SkippingEligibleDataType`).
fn clusterable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(p) => !matches!(p, PrimitiveType::Boolean | PrimitiveType::Binary),
        _ => false,
    }
}

/// The columns the table collects statistics on (`delta.dataSkippingStatsColumns`, or the first
/// `delta.dataSkippingNumIndexedCols` leaves), by their logical names.
fn indexed_schema(
    schema: &StructType,
    properties: &BTreeMap<String, String>,
) -> Result<StructType, KrishivError> {
    if let Some(list) = properties.get("delta.dataSkippingStatsColumns") {
        let listed: Vec<Vec<String>> = ColumnName::parse_column_name_list(list)
            .map_err(|e| from_kernel(&e, "dataSkippingStatsColumns"))?
            .into_iter()
            .map(ColumnName::into_inner)
            .collect();
        return listed_fields(schema, &mut Vec::new(), &listed);
    }
    let limit = properties
        .get("delta.dataSkippingNumIndexedCols")
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(INDEXED_COLUMNS);
    if limit < 0 {
        return Ok(schema.clone());
    }
    first_leaves(schema, &mut usize::try_from(limit).unwrap_or(usize::MAX))
}

/// The fields of `schema`, below `path`, that `listed` names or that lie in a struct it names.
fn listed_fields(
    schema: &StructType,
    path: &mut Vec<String>,
    listed: &[Vec<String>],
) -> Result<StructType, KrishivError> {
    let same = |a: &[String], b: &[String]| {
        a.len() == b.len() && a.iter().zip(b).all(|(a, b)| a.eq_ignore_ascii_case(b))
    };
    let mut out = Vec::new();
    for field in schema.fields() {
        path.push(field.name().clone());
        if listed.iter().any(|l| same(l, path)) {
            out.push(field.clone());
        } else if let DataType::Struct(inner) = field.data_type() {
            let kept = listed_fields(inner, path, listed)?;
            if kept.fields().next().is_some() {
                out.push(StructField::new(field.name(), kept, field.is_nullable()));
            }
        }
        path.pop();
    }
    structure(out)
}

/// The first `left` leaves of `schema`; an array or a map is one leaf.
fn first_leaves(schema: &StructType, left: &mut usize) -> Result<StructType, KrishivError> {
    let mut out = Vec::new();
    for field in schema.fields() {
        if *left == 0 {
            break;
        }
        if let DataType::Struct(inner) = field.data_type() {
            let kept = first_leaves(inner, left)?;
            out.push(StructField::new(field.name(), kept, field.is_nullable()));
        } else {
            *left -= 1;
            out.push(field.clone());
        }
    }
    structure(out)
}

fn structure(fields: Vec<StructField>) -> Result<StructType, KrishivError> {
    StructType::try_new(fields).map_err(|e| {
        InternalError {
            message: format!("a table's statistics columns are not a schema: {e}"),
        }
        .into()
    })
}

/// Spark's `StructType.treeString`.
fn tree_string(schema: &StructType) -> String {
    let mut out = "root\n".to_owned();
    tree_fields(schema, " |", &mut out);
    out
}

fn tree_fields(schema: &StructType, prefix: &str, out: &mut String) {
    for f in schema.fields() {
        let (name, nullable) = (f.name(), f.is_nullable());
        let type_name = tree_name(f.data_type());
        let _ = writeln!(
            out,
            "{prefix}-- {name}: {type_name} (nullable = {nullable})"
        );
        tree_children(f.data_type(), prefix, out);
    }
}

fn tree_children(data_type: &DataType, prefix: &str, out: &mut String) {
    let prefix = format!("{prefix}    |");
    match data_type {
        DataType::Struct(s) => tree_fields(s, &prefix, out),
        DataType::Array(a) => {
            let (element, nulls) = (a.element_type(), a.contains_null());
            let type_name = tree_name(element);
            let _ = writeln!(
                out,
                "{prefix}-- element: {type_name} (containsNull = {nulls})"
            );
            tree_children(element, &prefix, out);
        }
        DataType::Map(m) => {
            let (key, value, nulls) = (m.key_type(), m.value_type(), m.value_contains_null());
            let _ = writeln!(out, "{prefix}-- key: {}", tree_name(key));
            tree_children(key, &prefix, out);
            let type_name = tree_name(value);
            let _ = writeln!(
                out,
                "{prefix}-- value: {type_name} (valueContainsNull = {nulls})"
            );
            tree_children(value, &prefix, out);
        }
        _ => {}
    }
}

/// The type as `treeString` names it: Spark's `typeName`, a nested type without its contents.
fn tree_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Primitive(p) => p.to_string(),
        DataType::Array(_) => "array".to_owned(),
        DataType::Map(_) => "map".to_owned(),
        DataType::Struct(_) => "struct".to_owned(),
        _ => "variant".to_owned(),
    }
}
