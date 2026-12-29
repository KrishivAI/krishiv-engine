// SPDX-License-Identifier: Apache-2.0
//! The columns of `OPTIMIZE .. ZORDER BY`: resolved against the table and checked as
//! delta-spark's `validateZorderByColumns` does (4.4.1). Also the liquid clustering columns of a table, which
//! `CLUSTER BY` has checked.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use delta_kernel::schema::{DataType, StructType};
use krishiv_common::error::{
    DatatypeMismatchTypeCheckFailureWithHint, DeltaZorderingColumnDoesNotExist,
    DeltaZorderingOnColumnWithoutStats, DeltaZorderingOnPartitionColumn, KrishivError,
};

use crate::alter::names_match;
use crate::clustering::ClusteringColumn;
use crate::engine::schema::to_arrow_schema;
use crate::error::from_kernel;
use crate::table::DeltaTable;
use crate::write::files::FileLimits;
use crate::write::sink::snapshot_plan;

/// The conf that turns the statistics check off.
pub(super) const CHECK_STATS: &str = "zorder.checkStatsCollection.enabled";

/// The columns a table is ordered by.
#[derive(Debug, Clone)]
pub(super) struct OrderColumns {
    /// The table's logical schema.
    pub(super) schema: SchemaRef,
    /// The path of each column, spelled as in `schema`.
    pub(super) paths: Vec<Vec<String>>,
    /// The first column Spark cannot order: its name and its type.
    unorderable: Option<(String, String)>,
}

impl OrderColumns {
    /// The liquid clustering `columns` of `table`.
    pub(super) fn clustering(
        table: &DeltaTable,
        columns: &[ClusteringColumn],
    ) -> Result<Self, KrishivError> {
        let schema = to_arrow_schema(&table.snapshot().schema())
            .map_err(|e| from_kernel(&e, table.name()))?;
        Ok(Self {
            schema: Arc::new(schema),
            paths: columns.iter().map(|c| c.logical.clone()).collect(),
            unorderable: None,
        })
    }

    /// Resolves `names` (their parts as written) in `table`; `check_stats` asks for
    /// statistics on each.
    pub(super) async fn resolve(
        table: &DeltaTable,
        names: &[Vec<String>],
        case_sensitive: bool,
        check_stats: Option<String>,
    ) -> Result<Self, KrishivError> {
        let snapshot = table.snapshot();
        let schema = snapshot.schema();
        let mapping = snapshot.table_configuration().column_mapping_mode();
        let partitions = table.partition_columns();
        let stats = match &check_stats {
            Some(_) => Some(stats_schema(table).await?),
            None => None,
        };
        let mut out = Self {
            schema: Arc::new(to_arrow_schema(&schema).map_err(|e| from_kernel(&e, table.name()))?),
            paths: Vec::with_capacity(names.len()),
            unorderable: None,
        };
        let mut without_stats = Vec::new();
        for parts in names {
            let written = parts.join(".");
            let found = find(&schema, parts, case_sensitive, |f| {
                f.physical_name(mapping).to_owned()
            });
            if let Some(stats) = &stats
                && !found
                    .as_ref()
                    .is_some_and(|c| has_stats(stats, &c.physical))
            {
                without_stats.push(written.clone());
            }
            if partitions
                .iter()
                .any(|p| names_match(p, &written, case_sensitive))
            {
                return Err(DeltaZorderingOnPartitionColumn { col_name: written }.into());
            }
            // The data columns alone: a partition column named by its parts is not one.
            let found =
                found.filter(|c| c.logical.first().is_some_and(|n| !partitions.contains(n)));
            let Some(column) = found else {
                return Err(DeltaZorderingColumnDoesNotExist {
                    column_name: written,
                }
                .into());
            };
            if out.unorderable.is_none() && !orderable(&column.data_type) {
                let name = column.logical.last().cloned().unwrap_or_default();
                out.unorderable = Some((name, simple_string(&column.data_type)));
            }
            out.paths.push(column.logical);
        }
        if let (false, Some(key)) = (without_stats.is_empty(), check_stats) {
            return Err(DeltaZorderingOnColumnWithoutStats {
                cols: format!("[{}]", without_stats.join(", ")),
                zorder_col_stat_key: key,
            }
            .into());
        }
        Ok(out)
    }

    /// Spark's refusal of a column it cannot sort, raised when there are files to rewrite.
    pub(super) fn check_orderable(&self) -> Result<(), KrishivError> {
        match &self.unorderable {
            None => Ok(()),
            Some((name, data_type)) => Err(DatatypeMismatchTypeCheckFailureWithHint {
                sql_expr: format!("\"rangepartitionid({name})\""),
                msg: format!("cannot sort data type {data_type}"),
                hint: String::new(),
            }
            .into()),
        }
    }

    /// The top-level columns the paths start in, each once, in the paths' order.
    pub(super) fn roots(&self) -> SchemaRef {
        let mut fields: Vec<arrow_schema::FieldRef> = Vec::new();
        for root in self.paths.iter().filter_map(|p| p.first()) {
            if !fields.iter().any(|f| f.name() == root)
                && let Some((_, field)) = self.schema.fields().find(root)
            {
                fields.push(Arc::clone(field));
            }
        }
        Arc::new(Schema::new(fields))
    }
}

/// A column found in a schema.
pub(crate) struct Column {
    /// Its path by the schema's names.
    pub(crate) logical: Vec<String>,
    /// Its path by the names in the files.
    pub(crate) physical: Vec<String>,
    pub(crate) data_type: DataType,
}

/// The column `parts` name, through structs only.
pub(crate) fn find(
    schema: &StructType,
    parts: &[String],
    case_sensitive: bool,
    physical_name: impl Fn(&delta_kernel::schema::StructField) -> String,
) -> Option<Column> {
    let (first, rest) = parts.split_first()?;
    let step = |fields: &StructType, name: &str| {
        fields
            .fields()
            .find(|f| names_match(f.name(), name, case_sensitive))
            .cloned()
    };
    let mut field = step(schema, first)?;
    let mut logical = vec![field.name().clone()];
    let mut physical = vec![physical_name(&field)];
    for name in rest {
        let DataType::Struct(inner) = field.data_type() else {
            return None;
        };
        field = step(inner, name)?;
        logical.push(field.name().clone());
        physical.push(physical_name(&field));
    }
    Some(Column {
        logical,
        physical,
        data_type: field.data_type().clone(),
    })
}

/// The statistics a write to the table collects.
pub(crate) async fn stats_schema(table: &DeltaTable) -> Result<Arc<StructType>, KrishivError> {
    let snapshot = Arc::clone(table.snapshot());
    let name = table.name().to_owned();
    let partitions = table.partition_columns();
    table
        .engine()
        .delta_blocking(move |e| {
            snapshot_plan(
                e,
                &snapshot,
                &name,
                partitions,
                FileLimits::default(),
                None,
                None,
            )
        })
        .await?
        .map(|plan| plan.stats_schema)
}

/// Whether the column at `path` (physical names) has a null count in the statistics.
pub(crate) fn has_stats(stats: &StructType, path: &[String]) -> bool {
    let counts = ["nullCount".to_owned()];
    let path: Vec<String> = counts.iter().chain(path).cloned().collect();
    find(stats, &path, false, |f| f.name().clone()).is_some()
}

/// Whether Spark's `RowOrdering` orders the type.
fn orderable(data_type: &DataType) -> bool {
    match data_type {
        DataType::Primitive(_) => true,
        DataType::Array(a) => orderable(a.element_type()),
        DataType::Struct(s) => s.fields().all(|f| orderable(f.data_type())),
        _ => false,
    }
}

/// The type as Spark's `simpleString` spells it.
pub(crate) fn simple_string(data_type: &DataType) -> String {
    match data_type {
        DataType::Primitive(p) => match p.to_string().as_str() {
            "long" => "bigint".to_owned(),
            "integer" => "int".to_owned(),
            "short" => "smallint".to_owned(),
            "byte" => "tinyint".to_owned(),
            other => other.to_owned(),
        },
        DataType::Array(a) => format!("array<{}>", simple_string(a.element_type())),
        DataType::Map(m) => format!(
            "map<{},{}>",
            simple_string(m.key_type()),
            simple_string(m.value_type())
        ),
        DataType::Struct(s) => {
            let fields: Vec<String> = s
                .fields()
                .map(|f| format!("{}:{}", f.name(), simple_string(f.data_type())))
                .collect();
            format!("struct<{}>", fields.join(","))
        }
        _ => "variant".to_owned(),
    }
}
