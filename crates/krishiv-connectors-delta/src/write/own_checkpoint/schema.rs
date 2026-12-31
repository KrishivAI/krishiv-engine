// SPDX-License-Identifier: Apache-2.0
//! The columns of a checkpoint: the six action structs as Spark writes them, and the typed
//! statistics and partition values of a table's `add` rows.

use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{
    ArrayType, DataType, MapType, PrimitiveType, SchemaRef, StructField, StructType,
};
use delta_kernel::table_features::ColumnMappingMode;
use delta_kernel::table_properties::DataSkippingNumIndexedCols;
use delta_kernel::{Engine, KernelResult};

/// What a table's `add` rows hold beside the fields every table has.
#[derive(Debug, Clone)]
pub(super) struct AddColumns {
    /// Whether `add.stats` (JSON) is written: `delta.checkpoint.writeStatsAsJson`.
    pub(super) json: bool,
    /// Whether `add.stats_parsed` and `add.partitionValues_parsed` are written:
    /// `delta.checkpoint.writeStatsAsStruct`.
    pub(super) parsed: bool,
    /// The type of `stats_parsed`, physical names.
    pub(super) stats: SchemaRef,
    /// The type of `partitionValues_parsed`, physical names; `None` for a table without
    /// partitions.
    pub(super) partitions: Option<SchemaRef>,
}

impl AddColumns {
    /// The columns of `snapshot`'s table. Both forms of the statistics are on by default, as
    /// in Spark.
    pub(super) fn of(snapshot: &Snapshot, engine: &dyn Engine) -> KernelResult<Self> {
        let config = snapshot.table_configuration();
        let mode = config.column_mapping_mode();
        let schema = config.logical_schema();
        let partitioned_by = config.metadata().partition_columns();
        let props = snapshot.table_properties();
        let clustering = snapshot
            .get_physical_clustering_columns(engine)?
            .unwrap_or_default();
        let limit = match &props.data_skipping_stats_columns {
            Some(columns) => Indexed::Named(columns),
            None => Indexed::First(match props.data_skipping_num_indexed_cols {
                None => 32,
                Some(DataSkippingNumIndexedCols::NumColumns(n)) => n,
                Some(DataSkippingNumIndexedCols::AllColumns) => u64::MAX,
            }),
        };
        let data = schema
            .fields()
            .filter(|f| !partitioned_by.contains(f.name()));
        let features = config.protocol().writer_features();
        let vectors =
            features.is_some_and(|f| f.iter().any(|f| f.to_string() == "deletionVectors"));
        let stats = stats_schema(data, mode, &limit, &clustering, vectors)?;
        let partitions = partitioned_by
            .iter()
            .filter_map(|name| schema.field(name))
            .map(|f| StructField::nullable(f.physical_name(mode), f.data_type().clone()))
            .collect::<Vec<_>>();
        Ok(Self {
            json: props.checkpoint_write_stats_as_json.unwrap_or(true),
            parsed: props.checkpoint_write_stats_as_struct.unwrap_or(true),
            stats,
            partitions: if partitions.is_empty() {
                None
            } else {
                Some(Arc::new(StructType::try_new(partitions)?))
            },
        })
    }

    /// The schema the log is read with: both forms of the statistics, whichever a checkpoint
    /// has.
    pub(super) fn read_schema(&self) -> KernelResult<SchemaRef> {
        self.actions(true, true)
    }

    /// The schema of the checkpoint file. A form that is off is absent, not NULL.
    pub(super) fn file_schema(&self) -> KernelResult<SchemaRef> {
        self.actions(self.json, self.parsed)
    }

    fn actions(&self, json: bool, parsed: bool) -> KernelResult<SchemaRef> {
        let mut add = vec![
            StructField::not_null("path", DataType::STRING),
            StructField::nullable("partitionValues", strings()),
            StructField::nullable("size", DataType::LONG),
            StructField::nullable("modificationTime", DataType::LONG),
            StructField::nullable("dataChange", DataType::BOOLEAN),
            StructField::nullable("tags", strings()),
            StructField::nullable("deletionVector", deletion_vector()?),
            StructField::nullable("baseRowId", DataType::LONG),
            StructField::nullable("defaultRowCommitVersion", DataType::LONG),
            StructField::nullable("clusteringProvider", DataType::STRING),
        ];
        if json {
            add.push(StructField::nullable("stats", DataType::STRING));
        }
        if parsed {
            if let Some(p) = &self.partitions {
                add.push(StructField::nullable(
                    "partitionValues_parsed",
                    p.as_ref().clone(),
                ));
            }
            add.push(StructField::nullable(
                "stats_parsed",
                self.stats.as_ref().clone(),
            ));
        }
        Ok(Arc::new(StructType::try_new([
            StructField::nullable(
                "txn",
                StructType::try_new([
                    StructField::not_null("appId", DataType::STRING),
                    StructField::nullable("version", DataType::LONG),
                    StructField::nullable("lastUpdated", DataType::LONG),
                ])?,
            ),
            StructField::nullable("add", StructType::try_new(add)?),
            StructField::nullable(
                "remove",
                StructType::try_new([
                    StructField::not_null("path", DataType::STRING),
                    StructField::nullable("deletionTimestamp", DataType::LONG),
                    StructField::nullable("dataChange", DataType::BOOLEAN),
                    StructField::nullable("extendedFileMetadata", DataType::BOOLEAN),
                    StructField::nullable("partitionValues", strings()),
                    StructField::nullable("size", DataType::LONG),
                    StructField::nullable("deletionVector", deletion_vector()?),
                    StructField::nullable("baseRowId", DataType::LONG),
                    StructField::nullable("defaultRowCommitVersion", DataType::LONG),
                ])?,
            ),
            StructField::nullable(
                "metaData",
                StructType::try_new([
                    StructField::not_null("id", DataType::STRING),
                    StructField::nullable("name", DataType::STRING),
                    StructField::nullable("description", DataType::STRING),
                    StructField::nullable(
                        "format",
                        StructType::try_new([
                            StructField::nullable("provider", DataType::STRING),
                            StructField::nullable("options", strings()),
                        ])?,
                    ),
                    StructField::nullable("schemaString", DataType::STRING),
                    StructField::nullable("partitionColumns", names()),
                    StructField::nullable("configuration", strings()),
                    StructField::nullable("createdTime", DataType::LONG),
                ])?,
            ),
            StructField::nullable(
                "protocol",
                StructType::try_new([
                    StructField::not_null("minReaderVersion", DataType::INTEGER),
                    StructField::not_null("minWriterVersion", DataType::INTEGER),
                    StructField::nullable("readerFeatures", names()),
                    StructField::nullable("writerFeatures", names()),
                ])?,
            ),
            StructField::nullable(
                "domainMetadata",
                StructType::try_new([
                    StructField::not_null("domain", DataType::STRING),
                    StructField::nullable("configuration", DataType::STRING),
                    StructField::nullable("removed", DataType::BOOLEAN),
                ])?,
            ),
        ])?))
    }
}

fn strings() -> MapType {
    MapType::new(DataType::STRING, DataType::STRING, true)
}

fn names() -> ArrayType {
    ArrayType::new(DataType::STRING, true)
}

fn deletion_vector() -> KernelResult<StructType> {
    StructType::try_new([
        StructField::nullable("storageType", DataType::STRING),
        StructField::nullable("pathOrInlineDv", DataType::STRING),
        StructField::nullable("offset", DataType::INTEGER),
        StructField::nullable("sizeInBytes", DataType::INTEGER),
        StructField::nullable("cardinality", DataType::LONG),
        StructField::nullable("maxRowIndex", DataType::LONG),
    ])
}

/// Which leaf columns have statistics.
enum Indexed<'a> {
    /// The first so many leaves of the data schema (`delta.dataSkippingNumIndexedCols`).
    First(u64),
    /// These columns and what is below them (`delta.dataSkippingStatsColumns`).
    Named(&'a [ColumnName]),
}

/// The three structs of the statistics for some level of the schema.
#[derive(Default)]
struct Level {
    values: Vec<StructField>,
    nulls: Vec<StructField>,
}

struct Walk<'a> {
    mode: ColumnMappingMode,
    indexed: &'a Indexed<'a>,
    /// Physical names of the columns that always have statistics (the clustering columns).
    required: &'a [ColumnName],
    /// The leaves met so far.
    leaves: u64,
    logical: Vec<String>,
    physical: Vec<String>,
}

impl Walk<'_> {
    fn included(&self) -> bool {
        let named = match self.indexed {
            Indexed::First(n) => self.leaves <= *n,
            Indexed::Named(columns) => columns.iter().any(|c| {
                let c = c.path();
                c.len() <= self.logical.len()
                    && c.iter()
                        .zip(&self.logical)
                        .all(|(a, b)| a.eq_ignore_ascii_case(b))
            }),
        };
        named || self.required.iter().any(|c| c.path() == self.physical)
    }

    fn level<'f>(&mut self, fields: impl Iterator<Item = &'f StructField>) -> KernelResult<Level> {
        let mut out = Level::default();
        for f in fields {
            let name = f.physical_name(self.mode).to_owned();
            self.logical.push(f.name().clone());
            self.physical.push(name.clone());
            if let DataType::Struct(s) = f.data_type() {
                let below = self.level(s.fields())?;
                if !below.values.is_empty() {
                    let s = StructType::try_new(below.values)?;
                    out.values.push(StructField::nullable(name.clone(), s));
                }
                if !below.nulls.is_empty() {
                    let s = StructType::try_new(below.nulls)?;
                    out.nulls.push(StructField::nullable(name, s));
                }
            } else {
                self.leaves += 1;
                if self.included() {
                    if has_min_max(f.data_type()) {
                        let t = f.data_type().clone();
                        out.values.push(StructField::nullable(name.clone(), t));
                    }
                    out.nulls.push(StructField::nullable(name, DataType::LONG));
                }
            }
            self.logical.pop();
            self.physical.pop();
        }
        Ok(out)
    }
}

/// The type of `stats_parsed` for the data columns `fields`, in Spark's order. A struct without
/// a field is left out: Parquet cannot hold it.
fn stats_schema<'f>(
    fields: impl Iterator<Item = &'f StructField>,
    mode: ColumnMappingMode,
    indexed: &Indexed<'_>,
    required: &[ColumnName],
    vectors: bool,
) -> KernelResult<SchemaRef> {
    let mut walk = Walk {
        mode,
        indexed,
        required,
        leaves: 0,
        logical: Vec::new(),
        physical: Vec::new(),
    };
    let level = walk.level(fields)?;
    let mut out = vec![StructField::nullable("numRecords", DataType::LONG)];
    if !level.values.is_empty() {
        let values = StructType::try_new(level.values)?;
        out.push(StructField::nullable("minValues", values.clone()));
        out.push(StructField::nullable("maxValues", values));
    }
    if !level.nulls.is_empty() {
        let nulls = StructType::try_new(level.nulls)?;
        out.push(StructField::nullable("nullCount", nulls));
    }
    // delta-spark's `StatisticsCollection.statsSchema`: last, and only for a table that can
    // have deletion vectors. Without it a file's wide bounds would read as tight ones.
    if vectors {
        out.push(StructField::nullable("tightBounds", DataType::BOOLEAN));
    }
    Ok(Arc::new(StructType::try_new(out)?))
}

/// Whether delta-spark keeps a minimum and maximum for a column of this type.
fn has_min_max(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Primitive(
            PrimitiveType::Byte
                | PrimitiveType::Short
                | PrimitiveType::Integer
                | PrimitiveType::Long
                | PrimitiveType::Float
                | PrimitiveType::Double
                | PrimitiveType::Date
                | PrimitiveType::Timestamp
                | PrimitiveType::TimestampNtz
                | PrimitiveType::String
                | PrimitiveType::Decimal(_)
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(path: &[&str]) -> ColumnName {
        ColumnName::new(path.iter().copied())
    }

    /// `a INT, s STRUCT<b: BOOLEAN, c: STRING>, l ARRAY<INT>, d DATE`.
    fn table() -> StructType {
        StructType::try_new([
            StructField::nullable("a", DataType::INTEGER),
            StructField::nullable(
                "s",
                StructType::try_new([
                    StructField::nullable("b", DataType::BOOLEAN),
                    StructField::nullable("c", DataType::STRING),
                ])
                .unwrap(),
            ),
            StructField::nullable("l", ArrayType::new(DataType::INTEGER, true)),
            StructField::nullable("d", DataType::DATE),
        ])
        .unwrap()
    }

    fn leaves(s: &StructType, prefix: &str, out: &mut Vec<String>) {
        for f in s.fields() {
            let name = format!("{prefix}{}", f.name());
            match f.data_type() {
                DataType::Struct(s) => leaves(s, &format!("{name}."), out),
                _ => out.push(name),
            }
        }
    }

    fn of(indexed: &Indexed<'_>, required: &[ColumnName]) -> Vec<String> {
        with(indexed, required, false)
    }

    fn with(indexed: &Indexed<'_>, required: &[ColumnName], vectors: bool) -> Vec<String> {
        let table = table();
        let mode = ColumnMappingMode::None;
        let s = stats_schema(table.fields(), mode, indexed, required, vectors).unwrap();
        let mut out = Vec::new();
        leaves(&s, "", &mut out);
        out
    }

    #[test]
    fn all_columns_have_null_counts_and_the_orderable_ones_bounds() {
        assert_eq!(
            of(&Indexed::First(32), &[]),
            [
                "numRecords",
                "minValues.a",
                "minValues.s.c",
                "minValues.d",
                "maxValues.a",
                "maxValues.s.c",
                "maxValues.d",
                "nullCount.a",
                "nullCount.s.b",
                "nullCount.s.c",
                "nullCount.l",
                "nullCount.d"
            ]
        );
    }

    #[test]
    fn the_count_stops_at_leaves_and_a_clustering_column_is_kept_past_it() {
        assert_eq!(
            of(&Indexed::First(2), &[column(&["d"])]),
            [
                "numRecords",
                "minValues.a",
                "minValues.d",
                "maxValues.a",
                "maxValues.d",
                "nullCount.a",
                "nullCount.s.b",
                "nullCount.d"
            ]
        );
    }

    #[test]
    fn a_named_struct_covers_its_fields() {
        assert_eq!(
            of(&Indexed::Named(&[column(&["S"])]), &[]),
            [
                "numRecords",
                "minValues.s.c",
                "maxValues.s.c",
                "nullCount.s.b",
                "nullCount.s.c"
            ]
        );
    }

    #[test]
    fn no_indexed_column_leaves_the_row_count() {
        assert_eq!(of(&Indexed::First(0), &[]), ["numRecords"]);
    }

    #[test]
    fn a_table_with_deletion_vectors_ends_with_tight_bounds() {
        assert_eq!(
            with(&Indexed::First(1), &[], true),
            [
                "numRecords",
                "minValues.a",
                "maxValues.a",
                "nullCount.a",
                "tightBounds"
            ]
        );
    }
}
