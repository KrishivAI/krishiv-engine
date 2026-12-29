// SPDX-License-Identifier: Apache-2.0
//! The files a layout statement considers: a table's live files with their typed partitions,
//! deleted rows and, for a clustered table, the cube each was written in.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use delta_kernel::engine_data::{
    FilteredRowVisitor, GetData, MapItem, RowIndexIterator, TypedGetData,
};
use delta_kernel::expressions::ColumnName;
use delta_kernel::schema::{DataType, MapType};
use delta_kernel::{KernelError, SnapshotRef};

use super::plan::{Candidate, Cube};
use crate::engine::DeltaEngine;
use crate::table::{PartitionColumn, ScanUnit, partition_scalar};

/// The tag of a cube's id (`AddFile.Tags.ZCUBE_ID`).
pub(crate) const CUBE_ID_TAG: &str = "ZCUBE_ID";
/// The tag of the columns a cube is clustered by, a JSON array of logical names
/// (`AddFile.Tags.ZCUBE_ZORDER_BY`).
pub(crate) const CUBE_COLUMNS_TAG: &str = "ZCUBE_ZORDER_BY";
/// The `clusteringProvider` of a file that liquid clustering wrote.
pub(crate) const LIQUID: &str = "liquid";

/// How a file was clustered. Most files of most tables have no such record.
#[derive(Debug, Default)]
struct Layout {
    cube: Option<Cube>,
    foreign_provider: bool,
}

/// The files of `units` that `selected` keeps, as the planner takes them. `snapshot` is the one
/// `units` were listed from. `clustered`: also read each file's cube, which takes a second replay
/// of the log and matters to a clustered table only.
///
/// # Errors
/// When the log cannot be read, a partition value is not one of its column's type, a deletion
/// vector's cardinality is not valid, or a cube's columns are not a JSON array of names.
pub(crate) fn candidates(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    partitions: &[PartitionColumn],
    units: &[ScanUnit],
    clustered: bool,
    selected: impl Fn(&ScanUnit) -> bool,
) -> Result<Vec<Candidate>, KernelError> {
    let mut layouts = if clustered {
        layouts(engine, snapshot)?
    } else {
        HashMap::new()
    };
    let mut numbers = Numbers::default();
    let mut out = Vec::new();
    for (unit, u) in units.iter().enumerate().filter(|(_, u)| selected(u)) {
        let layout = layouts.remove(&u.path).unwrap_or_default();
        out.push(Candidate {
            unit,
            partition: numbers.of(partitions, u)?,
            size: u.size,
            records: u.records,
            deleted: u.dv.cardinality()?,
            cube: layout.cube,
            foreign_provider: layout.foreign_provider,
        });
    }
    Ok(out)
}

/// Numbers partitions in the order they are met. Two spellings of one typed value (a timestamp
/// with and without its fraction) are one partition, as in delta-spark.
#[derive(Debug, Default)]
struct Numbers(HashMap<Vec<String>, usize>);

impl Numbers {
    fn of(&mut self, columns: &[PartitionColumn], u: &ScanUnit) -> Result<usize, KernelError> {
        // The kernel's scalars are not hashable; their debug form names the type and the value.
        let key = columns
            .iter()
            .map(|c| {
                let value = partition_scalar(u.partition_values.get(&c.physical), &c.kernel_type)?;
                Ok(format!("{value:?}"))
            })
            .collect::<Result<Vec<_>, KernelError>>()?;
        let next = self.0.len();
        Ok(*self.0.entry(key).or_insert(next))
    }
}

/// The clustered files of `snapshot`, by path.
fn layouts(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
) -> Result<HashMap<String, Layout>, KernelError> {
    let scan = Arc::clone(snapshot)
        .scan_builder()
        .with_cancellation_token(engine.kernel_cancellation())
        .build()?;
    let mut visitor = LayoutVisitor::default();
    for metadata in scan.scan_metadata(engine)? {
        visitor.visit_rows_of(&metadata?.scan_files)?;
    }
    Ok(visitor.0)
}

#[derive(Debug, Default)]
struct LayoutVisitor(HashMap<String, Layout>);

impl FilteredRowVisitor for LayoutVisitor {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        static NAMES: LazyLock<[ColumnName; 3]> = LazyLock::new(|| {
            [
                ColumnName::new(["path"]),
                ColumnName::new(["fileConstantValues", "tags"]),
                ColumnName::new(["fileConstantValues", "clusteringProvider"]),
            ]
        });
        static TYPES: LazyLock<[DataType; 3]> = LazyLock::new(|| {
            [
                DataType::STRING,
                MapType::new(DataType::STRING, DataType::STRING, true).into(),
                DataType::STRING,
            ]
        });
        (&*NAMES, &*TYPES)
    }

    fn visit_filtered<'a>(
        &mut self,
        getters: &[&'a dyn GetData<'a>],
        rows: RowIndexIterator<'_>,
    ) -> Result<(), KernelError> {
        let [path, tags, provider] = getters else {
            return Err(KernelError::generic("three columns of the scan files"));
        };
        for row in rows {
            let tags: Option<MapItem<'_>> = tags.get_opt(row, "tags")?;
            let provider = provider.get_str(row, "clusteringProvider")?;
            let cube = tags.as_ref().map(cube).transpose()?.flatten();
            if cube.is_none() && provider.is_none() {
                continue;
            }
            if let Some(path) = path.get_str(row, "path")? {
                let layout = Layout {
                    cube,
                    foreign_provider: provider.is_some_and(|p| p != LIQUID),
                };
                self.0.insert(path.to_owned(), layout);
            }
        }
        Ok(())
    }
}

/// The cube a file's tags name; `None` unless both tags are there (`ZCubeInfo.fromAddFileTags`).
fn cube(tags: &MapItem<'_>) -> Result<Option<Cube>, KernelError> {
    let (Some(id), Some(columns)) = (tags.get(CUBE_ID_TAG), tags.get(CUBE_COLUMNS_TAG)) else {
        return Ok(None);
    };
    let columns = serde_json::from_str(columns).map_err(|e| {
        KernelError::generic(format!(
            "the Delta log's tag {CUBE_COLUMNS_TAG} is not a JSON array of column names: {e}"
        ))
    })?;
    Ok(Some(Cube {
        id: id.to_owned(),
        columns,
    }))
}
