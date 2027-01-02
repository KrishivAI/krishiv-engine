// SPDX-License-Identifier: Apache-2.0
//! [`HiddenPaths`]: a metadata table of a declared catalog's table (`t.files`) in server mode, where a location outside
//! `krishiv.io.local.allowedRoots` and `krishiv.io.objectStore.allowedPrefixes` must not be learned (ADR 0046 §3a).
//! A query that reads a column holding file paths is refused; the other columns, and `count(*)`, are read.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivCatalogLocationRefused, KrishivError};
use krishiv_exec::planner::{TableIdentity, TableProvider};
use krishiv_exec::{FilterPushdown, PushedFilter, ScanPushdown, ScanPushdowns, Source};
use krishiv_io::ColumnPath;

use super::declared::relation_id;

/// The columns of the metadata tables that hold a path. The bounds of a position delete file are the paths of the data
/// files it deletes from.
const PATHS: &[&[&str]] = &[
    &["file_path"],
    &["referenced_data_file"],
    &["lower_bounds"],
    &["upper_bounds"],
    &["data_file", "file_path"],
    &["data_file", "referenced_data_file"],
    &["data_file", "lower_bounds"],
    &["data_file", "upper_bounds"],
    // `manifests`, `snapshots`, `metadata_log_entries`, `position_deletes`.
    &["path"],
    &["manifest_list"],
    &["file"],
    &["delete_file_path"],
];

/// The metadata table `name` without its paths (module docs).
#[derive(Debug, Clone)]
pub(super) struct HiddenPaths {
    inner: Arc<dyn TableProvider>,
    catalog: String,
    relation: String,
}

impl HiddenPaths {
    pub(super) fn new(inner: Arc<dyn TableProvider>, name: &[String]) -> Self {
        Self {
            inner,
            catalog: relation_id(name.get(..1).unwrap_or_default()),
            relation: relation_id(name),
        }
    }

    fn refused(&self, column: &[&str]) -> KrishivError {
        KrishivCatalogLocationRefused {
            catalog: self.catalog.clone(),
            relation_name: self.relation.clone(),
            rule: format!(
                "not shown by this server: the column {} of a metadata table holds file paths",
                column.join(".")
            ),
        }
        .into()
    }
}

// The write methods stay at the trait's refusals: a metadata table is never written.
impl TableProvider for HiddenPaths {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(HiddenScan {
            inner: self.inner.scan()?,
            table: self.clone(),
        }))
    }

    fn identity(&self) -> Option<TableIdentity> {
        self.inner.identity()
    }

    fn pinned(&self) -> bool {
        self.inner.pinned()
    }
}

struct HiddenScan {
    inner: Arc<dyn ScanPushdown>,
    table: HiddenPaths,
}

impl ScanPushdown for HiddenScan {
    fn table_schema(&self) -> SchemaRef {
        self.inner.table_schema()
    }

    /// None is taken, so that a column a filter reads is in the projection [`Self::build`] checks.
    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if let Some(column) = path_read(&self.table_schema(), pushdowns.projection.as_deref()) {
            return Err(self.table.refused(column));
        }
        self.inner.build(pushdowns)
    }
}

/// The first of [`PATHS`] that a scan of `projection` (`None`: every column) of a table of `schema` reads.
fn path_read(
    schema: &SchemaRef,
    projection: Option<&[ColumnPath]>,
) -> Option<&'static [&'static str]> {
    PATHS.iter().copied().find(|hidden| match projection {
        None => hidden
            .first()
            .is_some_and(|root| schema.column_with_name(root).is_some()),
        // A struct read whole holds its fields.
        Some(read) => read
            .iter()
            .any(|p| p.0.iter().zip(*hidden).all(|(a, b)| a == b)),
    })
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn a_path_is_read_whole_nested_or_not_at_all() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "data_file",
            DataType::Struct(vec![Field::new("file_path", DataType::Utf8, false)].into()),
            false,
        )]));
        let read = |paths: &[&[&str]]| {
            let paths: Vec<_> = paths
                .iter()
                .map(|p| ColumnPath::nested(p.iter().copied()))
                .collect();
            path_read(&schema, Some(&paths)).map(|p| p.join("."))
        };
        assert_eq!(read(&[]), None);
        assert_eq!(
            read(&[&["snapshot_id"], &["data_file", "record_count"]]),
            None
        );
        let nested = Some("data_file.file_path".to_owned());
        assert_eq!(read(&[&["data_file"]]), nested);
        assert_eq!(read(&[&["data_file", "file_path"]]), nested);
        assert_eq!(
            read(&[&["snapshot_id"], &["path"]]),
            Some("path".to_owned())
        );
        assert!(path_read(&schema, None).is_some());
        assert!(path_read(&Arc::new(Schema::empty()), None).is_none());
    }
}
