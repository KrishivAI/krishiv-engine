// SPDX-License-Identifier: Apache-2.0
//! The tables of a withheld explain (P3 PR-14d, design `P3-PR-14d-metadata-explain.md` D2): every
//! provider answers only its scan, so the optimizer and the planner see no statistics, no
//! row-group counts and no other hint taken from the data. The plan they choose is the one for
//! tables never analyzed, whatever the tables hold. A metadata table (`t.files`) or the changes of a declared
//! catalog's table is not even opened, which would read its manifests: it is planned by the schema analysis gave it.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::planner::{TableProvider, TableProviderResolver};
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, ScanPushdown, ScanPushdowns, Source,
    TaskContext,
};
use krishiv_plan::Scan;
use krishiv_types::batch::Batch;

use crate::catalog_registry::DeclaredKey;

/// `tables` with every hint withheld.
pub(crate) fn resolver(tables: Arc<dyn TableProviderResolver>) -> Arc<dyn TableProviderResolver> {
    Arc::new(Withheld(tables))
}

#[derive(Debug)]
struct Withheld(Arc<dyn TableProviderResolver>);

impl TableProviderResolver for Withheld {
    fn provider(&self, scan: &Scan) -> krishiv_exec::Result<Arc<dyn TableProvider>> {
        if let Some(key) = DeclaredKey::of_scan(scan).filter(DeclaredKey::is_derived) {
            return Ok(Arc::new(Unopened::new(&key, scan)?));
        }
        Ok(Arc::new(ScanOnly(self.0.provider(scan)?)))
    }
}

/// A table that was not opened: its schema, and a scan that plans and never runs.
#[derive(Debug, Clone)]
struct Unopened {
    /// The name of the scan the opened table has.
    scan: &'static str,
    schema: SchemaRef,
}

impl Unopened {
    fn new(key: &DeclaredKey, scan: &Scan) -> krishiv_exec::Result<Self> {
        let fields = scan
            .output
            .iter()
            .map(|c| c.data_type.to_arrow_field(&c.name, c.nullable));
        Ok(Self {
            scan: if key.is_changes() {
                "IcebergChangesScan"
            } else {
                "IcebergMetadataScan"
            },
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
        })
    }

    fn not_run() -> KrishivError {
        InternalError {
            message: "the scan of a plan shown without SELECT was run".to_owned(),
        }
        .into()
    }
}

impl TableProvider for Unopened {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(self.clone()))
    }
}

impl ScanPushdown for Unopened {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        let schema = match pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.schema, &paths)?,
            None => Arc::clone(&self.schema),
        };
        Ok(Arc::new(Self {
            scan: self.scan,
            schema,
        }))
    }
}

impl Source for Unopened {
    fn name(&self) -> &'static str {
        self.scan
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, _: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Err(Self::not_run())
    }

    fn max_parallelism(&self, _: &GlobalState) -> usize {
        1
    }

    fn local_state(&self, _: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Err(Self::not_run())
    }

    fn get_data<'a>(
        &'a self,
        _: &'a mut LocalState,
        _: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(std::future::ready(Err(Self::not_run())))
    }
}

/// A provider that delegates only [`TableProvider::scan`] and [`TableProvider::identity`], which
/// names the table and says nothing of its rows: every other method answers the trait's default
/// (`None`, no write modes), so nothing but the scan reaches the planner.
#[derive(Debug)]
struct ScanOnly(Arc<dyn TableProvider>);

impl TableProvider for ScanOnly {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        self.0.scan()
    }

    fn identity(&self) -> Option<krishiv_exec::planner::TableIdentity> {
        self.0.identity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_schema::{DataType, Field, Schema};
    use krishiv_exec::planner::MemoryTable;

    #[derive(Debug)]
    struct One(Arc<dyn TableProvider>);

    impl TableProviderResolver for One {
        fn provider(&self, _: &Scan) -> krishiv_exec::Result<Arc<dyn TableProvider>> {
            Ok(Arc::clone(&self.0))
        }
    }

    #[derive(Debug)]
    struct Units(Arc<dyn TableProvider>);

    impl TableProvider for Units {
        fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
            self.0.scan()
        }

        fn scan_units(&self) -> Option<u64> {
            Some(7)
        }
    }

    #[test]
    fn only_the_scan_reaches_the_planner() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let table: Arc<dyn TableProvider> = Arc::new(MemoryTable::new(schema, Vec::new()));
        let scan = Scan {
            variant_requests: Vec::new(),
            source: krishiv_plan::ReadSource::Table {
                time_travel: None,
                name: vec!["t".to_owned()],
                options: std::collections::BTreeMap::new(),
            },
            output: Vec::new(),
            version: None,
            identity: None,
        };
        assert!(
            table.statistics().is_some(),
            "the table itself knows its row count"
        );
        let withheld = resolver(Arc::new(One(table)));
        let provider = withheld.provider(&scan).expect("a provider");
        assert!(provider.statistics().is_none());
        assert!(provider.scan_units().is_none());
        // A provider that knows its row groups: they are withheld too (review m1).
        let units = resolver(Arc::new(One(Arc::new(Units(Arc::clone(&provider))))));
        assert_eq!(Units(Arc::clone(&provider)).scan_units(), Some(7));
        assert!(
            units
                .provider(&scan)
                .expect("a provider")
                .scan_units()
                .is_none()
        );
        assert_eq!(
            provider
                .scan()
                .expect("a scan")
                .table_schema()
                .fields()
                .len(),
            1
        );
    }
}
