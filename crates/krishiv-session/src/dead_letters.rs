// SPDX-License-Identifier: Apache-2.0
//! The dead-letter table of a batch write: the records `onBadRecord=dead_letter` skipped while a
//! query wrote into a table, stored in `<table>__bad` before the write commits
//! (design `0.4-stream-input-safety.md`).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{LocalRelation, LogicalPlan, PlanNode, ReadSource};
use krishiv_types::bad_record::{BadRecords, bad_records_batch, bad_records_table};

use crate::store::CatalogStore as _;
use crate::table_commands::V2WriteSpec;
use crate::{DataFrame, Session};

/// The bad records of one write into a table, and the table they belong to.
#[derive(Debug, Clone)]
pub(crate) struct DeadLetters {
    kept: Arc<BadRecords>,
    namespace: String,
    target: String,
}

impl DeadLetters {
    /// The bad records of a write into the session catalog's table `namespace.target`.
    pub(crate) fn of(namespace: &str, target: &str) -> Self {
        Self {
            kept: Arc::new(BadRecords::default()),
            namespace: namespace.to_owned(),
            target: target.to_owned(),
        }
    }

    /// What the write's query keeps its bad records in.
    pub(crate) fn kept(&self) -> Arc<BadRecords> {
        Arc::clone(&self.kept)
    }
}

impl Session {
    /// Appends the records `dead` kept to `<target>__bad` as the session's user, creating the table
    /// when it is missing. A write that skipped no record touches no table.
    ///
    /// The future is boxed by name: storing the records is itself a write into a table.
    ///
    /// # Errors
    /// The user may not create or write the table, or its columns or provider do not take the records.
    pub(crate) fn store_dead_letters<'a>(
        &'a self,
        dead: &'a DeadLetters,
    ) -> Pin<Box<dyn Future<Output = Result<(), KrishivError>> + Send + 'a>> {
        Box::pin(async move {
            let records = dead.kept.take();
            if records.is_empty() {
                return Ok(());
            }
            let batch = bad_records_batch(&records, None)?;
            drop(records);
            let (rows, bytes) = (
                batch.num_rows() as u64,
                batch.data().get_array_memory_size(),
            );
            let schema = batch.schema();
            let lease = self.state.relations.insert(&schema, &[batch])?;
            let local = LocalRelation::from_lease(schema, &lease, rows, bytes as u64);
            let plan = Arc::new(LogicalPlan::new(PlanNode::Read(ReadSource::Local(local))));
            let name = bad_records_table(&dead.target);
            // An append names the provider the table has; a new table is Parquet, whatever the
            // session's default source is, since it must hold binary values.
            let provider = self
                .state
                .catalog
                .store
                .table(&dead.namespace, &name)
                .map_or_else(|| "parquet".to_owned(), |t| t.provider.clone());
            let spec = V2WriteSpec {
                table: krishiv_common::names::quote_parts(
                    &["spark_catalog", &dead.namespace, &name].map(str::to_owned),
                ),
                provider: Some(provider),
                options: BTreeMap::new(),
                properties: BTreeMap::new(),
                partitioned_by: Vec::new(),
                cluster_by: Vec::new(),
                bucket: None,
                condition: None,
            };
            Box::pin(self.exec_save_as_table(
                &DataFrame::new(self.clone(), plan),
                spec,
                krishiv_io::SaveMode::Append,
            ))
            .await
        })
    }
}
