// SPDX-License-Identifier: Apache-2.0
//! A table format registered on a session (ADR 0087): reads, writes and the refusals around it.

use std::sync::{Arc, atomic::Ordering};

use arrow_array::{Int64Array, RecordBatch};
use async_trait::async_trait;
use futures::executor::block_on;
use krishiv_common::{
    config::Config,
    error::{ErrorClass, KrishivError},
};
use krishiv_connector_sdk::Options;
use krishiv_exec::{
    Sink,
    connector::ConnectorTable,
    planner::{MemoryTable, TableCapabilities, TableProvider, WriteRequest},
};
use krishiv_plan::{ReadSource, analyzer::TableColumn};
use krishiv_session::{
    AllowAll, PathPrefixPolicy, Principal, PrincipalKind, Session,
    table_format::{TableFormat, TableFormatInputs, TableFormatReads, fields_columns},
};
use krishiv_types::batch::Batch;

use crate::connector_sdk::{Journal, SinkTable, schema};

#[derive(Debug)]
struct Mem(&'static str, Arc<Journal>);

#[derive(Debug)]
struct MemReads(TableFormatInputs, Arc<Journal>);

#[derive(Debug)]
struct MemTable(MemoryTable, ConnectorTable);

impl TableFormat for Mem {
    fn name(&self) -> &'static str {
        self.0
    }

    fn reads(&self, inputs: TableFormatInputs) -> Arc<dyn TableFormatReads> {
        Arc::new(MemReads(inputs, Arc::clone(&self.1)))
    }
}

#[async_trait]
impl TableFormatReads for MemReads {
    async fn columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError> {
        // Refuses a folder the session may not read.
        let ReadSource::Files { paths, options, .. } = source else {
            panic!("a read of paths: {source:?}");
        };
        self.0.located(paths, options, "Mem")?;
        fields_columns(&schema())
    }

    async fn target_columns(&self, _: &ReadSource) -> Result<Vec<TableColumn>, KrishivError> {
        fields_columns(&schema())
    }

    async fn open_scanned(
        &self,
        _: &ReadSource,
        _: &arrow_schema::SchemaRef,
    ) -> Result<(), KrishivError> {
        Ok(())
    }

    fn provider(&self, _: &ReadSource) -> Result<Arc<dyn TableProvider>, KrishivError> {
        let column = |v: [i64; 2]| Arc::new(Int64Array::from(v.to_vec()));
        let rows = RecordBatch::try_new(schema(), vec![column([1, 2]), column([2, 4])]).unwrap();
        Ok(Arc::new(MemTable(
            MemoryTable::new(schema(), vec![Batch::new(rows)]),
            ConnectorTable::new(
                "mem",
                Options::new(),
                Arc::new(SinkTable(Arc::clone(&self.1), true)),
            ),
        )))
    }

    fn read_only_provider(&self, _: &ReadSource) -> Result<Arc<dyn TableProvider>, KrishivError> {
        Ok(Arc::new(MemoryTable::new(schema(), Vec::new())))
    }
}

impl TableProvider for MemTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn krishiv_exec::ScanPushdown>> {
        self.0.scan()
    }

    fn capabilities(&self) -> TableCapabilities {
        self.1.capabilities()
    }

    fn writer(&self, request: &WriteRequest) -> krishiv_exec::Result<Arc<dyn Sink>> {
        self.1.writer(request)
    }
}

fn session(journal: &Arc<Journal>) -> Session {
    Session::builder()
        .table_format(Arc::new(Mem("mem", Arc::clone(journal))))
        .build()
        .unwrap()
}

fn rows(s: &Session, path: &str) -> Result<usize, KrishivError> {
    let frame = s.read().format("mem").load([path]);
    block_on(frame.collect()).map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
}

#[test]
fn a_registered_format_reads_and_appends() {
    let journal = Arc::new(Journal::default());
    let s = session(&journal);
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().to_str().unwrap();
    assert_eq!(rows(&s, path).unwrap(), 2);
    let frame = s.read().format("mem").load([path]);
    block_on(frame.write().format("mem").mode("append").save(path)).unwrap();
    assert_eq!(journal.rows.load(Ordering::SeqCst), 2);
}

#[test]
fn an_unregistered_name_is_not_a_format() {
    let folder = tempfile::tempdir().unwrap();
    let error = rows(&Session::new().unwrap(), folder.path().to_str().unwrap()).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::DataSourceNotFound,
        "{error}"
    );
}

#[test]
fn a_built_in_name_cannot_be_registered() {
    for name in ["delta", "Parquet"] {
        let error = Session::builder()
            .table_format(Arc::new(Mem(name, Arc::default())))
            .build()
            .unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{error}"
        );
    }
}

#[test]
fn a_server_reads_a_registered_format_only_under_its_allowed_folders() {
    let folder = tempfile::tempdir().unwrap();
    let elsewhere = tempfile::tempdir().unwrap();
    let path = folder.path().to_str().unwrap();
    for (root, allowed) in [(path, true), (elsewhere.path().to_str().unwrap(), false)] {
        let config = Config::from_pairs([("krishiv.io.local.allowedRoots", root)])
            .unwrap()
            .0;
        let policy = PathPrefixPolicy::from_config(&config, Arc::new(AllowAll)).unwrap();
        let s = Session::builder()
            .principal(Principal::new("reader", PrincipalKind::User))
            .access_policy(Arc::new(policy))
            .table_format(Arc::new(Mem("mem", Arc::default())))
            .build()
            .unwrap();
        let result = rows(&s, path);
        if allowed {
            assert_eq!(result.unwrap(), 2);
        } else {
            let error = result.unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivInsufficientPermissions,
                "{error}"
            );
        }
    }
}
