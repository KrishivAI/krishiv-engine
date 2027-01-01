// SPDX-License-Identifier: Apache-2.0
//! A table format registered on a session (ADR 0087): reads, writes and the refusals around it.
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    clippy::unwrap_in_result,
    reason = "test code"
)]

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow_array::{Int64Array, RecordBatch};
use async_trait::async_trait;
use futures::executor::block_on;
use futures::future::BoxFuture;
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
use krishiv_plan::{
    ReadSource,
    analyzer::{AccessDecision, PolicyVersion, Privilege, RowColumnPolicy, Securable, TableColumn},
};
use krishiv_session::{
    AccessPolicy, AllowAll, PathPrefixPolicy, Principal, PrincipalKind, Session,
    table_format::{TableFormat, TableFormatInputs, TableFormatReads, fields_columns},
};
use krishiv_types::{DataType, batch::Batch};

use crate::connector_sdk::{Journal, SinkTable, schema};

#[derive(Debug)]
struct Mem(&'static str, Arc<Journal>);

#[derive(Debug)]
struct MemReads(TableFormatInputs, Arc<Journal>, &'static str);

#[derive(Debug)]
struct MemTable(MemoryTable, ConnectorTable);

impl TableFormat for Mem {
    fn name(&self) -> &'static str {
        self.0
    }

    fn reads(&self, inputs: TableFormatInputs) -> Arc<dyn TableFormatReads> {
        Arc::new(MemReads(inputs, Arc::clone(&self.1), self.0))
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
        if self.2 == CAPPED {
            return Ok(capped());
        }
        fields_columns(&schema())
    }

    async fn target_columns(&self, source: &ReadSource) -> Result<Vec<TableColumn>, KrishivError> {
        if self.2 == CAPPED {
            return Ok(capped());
        }
        self.columns(source).await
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

/// The format whose one column is a `VARCHAR(2)`.
const CAPPED: &str = "capped";

fn capped() -> Vec<TableColumn> {
    vec![TableColumn {
        name: "s".to_owned(),
        data_type: DataType::String,
        nullable: true,
        char_varchar: Some("varchar(2)".to_owned()),
    }]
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

/// Allows everything but `Manage`; with `filtered`, reads come back through a row filter.
struct Limited {
    filtered: bool,
}

impl AccessPolicy for Limited {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match privilege {
            Privilege::Manage => AccessDecision::Deny {
                reason: "no".to_owned(),
            },
            // The tables are filtered, the paths are not.
            Privilege::Select if self.filtered && !matches!(securable, Securable::Path(_)) => {
                AccessDecision::AllowWith(RowColumnPolicy::default())
            }
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// Reads a `mem` table and saves it, under `policy`: the refusal's class and the rows written.
fn save_under(policy: Limited, option: Option<&str>) -> (ErrorClass, usize) {
    let journal = Arc::new(Journal::default());
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(policy))
        .table_format(Arc::new(Mem("mem", Arc::clone(&journal))))
        .build()
        .unwrap();
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().to_str().unwrap();
    let mut write = s
        .read()
        .format("mem")
        .load([path])
        .write()
        .format("mem")
        .mode("append");
    if let Some(key) = option {
        write = write.option(key, "http://store.example");
    }
    let error = block_on(write.save(path)).unwrap_err();
    (error.error_class(), journal.rows.load(Ordering::SeqCst))
}

#[test]
fn a_save_with_a_server_scoped_option_needs_manage() {
    let policy = Limited { filtered: false };
    let got = save_under(policy, Some("fs.s3a.endpoint"));
    assert_eq!(got, (ErrorClass::KrishivInsufficientPermissions, 0));
}

#[test]
fn a_save_of_a_value_over_the_column_length_is_exceed_limit_length() {
    let columns = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "s",
        arrow_schema::DataType::Utf8,
        true,
    )]);
    let journal = Arc::new(Journal {
        columns: Some(Arc::new(columns)),
        ..Journal::default()
    });
    let s = Session::builder()
        .table_format(Arc::new(Mem(CAPPED, Arc::clone(&journal))))
        .build()
        .unwrap();
    let folder = tempfile::tempdir().unwrap();
    let long = block_on(s.sql("SELECT 'abc' AS s")).unwrap();
    let write = long.write().format(CAPPED).mode("append");
    let error = block_on(write.save(folder.path().to_str().unwrap())).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::ExceedLimitLength,
        "{error}"
    );
    assert_eq!(journal.rows.load(Ordering::SeqCst), 0);
}

#[test]
fn a_save_of_a_filtered_read_is_refused() {
    let journal = Arc::new(Journal::default());
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(Limited { filtered: true }))
        .table_format(Arc::new(Mem("mem", Arc::clone(&journal))))
        .build()
        .unwrap();
    let column = Arc::new(Int64Array::from(vec![1, 2]));
    let rows = RecordBatch::try_new(schema(), vec![Arc::clone(&column) as _, column]).unwrap();
    s.register_batches("t", schema(), vec![rows]).unwrap();
    let folder = tempfile::tempdir().unwrap();
    let read = block_on(s.sql("SELECT * FROM t")).unwrap();
    let write = read.write().format("mem").mode("append");
    let error = block_on(write.save(folder.path().to_str().unwrap())).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{error}"
    );
    assert_eq!(journal.rows.load(Ordering::SeqCst), 0);
}

/// Allows everything, and filters table reads from the check number `after` on.
struct Turning {
    after: usize,
    seen: Arc<AtomicUsize>,
}

impl AccessPolicy for Turning {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(if self.seen.load(Ordering::SeqCst) > self.after {
            2
        } else {
            1
        })
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let table_read = privilege == Privilege::Select && !matches!(securable, Securable::Path(_));
        let decision = if table_read && self.seen.fetch_add(1, Ordering::SeqCst) >= self.after {
            AccessDecision::AllowWith(RowColumnPolicy::default())
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn a_save_writes_nothing_when_a_row_filter_appears_during_it() {
    for after in 0..8 {
        let journal = Arc::new(Journal::default());
        let seen = Arc::new(AtomicUsize::new(0));
        let policy = Turning {
            after,
            seen: Arc::clone(&seen),
        };
        let s = Session::builder()
            .principal(Principal::new("ana", PrincipalKind::User))
            .access_policy(Arc::new(policy))
            .table_format(Arc::new(Mem("mem", Arc::clone(&journal))))
            .build()
            .unwrap();
        let column = Arc::new(Int64Array::from(vec![1, 2]));
        let rows = RecordBatch::try_new(schema(), vec![Arc::clone(&column) as _, column]).unwrap();
        s.register_batches("t", schema(), vec![rows]).unwrap();
        let folder = tempfile::tempdir().unwrap();
        let read = block_on(s.sql("SELECT * FROM t"));
        let saved = read.and_then(|read| {
            let write = read.write().format("mem").mode("append");
            block_on(write.save(folder.path().to_str().unwrap()))
        });
        if seen.load(Ordering::SeqCst) > after {
            assert_eq!(journal.rows.load(Ordering::SeqCst), 0, "{after}: {saved:?}");
        }
    }
}
