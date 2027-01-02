// SPDX-License-Identifier: Apache-2.0
//! Tests of [`super::mv_sink`] (design `0.4-M3-lake-mvs.md` §3.2) on a real table committed
//! by the in-memory [`Catalog`] of `sink_tests`: an append through `commit_append` commits
//! once with the mark and the source versions in its summary and reads back; a replay is a
//! `NoOp`; empty rows are `SkippedEmpty`; a foreign append after the checked version makes
//! the table not clean, and one after the head given to `append` fails the commit and
//! leaves no file; a non-main ref takes the commit and `main` stays; a table opened for
//! checks only refuses to write; a failed write leaves no file and no commit.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use iceberg::spec::{Operation, TableMetadata};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::mv_table::{
    ICEBERG_MV_SOURCE_VERSIONS, MvCommit, MvSink, SinkCommit, SinkMark, TableCheck, TableVersion,
    commit_append,
};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::commit::CommitTable;
use super::mv::{IcebergMvTable, head_id, version_at};
use super::provider_tests::{Env, env, ixn_schema};
use super::sink_tests::{
    Catalog, create, expected, parquet_files, range, read_back, required_id_schema, rows,
};
use super::table::IcebergTable;

const MV_REF: &str = "mv";

pub(super) fn own() -> SinkMark {
    SinkMark::new("0b6a3c1e-7e1d-4b55-9e83-3a9d5b0f6c11", "mv_out").unwrap()
}

pub(super) fn foreign() -> SinkMark {
    SinkMark::new("5f0e2d7c-1a2b-4c3d-8e9f-0a1b2c3d4e5f", "mv_out").unwrap()
}

/// The commit of `epoch` by `mark`, having read source `db.src` at version `v<epoch>`.
pub(super) fn commit(mark: SinkMark, epoch: u64) -> MvCommit {
    let sources = BTreeMap::from([("db.src".to_owned(), format!("v{epoch}"))]);
    MvCommit::new(mark, epoch, sources)
}

/// A table `t` of `schema`, as an MV table, and the catalog committing it.
pub(super) struct Fixture {
    pub(super) env: Env,
    pub(super) catalog: Arc<Catalog>,
    pub(super) pool: Arc<dyn MemoryPool>,
}

impl Fixture {
    pub(super) fn new(schema: iceberg::spec::Schema) -> Self {
        let env = env();
        // Both modes `merge-on-read`, as an MV table's must be (design §2.4).
        let props = [
            ("write.delete.mode", "merge-on-read"),
            ("write.merge.mode", "merge-on-read"),
        ];
        let table = create(&env, schema, false, &props);
        let catalog = Catalog::new(&table);
        let pool = TreePool::new(&MemoryConfig::default()).child("q", None);
        Self { env, catalog, pool }
    }

    /// The MV sink on `ref_name`.
    pub(super) fn sink(&self, ref_name: &str) -> IcebergMvTable {
        self.table()
            .mv_sink(ref_name, Arc::clone(&self.pool))
            .unwrap()
            .unwrap()
    }

    /// The MV sink on `ref_name`, charging `pool` instead of the fixture's.
    pub(super) fn sink_in(&self, ref_name: &str, pool: Arc<dyn MemoryPool>) -> IcebergMvTable {
        self.table().mv_sink(ref_name, pool).unwrap().unwrap()
    }

    pub(super) fn table(&self) -> IcebergTable {
        self.env
            .rt
            .block_on(IcebergTable::load(
                &self.env.reg,
                &self.catalog.location(),
                "db",
                "t",
            ))
            .unwrap()
            .with_committer(Arc::clone(&self.catalog) as Arc<dyn CommitTable>)
    }

    pub(super) fn uuid(&self) -> String {
        self.catalog.metadata().uuid().to_string()
    }

    /// The version at `ref_name` now.
    pub(super) fn head(&self, ref_name: &str) -> TableVersion {
        let m = self.catalog.metadata();
        let head = head_id(&m, ref_name).unwrap();
        version_at(&m, ref_name, head)
    }

    /// `sink.append` of `rows` by `commit` on the head of `sink`'s ref (no check).
    pub(super) fn append(
        &self,
        sink: &IcebergMvTable,
        commit: &MvCommit,
        rows: Vec<RecordBatch>,
    ) -> Result<TableVersion, KrishivError> {
        let head = self.head(&sink.ref_name);
        self.env.rt.block_on(sink.append(commit, "t", head, rows))
    }

    pub(super) fn commit_append(
        &self,
        sink: &IcebergMvTable,
        commit: &MvCommit,
        checked: TableVersion,
        rows: Vec<RecordBatch>,
    ) -> SinkCommit {
        let uuid = self.uuid();
        self.env
            .rt
            .block_on(commit_append(sink, commit, checked, &uuid, rows))
            .unwrap()
    }
}

pub(super) fn snapshot_of(v: &TableVersion) -> i64 {
    match v {
        TableVersion::Iceberg {
            snapshot_id: Some(id),
            ..
        } => *id,
        other => panic!("not an Iceberg snapshot: {other:?}"),
    }
}

/// The summary entry `key` of snapshot `id`, which must exist.
pub(super) fn summary(m: &TableMetadata, id: i64, key: &str) -> Option<String> {
    let snap = m.snapshot_by_id(id);
    assert!(snap.is_some(), "no snapshot {id}");
    snap?.summary().additional_properties.get(key).cloned()
}

/// Waits until a failed write's deletes, a detached task, bring the `.parquet` files under the
/// warehouse back to `want`, and returns the count. It returns as soon as they are gone; the two
/// minutes only end a wait for files that nobody deletes, so that the caller's assertion reports
/// the count instead of a test that hangs.
pub(super) fn files_settled_at(f: &Fixture, want: usize) -> usize {
    let start = std::time::Instant::now();
    loop {
        let files = parquet_files(&f.env, false).len();
        // Fewer than `want` is a deleted file of the table, which no wait brings back.
        if files <= want || start.elapsed() > Duration::from_secs(120) {
            return files;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn an_append_commits_once_with_the_mark_and_source_versions_and_reads_back() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let first = f
        .append(&sink, &commit(own(), 1), vec![range(0, 3)])
        .unwrap();

    let out = f.commit_append(&sink, &commit(own(), 2), first.clone(), vec![range(3, 5)]);
    let SinkCommit::Committed { version } = out else {
        panic!("not committed: {out:?}");
    };
    assert_eq!(version, f.head("main"));
    let m = f.catalog.metadata();
    let id = snapshot_of(&version);
    let snap = m.snapshot_by_id(id).unwrap();
    assert_eq!(snap.parent_snapshot_id(), Some(snapshot_of(&first)));
    assert_eq!(snap.summary().operation, Operation::Append);
    let [query, sink_id, epoch] = own().iceberg_summary(2);
    for (k, v) in [query, sink_id, epoch] {
        assert_eq!(summary(&m, id, k).as_deref(), Some(v.as_str()), "{k}");
    }
    assert_eq!(
        summary(&m, id, ICEBERG_MV_SOURCE_VERSIONS).as_deref(),
        Some(r#"{"db.src":"v2"}"#)
    );
    assert!(summary(&m, id, "krishiv.write-id").is_some());
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..5));
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_replay_is_a_noop_and_an_empty_group_is_skipped() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let first = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let SinkCommit::Committed { version } =
        f.commit_append(&sink, &commit(own(), 2), first.clone(), vec![range(2, 4)])
    else {
        panic!("not committed");
    };
    let snapshots = f.catalog.metadata().snapshots().count();

    // The same epoch again, and an older one: nothing written.
    for epoch in [2, 1] {
        assert_eq!(
            f.commit_append(
                &sink,
                &commit(own(), epoch),
                first.clone(),
                vec![range(9, 10)]
            ),
            SinkCommit::NoOp {
                version: version.clone()
            },
            "epoch {epoch}"
        );
    }
    // A new epoch with no rows: no commit.
    let empty = range(0, 0);
    assert_eq!(
        f.commit_append(&sink, &commit(own(), 3), version, vec![empty]),
        SinkCommit::SkippedEmpty
    );
    assert_eq!(f.catalog.metadata().snapshots().count(), snapshots);
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..4));
}

#[test]
fn a_foreign_append_after_the_checked_version_is_not_clean() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let first = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    let other = f.sink("main");
    let theirs = f
        .append(&other, &commit(foreign(), 1), vec![range(10, 11)])
        .unwrap();

    let out = f.commit_append(&sink, &commit(own(), 2), first, vec![range(2, 3)]);
    let SinkCommit::NotClean(TableCheck::ModifiedExternally {
        version, writer, ..
    }) = out
    else {
        panic!("not ModifiedExternally: {out:?}");
    };
    assert_eq!(version, theirs);
    assert_eq!(writer, Some(foreign()));
    assert_eq!(f.head("main"), theirs);
}

#[test]
fn a_foreign_append_after_the_head_fails_the_commit_and_leaves_no_file() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let head = f
        .append(&sink, &commit(own(), 1), vec![range(0, 2)])
        .unwrap();
    // Another writer lands between the check that read `head` and the append.
    let other = f.sink("main");
    let theirs = f
        .append(&other, &commit(foreign(), 1), vec![range(10, 11)])
        .unwrap();
    let files = parquet_files(&f.env, false).len();

    let err = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 2), "t", head, vec![range(2, 3)]))
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{err}"
    );
    assert_eq!(f.head("main"), theirs);
    assert_eq!(files_settled_at(&f, files), files);
    assert_eq!(f.pool.reserved(), 0);
}

#[test]
fn a_non_main_ref_takes_the_commit_and_main_stays() {
    let f = Fixture::new(ixn_schema());
    // The MV's branch starts on the empty table, then `main` moves on its own.
    let sink = f.sink(MV_REF);
    let first = f
        .append(&sink, &commit(own(), 1), vec![range(5, 6)])
        .unwrap();
    let main = f.sink("main");
    let on_main = f
        .append(&main, &commit(foreign(), 1), vec![range(0, 2)])
        .unwrap();
    let SinkCommit::Committed { version } =
        f.commit_append(&sink, &commit(own(), 2), first.clone(), vec![range(6, 8)])
    else {
        panic!("not committed");
    };
    let TableVersion::Iceberg { ref_name, .. } = &version else {
        panic!("{version:?}");
    };
    assert_eq!(ref_name, MV_REF);
    assert_eq!(version, f.head(MV_REF));
    assert_eq!(f.head("main"), on_main);
    let m = f.catalog.metadata();
    let id = snapshot_of(&version);
    assert_eq!(summary(&m, id, "krishiv.epoch").as_deref(), Some("2"));
    assert_eq!(
        m.snapshot_by_id(id).unwrap().parent_snapshot_id(),
        Some(snapshot_of(&first))
    );
    // `main` reads only its own rows.
    assert_eq!(read_back(&f.env, &f.catalog), expected(0..2));
}

#[test]
fn a_table_opened_for_checks_only_refuses_to_write() {
    let f = Fixture::new(ixn_schema());
    let checks = f.table().mv_table("main").unwrap();
    let head = f.head("main");
    let err = f
        .env
        .rt
        .block_on(checks.append(&commit(own(), 1), "t", head, vec![range(0, 1)]))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError, "{err}");
    assert!(parquet_files(&f.env, false).is_empty());
    assert_eq!(f.catalog.metadata().snapshots().count(), 0);
}

#[test]
fn an_append_checked_on_another_table_is_refused_before_any_file() {
    let f = Fixture::new(ixn_schema());
    let sink = f.sink("main");
    let mut head = f.head("main");
    let TableVersion::Iceberg { table_uuid, .. } = &mut head else {
        panic!("not an Iceberg version");
    };
    *table_uuid = "00000000-0000-0000-0000-000000000000".to_owned();
    let err = f
        .env
        .rt
        .block_on(sink.append(&commit(own(), 1), "t", head, vec![range(0, 1)]))
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivIcebergCommitConflict,
        "{err}"
    );
    assert!(parquet_files(&f.env, false).is_empty());
    assert_eq!(f.catalog.metadata().snapshots().count(), 0);
}

#[test]
fn a_failed_write_leaves_no_file_and_no_commit() {
    let f = Fixture::new(required_id_schema());
    let sink = f.sink("main");
    // A NULL in the required `id` column fails the write. An MV table's columns are nullable
    // (design §2.5; a required one fails `check` first), so the writer's internal error is
    // what a broken caller gets.
    // The first batch is valid, so its file is open (an upload started) when the second one
    // fails: the abort is what removes it.
    let err = f
        .append(
            &sink,
            &commit(own(), 1),
            vec![rows(&[Some(1), Some(2)]), rows(&[Some(3), None])],
        )
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError, "{err}");
    assert!(parquet_files(&f.env, true).is_empty());
    assert_eq!(f.catalog.metadata().snapshots().count(), 0);
    assert_eq!(f.pool.reserved(), 0);
}
