// SPDX-License-Identifier: Apache-2.0
//! Tests of writes to a branch (`IcebergTableProvider::open_branch`, design 0.4 branches and tags §4): the branch's
//! head moves and `main` stays; which names are refused; a branch the write makes, alone and beside another writer;
//! `DELETE` in both row-level modes; and which idempotency keys a retry finds after the refs moved (§4.1).

use std::ops::Range;
use std::sync::Arc;

use iceberg::TableUpdate;
use iceberg::spec::{Snapshot, TableMetadata};
use krishiv_common::config::Config;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{AutoRewrite, AutoRewritePlan, RowLevelOperation, TableProvider};
use krishiv_exec::testing::Batches;
use krishiv_plan::WriteBranchRequest;
use krishiv_types::batch::Batch;
use serde_json::json;

use super::append::{BRANCH_PROP, IDEMPOTENCY_KEY_PROP};
use super::commit::{CommitOutcome, CommitTable};
use super::cow_tests::Dml;
use super::provider::{IcebergTableProvider, WriteBranch};
use super::provider_tests::{Env, env, ixn_schema, provider_session, render};
use super::sink_tests::{
    Catalog, create, expected, input_schema, parquet_files, range, read_back, request, run,
};
use super::table::IcebergTable;
use crate::plan::{ReadDialect, VersionSpec};

fn existing(name: &str) -> WriteBranch {
    WriteBranch::Existing(name.to_owned())
}

fn or_new(name: &str) -> WriteBranch {
    WriteBranch::OrNew(name.to_owned())
}

fn open(
    env: &Env,
    catalog: &Arc<Catalog>,
    branch: &WriteBranch,
) -> Result<IcebergTableProvider, KrishivError> {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))?
        .with_committer(Arc::clone(catalog) as Arc<dyn CommitTable>);
    env.rt.block_on(IcebergTableProvider::open_branch(
        &table,
        branch,
        &Config::new(),
        4,
    ))
}

/// Appends the rows `ids` to `branch`, under the idempotency key `key`.
fn append(
    env: &Env,
    catalog: &Arc<Catalog>,
    branch: &WriteBranch,
    ids: Range<i64>,
    key: Option<&str>,
) {
    let p = open(env, catalog, branch).unwrap();
    append_to(env, &p, ids, key);
}

fn append_to(env: &Env, p: &IcebergTableProvider, ids: Range<i64>, key: Option<&str>) {
    let mut req = request(None);
    if let Some(key) = key {
        req.options
            .insert("krishiv.write.idempotencyKey".to_owned(), key.to_owned());
    }
    let sink = p.writer(&req).unwrap();
    let input = Batches::new(input_schema(), vec![Batch::new(range(ids.start, ids.end))]);
    let (out, pool, _runner) = run(env, sink, input, None);
    out.unwrap();
    assert_eq!(pool.reserved(), 0);
}

fn update(env: &Env, catalog: &Catalog, updates: Vec<TableUpdate>) {
    let out = env.rt.block_on(catalog.commit(vec![], updates));
    assert!(matches!(out, CommitOutcome::Committed(_)));
}

/// Points `name` at the snapshot `id`, as another writer does.
fn point(env: &Env, catalog: &Catalog, name: &str, kind: &str, id: i64) {
    let set = TableUpdate::SetSnapshotRef {
        ref_name: name.to_owned(),
        reference: serde_json::from_value(json!({"snapshot-id": id, "type": kind})).unwrap(),
    };
    update(env, catalog, vec![set]);
}

fn drop_ref(env: &Env, catalog: &Catalog, name: &str) {
    let ref_name = name.to_owned();
    update(
        env,
        catalog,
        vec![TableUpdate::RemoveSnapshotRef { ref_name }],
    );
}

fn head(m: &TableMetadata, name: &str) -> Option<Arc<Snapshot>> {
    m.snapshot_for_ref(name).cloned()
}

fn head_id(catalog: &Catalog, name: &str) -> i64 {
    head(&catalog.metadata(), name).unwrap().snapshot_id()
}

fn prop(s: &Snapshot, key: &str) -> Option<String> {
    s.summary().additional_properties.get(key).cloned()
}

fn snapshots(catalog: &Catalog) -> usize {
    catalog.metadata().snapshots().count()
}

/// The rows a read of the ref `name` returns.
fn read_ref(env: &Env, catalog: &Catalog, name: &str) -> Vec<String> {
    let table = env
        .rt
        .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
        .unwrap();
    let p = env
        .provider(&table, &VersionSpec::Ref(name.to_owned()))
        .unwrap();
    render(
        &provider_session(p)
            .run("SELECT id, x, name FROM t ORDER BY id")
            .unwrap(),
    )
}

/// A table with the rows 0..10 on `main`.
fn table(env: &Env) -> Arc<Catalog> {
    let catalog = Catalog::new(&create(env, ixn_schema(), false, &[]));
    append(env, &catalog, &existing("main"), 0..10, None);
    catalog
}

/// [`table`] with the branch `dev` at `main`'s head; and that head.
fn with_dev(env: &Env) -> (Arc<Catalog>, i64) {
    let catalog = table(env);
    let base = head_id(&catalog, "main");
    point(env, &catalog, "dev", "branch", base);
    (catalog, base)
}

#[test]
fn an_append_moves_only_its_branch() {
    let env = env();
    let (catalog, base) = with_dev(&env);
    append(&env, &catalog, &existing("dev"), 10..20, None);

    let m = catalog.metadata();
    assert_eq!(head(&m, "main").unwrap().snapshot_id(), base);
    assert_eq!(m.current_snapshot_id(), Some(base));
    let dev = head(&m, "dev").unwrap();
    assert_eq!(dev.parent_snapshot_id(), Some(base));
    assert_eq!(prop(&dev, BRANCH_PROP).as_deref(), Some("dev"));
    assert_eq!(read_back(&env, &catalog), expected(0..10));
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..20));

    // The next write builds on the branch's own head, and `main` goes its own way.
    append(&env, &catalog, &existing("dev"), 20..30, None);
    append(&env, &catalog, &existing("main"), 40..45, None);
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..30));
    assert_eq!(read_back(&env, &catalog), expected((0..10).chain(40..45)));
}

#[test]
fn main_by_name_is_the_table_itself() {
    let env = env();
    let catalog = table(&env);
    append(&env, &catalog, &or_new("main"), 10..20, None);
    assert_eq!(read_back(&env, &catalog), expected(0..20));
    let m = catalog.metadata();
    assert_eq!(prop(m.current_snapshot().unwrap(), BRANCH_PROP), None);
}

#[test]
fn an_absent_branch_and_a_tag_are_refused() {
    let env = env();
    let catalog = table(&env);
    let e = open(&env, &catalog, &existing("nope")).err().unwrap();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{e}"
    );
    assert!(
        e.to_string()
            .contains("Cannot use branch (does not exist): nope"),
        "{e}"
    );

    point(&env, &catalog, "v1", "tag", head_id(&catalog, "main"));
    for branch in [existing("v1"), or_new("v1")] {
        let e = open(&env, &catalog, &branch).err().unwrap();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
        assert!(
            e.to_string().contains(
                "v1 is a tag, not a branch. Tags cannot be targets for producing snapshots"
            ),
            "{e}"
        );
    }
    assert_eq!(snapshots(&catalog), 1);
}

#[test]
fn a_new_branch_starts_at_the_current_snapshot() {
    let env = env();
    let catalog = table(&env);
    let base = head_id(&catalog, "main");
    append(&env, &catalog, &or_new("dev"), 10..20, None);
    let dev = head(&catalog.metadata(), "dev").unwrap();
    assert_eq!(dev.parent_snapshot_id(), Some(base));
    assert_eq!(head_id(&catalog, "main"), base);
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..20));
    assert_eq!(read_back(&env, &catalog), expected(0..10));
}

#[test]
fn a_new_branch_of_an_empty_table_leaves_main_empty() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    append(&env, &catalog, &or_new("dev"), 0..5, None);
    let m = catalog.metadata();
    assert_eq!(head(&m, "dev").unwrap().parent_snapshot_id(), None);
    assert!(m.current_snapshot().is_none());
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..5));
    assert!(read_back(&env, &catalog).is_empty());
}

/// Another writer makes the branch, with rows of its own, after this write was planned: the commit finds the ref
/// and appends to it instead of replacing it.
#[test]
fn a_branch_made_meanwhile_is_appended_to() {
    let env = env();
    let catalog = table(&env);
    let planned = open(&env, &catalog, &or_new("dev")).unwrap();
    let before = catalog.state();
    append(&env, &catalog, &or_new("dev"), 50..55, None);
    let theirs = head_id(&catalog, "dev");
    let after = catalog.state();
    catalog.restore(before);
    meanwhile(&catalog, after);
    append_to(&env, &planned, 10..20, None);
    let dev = head(&catalog.metadata(), "dev").unwrap();
    assert_eq!(dev.parent_snapshot_id(), Some(theirs));
    assert_eq!(
        read_ref(&env, &catalog, "dev"),
        expected((0..20).chain(50..55))
    );
    assert_eq!(read_back(&env, &catalog), expected(0..10));
}

/// Another writer lands during the next commit: `catalog` takes the state `after`, once, before it answers the request.
fn meanwhile(catalog: &Arc<Catalog>, after: (TableMetadata, String)) {
    let (weak, after) = (Arc::downgrade(catalog), std::sync::Mutex::new(Some(after)));
    *catalog.observe.lock().unwrap() = Some(Box::new(move || {
        if let Some(s) = after.lock().unwrap().take() {
            weak.upgrade().unwrap().restore(s);
        }
    }));
}

/// As Java's `SnapshotUtil.latestSnapshot`: a branch that is still absent on a later attempt starts from the
/// snapshot that is current then.
#[test]
fn a_new_branch_starts_where_main_went_meanwhile() {
    let env = env();
    let catalog = table(&env);
    let planned = open(&env, &catalog, &or_new("dev")).unwrap();
    let before = catalog.state();
    append(&env, &catalog, &existing("main"), 50..55, None);
    let main = head_id(&catalog, "main");
    let after = catalog.state();
    catalog.restore(before);
    meanwhile(&catalog, after);
    append_to(&env, &planned, 10..20, None);
    let dev = head(&catalog.metadata(), "dev").unwrap();
    assert_eq!(dev.parent_snapshot_id(), Some(main));
    assert_eq!(head_id(&catalog, "main"), main);
    assert_eq!(
        read_ref(&env, &catalog, "dev"),
        expected((0..20).chain(50..55))
    );
    assert_eq!(read_back(&env, &catalog), expected((0..10).chain(50..55)));
}

#[test]
fn a_delete_changes_only_its_branch() {
    for mode in ["copy-on-write", "merge-on-read"] {
        let env = env();
        let props = [("write.delete.mode", mode)];
        let catalog = Catalog::new(&create(&env, ixn_schema(), false, &props));
        append(&env, &catalog, &existing("main"), 0..10, None);
        let base = head_id(&catalog, "main");
        point(&env, &catalog, "dev", "branch", base);
        append(&env, &catalog, &existing("dev"), 10..20, None);

        let p = open(&env, &catalog, &existing("dev")).unwrap();
        let dml = Dml::over(&env, &p, RowLevelOperation::Delete);
        // Rows of the file both branches share and of the branch's own.
        if mode == "copy-on-write" {
            dml.delete("id < 3 OR id = 15").unwrap();
        } else {
            dml.mor_delete("id < 3 OR id = 15").unwrap();
        }
        let dev = head(&catalog.metadata(), "dev").unwrap();
        assert_eq!(prop(&dev, BRANCH_PROP).as_deref(), Some("dev"), "{mode}");
        assert_eq!(
            read_ref(&env, &catalog, "dev"),
            expected((3..15).chain(16..20)),
            "{mode}"
        );
        assert_eq!(head_id(&catalog, "main"), base, "{mode}");
        assert_eq!(read_back(&env, &catalog), expected(0..10), "{mode}");
    }
}

/// Retries the keyed append of [`landed`] and asserts that it commits nothing and leaves no file.
fn retry_is_a_replay(env: &Env, catalog: &Arc<Catalog>) {
    let (count, files) = (snapshots(catalog), parquet_files(env, true).len());
    append(env, catalog, &or_new("dev"), 10..20, Some("job"));
    assert_eq!(snapshots(catalog), count);
    assert_eq!(parquet_files(env, true).len(), files);
}

/// [`with_dev`] after a write of 10..20 to `dev` under the key `job`.
fn landed(env: &Env) -> (Arc<Catalog>, i64) {
    let (catalog, base) = with_dev(env);
    append(env, &catalog, &existing("dev"), 10..20, Some("job"));
    let dev = head(&catalog.metadata(), "dev").unwrap();
    assert_eq!(prop(&dev, IDEMPOTENCY_KEY_PROP).as_deref(), Some("job"));
    (catalog, base)
}

#[test]
fn a_key_belongs_to_its_branch() {
    let env = env();
    let (catalog, base) = landed(&env);
    retry_is_a_replay(&env, &catalog);
    // The same key on `main` and on another branch is another write.
    append(&env, &catalog, &existing("main"), 20..25, Some("job"));
    assert_eq!(read_back(&env, &catalog), expected((0..10).chain(20..25)));
    point(&env, &catalog, "other", "branch", base);
    append(&env, &catalog, &existing("other"), 30..35, Some("job"));
    assert_eq!(
        read_ref(&env, &catalog, "other"),
        expected((0..10).chain(30..35))
    );
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..20));
}

#[test]
fn a_key_is_found_after_the_branch_was_rewound_or_made_again() {
    let env = env();
    let (catalog, base) = landed(&env);
    point(&env, &catalog, "dev", "branch", base);
    retry_is_a_replay(&env, &catalog);
    assert_eq!(head_id(&catalog, "dev"), base, "the rewind stands");

    drop_ref(&env, &catalog, "dev");
    retry_is_a_replay(&env, &catalog);
    assert!(head(&catalog.metadata(), "dev").is_none());

    point(&env, &catalog, "dev", "branch", base);
    retry_is_a_replay(&env, &catalog);
    assert_eq!(head_id(&catalog, "dev"), base);
}

/// `main` fast-forwarded to the branch holds the branch's keyed snapshot, which is still not a write to `main`.
#[test]
fn a_key_fast_forwarded_into_main_is_not_mains() {
    let env = env();
    let (catalog, _) = landed(&env);
    let dev = head_id(&catalog, "dev");
    point(&env, &catalog, "main", "branch", dev);
    append(&env, &catalog, &existing("main"), 20..25, Some("job"));
    assert_eq!(read_back(&env, &catalog), expected(0..25));
    retry_is_a_replay(&env, &catalog);
}

/// The key lives in the snapshot: once that is expired, a retry appends again (documented).
#[test]
fn a_key_goes_with_its_expired_snapshot() {
    let env = env();
    let (catalog, base) = landed(&env);
    let keyed = head_id(&catalog, "dev");
    point(&env, &catalog, "dev", "branch", base);
    let snapshot_ids = vec![keyed];
    update(
        &env,
        &catalog,
        vec![TableUpdate::RemoveSnapshots { snapshot_ids }],
    );
    append(&env, &catalog, &existing("dev"), 10..20, Some("job"));
    assert_ne!(head_id(&catalog, "dev"), base);
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(0..20));
}

#[test]
fn a_retried_delete_on_a_branch_is_a_replay() {
    let env = env();
    let (catalog, base) = with_dev(&env);
    let delete = |condition: &str| {
        let p = open(&env, &catalog, &existing("dev")).unwrap();
        let dml = Dml::over(&env, &p, RowLevelOperation::Delete).with_key("job");
        dml.delete(condition).unwrap();
    };
    delete("id < 3");
    let (count, first) = (snapshots(&catalog), head_id(&catalog, "dev"));
    // The rows of the first try are gone from the branch: this one still finds rows to rewrite.
    delete("id < 5");
    assert_eq!(snapshots(&catalog), count);
    assert_eq!(head_id(&catalog, "dev"), first);
    assert_eq!(read_ref(&env, &catalog, "dev"), expected(3..10));
    assert_eq!(head_id(&catalog, "main"), base);
}

#[test]
fn a_wap_branch_counts_only_where_the_table_enables_it() {
    let request = WriteBranchRequest {
        option: None,
        wap_branch: Some("audit".to_owned()),
        wap_id: None,
    };
    for (enabled, branch) in [("true", Some("audit")), ("false", None)] {
        let env = env();
        let props = [("write.wap.enabled", enabled)];
        let catalog = Catalog::new(&create(&env, ixn_schema(), false, &props));
        let location = catalog.location();
        let load = IcebergTable::load(&env.reg, &location, "db", "t");
        let table = env.rt.block_on(load).unwrap();
        for dialect in [ReadDialect::Legacy, ReadDialect::Current] {
            let chosen = table.write_branch(dialect, &request).unwrap();
            assert_eq!(chosen.as_deref(), branch, "{enabled} {dialect:?}");
        }
    }
}

/// A table opened at a branch is planned on the branch's files, and a rewrite commits to `main`:
/// there it would delete the rows the branch lacks.
#[test]
fn a_table_opened_at_a_branch_is_not_rewritten() {
    let env = env();
    let (catalog, base) = with_dev(&env);
    let p = open(&env, &catalog, &existing("dev")).unwrap();
    Dml::over(&env, &p, RowLevelOperation::Delete)
        .delete("id < 3")
        .unwrap();
    let dev = head_id(&catalog, "dev");
    assert_ne!(dev, base);

    let p = open(&env, &catalog, &existing("dev")).unwrap();
    let dml = Dml::over(&env, &p, RowLevelOperation::Delete);
    let plan = dml
        .table
        .plan_auto_rewrite(&AutoRewrite {
            target_file_size: 128 << 20,
            max_input_bytes: 1 << 30,
            snapshots: &[base, dev],
            first: &[],
            stopped: || None,
        })
        .unwrap();
    assert!(matches!(
        plan,
        AutoRewritePlan::Skipped { reason, unexpected: false } if reason.contains("branch")
    ));
    let e = dml
        .table
        .rewrite_batch(&std::collections::BTreeMap::new())
        .unwrap_err();
    assert!(e.to_string().contains("dev"), "{e}");
    assert_eq!(
        (head_id(&catalog, "main"), head_id(&catalog, "dev")),
        (base, dev)
    );
    assert_eq!(read_back(&env, &catalog), expected(0..10));
}
