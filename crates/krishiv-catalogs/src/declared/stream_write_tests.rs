// SPDX-License-Identifier: Apache-2.0
//! Streaming queries that write a declared Iceberg table (`writeStream` + `toTable`), over the loopback REST
//! catalog of `write_tests`: every row once through a refused commit, a lost answer and a restart, an older
//! deployment refused by the table, and the refusals of a start.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test helpers"
)]

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_connectors_iceberg::testing::write_table;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, Privilege, Securable,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::stream::StreamingQuery;
use krishiv_session::{DataFrame, Session};

use super::dml_tests::run;
use super::read_tests::{rows, session_under, session_with};
use super::write_tests::{Fault, LEASE_LOST, catalog, catalog_beside};
use crate::iceberg_rest::test_server::Server;

/// What the table holds before a query writes it.
const BEFORE: [(i64, &str); 3] = [(1, "a"), (2, "b"), (3, "c")];

/// Columns that fit the table, named and ordered as the source of the test wants them.
const FITTING: [&str; 2] = [
    "concat('n', value) AS name",
    "coalesce(value, 0L) + 100 AS id",
];

/// A session with the catalog `lake` on `server`, writable or not.
fn session(server: &Server, write: bool) -> Session {
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        (
            "krishiv.catalog.lake.option.write",
            if write { "true" } else { "false" },
        ),
    ];
    session_with(DeclMode::Embedded, &pairs, &[])
}

/// The first commit that fails ends the query: it is not repeated.
fn without_commit_retry(s: &Session) {
    let key = "krishiv.stream.sinkCommitRetryTimeout";
    s.conf().set(key, "0s").unwrap();
}

/// Five rows an epoch: `value` 0, 1, 2 and so on.
fn ticks(s: &Session) -> DataFrame {
    s.read_stream()
        .format("rate-micro-batch")
        .option("rowsPerBatch", "5")
        .load()
        .unwrap()
}

/// Starts `df` into `table` from the checkpoint location `at`.
fn start(
    df: &DataFrame,
    at: &Path,
    table: &str,
    options: &[(&str, &str)],
) -> Result<StreamingQuery, KrishivError> {
    let writer = df
        .write_stream()
        .option("checkpointLocation", at.to_str().unwrap())
        .options(options.iter().copied());
    block_on(writer.to_table(table))
}

/// The even values, as rows of the table.
fn evens(s: &Session) -> DataFrame {
    ticks(s)
        .filter_expr("value % 2 = 0")
        .unwrap()
        .select_expr(FITTING)
        .unwrap()
}

/// The rows a query added, once there are `n` or more.
fn added(s: &Session, query: Option<&StreamingQuery>, n: usize) -> Vec<(i64, String)> {
    added_to("lake.db.t", s, query, n)
}

/// [`added`], for the table `table`.
fn added_to(
    table: &str,
    s: &Session,
    query: Option<&StreamingQuery>,
    n: usize,
) -> Vec<(i64, String)> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut found = rows(s, &format!("SELECT id, name FROM {table}"));
        for (id, name) in BEFORE {
            let at = found.iter().position(|r| *r == (id, name.to_owned()));
            found.remove(at.expect("a row from before the query is gone"));
        }
        if found.len() >= n {
            return found;
        }
        if let Some(query) = query {
            assert!(query.is_active(), "{:?}", query.exception());
        }
        assert!(Instant::now() < deadline, "no {n} rows: {found:?}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// `found` is the first even values, each once and none left out.
fn assert_evens(found: &[(i64, String)]) {
    let expected: Vec<(i64, String)> = (0_i64..)
        .step_by(2)
        .take(found.len())
        .map(|v| (v + 100, format!("n{v}")))
        .collect();
    assert_eq!(found, expected);
}

/// The Parquet files below `dir`.
fn data_files(dir: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(data_files(&path));
        } else if path.extension().is_some_and(|e| e == "parquet") {
            found.insert(path);
        }
    }
    found
}

/// Waits for `query` to end with `STREAM_FAILED`, which quotes its cause: a text with `cause` in it.
fn assert_ended_by(query: &StreamingQuery, cause: &str) {
    let done = block_on(query.await_termination_timeout(Duration::from_secs(60)));
    let e = match done {
        Err(e) => e,
        Ok(ended) => panic!("ended: {ended}, without an error"),
    };
    assert_eq!(e.error_class().name(), "STREAM_FAILED", "{e}");
    assert!(e.to_string().contains(cause), "{e}");
}

#[test]
fn a_query_appends_its_filtered_and_projected_rows_once() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 8);
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
    let first = added(&s, None, 8);
    assert_evens(&first);

    // A restart goes on where the first run stopped.
    let s = session(&server, true);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), first.len() + 5);
    block_on(query.stop()).unwrap();
    assert_evens(&added(&s, None, first.len() + 5));
}

/// The files of an epoch are in the checkpoint before the table's commit. A run that ends between the two leaves
/// them, and the next run commits those same files.
#[test]
fn a_run_that_ends_between_prepare_and_commit_loses_and_repeats_nothing() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let before = data_files(lake.path());
    let (server, _state) = catalog(&table, &[Fault::Answer, Fault::RefusedWithClass]);
    let s = session(&server, true);
    without_commit_retry(&s);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    assert_ended_by(&query, LEASE_LOST);
    let committed = added(&s, None, 1);
    assert_evens(&committed);
    // The refused commit's files stay: the checkpoint names them.
    let staged: BTreeSet<PathBuf> = data_files(lake.path())
        .difference(&before)
        .cloned()
        .collect();
    assert!(staged.len() >= 2, "{staged:?}");

    let s = session(&server, true);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), committed.len() + 5);
    block_on(query.stop()).unwrap();
    assert_evens(&added(&s, None, committed.len() + 5));
    assert!(data_files(lake.path()).is_superset(&staged));
}

#[test]
fn a_commit_whose_answer_is_lost_is_not_repeated() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[Fault::LostAfterApply, Fault::LostAfterApply]);
    let s = session(&server, true);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 10);
    block_on(query.stop()).unwrap();
    assert_evens(&added(&s, None, 10));
}

/// A new checkpoint location knows no token; the table does, under the scope both deployments name.
#[test]
fn a_deployment_with_an_older_token_is_refused_by_the_table() {
    let lake = tempfile::tempdir().unwrap();
    let (newer, older) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let deployed = |token: &str| {
        let s = session(&server, true);
        s.conf().set("krishiv.stream.writerScope", "pipe").unwrap();
        s.conf().set("krishiv.stream.writerToken", token).unwrap();
        s
    };
    let s = deployed("5");
    let query = start(&evens(&s), newer.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 3);
    block_on(query.stop()).unwrap();
    let written = added(&s, None, 3);

    let s = deployed("4");
    let query = start(&evens(&s), older.path(), "lake.db.t", &[]).unwrap();
    assert_ended_by(
        &query,
        "it has the writer token 4, and the table has already seen 5",
    );
    assert_eq!(added(&s, None, 3), written);
}

/// The query's columns, the table, the writer's options and the error class.
type Refused = (
    &'static [&'static str],
    &'static str,
    &'static [(&'static str, &'static str)],
    &'static str,
);

#[test]
fn a_start_that_cannot_write_the_table_is_refused_and_writes_nothing() {
    const ID: &str = FITTING[1];
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let before = data_files(lake.path());
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let unsupported = "KRISHIV_UNSUPPORTED_FEATURE";
    let cases: [Refused; 9] = [
        (&FITTING, "lake.db.missing", &[], "TABLE_OR_VIEW_NOT_FOUND"),
        (&FITTING, "undeclared", &[], unsupported),
        (
            &[ID],
            "lake.db.t",
            &[],
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_FIND_DATA",
        ),
        (
            &[FITTING[0], ID, "value AS more"],
            "lake.db.t",
            &[],
            "INCOMPATIBLE_DATA_FOR_TABLE.EXTRA_COLUMNS",
        ),
        (
            &[ID, "value AS name"],
            "lake.db.t",
            &[],
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        ),
        // An int is not widened either.
        (
            &[FITTING[0], "coalesce(CAST(value AS INT), 0) AS id"],
            "lake.db.t",
            &[],
            "INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST",
        ),
        (
            &[FITTING[0], "nullif(value, 1L) AS id"],
            "lake.db.t",
            &[],
            unsupported,
        ),
        (
            &FITTING,
            "lake.db.t",
            &[("onLostCommitMark", "maybe")],
            unsupported,
        ),
        (
            &FITTING,
            "lake.db.t",
            &[("onincompatiblegroup", "commit")],
            unsupported,
        ),
    ];
    for (columns, name, options, class) in cases {
        let df = ticks(&s).select_expr(columns.iter().copied()).unwrap();
        let e = start(&df, checkpoint.path(), name, options)
            .err()
            .unwrap_or_else(|| panic!("{columns:?} into {name} with {options:?} started"));
        assert_eq!(e.error_class().name(), class, "{columns:?} {name}: {e}");
    }
    let read_only = session(&server, false);
    let e = start(&evens(&read_only), checkpoint.path(), "lake.db.t", &[])
        .err()
        .unwrap();
    // As a batch `INSERT` into it.
    assert_eq!(
        e.error_class().name(),
        "UNSUPPORTED_FEATURE.TABLE_OPERATION",
        "{e}"
    );
    assert_eq!(data_files(lake.path()), before);
    assert_eq!(std::fs::read_dir(checkpoint.path()).unwrap().count(), 0);
}

/// An aggregate's rows change each epoch: appended, they would stand beside the older ones.
#[test]
fn a_query_in_update_or_complete_mode_is_refused() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let before = data_files(lake.path());
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let counted = ticks(&s)
        .select_expr(["value % 2 AS id"])
        .unwrap()
        .group_by(["id"])
        .agg([krishiv_session::functions::expr("CAST(count(1) AS STRING) AS name").unwrap()]);
    for mode in ["update", "complete"] {
        let writer = counted
            .write_stream()
            .output_mode(mode)
            .option("checkpointLocation", checkpoint.path().to_str().unwrap());
        let Err(e) = block_on(writer.to_table("lake.db.t")) else {
            panic!("{mode} mode started");
        };
        let class = e.error_class().name();
        assert_eq!(class, "STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE", "{e}");
        assert!(e.to_string().contains(mode), "{e}");
    }
    assert_eq!(data_files(lake.path()), before);
    assert_eq!(std::fs::read_dir(checkpoint.path()).unwrap().count(), 0);
}

/// A table whose scans the catalog plans takes no stream. A query the catalog's takeover finds running ends, and
/// goes on where it stopped once the planning is the reader's again.
#[test]
fn a_table_whose_scans_the_catalog_plans_takes_no_stream() {
    const WHY: &str = "whose scans the catalog plans";
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, state) = catalog(&table, &[]);

    state.lock().unwrap().server_planned = true;
    let s = session(&server, true);
    let before = data_files(lake.path());
    let e = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap_err();
    assert!(e.to_string().contains(WHY), "{e}");
    assert_eq!(data_files(lake.path()), before);

    state.lock().unwrap().server_planned = false;
    let s = session(&server, true);
    without_commit_retry(&s);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 5);
    state.lock().unwrap().server_planned = true;
    assert_ended_by(&query, WHY);

    state.lock().unwrap().server_planned = false;
    let s = session(&server, true);
    let first = added(&s, None, 5);
    assert_evens(&first);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), first.len() + 5);
    block_on(query.stop()).unwrap();
    assert_evens(&added(&s, None, first.len() + 5));
}

#[test]
fn a_start_into_a_branch_is_refused_and_leaves_main_alone() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut table = write_table(lake.path()).unwrap();
    let head = table.metadata["current-snapshot-id"].clone();
    table.metadata["refs"] = serde_json::json!({
        "main": {"snapshot-id": head, "type": "branch"},
        "b": {"snapshot-id": head, "type": "branch"},
    });
    table.metadata["properties"]["write.wap.enabled"] = "true".into();
    let before = data_files(lake.path());
    let (server, _state) = catalog(&table, &[]);
    let s = session(&server, true);
    let df = evens(&s);
    let refused = |table: &str, options: &[(&str, &str)], why: &str| {
        let e = start(&df, checkpoint.path(), table, options).err().unwrap();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{table}: {e}"
        );
        assert!(e.to_string().contains(why), "{table}: {e}");
    };
    refused("lake.db.t.branch_b", &[], "the branch b");
    refused("lake.db.t", &[("Branch", "b")], "the option `branch`");
    run(&s, "SET spark.wap.branch=b").unwrap();
    refused("lake.db.t", &[], "spark.wap.branch");
    assert_eq!(data_files(lake.path()), before);
    assert_eq!(std::fs::read_dir(checkpoint.path()).unwrap().count(), 0);

    // Nor does a refused start stop the query that runs from its checkpoint.
    run(&s, "RESET spark.wap.branch").unwrap();
    let query = start(&df, checkpoint.path(), "lake.db.t", &[]).unwrap();
    added(&s, Some(&query), 3);
    refused("lake.db.t.branch_b", &[], "the branch b");
    let so_far = added(&s, None, 3).len();
    added(&s, Some(&query), so_far + 5);
    block_on(query.stop()).unwrap();
    assert!(query.exception().is_none());
}

/// Allows every read, and a write only to the tables whose full names it holds.
struct WriteOnly(Mutex<(u64, &'static [&'static str])>);

impl WriteOnly {
    fn allow(&self, names: &'static [&'static str]) {
        let mut held = self.0.lock().unwrap();
        *held = (held.0 + 1, names);
    }
}

impl AccessPolicy for WriteOnly {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(self.0.lock().unwrap().0)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> futures::future::BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = match securable {
            Securable::Table(t) if privilege == Privilege::Modify => {
                let name = format!("{}.{}.{}", t.catalog, t.namespace.join("."), t.name);
                !self.0.lock().unwrap().1.contains(&name.as_str())
            }
            _ => false,
        };
        Box::pin(async move {
            Ok(if denied {
                AccessDecision::Deny {
                    reason: "not the writable table".to_owned(),
                }
            } else {
                AccessDecision::Allow
            })
        })
    }
}

/// `t.branch_main` is the table `t` to a policy, at the start and for as long as the query runs.
#[test]
fn a_query_into_the_main_branch_by_name_keeps_asking_for_the_table() {
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog(&table, &[]);
    let policy = Arc::new(WriteOnly(Mutex::new((1, &["lake.db.t"]))));
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    let asked: Arc<dyn AccessPolicy> = Arc::<WriteOnly>::clone(&policy);
    let s = session_under(Some(asked), DeclMode::Embedded, &pairs, &[]);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.t.branch_main", &[]).unwrap();
    added(&s, Some(&query), 3);
    // Every change of the grants makes the next epoch ask again.
    policy.allow(&["lake.db.t"]);
    let so_far = added(&s, Some(&query), 3).len();
    added(&s, Some(&query), so_far + 5);
    policy.allow(&["lake.db.t.branch_main"]);
    assert_ended_by(
        &query,
        "lacks the MODIFY privilege on table `lake`.`db`.`t`.",
    );
}

/// `T.branch_main` is the table `T`, and the same name folded is a table of its own: the running
/// query asks for the two its start asked for, not for the base of the second.
#[test]
fn a_query_asks_again_for_what_each_spelling_of_its_table_stood_for() {
    const BOTH: [&str; 2] = ["lake.db.T", "lake.db.t.branch_main"];
    let (lake, checkpoint) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let table = write_table(lake.path()).unwrap();
    let (server, _state) = catalog_beside(
        &table,
        "/v1/namespaces/db/tables/T",
        "/v1/namespaces/db%1Ft/tables/branch_main",
    );
    let policy = Arc::new(WriteOnly(Mutex::new((1, &BOTH))));
    let pairs = [
        ("krishiv.catalog.lake.type", "iceberg-rest"),
        ("krishiv.catalog.lake.uri", server.base.as_str()),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    let asked: Arc<dyn AccessPolicy> = Arc::<WriteOnly>::clone(&policy);
    let s = session_under(Some(asked), DeclMode::Embedded, &pairs, &[]);
    let query = start(&evens(&s), checkpoint.path(), "lake.db.T.branch_main", &[]).unwrap();
    added_to(BOTH[0], &s, Some(&query), 3);
    policy.allow(&BOTH);
    let so_far = added_to(BOTH[0], &s, Some(&query), 3).len();
    added_to(BOTH[0], &s, Some(&query), so_far + 5);
    policy.allow(&["lake.db.T", "lake.db.t"]);
    assert_ended_by(
        &query,
        "lacks the MODIFY privilege on table `lake`.`db`.`t`.`branch_main`.",
    );
}
