// SPDX-License-Identifier: Apache-2.0
//! An AUTO CDC flow stopped at each point where an epoch can be cut off, and started again: before
//! the first commit, between the commit of the auxiliary table and that of the target, and after
//! both but before the checkpoint (design `0.4-pipeline-cdc-checks` section 4.3). Each ends with the
//! tables of a run that was never stopped.
//!
//! A commit is made to fail by taking away the write permission of a table's log, so these tests
//! need a user that permissions apply to.

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray as _;
use arrow_schema::DataType as ArrowType;

use krishiv_common::names::quote_parts;
use krishiv_types::stream::SourceId;

use super::*;
use crate::pipeline_graph::{AutoCdcSpec, CdcExpr};

const TARGET: usize = 0;
const AUXILIARY: usize = 1;

/// A change: key `k`, sequence `s`, delete or upsert, payload `v`.
fn upsert(k: i64, s: i64, v: i64) -> i64 {
    k * 1000 + s * 100 + v
}

fn delete(k: i64, s: i64) -> i64 {
    k * 1000 + s * 100 + 10
}

fn cdc(scd_type: ScdType) -> Arc<CdcFlow> {
    let spec = AutoCdcSpec {
        source: "STREAM changes".to_owned(),
        keys: vec!["k".to_owned()],
        sequence_by: CdcExpr::Sql("s".to_owned()),
        delete_when: Some(CdcExpr::Sql("op = 1".to_owned())),
        columns: None,
        scd_type,
        track_history: None,
        case_sensitive: false,
    };
    let target = ["spark_catalog", "default", "t"].map(str::to_owned);
    Arc::new(CdcFlow::new(target.to_vec(), spec).unwrap())
}

fn columns(scd_type: ScdType) -> [String; 2] {
    const DATA: &str = "k BIGINT, s BIGINT, op BIGINT, v BIGINT";
    match scd_type {
        ScdType::Type1 => {
            let metadata =
                "__spark_autocdc_metadata STRUCT<deleteSequence: BIGINT, upsertSequence: BIGINT>";
            [DATA, "k BIGINT"].map(|columns| format!("{columns}, {metadata}"))
        }
        ScdType::Type2 => {
            let target = format!(
                "{DATA}, __START_AT BIGINT, __END_AT BIGINT, \
                 __spark_autocdc_metadata STRUCT<__RECORD_START_AT: BIGINT>"
            );
            let auxiliary = format!("{target}, __spark_autocdc_deleted_by_batch_id BIGINT");
            [target, auxiliary]
        }
    }
}

/// The folders of one flow, which outlive its servers, and the rows its source has been given.
struct Flows {
    scd_type: ScdType,
    checkpoint: tempfile::TempDir,
    tables: tempfile::TempDir,
    rows: Vec<i64>,
}

/// What the two tables hold: the target's rows, then the auxiliary table's.
type State = [Vec<String>; 2];

impl Flows {
    fn new(scd_type: ScdType) -> Self {
        Self {
            scd_type,
            checkpoint: tempfile::tempdir().unwrap(),
            tables: tempfile::tempdir().unwrap(),
            rows: Vec::new(),
        }
    }

    /// A new server over the same folders, with a source that holds `self.rows`.
    fn server(&self) -> Server {
        let server = Server::new();
        let source = MemorySource::new(SourceId(0), schema());
        for &row in &self.rows {
            add_to(&source, row);
        }
        server.fake.source.set(Arc::new(source)).unwrap();
        let flow = cdc(self.scd_type);
        create_cdc_tables(&server, &flow, self.tables.path(), &columns(self.scd_type));
        server
    }

    /// One triggered run of the flow on a server of its own.
    fn run(&self) -> Result<(), KrishivError> {
        run_on(&self.server(), self)
    }

    /// Adds `rows` and runs to the end of them.
    fn apply(&mut self, rows: &[i64]) {
        self.rows.extend_from_slice(rows);
        self.run().unwrap();
    }

    fn state(&self) -> State {
        let server = self.server();
        cdc(self.scd_type).tables().map(|table| {
            let query = format!(
                "SELECT to_json(struct(*), map('ignoreNullFields', 'false')) FROM {}",
                quote_parts(table)
            );
            let mut rows: Vec<String> = sql(&server, &query)
                .iter()
                .flat_map(|batch| {
                    let texts = arrow_cast::cast(batch.column(0), &ArrowType::Utf8).unwrap();
                    let texts = texts.as_string::<i32>().iter();
                    texts.map(|t| t.unwrap().to_owned()).collect::<Vec<_>>()
                })
                .collect();
            rows.sort();
            rows
        })
    }

    fn log(&self, table: usize) -> PathBuf {
        self.tables
            .path()
            .join(table.to_string())
            .join("_delta_log")
    }

    /// Runs with `rows` added, while no commit of `table` can be written. The run fails.
    fn run_without(&mut self, table: usize, rows: &[i64]) {
        self.rows.extend_from_slice(rows);
        let log = self.log(table);
        // The log takes its files while the server is set up, so it is closed after that.
        let server = self.server();
        set_mode(&log, 0o555);
        let failed = run_on(&server, self);
        set_mode(&log, 0o755);
        failed.unwrap_err();
    }
}

fn set_mode(folder: &Path, mode: u32) {
    let permissions = std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(folder, permissions).unwrap();
}

fn run_on(server: &Server, flows: &Flows) -> Result<(), KrishivError> {
    let mut flow = server.flow("f", &flows.checkpoint);
    flow.df = flow
        .df
        .select_expr([
            "a DIV 1000 AS k",
            "(a DIV 100) % 10 AS s",
            "(a DIV 10) % 10 AS op",
            "a % 10 AS v",
        ])
        .unwrap();
    flow.target = Target::AutoCdc(cdc(flows.scd_type));
    server.triggered(vec![flow])
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

fn first() -> Vec<i64> {
    vec![upsert(1, 1, 1), upsert(2, 1, 1)]
}

/// An update, a delete and a new key, so that the target changes, and a delete of a key without a
/// row, which both types keep in the auxiliary table.
fn second() -> Vec<i64> {
    vec![upsert(1, 2, 2), delete(2, 2), upsert(3, 2, 2), delete(4, 2)]
}

/// Changes of the same keys, for the epoch after.
fn third() -> Vec<i64> {
    vec![
        delete(1, 3),
        upsert(2, 3, 3),
        upsert(3, 3, 3),
        upsert(4, 3, 3),
    ]
}

/// The tables after the epochs `first`, `second` and, if given, `third`, never stopped.
fn unstopped(scd_type: ScdType, more: &[Vec<i64>]) -> State {
    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    flows.apply(&second());
    for rows in more {
        flows.apply(rows);
    }
    flows.state()
}

fn stopped_before_the_first_commit(scd_type: ScdType) {
    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    let before = flows.state();
    flows.run_without(AUXILIARY, &second());
    assert_eq!(flows.state(), before, "nothing was committed");
    flows.run().unwrap();
    assert_eq!(flows.state(), unstopped(scd_type, &[]));
}

/// Stopped between the commits; with `waiting`, more rows are there before the next start, and
/// they make an epoch of their own after the one that is applied again.
fn stopped_between_the_commits(scd_type: ScdType, waiting: bool) {
    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    let before = flows.state();
    flows.run_without(TARGET, &second());
    let half = flows.state();
    assert_eq!(half[TARGET], before[TARGET], "the target did not commit");
    assert_ne!(
        half[AUXILIARY], before[AUXILIARY],
        "the auxiliary table did"
    );
    let more = if waiting { vec![third()] } else { Vec::new() };
    flows.rows.extend(more.iter().flatten());
    flows.run().unwrap();
    assert_eq!(flows.state(), unstopped(scd_type, &more));
}

fn stopped_before_the_checkpoint(scd_type: ScdType) {
    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    flows.rows.extend(second());
    // The checkpoint as it was before the epoch: the tables are ahead of it.
    let kept = tempfile::tempdir().unwrap();
    copy(flows.checkpoint.path(), kept.path());
    flows.run().unwrap();
    let applied = flows.state();
    std::fs::remove_dir_all(flows.checkpoint.path()).unwrap();
    copy(kept.path(), flows.checkpoint.path());
    flows.run().unwrap();
    assert_eq!(flows.state(), applied, "applied again, nothing changes");
    assert_eq!(applied, unstopped(scd_type, &[]));
}

/// The rows of the stopped epoch come again in another order.
fn replayed_in_another_order(scd_type: ScdType, rows: &[i64]) {
    let mut whole = Flows::new(scd_type);
    whole.apply(&first());
    whole.apply(rows);

    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    let kept = flows.rows.len();
    flows.run_without(TARGET, rows);
    flows.rows[kept..].reverse();
    flows.run().unwrap();
    assert_eq!(flows.state(), whole.state());
}

/// Two upserts of one key and sequence.
fn equal_upserts() -> Vec<i64> {
    vec![upsert(1, 2, 2), upsert(1, 2, 3), delete(2, 2)]
}

/// An upsert and a delete of one key and sequence.
fn upsert_and_delete() -> Vec<i64> {
    vec![upsert(1, 2, 2), delete(1, 2), delete(2, 2)]
}

/// The checkpoint is gone and the tables are not: the next start is refused and leaves them, or
/// ends with the same tables. It must not apply an old batch id's mark to a new batch.
fn started_without_its_checkpoint(scd_type: ScdType) {
    let mut flows = Flows::new(scd_type);
    flows.apply(&first());
    flows.apply(&second());
    let before = flows.state();
    std::fs::remove_dir_all(flows.checkpoint.path()).unwrap();
    std::fs::create_dir(flows.checkpoint.path()).unwrap();
    // Refused or not, the tables stay as they are: the rows read again are all applied already.
    drop(flows.run());
    assert_eq!(flows.state(), before);
}

macro_rules! crashes {
    ($name:ident, $scd_type:expr) => {
        mod $name {
            use super::*;

            #[test]
            fn before_the_first_commit() {
                stopped_before_the_first_commit($scd_type);
            }

            #[test]
            fn between_the_commits() {
                stopped_between_the_commits($scd_type, false);
            }

            #[test]
            fn between_the_commits_with_the_next_epoch_waiting() {
                stopped_between_the_commits($scd_type, true);
            }

            #[test]
            fn before_the_checkpoint() {
                stopped_before_the_checkpoint($scd_type);
            }

            #[test]
            fn equal_upserts_replayed_in_another_order() {
                replayed_in_another_order($scd_type, &equal_upserts());
            }

            #[test]
            fn an_upsert_and_a_delete_replayed_in_another_order() {
                replayed_in_another_order($scd_type, &upsert_and_delete());
            }

            #[test]
            fn without_its_checkpoint() {
                started_without_its_checkpoint($scd_type);
            }
        }
    };
}

crashes!(type_1, ScdType::Type1);
crashes!(type_2, ScdType::Type2);
