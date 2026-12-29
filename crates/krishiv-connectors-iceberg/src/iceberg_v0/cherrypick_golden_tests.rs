// SPDX-License-Identifier: Apache-2.0
//! The Spark 4.1.0 + Iceberg 1.12.0 goldens of `cherrypick_snapshot` and `publish_changes`
//! (`tests/fixtures/iceberg-1.12.0/cherrypick/`) replayed through Krishiv's procedures: each
//! scenario's table copied to a temporary warehouse at `/tmp/wh`, every `CALL` run in order, and
//! the result row or error text, the refs, the snapshots with their summaries and the rows of
//! `main` after it compared with Java's.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{SnapshotRetention, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use krishiv_plan::procedure::{ProcedureContext, ProcedureValue as V};
use krishiv_types::{DataType, StructField, StructType};
use serde_json::{Map, Value, json};

use super::commit::{CommitClock, CommitContext, CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::cow_tests::Over;
use super::maintenance::{ProcedureTables, cherrypick};
use super::procedure_golden_tests::{Hadoop, Ids, Tables, copy_dir, run_time_ms, split_top};
use super::provider_tests::{Env, env_in, provider_session, render, session};
use super::sink::io_clock;
use crate::plan::VersionSpec;

/// Summary keys that name the writing engine or its run.
const ENGINE_KEYS: [&str; 7] = [
    "app-id",
    "app-name",
    "engine-name",
    "engine-version",
    "iceberg-version",
    "krishiv.write-id",
    "spark.app.id",
];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/cherrypick")
}

fn wall_ms() -> i64 {
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    i64::try_from(since.unwrap().as_millis()).unwrap()
}

struct Replay {
    env: Arc<Env>,
    catalog: Arc<Hadoop>,
    tables: Arc<Tables>,
    ids: Ids,
}

impl Replay {
    fn open(scenario: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_owned();
        let base = root.join("tmp/wh/ns").join(scenario);
        copy_dir(&fixtures().join("before").join(scenario), &base);
        let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&root).unwrap());
        let env = Arc::new(env_in(dir, store, krishiv_io::IoConfig::default()));
        let catalog = Hadoop::open(&root, &format!("/tmp/wh/ns/{scenario}"));
        let tables = Arc::new(Tables {
            env: Arc::clone(&env),
            catalog: Arc::clone(&catalog),
            clock: Arc::new(TestClock {
                // iceberg-rust stamps a fast-forward with the wall clock, so a fixture's
                // older clock would put the next snapshot before it.
                now: AtomicI64::new(run_time_ms(&base).max(wall_ms())),
                waits: Mutex::new(Vec::new()),
                max_jitter: AtomicBool::new(false),
            }),
        });
        let mut ids = Ids::default();
        ids.learn(&catalog.metadata());
        Self {
            env,
            catalog,
            tables,
            ids,
        }
    }

    /// The result row of `sql` with its ids as labels, or the error's text.
    #[expect(
        clippy::unwrap_in_result,
        reason = "the Result is the procedure's answer under test; reading the call may panic"
    )]
    fn call(&mut self, sql: &str) -> Result<Value, String> {
        let body = sql.strip_prefix("CALL cat.system.").unwrap();
        let (name, args) = body.strip_suffix(')').unwrap().split_once('(').unwrap();
        let p = super::maintenance::procedure(name, Arc::clone(&self.tables) as _).unwrap();
        let params = p.parameters();
        let mut values = vec![V::Null; params.len()];
        for (i, arg) in split_top(args).iter().enumerate() {
            let (at, text) = match arg.split_once("=>") {
                Some((n, v)) => (
                    params.iter().position(|q| q.name == n.trim()).unwrap(),
                    v.trim(),
                ),
                None => (i, arg.trim()),
            };
            values[at] = if text == "NULL" {
                V::Null
            } else if text == "$n" {
                V::String("ns.t".to_owned())
            } else if let Some(s) = text.strip_prefix('\'') {
                V::String(s.strip_suffix('\'').unwrap().to_owned())
            } else if let Some(label) = text.strip_prefix('{') {
                V::Long(self.ids.id(label.strip_suffix('}').unwrap()).unwrap())
            } else {
                V::Long(text.parse().unwrap())
            };
        }
        let ctx = ProcedureContext::new("cat".to_owned(), None);
        let got = self.env.rt.block_on(p.call(&ctx, values));
        self.ids.learn(&self.catalog.metadata());
        match got {
            Ok(batch) => Ok(Value::Array(
                (0..batch.num_rows())
                    .map(|r| {
                        let cells = batch.columns().iter().map(|c| {
                            let id = super::provider_tests::cell(c.as_ref(), r);
                            self.ids.name(id.parse().unwrap())
                        });
                        Value::Array(cells.collect())
                    })
                    .collect(),
            )),
            Err(e) => Err(self.ids.text(&e.to_string())),
        }
    }

    fn table(&self) -> super::table::IcebergTable {
        self.env.rt.block_on(self.tables.open("ns.t")).unwrap()
    }

    /// The generator's `state`, without [`ENGINE_KEYS`].
    fn state(&self) -> Value {
        let m = self.catalog.metadata();
        let mut refs: Vec<Value> = Vec::new();
        for (name, r) in super::scan::snapshot_refs(&m).unwrap() {
            let kind = match r.retention {
                SnapshotRetention::Branch { .. } => "BRANCH",
                SnapshotRetention::Tag { .. } => "TAG",
            };
            refs.push(json!([name, kind, self.ids.name(r.snapshot_id)]));
        }
        refs.sort_by_key(ToString::to_string);
        let mut snaps: Vec<_> = m.snapshots().collect();
        snaps.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number()));
        let snaps: Vec<Value> = snaps
            .iter()
            .map(|s| {
                let summary: Map<String, Value> = s
                    .summary()
                    .additional_properties
                    .iter()
                    .filter(|(k, _)| !ENGINE_KEYS.contains(&k.as_str()))
                    .map(|(k, v)| (k.clone(), json!(self.ids.text(v))))
                    .collect();
                json!([
                    self.ids.name(s.snapshot_id()),
                    s.parent_snapshot_id().map(|p| self.ids.name(p)),
                    s.summary().operation.as_str(),
                    summary
                ])
            })
            .collect();
        let rows = if m.current_snapshot().is_some() {
            let p = self
                .env
                .provider(&self.table(), &VersionSpec::Current)
                .unwrap();
            let mut rows = provider_session(p).rows("SELECT * FROM t");
            rows.sort();
            rows
        } else {
            Vec::new()
        };
        json!({ "refs": refs, "snapshots": snaps, "rows": rows })
    }
}

/// The recorded state in [`Replay::state`]'s form.
fn expected(state: &Value) -> Value {
    let mut refs = state["refs"].as_array().unwrap().clone();
    refs.sort_by_key(ToString::to_string);
    let mut snaps = state["snapshots"].clone();
    for s in snaps.as_array_mut().unwrap() {
        s[3].as_object_mut()
            .unwrap()
            .retain(|k, _| !ENGINE_KEYS.contains(&k.as_str()));
    }
    let mut rows: Vec<String> = state["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let cells: Vec<&str> = r
                .as_array()
                .unwrap()
                .iter()
                .map(|v| match v.as_str().unwrap() {
                    "None" => "NULL",
                    v => v,
                })
                .collect();
            cells.join("|")
        })
        .collect();
    rows.sort();
    json!({ "refs": refs, "snapshots": snaps, "rows": rows })
}

fn compare(at: &str, got: &Value, want: &Value, report: &mut Vec<String>) {
    for key in ["refs", "snapshots", "rows"] {
        if got[key] != want[key] {
            report.push(format!("{at}: {key} {} (Java {})", got[key], want[key]));
        }
    }
}

/// Whether the connector answers `step`: a missing, extra or uncastable argument and an unknown
/// table are the session's errors.
fn reaches_the_connector(step: &Value) -> bool {
    step["error"]["class"].is_null() && !step["sql"].as_str().unwrap().contains("'ns.none'")
}

fn goldens() -> Map<String, Value> {
    let path = fixtures().join("cherrypick-spark-4.1.0.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    doc.as_object().unwrap().clone()
}

#[test]
fn cherry_picks_match_java() {
    let mut report = Vec::new();
    let (mut scenarios, mut steps) = (0, 0);
    for (scenario, doc) in &goldens() {
        if scenario == "row_lineage_rows" {
            continue;
        }
        scenarios += 1;
        let mut t = Replay::open(scenario);
        let before = expected(&doc["before"]);
        compare(
            &format!("{scenario} before"),
            &t.state(),
            &before,
            &mut report,
        );
        for step in doc["steps"].as_array().unwrap() {
            if !reaches_the_connector(step) {
                continue;
            }
            steps += 1;
            let sql = step["sql"].as_str().unwrap();
            let at = format!("{scenario}: {sql}");
            match (t.call(sql), step["error"]["message"].as_str()) {
                (Ok(got), None) if got == step["rows"] => {}
                (Err(got), Some(want)) if got.contains(want) => {}
                (got, _) => report.push(format!(
                    "{at}: {got:?} (Java {} {})",
                    step["rows"], step["error"]["message"]
                )),
            }
            compare(&at, &t.state(), &expected(&step["after"]), &mut report);
        }
    }
    assert!(report.is_empty(), "{}", report.join("\n"));
    assert_eq!((scenarios, steps), (15, 44));
}

/// The rows a cherry-picked append adds to a v3 table get new row ids, as Java's.
#[test]
fn a_picked_append_assigns_row_ids_as_java() {
    let goldens = goldens();
    let mut t = Replay::open("row_lineage");
    for step in goldens["row_lineage"]["steps"].as_array().unwrap() {
        t.call(step["sql"].as_str().unwrap()).unwrap();
    }
    let p = t.env.provider(&t.table(), &VersionSpec::Current).unwrap();
    let mut schema: Vec<StructField> = p.snapshot().schema.fields().to_vec();
    for name in ["_row_id", "_last_updated_sequence_number"] {
        schema.push(StructField::new(name, DataType::Long, true));
    }
    let scan = Arc::new(Over(p.lineage_scan().unwrap()));
    let got = render(
        &session(vec![("t", StructType::new(schema), scan)])
            .run("SELECT id, _row_id, _last_updated_sequence_number FROM t ORDER BY id")
            .unwrap(),
    );
    let want: Vec<String> = goldens["row_lineage_rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let cells: Vec<String> = r
                .as_array()
                .unwrap()
                .iter()
                .map(ToString::to_string)
                .collect();
            cells.join("|")
        })
        .collect();
    assert_eq!(got, want);
}

/// The catalog when another writer is faster: `first` is published before the first request.
struct Raced {
    on: Arc<Hadoop>,
    io: FileIO,
    clock: Arc<dyn CommitClock>,
    first: Mutex<Option<&'static str>>,
}

#[async_trait]
impl CommitTable for Raced {
    fn name(&self) -> String {
        self.on.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let first = self.first.lock().unwrap().take();
        if let Some(wap_id) = first {
            let cx = CommitContext {
                io: &self.io,
                clock: self.clock.as_ref(),
                max_metadata_bytes: 1 << 24,
            };
            cherrypick::publish(self.on.as_ref(), cx, wap_id)
                .await
                .unwrap();
        }
        self.on.commit(requirements, updates).await
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        self.on.load(all_snapshots).await
    }
}

/// `publish_changes(wap_id)` while another writer publishes `first`.
#[expect(
    clippy::unwrap_in_result,
    reason = "the Result is the procedure's answer under test; the set-up may panic"
)]
fn race(t: &Replay, wap_id: &str, first: &'static str) -> Result<(i64, i64), KrishivError> {
    let (_, io, clock) = t.table().maintenance_parts(io_clock).unwrap();
    let raced = Raced {
        on: Arc::clone(&t.catalog),
        io: io.clone(),
        clock: Arc::clone(&clock),
        first: Mutex::new(Some(first)),
    };
    let cx = CommitContext {
        io: &io,
        clock: clock.as_ref(),
        max_metadata_bytes: 1 << 24,
    };
    let got = t.env.rt.block_on(cherrypick::publish(&raced, cx, wap_id));
    assert!(raced.first.lock().unwrap().is_none(), "no request was sent");
    got
}

/// A pick that loses its race is checked again on the table as it is then: the snapshot the other
/// writer copied is refused, never copied a second time. Java's `CherryPickOperation.validate`
/// looks for that copy before it looks at the WAP id.
#[test]
fn a_wap_id_published_by_another_writer_first_is_refused() {
    let mut t = Replay::open("staged_appends");
    t.call("CALL cat.system.publish_changes($n, 'w1')").unwrap();
    let e = race(&t, "w2", "w2").unwrap_err().to_string();
    assert!(e.contains("already picked to create ancestor"), "{e}");
    // S1, the two staged ones and the other writer's copy.
    assert_eq!(t.catalog.metadata().snapshots().count(), 4);
}

/// A fast-forward whose branch moved becomes a copy on top of the other writer's snapshot.
#[test]
fn a_fast_forward_that_lost_its_race_is_copied() {
    let t = Replay::open("staged_appends");
    let (source, current) = race(&t, "w1", "w2").unwrap();
    assert_ne!(source, current);
    let m = t.catalog.metadata();
    assert_eq!(m.current_snapshot_id(), Some(current));
    let parent = m.current_snapshot().unwrap().parent_snapshot_id().unwrap();
    let other = m.snapshot_by_id(parent).unwrap();
    assert_eq!(other.summary().additional_properties["wap.id"], "w2");
}
