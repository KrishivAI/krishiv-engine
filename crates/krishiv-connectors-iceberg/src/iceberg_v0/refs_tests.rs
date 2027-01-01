// SPDX-License-Identifier: Apache-2.0
//! Ref changes (`maintenance/refs.rs`) against the Spark + Iceberg 1.12.0 goldens of PR-I0
//! (`tests/fixtures/iceberg-1.12.0/refs-spark-*.json`): the `ddl` and `procs` groups replayed in
//! order over a table with the recorded snapshots, then the commit loop: races, the retry budget,
//! an unknown answer, a replaced table.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{
    Operation, Snapshot, SnapshotRetention, Summary, TableMetadata, TableMetadataBuilder,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::procedure::{ProcedureContext, ProcedureType, ProcedureValue};
use krishiv_plan::{Canonical, Pin, TableVersion};
use serde_json::{Value, json};

use super::commit::{CommitContext, CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::maintenance::refs::{
    CreateMode, Moved, RefChange, RefKind, Retention, ancestors_of, change_refs,
};
use super::procedure_golden_tests::serve;
use super::scan::snapshot_refs;
use super::table::IcebergMetadata;
use crate::plan::{TableSnapshot, VersionSpec};

const UUID: &str = "9c12d441-03fe-4693-9a96-a0705ddf69c1";

/// What a request meets before it is checked.
pub(super) enum Before {
    /// Another writer's ref updates land first.
    Other(Vec<TableUpdate>),
    /// The answer says nothing.
    Unknown,
    /// A conflict with a commit the table no longer shows.
    Refused,
    /// Another writer's updates land, then a conflict with them.
    RefusedAfter(Vec<TableUpdate>),
    /// Refused with a class: final.
    Classed,
    /// The request applies, but its duplicate is refused with a class.
    LandedClassed,
    /// The request applies, but its duplicate answers a conflict.
    Duplicated,
    /// Another table takes the name.
    Replaced,
    /// The request applies, its duplicate is refused with a class, and another table takes the
    /// name before the next load.
    LandedClassedThenReplaced,
}

pub(super) struct Memory {
    meta: Mutex<TableMetadata>,
    script: Mutex<VecDeque<Before>>,
    requests: Mutex<u32>,
    /// Every load after the first request fails.
    unreadable: bool,
    /// The manifest lists of the snapshots requests added.
    lists: Mutex<Vec<String>>,
    io: FileIO,
}

impl Memory {
    pub(super) fn new(meta: TableMetadata) -> Self {
        Self {
            meta: Mutex::new(meta),
            script: Mutex::default(),
            requests: Mutex::default(),
            unreadable: false,
            lists: Mutex::default(),
            io: FileIO::new_with_memory(),
        }
    }

    pub(super) fn then(self, before: Before) -> Self {
        self.script.lock().unwrap().push_back(before);
        self
    }

    pub(super) fn metadata(&self) -> TableMetadata {
        self.meta.lock().unwrap().clone()
    }

    /// Which of the sent manifest lists still exist.
    fn kept_lists(&self) -> Vec<bool> {
        self.lists
            .lock()
            .unwrap()
            .iter()
            .map(|l| futures::executor::block_on(self.io.exists(l)).unwrap())
            .collect()
    }

    pub(super) fn requests(&self) -> u32 {
        *self.requests.lock().unwrap()
    }
}

fn updated(meta: &TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
    let mut b = TableMetadataBuilder::new_from_metadata(meta.clone(), None);
    for u in updates {
        b = u.apply(b).unwrap();
    }
    b.build().unwrap().metadata
}

#[async_trait]
impl CommitTable for Memory {
    fn name(&self) -> String {
        "db.t".to_owned()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        *self.requests.lock().unwrap() += 1;
        for u in &updates {
            if let TableUpdate::AddSnapshot { snapshot } = u {
                let mut lists = self.lists.lock().unwrap();
                lists.push(snapshot.manifest_list().to_owned());
            }
        }
        let mut meta = self.meta.lock().unwrap();
        match self.script.lock().unwrap().pop_front() {
            None => {}
            Some(Before::Other(other)) => *meta = updated(&meta, other),
            Some(Before::Unknown) => return CommitOutcome::Unknown("a reset".to_owned()),
            Some(Before::Refused) => {
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
            Some(Before::RefusedAfter(other)) => {
                *meta = updated(&meta, other);
                return CommitOutcome::Conflict {
                    stale: false,
                    class: None,
                };
            }
            Some(Before::Classed) => {
                return CommitOutcome::Refused {
                    class: "KRISHIV_LEASE_LOST".to_owned(),
                    status: 403,
                };
            }
            Some(Before::LandedClassed) => {
                *meta = updated(&meta, updates);
                return CommitOutcome::Refused {
                    class: "KRISHIV_LEASE_LOST".to_owned(),
                    status: 403,
                };
            }
            Some(Before::LandedClassedThenReplaced) => {
                let mut json = serde_json::to_value(&*meta).unwrap();
                json["table-uuid"] = json!("00000000-0000-4000-8000-000000000001");
                *meta = serde_json::from_value(json).unwrap();
                return CommitOutcome::Refused {
                    class: "KRISHIV_LEASE_LOST".to_owned(),
                    status: 403,
                };
            }
            Some(Before::Duplicated) => {
                *meta = updated(&meta, updates);
                return CommitOutcome::Conflict {
                    stale: false,
                    class: None,
                };
            }
            Some(Before::Replaced) => {
                let mut json = serde_json::to_value(&*meta).unwrap();
                json["table-uuid"] = json!("00000000-0000-4000-8000-000000000001");
                *meta = serde_json::from_value(json).unwrap();
            }
        }
        if requirements.iter().any(|r| r.check(Some(&meta)).is_err()) {
            return CommitOutcome::Conflict {
                stale: false,
                class: None,
            };
        }
        *meta = updated(&meta, updates);
        CommitOutcome::Committed(Box::new(meta.clone()))
    }

    async fn load(&self, _all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        if self.unreadable && self.requests() > 0 {
            return Err(krishiv_common::error::InternalError {
                message: "the catalog is unreachable".to_owned(),
            }
            .into());
        }
        Ok(self.metadata())
    }
}

/// A table with snapshots `(id, parent)`, snapshot `n` made at `n * 1000` ms, and `refs`.
pub(super) fn table(snapshots: &[(i64, Option<i64>)], refs: Value) -> TableMetadata {
    let list: Vec<Value> = snapshots
        .iter()
        .map(|(id, parent)| {
            let mut s = json!({
                "snapshot-id": id,
                "sequence-number": id,
                "timestamp-ms": id * 1000,
                "manifest-list": format!("file:/wh/db/t/metadata/snap-{id}.avro"),
                "summary": {"operation": "append"},
                "schema-id": 0,
            });
            if let Some(p) = parent {
                s["parent-snapshot-id"] = json!(p);
            }
            s
        })
        .collect();
    let mut meta = json!({
        "format-version": 2,
        "table-uuid": UUID,
        "location": "file:/wh/db/t",
        "last-sequence-number": snapshots.len(),
        "last-updated-ms": 1000 * (snapshots.len() + 1),
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0, "fields": [
            {"id": 1, "name": "id", "required": false, "type": "long"}
        ]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "snapshots": list,
        "snapshot-log": [],
        "metadata-log": [],
        "refs": null,
    });
    meta["refs"] = refs;
    if let Some(id) = meta["refs"]["main"]["snapshot-id"].as_i64() {
        meta["current-snapshot-id"] = json!(id);
        // A real table's log ends at its current snapshot; removing a snapshot checks that.
        meta["snapshot-log"] = json!([{"snapshot-id": id, "timestamp-ms": id * 1000}]);
    }
    serde_json::from_value(meta).unwrap()
}

pub(super) fn branch(id: i64) -> Value {
    json!({"snapshot-id": id, "type": "branch"})
}

fn tag(id: i64) -> Value {
    json!({"snapshot-id": id, "type": "tag"})
}

fn run(on: &Memory, change: &RefChange) -> Result<Moved, KrishivError> {
    let clock = TestClock {
        now: AtomicI64::new(0),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let cx = CommitContext {
        io: &on.io,
        clock: &clock,
        max_metadata_bytes: 1 << 20,
    };
    futures::executor::block_on(change_refs(on, cx, change))
}

fn create(kind: RefKind, name: &str) -> RefChange {
    RefChange::Put {
        kind,
        name: name.to_owned(),
        mode: CreateMode::Create,
        snapshot_id: None,
        retention: Retention::default(),
    }
}

/// The message of `e` without its `[CLASS]` head and SQLSTATE tail.
fn text(e: &KrishivError) -> String {
    let s = e.to_string();
    let s = s.split_once("] ").map_or(s.as_str(), |(_, m)| m);
    s.split(" SQLSTATE").next().unwrap_or(s).to_owned()
}

/// `ALTER TABLE cat.db.t ..` of the goldens; `None` for text the grammar refuses.
fn parse_ddl(sql: &str) -> Option<RefChange> {
    let words: Vec<String> = sql
        .split_whitespace()
        .skip(3)
        .map(|w| w.trim_matches('`').to_owned())
        .collect();
    let mut w: VecDeque<&str> = words.iter().map(String::as_str).collect();
    fn eat(w: &mut VecDeque<&str>, expected: &[&str]) -> bool {
        let found = expected
            .iter()
            .enumerate()
            .all(|(i, e)| w.get(i) == Some(e));
        if found {
            w.drain(..expected.len());
        }
        found
    }
    let verb = w.pop_front()?;
    let or_replace = eat(&mut w, &["OR", "REPLACE"]);
    let kind = match w.pop_front()? {
        "BRANCH" => RefKind::Branch,
        "TAG" => RefKind::Tag,
        _ => return None,
    };
    if verb == "DROP" {
        let if_exists = eat(&mut w, &["IF", "EXISTS"]);
        return Some(RefChange::Drop {
            kind,
            name: w.pop_front()?.to_owned(),
            if_exists,
        });
    }
    let if_not_exists = eat(&mut w, &["IF", "NOT", "EXISTS"]);
    let name = w.pop_front()?.to_owned();
    let mode = match (verb, or_replace, if_not_exists) {
        ("REPLACE", ..) => CreateMode::Replace,
        (_, true, _) => CreateMode::CreateOrReplace,
        (_, _, true) => CreateMode::IfNotExists,
        _ => CreateMode::Create,
    };
    let snapshot_id = if eat(&mut w, &["AS", "OF", "VERSION"]) {
        Some(w.pop_front()?.parse().ok()?)
    } else {
        None
    };
    let ms = |n: i64, unit: &str| match unit {
        "DAYS" => Some(n * 86_400_000),
        "HOURS" => Some(n * 3_600_000),
        "MINUTES" => Some(n * 60_000),
        _ => None,
    };
    let mut retention = Retention::default();
    if eat(&mut w, &["RETAIN"]) {
        let n = w.pop_front()?.parse().ok()?;
        retention.max_ref_age_ms = Some(ms(n, w.pop_front()?)?);
    }
    if kind == RefKind::Branch && eat(&mut w, &["WITH", "SNAPSHOT", "RETENTION"]) {
        while let Some(n) = w.pop_front() {
            let n: i64 = n.parse().ok()?;
            match w.pop_front()? {
                "SNAPSHOTS" => retention.min_snapshots_to_keep = Some(i32::try_from(n).ok()?),
                unit => retention.max_snapshot_age_ms = Some(ms(n, unit)?),
            }
        }
    }
    w.is_empty().then_some(RefChange::Put {
        kind,
        name,
        mode,
        snapshot_id,
        retention,
    })
}

/// The arguments of a `CALL`: positional ones in order, named ones by name.
fn parse_call(sql: &str) -> (String, Vec<(Option<String>, String)>) {
    let (head, rest) = sql.split_once('(').unwrap();
    let args = rest
        .trim_end_matches(')')
        .split(", ")
        .map(|a| match a.split_once(" => ") {
            Some((n, v)) => (Some(n.to_owned()), v.trim_matches('\'').to_owned()),
            None => (None, a.trim_matches('\'').to_owned()),
        })
        .collect();
    (head.rsplit('.').next().unwrap().to_owned(), args)
}

/// `{S1}` is snapshot 1 and `{T1}` its time.
fn filled(text: &str) -> String {
    let mut s = text.to_owned();
    for n in 1..=9_i64 {
        s = s.replace(&format!("{{S{n}}}"), &n.to_string());
        s = s.replace(&format!("{{T{n}}}"), &(n * 1000).to_string());
    }
    s
}

fn groups(profile: &str) -> Vec<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/iceberg-1.12.0/refs-spark-{profile}.json"
    ));
    let doc: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    doc["groups"].as_array().unwrap().clone()
}

fn cases(profile: &str, group: &str) -> Vec<Value> {
    groups(profile)
        .into_iter()
        .find(|g| g["name"] == group)
        .unwrap()["cases"]
        .as_array()
        .unwrap()
        .clone()
}

/// The rows of `t.refs` as the goldens print them.
fn refs_rows(meta: &TableMetadata) -> Value {
    let mut refs: Vec<_> = snapshot_refs(meta).unwrap().into_iter().collect();
    refs.sort_by(|a, b| a.0.cmp(&b.0));
    refs.into_iter()
        .map(|(name, r)| match r.retention {
            SnapshotRetention::Branch {
                min_snapshots_to_keep,
                max_snapshot_age_ms,
                max_ref_age_ms,
            } => json!([
                name,
                "BRANCH",
                r.snapshot_id.to_string(),
                max_ref_age_ms,
                min_snapshots_to_keep,
                max_snapshot_age_ms
            ]),
            SnapshotRetention::Tag { max_ref_age_ms } => json!([
                name,
                "TAG",
                r.snapshot_id.to_string(),
                max_ref_age_ms,
                null,
                null
            ]),
        })
        .collect()
}

#[test]
fn ref_ddl_matches_spark_goldens() {
    for profile in ["3.5.7", "4.0.0", "4.1.0"] {
        let t = Memory::new(table(
            &[(1, None), (2, Some(1))],
            json!({"main": branch(2)}),
        ));
        let mut seen = 0;
        for case in cases(profile, "ddl") {
            let id = format!("{profile} {}", case["id"].as_str().unwrap());
            let Some(sql) = case["sql"].as_str().map(filled) else {
                continue;
            };
            if sql.contains(".refs ") {
                let expected: Value =
                    serde_json::from_str(&filled(&case["result"]["rows"].to_string())).unwrap();
                assert_eq!(refs_rows(&t.metadata()), expected, "{id}");
                seen += 1;
                continue;
            }
            if !sql.starts_with("ALTER TABLE cat.db.t ") {
                continue;
            }
            let Some(change) = parse_ddl(&sql) else {
                // The parser's refusals are checked in `krishiv-sql`.
                assert_eq!(
                    case["error"]["message"]
                        .as_str()
                        .map(|m| m.contains("== SQL ==")),
                    Some(true),
                    "{id}"
                );
                continue;
            };
            match (run(&t, &change), case["error"]["message"].as_str()) {
                (Ok(_), None) => {}
                (Err(e), Some(m)) => assert_eq!(text(&e), filled(m), "{id}"),
                (got, want) => panic!("{id}: {got:?}, Spark {want:?}"),
            }
            seen += 1;
        }
        assert!(seen >= 40, "{profile}: {seen} cases");
    }
}

/// A result as the goldens print it: ids and times are strings there.
fn printed(batch: &RecordBatch) -> (Value, Value) {
    let schema = batch
        .schema()
        .fields()
        .iter()
        .map(|f| {
            let t = match f.data_type() {
                DataType::Utf8 => "string",
                DataType::Int64 => "bigint",
                other => panic!("{other}"),
            };
            json!([f.name(), t, f.is_nullable()])
        })
        .collect();
    let rows = (0..batch.num_rows())
        .map(|r| {
            batch
                .columns()
                .iter()
                .map(|c| {
                    if c.is_null(r) {
                        Value::Null
                    } else if let Some(c) = c.as_any().downcast_ref::<Int64Array>() {
                        json!(c.value(r).to_string())
                    } else {
                        let c = c.as_any().downcast_ref::<StringArray>().unwrap();
                        json!(c.value(r))
                    }
                })
                .collect::<Value>()
        })
        .collect();
    (schema, rows)
}

/// The `procs` group through `Procedure::call`: argument order and names, result schema (names,
/// types, nullability), rows, error texts, and the refs each call leaves.
#[test]
fn snapshot_procedures_match_spark_goldens() {
    for profile in ["3.5.7", "4.0.0", "4.1.0"] {
        let meta = table(
            &[
                (1, None),
                (2, Some(1)),
                (3, Some(2)),
                (4, Some(3)),
                (5, Some(1)),
            ],
            json!({"main": branch(2), "b": branch(4), "side": branch(5), "x": tag(1)}),
        );
        let (env, catalog, tables) = serve(&serde_json::to_value(&meta).unwrap(), 10_000);
        let ctx = ProcedureContext::new("cat".to_owned(), None);
        let mut seen = 0;
        for case in cases(profile, "procs") {
            let name = case["id"].as_str().unwrap();
            // `cherrypick_snapshot` is PR-I4: what follows it in the recording stands on its
            // result.
            if name == "proc.cherrypick" {
                break;
            }
            let id = format!("{profile} {name}");
            let sql = filled(case["sql"].as_str().unwrap());
            let golden = |key: &str| -> Value {
                serde_json::from_str(&filled(&case["result"][key].to_string())).unwrap()
            };
            if sql.contains(".refs ") {
                assert_eq!(refs_rows(&catalog.metadata()), golden("rows"), "{id}");
                seen += 1;
                continue;
            }
            if !sql.starts_with("CALL ") {
                continue;
            }
            let (procedure, args) = parse_call(&sql);
            let p = super::maintenance::procedure(&procedure, Arc::clone(&tables)).unwrap();
            let parameters = p.parameters();
            let mut values = vec![ProcedureValue::Null; parameters.len()];
            for (i, (named, v)) in args.into_iter().enumerate() {
                let at = named.map_or(i, |n| parameters.iter().position(|q| q.name == n).unwrap());
                values[at] = match parameters[at].data_type {
                    ProcedureType::Long => ProcedureValue::Long(v.parse().unwrap()),
                    // The recorded time lies between snapshots 1 and 2; the other case's is 1 s.
                    ProcedureType::Timestamp if name.ends_with(".before") => {
                        ProcedureValue::TimestampMicros(1_000_000)
                    }
                    ProcedureType::Timestamp => ProcedureValue::TimestampMicros(1_500_000),
                    _ => ProcedureValue::String(v),
                };
            }
            match (
                env.rt.block_on(p.call(&ctx, values)),
                case["error"]["message"].as_str(),
            ) {
                (Ok(batch), None) => {
                    let (schema, rows) = printed(&batch);
                    assert_eq!(schema, golden("schema"), "{id}");
                    assert_eq!(rows, golden("rows"), "{id}");
                }
                (Err(e), Some(m)) => assert_eq!(text(&e), filled(m), "{id}"),
                (got, want) => panic!("{id}: {got:?}, Spark {want:?}"),
            }
            seen += 1;
        }
        assert!(seen >= 18, "{profile}: {seen} cases");
    }
}

fn snapshots_rows(meta: &TableMetadata) -> Value {
    meta.snapshots()
        .map(|s| {
            let operation = match s.summary().operation {
                Operation::Append => "append",
                _ => "another",
            };
            json!([
                s.snapshot_id().to_string(),
                s.parent_snapshot_id().map(|p| p.to_string()),
                operation
            ])
        })
        .collect()
}

/// The `empty` group: the first branch of a table without a snapshot is an empty append to it,
/// `main` stays without one, and tags are refused.
#[test]
fn refs_of_a_table_without_a_snapshot_match_spark_goldens() {
    for profile in ["3.5.7", "4.0.0", "4.1.0"] {
        let e = Memory::new(table(&[], json!({})));
        let e2 = Memory::new(table(&[], json!({})));
        let mut seen = 0;
        for case in cases(profile, "empty") {
            let id = format!("{profile} {}", case["id"].as_str().unwrap());
            let Some(sql) = case["sql"].as_str() else {
                continue;
            };
            let meta = e.metadata();
            let golden = || -> Value {
                let s1 = meta.snapshots().next().unwrap().snapshot_id().to_string();
                let rows = case["result"]["rows"].to_string().replace("{S1}", &s1);
                serde_json::from_str(&rows).unwrap()
            };
            if sql.contains("cat.db.e.snapshots") {
                assert_eq!(snapshots_rows(&meta), golden(), "{id}");
            } else if sql.contains("cat.db.e.refs") {
                assert_eq!(refs_rows(&meta), golden(), "{id}");
            } else if sql.starts_with("ALTER TABLE cat.db.e") {
                let on = if sql.contains("cat.db.e2 ") { &e2 } else { &e };
                let change = parse_ddl(sql).unwrap();
                match (run(on, &change), case["error"]["message"].as_str()) {
                    (Ok(_), None) => {}
                    // The test's table has another name.
                    (Err(e), Some(m)) => assert_eq!(text(&e), m.replace("db.e2", "db.t"), "{id}"),
                    (got, want) => panic!("{id}: {got:?}, Spark {want:?}"),
                }
            } else {
                continue;
            }
            seen += 1;
        }
        assert!(seen >= 5, "{profile}: {seen} cases");
        assert_eq!(e.metadata().current_snapshot_id(), None);
        assert_eq!(e.kept_lists(), [true]);
        assert_eq!(e2.requests(), 0);
    }
}

fn set(name: &str, reference: Value) -> TableUpdate {
    TableUpdate::SetSnapshotRef {
        ref_name: name.to_owned(),
        reference: serde_json::from_value(reference).unwrap(),
    }
}

fn two() -> TableMetadata {
    table(&[(1, None), (2, Some(1))], json!({"main": branch(2)}))
}

/// Goldens, group `race`: two branches of different names both land; of one name, the loser is
/// told the ref exists. `IF NOT EXISTS` was decided before the race, so it loses the same way.
#[test]
fn a_lost_race_is_applied_to_the_table_as_it_is_now() {
    let other = || Before::Other(vec![set("other", branch(1))]);
    let t = Memory::new(two()).then(other());
    run(&t, &create(RefKind::Branch, "mine")).unwrap();
    assert_eq!(t.requests(), 1);
    assert_eq!(snapshot_refs(&t.metadata()).unwrap().len(), 3);

    for mode in [CreateMode::Create, CreateMode::IfNotExists] {
        let t = Memory::new(two()).then(Before::Other(vec![set("same", branch(1))]));
        let mut change = create(RefKind::Branch, "same");
        if let RefChange::Put { mode: m, .. } = &mut change {
            *m = mode;
        }
        let e = run(&t, &change).unwrap_err();
        assert_eq!(text(&e), "Ref same already exists");
    }
}

/// The snapshot an omitted `AS OF VERSION` means is read once: a commit on `main` in between
/// does not move the new branch.
#[test]
fn a_retry_keeps_the_snapshot_first_read() {
    let mut meta = serde_json::to_value(two()).unwrap();
    meta["refs"]["b"] = branch(1);
    let t = Memory::new(serde_json::from_value(meta).unwrap()).then(Before::Other(vec![
        set("main", branch(1)),
        set(
            "b",
            json!({"snapshot-id": 2, "type": "branch", "max-ref-age-ms": 5}),
        ),
    ]));
    let mut change = create(RefKind::Branch, "b");
    if let RefChange::Put { mode, .. } = &mut change {
        *mode = CreateMode::Replace;
    }
    let moved = run(&t, &change).unwrap();
    assert_eq!((moved.before, moved.after), (Some(1), Some(2)));
    // The other writer's retention is kept: the change was applied to its ref.
    assert_eq!(
        refs_rows(&t.metadata())[0],
        json!(["b", "BRANCH", "2", 5, null, null])
    );
}

#[test]
fn the_retry_budget_ends_in_refs_commit_failed() {
    // `main` moves between snapshots 2 and 3 before each request.
    let mut t = Memory::new(table(
        &[(1, None), (2, Some(1)), (3, Some(2))],
        json!({"main": branch(2)}),
    ));
    for n in 0..6 {
        t = t.then(Before::Other(vec![set("main", branch(3 - n % 2))]));
    }
    let e = run(&t, &RefChange::SetCurrent { snapshot_id: 1 }).unwrap_err();
    // The first request and the default four retries.
    assert_eq!(t.requests(), 5);
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergRefsCommitFailed);
}

#[test]
fn an_unknown_answer_and_a_replaced_table_stop_the_change() {
    let t = Memory::new(two()).then(Before::Unknown);
    let e = run(&t, &create(RefKind::Tag, "x")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergRefsCommitStateUnknown
    );
    assert_eq!(t.requests(), 1);

    let t = Memory::new(two()).then(Before::Replaced);
    let e = run(&t, &create(RefKind::Tag, "x")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
    assert_eq!(t.requests(), 1);
}

#[test]
fn a_change_that_moves_nothing_sends_nothing() {
    let t = Memory::new(two());
    let moved = run(&t, &RefChange::SetCurrent { snapshot_id: 2 }).unwrap();
    assert_eq!((moved.before, moved.after), (Some(2), Some(2)));
    assert_eq!(t.requests(), 0);
}

#[test]
fn a_table_without_a_snapshot() {
    let t = Memory::new(table(&[], json!({})));
    let e = run(&t, &create(RefKind::Tag, "x")).unwrap_err();
    assert_eq!(
        text(&e),
        "Cannot complete create or replace tag operation on db.t, main has no snapshot"
    );
    assert_eq!(
        text(&ancestors_of(&t.metadata(), None).unwrap_err()),
        "Cannot find snapshot: -1"
    );

    // The retention clauses land in the same commit as the append.
    let mut change = create(RefKind::Branch, "b");
    if let RefChange::Put { retention, .. } = &mut change {
        retention.max_ref_age_ms = Some(7);
        retention.min_snapshots_to_keep = Some(2);
    }
    let moved = run(&t, &change).unwrap();
    assert_eq!(t.requests(), 1);
    let id = moved.after.unwrap().to_string();
    assert_eq!(
        refs_rows(&t.metadata()),
        json!([["b", "BRANCH", id, 7, 2, null]])
    );

    // A refused clause writes nothing.
    let t = Memory::new(table(&[], json!({})));
    if let RefChange::Put { retention, .. } = &mut change {
        retention.min_snapshots_to_keep = Some(0);
    }
    let e = run(&t, &change).unwrap_err();
    assert_eq!(text(&e), "Min snapshots to keep must be greater than 0");
    assert_eq!(t.requests(), 0);
}

/// A snapshot another writer commits first.
fn foreign(id: i64, on: &str) -> Before {
    let snapshot = Snapshot::builder()
        .with_snapshot_id(id)
        .with_sequence_number(1)
        .with_timestamp_ms(1500)
        .with_manifest_list(format!("file:/wh/db/t/metadata/snap-{id}.avro"))
        .with_schema_id(0)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    Before::Other(vec![
        TableUpdate::AddSnapshot { snapshot },
        set(on, branch(id)),
    ])
}

/// The empty append's races: the manifest list of an attempt that did not apply is deleted, one
/// that applied or may have applied is kept.
#[test]
fn a_raced_empty_branch_keeps_only_the_list_that_landed() {
    let empty = || Memory::new(table(&[], json!({})));
    let change = create(RefKind::Branch, "b");

    // Another writer makes the same branch: refused, and its branch is left as it is.
    let t = empty().then(foreign(9, "b"));
    let e = run(&t, &change).unwrap_err();
    assert_eq!(text(&e), "Ref b already exists");
    assert_eq!(t.kept_lists(), [false]);
    assert_eq!(refs_rows(&t.metadata())[0][2], "9");

    // The request applied although its answer was a conflict.
    let t = empty().then(Before::Duplicated);
    let moved = run(&t, &change).unwrap();
    assert_eq!(t.requests(), 1);
    assert_eq!(t.kept_lists(), [true]);
    let id = moved.after.unwrap().to_string();
    assert_eq!(refs_rows(&t.metadata())[0][2], json!(id));

    let t = empty().then(Before::Unknown);
    let e = run(&t, &change).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergRefsCommitStateUnknown
    );
    assert_eq!(t.kept_lists(), [true]);

    let t = empty().then(Before::Replaced);
    let e = run(&t, &change).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
    // The first table may still reference the list under another name.
    assert_eq!(t.kept_lists(), [true]);
}

/// Conflicts until the budget runs out delete every attempt's list; one that clears leaves the
/// last attempt's only.
#[test]
fn a_retried_empty_branch_writes_a_list_per_attempt() {
    let t = Memory::new(table(&[], json!({}))).then(Before::Refused);
    run(&t, &create(RefKind::Branch, "b")).unwrap();
    assert_eq!(t.requests(), 2);
    assert_eq!(t.kept_lists(), [false, true]);

    let mut t = Memory::new(table(&[], json!({})));
    for _ in 0..5 {
        t = t.then(Before::Refused);
    }
    let e = run(&t, &create(RefKind::Branch, "b")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergRefsCommitFailed);
    assert_eq!(t.kept_lists(), [false; 5]);
    assert_eq!(refs_rows(&t.metadata()), json!([]));
}

/// Snapshot 1 written with schema 0, snapshot 2 with schema 1, and schema 2 current without a commit; branch `b`
/// and tag `x` at snapshot 1, tag `main_copy` at snapshot 2.
fn evolved() -> IcebergMetadata {
    let refs = json!({"main": branch(2), "b": branch(1), "x": tag(1), "main_copy": tag(2)});
    let mut meta = serde_json::to_value(table(&[(1, None), (2, Some(1))], refs)).unwrap();
    let schema = |id: i32| {
        let mut fields = vec![json!({"id": 1, "name": "id", "required": false, "type": "long"})];
        for n in 0..id {
            fields.push(
                json!({"id": n + 2, "name": format!("c{n}"), "required": false, "type": "long"}),
            );
        }
        json!({"type": "struct", "schema-id": id, "fields": fields})
    };
    meta["schemas"] = json!([schema(0), schema(1), schema(2)]);
    meta["current-schema-id"] = json!(2);
    meta["last-column-id"] = json!(3);
    for s in meta["snapshots"].as_array_mut().unwrap() {
        s["schema-id"] = json!(s["snapshot-id"].as_i64().unwrap() - 1);
    }
    meta["snapshot-log"] = json!([
        {"snapshot-id": 1, "timestamp-ms": 1000},
        {"snapshot-id": 2, "timestamp-ms": 2000},
    ]);
    IcebergMetadata::from_json(meta).unwrap()
}

/// The pin names a schema only when it is not the snapshot's own, so equal states are equal pins.
#[test]
fn a_read_is_named_and_pinned_by_what_it_selects() {
    let meta = evolved();
    let at = |snapshot_id, schema_id| VersionSpec::IdWithSchema {
        snapshot_id,
        schema_id,
    };
    let on = |name: &str| Canonical::Branch(name.to_owned());
    for (version, canonical, id, schema_id) in [
        (VersionSpec::Current, Canonical::Current, 2, Some(2)),
        (
            VersionSpec::Branch("main".into()),
            Canonical::Current,
            2,
            Some(2),
        ),
        (VersionSpec::Branch("b".into()), on("b"), 1, Some(2)),
        (VersionSpec::Ref("b".into()), on("b"), 1, Some(2)),
        (
            VersionSpec::Ref("main".into()),
            Canonical::Current,
            2,
            Some(2),
        ),
        (
            VersionSpec::Ref("x".into()),
            Canonical::Snapshot(1),
            1,
            None,
        ),
        (
            VersionSpec::Ref("main_copy".into()),
            Canonical::Snapshot(2),
            2,
            None,
        ),
        (VersionSpec::Id(1), Canonical::Snapshot(1), 1, None),
        (VersionSpec::Id(2), Canonical::Snapshot(2), 2, None),
        (at(1, 0), Canonical::Snapshot(1), 1, None),
        (at(1, 2), Canonical::Snapshot(1), 1, Some(2)),
        (
            VersionSpec::TimestampMicros(1_500_000),
            Canonical::Snapshot(1),
            1,
            None,
        ),
    ] {
        let read = meta.resolve_read(&version).unwrap();
        assert_eq!(read.canonical, canonical, "{version:?}");
        let pin = Pin {
            version: TableVersion(id),
            schema_id,
        };
        assert_eq!(read.pin, Some(pin), "{version:?}");
        assert_eq!(read.snapshot.snapshot_id, Some(id), "{version:?}");
    }
}

/// Reading a pin again gives the state it was taken from.
#[test]
fn a_pin_reads_the_same_state_again() {
    let meta = evolved();
    for version in [
        VersionSpec::Current,
        VersionSpec::Branch("b".into()),
        VersionSpec::Id(1),
    ] {
        let first = meta.resolve_read(&version).unwrap();
        let pin = first.pin.unwrap();
        let again = match pin.schema_id {
            Some(schema_id) => VersionSpec::IdWithSchema {
                snapshot_id: pin.version.0,
                schema_id,
            },
            None => VersionSpec::Id(pin.version.0),
        };
        let second = meta.resolve_read(&again).unwrap();
        assert_eq!(second.pin, Some(pin), "{version:?}");
        assert_eq!(
            second.snapshot.schema_id, first.snapshot.schema_id,
            "{version:?}"
        );
    }
}

/// A planning request names columns as the snapshot's own schema does, for a read and for the pin a query
/// keeps of it, whatever schema the read has.
#[test]
fn a_planning_request_uses_the_names_of_the_snapshots_schema() {
    let evolved = evolved();
    // `c0` is called `was_c0` in the schema of snapshot 2, and `c1` is not in it.
    let mut renamed = serde_json::to_value(evolved.document()).unwrap();
    let schemas = renamed["schemas"].as_array_mut().unwrap();
    let written = schemas.iter_mut().find(|s| s["schema-id"] == json!(1));
    let c0 = &mut written.unwrap()["fields"][1]["name"];
    assert_eq!(*c0, json!("c0"));
    *c0 = json!("was_c0");
    let renamed = IcebergMetadata::from_json(renamed).unwrap();
    let sent = |meta: &IcebergMetadata, version: &VersionSpec, column: &str| {
        let read = meta.resolve_read(version).unwrap();
        let of = |snapshot: &TableSnapshot| {
            let column = krishiv_io::ColumnPath::new(column);
            let filter = krishiv_io::PushdownExpr::IsNotNull(column.clone());
            let request = meta
                .plan_request(snapshot)
                .with_filters(snapshot, &[filter])
                .with_columns(&[column]);
            format!("{request:?} {:?}", request.filter_text())
        };
        let text = of(&read.snapshot);
        let pinned = meta.snapshot(&read.version()).unwrap();
        assert_eq!(of(&pinned), text, "{version:?} pinned");
        text
    };
    let current = VersionSpec::Current;
    let text = sent(&evolved, &current, "c0");
    assert!(text.contains("use_snapshot_schema: true"), "{text}");
    assert!(text.contains(r#"select: Some(["c0"])"#), "{text}");
    assert!(text.contains("not-null"), "{text}");
    let text = sent(&renamed, &current, "c0");
    assert!(text.contains(r#"select: Some(["was_c0"])"#), "{text}");
    assert!(text.contains(r#"\"term\":\"was_c0\""#), "{text}");
    // A column the snapshot does not have names nothing.
    for (meta, version, column) in [
        (&evolved, current, "c1"),
        (&evolved, VersionSpec::Branch("b".to_owned()), "c0"),
    ] {
        let text = sent(meta, &version, column);
        assert!(text.contains("filtered: false, select: None"), "{text}");
    }
}

/// Without a recorded schema the catalog's names are not known, so nothing is named.
#[test]
fn a_snapshot_without_a_schema_is_asked_for_whole() {
    let mut meta = serde_json::to_value(evolved().document()).unwrap();
    for s in meta["snapshots"].as_array_mut().unwrap() {
        s.as_object_mut().unwrap().remove("schema-id");
    }
    let empty = serde_json::to_value(table(&[], json!({}))).unwrap();
    for meta in [meta, empty] {
        let meta = IcebergMetadata::from_json(meta).unwrap();
        let read = meta.snapshot(&VersionSpec::Current).unwrap();
        let request = meta
            .plan_request(&read)
            .with_columns(&[krishiv_io::ColumnPath::new("id")]);
        assert!(
            format!("{request:?}").contains("use_snapshot_schema: false"),
            "{request:?}"
        );
        assert!(
            format!("{request:?}").contains("select: None"),
            "{request:?}"
        );
    }
}

/// A table without a snapshot has nothing to pin, and `main` of it is the table; a missing branch is an error.
#[test]
fn an_empty_table_is_read_unpinned() {
    let empty = serde_json::to_value(table(&[], json!({}))).unwrap();
    let empty = IcebergMetadata::from_json(empty).unwrap();
    for version in [VersionSpec::Current, VersionSpec::Branch("main".into())] {
        let read = empty.resolve_read(&version).unwrap();
        assert_eq!(read.canonical, Canonical::Current, "{version:?}");
        assert_eq!(read.pin, None, "{version:?}");
    }
    for meta in [empty, evolved()] {
        let e = meta.resolve_read(&VersionSpec::Branch("none".into()));
        let e = e.err().unwrap();
        assert!(
            e.to_string()
                .contains("Cannot use branch (does not exist): none"),
            "{e}"
        );
    }
}

/// A classed refusal may answer a duplicate of a request that applied: the table is read before
/// the snapshot's files go, and they stay when it cannot be read.
#[test]
fn a_classed_refusal_keeps_the_files_of_a_branch_that_may_have_landed() {
    let change = create(RefKind::Branch, "b");
    let t = Memory::new(table(&[], json!({}))).then(Before::LandedClassed);
    let moved = run(&t, &change).unwrap();
    assert_eq!(t.requests(), 1);
    assert_eq!(t.kept_lists(), [true]);
    let id = moved.after.unwrap().to_string();
    assert_eq!(refs_rows(&t.metadata())[0][2], json!(id));

    for before in [Before::LandedClassed, Before::Classed] {
        let mut t = Memory::new(table(&[], json!({}))).then(before);
        t.unreadable = true;
        let e = run(&t, &change).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergRefsCommitStateUnknown
        );
        let text = e.to_string();
        assert!(
            text.contains("KRISHIV_LEASE_LOST") && text.contains("unreachable"),
            "{e}"
        );
        assert_eq!(t.requests(), 1);
        assert_eq!(t.kept_lists(), [true]);
    }
}

/// A table that took the name since the request says nothing about the one the request reached.
#[test]
fn a_classed_refusal_keeps_the_files_when_another_table_took_the_name() {
    let t = Memory::new(table(&[], json!({}))).then(Before::LandedClassedThenReplaced);
    let e = run(&t, &create(RefKind::Branch, "b")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergRefsCommitStateUnknown
    );
    assert_eq!(t.kept_lists(), [true]);
}

/// A refusal with a class sends one request, names the class and removes the snapshot's files.
#[test]
fn a_classed_refusal_ends_the_ref_change() {
    let t = Memory::new(table(&[], json!({}))).then(Before::Classed);
    let e = run(&t, &create(RefKind::Branch, "b")).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitRefused);
    assert!(e.to_string().contains("KRISHIV_LEASE_LOST"), "{e}");
    assert_eq!(t.requests(), 1);
    assert_eq!(t.kept_lists(), [false]);
}
