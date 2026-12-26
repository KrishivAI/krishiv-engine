// SPDX-License-Identifier: Apache-2.0
//! The Spark 4.1.0 + Iceberg 1.12.0 goldens of `expire_snapshots`, `rewrite_manifests` and
//! `remove_orphan_files` (`tests/fixtures/iceberg-1.12.0/procedures/`, PR-36e design §7) replayed
//! through Krishiv's procedures: each scenario's table copied to a temporary warehouse at `/wh`
//! (a store rooted in a temporary directory), every `CALL` run in order, and the result rows or
//! error text and the table state after it compared with Java's.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, RecordBatch};
use async_trait::async_trait;
use iceberg::spec::{ManifestContentType, TableMetadata, TableMetadataBuilder};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivError;
use krishiv_plan::procedure::{Procedure, ProcedureContext, ProcedureType, ProcedureValue as V};
use serde_json::{Value, json};

use super::commit::{CommitClock, CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::provider_tests::{Env, env_in};
use super::scan::read_manifest_files;
use super::sink_tests::local_path;

const DAY_MS: i64 = 86_400_000;
/// `TIMESTAMP '2999-01-01 00:00:00'` in UTC, in microseconds.
const FAR_US: i64 = 32_472_144_000 * 1_000_000;

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0/procedures")
}

/// The file under `root` that `location` (`file:/wh/...`) names.
pub(super) fn real(root: &Path, location: &str) -> PathBuf {
    let p = local_path(location);
    root.join(p.strip_prefix("/").unwrap_or(&p))
}

/// A Hadoop catalog over one table: a commit writes `v<N+1>.metadata.json` and moves the hint.
#[derive(Debug)]
pub(super) struct Hadoop {
    root: PathBuf,
    state: Mutex<(TableMetadata, String, u32)>,
}

impl Hadoop {
    pub(super) fn open(root: &Path, table_dir: &str) -> Arc<Self> {
        let hint = format!("{table_dir}/metadata/version-hint.text");
        let n: u32 = std::fs::read_to_string(real(root, &hint))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let location = format!("{table_dir}/metadata/v{n}.metadata.json");
        let meta = serde_json::from_slice(&std::fs::read(real(root, &location)).unwrap()).unwrap();
        Arc::new(Self {
            root: root.to_owned(),
            state: Mutex::new((meta, location, n)),
        })
    }

    pub(super) fn metadata(&self) -> TableMetadata {
        self.state.lock().unwrap().0.clone()
    }

    /// The directory the `file:/` locations are under.
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    pub(super) fn location(&self) -> String {
        self.state.lock().unwrap().1.clone()
    }
}

#[async_trait]
impl CommitTable for Hadoop {
    fn name(&self) -> String {
        "cat.ns.t".to_owned()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        let mut s = self.state.lock().unwrap();
        if requirements.iter().any(|r| r.check(Some(&s.0)).is_err()) {
            return CommitOutcome::Conflict { stale: false };
        }
        let mut b = TableMetadataBuilder::new_from_metadata(s.0.clone(), Some(s.1.clone()));
        for u in updates {
            b = u.apply(b).unwrap();
        }
        let next = b.build().unwrap().metadata;
        s.2 += 1;
        let dir = format!("{}/metadata", next.location());
        let path = format!("{dir}/v{}.metadata.json", s.2);
        std::fs::write(real(&self.root, &path), serde_json::to_vec(&next).unwrap()).unwrap();
        std::fs::write(
            real(&self.root, &format!("{dir}/version-hint.text")),
            s.2.to_string(),
        )
        .unwrap();
        s.0 = next.clone();
        s.1 = path;
        CommitOutcome::Committed(Box::new(next))
    }

    async fn load(&self, _all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        Ok(self.metadata())
    }

    async fn load_located(
        &self,
        _all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        let s = self.state.lock().unwrap();
        Ok((s.0.clone(), Some(s.1.clone())))
    }
}

/// Hands out the table, loaded afresh from the catalog's current metadata on every call.
pub(super) struct Tables {
    pub(super) env: Arc<Env>,
    pub(super) catalog: Arc<Hadoop>,
    /// The recorded run's clock ([`run_time_ms`]), or the real one where the table is committed to:
    /// the metadata builder stamps a commit with the real time, and a snapshot may not be older.
    pub(super) clock: Arc<TestClock>,
}

impl std::fmt::Debug for Tables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tables").finish_non_exhaustive()
    }
}

impl super::maintenance::ProcedureTables for Tables {
    fn open<'a>(
        &'a self,
        _name: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<'a, Result<super::table::IcebergTable, KrishivError>>
    {
        Box::pin(async move {
            let t = super::table::IcebergTable::load(
                &self.env.reg,
                &self.catalog.location(),
                "ns",
                "t",
            )
            .await?;
            Ok(
                t.with_committer(Arc::clone(&self.catalog) as Arc<dyn CommitTable>)
                    .with_clock(Arc::clone(&self.clock) as Arc<dyn CommitClock>),
            )
        })
    }

    fn sibling_locations<'a>(
        &'a self,
        _name: &'a str,
    ) -> krishiv_plan::analyzer::BoxFuture<
        'a,
        Result<Option<super::maintenance::SiblingLocations>, KrishivError>,
    > {
        Box::pin(async { Ok(Some(Vec::new())) })
    }
}

/// A table `db.t` of the metadata `meta` (location `file:/wh/db/t`) in a warehouse of its own, its
/// clock at `now_ms`; its snapshots' files do not exist. For `refs_tests`.
pub(super) fn serve(
    meta: &Value,
    now_ms: i64,
) -> (
    Arc<Env>,
    Arc<Hadoop>,
    Arc<dyn super::maintenance::ProcedureTables>,
) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_owned();
    let metadata = root.join("wh/db/t/metadata");
    std::fs::create_dir_all(&metadata).unwrap();
    std::fs::write(
        metadata.join("v1.metadata.json"),
        serde_json::to_vec(meta).unwrap(),
    )
    .unwrap();
    std::fs::write(metadata.join("version-hint.text"), "1").unwrap();
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&root).unwrap());
    let env = Arc::new(env_in(dir, store, krishiv_io::IoConfig::default()));
    let catalog = Hadoop::open(&root, "file:/wh/db/t");
    let tables = Arc::new(Tables {
        env: Arc::clone(&env),
        catalog: Arc::clone(&catalog),
        clock: Arc::new(TestClock {
            now: AtomicI64::new(now_ms),
            waits: Mutex::new(Vec::new()),
            max_jitter: AtomicBool::new(false),
        }),
    });
    (env, catalog, tables)
}

pub(super) fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dest = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &dest);
        } else {
            std::fs::copy(e.path(), dest).unwrap();
        }
    }
}

/// The time of the recorded run: just after the last change to its tables (the newest
/// `last-updated-ms` of their metadata files). The replay runs at this time, not the wall clock:
/// a default cutoff such as `expire_snapshots`' five days counts from it, as it did in Java.
pub(super) fn run_time_ms(dir: &Path) -> i64 {
    let mut files = Vec::new();
    walk(dir, dir, &mut files);
    let newest = files
        .iter()
        .filter(|f| f.ends_with(".metadata.json"))
        .map(|f| {
            let meta: Value = serde_json::from_slice(&std::fs::read(dir.join(f)).unwrap()).unwrap();
            meta["last-updated-ms"].as_i64().unwrap()
        })
        .max()
        .unwrap();
    newest + 1_000
}

fn set_age(path: &Path, now_ms: i64, days: f64) {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "a few days in seconds"
    )]
    let ago = std::time::Duration::from_secs((days * 86_400.0) as u64);
    std::fs::File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(
            std::time::UNIX_EPOCH
                + std::time::Duration::from_millis(u64::try_from(now_ms).unwrap())
                - ago,
        )
        .unwrap();
}

fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd {
        let e = e.unwrap();
        if e.file_type().unwrap().is_dir() {
            walk(&e.path(), base, out);
        } else {
            let rel = e
                .path()
                .strip_prefix(base)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if !rel.ends_with(".crc") {
                out.push(rel);
            }
        }
    }
}

/// The generator's `kind_counts`.
fn kinds(paths: &[String]) -> Value {
    let mut c: BTreeMap<&str, i64> = [
        "data",
        "puffin",
        "manifest",
        "manifest_list",
        "metadata_json",
        "other",
    ]
    .into_iter()
    .map(|k| (k, 0))
    .collect();
    for p in paths {
        let b = p.rsplit('/').next().unwrap_or(p);
        let k = if p.starts_with("metadata/") && b.starts_with("snap-") {
            "manifest_list"
        } else if p.starts_with("metadata/") && b.ends_with(".avro") {
            "manifest"
        } else if b.ends_with(".metadata.json") {
            "metadata_json"
        } else if b.ends_with(".puffin") {
            "puffin"
        } else if b.ends_with(".parquet") {
            "data"
        } else {
            "other"
        };
        *c.get_mut(k).unwrap() += 1;
    }
    json!(c)
}

/// Snapshot id -> `S<n>`: the ids of the table before the first call in commit order, then each
/// new one as it appears.
#[derive(Default)]
pub(super) struct Ids(Vec<i64>);

impl Ids {
    pub(super) fn learn(&mut self, m: &TableMetadata) {
        let mut snaps: Vec<_> = m.snapshots().collect();
        snaps.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number()));
        for s in snaps {
            if !self.0.contains(&s.snapshot_id()) {
                self.0.push(s.snapshot_id());
            }
        }
    }

    pub(super) fn name(&self, id: i64) -> Value {
        self.0
            .iter()
            .position(|x| *x == id)
            .map_or(json!(id), |i| json!(format!("S{}", i + 1)))
    }

    pub(super) fn id(&self, alias: &str) -> Option<i64> {
        let n: usize = alias.strip_prefix('S')?.parse().ok()?;
        self.0.get(n.checked_sub(1)?).copied()
    }

    pub(super) fn text(&self, s: &str) -> String {
        let mut out = s.to_owned();
        let mut by_len: Vec<(usize, i64)> = self.0.iter().copied().enumerate().collect();
        by_len.sort_by_key(|(_, id)| std::cmp::Reverse(id.to_string().len()));
        for (i, id) in by_len {
            out = out.replace(&id.to_string(), &format!("S{}", i + 1));
        }
        out
    }
}

/// The parts of the generator's `state` a Krishiv replay is held to.
fn state(env: &Env, root: &Path, table_dir: &str, cat: &Hadoop, ids: &mut Ids) -> Value {
    let m = cat.metadata();
    ids.learn(&m);
    let mut snaps: Vec<_> = m.snapshots().collect();
    snaps.sort_by_key(|s| (s.timestamp_ms(), s.sequence_number()));
    let snapshots: Vec<Value> = snaps
        .iter()
        .map(|s| {
            json!({
                "id": ids.name(s.snapshot_id()),
                "parent": s.parent_snapshot_id().map_or(Value::Null, |p| ids.name(p)),
                "operation": s.summary().operation.as_str(),
            })
        })
        .collect();
    // iceberg-rust has no refs accessor: read them from the serialisation, as `scan.rs` does.
    let doc = serde_json::to_value(&m).unwrap();
    let mut refs: Vec<Value> = doc["refs"]
        .as_object()
        .map(|o| {
            o.iter()
                .map(|(name, r)| {
                    let kind = r["type"].as_str().unwrap_or_default().to_uppercase();
                    let id = ids.name(r["snapshot-id"].as_i64().unwrap());
                    json!({"name": name, "type": kind, "snapshot": id})
                })
                .collect()
        })
        .unwrap_or_default();
    refs.sort_by_key(|r| r["name"].as_str().unwrap_or_default().to_owned());
    let mut manifests: Vec<Vec<i64>> = Vec::new();
    if let Some(s) = m.current_snapshot() {
        let list = env
            .rt
            .block_on(read_manifest_files(
                &env.reg.file_io(),
                s.manifest_list(),
                m.format_version() as u8,
                u64::MAX,
            ))
            .unwrap();
        for f in list {
            let n = |c: Option<u32>| i64::from(c.unwrap_or(0));
            let (a, e, d) = (
                n(f.added_files_count),
                n(f.existing_files_count),
                n(f.deleted_files_count),
            );
            let data = f.content == ManifestContentType::Data;
            let (content, row) = if data {
                (0, [a, e, d, 0, 0, 0])
            } else {
                (1, [0, 0, 0, a, e, d])
            };
            let mut r = vec![content, i64::from(f.partition_spec_id)];
            r.extend(row);
            manifests.push(r);
        }
    }
    // ORDER BY content, spec, existing data, added data, existing deletes, added deletes.
    manifests.sort_by_key(|r| (r[0], r[1], r[3], r[2], r[6], r[5]));
    let mut summary: BTreeMap<String, String> = BTreeMap::new();
    if let Some(s) = m.current_snapshot() {
        for (k, v) in &s.summary().additional_properties {
            if k.starts_with("total-") || k.starts_with("manifests-") || k == "entries-processed" {
                summary.insert(k.clone(), v.clone());
            }
        }
    }
    let mut raw = Vec::new();
    let base = real(root, table_dir);
    walk(&base, &base, &mut raw);
    // Manifest list names carry snapshot ids, which the goldens alias.
    let mut files: Vec<String> = raw.iter().map(|f| ids.text(f)).collect();
    files.sort();
    // A table without a current snapshot: the metadata file's `-1` before v3, which iceberg-rust reads as none.
    let current = match m.current_snapshot_id() {
        Some(id) => ids.name(id),
        None if (m.format_version() as u8) < 3 => json!(-1),
        None => Value::Null,
    };
    json!({
        "format_version": m.format_version() as u8,
        "current_snapshot": current,
        "current_summary": summary,
        "snapshots": snapshots,
        "refs": refs,
        "current_manifests": manifests,
        "spec_ids": m.partition_specs_iter().map(|s| s.spec_id()).collect::<BTreeSet<_>>(),
        "schema_ids": m.schemas_iter().map(|s| s.schema_id()).collect::<BTreeSet<_>>(),
        // v3 only: the goldens hold null before it.
        "next_row_id": (m.format_version() as u8 >= 3).then(|| m.next_row_id()),
        "file_kinds": kinds(&files),
        "files": files,
    })
}

/// The generator's `manifest_list_rows`: the current snapshot's manifest list as written.
fn manifest_list_rows(env: &Env, cat: &Hadoop) -> Value {
    let m = cat.metadata();
    let Some(s) = m.current_snapshot() else {
        return json!([]);
    };
    let list = env
        .rt
        .block_on(read_manifest_files(
            &env.reg.file_io(),
            s.manifest_list(),
            m.format_version() as u8,
            u64::MAX,
        ))
        .unwrap();
    let rows = list
        .iter()
        .map(|f| {
            let mut row = json!({
                "content": i32::from(f.content != ManifestContentType::Data),
                "partition_spec_id": f.partition_spec_id,
                "added_files_count": f.added_files_count,
                "existing_files_count": f.existing_files_count,
                "deleted_files_count": f.deleted_files_count,
                "added_rows_count": f.added_rows_count,
                "existing_rows_count": f.existing_rows_count,
                "sequence_number": f.sequence_number,
                "min_sequence_number": f.min_sequence_number,
            });
            // The field exists in v3 manifest lists only.
            if m.format_version() as u8 >= 3 {
                row["first_row_id"] = json!(f.first_row_id);
            }
            row
        })
        .collect();
    Value::Array(rows)
}

/// Java's `state` cut to what [`state`] computes.
fn expected_state(j: &Value) -> Value {
    let summary: BTreeMap<String, Value> = j["current_summary"]
        .as_object()
        .map(|o| {
            o.iter()
                .filter(|(k, _)| {
                    k.starts_with("total-")
                        || k.starts_with("manifests-")
                        || *k == "entries-processed"
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
        .unwrap_or_default();
    let snapshots: Vec<Value> = j["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| json!({"id": s["id"], "parent": s["parent"], "operation": s["operation"]}))
        .collect();
    json!({
        "format_version": j["format_version"],
        "current_snapshot": j["current_snapshot"],
        "current_summary": summary,
        "snapshots": snapshots,
        "refs": j["refs"],
        "current_manifests": j["current_manifests"],
        "spec_ids": j["spec_ids"],
        "schema_ids": j["schema_ids"],
        "next_row_id": j["next_row_id"],
        "file_kinds": j["file_kinds"],
        "files": j["files"],
    })
}

/// The arguments of `sql` (`CALL cat.system.<p>(...)`) as the procedure takes them.
fn parse_call(sql: &str, p: &dyn Procedure, ids: &Ids, orphan_now_ms: i64) -> Vec<V> {
    let open = sql.find('(').unwrap();
    let body = &sql[open + 1..sql.len() - 1];
    let params = p.parameters();
    let mut args = vec![V::Null; params.len()];
    for (i, part) in split_top(body).into_iter().enumerate() {
        let (name, value) = match part.split_once("=>") {
            Some((n, v)) => (Some(n.trim()), v.trim()),
            None => (None, part.trim()),
        };
        let at = name.map_or(i, |n| params.iter().position(|q| q.name == n).unwrap());
        args[at] = value_of(value, params[at].data_type, ids, orphan_now_ms);
    }
    args
}

pub(super) fn split_top(s: &str) -> Vec<String> {
    let (mut out, mut cur, mut depth, mut quoted) = (Vec::new(), String::new(), 0, false);
    for c in s.chars() {
        match c {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth -= 1,
            ',' if !quoted && depth == 0 => {
                out.push(std::mem::take(&mut cur));
                continue;
            }
            _ => {}
        }
        cur.push(c);
    }
    if !cur.trim().is_empty() {
        out.push(cur);
    }
    out
}

pub(super) fn unquote(s: &str) -> String {
    s.trim().trim_matches('\'').to_owned()
}

fn value_of(v: &str, t: ProcedureType, ids: &Ids, orphan_now_ms: i64) -> V {
    match t {
        // The generator wrote `file:/wh` as `/wh` everywhere, the CALL text included: Spark was
        // given `file:/wh/...`.
        ProcedureType::String => {
            let s = unquote(v);
            V::String(if s.starts_with("/wh/") {
                format!("file:{s}")
            } else {
                s
            })
        }
        ProcedureType::Int | ProcedureType::Long => V::Long(v.parse().unwrap()),
        ProcedureType::Boolean => V::Boolean(v == "true"),
        ProcedureType::Timestamp => {
            if v.contains("2999-01-01") {
                V::TimestampMicros(FAR_US)
            } else {
                // The generator's `ts_days_ago(2)`, against the replay's clock.
                V::TimestampMicros((orphan_now_ms - 2 * DAY_MS) * 1000)
            }
        }
        ProcedureType::LongArray | ProcedureType::StringArray => {
            let inner = v
                .trim()
                .strip_prefix("array(")
                .unwrap()
                .strip_suffix(')')
                .unwrap();
            let items: Vec<String> = split_top(inner)
                .iter()
                .map(|x| x.trim().to_owned())
                .collect();
            if t == ProcedureType::LongArray {
                V::LongArray(
                    items
                        .iter()
                        .map(|x| ids.id(x).unwrap_or_else(|| x.parse().unwrap()))
                        .collect(),
                )
            } else {
                V::StringArray(items.iter().map(|x| unquote(x)).collect())
            }
        }
        other => unreachable!("no golden passes a {other:?}"),
    }
}

fn rows(batch: &RecordBatch, table_dir: &str) -> Value {
    let mut out: Vec<Value> = Vec::new();
    for r in 0..batch.num_rows() {
        let mut row = Vec::new();
        for c in batch.columns() {
            if let Some(a) = c.as_any().downcast_ref::<arrow_array::Int64Array>() {
                row.push(json!(a.value(r)));
            } else if let Some(a) = c.as_any().downcast_ref::<arrow_array::Int32Array>() {
                row.push(json!(a.value(r)));
            } else if let Some(a) = c.as_any().downcast_ref::<arrow_array::StringArray>() {
                let v = a.value(r);
                let rel = [
                    format!("{table_dir}/"),
                    format!("file://{}/", &table_dir[5..]),
                ]
                .iter()
                .find_map(|p| v.strip_prefix(p.as_str()))
                .unwrap_or(v)
                .to_owned();
                row.push(json!(rel));
            } else {
                row.push(json!(format!("{:?}", c.data_type())));
            }
        }
        out.push(Value::Array(row));
    }
    out.sort_by_key(ToString::to_string);
    Value::Array(out)
}

fn replay(scenario: &str, report: &mut Vec<String>) {
    let doc: Value = serde_json::from_slice(
        &std::fs::read(fixtures().join(format!("{scenario}.json"))).unwrap(),
    )
    .unwrap();
    let table = doc["table"]
        .as_str()
        .unwrap()
        .strip_prefix("ns.")
        .unwrap()
        .to_owned();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_owned();
    copy_dir(&fixtures().join("before").join(scenario), &root.join("wh"));
    let table_dir = format!("file:/wh/ns/{table}");
    // Every file 4 days old, then the planted ones at their ages (the generator's order).
    let mut all = Vec::new();
    let base = real(&root, &table_dir);
    walk(&base, &base, &mut all);
    let now_ms = run_time_ms(&base);
    let planted = doc["planted"].as_array().unwrap();
    if !planted.is_empty() {
        for f in &all {
            set_age(&base.join(f), now_ms, 4.0);
        }
        for p in planted {
            set_age(
                &base.join(p["path"].as_str().unwrap()),
                now_ms,
                p["age_days"].as_f64().unwrap(),
            );
        }
    }
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&root).unwrap());
    let env = Arc::new(env_in(dir, store, krishiv_io::IoConfig::default()));
    let catalog = Hadoop::open(&root, &table_dir);
    let mut ids = Ids::default();
    let before = state(&env, &root, &table_dir, &catalog, &mut ids);
    let want_before = expected_state(&doc["before"]);
    for (key, want) in want_before.as_object().unwrap() {
        if key == "files" {
            let set = |v: &Value| -> BTreeSet<String> {
                v.as_array()
                    .unwrap()
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            };
            let (g, w) = (set(&before[key]), set(want));
            if g != w {
                let extra: Vec<_> = g.difference(&w).collect();
                let missing: Vec<_> = w.difference(&g).collect();
                report.push(format!(
                    "{scenario}: before state files: extra {extra:?}, missing {missing:?}"
                ));
            }
        } else if &before[key] != want {
            report.push(format!(
                "{scenario}: before state {key} {} (Java {want})",
                before[key]
            ));
        }
    }
    let tables = Arc::new(Tables {
        env: Arc::clone(&env),
        catalog: Arc::clone(&catalog),
        clock: Arc::new(TestClock {
            now: AtomicI64::new(now_ms),
            waits: Mutex::new(Vec::new()),
            max_jitter: AtomicBool::new(false),
        }),
    });
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    for (n, step) in doc["steps"].as_array().unwrap().iter().enumerate() {
        let sql = step["sql"].as_str().unwrap();
        let name = sql
            .split("system.")
            .nth(1)
            .and_then(|s| s.split('(').next())
            .unwrap();
        let p = super::maintenance::procedure(name, Arc::clone(&tables) as _).unwrap();
        let args = parse_call(sql, p.as_ref(), &ids, now_ms);
        let got = env.rt.block_on(p.call(&ctx, args));
        let at = format!("{scenario} step {n} `{sql}`");
        match (got, step.get("error")) {
            (Ok(batch), None) => {
                let got = rows(&batch, &table_dir);
                if got != step["rows"] {
                    report.push(format!("{at}: rows {got} (Java {})", step["rows"]));
                }
            }
            (Ok(batch), Some(e)) => report.push(format!(
                "{at}: rows {} where Java fails: {}",
                rows(&batch, &table_dir),
                e["message"]
            )),
            (Err(err), None) => {
                report.push(format!("{at}: fails `{err}` (Java rows {})", step["rows"]));
            }
            (Err(err), Some(e)) => {
                let text = ids.text(&err.to_string());
                let want = e["message"].as_str().unwrap();
                if !text.contains(want) {
                    report.push(format!("{at}: error `{text}` (Java `{want}`)"));
                }
            }
        }
        let after = state(&env, &root, &table_dir, &catalog, &mut ids);
        let want = expected_state(&step["after"]);
        for key in want.as_object().unwrap().keys() {
            if key == "files" {
                // Names Krishiv writes are its own: hold the files Java kept from before.
                let old: BTreeSet<&str> = before["files"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(Value::as_str)
                    .collect();
                let kept = |v: &Value| -> BTreeSet<String> {
                    v.as_array()
                        .unwrap()
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|f| old.contains(f))
                        .map(str::to_owned)
                        .collect()
                };
                let (g, w) = (kept(&after["files"]), kept(&want["files"]));
                if g != w {
                    let extra: Vec<_> = g.difference(&w).collect();
                    let missing: Vec<_> = w.difference(&g).collect();
                    report.push(format!(
                        "{at}: files kept: extra {extra:?}, missing {missing:?}"
                    ));
                }
            } else if after[key] != want[key] {
                report.push(format!("{at}: {key} {} (Java {})", after[key], want[key]));
            }
        }
        if let Some(list) = step.get("manifest_list") {
            let got = manifest_list_rows(&env, &catalog);
            let sorted = |v: &Value| {
                let mut r: Vec<Value> = v.as_array().unwrap().clone();
                r.sort_by_key(ToString::to_string);
                r
            };
            if sorted(&got) != sorted(list) {
                report.push(format!("{at}: manifest list {got} (Java {list})"));
            }
        }
    }
}

#[test]
fn procedures_match_spark_goldens() {
    let mut scenarios: Vec<String> = std::fs::read_dir(fixtures())
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().to_string_lossy().into_owned();
            n.strip_suffix(".json").map(str::to_owned)
        })
        .collect();
    scenarios.sort();
    assert_eq!(scenarios.len(), 14);
    let mut report = Vec::new();
    for s in &scenarios {
        replay(s, &mut report);
    }
    assert!(report.is_empty(), "{}", report.join("\n"));
}
