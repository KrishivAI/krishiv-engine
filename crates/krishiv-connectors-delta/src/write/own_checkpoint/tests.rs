// SPDX-License-Identifier: Apache-2.0
//! The checkpoint writer against delta-spark 4.4.1's checkpoints of the same logs
//! (`OWN-COMMIT-checkpoint.json`), and design tests Q6 to Q8 as far as one crate can show them.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::schema::{DataType, PrimitiveType};
use delta_kernel::{Engine, FileMeta, Snapshot};
use krishiv_common::config::Config;
use krishiv_exec::{CancellationToken, ScanPushdown, ScanPushdowns};
use krishiv_io::{IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use serde_json::{Value, json};
use url::Url;

use super::{KrishivEngineData, Written, is_staged_checkpoint, write};
use crate::engine::pool::LogPool;
use crate::engine::{DeltaEngine, DeltaLimits};
use crate::table::{DeltaTable, oracle_tests};
use crate::write::now_ms;

const FILE: &str = "00000000000000000003.checkpoint.parquet";

fn cases() -> Vec<Value> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1/own-commit/OWN-COMMIT-checkpoint.json");
    let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    all["cases"].as_array().unwrap().clone()
}

fn case(name: &str) -> Value {
    cases().into_iter().find(|c| c["name"] == name).unwrap()
}

/// The commit files of `case`. The fixture leaves out what differs per run; it comes from the
/// checkpoint's own rows. A removal happens now, so it does not expire as the fixture ages.
fn log_of(case: &Value) -> Vec<Vec<Value>> {
    let row = |kind: &str| {
        let rows = case["actions"].as_array().unwrap();
        rows.iter().find_map(|a| a.get(kind)).cloned()
    };
    let (add, metadata) = (row("add").unwrap(), row("metaData").unwrap());
    let versions = case["log"].as_array().unwrap().iter();
    versions
        .map(|v| {
            let mut actions = v["actions"].as_array().unwrap().clone();
            for action in &mut actions {
                if let Some(a) = action.get_mut("add") {
                    a["size"] = add["size"].clone();
                    a["modificationTime"] = add["modificationTime"].clone();
                }
                if let Some(m) = action.get_mut("metaData") {
                    m["id"] = metadata["id"].clone();
                    m["createdTime"] = metadata["createdTime"].clone();
                }
                if let Some(r) = action.get_mut("remove")
                    && case["name"] != "expired"
                {
                    r["deletionTimestamp"] = json!(now_ms());
                }
            }
            actions
        })
        .collect()
}

struct Env {
    _tmp: tempfile::TempDir,
    log: PathBuf,
    rt: tokio::runtime::Runtime,
    engine: DeltaEngine,
    cancel: Arc<CancellationToken>,
    memory: Arc<dyn MemoryPool>,
}

impl Env {
    fn new(log: &[Vec<Value>]) -> Self {
        Self::with(log, &MemoryConfig::default())
    }

    fn with(log: &[Vec<Value>], memory: &MemoryConfig) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let table = tmp.path().join("t");
        let dir = table.join("_delta_log");
        std::fs::create_dir_all(&dir).unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("file");
        sched.register_whole_listing_store(id.clone(), Arc::new(crate::TestLocalStore::new()));
        let memory: Arc<dyn MemoryPool> = TreePool::new(memory);
        sched.attach_memory(&memory);
        let pool: &'static LogPool = Box::leak(Box::new(LogPool::new(2)));
        let cancel = Arc::new(CancellationToken::new());
        let engine = DeltaEngine::new(
            sched.context().with_memory(Arc::clone(&memory)),
            id,
            Url::from_directory_path(&table).unwrap(),
            rt.handle().clone(),
            DeltaLimits::default(),
            Arc::clone(&cancel) as _,
            pool,
        )
        .unwrap();
        let env = Self {
            _tmp: tmp,
            log: dir,
            rt,
            engine,
            cancel,
            memory,
        };
        for (version, actions) in log.iter().enumerate() {
            env.commit(version, actions);
        }
        env
    }

    fn commit(&self, version: usize, actions: &[Value]) {
        let lines: String = actions.iter().map(|a| format!("{a}\n")).collect();
        std::fs::write(self.log.join(format!("{version:020}.json")), lines).unwrap();
    }

    fn on_pool<T: Send + 'static>(&self, f: impl FnOnce(&DeltaEngine) -> T + Send + 'static) -> T {
        self.rt.block_on(self.engine.delta_blocking(f)).unwrap()
    }

    fn checkpoint(&self, version: u64) -> Result<Option<Written>, String> {
        let root = self.engine.table_root().to_string();
        self.on_pool(move |e| {
            let snapshot = Snapshot::builder_for(&root)
                .at_version(version)
                .build(e)
                .map_err(|e| e.to_string())?;
            write(e, &snapshot).map_err(|e| e.to_string())
        })
    }

    /// The schema and the rows of a checkpoint file.
    fn file(&self, name: &str) -> (DataType, Vec<Value>) {
        let path = self.log.join(name);
        let meta = FileMeta {
            location: Url::from_file_path(&path).unwrap(),
            last_modified: 0,
            size: std::fs::metadata(&path).unwrap().len(),
        };
        self.on_pool(move |e| {
            let parquet = e.parquet_handler();
            let schema = parquet.read_parquet_footer(&meta).unwrap().schema;
            let batches: Vec<RecordBatch> = parquet
                .read_parquet_files(&[meta], Arc::clone(&schema), None)
                .unwrap()
                .map(|b| {
                    let data = KrishivEngineData::from_engine_data(b.unwrap()).unwrap();
                    data.into_batch()
                })
                .collect();
            let mut rows = arrow_json::ArrayWriter::new(Vec::new());
            for b in &batches {
                rows.write(b).unwrap();
            }
            rows.finish().unwrap();
            let rows = serde_json::from_slice(&rows.into_inner()).unwrap();
            (DataType::from(schema.as_ref().clone()), rows)
        })
    }

    fn hint(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.log.join("_last_checkpoint")).unwrap()).unwrap()
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.log)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }
}

/// Spark's `simpleString` of a type.
fn spark(t: &DataType) -> String {
    match t {
        DataType::Struct(s) => {
            let fields: Vec<String> = s
                .fields()
                .map(|f| format!("{}:{}", f.name(), spark(f.data_type())))
                .collect();
            format!("struct<{}>", fields.join(","))
        }
        DataType::Array(a) => format!("array<{}>", spark(a.element_type())),
        DataType::Map(m) => format!("map<{},{}>", spark(m.key_type()), spark(m.value_type())),
        DataType::Primitive(PrimitiveType::Long) => "bigint".to_owned(),
        DataType::Primitive(PrimitiveType::Integer) => "int".to_owned(),
        other => other.to_string(),
    }
}

/// The rows in an order that does not depend on the writer, without the times of removal.
fn sorted(rows: &[Value]) -> Vec<Value> {
    let mut rows = rows.to_vec();
    for r in &mut rows {
        if let Some(remove) = r.get_mut("remove") {
            assert!(remove["deletionTimestamp"].is_i64());
            remove["deletionTimestamp"] = Value::Null;
        }
    }
    rows.sort_by_key(ToString::to_string);
    rows
}

#[test]
fn the_file_and_the_hint_are_delta_sparks() {
    for case in cases() {
        let name = &case["name"];
        let env = Env::new(&log_of(&case));
        let written = env.checkpoint(3).unwrap().unwrap();
        let (schema, rows) = env.file(FILE);
        assert_eq!(spark(&schema), case["schema"].as_str().unwrap(), "{name}");
        assert_eq!(
            sorted(&rows),
            sorted(case["actions"].as_array().unwrap()),
            "{name}"
        );
        let theirs = &case["last_checkpoint"];
        let bytes = std::fs::metadata(env.log.join(FILE)).unwrap().len();
        assert_eq!(written.bytes, bytes, "{name}");
        assert_eq!(
            env.hint(),
            json!({
                "version": theirs["version"],
                "size": theirs["size"],
                "sizeInBytes": bytes,
                "numOfAddFiles": theirs["numOfAddFiles"],
            }),
            "{name}"
        );
    }
}

/// Q6: the checkpoint of version 3 is written while version 4 is there. No log file goes, the
/// later commit counts, and the next checkpoint, made from this one, is what a replay of the
/// whole log gives.
#[test]
fn a_checkpoint_from_a_checkpoint_is_that_of_the_log() {
    for name in ["default", "struct", "both", "neither", "mapped_w5"] {
        let mut log = log_of(&case(name));
        let mut late = log[1]
            .iter()
            .find(|a| a.get("add").is_some())
            .unwrap()
            .clone();
        late["add"]["path"] = json!("late.parquet");
        log.push(vec![late]);

        let whole = Env::new(&log);
        whole.checkpoint(4).unwrap().unwrap();
        let env = Env::new(&log);
        env.checkpoint(3).unwrap().unwrap();
        assert_eq!(
            env.names().len(),
            log.len() + 2,
            "{name}: {:?}",
            env.names()
        );
        for version in 0..4 {
            std::fs::remove_file(env.log.join(format!("{version:020}.json"))).unwrap();
        }
        let written = env.checkpoint(4).unwrap().unwrap();
        assert_eq!((written.actions, written.adds), (6, 2), "{name}");
        let next = "00000000000000000004.checkpoint.parquet";
        let (schema, rows) = env.file(next);
        let (expected_schema, expected) = whole.file(next);
        assert_eq!(schema, expected_schema, "{name}");
        assert_eq!(sorted(&rows), sorted(&expected), "{name}");
    }
}

/// Turning a form of the statistics on later derives it from the form the old checkpoint has.
#[test]
fn a_form_of_the_statistics_is_made_from_the_other() {
    for (from, to) in [("struct", "default"), ("both", "struct")] {
        let mut log = log_of(&case(from));
        let env = Env::new(&log);
        env.checkpoint(3).unwrap().unwrap();
        let mut metadata = log.remove(0).remove(1);
        metadata["metaData"]["configuration"] =
            log_of(&case(to))[0][1]["metaData"]["configuration"].clone();
        env.commit(4, &[metadata]);
        for version in 0..4 {
            std::fs::remove_file(env.log.join(format!("{version:020}.json"))).unwrap();
        }
        env.checkpoint(4).unwrap().unwrap();
        let (_, rows) = env.file("00000000000000000004.checkpoint.parquet");
        let add = |rows: &[Value]| rows.iter().find_map(|r| r.get("add")).unwrap().clone();
        let ours = add(&rows);
        let theirs = case(to);
        let theirs = add(theirs["actions"].as_array().unwrap());
        for form in ["stats", "stats_parsed", "partitionValues_parsed"] {
            let parse = |v: &Value| match v.as_str() {
                Some(text) => serde_json::from_str(text).unwrap(),
                None => v.clone(),
            };
            assert_eq!(
                parse(&ours[form]),
                parse(&theirs[form]),
                "{from} to {to}: {form}"
            );
        }
    }
}

/// Bounds that a deletion vector made loose stay marked so in both forms: read as tight, they
/// would answer `min` and `max` from deleted rows.
#[test]
fn loose_bounds_stay_loose_through_both_forms() {
    let mut log = log_of(&case("struct"));
    let protocol = log[0].iter_mut().find_map(|a| a.get_mut("protocol"));
    *protocol.unwrap() = json!({
        "minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors"], "writerFeatures": ["deletionVectors"],
    });
    let mut changed = 0;
    for add in log.iter_mut().flatten().filter_map(|a| a.get_mut("add")) {
        let mut stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
        stats["tightBounds"] = json!(false);
        add["stats"] = json!(stats.to_string());
        changed += 1;
    }
    assert!(changed > 0);
    let env = Env::new(&log);
    env.checkpoint(3).unwrap().unwrap();
    let (_, rows) = env.file("00000000000000000003.checkpoint.parquet");
    let adds = |rows: &[Value]| -> Vec<Value> {
        let adds = rows.iter().filter_map(|r| r.get("add"));
        adds.filter(|a| !a.is_null()).cloned().collect()
    };
    assert!(!adds(&rows).is_empty());
    for add in adds(&rows) {
        assert_eq!(add["stats_parsed"]["tightBounds"], json!(false), "{add}");
    }

    // The JSON form, turned on later, is rebuilt from the struct of that checkpoint.
    let mut metadata = log.remove(0).remove(1);
    metadata["metaData"]["configuration"] =
        log_of(&case("default"))[0][1]["metaData"]["configuration"].clone();
    env.commit(4, &[metadata]);
    for version in 0..4 {
        std::fs::remove_file(env.log.join(format!("{version:020}.json"))).unwrap();
    }
    env.checkpoint(4).unwrap().unwrap();
    let (_, rows) = env.file("00000000000000000004.checkpoint.parquet");
    assert!(!adds(&rows).is_empty());
    for add in adds(&rows) {
        let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap()).unwrap();
        assert_eq!(stats["tightBounds"], json!(false), "{add}");
    }
}

#[test]
fn a_text_that_is_no_statistics_costs_only_its_own_row() {
    let mut log = log_of(&case("struct"));
    let good = log[1]
        .iter()
        .find(|a| a.get("add").is_some())
        .unwrap()
        .clone();
    let adds = (0..5)
        .map(|i| {
            let mut add = good.clone();
            add["add"]["path"] = json!(format!("{i}.parquet"));
            if i == 3 {
                add["add"]["stats"] = json!("{\"numRecords\":");
            }
            add
        })
        .collect();
    log.push(adds);
    let env = Env::new(&log);
    env.checkpoint(4).unwrap().unwrap();
    let (_, rows) = env.file("00000000000000000004.checkpoint.parquet");
    let mut without: Vec<&str> = rows
        .iter()
        .filter_map(|r| r.get("add"))
        .filter(|a| a["stats_parsed"]["numRecords"] != 1)
        .map(|a| a["path"].as_str().unwrap())
        .collect();
    without.sort_unstable();
    assert_eq!(without, ["3.parquet"]);
}

#[test]
fn a_newer_hint_stays_and_a_broken_one_is_replaced() {
    let env = Env::new(&log_of(&case("default")));
    let hint = env.log.join("_last_checkpoint");
    std::fs::write(&hint, r#"{"version":9,"size":1}"#).unwrap();
    // The hint names a version that is not there; the snapshot still reads the log.
    env.checkpoint(3).unwrap().unwrap();
    assert_eq!(env.hint(), json!({"version": 9, "size": 1}));

    let env = Env::new(&log_of(&case("default")));
    std::fs::write(env.log.join("_last_checkpoint"), "{").unwrap();
    env.checkpoint(3).unwrap().unwrap();
    assert_eq!(env.hint()["version"], 3);
}

#[test]
fn a_version_with_a_checkpoint_gets_no_second_one() {
    let env = Env::new(&log_of(&case("default")));
    assert!(env.checkpoint(3).unwrap().is_some());
    assert_eq!(env.checkpoint(3).unwrap(), None);
}

/// The checkpoint keeps the newest push-ingest mark of a stream, so its offset is still there once
/// log cleanup removed the commits it came from.
#[test]
fn an_ingest_mark_outlives_the_commits_it_came_from() {
    let env = Env::new(&log_of(&case("default")));
    for (version, offset) in [(4, 10), (5, 25)] {
        let mark = json!({"txn": {"appId": "krishiv.ingest/orders-1", "version": offset,
            "lastUpdated": now_ms()}});
        env.commit(
            version,
            &[json!({"commitInfo": {"operation": "WRITE"}}), mark],
        );
    }
    assert!(env.checkpoint(5).unwrap().is_some());
    for version in 0..=4 {
        std::fs::remove_file(env.log.join(format!("{version:020}.json"))).unwrap();
    }
    let held = env.rt.block_on(async {
        let table = DeltaTable::open(env.engine.clone(), None, &Config::new()).await;
        table.unwrap().ingest_mark("orders-1").await
    });
    assert_eq!(held.unwrap(), Some(25));
}

/// Q7: a writer that is stopped leaves no name in the log.
#[test]
fn a_stopped_writer_leaves_the_log_as_it_was() {
    let env = Env::new(&log_of(&case("default")));
    let before = env.names();
    let root = env.engine.table_root().to_string();
    let snapshot = env.on_pool(move |e| Snapshot::builder_for(&root).build(e).unwrap());
    let cancel = Arc::clone(&env.cancel);
    let stopped = env.rt.block_on(env.engine.delta_blocking(move |e| {
        cancel.cancel();
        write(e, &snapshot).map_err(|e| e.to_string())
    }));
    assert!(!matches!(stopped, Ok(Ok(_))), "{stopped:?}");
    assert_eq!(env.names(), before);
}

/// Q8 in small: many files go through, and the memory of their keys comes back. The refusal is
/// tested in [`super::reconcile`].
#[test]
fn the_memory_of_the_file_keys_comes_back() {
    let mut log = log_of(&case("default"));
    let good = log[1]
        .iter()
        .find(|a| a.get("add").is_some())
        .unwrap()
        .clone();
    let adds = (0..20_000)
        .map(|i| {
            let mut add = good.clone();
            add["add"]["path"] = json!(format!("{}{i}.parquet", "long/".repeat(40)));
            add
        })
        .collect();
    log.push(adds);

    let env = Env::new(&log);
    assert_eq!(env.checkpoint(4).unwrap().unwrap().adds, 20_001);
    assert_eq!(env.memory.reserved(), 0);
}

/// The process's highest resident memory so far, in bytes (Linux).
fn peak_resident() -> usize {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with("VmHWM:")).unwrap();
    let kib: usize = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kib * 1024
}

/// Design test Q8: one million files, first from commit files, whose keys are all remembered, then
/// from the older checkpoint. The pool's limit holds for what the writer accounts, the resident
/// memory for the rest (the batches of the replay and the encoder).
#[test]
#[ignore = "writes a log of one million files; run it alone (Linux, a release build)"]
fn a_million_files_stay_within_the_memory_limit() {
    const COMMITS: usize = 10;
    const FILES: usize = 100_000;
    const LIMIT: usize = 512 << 20;

    let mut log = log_of(&case("default"));
    let good = log[1]
        .iter()
        .find(|a| a.get("add").is_some())
        .unwrap()
        .clone();
    log.truncate(1);
    let memory = MemoryConfig {
        limit: Some(LIMIT),
        ..MemoryConfig::default()
    };
    let env = Env::with(&log, &memory);
    let add = |i: usize| {
        let mut add = good.clone();
        add["add"]["path"] = json!(format!("p=1/part-{i:05}-{i:036x}.c000.snappy.parquet"));
        add
    };
    // One commit in memory at a time, so that the log's own size does not hide the writer's.
    for commit in 0..COMMITS {
        let adds: Vec<Value> = (commit * FILES..(commit + 1) * FILES).map(add).collect();
        env.commit(commit + 1, &adds);
    }
    let all = (COMMITS * FILES) as u64;
    let last = COMMITS as u64;
    // Linux: 5 sets the peak back to what is resident now, so the test's own peak does not count.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let before = peak_resident();

    let started = std::time::Instant::now();
    assert_eq!(env.checkpoint(last).unwrap().unwrap().adds, all);
    let keys = env.memory.peak_reserved();
    println!(
        "from the log: {:?}, {keys} bytes reserved",
        started.elapsed()
    );
    assert!(
        keys > COMMITS * FILES * 60,
        "the keys are accounted: {keys}"
    );
    assert_eq!(env.memory.reserved(), 0);

    env.commit(COMMITS + 1, &[add(COMMITS * FILES)]);
    let started = std::time::Instant::now();
    assert_eq!(env.checkpoint(last + 1).unwrap().unwrap().adds, all + 1);
    assert_eq!(env.memory.reserved(), 0);
    let resident = peak_resident() - before;
    println!(
        "from the checkpoint: {:?}; {resident} bytes resident on top",
        started.elapsed()
    );
    assert!(resident < LIMIT, "{resident} bytes resident on top");
}

#[test]
fn only_staged_checkpoints_are_swept() {
    for name in [
        "00000000000000000003.checkpoint.parquet#1",
        "_last_checkpoint#12",
    ] {
        assert!(is_staged_checkpoint(name), "{name}");
    }
    for name in [
        "00000000000000000003.checkpoint.parquet",
        "00000000000000000003.checkpoint.parquet#",
        "00000000000000000003.checkpoint.parquet#x",
        "3.checkpoint.parquet#1",
        "00000000000000000003.json#1",
        "_last_checkpoint",
    ] {
        assert!(!is_staged_checkpoint(name), "{name}");
    }
}

/// The step after a commit writes a checkpoint at both writer versions: 4, which the kernel
/// refuses and this writer takes, and 2, which stays the kernel's.
#[test]
fn a_table_the_kernel_refuses_gets_its_checkpoint_after_a_commit() {
    for writer in [4, 2] {
        let mut log = log_of(&case("default"));
        for action in log.iter_mut().flatten() {
            if let Some(protocol) = action.get_mut("protocol") {
                *protocol = json!({"minReaderVersion": 1, "minWriterVersion": writer});
            }
        }
        let env = Env::new(&log);
        env.rt
            .block_on(crate::write::checkpoint::checkpoint(&env.engine, 3, "t"));
        assert!(env.log.join(FILE).exists(), "writer version {writer}");
        assert_eq!(env.hint()["version"], json!(3), "writer version {writer}");
    }
}

// ---- delta-spark reads the checkpoint (tests/scripts/delta_checkpoint_readback.sh) ------------

/// Step 2 of the script (design test Q6). `SPARK-CREATE.json` names delta-spark's tables, each at
/// one commit past the version to check point. Krishiv writes the checkpoint of that version into
/// the copy under `own/`, loses the commits before it, as log cleanup would, and must read what it
/// reads from the whole log under `delta/`. Step 3 is delta-spark's read of the same copy.
#[test]
#[ignore = "step 2 of tests/scripts/delta_checkpoint_readback.sh (needs SPARK-CREATE.json)"]
fn krishiv_checkpoints_spark_tables() {
    let out = PathBuf::from(std::env::var("KRISHIV_DELTA_CP_OUT").expect("the output directory"));
    let created: Value =
        serde_json::from_slice(&std::fs::read(out.join("SPARK-CREATE.json")).unwrap()).unwrap();
    let read = |dir: PathBuf| {
        let env = oracle_tests::Env::at(dir);
        let table = env
            .block_on(DeltaTable::open(env.engine.clone(), None, &Config::new()))
            .unwrap();
        let source = table.delta_scan().build(ScanPushdowns::default()).unwrap();
        oracle_tests::rows(&env.run(source), &table.schema())
    };
    let tables = created["tables"].as_object().unwrap();
    assert!(!tables.is_empty());
    for (name, spark) in tables {
        let version = spark["checkpoint"].as_u64().unwrap();
        let dir = out.join("own").join(name);
        let log = dir.join("_delta_log");
        let names = || {
            let mut names: Vec<String> = std::fs::read_dir(&log)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect();
            names.sort();
            names
        };
        let mut want = names();
        let env = oracle_tests::Env::at(dir.clone());
        let root = env.engine.table_root().to_string();
        env.block_on(env.engine.delta_blocking(move |e| {
            let snapshot = Snapshot::builder_for(&root).at_version(version).build(e);
            write(e, &snapshot.unwrap()).unwrap().unwrap()
        }))
        .unwrap();
        want.push(format!("{version:020}.checkpoint.parquet"));
        want.push("_last_checkpoint".to_owned());
        want.sort();
        assert_eq!(names(), want, "{name}: no other file comes or goes");

        for v in 0..version {
            std::fs::remove_file(log.join(format!("{v:020}.json"))).unwrap();
        }
        let rows = read(dir);
        assert_eq!(rows, read(out.join("delta").join(name)), "{name}");
        let ids: Vec<&Value> = rows.iter().map(|r| &r[0]).collect();
        let spark: Vec<&Value> = spark["ids"].as_array().unwrap().iter().collect();
        assert_eq!(ids, spark, "{name}");
    }
}
