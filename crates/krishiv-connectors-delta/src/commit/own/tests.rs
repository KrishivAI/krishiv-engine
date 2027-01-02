// SPDX-License-Identifier: Apache-2.0
//! Test P1 of the design: one staged commit through the kernel's transaction and through
//! [`build`], compared action by action as JSON, and the own path's refusals.
//!
//! The kernel's transaction runs with a committer that keeps the bytes and answers "conflict", so
//! nothing is written. Its `commitInfo` gives the own path's [`Stamp`], so times and transaction
//! ids are compared too. Two fields differ on purpose: `kernelVersion` (the kernel builds nothing
//! on the own path) and `isBlindAppend` (the own path always writes it, as delta-spark does).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::expressions::{MapData, Scalar, StructData};
use delta_kernel::schema::{DataType, MapType, StructField, StructType};
use delta_kernel::transaction::CommitResult;
use delta_kernel::{
    Engine, FilteredEngineData, KernelResult, KernelResultIterator, Snapshot, SnapshotRef,
};
use krishiv_exec::CancellationToken;
use krishiv_exec::mv_table::{MvCommit, SinkFence, SinkLineage, SinkMark, SinkWriter};
use krishiv_exec::planner::{IngestMark, IngestMarks};
use krishiv_io::{IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use object_store::ObjectStore;
use serde_json::{Value, json};
use url::Url;

use super::{Stamp, build};
use crate::commit::actions::{CdcFile, ProtocolChange, TableActions};
use crate::commit::fence::FenceTxn;
use crate::commit::run::{Prepared, transaction};
use crate::commit::writer::WriterTxn;
use crate::commit::{CommitOperation, ReadSet, SinkTxn, StagedCommit, StagedRemoves};
use crate::engine::eval::create_many;
use crate::engine::json::encode;
use crate::engine::pool::LogPool;
use crate::engine::{DeltaEngine, DeltaLimits, KrishivEngineData};

mod gate;
mod ict;
mod outcome;
mod store;

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/delta-4.4.1")
        .join(name)
}

/// A copy of an oracle table's log, and an engine on it.
struct Env {
    _tmp: tempfile::TempDir,
    log: PathBuf,
    rt: tokio::runtime::Runtime,
    engine: DeltaEngine,
    cancel: Arc<CancellationToken>,
}

impl Env {
    fn of(table: &str) -> Self {
        Self::on(table, Arc::new(crate::TestLocalStore::new()))
    }

    /// The same on `store`, which must serve the local file system.
    fn on(table: &str, store: Arc<dyn ObjectStore>) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        let log = dir.join("_delta_log");
        std::fs::create_dir_all(&log).unwrap();
        for entry in std::fs::read_dir(fixture(table).join("_delta_log")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            // The checksums would hide the versions `append_version` adds to.
            if entry.file_type().unwrap().is_file() && !name.contains(".crc") {
                std::fs::copy(entry.path(), log.join(name)).unwrap();
            }
        }
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("file");
        sched.register_whole_listing_store(id.clone(), store);
        let process: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        sched.attach_memory(&process);
        let pool: &'static LogPool = Box::leak(Box::new(LogPool::new(2)));
        let cancel = Arc::new(CancellationToken::new());
        let engine = DeltaEngine::new(
            sched.context().with_memory(process),
            id,
            Url::from_directory_path(&dir).unwrap(),
            rt.handle().clone(),
            DeltaLimits::default(),
            Arc::clone(&cancel) as _,
            pool,
        )
        .unwrap();
        Self {
            _tmp: tmp,
            log,
            rt,
            engine,
            cancel,
        }
    }

    /// The table with `properties` set (and `features` supported) by one more version.
    fn with_properties(self, properties: &[(&str, &str)], features: &[&str]) -> Self {
        let mut versions: Vec<PathBuf> = std::fs::read_dir(&self.log)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                let name = p.file_name().unwrap().to_str().unwrap();
                name.len() == 25 && name.ends_with(".json")
            })
            .collect();
        versions.sort();
        let (mut protocol, mut metadata) = (Value::Null, Value::Null);
        for file in &versions {
            for line in std::fs::read_to_string(file).unwrap().lines() {
                let action: Value = serde_json::from_str(line).unwrap();
                if action.get("protocol").is_some() {
                    protocol = action;
                } else if action.get("metaData").is_some() {
                    metadata = action;
                }
            }
        }
        for (k, v) in properties {
            metadata["metaData"]["configuration"][*k] = json!(v);
        }
        if !features.is_empty() {
            let p = &mut protocol["protocol"];
            p["minWriterVersion"] = json!(7);
            if p.get("writerFeatures").is_none() {
                p["writerFeatures"] = json!(["appendOnly", "invariants"]);
            }
            let supported = p["writerFeatures"].as_array_mut().unwrap();
            supported.extend(features.iter().map(|f| json!(f)));
        }
        let info = json!({"commitInfo": {"inCommitTimestamp": FUTURE_ICT, "timestamp": 1,
            "operation": "SET TBLPROPERTIES"}});
        let next = self.log.join(format!("{:020}.json", versions.len()));
        std::fs::write(next, format!("{info}\n{protocol}\n{metadata}\n")).unwrap();
        self
    }

    fn on_pool<T: Send + 'static>(&self, f: impl FnOnce(&DeltaEngine) -> T + Send + 'static) -> T {
        self.rt.block_on(self.engine.delta_blocking(f)).unwrap()
    }

    fn snapshot(&self) -> SnapshotRef {
        let root = self.engine.table_root().as_str().to_owned();
        self.on_pool(move |e| Snapshot::builder_for(&root).build(e).unwrap())
    }

    /// The live files' scan rows, all of them selected.
    fn live(&self) -> Vec<StagedRemoves> {
        let snapshot = self.snapshot();
        self.on_pool(move |e| {
            let scan = snapshot.scan_builder().build().unwrap();
            let files = scan.scan_metadata(e).unwrap();
            files
                .map(|m| {
                    let (data, selection) = m.unwrap().scan_files.into_parts();
                    let data = KrishivEngineData::from_engine_data(data).unwrap();
                    StagedRemoves {
                        scan_rows: data.into_batch(),
                        selection,
                    }
                })
                .collect()
        })
    }

    /// The commit file of `staged` as the kernel writes it and as [`build`] does.
    fn both(&self, staged: StagedCommit) -> (Vec<Value>, Vec<Value>) {
        let snapshot = self.snapshot();
        self.on_pool(move |e| {
            let p = prepared(&snapshot, staged);
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let capture = Box::new(Capture(Arc::clone(&bytes)));
            let txn = transaction(e, Arc::clone(&snapshot), &p, capture).unwrap();
            let lost = txn.commit(e).unwrap();
            assert!(matches!(lost, CommitResult::Conflicted(_)));
            let kernel = lines(&bytes.lock().unwrap());
            let info = &kernel[0]["commitInfo"];
            let stamp = Stamp {
                now_ms: info["timestamp"].as_i64().unwrap(),
                previous_ict: snapshot.get_in_commit_timestamp(e).unwrap(),
                previous_file_ms: None,
                txn_id: info["txnId"].as_str().unwrap().to_owned(),
            };
            let own = lines(&bytes_of(build(e, &snapshot, &p, &stamp).unwrap()));
            (kernel, own)
        })
    }

    /// What [`build`] makes of `staged`: the commit file's lines, or its error's text.
    fn try_own(&self, staged: StagedCommit, stamp: Stamp) -> OwnFile {
        let snapshot = self.snapshot();
        self.on_pool(move |e| {
            let p = prepared(&snapshot, staged);
            match build(e, &snapshot, &p, &stamp) {
                Ok(batches) => OwnFile::Built(lines(&bytes_of(batches))),
                Err(e) => OwnFile::Refused(e.to_string()),
            }
        })
    }

    /// The own path's error for `staged`.
    #[track_caller]
    fn refused(&self, staged: StagedCommit) -> String {
        match self.try_own(staged, stamp(1, None)) {
            OwnFile::Refused(error) => error,
            OwnFile::Built(actions) => panic!("not refused: {actions:#?}"),
        }
    }

    /// The own path's commit file of `staged`.
    #[track_caller]
    fn own(&self, staged: StagedCommit, stamp: Stamp) -> Vec<Value> {
        match self.try_own(staged, stamp) {
            OwnFile::Built(actions) => actions,
            OwnFile::Refused(error) => panic!("{error}"),
        }
    }
}

enum OwnFile {
    Built(Vec<Value>),
    Refused(String),
}

/// An in-commit timestamp after any clock this test runs on: the next one is this plus 1.
const FUTURE_ICT: i64 = 4_102_444_800_000;

fn stamp(now_ms: i64, previous_ict: Option<i64>) -> Stamp {
    Stamp {
        now_ms,
        previous_ict,
        previous_file_ms: None,
        txn_id: "t".to_owned(),
    }
}

/// What `commit` prepares of `staged` read at `snapshot`.
fn prepared(snapshot: &Snapshot, staged: StagedCommit) -> Prepared {
    Prepared {
        blind_append: staged.removes.is_empty()
            && !staged.read_set.reads_table()
            && staged.sink.is_none()
            && staged.actions.is_empty(),
        staged,
        engine_info: "krishiv/test".to_owned(),
        read_version: snapshot.version(),
    }
}

/// Keeps the actions of a kernel transaction instead of writing them.
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Committer for Capture {
    fn commit(
        &self,
        _engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let bytes = encode(actions)?;
        // A poisoned lock leaves no bytes, and the test finds no `commitInfo`.
        if let Ok(mut kept) = self.0.lock() {
            *kept = bytes;
        }
        Ok(CommitResponse::Conflict {
            version: commit_metadata.version(),
        })
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, _metadata: PublishMetadata) -> KernelResult<()> {
        Ok(())
    }
}

fn bytes_of(batches: Vec<RecordBatch>) -> Vec<u8> {
    encode(Box::new(batches.into_iter().map(|b| {
        let data = Box::new(KrishivEngineData::new(b));
        Ok(FilteredEngineData::with_all_rows_selected(data))
    })))
    .unwrap()
}

fn lines(bytes: &[u8]) -> Vec<Value> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

/// Asserts that both paths wrote the same actions in the same order, and returns the own ones.
#[track_caller]
fn assert_parity((mut kernel, own): (Vec<Value>, Vec<Value>)) -> Vec<Value> {
    let mut mine = own.clone();
    for info in [&mut kernel[0], &mut mine[0]] {
        let info = info["commitInfo"].as_object_mut().unwrap();
        info.remove("kernelVersion");
        info.remove("isBlindAppend");
    }
    assert_eq!(kernel.len(), mine.len(), "{kernel:#?}\n{mine:#?}");
    for (k, m) in kernel.iter().zip(&mine) {
        assert_eq!(k, m);
    }
    own
}

fn staged() -> StagedCommit {
    StagedCommit {
        table: "delta.`t`".to_owned(),
        write_id: "w".to_owned(),
        idempotency_key: None,
        ingest_marks: IngestMarks::default(),
        operation: CommitOperation::Write,
        operation_parameters: vec![
            ("mode".to_owned(), Some("Append".to_owned())),
            ("partitionBy".to_owned(), None),
        ],
        operation_metrics: Vec::new(),
        adds: Vec::new(),
        removes: Vec::new(),
        dv_updates: Vec::new(),
        dv_descriptors: HashMap::new(),
        read_set: ReadSet::default(),
        user_metadata: None,
        sink: None,
        actions: TableActions::default(),
    }
}

/// `adds` over the whole table.
fn overwrite(adds: Vec<RecordBatch>, removes: Vec<StagedRemoves>) -> StagedCommit {
    StagedCommit {
        adds,
        removes,
        read_set: ReadSet {
            whole_table: true,
            ..ReadSet::default()
        },
        ..staged()
    }
}

type PartitionValue<'a> = (&'a str, Option<&'a str>);

/// Added files (path, partition values) with stats on the column `x`.
fn adds(files: &[(&str, &[PartitionValue<'_>])]) -> RecordBatch {
    let double = [StructField::nullable("x", DataType::DOUBLE)];
    let long = [StructField::nullable("x", DataType::LONG)];
    let stats = [
        StructField::nullable("numRecords", DataType::LONG),
        StructField::nullable(
            "nullCount",
            DataType::try_struct_type(long.clone()).unwrap(),
        ),
        StructField::nullable(
            "minValues",
            DataType::try_struct_type(double.clone()).unwrap(),
        ),
        StructField::nullable(
            "maxValues",
            DataType::try_struct_type(double.clone()).unwrap(),
        ),
        StructField::nullable("tightBounds", DataType::BOOLEAN),
    ];
    let strings = MapType::new(DataType::STRING, DataType::STRING, true);
    let schema = StructType::new_unchecked([
        StructField::not_null("path", DataType::STRING),
        StructField::not_null("partitionValues", strings.clone()),
        StructField::not_null("size", DataType::LONG),
        StructField::not_null("modificationTime", DataType::LONG),
        StructField::nullable("stats", DataType::try_struct_type(stats.clone()).unwrap()),
    ]);
    let of = |fields: &[StructField], v: Scalar| {
        Scalar::Struct(StructData::try_new(fields.to_vec(), vec![v]).unwrap())
    };
    let bounds = [
        (-1.5, 1e300),
        (f64::NEG_INFINITY, f64::INFINITY),
        (f64::NAN, f64::NAN),
    ];
    let rows: Vec<Vec<Scalar>> = files
        .iter()
        .zip(bounds.iter().cycle())
        .map(|((path, values), (min, max))| {
            let values = values.iter().map(|(k, v)| {
                let v = v.map_or(Scalar::Null(DataType::STRING), |v| {
                    Scalar::String(v.to_owned())
                });
                (Scalar::String((*k).to_owned()), v)
            });
            let stats = StructData::try_new(
                stats.to_vec(),
                vec![
                    Scalar::Long(3),
                    of(&long, Scalar::Long(1)),
                    of(&double, Scalar::Double(*min)),
                    of(&double, Scalar::Double(*max)),
                    Scalar::Boolean(true),
                ],
            )
            .unwrap();
            vec![
                Scalar::String((*path).to_owned()),
                Scalar::Map(MapData::try_new(strings.clone(), values).unwrap()),
                Scalar::Long(10),
                Scalar::Long(7),
                Scalar::Struct(stats),
            ]
        })
        .collect();
    create_many(&schema, &rows).unwrap()
}

/// Files in partitions whose values need escaping, and one with NULLs.
fn partitioned_adds() -> RecordBatch {
    let of = |p: Option<&'static str>| [("p", p), ("n", Some("1")), ("d", None), ("ts", None)];
    adds(&[
        ("p=a%20b/f1.parquet", &of(Some("a b"))),
        ("p=50%2525/f2.parquet", &of(Some("50%"))),
        ("p=k%253Dv/f3.parquet", &of(Some("k=v"))),
        ("p=%C3%BC%E2%82%AC/f4.parquet", &of(Some("ü€"))),
        ("p=__HIVE_DEFAULT_PARTITION__/f5.parquet", &of(None)),
    ])
}

/// The paths of the selected files of `rows`.
fn paths(rows: &[StagedRemoves]) -> Vec<String> {
    let mut out = Vec::new();
    for r in rows {
        let path = r.scan_rows.column_by_name("path").unwrap();
        let path = arrow_cast::cast(path, &arrow_schema::DataType::Utf8).unwrap();
        let path = path.as_string::<i32>();
        out.extend(
            (0..path.len())
                .filter(|&i| r.selection.get(i).copied().unwrap_or(true))
                .map(|i| path.value(i).to_owned()),
        );
    }
    out
}

/// A new deletion vector for each file of `rows`.
fn vectors(rows: Vec<StagedRemoves>) -> StagedCommit {
    let vector = DeletionVectorDescriptor::try_new(
        DeletionVectorStorageType::PersistedRelative,
        "ab^-aqEH.-t@S}K{vb[*k^",
        Some(1),
        36,
        2,
    )
    .unwrap();
    StagedCommit {
        operation: CommitOperation::Delete,
        dv_descriptors: paths(&rows)
            .into_iter()
            .map(|p| (p, vector.clone()))
            .collect(),
        dv_updates: rows,
        ..overwrite(Vec::new(), Vec::new())
    }
}

fn count(actions: &[Value], name: &str) -> usize {
    actions.iter().filter(|a| a.get(name).is_some()).count()
}

fn is_blind(actions: &[Value]) -> bool {
    actions[0]["commitInfo"]["isBlindAppend"].as_bool().unwrap()
}

#[test]
fn append_is_the_kernels() {
    let env = Env::of("partitioned");
    let (kernel, own) = env.both(StagedCommit {
        adds: vec![partitioned_adds(), partitioned_adds()],
        ..staged()
    });
    assert_eq!(kernel[0]["commitInfo"]["isBlindAppend"], json!(true));
    let own = assert_parity((kernel, own));
    assert_eq!(count(&own, "add"), 10);
    assert!(is_blind(&own));
    let stats = own[3]["add"]["stats"].as_str().unwrap();
    assert!(stats.contains("\"numRecords\":3"), "{stats}");
}

#[test]
fn append_with_every_commit_info_field_is_the_kernels() {
    let env = Env::of("partitioned");
    let mark = SinkMark::from_delta_app_id("00000000-0000-0000-0000-000000000001/s").unwrap();
    let lineage = SinkLineage::new(SinkWriter::new(None, 7, 2).unwrap());
    let fence = SinkFence::new(mark.clone(), Some("pipeline"), Some(9), 2).unwrap();
    let commit = MvCommit::new(mark, 4, BTreeMap::new())
        .with_writer(lineage)
        .with_fence(fence);
    let writer = WriterTxn::of(&commit).unwrap();
    let token = FenceTxn::of(&commit).unwrap().unwrap();
    let token_txns = token.txns().to_vec();
    let (writer_app, writer_stamp) = (writer.app_id(), writer.stamp());
    let staged = StagedCommit {
        adds: vec![partitioned_adds()],
        idempotency_key: Some("key".to_owned()),
        operation_metrics: vec![("numFiles".to_owned(), Some("5".to_owned()))],
        user_metadata: Some("a \"note\"\n".to_owned()),
        sink: Some(SinkTxn {
            app_id: "query".to_owned(),
            version: 4,
            tags: vec![("krishiv.sink".to_owned(), "s".to_owned())],
            writer: Some(writer),
            fence: Some(token),
        }),
        ..staged()
    };
    let own = assert_parity(env.both(staged));
    // The key's, the sink's, the one that fences other writers of the sink, and the writer
    // token's two.
    assert_eq!(count(&own, "txn"), 5);
    assert_eq!(token_txns.len(), 2);
    for (app, version) in token_txns {
        let txn = own.iter().find(|a| a["txn"]["appId"] == json!(app));
        assert_eq!(txn.unwrap()["txn"]["version"], json!(version));
    }
    let fence = own.iter().find(|a| a["txn"]["appId"] == json!(writer_app));
    assert_eq!(fence.unwrap()["txn"]["version"], json!(writer_stamp));
    // A streaming sink's append is blind, as delta-spark's is.
    assert!(is_blind(&own));
}

/// The `txn` of each push-ingest stream a shared commit moves.
#[test]
fn an_append_with_ingest_marks_is_the_kernels() {
    let mark = |stream, offset| IngestMark::new(stream, None, offset).unwrap();
    let own = assert_parity(Env::of("partitioned").both(StagedCommit {
        adds: vec![partitioned_adds()],
        idempotency_key: Some("key".to_owned()),
        ingest_marks: IngestMarks::new(vec![mark("orders-1", 10), mark("orders-2", 3)]).unwrap(),
        ..staged()
    }));
    assert_eq!(count(&own, "txn"), 3);
    for (app, version) in [
        ("krishiv.ingest/orders-1", 10),
        ("krishiv.ingest/orders-2", 3),
    ] {
        let txn = own.iter().find(|a| a["txn"]["appId"] == app);
        assert_eq!(txn.unwrap()["txn"]["version"], json!(version));
    }
}

#[test]
fn overwrites_are_the_kernels() {
    let env = Env::of("partitioned");
    let live = env.live();
    let files = paths(&live).len();
    assert!(files > 1);
    let own = assert_parity(env.both(overwrite(vec![partitioned_adds()], live.clone())));
    assert_eq!(count(&own, "remove"), files);
    assert!(!is_blind(&own));

    // A dynamic overwrite removes some of the files.
    let mut some = live;
    let first = some[0].selection.iter().position(|&s| s).unwrap();
    some[0].selection[first] = false;
    let own = assert_parity(env.both(overwrite(vec![partitioned_adds()], some)));
    assert_eq!(count(&own, "remove"), files - 1);
}

#[test]
fn column_mapping_is_the_kernels() {
    for table in ["column-mapping-name", "column-mapping-id"] {
        let env = Env::of(table);
        // A file's partition values are keyed by the columns' physical names.
        let snapshot = env.snapshot();
        let configuration = snapshot.table_configuration();
        let keys: Vec<_> = configuration
            .metadata()
            .partition_columns()
            .iter()
            .map(|p| {
                let field = snapshot.schema().field(p).unwrap().clone();
                field
                    .physical_name(configuration.column_mapping_mode())
                    .to_owned()
            })
            .collect();
        let values: Vec<_> = keys.iter().map(|k| (k.as_str(), Some("1"))).collect();
        let files = adds(&[("3J/f1.parquet", &values)]);
        let own = assert_parity(env.both(overwrite(vec![files], env.live())));
        assert!(count(&own, "remove") > 0, "{table}");
    }
}

#[test]
fn in_commit_timestamps_are_the_kernels() {
    let env = Env::of("partitioned").with_properties(
        &[("delta.enableInCommitTimestamps", "true")],
        &["inCommitTimestamp"],
    );
    let append = || StagedCommit {
        adds: vec![partitioned_adds()],
        ..staged()
    };
    assert_parity(env.both(append()));
    // The clock is behind the previous commit's timestamp.
    let own = env.own(append(), stamp(1, Some(FUTURE_ICT)));
    let ict = &own[0]["commitInfo"]["inCommitTimestamp"];
    assert_eq!(ict, &json!(FUTURE_ICT + 1));

    // The clock is ahead of it.
    let later = stamp(FUTURE_ICT + 50, Some(FUTURE_ICT));
    let own = env.own(append(), later);
    let ict = &own[0]["commitInfo"]["inCommitTimestamp"];
    assert_eq!(ict, &json!(FUTURE_ICT + 50));
}

#[test]
fn deletion_vectors_are_the_kernels() {
    let env = Env::of("deletion-vectors");
    let live = env.live();
    let files = paths(&live).len();
    let own = assert_parity(env.both(vectors(live.clone())));
    assert_eq!(count(&own, "remove"), files);
    assert_eq!(count(&own, "add"), files);
    assert!(!is_blind(&own));

    // An update rewrites one row's file beside the vectors.
    let both = StagedCommit {
        operation: CommitOperation::Update,
        adds: vec![adds(&[("f.parquet", &[])])],
        ..vectors(live.clone())
    };
    assert_parity(env.both(both));

    // A vector for a file that is not in the scan rows.
    let mut lost = vectors(live);
    let vector = lost.dv_descriptors.values().next().unwrap().clone();
    lost.dv_descriptors
        .insert("gone.parquet".to_owned(), vector);
    assert!(env.refused(lost).contains("deletion vectors for"));
}

#[test]
fn injected_actions_are_written() {
    let env = Env::of("partitioned").with_properties(
        &[("delta.enableChangeDataFeed", "true")],
        &["changeDataFeed"],
    );
    let change = CdcFile {
        path: "_change_data/c.parquet".to_owned(),
        partition_values: [("p", Some("x")), ("n", None), ("d", None), ("ts", None)]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.map(str::to_owned)))
            .collect(),
        size: 5,
        tags: BTreeMap::new(),
    };
    let mut commit = overwrite(vec![partitioned_adds()], env.live());
    commit.actions = TableActions {
        protocol: Some(ProtocolChange {
            add: vec!["domainMetadata".to_owned()],
            drop: Vec::new(),
        }),
        cdc: vec![change],
        ..TableActions::default()
    };
    let own = env.own(commit, stamp(1, None));
    let features = own[1]["protocol"]["writerFeatures"].as_array().unwrap();
    assert!(features.contains(&json!("domainMetadata")), "{features:?}");
    let last = &own.last().unwrap()["cdc"];
    assert_eq!(last["path"], json!("_change_data/c.parquet"));
    assert_eq!(last["dataChange"], json!(false));
}

#[test]
fn refusals_of_the_kernel_are_kept() {
    let files = || vec![partitioned_adds()];

    let env = Env::of("partitioned").with_properties(&[("delta.appendOnly", "true")], &[]);
    let refused = env.refused(overwrite(files(), env.live()));
    assert!(
        refused.contains("DELTA_CANNOT_MODIFY_APPEND_ONLY"),
        "{refused}"
    );
    let append = StagedCommit {
        adds: files(),
        ..staged()
    };
    env.own(append, stamp(1, None));

    let env = Env::of("partitioned").with_properties(
        &[("delta.enableChangeDataFeed", "true")],
        &["changeDataFeed"],
    );
    let refused = env.refused(overwrite(files(), env.live()));
    assert!(refused.contains("no change files"), "{refused}");
    // Removes alone need none.
    env.own(overwrite(Vec::new(), env.live()), stamp(1, None));

    let env = Env::of("partitioned");
    let refused = env.refused(vectors(env.live()));
    assert!(refused.contains("not enabled"), "{refused}");

    let twice = StagedCommit {
        idempotency_key: Some("k".to_owned()),
        sink: Some(SinkTxn {
            app_id: crate::commit::idempotency_app_id("k"),
            version: 1,
            tags: Vec::new(),
            writer: None,
            fence: None,
        }),
        ..staged()
    };
    let refused = env.refused(twice);
    assert!(refused.contains("two `txn` actions"), "{refused}");

    let mut longer = env.live();
    let rows = longer[0].scan_rows.num_rows();
    longer[0].selection.resize(rows + 1, true);
    let refused = env.refused(overwrite(Vec::new(), longer));
    assert!(refused.contains("longer than its scan rows"), "{refused}");
}
