// SPDX-License-Identifier: Apache-2.0
//! The prepared part's encoding and merge, on a copy of the `partitioned` oracle table.
//! [`Env`] and [`staged`] also serve `write/committer/tests.rs`.

use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::expressions::{MapData, Scalar};
use delta_kernel::schema::{DataType, MapType, StructField, StructType};
use krishiv_exec::CancellationToken;
use krishiv_io::{IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use url::Url;

use krishiv_common::error::ErrorClass;

use super::*;
use crate::commit::hook_store::HookStore;
use crate::engine::eval::create_many;
use crate::engine::pool::LogPool;
use crate::engine::{DeltaEngine, DeltaLimits, KrishivEngineData};

pub(crate) struct Env {
    pub(crate) engine: DeltaEngine,
    pub(crate) rt: tokio::runtime::Runtime,
    pub(crate) dir: PathBuf,
    hooks: Arc<HookStore>,
    _tmp: tempfile::TempDir,
}

fn copy_dir(from: &FsPath, to: &FsPath) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

impl Env {
    pub(crate) fn new() -> Self {
        let fixture = FsPath::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/delta-4.4.1/partitioned");
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        copy_dir(&fixture, &dir);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("file");
        let hooks = HookStore::new(Arc::new(crate::TestLocalStore::new()));
        sched.register_whole_listing_store(id.clone(), Arc::clone(&hooks) as _);
        let process: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        sched.attach_memory(&process);
        let pool: &'static LogPool = Box::leak(Box::new(LogPool::new(2)));
        let engine = DeltaEngine::new(
            sched.context().with_memory(Arc::clone(&process)),
            id,
            Url::from_directory_path(&dir).unwrap(),
            rt.handle().clone(),
            DeltaLimits::default(),
            Arc::new(CancellationToken::new()),
            pool,
        )
        .unwrap();
        Self {
            engine,
            rt,
            dir,
            hooks,
            _tmp: tmp,
        }
    }

    /// The put of the commit file of `version` fails; the file is written all the same when `lands`.
    pub(crate) fn fail_commit(&self, version: u64, lands: bool) {
        let name = format!("_delta_log/{version:020}.json");
        self.hooks.on_put(&name, lands, || {});
    }

    pub(crate) fn snapshot(&self) -> SnapshotRef {
        let root = self.engine.table_root().as_str().to_owned();
        self.rt
            .block_on(
                self.engine
                    .delta_blocking(move |e| Snapshot::builder_for(&root).build(e).unwrap()),
            )
            .unwrap()
    }

    /// The scan rows of the table's first live file, selected alone.
    pub(crate) fn first_file(&self, snapshot: &SnapshotRef) -> StagedRemoves {
        let snapshot = Arc::clone(snapshot);
        self.rt
            .block_on(self.engine.delta_blocking(move |e| {
                let scan = snapshot.scan_builder().build().unwrap();
                for m in scan.scan_metadata(e).unwrap() {
                    let (data, selection) = m.unwrap().scan_files.into_parts();
                    let scan_rows = KrishivEngineData::from_engine_data(data)
                        .unwrap()
                        .into_batch();
                    if let Some(first) = selection.iter().position(|s| *s) {
                        let selection = (0..scan_rows.num_rows()).map(|i| i == first).collect();
                        return StagedRemoves {
                            scan_rows,
                            selection,
                        };
                    }
                }
                panic!("the table has no live file")
            }))
            .unwrap()
    }

    /// The `add` paths and the `commitInfo` of a commit file.
    pub(crate) fn log(&self, version: u64) -> (Vec<String>, Value) {
        let text = std::fs::read_to_string(self.dir.join(format!("_delta_log/{version:020}.json")))
            .unwrap();
        let actions: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let adds = actions
            .iter()
            .filter_map(|a| Some(a["add"]["path"].as_str()?.to_owned()))
            .collect();
        let info = actions
            .iter()
            .find(|a| a.get("commitInfo").is_some())
            .unwrap()["commitInfo"]
            .clone();
        (adds, info)
    }
}

fn add(path: &str) -> RecordBatch {
    let text = DataType::STRING;
    let map = MapType::new(text.clone(), text.clone(), true);
    let empty = || StructType::new_unchecked(Vec::<StructField>::new());
    let stats = DataType::from(StructType::new_unchecked([
        StructField::nullable("numRecords", DataType::LONG),
        StructField::nullable("nullCount", empty()),
        StructField::nullable("minValues", empty()),
        StructField::nullable("maxValues", empty()),
        StructField::nullable("tightBounds", DataType::BOOLEAN),
    ]));
    let schema = Arc::new(StructType::new_unchecked([
        StructField::not_null("path", text),
        StructField::not_null("partitionValues", map.clone()),
        StructField::not_null("size", DataType::LONG),
        StructField::not_null("modificationTime", DataType::LONG),
        StructField::nullable("stats", stats.clone()),
    ]));
    let null = || Scalar::Null(DataType::STRING);
    let values = [
        ("p", Scalar::String("a".to_owned())),
        ("n", null()),
        ("d", null()),
        ("ts", null()),
    ]
    .map(|(k, v)| (Scalar::String(k.to_owned()), v));
    create_many(
        &schema,
        &[vec![
            Scalar::String(path.to_owned()),
            Scalar::Map(MapData::try_new(map, values).unwrap()),
            Scalar::Long(10),
            Scalar::Long(1),
            Scalar::Null(stats),
        ]],
    )
    .unwrap()
}

fn pairs(of: &[(&str, &str)]) -> Pairs {
    of.iter()
        .map(|(k, v)| ((*k).to_owned(), Some((*v).to_owned())))
        .collect()
}

/// An append of the file `path` with `rows` rows.
pub(crate) fn staged(write_id: &str, path: &str, rows: u64) -> StagedCommit {
    StagedCommit {
        table: "delta.`t`".to_owned(),
        write_id: write_id.to_owned(),
        idempotency_key: None,
        ingest_marks: krishiv_exec::planner::IngestMarks::default(),
        operation: CommitOperation::Write,
        operation_parameters: pairs(&[("mode", "Append")]),
        operation_metrics: pairs(&[("numFiles", "1"), ("numOutputRows", &rows.to_string())]),
        adds: vec![add(path)],
        removes: Vec::new(),
        dv_updates: Vec::new(),
        dv_descriptors: HashMap::new(),
        read_set: ReadSet::default(),
        user_metadata: Some("note".to_owned()),
        sink: None,
        actions: TableActions::default(),
    }
}

fn part(staged: StagedCommit, snapshot: &SnapshotRef) -> PreparedCommit {
    let (_, _, part) =
        PreparedCommit::split(staged, snapshot, vec![Path::from("t/p=a/x.parquet")]).unwrap();
    part
}

fn key() -> CommitKey {
    CommitKey::Batch {
        write_id: "w".to_owned(),
        user_key: Some("k".to_owned()),
    }
}

fn merge(
    parts: Vec<PreparedCommit>,
    snapshot: &SnapshotRef,
) -> Result<(StagedCommit, TaskCounts), KrishivError> {
    PreparedCommit::merge(parts, key(), ReadSet::default(), snapshot)
}

fn refused(result: Result<impl Sized, KrishivError>, class: ErrorClass, text: &str) {
    let error = result.err().expect("refused");
    assert_eq!(error.error_class(), class, "{error}");
    let state = match class {
        ErrorClass::KrishivPreparedCommitCorrupt => "58030",
        ErrorClass::KrishivUnsupportedFeature => "0A000",
        _ => "XX000",
    };
    assert_eq!(error.sql_state(), Some(state), "{error}");
    assert!(error.to_string().contains(text), "{error}");
}

/// A part with every kind of content.
fn full(env: &Env, snapshot: &SnapshotRef) -> PreparedCommit {
    let mut staged = staged("w", "p=a/x.parquet", 3);
    staged.operation = CommitOperation::Merge;
    staged.operation_metrics = pairs(&[
        ("numTargetRowsInserted", "1"),
        ("numTargetRowsUpdated", "2"),
        ("numTargetRowsDeleted", "3"),
        ("numTargetRowsCopied", "4"),
        ("numOutputRows", "7"),
    ]);
    staged.operation_metrics.push(("none".to_owned(), None));
    staged.adds.push(add("p=a/y.parquet"));
    staged.removes = vec![env.first_file(snapshot)];
    staged.dv_updates = vec![env.first_file(snapshot)];
    let dv = json!({"storageType": "u", "pathOrInlineDv": "ab^-aqEH.-t@S}K{vb[*k^",
        "offset": 4, "sizeInBytes": 40, "cardinality": 6});
    staged.dv_descriptors = HashMap::from([("f".to_owned(), serde_json::from_value(dv).unwrap())]);
    // One entry per map: `a_part_survives_its_bytes` compares `Debug` text, and a `HashMap` with two
    // entries prints them in any order.
    let cdc = |path: &str, column: &str, value: Option<&str>| CdcFile {
        path: path.to_owned(),
        partition_values: HashMap::from([(column.to_owned(), value.map(str::to_owned))]),
        size: 9,
        tags: BTreeMap::from([("t".to_owned(), "v".to_owned())]),
    };
    staged.actions.cdc = vec![
        cdc("_change_data/c.parquet", "p", Some("a")),
        cdc("_change_data/d.parquet", "n", None),
    ];
    part(staged, snapshot)
}

/// `bytes` with the checksum its other bytes have.
fn sealed(mut bytes: Vec<u8>) -> Vec<u8> {
    let end = bytes.len() - CHECKSUM;
    let sum = crc32c(&bytes[..end]);
    bytes[end..].copy_from_slice(&sum.to_le_bytes());
    bytes
}

/// `bytes` with the header changed by `edit`, and a checksum that fits.
fn with_header(bytes: &[u8], edit: impl FnOnce(&mut Value)) -> Vec<u8> {
    let length = u64::from_le_bytes(bytes[8..PREFIX].try_into().unwrap());
    let end = PREFIX + usize::try_from(length).unwrap();
    let mut header: Value = serde_json::from_slice(&bytes[PREFIX..end]).unwrap();
    edit(&mut header);
    let header = serde_json::to_vec(&header).unwrap();
    let mut out = bytes[..8].to_vec();
    out.extend_from_slice(&(header.len() as u64).to_le_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&bytes[end..]);
    sealed(out)
}

#[test]
fn a_part_survives_its_bytes() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let part = full(&env, &snapshot);
    assert_eq!(
        part.counts,
        TaskCounts {
            rows: Some(WriteRows {
                inserted: 1,
                updated: 2,
                deleted: 3
            }),
            copied: Some(4),
            output: Some(7),
        }
    );
    let mut read = PreparedCommit::from_bytes(&part.to_bytes().unwrap()).unwrap();
    assert!(read.recovered && !part.recovered);
    read.recovered = false;
    assert_eq!(format!("{read:?}"), format!("{part:?}"));
}

#[test]
fn a_part_without_counts_reads_as_unknown() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let bytes = full(&env, &snapshot).to_bytes().unwrap();
    let none = with_header(&bytes, |h| {
        h.as_object_mut().unwrap().remove("counts").unwrap();
    });
    let read = PreparedCommit::from_bytes(&none).unwrap();
    assert_eq!(read.counts, TaskCounts::default());
    let some = with_header(&bytes, |h| {
        h["counts"].as_object_mut().unwrap().remove("copied");
    });
    let read = PreparedCommit::from_bytes(&some).unwrap();
    assert_eq!((read.counts.copied, read.counts.output), (None, Some(7)));
}

#[test]
fn bad_bytes_are_refused() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let bytes = full(&env, &snapshot).to_bytes().unwrap();
    let mut newer = bytes.clone();
    newer[4] = 2;
    refused(
        PreparedCommit::from_bytes(&newer),
        ErrorClass::KrishivUnsupportedFeature,
        "format version 2",
    );
    let mut zero = bytes.clone();
    zero[4] = 0;
    refused(
        PreparedCommit::from_bytes(&zero),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "version is 0",
    );
    refused(
        PreparedCommit::from_bytes(b"PAR1"),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "magic",
    );
    for end in [0, 3, 6, 12, PREFIX + 5, bytes.len() - 1] {
        refused(
            PreparedCommit::from_bytes(&bytes[..end]),
            ErrorClass::KrishivPreparedCommitCorrupt,
            "cut short",
        );
    }
    let mut longer = bytes.clone();
    longer.push(0);
    refused(
        PreparedCommit::from_bytes(&longer),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "checksum",
    );
    refused(
        PreparedCommit::from_bytes(&sealed(longer)),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "bytes follow",
    );
    let operation = with_header(&bytes, |h| h["operation"] = json!("OPTIMIZE"));
    refused(
        PreparedCommit::from_bytes(&operation),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "operation",
    );
    for (kind, selected) in [("removes", 0), ("removes", 1000), ("dvUpdates", 0)] {
        let selection = with_header(&bytes, |h| {
            h[kind][0]["selection"] = json!(vec![true; selected]);
        });
        refused(
            PreparedCommit::from_bytes(&selection),
            ErrorClass::KrishivPreparedCommitCorrupt,
            "selection",
        );
    }
}

#[test]
fn one_changed_bit_is_refused() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let bytes = full(&env, &snapshot).to_bytes().unwrap();
    // The header, the batches and the checksum itself. The magic and the version, which come
    // before the checksum's check, have their own errors.
    for at in (8..bytes.len()).step_by(97).chain([bytes.len() - 1]) {
        let mut damaged = bytes.clone();
        damaged[at] ^= 1;
        let error = PreparedCommit::from_bytes(&damaged).expect_err("refused");
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivPreparedCommitCorrupt,
            "byte {at}: {error}"
        );
        assert!(error.to_string().contains("checksum"), "byte {at}: {error}");
    }
}

#[test]
fn an_unknown_header_field_is_ignored() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let bytes = full(&env, &snapshot).to_bytes().unwrap();
    let later = with_header(&bytes, |h| h["later"] = json!({"x": 1}));
    let (read, plain) = (
        PreparedCommit::from_bytes(&later).unwrap(),
        PreparedCommit::from_bytes(&bytes).unwrap(),
    );
    assert_eq!(format!("{read:?}"), format!("{plain:?}"));
}

#[test]
fn a_selection_unlike_its_rows_is_not_written() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let mut part = full(&env, &snapshot);
    part.removes[0].selection.push(false);
    refused(part.to_bytes(), ErrorClass::InternalError, "selection");
}

#[test]
fn hostile_lengths_and_batches_are_refused() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let bytes = full(&env, &snapshot).to_bytes().unwrap();
    // A length is compared with the bytes there are before anything is read or allocated.
    let mut header = bytes.clone();
    header[8..PREFIX].copy_from_slice(&u64::MAX.to_le_bytes());
    refused(
        PreparedCommit::from_bytes(&sealed(header)),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "cannot be read",
    );
    let batch = with_header(&bytes, |h| h["adds"][0] = json!(1_u64 << 60));
    refused(
        PreparedCommit::from_bytes(&batch),
        ErrorClass::KrishivPreparedCommitCorrupt,
        "cut short",
    );
    // The same length, but no Arrow stream.
    let length = u64::from_le_bytes(bytes[8..PREFIX].try_into().unwrap());
    let start = PREFIX + usize::try_from(length).unwrap();
    for fill in [0x00, 0x7f, 0xff] {
        let mut garbage = bytes.clone();
        garbage[start..].fill(fill);
        refused(
            PreparedCommit::from_bytes(&sealed(garbage)),
            ErrorClass::KrishivPreparedCommitCorrupt,
            "cannot be read",
        );
    }
}

#[test]
fn one_part_commits_what_was_staged() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let mut staged = staged("w", "p=a/x.parquet", 3);
    staged.idempotency_key = Some("k".to_owned());
    staged
        .operation_metrics
        .push(("not a number".to_owned(), None));
    staged.removes = vec![env.first_file(&snapshot)];
    let before = format!("{staged:?}");
    let (key, read, part) = PreparedCommit::split(staged, &snapshot, Vec::new()).unwrap();
    // Delta does not count the rows an overwrite removed.
    assert_eq!((part.counts.rows, part.counts.output), (None, Some(3)));
    let (after, _) = PreparedCommit::merge(vec![part], key, read, &snapshot).unwrap();
    assert_eq!(format!("{after:?}"), before);
}

#[test]
fn parts_are_summed() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let mut a = staged("w", "p=a/x.parquet", 3);
    a.operation_metrics
        .extend(pairs(&[("scanTimeMs", "5"), ("only", "1")]));
    let mut b = staged("w", "p=a/y.parquet", 4);
    b.operation_metrics.extend(pairs(&[("scanTimeMs", "9")]));
    let (a, b) = (part(a, &snapshot), part(b, &snapshot));
    let (all, counts) = merge(vec![a.clone(), b.clone()], &snapshot).unwrap();
    assert_eq!(all.adds.len(), 2);
    assert_eq!(
        all.operation_metrics,
        pairs(&[
            ("numFiles", "2"),
            ("numOutputRows", "7"),
            ("scanTimeMs", "9")
        ])
    );
    assert_eq!(counts.rows.unwrap().inserted, 7);
    let mut unknown = b;
    unknown.counts = TaskCounts::default();
    let (_, counts) = merge(vec![a, unknown], &snapshot).unwrap();
    assert_eq!(counts, TaskCounts::default());
}

#[test]
fn parts_of_different_writes_are_refused() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let a = part(staged("w", "p=a/x.parquet", 3), &snapshot);
    refused(
        merge(Vec::new(), &snapshot),
        ErrorClass::InternalError,
        "no prepared parts",
    );
    let edits: [fn(&mut PreparedCommit); 5] = [
        |p| p.table = "other".to_owned(),
        |p| p.metadata = json!({}),
        |p| p.operation = CommitOperation::Update,
        |p| p.operation_parameters = Vec::new(),
        |p| p.user_metadata = None,
    ];
    for edit in edits {
        let mut b = a.clone();
        edit(&mut b);
        refused(
            merge(vec![a.clone(), b], &snapshot),
            ErrorClass::InternalError,
            "different writes",
        );
    }
    let mut old = a;
    old.metadata["configuration"] = json!({"x": "y"});
    refused(
        merge(vec![old], &snapshot),
        ErrorClass::InternalError,
        "other table metadata",
    );
}

#[test]
fn two_parts_cannot_change_one_file() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let mut a = part(staged("w", "p=a/x.parquet", 3), &snapshot);
    let mut b = part(staged("w", "p=a/y.parquet", 1), &snapshot);
    // The same part twice.
    refused(
        merge(vec![a.clone(), a.clone()], &snapshot),
        ErrorClass::InternalError,
        "add the same file",
    );
    a.removes = vec![env.first_file(&snapshot)];
    b.dv_updates = vec![env.first_file(&snapshot)];
    refused(
        merge(vec![a.clone(), b], &snapshot),
        ErrorClass::InternalError,
        "change the same file",
    );
    let mut other = part(staged("w", "p=a/y.parquet", 1), &snapshot);
    let dv = full(&env, &snapshot).dv_descriptors;
    (a.dv_descriptors, other.dv_descriptors) = (dv.clone(), dv);
    let both = vec![a.clone(), other.clone()];
    refused(
        merge(both, &snapshot),
        ErrorClass::InternalError,
        "one file a deletion vector",
    );
    other.dv_descriptors.clear();
    merge(vec![a, other], &snapshot).unwrap();
}

#[test]
fn only_a_data_write_can_be_prepared() {
    let env = Env::new();
    let snapshot = env.snapshot();
    let mut staged = staged("w", "p=a/x.parquet", 3);
    staged.operation = CommitOperation::AlterTable;
    refused(
        PreparedCommit::split(staged, &snapshot, Vec::new()),
        ErrorClass::InternalError,
        "only a data write",
    );
}

#[test]
fn counts_follow_the_operation() {
    let of = |op, metrics: &[(&str, &str)]| TaskCounts::of(op, &pairs(metrics), false);
    let rows = |c: TaskCounts| c.rows.map(|r| (r.inserted, r.updated, r.deleted));
    let delete = of(
        CommitOperation::Delete,
        &[("numDeletedRows", "2"), ("numCopiedRows", "5")],
    );
    assert_eq!((rows(delete), delete.copied), (Some((0, 0, 2)), Some(5)));
    assert_eq!(rows(of(CommitOperation::Delete, &[])), None);
    let update = of(CommitOperation::Update, &[("numUpdatedRows", "4")]);
    assert_eq!((rows(update), update.output), (Some((0, 4, 0)), None));
    let merge = of(CommitOperation::Merge, &[("numTargetRowsInserted", "4")]);
    assert_eq!(rows(merge), None);
    let max = u64::MAX.to_string();
    let most = of(CommitOperation::Write, &[("numOutputRows", &max)]);
    assert_eq!(most.plus(most), TaskCounts::default());
}
