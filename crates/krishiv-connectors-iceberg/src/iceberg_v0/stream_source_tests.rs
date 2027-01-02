// SPDX-License-Identifier: Apache-2.0
//! The Iceberg streaming source over Spark-written fixture tables (P4-T022): the cut and its
//! hand-over from the start snapshot to later ones, resume from any stored offset, replay,
//! skipped and refused snapshot kinds, and the rows read.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::StreamExt;
use iceberg::spec::{NestedField, PrimitiveType, Schema, TableMetadataBuilder, Type};
use krishiv_common::config::Config;
use krishiv_exec::{
    ExecConfig, ExecutorConfig, QueryContext, QueryId, QueryRunner, TokioExecutor, WorkloadClass,
};
use krishiv_io::IoConfig;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use super::oracle_tests::expected;
use super::stream_source::{
    IcebergOffset, IcebergStreamOptions, IcebergStreamSource, ScanRunner, TableLoader,
};
use super::table::IcebergTable;
use super::tests::local_on;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg-1.12.0")
}

fn runner() -> ScanRunner {
    let exec = Arc::new(QueryRunner::new(
        TokioExecutor::new(&ExecutorConfig::default()).unwrap(),
    ));
    Arc::new(move |source| {
        let exec = Arc::clone(&exec);
        Box::pin(async move {
            let root = TreePool::new(&MemoryConfig::default());
            let query = QueryContext::new(
                QueryId(1),
                WorkloadClass::Interactive,
                ExecConfig::default(),
                root.child("q", None),
            );
            let node = Arc::new(krishiv_exec::testing::Scan(source));
            let stream = exec.execute(node, Arc::clone(&query)).await?;
            Ok(stream
                .map(move |b| {
                    let _keep = (&query, &root);
                    b
                })
                .boxed())
        })
    })
}

struct Fixture {
    rt: tokio::runtime::Runtime,
    source: IcebergStreamSource,
    table: Arc<IcebergTable>,
    _sched: Arc<krishiv_io::IoScheduler>,
}

fn open(name: &str, options: IcebergStreamOptions) -> Fixture {
    open_edited(name, options, Arc::new(|_| {}))
}

/// A change every load applies to the fixture's table.
type Edit = Arc<dyn Fn(&mut IcebergTable) + Send + Sync>;

fn open_edited(name: &str, options: IcebergStreamOptions, edit: Edit) -> Fixture {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let dir = root();
    let store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&dir).unwrap());
    let (sched, reg) = {
        let _entered = rt.enter();
        local_on(&dir, store, IoConfig::default())
    };
    let reg = Arc::new(reg);
    let metadata = expected()[name]["metadata"].as_str().unwrap().to_owned();
    let name = name.to_owned();
    let loader: TableLoader = Arc::new(move || {
        let (reg, metadata, name) = (Arc::clone(&reg), metadata.clone(), name.clone());
        let edit = Arc::clone(&edit);
        Box::pin(async move {
            let mut table = IcebergTable::load(&reg, &metadata, "db", &name).await?;
            edit(&mut table);
            Ok(table)
        })
    });
    let table = rt.block_on((loader)()).unwrap();
    let source = rt
        .block_on(IcebergStreamSource::open(
            SourceId(1),
            table,
            Arc::clone(&loader),
            options,
            Config::new(),
            runner(),
        ))
        .unwrap();
    let table = source_table(&rt, &loader);
    Fixture {
        rt,
        source,
        table,
        _sched: sched,
    }
}

fn source_table(rt: &tokio::runtime::Runtime, loader: &TableLoader) -> Arc<IcebergTable> {
    Arc::new(rt.block_on((loader)()).unwrap())
}

fn split() -> SplitId {
    SplitId::new("0")
}

fn decode(o: &SourceOffset) -> IcebergOffset {
    serde_json::from_slice(&o.bytes).unwrap()
}

/// The snapshot and path of each unit in `[from, to)`.
fn units(f: &Fixture, from: &SourceOffset, to: Option<&SourceOffset>) -> Vec<(i64, String)> {
    let units =
        f.rt.block_on(f.source.read_units(split(), from.clone(), to.cloned()))
            .unwrap();
    units
        .iter()
        .map(|u| {
            let d: serde_json::Value = serde_json::from_slice(&u.descriptor).unwrap();
            (
                d["snapshot_id"].as_i64().unwrap(),
                d["path"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// The paths of the units in `[from, to)`.
fn files(f: &Fixture, from: &SourceOffset, to: Option<&SourceOffset>) -> Vec<String> {
    units(f, from, to).into_iter().map(|u| u.1).collect()
}

fn cut(f: &Fixture, from: &SourceOffset, limit: &ReadLimit) -> SourceOffset {
    let start = BTreeMap::from([(split(), from.clone())]);
    let mut end =
        f.rt.block_on(f.source.latest_offset(&start, limit))
            .unwrap();
    end.remove(&split()).unwrap()
}

fn initial(f: &Fixture) -> SourceOffset {
    f.rt.block_on(f.source.initial_offset(split(), true))
        .unwrap()
}

fn read_rows(f: &Fixture, from: &SourceOffset, to: &SourceOffset) -> usize {
    let units =
        f.rt.block_on(f.source.read_units(split(), from.clone(), Some(to.clone())))
            .unwrap();
    let mut rows = 0;
    for unit in units {
        f.rt.block_on(async {
            let mut reader = f.source.reader(unit).await.unwrap();
            loop {
                match reader.next().await.unwrap() {
                    SplitEvent::Data(b) => rows += b.num_rows(),
                    SplitEvent::End | SplitEvent::SplitEnd => break,
                    SplitEvent::Idle | SplitEvent::Watermark(_) => {}
                }
            }
        });
    }
    rows
}

#[test]
fn the_start_is_the_oldest_snapshot_read_whole() {
    let f = open("basic", IcebergStreamOptions::default());
    let o = decode(&initial(&f));
    assert_eq!(
        o.snapshot_id,
        expected()["basic"]["snapshots"][0].as_i64().unwrap()
    );
    assert!(o.scan_all_files);
    assert_eq!(o.position, 0);
}

#[test]
fn small_cuts_hand_over_with_no_gap_and_no_duplicate() {
    let f = open("basic", IcebergStreamOptions::default());
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    let whole = files(&f, &start, Some(&end));
    assert!(whole.len() >= 2, "the fixture has files over two snapshots");
    // Snapshots in the table's order (Spark's own list), paths sorted within each.
    let order: Vec<i64> = expected()["basic"]["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_i64().unwrap())
        .collect();
    let read = units(&f, &start, Some(&end));
    let mut snapshots: Vec<i64> = read.iter().map(|u| u.0).collect();
    snapshots.dedup();
    assert_eq!(snapshots, order);
    // Exactly the start snapshot's files, then the files each later snapshot added.
    let mut before: Vec<String> = Vec::new();
    let mut expected_units = Vec::new();
    for id in &order {
        let snapshot = f
            .table
            .snapshot(&crate::plan::VersionSpec::Id(*id))
            .unwrap();
        let (plan, _) = f.rt.block_on(f.table.plan_files(&snapshot)).unwrap();
        let mut live: Vec<String> = plan
            .tasks
            .iter()
            .map(|t| t.file.file.path.clone())
            .collect();
        live.sort();
        expected_units.extend(
            live.iter()
                .filter(|p| !before.contains(p))
                .map(|p| (*id, p.clone())),
        );
        before = live;
    }
    assert_eq!(read, expected_units);
    let mut at = start.clone();
    let mut seen = Vec::new();
    loop {
        let next = cut(&f, &at, &ReadLimit::MaxFiles(1));
        if next == at {
            break;
        }
        let units = files(&f, &at, Some(&next));
        assert_eq!(units.len(), 1);
        // A kill here resumes from `at`: the same cut again gives the same file.
        assert_eq!(cut(&f, &at, &ReadLimit::MaxFiles(1)), next);
        seen.extend(units);
        at = next;
    }
    assert_eq!(seen, whole);
    assert_eq!(at, end);
    assert_eq!(
        files(&f, &start, Some(&end)),
        whole,
        "a replay reads the same units"
    );
    assert_eq!(files(&f, &start, None), whole);
}

#[test]
fn nothing_new_keeps_the_offset() {
    let f = open("basic", IcebergStreamOptions::default());
    let end = cut(&f, &initial(&f), &ReadLimit::All);
    assert_eq!(cut(&f, &end, &ReadLimit::All), end);
    assert!(files(&f, &end, None).is_empty());
}

#[test]
fn the_rows_read_are_the_files_record_counts() {
    let f = open("basic", IcebergStreamOptions::default());
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    let rows = read_rows(&f, &start, &end);
    let snapshot = f
        .table
        .snapshot(&crate::plan::VersionSpec::Current)
        .unwrap();
    let (plan, _) = f.rt.block_on(f.table.plan_files(&snapshot)).unwrap();
    let want: u64 = plan.tasks.iter().map(|t| t.file.file.record_count).sum();
    assert_eq!(rows as u64, want);
    assert!(rows > 0);
}

#[test]
fn a_delete_or_overwrite_snapshot_is_refused_unless_skipped() {
    let f = open("pos_deletes", IcebergStreamOptions::default());
    let start = initial(&f);
    let start_options = |skip| IcebergStreamOptions {
        skip_delete: skip,
        skip_overwrite: skip,
        ..IcebergStreamOptions::default()
    };
    let start_map = BTreeMap::from([(split(), start)]);
    let refused =
        f.rt.block_on(f.source.latest_offset(&start_map, &ReadLimit::All));
    let message = refused.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(message.contains("Cannot process"), "{message}");
    let g = open("pos_deletes", start_options(true));
    let from = initial(&g);
    let ok = cut(&g, &from, &ReadLimit::All);
    assert_ne!(decode(&ok), decode(&from));
    assert!(!files(&g, &from, Some(&ok)).is_empty());
    // The cut also walks over the skipped snapshots after its last file.
    assert_eq!(cut(&g, &ok, &ReadLimit::All), ok);
    let end = cut(&g, &ok, &ReadLimit::All);
    let current = g
        .table
        .snapshot(&crate::plan::VersionSpec::Current)
        .unwrap();
    assert_eq!(Some(decode(&end).snapshot_id), current.snapshot_id);
    assert!(files(&g, &ok, Some(&end)).is_empty());
    assert_eq!(files(&g, &from, Some(&end)), files(&g, &from, Some(&ok)));
    assert_eq!(cut(&g, &end, &ReadLimit::All), end);
}

#[test]
fn a_snapshot_is_planned_once_for_all_its_cuts() {
    let f = open("basic", IcebergStreamOptions::default());
    let id = decode(&initial(&f)).snapshot_id;
    let table = f.source.table();
    let list = |scan_all| {
        f.rt.block_on(f.source.files_of(&table, id, scan_all))
            .unwrap()
    };
    let first = list(true);
    assert!(Arc::ptr_eq(&first, &list(true)));
    assert!(!Arc::ptr_eq(&first, &list(false)));
}

#[test]
fn offsets_render_as_iceberg_spark_does() {
    let f = open("basic", IcebergStreamOptions::default());
    let text = String::from_utf8(initial(&f).bytes.to_vec()).unwrap();
    assert!(text.contains("\"scan_all_files\":true"), "{text}");
    assert!(text.contains("\"snapshot_id\":"), "{text}");
    assert!(text.contains("\"position\":0"), "{text}");
}

#[test]
fn options_parse_with_iceberg_spark_names() {
    let o = IcebergStreamOptions::parse(&BTreeMap::from([
        ("stream-from-timestamp".to_owned(), "42".to_owned()),
        (
            "streaming-skip-delete-snapshots".to_owned(),
            "true".to_owned(),
        ),
        (
            "streaming-max-files-per-micro-batch".to_owned(),
            "3".to_owned(),
        ),
    ]))
    .unwrap();
    assert_eq!(o.from_timestamp_ms, Some(42));
    assert!(o.skip_delete && !o.skip_overwrite);
    assert_eq!(o.max_files, Some(3));
    assert!(
        IcebergStreamOptions::parse(&BTreeMap::from([(
            "stream-from-timestamp".to_owned(),
            "soon".to_owned()
        )]))
        .is_err()
    );
}

fn encoded(offset: &IcebergOffset) -> SourceOffset {
    let mut out = SourceOffset::new(1, b"{}");
    out.bytes = serde_json::to_vec(offset).unwrap().into();
    out
}

/// Every file of `snapshot_id` read: the boundary the source parks at.
fn waiting(snapshot_id: i64) -> SourceOffset {
    encoded(&IcebergOffset {
        version: 1,
        snapshot_id,
        position: u64::MAX,
        scan_all_files: false,
    })
}

fn with_metadata(
    table: &mut IcebergTable,
    change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) {
    let builder = table.table.metadata().clone().into_builder(None);
    let metadata = change(builder).build().unwrap().metadata;
    *table = table.at_metadata(metadata).unwrap();
}

/// A compaction moves rows into new files: a stream that reads the table sees none of them again.
#[test]
fn a_replace_snapshot_is_passed_without_an_option() {
    let replaced: Edit = Arc::new(|t| {
        let text = serde_json::to_string(t.table.metadata()).unwrap();
        let text = text
            .replace(r#""operation":"overwrite""#, r#""operation":"replace""#)
            .replace(r#""operation":"delete""#, r#""operation":"replace""#);
        *t = t.at_metadata(serde_json::from_str(&text).unwrap()).unwrap();
    });
    let skipping = IcebergStreamOptions {
        skip_delete: true,
        skip_overwrite: true,
        ..IcebergStreamOptions::default()
    };
    let skipped = open("pos_deletes", skipping);
    let f = open_edited("pos_deletes", IcebergStreamOptions::default(), replaced);
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    let current = f.table.table.metadata().current_snapshot_id().unwrap();
    assert_eq!(decode(&end).snapshot_id, current);
    let read = files(&f, &start, Some(&end));
    assert!(!read.is_empty());
    assert_eq!(read, files(&skipped, &initial(&skipped), None));
}

#[test]
fn a_finished_snapshot_is_passed_without_being_checked_or_planned() {
    let f = open("basic", IcebergStreamOptions::default());
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    let all = files(&f, &start, Some(&end));
    let at = waiting(decode(&start).snapshot_id);
    assert!(files(&f, &at, Some(&at)).is_empty());
    let rest = files(&f, &at, Some(&cut(&f, &at, &ReadLimit::All)));
    assert!(!rest.is_empty() && rest.len() < all.len());
    assert!(all.ends_with(&rest));
    // A delete snapshot already passed is not refused again.
    let g = open("pos_deletes", IcebergStreamOptions::default());
    let last = g.table.table.metadata().current_snapshot_id().unwrap();
    let at = waiting(last);
    assert_eq!(decode(&cut(&g, &at, &ReadLimit::All)), decode(&at));
}

#[test]
fn a_timestamp_bound_holds_while_waiting_for_it() {
    let later = IcebergStreamOptions {
        from_timestamp_ms: Some(i64::MAX),
        ..IcebergStreamOptions::default()
    };
    let f = open("basic", later);
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    assert!(files(&f, &start, Some(&end)).is_empty());
    let again = cut(&f, &end, &ReadLimit::All);
    assert!(files(&f, &end, Some(&again)).is_empty());
}

#[test]
fn a_cut_with_files_ends_after_the_skipped_snapshots_behind_them() {
    let options = IcebergStreamOptions {
        skip_delete: true,
        skip_overwrite: true,
        ..IcebergStreamOptions::default()
    };
    let expired = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = Arc::clone(&expired);
    let expire: Edit = Arc::new(move |t| {
        if flag.load(std::sync::atomic::Ordering::SeqCst) {
            let current = t.table.metadata().current_snapshot_id().unwrap();
            let ids = t.table.metadata().snapshots().map(|s| s.snapshot_id());
            let old: Vec<i64> = ids.filter(|id| *id != current).collect();
            with_metadata(t, |b| b.remove_snapshots(&old));
        }
    });
    let f = open_edited("pos_deletes", options, expire);
    let start = initial(&f);
    let current = f.table.table.metadata().current_snapshot_id().unwrap();
    let end = cut(&f, &start, &ReadLimit::All);
    // The files are of an older snapshot; the offset is past it, at the skipped one.
    let read = units(&f, &start, Some(&end));
    assert!(!read.is_empty() && read.iter().all(|u| u.0 != current));
    assert_eq!(decode(&end).snapshot_id, current);
    // A replay up to that offset reads the same files, and nothing is left after it.
    assert_eq!(units(&f, &start, None), read);
    assert!(units(&f, &end, None).is_empty());
    // Expiring the snapshot the files came from does not stop the stream.
    expired.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(cut(&f, &end, &ReadLimit::All), end);
}

#[test]
fn an_expired_parent_does_not_stop_a_later_snapshot() {
    let whole = open("basic", IcebergStreamOptions::default());
    let first = decode(&initial(&whole)).snapshot_id;
    let expire: Edit = Arc::new(move |t| with_metadata(t, |b| b.remove_snapshots(&[first])));
    let f = open_edited("basic", IcebergStreamOptions::default(), expire);
    // The oldest snapshot left: read it whole, then take the next by its added files.
    let second = decode(&initial(&f)).snapshot_id;
    assert_ne!(second, first);
    let from = encoded(&IcebergOffset {
        version: 1,
        snapshot_id: second,
        position: 0,
        scan_all_files: false,
    });
    let end = cut(&f, &from, &ReadLimit::All);
    assert!(!files(&f, &from, Some(&end)).is_empty());
}

#[test]
fn a_schema_change_while_streaming_is_refused() {
    let changed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&changed);
    let widen: Edit = Arc::new(move |t| {
        if !flag.load(Ordering::SeqCst) {
            return;
        }
        let old = t.table.metadata().current_schema();
        let mut fields = old.as_struct().fields().to_vec();
        fields.push(Arc::new(NestedField::optional(
            old.highest_field_id() + 1,
            "extra",
            Type::Primitive(PrimitiveType::Int),
        )));
        let schema = Schema::builder()
            .with_schema_id(old.schema_id() + 1)
            .with_fields(fields)
            .build()
            .unwrap();
        with_metadata(t, |b| b.add_current_schema(schema).unwrap());
    });
    let f = open_edited("basic", IcebergStreamOptions::default(), widen);
    let start = initial(&f);
    let end = cut(&f, &start, &ReadLimit::All);
    let mut units =
        f.rt.block_on(f.source.read_units(split(), start.clone(), Some(end)))
            .unwrap();
    changed.store(true, Ordering::SeqCst);
    // A new cut loads the changed table.
    cut(&f, &start, &ReadLimit::All);
    let refused = f.rt.block_on(f.source.reader(units.remove(0)));
    let message = refused.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(message.contains("schema"), "{message}");
}

fn snapshot_id(n: usize) -> i64 {
    expected()["basic"]["snapshots"][n].as_i64().unwrap()
}

fn read_error(f: &Fixture, from: &SourceOffset, to: &SourceOffset) -> String {
    let read =
        f.rt.block_on(f.source.read_units(split(), from.clone(), Some(to.clone())));
    read.err().map(|e| e.to_string()).unwrap_or_default()
}

#[test]
fn an_end_before_the_start_is_refused() {
    let f = open("basic", IcebergStreamOptions::default());
    let start = initial(&f);
    let first = cut(&f, &start, &ReadLimit::MaxFiles(1));
    let end = cut(&f, &start, &ReadLimit::All);
    for (from, to) in [(&end, &first), (&end, &start), (&first, &start)] {
        let message = read_error(&f, from, to);
        assert!(message.contains("before the start"), "{message}");
    }
    let message = read_error(&f, &start, &waiting(7));
    assert!(message.contains("no longer"), "{message}");
}

#[test]
fn an_offset_of_another_version_is_refused() {
    let f = open("basic", IcebergStreamOptions::default());
    let newer = encoded(&IcebergOffset {
        version: 2,
        snapshot_id: snapshot_id(0),
        position: 0,
        scan_all_files: true,
    });
    let message = read_error(&f, &newer, &newer);
    assert!(message.contains("version 2"), "{message}");
}

#[test]
fn a_timestamp_inside_the_history_starts_at_its_snapshot() {
    let whole = open("basic", IcebergStreamOptions::default());
    let second = snapshot_id(1);
    let committed = whole.table.table.metadata().snapshot_by_id(second);
    let options = IcebergStreamOptions {
        from_timestamp_ms: committed.map(|s| s.timestamp_ms()),
        ..IcebergStreamOptions::default()
    };
    let f = open("basic", options);
    let start = initial(&f);
    assert_eq!(decode(&start).snapshot_id, second);
    assert!(!decode(&start).scan_all_files);
    let end = cut(&f, &start, &ReadLimit::All);
    let after_first = waiting(snapshot_id(0));
    let want = files(
        &whole,
        &after_first,
        Some(&cut(&whole, &after_first, &ReadLimit::All)),
    );
    assert_eq!(files(&f, &start, Some(&end)), want);
    // A later bound passes over the snapshots already there.
    let never = IcebergStreamOptions {
        from_timestamp_ms: Some(i64::MAX),
        ..IcebergStreamOptions::default()
    };
    let g = open("basic", never);
    assert_eq!(cut(&g, &after_first, &ReadLimit::All), after_first);
}

#[test]
fn each_limit_cuts_the_batch() {
    let f = open("basic", IcebergStreamOptions::default());
    let count = |f: &Fixture, limit: &ReadLimit| {
        let from = initial(f);
        files(f, &from, Some(&cut(f, &from, limit))).len()
    };
    let whole = count(&f, &ReadLimit::All);
    assert!(whole >= 2);
    assert_eq!(count(&f, &ReadLimit::MaxRows(1)), 1);
    assert_eq!(count(&f, &ReadLimit::MaxBytes(1)), 1);
    assert_eq!(count(&f, &ReadLimit::MaxRows(u64::MAX)), whole);
    let both = ReadLimit::Composite(vec![ReadLimit::MaxFiles(2), ReadLimit::MaxBytes(u64::MAX)]);
    assert_eq!(count(&f, &both), 2);
    let option = IcebergStreamOptions {
        max_rows: Some(1),
        ..IcebergStreamOptions::default()
    };
    let limited = open("basic", option);
    assert_eq!(count(&limited, &ReadLimit::SourceDefault), 1);
    assert_eq!(count(&limited, &ReadLimit::All), whole, "`Trigger.Once`");
}

#[test]
fn a_table_without_snapshots_starts_before_the_first() {
    let all = [snapshot_id(0), snapshot_id(1)];
    let empty: Edit =
        Arc::new(move |t| with_metadata(t, |b| b.remove_ref("main").remove_snapshots(&all)));
    for from_timestamp_ms in [None, Some(0)] {
        let options = IcebergStreamOptions {
            from_timestamp_ms,
            ..IcebergStreamOptions::default()
        };
        let f = open_edited("basic", options, Arc::clone(&empty));
        let start = initial(&f);
        assert_eq!(decode(&start).snapshot_id, -1);
        assert_eq!(cut(&f, &start, &ReadLimit::All), start);
    }
}

#[test]
fn the_source_is_one_replayable_split_whose_commit_deletes_nothing() {
    let f = open("basic", IcebergStreamOptions::default());
    assert_eq!(f.source.id(), SourceId(1));
    assert!(!f.source.schema().fields().is_empty());
    assert!(f.source.replayable());
    assert!(!f.source.committed_is_destructive());
    assert!(format!("{:?}", f.source).starts_with("IcebergStreamSource"));
    assert_eq!(f.rt.block_on(f.source.splits()).unwrap(), vec![split()]);
    let offsets = BTreeMap::from([(split(), initial(&f))]);
    f.rt.block_on(f.source.committed(&offsets)).unwrap();
    let other = SplitId::new("1");
    let refused = f.rt.block_on(f.source.initial_offset(other, true));
    assert!(refused.unwrap_err().to_string().contains("no split 1"));
    let combined = f.source.combine_positions(split(), &[]);
    assert!(
        combined
            .unwrap_err()
            .to_string()
            .contains("continuous profile")
    );
}

#[test]
fn a_reader_position_moves_past_its_file_when_it_ends() {
    let f = open("basic", IcebergStreamOptions::default());
    let start = initial(&f);
    let unit =
        f.rt.block_on(f.source.read_units(split(), start.clone(), None))
            .unwrap()
            .remove(0);
    f.rt.block_on(async {
        let mut reader = f.source.reader(unit).await.unwrap();
        let before = decode(&reader.position());
        assert_eq!(before.snapshot_id, decode(&start).snapshot_id);
        while !matches!(reader.next().await.unwrap(), SplitEvent::End) {}
        assert_eq!(decode(&reader.position()).position, before.position + 1);
    });
}

#[test]
fn only_skipping_overwrites_may_lose_rows() {
    let lossy = |skip_overwrite| {
        let options = IcebergStreamOptions {
            skip_overwrite,
            ..IcebergStreamOptions::default()
        };
        open("basic", options).source.may_lose()
    };
    assert!(!lossy(false));
    assert!(lossy(true));
}
