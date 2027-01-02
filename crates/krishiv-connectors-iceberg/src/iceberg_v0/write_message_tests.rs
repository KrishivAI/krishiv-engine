// SPDX-License-Identifier: Apache-2.0
//! A write whose files come from several processes (`write_message`, `sink.rs`'s `prepare`, `message` and
//! `settle_messages`): the same table, snapshot and statistics as one process writes; the files of a dropped or
//! refused part are deleted, those of an unknown commit outcome kept; and the bytes: every value back unchanged,
//! another version, every cut and every leftover byte refused.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use iceberg::spec::{Literal, PrimitiveLiteral, Struct};
use krishiv_common::error::KrishivError;
use krishiv_exec::testing::Batches;
use krishiv_exec::{GlobalState, LocalState, Sink, SinkStatus, Source, TaskContext};
use krishiv_types::batch::Batch;

use super::data_file::WrittenDataFile;
use super::provider_tests::{Env, env, ixn_schema};
use super::puffin_stats::ndv_by_field;
use super::sink::IcebergWriteSink;
use super::sink_tests::{
    Catalog, PerDriver, create, expected, input_schema, parquet_files, range, read_back, request,
    run, settled,
};
use super::statistics_tests::{on, provider_with};
use super::write_message::{VERSION, WriteMessage};
use crate::plan::file_metrics::FileMetrics;

/// What a process of the write does once its input ended.
enum End {
    /// Sends its files to `0`.
    Send(Mutex<Option<Vec<u8>>>),
    /// Drops its files, as a process stopped before it sent them.
    Drop,
    /// Commits the messages.
    Commit(Vec<Vec<u8>>),
}

/// An [`IcebergWriteSink`] in one process of a distributed write.
struct Part {
    sink: IcebergWriteSink,
    end: End,
}

impl Sink for Part {
    fn name(&self) -> &'static str {
        self.sink.name()
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        self.sink.global_state(ctx)
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        self.sink.local_state(ctx, global)
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        global: &GlobalState,
    ) -> krishiv_exec::Result<SinkStatus> {
        self.sink.sink(input, local, global)
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> krishiv_exec::Result<()> {
        self.sink.combine(local, global)
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, krishiv_exec::Result<()>> {
        Box::pin(async move {
            let prepared = self.sink.prepare(global).await?;
            match &self.end {
                End::Send(to) => *to.lock().unwrap() = Some(self.sink.message(prepared)?),
                End::Drop => drop(prepared),
                End::Commit(messages) => self.sink.settle_messages(messages, ctx).await?,
            }
            Ok(())
        })
    }
}

/// One process's end of the write `write_id` into the table of `catalog`.
fn part(env: &Env, catalog: &Arc<Catalog>, write_id: &str, end: End) -> Arc<Part> {
    // With statistics on: a first write then has a sketch of each column.
    let p = provider_with(env, &catalog.location(), catalog, &on());
    let target = Arc::clone(p.write_target().unwrap());
    Arc::new(Part {
        sink: IcebergWriteSink::try_new(target, &request(Some(write_id))).unwrap(),
        end,
    })
}

fn batches(ranges: &[(i64, i64)]) -> Arc<dyn Source> {
    Arc::new(PerDriver {
        schema: input_schema(),
        batches: ranges.iter().map(|&(from, to)| range(from, to)).collect(),
        stall: false,
    })
}

/// The message of a process that wrote `ranges`, one writer task each.
fn send(env: &Env, catalog: &Arc<Catalog>, write_id: &str, ranges: &[(i64, i64)]) -> Vec<u8> {
    let part = part(env, catalog, write_id, End::Send(Mutex::new(None)));
    let sink = Arc::clone(&part) as Arc<dyn Sink>;
    let (out, pool, _runner) = run(env, sink, batches(ranges), None);
    out.unwrap();
    assert_eq!(settled(&pool), 0);
    let End::Send(sent) = &part.end else {
        unreachable!()
    };
    sent.lock().unwrap().take().unwrap()
}

/// Commits `messages` from a process that wrote nothing itself.
fn commit(
    env: &Env,
    catalog: &Arc<Catalog>,
    write_id: &str,
    messages: Vec<Vec<u8>>,
) -> Result<(), KrishivError> {
    let sink = part(env, catalog, write_id, End::Commit(messages));
    let (out, pool, _runner) = run(env, sink, Batches::new(input_schema(), vec![]), None);
    assert_eq!(settled(&pool), 0);
    out
}

/// The rows, the snapshot summary's counts and the distinct counts of a table written by `parts` processes.
fn written_by(parts: &[&[(i64, i64)]]) -> (Vec<String>, Vec<Option<String>>, BTreeMap<i32, u64>) {
    let env = env();
    let t = create(&env, ixn_schema(), true, &[]);
    let catalog = Catalog::new(&t);
    let messages: Vec<_> = parts
        .iter()
        .map(|ranges| send(&env, &catalog, "w-1", ranges))
        .collect();
    assert!(catalog.metadata().current_snapshot().is_none());
    commit(&env, &catalog, "w-1", messages).unwrap();
    let m = catalog.metadata();
    assert_eq!(m.snapshots().count(), 1);
    let snapshot = m.current_snapshot().unwrap();
    let counts = ["added-data-files", "added-records", "total-records"]
        .iter()
        .map(|k| snapshot.summary().additional_properties.get(*k).cloned())
        .collect();
    let ndv = ndv_by_field(&m, snapshot.snapshot_id())
        .into_iter()
        .collect();
    (read_back(&env, &catalog), counts, ndv)
}

#[test]
fn one_and_three_processes_write_the_same_table_in_one_snapshot() {
    let one = written_by(&[&[(0, 10), (10, 20), (20, 30)]]);
    assert_eq!(one.0, expected(0..30));
    assert_eq!(one.1[1].as_deref(), Some("30"));
    assert_eq!(one.2, BTreeMap::from([(1, 30), (2, 3), (3, 30)]));
    let three = written_by(&[&[(0, 10)], &[(10, 20)], &[(20, 30)]]);
    assert_eq!(three, one);
}

#[test]
fn a_part_dropped_before_its_message_deletes_its_files() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), true, &[]));
    let sink = part(&env, &catalog, "w-1", End::Drop);
    let (out, pool, _runner) = run(&env, sink, batches(&[(0, 10), (10, 20)]), None);
    out.unwrap();
    assert_eq!(settled(&pool), 0);
    assert_eq!(parquet_files(&env, true), Vec::<String>::new());
    assert!(catalog.metadata().current_snapshot().is_none());
}

/// Nothing is committed and the good message's files go; the refused one's stay, they may be another write's.
#[test]
fn a_refused_message_fails_the_write_and_deletes_the_good_ones_files() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    let other_write = send(&env, &catalog, "w-2", &[(0, 10)]);
    let kept = parquet_files(&env, false);
    assert_eq!(kept.len(), 1);
    let good = send(&env, &catalog, "w-1", &[(10, 20)]);
    assert_eq!(parquet_files(&env, false).len(), 2);
    let e = commit(&env, &catalog, "w-1", vec![good, other_write]).unwrap_err();
    assert!(e.to_string().contains("reached write w-1"), "{e}");
    assert_eq!(parquet_files(&env, false), kept);

    let good = send(&env, &catalog, "w-1", &[(10, 20)]);
    let e = commit(&env, &catalog, "w-1", vec![good.clone(), good]).unwrap_err();
    assert!(e.to_string().contains("was sent twice"), "{e}");
    assert_eq!(parquet_files(&env, false), kept);
    assert!(catalog.metadata().current_snapshot().is_none());
}

#[test]
fn a_message_of_another_table_or_partition_spec_is_refused() {
    let from = env();
    let theirs = Catalog::new(&create(&from, ixn_schema(), true, &[]));
    let message = send(&from, &theirs, "w-1", &[(0, 10)]);
    let env = env();
    let ours = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    let e = commit(&env, &ours, "w-1", vec![message.clone()]).unwrap_err();
    assert!(
        e.to_string().contains("an Iceberg write message of table"),
        "{e}"
    );
    assert!(!parquet_files(&from, false).is_empty());

    // The tuples of a partitioned table claimed for the unpartitioned one.
    let mut m = WriteMessage::decode(&message).unwrap();
    m.table = ours.metadata().uuid().to_string();
    for f in &mut m.files {
        f.location = format!("{}-none", f.location);
    }
    assert!(commit(&env, &ours, "w-1", vec![m.encode().unwrap()]).is_err());
    for f in &mut m.files {
        f.spec_id = 9;
    }
    let e = commit(&env, &ours, "w-1", vec![m.encode().unwrap()]).unwrap_err();
    assert!(e.to_string().contains("the unknown spec 9"), "{e}");
    assert!(ours.metadata().current_snapshot().is_none());
}

/// The model is `sink_tests`' `a_write_cancelled_during_its_commit_deletes_nothing`.
#[test]
fn an_unknown_commit_outcome_keeps_every_process_s_files() {
    let env = env();
    let catalog = Catalog::new(&create(&env, ixn_schema(), false, &[]));
    let messages = vec![
        send(&env, &catalog, "w-1", &[(0, 10)]),
        send(&env, &catalog, "w-1", &[(10, 20)]),
    ];
    let sent = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&sent);
    *catalog.observe.lock().unwrap() = Some(Box::new(move || seen.store(true, Ordering::SeqCst)));
    catalog.hang.store(true, Ordering::SeqCst);
    let sink = part(&env, &catalog, "w-1", End::Commit(messages));
    let (out, pool, _runner) = run(
        &env,
        sink,
        Batches::new(input_schema(), vec![]),
        Some(Box::new(move || sent.load(Ordering::SeqCst))),
    );
    assert!(out.is_err());
    assert_eq!(settled(&pool), 0);
    // Time for a wrong background delete to show.
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(parquet_files(&env, false).len(), 2);
}

/// A message with every kind of value.
fn message() -> WriteMessage {
    let partition = [
        Some(Literal::bool(true)),
        None,
        Some(Literal::int(-1)),
        Some(Literal::long(i64::MIN)),
        Some(Literal::float(-0.0_f32)),
        Some(Literal::float(f32::NAN)),
        Some(Literal::double(f64::NEG_INFINITY)),
        Some(Literal::string("é/=")),
        Some(Literal::binary(vec![0, 255])),
        Some(Literal::Primitive(PrimitiveLiteral::Int128(i128::MIN))),
        Some(Literal::Primitive(PrimitiveLiteral::UInt128(u128::MAX))),
    ];
    let file = WrittenDataFile {
        location: "file:/t/data/a.parquet".to_owned(),
        size: u64::MAX,
        rows: 7,
        metrics: FileMetrics {
            column_sizes: BTreeMap::from([(1, 40)]),
            value_counts: BTreeMap::from([(1, 7), (2, 7)]),
            null_counts: BTreeMap::from([(1, 0)]),
            nan_counts: BTreeMap::from([(2, 3)]),
            lower_bounds: BTreeMap::from([(1, vec![]), (2, vec![1, 2])]),
            upper_bounds: BTreeMap::from([(1, vec![9])]),
        },
        partition: Struct::from_iter(partition),
        spec_id: 3,
        split_offsets: Some(vec![4, 1 << 40]),
        sort_order_id: Some(2),
    };
    let plain = WrittenDataFile {
        partition: Struct::empty(),
        split_offsets: None,
        sort_order_id: None,
        ..file.clone()
    };
    WriteMessage {
        table: "uuid".to_owned(),
        schema_id: 5,
        write_id: "w".to_owned(),
        files: vec![file, plain],
        sketches: vec![
            None,
            Some(vec![(1, vec![1, 2, 3]), (2, vec![])]),
            Some(vec![]),
        ],
    }
}

#[test]
fn every_value_comes_back_unchanged() {
    let sent = message();
    let bytes = sent.encode().unwrap();
    let got = WriteMessage::decode(&bytes).unwrap();
    // Debug names every field; the bytes also tell apart the floats it prints alike.
    assert_eq!(format!("{got:?}"), format!("{sent:?}"));
    assert_eq!(got.encode().unwrap(), bytes);
}

#[test]
fn another_version_cut_or_longer_bytes_are_refused() {
    let bytes = message().encode().unwrap();
    for n in 0..bytes.len() {
        assert!(WriteMessage::decode(&bytes[..n]).is_err(), "cut at {n}");
    }
    let mut longer = bytes.clone();
    longer.push(0);
    let e = WriteMessage::decode(&longer).unwrap_err();
    assert!(e.to_string().contains("1 bytes left over"), "{e}");
    let mut newer = bytes;
    newer[..2].copy_from_slice(&(VERSION + 1).to_le_bytes());
    let e = WriteMessage::decode(&newer).unwrap_err();
    assert!(
        e.to_string().contains("version 2, this build reads 1"),
        "{e}"
    );
}

/// A count of 4 billion items over no bytes ends at once instead of reserving for them.
#[test]
fn a_count_is_not_trusted() {
    let mut bytes = WriteMessage {
        files: vec![],
        sketches: vec![],
        ..message()
    }
    .encode()
    .unwrap();
    let files = bytes.len() - 8;
    bytes[files..files + 4].fill(0xff);
    let e = WriteMessage::decode(&bytes).unwrap_err();
    assert!(e.to_string().contains("cut short"), "{e}");
}

#[test]
fn a_partition_value_no_tuple_holds_is_refused() {
    let mut m = message();
    let bad = Literal::Primitive(PrimitiveLiteral::AboveMax);
    m.files[0].partition = Struct::from_iter([Some(bad)]);
    assert!(m.encode().unwrap_err().to_string().contains("AboveMax"));
}
