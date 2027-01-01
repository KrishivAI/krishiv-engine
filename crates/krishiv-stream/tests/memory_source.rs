// SPDX-License-Identifier: Apache-2.0
//! The in-process memory source (Spark's `MemoryStream`): one epoch holds the batches added since the
//! previous cut, and a replay in the same process reads the same rows.
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_stream::sources::memory::MemorySource;
use krishiv_stream::{ReadLimit, ReadUnit, SplitEvent, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

/// The source never waits on I/O, so every future is ready when polled.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    loop {
        if let Poll::Ready(out) = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            return out;
        }
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]))
}

fn batch(values: &[i64]) -> RecordBatch {
    let column = Arc::new(Int64Array::from(values.to_vec()));
    RecordBatch::try_new(schema(), vec![column]).unwrap()
}

fn source() -> MemorySource {
    MemorySource::new(SourceId(1), schema())
}

fn split(source: &MemorySource) -> SplitId {
    block_on(source.splits()).unwrap().remove(0)
}

fn start(source: &MemorySource) -> SourceOffset {
    block_on(source.initial_offset(split(source), true)).unwrap()
}

fn cut(source: &MemorySource, from: &SourceOffset) -> SourceOffset {
    let starts = BTreeMap::from([(split(source), from.clone())]);
    let mut ends = block_on(source.latest_offset(&starts, &ReadLimit::All)).unwrap();
    ends.remove(&split(source)).unwrap()
}

fn units(source: &MemorySource, from: &SourceOffset, to: &SourceOffset) -> Vec<ReadUnit> {
    block_on(source.read_units(split(source), from.clone(), Some(to.clone()))).unwrap()
}

fn read(source: &MemorySource, from: &SourceOffset, to: &SourceOffset) -> Vec<i64> {
    let mut rows = Vec::new();
    for unit in units(source, from, to) {
        let mut reader = block_on(source.reader(unit)).unwrap();
        loop {
            match block_on(reader.next()).unwrap() {
                SplitEvent::Data(data) => {
                    let column = data.data().column(0);
                    rows.extend(column.as_primitive::<Int64Type>().values().iter());
                }
                SplitEvent::End => break,
                other => panic!("unexpected event {other:?}"),
            }
        }
    }
    rows
}

#[test]
fn an_epoch_without_new_batches_is_empty() {
    let source = source();
    let from = start(&source);
    let to = cut(&source, &from);
    assert_eq!(to, from);
    assert!(units(&source, &from, &to).is_empty());
}

#[test]
fn an_epoch_holds_the_batches_added_since_the_previous_cut() {
    let source = source();
    let from = start(&source);
    source.add(batch(&[1, 2])).unwrap();
    source.add(batch(&[3])).unwrap();
    let first = cut(&source, &from);
    source.add(batch(&[4])).unwrap();
    assert_eq!(read(&source, &from, &first), [1, 2, 3]);
    let second = cut(&source, &first);
    assert_eq!(read(&source, &first, &second), [4]);
}

#[test]
fn a_replay_reads_the_same_rows_after_later_adds_and_a_commit() {
    let source = source();
    let from = start(&source);
    source.add(batch(&[1])).unwrap();
    let to = cut(&source, &from);
    source.add(batch(&[2])).unwrap();
    let offsets = BTreeMap::from([(split(&source), to.clone())]);
    block_on(source.committed(&offsets)).unwrap();
    assert_eq!(read(&source, &from, &to), [1]);
    assert!(source.replayable());
    assert!(!source.committed_is_destructive());
}

#[test]
fn a_reader_reports_its_start_until_its_batch_is_read() {
    let source = source();
    let from = start(&source);
    source.add(batch(&[1])).unwrap();
    let to = cut(&source, &from);
    let unit = units(&source, &from, &to).remove(0);
    let mut reader = block_on(source.reader(unit)).unwrap();
    assert_eq!(reader.position(), from);
    block_on(reader.next()).unwrap();
    assert_eq!(reader.position(), to);
}

#[test]
fn a_batch_of_another_schema_is_refused() {
    let other = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, true)]));
    let wrong = RecordBatch::try_new(other, vec![Arc::new(Int32Array::from(vec![1]))]).unwrap();
    let error = source().add(wrong).unwrap_err();
    assert!(error.to_string().contains("schema"), "{error}");
}

#[test]
fn an_offset_from_another_process_is_refused() {
    let before = source();
    let from = start(&before);
    before.add(batch(&[1])).unwrap();
    let to = cut(&before, &from);
    let after = source();
    let error = block_on(after.read_units(split(&after), from, Some(to))).unwrap_err();
    assert!(error.to_string().contains("within one process"), "{error}");
    let starts = BTreeMap::from([(split(&after), cut(&before, &start(&before)))]);
    let error = block_on(after.latest_offset(&starts, &ReadLimit::All)).unwrap_err();
    assert!(error.to_string().contains("within one process"), "{error}");
}

#[test]
fn malformed_offsets_and_units_are_refused() {
    let source = source();
    let from = start(&source);
    let split = split(&source);
    let short = SourceOffset::new(1, &[0; 3]);
    assert!(block_on(source.read_units(split.clone(), short, Some(from.clone()))).is_err());
    let unknown = SourceOffset::new(99, &from.bytes);
    assert!(block_on(source.read_units(split.clone(), unknown, Some(from))).is_err());
    assert!(source.combine_positions(split.clone(), &[]).is_err());
    let unit = ReadUnit {
        split,
        index: 0,
        version: 99,
        descriptor: Arc::from([].as_slice()),
    };
    assert!(block_on(source.reader(unit)).is_err());
}

/// One event of a reader: its rows, or `None` while there is nothing to read.
fn next(reader: &mut Box<dyn krishiv_stream::SplitReader>) -> Option<Vec<i64>> {
    match block_on(reader.next()).unwrap() {
        SplitEvent::Data(data) => {
            let column = data.data().column(0);
            Some(column.as_primitive::<Int64Type>().values().to_vec())
        }
        SplitEvent::Idle => None,
        other => panic!("unexpected event {other:?}"),
    }
}

/// The continuous profile's read: no end is known, so the reader waits for batches added later.
#[test]
fn a_unit_without_an_end_reads_on_as_batches_are_added() {
    let source = source();
    source.add(batch(&[1])).unwrap();
    source.add(batch(&[2])).unwrap();
    let from = cut(&source, &start(&source));
    let mut open = block_on(source.read_units(split(&source), from.clone(), None)).unwrap();
    assert_eq!(open.len(), 1);
    let unit = open.remove(0);
    let mut reader = block_on(source.reader(unit.clone())).unwrap();
    assert_eq!(next(&mut reader), None);
    assert_eq!(reader.position(), from);
    source.add(batch(&[3])).unwrap();
    source.add(batch(&[4])).unwrap();
    assert_eq!(next(&mut reader), Some(vec![3]));
    let at = reader.position();
    assert_eq!(
        source
            .combine_positions(split(&source), &[(unit, at.clone())])
            .unwrap(),
        at
    );
    assert_eq!(read(&source, &at, &cut(&source, &at)), [4]);
    assert_eq!(next(&mut reader), Some(vec![4]));
    assert_eq!(next(&mut reader), None);
}

/// A replayed epoch reads one unit per batch: the position is the first batch not read.
#[test]
fn the_positions_of_a_replay_combine_to_the_first_batch_not_read() {
    let source = source();
    let from = start(&source);
    source.add(batch(&[1])).unwrap();
    let middle = cut(&source, &from);
    source.add(batch(&[2])).unwrap();
    let to = cut(&source, &from);
    let [first, second] = units(&source, &from, &to).try_into().unwrap();
    let combine = |one: &SourceOffset, two: &SourceOffset| {
        let units = [(second.clone(), two.clone()), (first.clone(), one.clone())];
        source.combine_positions(split(&source), &units)
    };
    assert_eq!(combine(&from, &middle).unwrap(), from);
    assert_eq!(combine(&middle, &middle).unwrap(), middle);
    assert_eq!(combine(&middle, &to).unwrap(), to);
    // The second batch was read and the first was not: no single offset says so.
    assert!(combine(&from, &to).is_err());
    // A position outside its unit, a hole between the units, another split's unit.
    assert!(combine(&to, &to).is_err());
    source.add(batch(&[3])).unwrap();
    let end = cut(&source, &from);
    let third = units(&source, &to, &end).remove(0);
    let hole = [(first.clone(), middle.clone()), (third, to.clone())];
    assert!(source.combine_positions(split(&source), &hole).is_err());
    let other = SplitId::new("other");
    assert!(source.combine_positions(other, &[(first, middle)]).is_err());
}

#[test]
fn the_memory_source_names_itself_and_refuses_a_foreign_offset() {
    let source = source();
    assert_eq!(source.id(), SourceId(1));
    assert_eq!(source.schema().fields().len(), 1);
    assert!(source.replayable());
    let split = split(&source);
    let foreign = SourceOffset::new(99, b"x");
    let starts = BTreeMap::from([(split, foreign)]);
    assert!(block_on(source.latest_offset(&starts, &ReadLimit::All)).is_err());
}

/// S4 §3.2: `AvailableNow` targets are the batches added before the run; a batch added after is
/// not read in the run, and a split the targets lack does not move.
#[test]
fn available_now_reads_up_to_the_targets_only() {
    let source = source();
    assert!(source.supports_available_now());
    let from = start(&source);
    source.add(batch(&[1, 2])).unwrap();
    let starts = BTreeMap::from([(split(&source), from.clone())]);
    let targets = block_on(source.prepare_available_now(&starts)).unwrap();
    source.add(batch(&[3])).unwrap();
    let ends = block_on(source.latest_offset_until(&starts, &ReadLimit::All, &targets)).unwrap();
    let to = ends[&split(&source)].clone();
    assert_eq!(read(&source, &from, &to), [1, 2]);
    let none =
        block_on(source.latest_offset_until(&starts, &ReadLimit::All, &BTreeMap::new())).unwrap();
    assert_eq!(none[&split(&source)], from);
}

#[test]
fn the_cut_is_the_head_and_a_later_cut_reaches_an_earlier_one() {
    let source = source();
    let from = start(&source);
    source.add(batch(&[1])).unwrap();
    let first = cut(&source, &from);
    let ends = BTreeMap::from([(split(&source), first.clone())]);
    assert_eq!(source.head(&ends), Some(ends));
    source.add(batch(&[2])).unwrap();
    let second = cut(&source, &first);
    let id = split(&source);
    assert!(source.reached(&id, &first, &first) && source.reached(&id, &second, &first));
    assert!(!source.reached(&id, &first, &second));
}
