// SPDX-License-Identifier: Apache-2.0
//! The contract of a streaming source on the connector SDK, over an in-memory source: offsets,
//! units and descriptors pass unchanged, errors keep their class and hide secrets.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_common::error::{ErrorClass, InvalidConfValueTimeZone, KrishivError};
use krishiv_connector_sdk as sdk;
use krishiv_connector_sdk::{BoxFuture, ConnectorError};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use super::{ConnectorSource, SourceFiles, storage, stream_context, stream_context_with_files};
use crate::source::{ReadLimit, SplitEvent, StreamSource};

type SdkOffsets = BTreeMap<sdk::SplitId, sdk::SourceOffset>;
type SdkResult<T> = std::result::Result<T, ConnectorError>;

fn schema_of(name: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]))
}

fn at(n: i64) -> sdk::SourceOffset {
    sdk::SourceOffset::new(3, &n.to_be_bytes())
}

fn place(offset: &sdk::SourceOffset) -> i64 {
    i64::from_be_bytes(offset.bytes.as_ref().try_into().expect("8 bytes"))
}

/// What a test makes the source do wrong.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// The reader fails with an engine class.
    Class,
    /// The reader's message holds the secret option.
    Secret,
    /// The reader returns a batch of another schema.
    Schema,
    /// No fault: the reader ends its split with the unit.
    Ends,
}

/// The numbers `0..10` in each of two splits, two units per range.
#[derive(Debug)]
struct Numbers {
    schema: SchemaRef,
    fault: Fault,
    limits: Mutex<Vec<sdk::ReadLimit>>,
    committed: Mutex<Vec<SdkOffsets>>,
}

struct NumbersReader {
    schema: SchemaRef,
    fault: Fault,
    next: i64,
    end: i64,
}

impl sdk::SplitReader for NumbersReader {
    fn next(&mut self) -> BoxFuture<'_, SdkResult<sdk::SplitEvent>> {
        Box::pin(async move {
            match self.fault {
                Fault::Class => {
                    return Err(krishiv_exec::connector::sdk_error(&time_zone_error()));
                }
                Fault::Secret => return Err(ConnectorError::io("login hunter2 refused")),
                Fault::None | Fault::Schema | Fault::Ends => {}
            }
            if self.next >= self.end && self.fault == Fault::Ends {
                return Ok(sdk::SplitEvent::SplitEnd);
            }
            if self.next >= self.end {
                return Ok(sdk::SplitEvent::End);
            }
            let schema = if self.fault == Fault::Schema {
                schema_of("other")
            } else {
                Arc::clone(&self.schema)
            };
            let rows = Int64Array::from(vec![self.next]);
            self.next += 1;
            RecordBatch::try_new(schema, vec![Arc::new(rows)])
                .map(sdk::SplitEvent::Data)
                .map_err(|e| ConnectorError::io(e.to_string()))
        })
    }

    fn position(&self) -> sdk::SourceOffset {
        at(self.next)
    }
}

impl sdk::StreamSource for Numbers {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn replayable(&self) -> bool {
        true
    }
    fn splits(&self) -> BoxFuture<'_, SdkResult<Vec<sdk::SplitId>>> {
        Box::pin(async { Ok(vec![sdk::SplitId::new("a"), sdk::SplitId::new("b")]) })
    }
    fn initial_offset(
        &self,
        _: sdk::SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, SdkResult<sdk::SourceOffset>> {
        Box::pin(async move { Ok(at(if at_query_start { 0 } else { 1 })) })
    }
    fn latest_offset<'a>(
        &'a self,
        start: &'a SdkOffsets,
        limit: &'a sdk::ReadLimit,
    ) -> BoxFuture<'a, SdkResult<SdkOffsets>> {
        self.limits.lock().expect("limits").push(limit.clone());
        Box::pin(async move { Ok(start.keys().map(|s| (s.clone(), at(10))).collect()) })
    }
    fn refuses_bounded_triggers(&self) -> bool {
        true
    }
    fn supports_available_now(&self) -> bool {
        true
    }
    fn prepare_available_now<'a>(
        &'a self,
        start: &'a SdkOffsets,
    ) -> BoxFuture<'a, SdkResult<SdkOffsets>> {
        Box::pin(async move { Ok(start.keys().map(|s| (s.clone(), at(6))).collect()) })
    }
    fn latest_offset_until<'a>(
        &'a self,
        start: &'a SdkOffsets,
        limit: &'a sdk::ReadLimit,
        until: &'a SdkOffsets,
    ) -> BoxFuture<'a, SdkResult<SdkOffsets>> {
        self.limits.lock().expect("limits").push(limit.clone());
        Box::pin(async move {
            if start.len() != until.len() {
                return Err(ConnectorError::io("hunter2 has no target"));
            }
            Ok(until.clone())
        })
    }
    fn read_units(
        &self,
        split: sdk::SplitId,
        from: sdk::SourceOffset,
        to: Option<sdk::SourceOffset>,
    ) -> BoxFuture<'_, SdkResult<Vec<sdk::ReadUnit>>> {
        Box::pin(async move {
            let (from, to) = (place(&from), to.map_or(10, |o| place(&o)));
            let middle = i64::midpoint(from, to);
            let unit = |index, from: i64, to: i64| {
                let descriptor = [from.to_be_bytes(), to.to_be_bytes()].concat();
                sdk::ReadUnit::new(split.clone(), index, 5, &descriptor)
            };
            Ok(vec![unit(0, from, middle), unit(1, middle, to)])
        })
    }
    fn reader(&self, unit: sdk::ReadUnit) -> BoxFuture<'_, SdkResult<Box<dyn sdk::SplitReader>>> {
        Box::pin(async move {
            assert_eq!(unit.version, 5, "the descriptor's version comes back");
            let word = |r: std::ops::Range<usize>| {
                i64::from_be_bytes(unit.descriptor[r].try_into().expect("8 bytes"))
            };
            Ok(Box::new(NumbersReader {
                schema: Arc::clone(&self.schema),
                fault: self.fault,
                next: word(0..8),
                end: word(8..16),
            }) as Box<dyn sdk::SplitReader>)
        })
    }
    fn combine_positions(
        &self,
        _: &sdk::SplitId,
        units: &[(sdk::ReadUnit, sdk::SourceOffset)],
    ) -> SdkResult<sdk::SourceOffset> {
        let last = units.iter().max_by_key(|(unit, _)| unit.index);
        last.map(|(_, offset)| offset.clone())
            .ok_or_else(|| ConnectorError::io("no unit"))
    }
    fn committed<'a>(&'a self, offsets: &'a SdkOffsets) -> BoxFuture<'a, SdkResult<()>> {
        Box::pin(async move {
            self.committed
                .lock()
                .expect("committed")
                .push(offsets.clone());
            Ok(())
        })
    }
    fn committed_is_destructive(&self) -> bool {
        true
    }
}

fn time_zone_error() -> KrishivError {
    InvalidConfValueTimeZone {
        conf_name: "zone".to_owned(),
        conf_value: "nowhere".to_owned(),
    }
    .into()
}

fn numbers(fault: Fault) -> (ConnectorSource, Arc<Numbers>) {
    let inner = Arc::new(Numbers {
        schema: schema_of("n"),
        fault,
        limits: Mutex::default(),
        committed: Mutex::default(),
    });
    let mut options = sdk::Options::new();
    options.insert(
        "password",
        sdk::OptionValue::Secret(sdk::Secret::new("hunter2")),
    );
    let source = ConnectorSource::new(SourceId(4), "numbers", options, Arc::clone(&inner) as _);
    (source, inner)
}

fn split(name: &str) -> SplitId {
    SplitId(Arc::from(name))
}

fn offset(n: i64) -> SourceOffset {
    SourceOffset {
        version: 3,
        bytes: Arc::from(n.to_be_bytes()),
    }
}

async fn first_event(source: &ConnectorSource) -> krishiv_exec::Result<SplitEvent> {
    let units = source.read_units(split("a"), offset(0), None).await?;
    source.reader(units[0].clone()).await?.next().await
}

#[tokio::test]
async fn an_epoch_reads_every_row_once_and_its_positions_combine_to_the_end() {
    let (source, inner) = numbers(Fault::None);
    assert_eq!(source.id(), SourceId(4));
    assert!(source.replayable() && source.committed_is_destructive() && !source.may_lose());
    let splits = source.splits().await.expect("splits");
    assert_eq!(splits, [split("a"), split("b")]);

    let mut start = BTreeMap::new();
    for s in splits {
        let from = source.initial_offset(s.clone(), true).await.expect("start");
        assert_eq!(from, offset(0));
        start.insert(s, from);
    }
    let limit = ReadLimit::Composite(vec![ReadLimit::MaxRows(7), ReadLimit::All]);
    let end = source.latest_offset(&start, &limit).await.expect("end");
    assert_eq!(
        format!("{:?}", inner.limits.lock().expect("limits")),
        "[Composite([MaxRows(7), All])]"
    );

    let ranges: BTreeMap<_, _> = start
        .iter()
        .map(|(s, from)| (s.clone(), (from.clone(), end[s].clone())))
        .collect();
    let units = source.read_epoch_units(&ranges).await.expect("units");
    let again = source.read_epoch_units(&ranges).await.expect("units");
    assert_eq!(units, again, "a replay reads the same units");
    assert_eq!(units.len(), 4);

    for name in ["a", "b"] {
        let (mut seen, mut positions) = (Vec::new(), Vec::new());
        for unit in units.iter().filter(|u| u.split == split(name)) {
            let mut reader = source.reader(unit.clone()).await.expect("reader");
            while let SplitEvent::Data(batch) = reader.next().await.expect("event") {
                let column = batch.data().column(0).as_any();
                let column = column.downcast_ref::<Int64Array>().expect("longs");
                seen.extend(column.values().iter().copied());
            }
            positions.push((unit.clone(), reader.position()));
        }
        assert_eq!(seen, (0..10).collect::<Vec<_>>());
        let combined = source.combine_positions(split(name), &positions);
        assert_eq!(combined.expect("combined"), end[&split(name)]);
    }

    source.committed(&end).await.expect("committed");
    let committed = inner.committed.lock().expect("committed");
    let expected: SdkOffsets = ["a", "b"].map(|s| (sdk::SplitId::new(s), at(10))).into();
    assert_eq!(*committed, [expected]);
}

#[tokio::test]
async fn an_available_now_run_passes_its_targets_and_limit_both_ways() {
    let (source, inner) = numbers(Fault::None);
    assert!(source.supports_available_now() && source.refuses_bounded_triggers());
    let start = BTreeMap::from([(split("a"), offset(2))]);
    let until = source.prepare_available_now(&start).await.expect("targets");
    assert_eq!(until, BTreeMap::from([(split("a"), offset(6))]));
    let limit = ReadLimit::MaxRows(3);
    let end = source.latest_offset_until(&start, &limit, &until).await;
    assert_eq!(end.expect("end"), until);
    assert_eq!(
        *inner.limits.lock().expect("limits"),
        [sdk::ReadLimit::MaxRows(3)]
    );

    let none = BTreeMap::new();
    let end = source.latest_offset_until(&start, &limit, &none).await;
    let e = end.expect_err("no target");
    assert_eq!(e.error_class(), ErrorClass::KrishivConnectorIo);
    assert!(!e.to_string().contains("hunter2"), "{e}");
}

#[tokio::test]
async fn the_end_of_a_split_is_not_the_end_of_a_unit() {
    for (fault, ends) in [(Fault::Ends, true), (Fault::None, false)] {
        let (source, _) = numbers(fault);
        let units = source.read_units(split("a"), offset(0), Some(offset(0)));
        let unit = units.await.expect("units")[0].clone();
        let mut reader = source.reader(unit).await.expect("reader");
        let event = reader.next().await.expect("event");
        assert_eq!(matches!(event, SplitEvent::SplitEnd), ends, "{event:?}");
    }
}

#[tokio::test]
async fn a_reader_error_keeps_its_class_and_message() {
    let (source, _) = numbers(Fault::Class);
    let e = first_event(&source).await.expect_err("the reader fails");
    assert_eq!(e.error_class(), ErrorClass::InvalidConfValueTimeZone);
    assert_eq!(e.to_string(), time_zone_error().to_string());
}

#[tokio::test]
async fn a_secret_option_never_reaches_an_error() {
    let (source, _) = numbers(Fault::Secret);
    let e = first_event(&source).await.expect_err("the reader fails");
    assert_eq!(e.error_class(), ErrorClass::KrishivConnectorIo);
    let text = format!("{e} {e:?}");
    assert!(
        text.contains("numbers") && !text.contains("hunter2"),
        "{text}"
    );
}

#[tokio::test]
async fn a_batch_of_another_schema_is_refused() {
    let (source, _) = numbers(Fault::Schema);
    let e = first_event(&source).await.expect_err("another schema");
    assert!(e.to_string().contains("another schema"), "{e}");
}

#[tokio::test]
async fn the_context_offers_java_patterns_time_strings_memory_and_the_blocking_pool() {
    let task = krishiv_exec::testing::standalone_task_context().expect("task");
    let context = stream_context(krishiv_exec::connector::context_host(
        Arc::clone(task.query()),
        Arc::clone(task.executor()),
        krishiv_memory::ConsumerHandle::register(
            Arc::clone(task.query().pool()),
            "connector",
            None,
        ),
    ));
    let pattern = context
        .java_pattern("^top\\p{Lower}c-[0-9]+$")
        .expect("pattern");
    assert!(pattern.is_match("topic-12").expect("match"));
    assert!(!pattern.is_match("topic-x").expect("match"));
    let bad = context.java_pattern("(").expect_err("not a pattern");
    assert_eq!(bad.class, "INVALID_PARAMETER_VALUE.PATTERN");

    assert_eq!(context.duration_ms("2min").expect("time"), 120_000);
    assert!(context.duration_ms("soon").is_err());

    let lease = context.reserve(1024).expect("memory");
    drop(lease);
    assert_eq!(context.spawn_blocking(|| 7).await.expect("job"), 7);
}

#[tokio::test]
async fn a_cancelled_query_runs_no_new_blocking_job_of_a_source() {
    let task = krishiv_exec::testing::standalone_task_context().expect("task");
    let context = stream_context(krishiv_exec::connector::context_host(
        Arc::clone(task.query()),
        Arc::clone(task.executor()),
        krishiv_memory::ConsumerHandle::register(
            Arc::clone(task.query().pool()),
            "connector",
            None,
        ),
    ));
    task.query().cancel();
    // A background task polled as it is aborted may still ask for one, after the stream saw none.
    let ran = Arc::new(Mutex::new(false));
    let seen = Arc::clone(&ran);
    let refused = context
        .spawn_blocking(move || *seen.lock().expect("lock") = true)
        .await
        .expect_err("cancelled");
    assert_eq!(refused.kind, ConnectorError::cancelled().kind);
    assert!(!*ran.lock().expect("lock"));
}

/// Tells when it is dropped, which is when the work that owns it ends or is stopped.
struct TellsDrop(Option<tokio::sync::oneshot::Sender<()>>);

impl Drop for TellsDrop {
    fn drop(&mut self) {
        if let Some(tell) = self.0.take() {
            let _ = tell.send(());
        }
    }
}

#[tokio::test]
async fn a_source_keeps_files_and_runs_work_until_it_is_dropped_or_the_query_is_cancelled() {
    let task = krishiv_exec::testing::standalone_task_context().expect("task");
    let host = krishiv_exec::connector::context_host(
        Arc::clone(task.query()),
        Arc::clone(task.executor()),
        krishiv_memory::ConsumerHandle::register(
            Arc::clone(task.query().pool()),
            "connector",
            None,
        ),
    );
    let without = stream_context(Arc::clone(&host));
    assert!(without.state().is_err());
    assert!(without.spool().is_err());

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let path = object_store::path::Path::from;
    let root = crate::checkpoint_root::CheckpointRoot::new(Arc::clone(&store), path("state"));
    let context = stream_context_with_files(
        host,
        SourceFiles {
            state: Arc::new(storage::CheckpointState::new(root)),
            spool: Arc::new(storage::ObjectSpool::new(store, path("run"))),
        },
    );
    let state = context.state().expect("state");
    state
        .create("1.json", "test", 1, "{}".to_owned())
        .await
        .expect("written");
    assert_eq!(state.list().await.expect("names"), ["1.json"]);
    assert!(context.spool().is_ok());

    // Work that never ends by itself, and that tells when it is gone.
    let forever = || {
        let (tell, gone) = tokio::sync::oneshot::channel();
        let held = TellsDrop(Some(tell));
        let work = context.spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        });
        (work.expect("spawned"), gone)
    };
    let (work, gone) = forever();
    drop(work);
    gone.await.expect("stopped by the drop");

    let (_work, gone) = forever();
    task.query().cancel();
    gone.await.expect("stopped by the cancellation");
}
