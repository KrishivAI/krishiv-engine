// SPDX-License-Identifier: Apache-2.0
//! The state protocol against a real stateful operator: scripts of requests stand in for the Python worker.

use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType as ArrowType, Field, TimeUnit};
use krishiv_exec::LocalState;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::{MemoryBackend, StateOperatorId};
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::operator::{EmitStep, EmitTrigger, StreamStateOp};
use krishiv_stream::state_layout::OperatorLayout;
use krishiv_stream::stateful::{
    Call, CallStep, ProcessorCaller, ProcessorKind, ProcessorSpec, StatefulOperator,
    StatefulOperatorSpec, TimeMode, expired_values,
};
use krishiv_types::StructField;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use wire::list_state_call::Method as List;
use wire::map_state_call::Method as Map;
use wire::state_request::Method as Request;
use wire::stateful_processor_call::Method as Processor;
use wire::value_state_call::Method as Value;

use super::super::pickle::Writer;
use super::*;

type Step<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
type Script = for<'a> fn(Client<'a>, &'a Call) -> Step<'a>;

/// The worker's end: sends requests to the protocol and reads the answers.
struct Client<'a> {
    protocol: &'a mut StateProtocol,
    state: &'a mut KeyedStateServer,
}

/// The layout of an operator with one key of type `key`.
fn layout(key: DataType) -> OperatorLayout {
    let name = StatefulOperator::state_name(&[key]).expect("a state name");
    OperatorLayout::assign([name.as_str()], &BTreeMap::new(), &mut 0).expect("a slot")
}

/// A row of one integer, pickled.
fn one(value: i64) -> Vec<u8> {
    let mut out = Writer::new();
    out.mark();
    out.int(value);
    out.tuple();
    out.finish()
}

fn long_schema(name: &str) -> StructType {
    StructType::new([StructField::new(name, DataType::Long, true)])
}

/// The same row as the protocol answers it: as Spark's converter pickles a row of the schema.
fn answered(name: &str, value: i64) -> Vec<u8> {
    let codec = RowCodec::new(&long_schema(name), false).unwrap();
    let rows = codec.decode(&[&one(value)]).unwrap();
    let rows: Vec<&[u8]> = rows.iter().map(|row| &row[..]).collect();
    codec.encode(&rows).unwrap().remove(0)
}

fn json(name: &str) -> String {
    DataType::Struct(long_schema(name)).json()
}

fn command(name: &str) -> wire::StateCallCommand {
    wire::StateCallCommand {
        state_name: name.to_owned(),
        schema: json("a"),
        map_state_value_schema: json("b"),
        ttl: None,
    }
}

impl Client<'_> {
    async fn send(&mut self, method: Request) -> Result<Vec<u8>> {
        let request = wire::StateRequest {
            version: 0,
            method: Some(method),
        }
        .encode_to_vec();
        self.protocol.answer(self.state, 0, &request).await
    }

    /// The status and the message of an answer; every answer type has them in the same two fields.
    async fn status(&mut self, method: Request) -> (i32, String) {
        let answer = self.plain(method).await;
        (answer.status_code, answer.error_message)
    }

    async fn plain(&mut self, method: Request) -> wire::StateResponse {
        wire::StateResponse::decode(self.send(method).await.unwrap().as_slice()).unwrap()
    }

    async fn ok(&mut self, method: Request) {
        assert_eq!(self.status(method).await, (0, String::new()));
    }

    async fn refused(&mut self, method: Request) -> String {
        self.send(method).await.unwrap_err().to_string()
    }

    async fn key(&mut self, key: i64) {
        self.ok(set_key(key)).await;
    }

    async fn list(&mut self, iterator: &str) -> wire::StateResponseWithListGet {
        let get = List::ListStateGet(wire::ListStateGet {
            iterator_id: iterator.to_owned(),
        });
        wire::StateResponseWithListGet::decode(self.send(list("l", get)).await.unwrap().as_slice())
            .unwrap()
    }

    async fn timers(&mut self, method: Request) -> wire::StateResponseWithTimer {
        wire::StateResponseWithTimer::decode(self.send(method).await.unwrap().as_slice()).unwrap()
    }

    async fn long(&mut self, clock: wire::timer_value_request::Method) -> i64 {
        let request = wire::timer_request::Method::TimerValueRequest(wire::TimerValueRequest {
            method: Some(clock),
        });
        let answer = self.send(timer(request)).await.unwrap();
        wire::StateResponseWithLongTypeVal::decode(answer.as_slice())
            .unwrap()
            .value
    }
}

fn set_key(key: i64) -> Request {
    use wire::implicit_grouping_key_request::Method;
    let method = Some(Method::SetImplicitKey(wire::SetImplicitKey {
        key: one(key),
    }));
    Request::ImplicitGroupingKeyRequest(wire::ImplicitGroupingKeyRequest { method })
}

fn processor(method: Processor) -> Request {
    Request::StatefulProcessorCall(wire::StatefulProcessorCall {
        method: Some(method),
    })
}

fn timer(method: wire::timer_request::Method) -> Request {
    Request::TimerRequest(wire::TimerRequest {
        method: Some(method),
    })
}

fn own_timers(method: wire::timer_state_call_command::Method) -> Request {
    processor(Processor::TimerStateCall(wire::TimerStateCallCommand {
        method: Some(method),
    }))
}

fn register(expiry_timestamp_ms: i64) -> Request {
    own_timers(wire::timer_state_call_command::Method::Register(
        wire::RegisterTimer {
            expiry_timestamp_ms,
        },
    ))
}

fn list_timers(iterator: &str) -> Request {
    own_timers(wire::timer_state_call_command::Method::List(
        wire::ListTimers {
            iterator_id: iterator.to_owned(),
        },
    ))
}

fn expired(iterator: &str) -> Request {
    timer(wire::timer_request::Method::ExpiryTimerRequest(
        wire::ExpiryTimerRequest {
            iterator_id: iterator.to_owned(),
            expiry_timestamp_ms: 0,
        },
    ))
}

fn variable(method: wire::state_variable_request::Method) -> Request {
    Request::StateVariableRequest(wire::StateVariableRequest {
        method: Some(method),
    })
}

fn value(name: &str, method: Value) -> Request {
    let call = wire::ValueStateCall {
        state_name: name.to_owned(),
        method: Some(method),
    };
    variable(wire::state_variable_request::Method::ValueStateCall(call))
}

fn list(name: &str, method: List) -> Request {
    let call = wire::ListStateCall {
        state_name: name.to_owned(),
        method: Some(method),
    };
    variable(wire::state_variable_request::Method::ListStateCall(call))
}

fn map(name: &str, method: Map) -> Request {
    let call = wire::MapStateCall {
        state_name: name.to_owned(),
        method: Some(method),
    };
    variable(wire::state_variable_request::Method::MapStateCall(call))
}

fn append(values: impl IntoIterator<Item = i64>) -> Request {
    let value = values.into_iter().map(one).collect();
    list(
        "l",
        List::AppendList(wire::AppendList {
            value,
            fetch_with_arrow: false,
        }),
    )
}

/// The protocol as the operator's processor. It defines `v`, `l` and `m`, then each call runs the script.
struct Scripted {
    script: Script,
    runs: Arc<AtomicUsize>,
    protocol: StateProtocol,
    spec: Option<ProcessorSpec>,
    call: Option<Call>,
}

impl ProcessorCaller for Scripted {
    fn open<'a>(
        &'a mut self,
        spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.spec = Some(spec.clone());
        Box::pin(async move {
            let mut client = Client {
                protocol: &mut self.protocol,
                state,
            };
            client
                .ok(processor(Processor::GetValueState(command("v"))))
                .await;
            client
                .ok(processor(Processor::GetListState(command("l"))))
                .await;
            client
                .ok(processor(Processor::GetMapState(command("m"))))
                .await;
            let again = client
                .status(processor(Processor::GetListState(command("l"))))
                .await;
            assert_eq!(again, (1, "List state l already exists".to_owned()));
            let ttl = Some(wire::TtlConfig { duration_ms: 5 });
            let ttl = wire::StateCallCommand {
                ttl,
                ..command("t")
            };
            // A time mode without a time to live refuses it: the error ends `init`.
            let answer = client
                .send(processor(Processor::GetValueState(ttl)))
                .await?;
            let answer = wire::StateResponse::decode(answer.as_slice()).unwrap();
            assert_eq!((answer.status_code, answer.error_message.as_str()), (0, ""));
            let ttl = wire::StateCallCommand {
                ttl: Some(wire::TtlConfig { duration_ms: -5 }),
                ..command("u")
            };
            let refused = client
                .refused(processor(Processor::GetValueState(ttl)))
                .await;
            assert!(
                refused.contains("STATEFUL_PROCESSOR_TTL_DURATION_MUST_BE_POSITIVE"),
                "{refused}"
            );
            let bad = wire::StateCallCommand {
                schema: "\"long\"".to_owned(),
                ..command("u")
            };
            let refused = client
                .refused(processor(Processor::GetValueState(bad)))
                .await;
            assert!(
                refused.contains("a state schema of type BIGINT"),
                "{refused}"
            );
            Ok(())
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        let spec = self.spec.as_ref().unwrap();
        let (columns, rows, expiry) = match &call {
            Call::InitialState(rows) | Call::Data(rows) => (
                spec.key_columns(rows.keys.iter().map(|span| &span.key))?,
                rows.keys.len(),
                vec![],
            ),
            Call::Timers(timers) | Call::TimedOut(timers) => (
                spec.key_columns(timers.iter().map(|timer| &timer.key))?,
                timers.len(),
                timers.iter().map(|timer| timer.expiry_ms).collect(),
            ),
            Call::Complete => (vec![], 0, vec![]),
        };
        self.protocol.start_call(&columns, rows, &expiry)?;
        self.call = Some(call);
        Ok(())
    }

    fn step<'a>(
        &'a mut self,
        state: &'a mut KeyedStateServer,
    ) -> Pin<Box<dyn Future<Output = Result<CallStep>> + Send + 'a>> {
        Box::pin(async move {
            let call = self.call.take().unwrap();
            if !matches!(call, Call::Complete) {
                (self.script)(
                    Client {
                        protocol: &mut self.protocol,
                        state,
                    },
                    &call,
                )
                .await;
                self.runs.fetch_add(1, Ordering::Relaxed);
            }
            self.protocol.end_call();
            Ok(CallStep::Done)
        })
    }
}

struct Run {
    operator: StatefulOperator,
    local: LocalState,
    runs: Arc<AtomicUsize>,
}

fn parser() -> SchemaParser {
    Arc::new(|text| {
        assert_eq!(text, "a LONG");
        Ok(long_schema("a"))
    })
}

impl Run {
    async fn new(script: Script) -> Self {
        let opened = Self::open(script, TimeMode::ProcessingTime, false).await;
        opened.unwrap()
    }

    async fn open(script: Script, mode: TimeMode, event_time_ttl: bool) -> Result<Self> {
        let long = |name| Field::new(name, ArrowType::Int64, true);
        let time = Field::new(
            "ts",
            ArrowType::Timestamp(TimeUnit::Microsecond, None),
            true,
        );
        let runs = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&runs);
        let callers = move || {
            let protocol = StateProtocol::new(&long_schema("k"), true, parser())?;
            let runs = Arc::clone(&counter);
            Ok(Box::new(Scripted {
                script,
                runs,
                protocol,
                spec: None,
                call: None,
            }) as Box<dyn ProcessorCaller>)
        };
        let operator = StatefulOperator::new(StatefulOperatorSpec {
            operator: StateOperatorId(3),
            layout: layout(DataType::Long),
            processor: ProcessorSpec {
                kind: ProcessorKind::TransformWithState(mode),
                event_time_ttl,
                output_mode: OutputMode::Update,
                key_fields: vec![long("k")].into(),
                input_schema: Arc::new(Schema::new(vec![long("k"), time])),
                output_schema: Arc::new(Schema::new(vec![long("n")])),
                initial_state_schema: None,
            },
            key_ordinals: vec![0],
            key_types: vec![DataType::Long],
            initial_state_key_ordinals: vec![],
            event_time: Some(1),
            backend: Arc::new(MemoryBackend::new()),
            restore: None,
            callers: Arc::new(callers),
            max_rows_per_call: 1_000,
        })
        .unwrap();
        let context = StreamTaskContext {
            query: QueryId(7),
            task: TaskId {
                fragment: 0,
                partition: 0,
            },
            generation: 0,
            writer: krishiv_stream::WriterId([1; 16]),
            conf: Arc::new(BTreeMap::new()),
            key_groups: 0..KEY_GROUPS,
            released: krishiv_stream::ReleasedThrough::default(),
            exec: krishiv_exec::testing::standalone_task_context().unwrap(),
        };
        let mut local = operator.local_state(&context).await?;
        // The first epoch takes the caller and runs `init`.
        let first = EpochContext {
            epoch: EpochId(0),
            batch_timestamp_us: 0,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
        };
        operator
            .emit(&EmitTrigger::EpochStart(Arc::new(first)), &mut local)
            .await?;
        Ok(Self {
            operator,
            local,
            runs,
        })
    }

    /// One epoch at `now_ms` with a row for each key; the watermark is 7 ms.
    async fn epoch(&mut self, epoch: u64, now_ms: i64, keys: &[i64]) {
        let epoch = EpochId(epoch);
        let watermark = WatermarkView {
            for_late_events_us: i64::MIN,
            for_eviction_us: 7_000,
        };
        let context = EpochContext {
            epoch,
            batch_timestamp_us: now_ms * 1_000,
            watermark,
        };
        self.operator
            .emit(&EmitTrigger::EpochStart(Arc::new(context)), &mut self.local)
            .await
            .unwrap();
        if !keys.is_empty() {
            let schema = Arc::clone(&self.operator_input());
            let times = TimestampMicrosecondArray::from(vec![1; keys.len()]);
            let columns: Vec<ArrayRef> =
                vec![Arc::new(Int64Array::from(keys.to_vec())), Arc::new(times)];
            let batch = Batch::new(RecordBatch::try_new(schema, columns).unwrap());
            self.operator.process(0, &batch, &mut self.local).unwrap();
        }
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch,
            kind: BarrierKind::Checkpoint,
        });
        while !matches!(
            self.operator.emit(&barrier, &mut self.local).await.unwrap(),
            EmitStep::Done(_)
        ) {}
    }

    fn operator_input(&self) -> Arc<Schema> {
        let time = ArrowType::Timestamp(TimeUnit::Microsecond, None);
        Arc::new(Schema::new(vec![
            Field::new("k", ArrowType::Int64, true),
            Field::new("ts", time, true),
        ]))
    }

    fn calls(&self) -> usize {
        self.runs.load(Ordering::Relaxed)
    }
}

/// The scripted processor gives one variable a time to live.
#[tokio::test]
async fn a_time_to_live_in_event_time_needs_the_opt_in() {
    let open = async |mode, event_time_ttl| {
        let run = Run::open(|_, _| Box::pin(async {}), mode, event_time_ttl).await;
        run.map(|_| ()).map_err(|error| error.to_string())
    };
    open(TimeMode::EventTime, true).await.unwrap();
    for (mode, event_time_ttl) in [
        (TimeMode::EventTime, false),
        (TimeMode::None, false),
        (TimeMode::None, true),
    ] {
        let error = open(mode, event_time_ttl).await.unwrap_err();
        assert!(
            error.contains("STATEFUL_PROCESSOR_INCORRECT_TIME_MODE_TO_ASSIGN_TTL")
                && error.contains(mode.spark_name()),
            "{error}"
        );
    }
}

/// Runs the script in one data call over the keys 1 and 2.
async fn run(script: Script) {
    let mut run = Run::new(script).await;
    run.epoch(0, 100, &[1, 2]).await;
    assert_eq!(run.calls(), 1);
}

/// `groupBy()` without columns has one group, whose key is a row of no columns.
#[test]
fn a_call_without_grouping_columns_has_one_key() {
    let mut protocol = StateProtocol::new(&StructType::new(vec![]), true, parser()).unwrap();
    protocol.start_call(&[], 1, &[]).unwrap();
    assert_eq!(protocol.keys.len(), 1);
    protocol.start_call(&[], 1, &[5]).unwrap();
    assert_eq!((protocol.keys.len(), protocol.expired.len()), (1, 1));
    protocol.start_call(&[], 0, &[]).unwrap();
    assert!(protocol.keys.is_empty());
}

/// A worker names a key by its number: among the keys of a call, or among its expired timers.
#[test]
fn a_key_can_be_named_by_its_number() {
    let number = |n: i64| {
        let mut out = Writer::new();
        out.int(n);
        out.finish()
    };
    let mut protocol = StateProtocol::new(&long_schema("k"), true, parser()).unwrap();
    let keys: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(vec![7, 8, 7]))];
    protocol.start_call(&keys[..], 3, &[]).unwrap();
    assert_eq!(protocol.key_at(&number(1)).unwrap(), Some(1));
    assert_eq!(protocol.key_at(&one(8)).unwrap(), Some(1));
    assert_eq!(protocol.key_at(&number(3)).unwrap(), None);
    assert_eq!(protocol.key_at(&number(-1)).unwrap(), None);
    // The worker counts the timers it was given, and so not those that are not due for it.
    protocol.start_call(&keys[..], 3, &[90, 5, 6]).unwrap();
    protocol.keep_expired(50);
    assert_eq!(protocol.key_at(&number(0)).unwrap(), Some(1));
    assert_eq!(protocol.key_at(&number(1)).unwrap(), Some(0));
    assert_eq!(protocol.key_at(&number(2)).unwrap(), None);
    protocol.end_call();
    assert_eq!(protocol.key_at(&number(0)).unwrap(), None);
}

#[tokio::test]
async fn value_state_round_trips_for_each_key() {
    run(|mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            let missing = (2, "state v doesn't exist".to_owned());
            assert_eq!(
                c.status(value("v", Value::Exists(wire::Exists {}))).await,
                missing
            );
            assert_eq!(
                c.plain(value("v", Value::Get(wire::Get {}))).await.value,
                Vec::<u8>::new()
            );
            c.ok(value(
                "v",
                Value::ValueStateUpdate(wire::ValueStateUpdate { value: one(41) }),
            ))
            .await;
            c.ok(value("v", Value::Exists(wire::Exists {}))).await;
            c.key(2).await;
            assert_eq!(
                c.status(value("v", Value::Exists(wire::Exists {}))).await,
                missing
            );
            c.key(1).await;
            assert_eq!(
                c.plain(value("v", Value::Get(wire::Get {}))).await.value,
                answered("a", 41)
            );
            c.ok(value("v", Value::Clear(wire::Clear {}))).await;
            assert_eq!(
                c.status(value("v", Value::Exists(wire::Exists {}))).await,
                missing
            );
            // The name is of a value state, so no list state has it.
            let other = c.status(list("v", List::Exists(wire::Exists {}))).await;
            assert_eq!(other, (1, "List state v is not initialized.".to_owned()));
        })
    })
    .await;
}

#[tokio::test]
async fn a_value_with_a_time_to_live_expires() {
    let script: Script = |mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            let now = c
                .long(wire::timer_value_request::Method::GetProcessingTimer(
                    wire::GetProcessingTime {},
                ))
                .await;
            let get = value("t", Value::Get(wire::Get {}));
            let there = c.status(value("t", Value::Exists(wire::Exists {}))).await.0;
            let read = c.plain(get).await.value;
            if now == 104 {
                assert_eq!((there, read), (0, answered("a", 8)), "one before its end");
                return;
            }
            assert_eq!((there, read), (2, Vec::new()), "at {now}");
            let update = wire::ValueStateUpdate { value: one(8) };
            c.ok(value("t", Value::ValueStateUpdate(update))).await;
        })
    };
    let mut run = Run::new(script).await;
    for (epoch, now_ms) in [(0, 100), (1, 104), (2, 105)] {
        run.epoch(epoch, now_ms, &[1]).await;
    }
    assert_eq!(run.calls(), 3);
    // The sweep of epoch 2 follows its write, which moved the expiry time to 110.
    assert_eq!(expired_values(&mut run.local).unwrap(), 0);
    run.epoch(3, 110, &[]).await;
    assert_eq!(expired_values(&mut run.local).unwrap(), 1);
}

#[tokio::test]
async fn a_long_list_comes_in_pages() {
    run(|mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            assert_eq!(c.list("none").await.status_code, 2);
            c.ok(append(0..2_499)).await;
            c.ok(list(
                "l",
                List::AppendValue(wire::AppendValue { value: one(2_499) }),
            ))
            .await;
            let (mut all, mut more) = (Vec::new(), Vec::new());
            loop {
                let page = c.list("it").await;
                if page.status_code != 0 {
                    let end = (page.status_code, page.error_message.as_str());
                    assert_eq!(end, (2, "List state l doesn't contain any value."));
                    break;
                }
                more.push(page.require_next_fetch);
                all.extend(page.value);
            }
            assert_eq!(
                all,
                (0..2_500).map(|v| answered("a", v)).collect::<Vec<_>>()
            );
            assert!(more.len() > 1);
            assert!(
                more.iter().rev().skip(1).all(|m| *m) && more.last() == Some(&false),
                "{more:?}"
            );
            let put = wire::ListStatePut {
                value: vec![one(5)],
                fetch_with_arrow: false,
            };
            c.ok(list("l", List::ListStatePut(put))).await;
            assert_eq!(c.list("again").await.value, vec![answered("a", 5)]);
            c.ok(list("l", List::Clear(wire::Clear {}))).await;
            let gone = c.status(list("l", List::Exists(wire::Exists {}))).await;
            assert_eq!(gone, (2, "state l doesn't exist".to_owned()));
        })
    })
    .await;
}

#[tokio::test]
async fn an_iterator_ends_with_its_key() {
    run(|mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            c.ok(append(0..2_500)).await;
            assert!(c.list("it").await.require_next_fetch);
            c.key(2).await;
            c.ok(append([9])).await;
            // The same id is a new iterator over the new key's list, not the rest of the other key's.
            assert_eq!(c.list("it").await.value, vec![answered("a", 9)]);
        })
    })
    .await;
}

#[tokio::test]
async fn map_state_round_trips() {
    run(|mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            let get = |k| map("m", Map::GetValue(wire::GetValue { user_key: one(k) }));
            let has = |k| {
                map(
                    "m",
                    Map::ContainsKey(wire::ContainsKey { user_key: one(k) }),
                )
            };
            let it = |id: &str| id.to_owned();
            assert_eq!(c.status(map("m", Map::Exists(wire::Exists {}))).await.0, 2);
            for (k, v) in [(1, 10), (2, 20)] {
                c.ok(map(
                    "m",
                    Map::UpdateValue(wire::UpdateValue {
                        user_key: one(k),
                        value: one(v),
                    }),
                ))
                .await;
            }
            c.ok(map("m", Map::Exists(wire::Exists {}))).await;
            assert_eq!(c.plain(get(2)).await.value, answered("b", 20));
            assert_eq!(c.plain(get(3)).await.value, Vec::<u8>::new());
            c.ok(has(1)).await;
            assert_eq!(c.status(has(3)).await.0, 2);

            let answer = c
                .send(map(
                    "m",
                    Map::Keys(wire::Keys {
                        iterator_id: it("k"),
                    }),
                ))
                .await
                .unwrap();
            let mut keys =
                wire::StateResponseWithMapKeysOrValues::decode(answer.as_slice()).unwrap();
            keys.value.sort();
            assert_eq!(
                (keys.value, keys.require_next_fetch),
                (vec![answered("a", 1), answered("a", 2)], false)
            );
            let answer = c
                .send(map(
                    "m",
                    Map::Values(wire::Values {
                        iterator_id: it("v"),
                    }),
                ))
                .await
                .unwrap();
            let mut values =
                wire::StateResponseWithMapKeysOrValues::decode(answer.as_slice()).unwrap();
            values.value.sort();
            assert_eq!(values.value, vec![answered("b", 10), answered("b", 20)]);
            let answer = c
                .send(map(
                    "m",
                    Map::Iterator(wire::Iterator {
                        iterator_id: it("i"),
                    }),
                ))
                .await
                .unwrap();
            let pairs = wire::StateResponseWithMapIterator::decode(answer.as_slice())
                .unwrap()
                .kv_pair;
            let mut pairs: Vec<_> = pairs
                .into_iter()
                .map(|pair| (pair.key, pair.value))
                .collect();
            pairs.sort();
            assert_eq!(
                pairs,
                vec![
                    (answered("a", 1), answered("b", 10)),
                    (answered("a", 2), answered("b", 20))
                ]
            );

            c.ok(map(
                "m",
                Map::RemoveKey(wire::RemoveKey { user_key: one(1) }),
            ))
            .await;
            assert_eq!(c.status(has(1)).await.0, 2);
            c.ok(map("m", Map::Clear(wire::Clear {}))).await;
            let end = c
                .status(map(
                    "m",
                    Map::Keys(wire::Keys {
                        iterator_id: it("k2"),
                    }),
                ))
                .await;
            assert_eq!(end, (2, "Map state m doesn't contain any key.".to_owned()));
        })
    })
    .await;
}

#[tokio::test]
async fn timers_register_and_expire() {
    use wire::timer_value_request::Method as Clock;
    let mut run = Run::new(|mut c, call| {
        Box::pin(async move {
            if let Call::Timers(due) = call {
                let page = c.timers(expired("e")).await;
                assert_eq!((page.status_code, page.require_next_fetch), (0, false));
                let sent: Vec<_> = page.timer.iter().map(|t| t.timestamp_ms).collect();
                assert_eq!(sent, due.iter().map(|t| t.expiry_ms).collect::<Vec<_>>());
                // Each timer of the key fires alone, in time order, and one that fired is no longer listed.
                c.key(1).await;
                let listed = c.timers(list_timers("t")).await;
                let mut listed: Vec<_> = listed.timer.iter().map(|t| t.timestamp_ms).collect();
                listed.sort_unstable();
                match sent[..] {
                    [150] => assert_eq!(listed, [150, 170, 900]),
                    [170] => assert_eq!(listed, [170, 900]),
                    _ => panic!("fired {sent:?}"),
                }
                assert!(page.timer.iter().all(|t| t.key == Some(answered("k", 1))));
                assert_eq!(c.timers(expired("e")).await.status_code, 2);
                assert_eq!(
                    c.long(Clock::GetProcessingTimer(wire::GetProcessingTime {}))
                        .await,
                    200
                );
                return;
            }
            assert_eq!(
                c.long(Clock::GetProcessingTimer(wire::GetProcessingTime {}))
                    .await,
                100
            );
            assert_eq!(c.long(Clock::GetWatermark(wire::GetWatermark {})).await, 7);
            assert_eq!(c.timers(expired("e")).await.status_code, 2);
            c.key(1).await;
            for at in [150, 160, 170, 900] {
                c.ok(register(at)).await;
            }
            let delete = wire::DeleteTimer {
                expiry_timestamp_ms: 160,
            };
            c.ok(own_timers(wire::timer_state_call_command::Method::Delete(
                delete,
            )))
            .await;
            let page = c.timers(list_timers("t")).await;
            assert!(page.timer.iter().all(|t| t.key.is_none()) && !page.require_next_fetch);
            let mut times: Vec<_> = page.timer.iter().map(|t| t.timestamp_ms).collect();
            times.sort_unstable();
            assert_eq!(times, [150, 170, 900]);
            let end = c.timers(list_timers("t")).await;
            assert_eq!(
                end.error_message,
                "List timer iterator doesn't contain any value."
            );
        })
    })
    .await;
    run.epoch(0, 100, &[1]).await;
    assert_eq!(run.calls(), 1);
    run.epoch(1, 200, &[]).await;
    assert_eq!(run.calls(), 3);
}

#[tokio::test]
async fn a_schema_text_is_parsed_by_the_session() {
    run(|mut c, _| {
        Box::pin(async move {
            let parse = wire::ParseStringSchema {
                schema: "a LONG".to_owned(),
            };
            let method = Some(wire::utils_request::Method::ParseStringSchema(parse));
            let answer = c
                .send(Request::UtilsRequest(wire::UtilsRequest { method }))
                .await
                .unwrap();
            let answer = wire::StateResponseWithStringTypeVal::decode(answer.as_slice()).unwrap();
            assert_eq!((answer.status_code, answer.value), (0, json("a")));
        })
    })
    .await;
}

#[tokio::test]
async fn wrong_requests_are_refused() {
    run(|mut c, _| {
        Box::pin(async move {
            let foreign = c.refused(set_key(3)).await;
            assert!(
                foreign.contains("the key is not one of the call's keys"),
                "{foreign}"
            );
            let answer = wire::StateResponse::decode(failure(&misuse("x")).as_slice()).unwrap();
            assert_eq!(answer.status_code, 1);
            assert!(answer.error_message.contains("wrong state request: x"));
            // No key yet.
            assert!(
                c.refused(value("v", Value::Get(wire::Get {})))
                    .await
                    .contains("no current key")
            );

            c.key(1).await;
            c.ok(append(0..2_500)).await;
            c.list("it").await;
            let keys = map(
                "m",
                Map::Keys(wire::Keys {
                    iterator_id: "it".to_owned(),
                }),
            );
            assert!(c.refused(keys).await.contains("used for another state"));
            let arrow = wire::AppendList {
                value: vec![one(1)],
                fetch_with_arrow: true,
            };
            assert!(
                c.refused(list("l", List::AppendList(arrow)))
                    .await
                    .contains("Arrow batches")
            );
            let bad = value(
                "v",
                Value::ValueStateUpdate(wire::ValueStateUpdate { value: vec![0xff] }),
            );
            assert!(c.send(bad).await.is_err());
            let late = c
                .refused(processor(Processor::GetValueState(command("late"))))
                .await;
            assert!(late.contains("INVALID_HANDLE_STATE"), "{late}");

            let set = wire::StateRequest {
                version: 0,
                method: Some(set_key(1)),
            }
            .encode_to_vec();
            let version = c
                .protocol
                .answer(c.state, 1, &set)
                .await
                .unwrap_err()
                .to_string();
            assert!(version.contains("protocol version 1, not 0"), "{version}");
            assert!(
                c.protocol
                    .answer(c.state, 0, &set[..set.len() - 1])
                    .await
                    .is_err()
            );
            let empty = c
                .protocol
                .answer(c.state, 0, &[])
                .await
                .unwrap_err()
                .to_string();
            assert!(empty.contains("Invalid method call"), "{empty}");
        })
    })
    .await;
}

#[tokio::test]
async fn only_errors_of_the_users_code_are_answered() {
    run(|mut c, _| {
        Box::pin(async move {
            // `v` is declared, but no key is set, as in `init`.
            let update = |pickled| {
                let update = wire::ValueStateUpdate { value: pickled };
                wire::StateRequest {
                    version: 0,
                    method: Some(value("v", Value::ValueStateUpdate(update))),
                }
                .encode_to_vec()
            };
            let mut two = Writer::new();
            two.mark();
            two.int(1);
            two.int(2);
            two.tuple();
            let two = update(two.finish());
            let no_key = c.protocol.respond(c.state, 0, &update(one(1))).await;
            c.key(1).await;
            let too_wide = c.protocol.respond(c.state, 0, &two).await;
            for (answer, text) in [
                (no_key, "no current key"),
                (too_wide, "[STRUCT_ARRAY_LENGTH_MISMATCH]"),
            ] {
                let answer = wire::StateResponse::decode(answer.unwrap().as_slice()).unwrap();
                assert_eq!(answer.status_code, 1);
                assert!(answer.error_message.contains(text), "{answer:?}");
            }
            // Breaches: another version, a damaged value, no method.
            let damaged = update(vec![0x80]);
            for (version, request) in [(1, update(one(1))), (0, damaged), (0, Vec::new())] {
                assert!(
                    c.protocol
                        .respond(c.state, version, &request)
                        .await
                        .is_err()
                );
            }
        })
    })
    .await;
}

#[tokio::test]
async fn the_handle_takes_known_states_only() {
    run(|mut c, _| {
        Box::pin(async move {
            let to = |state: wire::HandleState| {
                processor(Processor::SetHandleState(wire::SetHandleState {
                    state: state.into(),
                }))
            };
            c.ok(to(wire::HandleState::DataProcessed)).await;
            c.ok(to(wire::HandleState::Closed)).await;
            let unknown = processor(Processor::SetHandleState(wire::SetHandleState {
                state: 99,
            }));
            assert!(c.send(unknown).await.is_err());
        })
    })
    .await;
}

#[tokio::test]
async fn a_later_epoch_defines_the_same_variables_again() {
    fn script<'a>(
        mut client: Client<'a>,
        _: &'a Call,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            client.ok(set_key(1)).await;
            client
                .ok(value(
                    "v",
                    Value::ValueStateUpdate(wire::ValueStateUpdate { value: one(5) }),
                ))
                .await;
            client.protocol.start_epoch();
            // Not defined by this epoch's `init` yet.
            let early = client
                .status(value("v", Value::Exists(wire::Exists {})))
                .await;
            assert_eq!(early, (1, "Value state v is not initialized.".to_owned()));
            client
                .ok(processor(Processor::GetValueState(command("v"))))
                .await;
            let again = client
                .status(processor(Processor::GetValueState(command("v"))))
                .await;
            assert_eq!(again, (1, "Value state v already exists".to_owned()));
            client
                .ok(processor(Processor::DeleteIfExists(command("gone"))))
                .await;
            // A variable the state has cannot go once the query runs, and it stays usable after the refusal.
            client
                .refused(processor(Processor::DeleteIfExists(command("v"))))
                .await;
            client.ok(value("v", Value::Exists(wire::Exists {}))).await;
            // Another schema, another kind and a new variable: the state's variables are fixed.
            let other = wire::StateCallCommand {
                schema: json("other"),
                ..command("l")
            };
            client
                .refused(processor(Processor::GetListState(other)))
                .await;
            client
                .refused(processor(Processor::GetValueState(command("m"))))
                .await;
            client
                .refused(processor(Processor::GetValueState(command("new"))))
                .await;
        })
    }
    run(script).await;
}

#[tokio::test]
async fn names_and_iterator_ids_have_a_longest_length() {
    run(|mut c, _| {
        Box::pin(async move {
            c.key(1).await;
            let id = "i".repeat(MAX_ITERATOR_ID + 1);
            let keys = map(
                "m",
                Map::Keys(wire::Keys {
                    iterator_id: id.clone(),
                }),
            );
            for request in [keys, list_timers(&id), expired(&id)] {
                let refusal = c.refused(request).await;
                assert!(
                    refusal.contains("the id of an iterator is too long"),
                    "{refusal}"
                );
            }
            let name = "n".repeat(MAX_VARIABLE_NAME + 1);
            let refusal = c
                .refused(processor(Processor::GetValueState(command(&name))))
                .await;
            assert!(
                refusal.contains("the name of a state variable is too long"),
                "{refusal}"
            );
        })
    })
    .await;
}
