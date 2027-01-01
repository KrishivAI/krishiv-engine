// SPDX-License-Identifier: Apache-2.0
//! Replays the Spark 4.2.0 goldens of `tests/spark-golden/streaming/stateful-python` against the operator: each
//! case's Python function is scripted here, and the calls it logs under Spark are compared batch by batch. The
//! cases left out observe Python-side behaviour, which this operator does not carry.

use std::sync::Mutex;

use arrow_array::Array;

use super::*;

const GOLDEN: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/spark-golden/streaming/stateful-python/spark-4.2.0.json"
));

/// (key, event time in ms, value)
type Input = (&'static str, Option<i64>, i64);
type Log = Arc<Mutex<Vec<String>>>;
/// One logged call: its (verb, timer time) and key, if it starts with a call's line, and its lines.
type LoggedCall = (Option<((String, String), String)>, Vec<String>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Script {
    TimerAtWatermark,
    OrderOfTimers,
    InThePast,
    RegisteredWhileFiring,
    RegisteredAgain,
    DeletedWhileFiring,
    DeletedByData,
    ProcessingTime,
    LateRows,
    GroupAtWatermark,
    GroupOrder,
    GroupDropped,
}

impl Script {
    fn names(self) -> &'static [(&'static str, i64)] {
        match self {
            Self::GroupAtWatermark => &[("after", 1), ("at", 2), ("before", 3), ("clock", 4)],
            Self::GroupDropped => &[("a", 1), ("clock", 4)],
            _ => &[
                ("a", 1),
                ("b", 2),
                ("c", 3),
                ("d", 4),
                ("e", 5),
                ("late", 6),
                ("z", 7),
            ],
        }
    }

    fn name(self, key: i64) -> &'static str {
        self.names().iter().find(|(_, k)| *k == key).unwrap().0
    }

    fn key(self, name: &str) -> i64 {
        self.names().iter().find(|(n, _)| *n == name).unwrap().1
    }

    fn is_group(self) -> bool {
        matches!(
            self,
            Self::GroupAtWatermark | Self::GroupOrder | Self::GroupDropped
        )
    }
}

struct Scripted {
    script: Script,
    log: Log,
    base_ms: Arc<Mutex<i64>>,
    spec: Option<ProcessorSpec>,
    variable: Option<VariableId>,
    call: Option<Call>,
    /// The processor has no time mode.
    timeless: bool,
}

impl Scripted {
    /// The watermark as the processor's timer values report it. Without a time mode pyspark's
    /// client (`get_timestamps`) does not ask the state server and reports -1.
    fn watermark(&self, state: &KeyedStateServer) -> i64 {
        if self.timeless {
            -1
        } else {
            state.watermark_ms()
        }
    }

    fn push(&self, line: String) {
        self.log.lock().unwrap().push(line);
    }

    async fn list(&self, state: &mut KeyedStateServer, label: &str) -> Result<()> {
        let iterator = state.timer_iterator()?;
        let mut timers = Vec::new();
        while let Some(page) = state.next_page(iterator).await? {
            let StatePage::Timers(page) = page else {
                panic!("a timer page");
            };
            timers.extend(page);
        }
        self.push(format!("{label}={timers:?}"));
        Ok(())
    }

    async fn data(&self, state: &mut KeyedStateServer, key: &str, values: &[i64]) -> Result<()> {
        if self.script.is_group() {
            return self.group(state, key, values, false).await;
        }
        let watermark = self.watermark(state);
        self.push(format!("data ('{key}',) {values:?} wm={watermark}"));
        match self.script {
            Script::TimerAtWatermark if key == "a" => {
                for at in [9999, 10000, 10001] {
                    state.register_timer(at).await?;
                }
            }
            Script::OrderOfTimers if values == [1] => {
                let at = match key {
                    "a" => 7000,
                    "c" => 6000,
                    _ => 5000,
                };
                state.register_timer(at).await?;
            }
            Script::InThePast if key == "a" => {
                state.register_timer(5).await?;
                self.list(state, "list").await?;
            }
            Script::RegisteredWhileFiring | Script::RegisteredAgain if key == "a" => {
                state.register_timer(2000).await?;
            }
            Script::DeletedWhileFiring if key == "a" => {
                state.register_timer(2000).await?;
                state.register_timer(3000).await?;
            }
            Script::DeletedByData if key == "a" => {
                if values == [1] {
                    state.register_timer(2000).await?;
                } else {
                    state.delete_timer(2000)?;
                }
                self.list(state, "list").await?;
            }
            Script::ProcessingTime if key == "a" => {
                let base = state.batch_timestamp_ms();
                *self.base_ms.lock().unwrap() = base;
                for at in [base, base + 1, base + 86_400_000] {
                    state.register_timer(at).await?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    async fn timer(&self, state: &mut KeyedStateServer, key: &str, at: i64) -> Result<()> {
        if self.script == Script::ProcessingTime {
            let base = *self.base_ms.lock().unwrap();
            let now = state.batch_timestamp_ms();
            let due = if at <= now { "True" } else { "False" };
            let same = if now == base { "True" } else { "False" };
            let offset = at - base;
            self.push(format!(
                "timer ('{key}',) base+{offset} due={due} same batch={same}"
            ));
            return Ok(());
        }
        let watermark = self.watermark(state);
        self.push(format!("timer ('{key}',) {at} wm={watermark}"));
        match self.script {
            Script::RegisteredWhileFiring => {
                if at == 2000 {
                    for next in [1000, 3000, 90000] {
                        state.register_timer(next).await?;
                    }
                }
                self.list(state, "list").await?;
            }
            Script::RegisteredAgain => {
                self.list(state, "list before").await?;
                state.register_timer(at).await?;
                self.list(state, "list after").await?;
            }
            Script::DeletedWhileFiring => {
                if at == 2000 {
                    state.delete_timer(3000)?;
                }
                self.list(state, "list").await?;
            }
            _ => {}
        }
        Ok(())
    }

    async fn group(
        &self,
        state: &mut KeyedStateServer,
        key: &str,
        values: &[i64],
        timed_out: bool,
    ) -> Result<()> {
        let exists = state.group_state().await?.is_some();
        let seen = format!(
            "exists={} option={} timed out={}",
            if exists { "True" } else { "False" },
            if exists { "(1,)" } else { "None" },
            if timed_out { "True" } else { "False" },
        );
        let watermark = state.watermark_ms();
        let kind = if timed_out { "timeout" } else { "data" };
        self.push(match self.script {
            Script::GroupAtWatermark if timed_out => {
                format!("{kind} ('{key}',) {seen} wm={watermark}")
            }
            Script::GroupAtWatermark => {
                format!("{kind} ('{key}',) {values:?} {seen} wm={watermark}")
            }
            _ => format!("{kind} ('{key}',) {values:?} {seen}"),
        });
        let set = GroupStateChange::Set(Bytes::from_static(b"1"));
        match self.script {
            Script::GroupAtWatermark | Script::GroupOrder if timed_out => {
                state
                    .set_group_state(GroupStateChange::Removed, None)
                    .await?;
            }
            Script::GroupAtWatermark => {
                let timeout = match key {
                    "before" => Some(9999),
                    "at" => Some(10000),
                    "after" => Some(10001),
                    _ => None,
                };
                state.set_group_state(set, timeout).await?;
            }
            Script::GroupOrder if watermark < 5000 => {
                state.set_group_state(set, Some(5000)).await?;
            }
            Script::GroupDropped if !exists => {
                let timeout = (key == "a").then_some(8000);
                state.set_group_state(set, timeout).await?;
            }
            _ => {}
        }
        Ok(())
    }

    fn names_of(&self, keys: &[&StateKey]) -> Result<Vec<&'static str>> {
        let columns = self
            .spec
            .as_ref()
            .unwrap()
            .key_columns(keys.iter().copied())?;
        Ok(columns[0]
            .as_primitive::<Int64Type>()
            .values()
            .iter()
            .map(|key| self.script.name(*key))
            .collect())
    }

    async fn expired(
        &self,
        state: &mut KeyedStateServer,
        expired: &[ExpiredKey],
        timed_out: bool,
    ) -> Result<()> {
        let keys: Vec<&StateKey> = expired.iter().map(|one| &one.key).collect();
        let names = self.names_of(&keys)?;
        for (at, (one, name)) in expired.iter().zip(names).enumerate() {
            state.set_key(at)?;
            if timed_out {
                self.group(state, name, &[], true).await?;
            } else {
                self.timer(state, name, one.expiry_ms).await?;
            }
        }
        Ok(())
    }
}

impl ProcessorCaller for Scripted {
    fn open<'a>(
        &'a mut self,
        spec: &'a ProcessorSpec,
        state: &'a mut KeyedStateServer,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.spec = Some(spec.clone());
            if !self.script.is_group() {
                self.variable = Some(state.define(variable("count", VariableKind::Value))?);
            }
            Ok(())
        })
    }

    fn start(&mut self, call: Call) -> Result<()> {
        self.call = Some(call);
        Ok(())
    }

    fn step<'a>(&'a mut self, state: &'a mut KeyedStateServer) -> BoxFuture<'a, Result<CallStep>> {
        Box::pin(async move {
            match self.call.take() {
                Some(Call::Data(rows)) => {
                    let (mut keys, mut values) = (Vec::new(), Vec::new());
                    for chunk in &rows.chunks {
                        let column = |at: usize| chunk.column(at).as_primitive::<Int64Type>();
                        keys.extend_from_slice(column(0).values());
                        values.extend_from_slice(column(1).values());
                        assert_eq!(column(1).null_count(), 0);
                    }
                    for (at, span) in rows.keys.iter().enumerate() {
                        state.set_key(at)?;
                        let name = self.script.name(keys[span.rows.start]);
                        let mut of_key = values[span.rows.clone()].to_vec();
                        of_key.sort_unstable();
                        self.data(state, name, &of_key).await?;
                    }
                }
                Some(Call::Timers(expired)) => self.expired(state, &expired, false).await?,
                Some(Call::TimedOut(expired)) => self.expired(state, &expired, true).await?,
                _ => {}
            }
            Ok(CallStep::Done)
        })
    }
}

/// The server pages timers in its own order, and the old timeout is the Python worker's to print.
fn normalise(line: &str) -> String {
    let line = line.strip_suffix(" old=-1").unwrap_or(line);
    let Some((label, list)) = line.split_once("=[") else {
        return line.to_owned();
    };
    if !label.starts_with("list") {
        return line.to_owned();
    }
    let mut timers: Vec<i64> = list
        .trim_end_matches(']')
        .split(',')
        .filter_map(|one| one.trim().parse().ok())
        .collect();
    timers.sort_unstable();
    format!("{label}={timers:?}")
}

/// The log as calls (a header line and the lines under it), each run of calls of one kind (and, for
/// timers, one time) ordered by key. Spark ran the cases with one shuffle partition, so it walks
/// keys in key order; the operator walks them by key group first. All else is compared as logged.
fn by_key<'a>(lines: impl Iterator<Item = &'a str>) -> Vec<String> {
    let header = |line: &str| {
        let (verb, rest) = line.split_once(' ')?;
        let (key, after) = rest.split_once(",) ")?;
        let at = match verb {
            "data" | "timeout" => "",
            "timer" => after.split(' ').next()?,
            _ => return None,
        };
        Some(((verb.to_owned(), at.to_owned()), key.to_owned()))
    };
    let mut calls: Vec<LoggedCall> = Vec::new();
    for line in lines {
        let found = header(line);
        match calls.last_mut() {
            Some(call) if found.is_none() => call.1.push(normalise(line)),
            _ => calls.push((found, vec![normalise(line)])),
        }
    }
    let run = |call: &LoggedCall| call.0.as_ref().map(|(run, _)| run.clone());
    for same in calls.chunk_by_mut(|a, b| run(a) == run(b)) {
        same.sort_by(|a, b| a.0.cmp(&b.0));
    }
    calls.into_iter().flat_map(|(_, lines)| lines).collect()
}

async fn replay(id: &str, script: Script, kind: ProcessorKind, batches: &[&[Input]]) {
    let golden: serde_json::Value = serde_json::from_str(GOLDEN).unwrap();
    let case = golden["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == id)
        .unwrap_or_else(|| panic!("no golden case {id}"));
    let calls = case["observed"]["calls"].as_array().unwrap();

    let log: Log = Arc::default();
    let base_ms = Arc::new(Mutex::new(0));
    let (shared_log, shared_base) = (Arc::clone(&log), Arc::clone(&base_ms));
    let timeless = kind == ProcessorKind::TransformWithState(TimeMode::None);
    // The query of the processing-time case has no watermark: Spark reports 0 in every batch.
    let no_watermark = kind == ProcessorKind::TransformWithState(TimeMode::ProcessingTime);
    let operator = StatefulOperator::new(StatefulOperatorSpec {
        operator: StateOperatorId(3),
        layout: layout(),
        processor: ProcessorSpec {
            kind,
            event_time_ttl: false,
            output_mode: OutputMode::Update,
            key_fields: vec![int("k")].into(),
            input_schema: input_schema(),
            output_schema: output_schema(),
            initial_state_schema: None,
        },
        key_ordinals: vec![0],
        key_types: vec![DataType::Long],
        initial_state_key_ordinals: vec![],
        event_time: Some(2),
        backend: Arc::new(MemoryBackend::new()),
        restore: None,
        callers: Arc::new(move || {
            Ok(Box::new(Scripted {
                script,
                log: Arc::clone(&shared_log),
                base_ms: Arc::clone(&shared_base),
                spec: None,
                variable: None,
                call: None,
                timeless,
            }) as Box<dyn ProcessorCaller>)
        }),
        max_rows_per_call: 100,
    })
    .unwrap();
    let local = operator.local_state(&context(0..KEY_GROUPS)).await.unwrap();
    let mut run = TaskRun { operator, local };

    let (mut seen_us, mut previous_us, mut latest_us) = (0, LATE_FREE, 0);
    for (at, expected) in calls.iter().enumerate() {
        let inputs = batches.get(at).copied().unwrap_or_default();
        let data: Vec<(i64, i64, Option<i64>)> = inputs
            .iter()
            .map(|(name, ms, value)| (script.key(name), *value, ms.map(|ms| ms * 1000)))
            .collect();
        let times = Times {
            batch: i64::try_from(at + 1).unwrap() * 1_000_000,
            late: previous_us,
            eviction: if no_watermark { 0 } else { seen_us },
        };
        run.epoch(u64::try_from(at + 1).unwrap(), times, &data)
            .await;
        previous_us = seen_us;
        latest_us = data
            .iter()
            .filter_map(|row| row.2)
            .fold(latest_us, i64::max);
        seen_us = latest_us;

        let logged = std::mem::take(&mut *log.lock().unwrap());
        let observed = by_key(logged.iter().map(String::as_str));
        let expected = by_key(
            expected["log"]
                .as_array()
                .unwrap()
                .iter()
                .map(|line| line.as_str().unwrap()),
        );
        assert_eq!(observed, expected, "{id}, batch {at}");
    }
}

const fn row(key: &'static str, ms: i64, value: i64) -> Input {
    (key, Some(ms), value)
}

const EVENT_TIME: ProcessorKind = ProcessorKind::TransformWithState(TimeMode::EventTime);
const GROUP: ProcessorKind = ProcessorKind::GroupState(GroupStateTimeout::EventTime);

/// Key `a` sets its timers; `b` then moves the watermark for `batches - 1` batches.
fn driven(batches: usize) -> Vec<&'static [Input]> {
    let all: [&'static [Input]; 4] = [
        &[("a", Some(1000), 1)],
        &[("b", Some(10000), 1)],
        &[("b", Some(10000), 2)],
        &[("b", Some(10000), 3)],
    ];
    all[..batches].to_vec()
}

#[tokio::test]
async fn timers_fire_as_in_spark() {
    replay(
        "tws-timer-at-the-watermark",
        Script::TimerAtWatermark,
        EVENT_TIME,
        &[
            &[row("a", 1000, 1)],
            &[row("b", 10000, 1)],
            &[row("b", 10000, 2)],
            &[row("b", 10001, 3)],
        ],
    )
    .await;
    replay(
        "tws-order-of-data-and-timers",
        Script::OrderOfTimers,
        EVENT_TIME,
        &[
            &[
                row("d", 1000, 1),
                row("b", 1000, 1),
                row("a", 1000, 1),
                row("c", 1000, 1),
            ],
            &[row("z", 20000, 2)],
            &[row("c", 20000, 2), row("a", 20000, 2), row("e", 20000, 2)],
        ],
    )
    .await;
    replay(
        "tws-timer-in-the-past",
        Script::InThePast,
        EVENT_TIME,
        &[&[row("a", 10000, 1)], &[row("a", 10000, 2)]],
    )
    .await;
    replay(
        "tws-timer-registered-while-firing",
        Script::RegisteredWhileFiring,
        EVENT_TIME,
        &driven(4),
    )
    .await;
    replay(
        "tws-timer-registered-again-while-firing",
        Script::RegisteredAgain,
        EVENT_TIME,
        &driven(4),
    )
    .await;
    replay(
        "tws-timer-deleted-while-firing",
        Script::DeletedWhileFiring,
        EVENT_TIME,
        &driven(3),
    )
    .await;
    replay(
        "tws-timer-deleted-by-data",
        Script::DeletedByData,
        EVENT_TIME,
        &[&[row("a", 10000, 1)], &[row("a", 10000, 2)]],
    )
    .await;
    replay(
        "tws-processing-time-timers",
        Script::ProcessingTime,
        ProcessorKind::TransformWithState(TimeMode::ProcessingTime),
        &[&[row("a", 1000, 1)], &[row("b", 1000, 1)]],
    )
    .await;
}

#[tokio::test]
async fn late_rows_are_dropped_as_in_spark() {
    let batches: &[&[Input]] = &[
        &[row("a", 10000, 1)],
        &[
            row("a", 9999, 2),
            row("a", 10000, 3),
            row("a", 10001, 4),
            ("a", None, 5),
            row("late", 1, 6),
        ],
        &[
            row("a", 20000, 7),
            row("a", 9999, 8),
            row("a", 10000, 9),
            row("a", 10001, 10),
            ("a", None, 11),
            row("late", 1, 12),
        ],
    ];
    replay("tws-late-rows", Script::LateRows, EVENT_TIME, batches).await;
    replay(
        "tws-late-rows-without-time-mode",
        Script::LateRows,
        ProcessorKind::TransformWithState(TimeMode::None),
        batches,
    )
    .await;
}

#[tokio::test]
async fn group_state_timeouts_are_as_in_spark() {
    replay(
        "group-state-timeout-at-the-watermark",
        Script::GroupAtWatermark,
        GROUP,
        &[
            &[
                row("before", 1000, 1),
                row("at", 1000, 1),
                row("after", 1000, 1),
            ],
            &[row("clock", 10000, 1)],
            &[row("clock", 10001, 2)],
            &[row("clock", 10002, 3)],
        ],
    )
    .await;
    replay(
        "group-state-order-of-data-and-timeouts",
        Script::GroupOrder,
        GROUP,
        &[
            &[
                row("d", 1000, 1),
                row("b", 1000, 1),
                row("a", 1000, 1),
                row("c", 1000, 1),
            ],
            &[row("c", 20000, 2), row("z", 20000, 2)],
            &[row("c", 20000, 3), row("e", 20000, 3)],
            &[row("e", 20000, 4)],
        ],
    )
    .await;
    replay(
        "group-state-timeout-is-dropped-by-a-call",
        Script::GroupDropped,
        GROUP,
        &[
            &[row("a", 1000, 1)],
            &[row("a", 2000, 2)],
            &[row("clock", 20000, 3)],
            &[row("clock", 20000, 4)],
        ],
    )
    .await;
}
