// SPDX-License-Identifier: Apache-2.0
//! Tests of a hash exchange between the tasks of one query: a key has one task, an epoch closes
//! only after the tasks past the exchange, and edges that do not fit together fail the start.

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use krishiv_exec::exchange::stream::stream_targets;
use krishiv_exec::physical::{PhysNode, StreamExchangePlan};
use krishiv_types::stream::{EdgeId, WatermarkId};

use super::*;
use crate::late::EventTimeColumn;

/// The values each partition past the exchange got, epoch after epoch.
type Seen = Arc<Mutex<Vec<(u32, i64)>>>;

/// Holds the drop of a task until the test has seen the failure, for at most ten seconds.
#[derive(Default)]
struct Gate {
    failure_seen: AtomicBool,
    dropped_unseen: AtomicBool,
}

/// Passes rows on and notes them; panics on its first batch when `panics`.
struct Note {
    partition: u32,
    seen: Seen,
    panics: bool,
    gate: Option<Arc<Gate>>,
}

impl Drop for Note {
    fn drop(&mut self) {
        let Some(gate) = &self.gate else { return };
        let end = Instant::now() + Duration::from_secs(10);
        while !gate.failure_seen.load(Ordering::SeqCst) {
            if Instant::now() > end {
                gate.dropped_unseen.store(true, Ordering::SeqCst);
                return;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

impl Operator for Note {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn local_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }
    fn execute(
        &self,
        input: &Batch,
        _local: &mut LocalState,
    ) -> krishiv_exec::Result<OperatorOutput> {
        assert!(!self.panics, "the operator past the exchange broke");
        let got = values(std::slice::from_ref(input.data()));
        lock(&self.seen).extend(got.into_iter().map(|v| (self.partition, v)));
        Ok(OperatorOutput::NeedMoreInput(Some(input.clone())))
    }
    fn stream_safe(&self) -> bool {
        true
    }
}

fn plan(edge: u32) -> Arc<StreamExchangePlan> {
    Arc::new(StreamExchangePlan {
        edge: EdgeId(edge),
        input: Box::new(PhysNode::OneRow),
        keys: vec![0],
        schema: schema(),
    })
}

fn at(fragment: u32, partition: u32) -> TaskId {
    TaskId {
        fragment,
        partition,
    }
}

struct Graph {
    query: Arc<QueryContext>,
    executor: Arc<dyn Executor>,
    seen: Seen,
    panics: bool,
    gate: Option<Arc<Gate>>,
    tasks: Vec<LocalTask>,
}

impl Graph {
    fn new() -> Self {
        let (query, executor) = runtime();
        Self {
            query,
            executor,
            seen: Seen::default(),
            panics: false,
            gate: None,
            tasks: Vec::new(),
        }
    }

    fn add(&mut self, task: TaskId, input: LocalInput, output: LocalOutput) {
        let (query, executor) = (Arc::clone(&self.query), Arc::clone(&self.executor));
        let context = move |op| {
            let (query, executor) = (Arc::clone(&query), Arc::clone(&executor));
            TaskContext::for_stream(query, executor, OperatorId(op), "exchange_test")
        };
        let stage: Arc<dyn Operator> = match &input {
            LocalInput::Source(_) => Arc::new(Pass { panics: false }),
            LocalInput::Edges(_) => Arc::new(Note {
                partition: task.partition,
                seen: Arc::clone(&self.seen),
                panics: self.panics,
                gate: self.gate.clone(),
            }),
        };
        self.tasks.push(LocalTask {
            ctx: StreamTaskContext {
                released: Default::default(),
                query: QueryId(7),
                task,
                generation: 1,
                writer: WRITER,
                conf: Arc::new(BTreeMap::new()),
                key_groups: 0..128,
                exec: Arc::new(context(100)),
            },
            input,
            output,
            stages: vec![Stage::Stateless(stage)],
            guards: Vec::new(),
            watermark: None,
            contexts: Box::new(move |_, stage| {
                Ok(Arc::new(context(u32::try_from(stage).unwrap())))
            }),
        });
    }

    fn start(self, setup: &Setup, tables: &MemoryTables) -> Result<LocalIo, KrishivError> {
        let sink = MemorySink::open(tables, "t", sink_id(), OutputMode::Append, None)?;
        setup.start_tasks(Arc::new(sink), self.tasks, self.query, self.executor)
    }
}

/// Two source tasks, three tasks past the exchange.
fn two_to_three(panics: bool) -> Graph {
    two_to_three_held(panics, None)
}

fn two_to_three_held(panics: bool, gate: Option<Arc<Gate>>) -> Graph {
    let mut graph = Graph::new();
    graph.panics = panics;
    graph.gate = gate;
    for p in 0..2 {
        let to = LocalOutput::Exchange(plan(5));
        graph.add(at(0, p), LocalInput::Source(SourceId(0)), to);
    }
    for p in 0..3 {
        graph.add(
            at(1, p),
            LocalInput::Edges(vec![EdgeId(5)]),
            LocalOutput::Sink,
        );
    }
    graph
}

#[tokio::test]
async fn every_row_reaches_the_task_of_its_key_in_its_epoch() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let graph = two_to_three(false);
    let seen = Arc::clone(&graph.seen);
    let io = graph.start(&setup, &tables).unwrap();
    let aligned = (0..3).map(|p| at(1, p)).collect();
    let mut run = loop_over(&io, &[SourceId(0)], vec![at(0, 0), at(0, 1)], aligned);

    let keys: Vec<i64> = (0..100).collect();
    let mut targets = Vec::new();
    let batch = Batch::new(rows(&keys));
    stream_targets(&batch, &[0], plan(5).scheme(), 3, &mut targets).unwrap();
    let mut expected: Vec<_> = targets.into_iter().zip(keys.clone()).collect();
    expected.sort_unstable();
    assert!((0..3).all(|p| expected.iter().any(|(task, _)| *task == p)));

    // The same keys in the next epoch go to the same tasks.
    for epoch in 0..2 {
        setup.source.add(rows(&keys)).unwrap();
        let ran = run.run_epoch(10 + epoch, &[]).await.unwrap();
        assert_eq!(
            ran,
            EpochOutcome::Ran(EpochId(u64::try_from(epoch).unwrap()))
        );
        let mut got = std::mem::take(&mut *lock(&seen));
        got.sort_unstable();
        assert_eq!(got, expected);
    }
    assert_eq!(values(&tables.rows("t")).len(), 200);
    assert_eq!(manifest(&setup, 1).source_offsets.len(), 1);

    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn a_task_reads_the_edges_of_two_sources() {
    let (setup, second) = two_sources();
    let tables = MemoryTables::new();
    let mut graph = Graph::new();
    for source in 0..2 {
        let to = LocalOutput::Exchange(plan(source));
        graph.add(at(source, 0), LocalInput::Source(SourceId(source)), to);
    }
    for p in 0..2 {
        let edges = vec![EdgeId(0), EdgeId(1)];
        graph.add(at(2, p), LocalInput::Edges(edges), LocalOutput::Sink);
    }
    let io = graph.start(&setup, &tables).unwrap();
    let mut run = loop_over(
        &io,
        &[SourceId(0), SourceId(1)],
        vec![at(0, 0), at(1, 0)],
        vec![at(2, 0), at(2, 1)],
    );
    setup.source.add(rows(&[1, 2, 3])).unwrap();
    second.add(rows(&[10, 11])).unwrap();
    run.run_epoch(10, &[]).await.unwrap();
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 3, 10, 11]);
    // One edge has no rows in this epoch.
    second.add(rows(&[12])).unwrap();
    run.run_epoch(20, &[]).await.unwrap();
    assert_eq!(values(&tables.rows("t")), vec![1, 2, 3, 10, 11, 12]);

    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn a_panic_past_the_exchange_fails_the_epoch_and_every_task_closes() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let io = two_to_three(true).start(&setup, &tables).unwrap();
    let aligned = (0..3).map(|p| at(1, p)).collect();
    let mut run = loop_over(&io, &[SourceId(0)], vec![at(0, 0), at(0, 1)], aligned);
    setup.source.add(rows(&[1, 2, 3])).unwrap();
    let error = run.run_epoch(10, &[]).await.unwrap_err().to_string();
    assert!(error.contains("past the exchange broke"), "{error}");
    io.end_tasks();
    assert!(run.wait_for_close().await);
    assert_eq!(tables.rows("t").len(), 0);
}

/// A task's drop closes its exchanges, and its peers fail on that. Their errors must not come before the cause.
#[tokio::test]
async fn a_failure_is_reported_before_the_failed_task_is_dropped() {
    let setup = Setup::new();
    let gate = Arc::new(Gate::default());
    let graph = two_to_three_held(true, Some(Arc::clone(&gate)));
    let io = graph.start(&setup, &MemoryTables::new()).unwrap();
    let aligned = (0..3).map(|p| at(1, p)).collect();
    let mut run = loop_over(&io, &[SourceId(0)], vec![at(0, 0), at(0, 1)], aligned);
    setup.source.add(rows(&[1])).unwrap();
    let error = run.run_epoch(10, &[]).await.unwrap_err().to_string();
    gate.failure_seen.store(true, Ordering::SeqCst);
    assert!(error.contains("past the exchange broke"), "{error}");
    assert!(!gate.dropped_unseen.load(Ordering::SeqCst));
    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn edges_that_do_not_fit_together_do_not_start() {
    let source = || LocalInput::Source(SourceId(0));
    let reads = |edges: &[u32]| LocalInput::Edges(edges.iter().copied().map(EdgeId).collect());
    let to = |edge| LocalOutput::Exchange(plan(edge));
    let sink = || LocalOutput::Sink;
    let whole = "all tasks of a stage";
    let mut other_keys = (*plan(1)).clone();
    other_keys.keys.clear();
    let other_keys = LocalOutput::Exchange(Arc::new(other_keys));
    let cases = [
        (vec![(at(0, 0), source(), to(1))], "writes to the sink"),
        (
            vec![(at(0, 0), source(), to(1)), (at(1, 0), reads(&[]), sink())],
            "has no input",
        ),
        (
            vec![
                (at(0, 0), source(), to(1)),
                (at(1, 0), reads(&[1, 1]), sink()),
            ],
            "reads edge 1 twice",
        ),
        // Nobody reads edge 1, and nobody writes edge 2.
        (
            vec![(at(0, 0), source(), to(1)), (at(1, 0), reads(&[2]), sink())],
            whole,
        ),
        // Partition 0 of the readers is missing: its keys would have no task.
        (
            vec![(at(0, 0), source(), to(1)), (at(1, 1), reads(&[1]), sink())],
            whole,
        ),
        // Backwards.
        (
            vec![(at(1, 0), source(), to(1)), (at(0, 0), reads(&[1]), sink())],
            whole,
        ),
        (
            vec![
                (at(0, 0), source(), to(1)),
                (at(0, 1), source(), other_keys),
                (at(1, 0), reads(&[1]), sink()),
            ],
            "route their rows differently",
        ),
    ];
    for (tasks, message) in cases {
        let mut graph = Graph::new();
        for (task, input, output) in tasks {
            graph.add(task, input, output);
        }
        let error = graph
            .start(&Setup::new(), &MemoryTables::new())
            .unwrap_err();
        assert!(error.to_string().contains(message), "{message}: {error}");
    }
}

/// Two sources, each read by one task, and two tasks that read the edges of both.
#[tokio::test]
async fn a_continuous_run_sends_the_rows_of_two_sources_over_an_exchange() {
    let (setup, second) = two_sources();
    let tables = MemoryTables::new();
    let mut graph = Graph::new();
    for source in 0..2 {
        let to = LocalOutput::Exchange(plan(source));
        graph.add(at(source, 0), LocalInput::Source(SourceId(source)), to);
    }
    for p in 0..2 {
        let edges = vec![EdgeId(0), EdgeId(1)];
        graph.add(at(2, p), LocalInput::Edges(edges), LocalOutput::Sink);
    }
    let seen = Arc::clone(&graph.seen);
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let query = setup.query_of(Arc::new(sink), graph.tasks, graph.query, graph.executor);
    let io = query.prepare_continuous().unwrap();
    let config = loop_config(
        &[SourceId(0), SourceId(1)],
        vec![at(0, 0), at(1, 0)],
        vec![at(2, 0), at(2, 1)],
        BTreeMap::from([(at(0, 0), SourceId(0)), (at(1, 0), SourceId(1))]),
    );
    let mut run = continuous::loop_of(&io, config);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    assert_eq!(start.units.len(), 2, "only the source tasks have units");
    io.launch(start).unwrap();

    let count = |n: usize| {
        let tables = &tables;
        move || values(&tables.rows("t")).len() == n
    };
    let (outcome, ()) = tokio::join!(run.run(), async {
        setup.source.add(rows(&[1, 2, 3])).unwrap();
        second.add(rows(&[1, 11])).unwrap();
        until("the first rows", count(5)).await;
        second.add(rows(&[1, 2])).unwrap();
        until("the later rows", count(7)).await;
        io.canceller().stop();
    });
    assert_eq!(outcome.unwrap(), EpochOutcome::Stopped);
    io.end_tasks();
    assert!(run.wait_for_close().await);

    // A key has one task, whichever source and epoch its rows come from.
    let mut owners: BTreeMap<i64, BTreeSet<u32>> = BTreeMap::new();
    for (partition, value) in lock(&seen).iter() {
        owners.entry(*value).or_default().insert(*partition);
    }
    assert_eq!(owners.keys().copied().collect::<Vec<_>>(), [1, 2, 3, 11]);
    assert!(owners.values().all(|tasks| tasks.len() == 1), "{owners:?}");
    assert_eq!(manifest(&setup, 0).source_offsets.len(), 2);
}

#[test]
fn a_continuous_run_refuses_a_watermark_that_no_source_makes() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let sink = MemorySink::open(&tables, "t", sink_id(), OutputMode::Append, None).unwrap();
    let mut graph = two_to_three(false);
    let guard = EventTimeGuard {
        watermark: WatermarkId(0),
        column: EventTimeColumn::Timestamp(0),
        policy: None,
    };
    graph.tasks[2].guards.push((0, guard));
    let error = setup
        .query_of(Arc::new(sink), graph.tasks, graph.query, graph.executor)
        .prepare_continuous()
        .unwrap_err()
        .to_string();
    assert!(error.contains("that no source makes"), "{error}");
}

/// Edges that note their clock and tell of one alignment.
struct Timed {
    clock_set: Arc<std::sync::atomic::AtomicBool>,
    span: Option<krishiv_exec::exchange::stream::AlignmentSpan>,
}

impl crate::task::FrameInput for Timed {
    fn next(
        &mut self,
    ) -> futures::future::BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    fn set_clock(&mut self, _: &Arc<dyn krishiv_memory::Clock>) {
        self.clock_set
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn take_alignment(&mut self) -> Option<krishiv_exec::exchange::stream::AlignmentSpan> {
        self.span.take()
    }
}

/// The task's loop sees the input only through this wrapper.
#[test]
fn an_input_of_edges_passes_the_clock_and_the_alignment_on() {
    use crate::task::FrameInput as _;
    let clock: Arc<dyn krishiv_memory::Clock> = Arc::new(krishiv_memory::SystemClock::default());
    let now = clock.now();
    let clock_set = Arc::default();
    let mut input = super::super::exchange::TaskInput::Edges(Box::new(Timed {
        clock_set: Arc::clone(&clock_set),
        span: Some(krishiv_exec::exchange::stream::AlignmentSpan {
            start: now,
            end: now,
        }),
    }));
    input.set_clock(&clock);
    assert!(clock_set.load(std::sync::atomic::Ordering::Relaxed));
    assert!(input.take_alignment().is_some());
    assert!(input.take_alignment().is_none());
}
