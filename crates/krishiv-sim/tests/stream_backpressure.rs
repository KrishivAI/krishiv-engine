// SPDX-License-Identifier: Apache-2.0
//! End-to-end backpressure across two simulated hosts (0.4 S3, ADR 0015 §6): a source task
//! (`krishiv_stream::task::StreamTask`) sends over krishiv-shuffle's remote stream channel to a
//! slow sink. The source's read rate falls to the sink's, its time is counted as backpressured,
//! the rows held between the two tasks (queued, on the wire, in flight) stay within the receiver's
//! credit plus one frame, the batch the source holds while it waits is charged to its in-flight
//! reservation, and cancelling a stalled source ends it.

#![expect(clippy::unwrap_used, reason = "test code")]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::future::{BoxFuture, join};
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{
    LocalStreamChannel, StreamChannelConfig, StreamExchangeReader, StreamFrame, StreamSender,
};
use krishiv_exec::{ExecConfig, QueryContext, QueryId, TokioClock, WorkloadClass};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_shuffle::stream_remote::{RemoteSender, bridge};
use krishiv_sim::stream::tcp_wire;
use krishiv_stream::task::{FrameInput, FrameOutput, PassThrough, StreamTask, TaskTimes};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId, WatermarkView};
use turmoil::net::{TcpListener, TcpStream};

const EDGE: EdgeId = EdgeId(11);
const PORT: u16 = 9400;
/// Frames the source has to send.
const FRAMES: i64 = 200;
const ROWS: i64 = 16;
/// The same counts as `usize` and `u32`.
const FRAMES_N: usize = 200;
const ROWS_N: usize = 16;
const FRAMES_U32: u32 = 200;
/// The sink's time per data frame.
const SINK_PAUSE: Duration = Duration::from_millis(10);

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]))
}

fn batch(start: i64) -> Batch {
    let col = Int64Array::from_iter_values(start..start + ROWS);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

fn config() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 1024,
        receiver_bytes: 4096,
        max_frame_bytes: 2048,
    }
}

fn pool() -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit: Some(1 << 20),
        ..MemoryConfig::default()
    })
}

fn query() -> Arc<QueryContext> {
    query_on(pool())
}

fn query_on(pool: Arc<dyn MemoryPool>) -> Arc<QueryContext> {
    QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    )
}

/// The Arrow memory size of one row of [`batch`].
fn bytes_per_row() -> usize {
    batch(0).data().get_array_memory_size().div_ceil(ROWS_N)
}

fn sim() -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .rng_seed(7)
        .simulation_duration(Duration::from_secs(120))
        .build()
}

/// `EpochStart(0)`, `FRAMES` data frames of `ROWS` rows, keys counting up, then `End`; never idle.
struct Generator {
    next: i64,
    started: bool,
}

impl Generator {
    fn new() -> Self {
        Self {
            next: 0,
            started: false,
        }
    }
}

impl FrameInput for Generator {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        let frame = if !self.started {
            self.started = true;
            StreamFrame::EpochStart(Arc::new(EpochContext {
                epoch: EpochId(0),
                batch_timestamp_us: 0,
                watermark: WatermarkView::default(),
            }))
        } else if self.next < FRAMES {
            self.next += 1;
            StreamFrame::Data(batch((self.next - 1) * ROWS))
        } else {
            StreamFrame::End
        };
        Box::pin(async move { Ok(Some((0, frame))) })
    }
}

/// The remote sender as a task's output; with a run, it appends `Sent` (the rows sent so far)
/// to the run's log after each send.
struct Remote(RemoteSender, Option<Arc<Mutex<Run>>>, u64);

impl FrameOutput for Remote {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        let rows = match &frame {
            StreamFrame::Data(b) => b.num_rows() as u64,
            _ => 0,
        };
        let Self(sender, log, sent) = self;
        Box::pin(async move {
            sender.send(frame).await?;
            *sent += rows;
            if let Some(log) = log {
                log.lock().unwrap().events.push(Event::Sent(*sent));
            }
            Ok(())
        })
    }
}

/// One host's observation, appended to the run's shared log in the order it happened; no host
/// reads the log while the simulation runs (nothing live crosses a host).
#[derive(Debug, Clone, Copy)]
enum Event {
    /// The source finished sending a frame; rows sent so far.
    Sent(u64),
    /// The sink received a frame: rows taken before it, and after it.
    Received { before: u64, after: u64 },
    /// The source task returned.
    SourceEnd,
}

async fn connect(host: &str) -> Result<RemoteSender, KrishivError> {
    let stream = loop {
        match TcpStream::connect((host, PORT)).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let (tx, rx) = tcp_wire(stream);
    RemoteSender::connect(tx, rx, 0, config()).await
}

/// What the two hosts saw.
#[derive(Debug, Default)]
struct Run {
    /// The sink's rows in order.
    keys: Vec<i64>,
    /// Both hosts' observations, in order; read only after the simulation.
    events: Vec<Event>,
    /// Sim time the source ran.
    source_elapsed: Duration,
    source: Option<Result<TaskTimes, String>>,
    sink: Option<Result<(), String>>,
    /// The sink pool's reservation once the reader was open, and the most seen after.
    reserved_open: usize,
    reserved_max: usize,
    /// The sink pool's reservation after the reader and bridge were dropped.
    reserved_end: Option<usize>,
    /// The most the source held unsent (its meter's gauge), and whether its pool was charged
    /// meanwhile, sampled every millisecond.
    source_held_max: u64,
    source_pool_charged: bool,
}

/// The sink host: bridges the one input onto a local channel and reads it through an
/// exchange reader, `pause` per data frame (none: it never reads, until the input fails).
async fn sink(pause: Option<Duration>, run: Arc<Mutex<Run>>) -> turmoil::Result {
    let root = pool();
    let ch = LocalStreamChannel::new(config());
    let input = ch.bridged_input(EDGE, 0, 0, schema())?;
    let q = root.child("sink", None);
    let id = q.register("recv", None);
    let mut reader = StreamExchangeReader::open(&ch, EDGE, 0, 0..1, Reservation::new(q, id))?;
    run.lock().unwrap().reserved_open = root.reserved();
    let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
    let bridge_done = std::sync::atomic::AtomicBool::new(false);
    let bridged = async {
        let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
        let (tx, rx) = tcp_wire(stream);
        let ended = bridge(input, tx, rx, 0).await.map_err(|e| e.to_string());
        bridge_done.store(true, std::sync::atomic::Ordering::Release);
        ended
    };
    let drain = async {
        if pause.is_none() {
            // Read nothing until the input is gone, then see how it ended.
            while !bridge_done.load(std::sync::atomic::Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        loop {
            let frame = match reader.recv().await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(()),
                Err(e) => return Err(e.to_string()),
            };
            {
                let mut r = run.lock().unwrap();
                r.reserved_max = r.reserved_max.max(root.reserved());
                let before = r.keys.len() as u64;
                if let StreamFrame::Data(b) = &frame {
                    let col = b.data().column(0).as_any().downcast_ref::<Int64Array>();
                    r.keys.extend(col.unwrap().values().iter().copied());
                }
                let after = r.keys.len() as u64;
                r.events.push(Event::Received { before, after });
            }
            if let Some(pause) = pause {
                tokio::time::sleep(pause).await;
            }
        }
    };
    let (_, drained) = join(bridged, drain).await;
    run.lock().unwrap().sink = Some(drained);
    drop(reader);
    drop(ch);
    run.lock().unwrap().reserved_end = Some(root.reserved());
    Ok(())
}

#[test]
fn a_fast_source_slows_to_a_slow_sink_and_its_time_is_backpressured() {
    let run = Arc::new(Mutex::new(Run::default()));
    let mut sim = sim();
    sim.client("sink", sink(Some(SINK_PAUSE), Arc::clone(&run)));
    let r = Arc::clone(&run);
    sim.client("source", async move {
        let output = Remote(connect("sink").await?, Some(Arc::clone(&r)), 0);
        let root = pool();
        let held = root.child("source", None);
        let id = held.register("in-flight", None);
        let mut task = StreamTask::new(
            Generator::new(),
            PassThrough::default(),
            output,
            Arc::new(TokioClock),
        )
        .with_in_flight(Reservation::new(held, id));
        let start = tokio::time::Instant::now();
        let q = query_on(Arc::clone(&root));
        let sampled = Arc::clone(&r);
        let meter = task.meter();
        let sampler = Box::pin(async move {
            loop {
                {
                    let held = meter.read().held_bytes;
                    let mut s = sampled.lock().unwrap();
                    s.source_held_max = s.source_held_max.max(held);
                    s.source_pool_charged |= held > 0 && root.reserved() as u64 >= held;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        let result = match futures::future::select(Box::pin(task.run(&q)), sampler).await {
            futures::future::Either::Left((result, _)) => result.map_err(|e| e.to_string()),
            futures::future::Either::Right(((), _)) => unreachable!("the sampler never ends"),
        };
        let mut r = r.lock().unwrap();
        r.source_elapsed = start.elapsed();
        r.events.push(Event::SourceEnd);
        r.source = Some(result);
        Ok(())
    });
    sim.run().unwrap();
    let r = run.lock().unwrap();
    assert_eq!(r.sink, Some(Ok(())));
    let times = r.source.clone().unwrap().unwrap();
    // Every row, in order.
    assert_eq!(r.keys, (0..FRAMES * ROWS).collect::<Vec<_>>());
    assert_eq!(times.rows_out, (FRAMES * ROWS) as u64);
    // The source could not run ahead: when it finished, the sink had taken all but what the
    // receiver's credit and the wire hold, so the source ran at the sink's pace.
    // Replayed from the log: rows sent and taken when the source ended, and the most rows sent
    // and not yet taken when the sink received a frame (queued, on the wire).
    let (mut sent, mut taken, mut taken_at_source_end, mut backlog_max_rows) = (0, 0, None, 0);
    for event in &r.events {
        match *event {
            Event::Sent(rows) => sent = rows,
            Event::Received { before, after } => {
                backlog_max_rows = backlog_max_rows.max(sent.saturating_sub(before));
                taken = after;
            }
            Event::SourceEnd => {
                taken_at_source_end = Some(usize::try_from(taken).unwrap() / ROWS_N);
            }
        }
    }
    let behind = FRAMES_N - taken_at_source_end.unwrap();
    assert!(
        behind < FRAMES_N / 4,
        "the source ran {behind} frames ahead"
    );
    assert!(
        r.source_elapsed >= SINK_PAUSE * (FRAMES_U32 * 3 / 4),
        "{:?}",
        r.source_elapsed
    );
    // And it spent that time waiting to send.
    let total = times.busy_ns + times.backpressured_ns + times.idle_ns;
    assert!(times.backpressured_ns * 10 >= total * 9, "{times:?}");
    // The rows held between the tasks, measured (sent by the source, not yet taken by the sink),
    // fit in the receiver's credit plus one frame: the receiver's budget is the real bound.
    let config = config();
    let bound = config.min_input_bytes + config.receiver_bytes + config.max_frame_bytes;
    let held = usize::try_from(backlog_max_rows).unwrap() * bytes_per_row();
    assert!(
        backlog_max_rows > 0 && held <= bound,
        "{held} bytes held, bound {bound}"
    );
    assert!(r.reserved_open >= 1024 + 4096);
    assert_eq!(r.reserved_max, r.reserved_open);
    assert_eq!(r.reserved_end, Some(0));
    // The source's batch, held while it waited for credit, was in its pool, and only that.
    let one = batch(0).data().get_array_memory_size() as u64;
    assert!(r.source_pool_charged);
    assert!(
        r.source_held_max > 0 && r.source_held_max <= one,
        "{} held at the source, one batch is {one}",
        r.source_held_max
    );
}

#[test]
fn cancelling_a_stalled_source_ends_it_and_the_sink_frees_its_memory() {
    let run = Arc::new(Mutex::new(Run::default()));
    let mut sim = sim();
    sim.client("sink", sink(None, Arc::clone(&run)));
    let r = Arc::clone(&run);
    sim.client("source", async move {
        let output = Remote(connect("sink").await?, None, 0);
        let mut task = StreamTask::new(
            Generator::new(),
            PassThrough::default(),
            output,
            Arc::new(TokioClock),
        );
        let meter = task.meter();
        let q = query();
        // The query is cancelled while `run` waits inside a send: the cancel, not a dropped
        // future, ends it.
        let (ran, ()) = tokio::join!(task.run(&q), async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let read = meter.read();
            assert!(
                read.rows_in > 0 && read.rows_in < (FRAMES * ROWS) as u64,
                "{read:?}"
            );
            assert!(
                read.held_bytes > 0,
                "the source waits inside a send: {read:?}"
            );
            q.cancel();
        });
        let result = ran.map(|_| ()).map_err(|e| e.to_string());
        r.lock().unwrap().source = Some(result.map(|()| meter.read()));
        // Dropping the task drops its sender: the sink's input ends without `End`.
        drop(task);
        Ok(())
    });
    sim.run().unwrap();
    let r = run.lock().unwrap();
    let cancelled = r.source.clone().unwrap().unwrap_err();
    assert!(cancelled.contains("cancel"), "{cancelled}");
    assert!(r.sink.clone().unwrap().is_err(), "{:?}", r.sink);
    assert_eq!(r.reserved_end, Some(0));
}
