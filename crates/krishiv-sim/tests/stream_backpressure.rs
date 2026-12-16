// SPDX-License-Identifier: Apache-2.0
//! End-to-end backpressure across two simulated hosts (0.4 S3, ADR 0015 §6): a source task
//! (`krishiv_stream::task::StreamTask`) sends over krishiv-shuffle's remote stream channel to a
//! slow sink. The source's read rate falls to the sink's, its time is counted as backpressured,
//! the sink's receiver never reserves past its budget, and cancelling a stalled source ends it.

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
use krishiv_types::stream::EdgeId;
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
    QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool(),
    )
}

fn sim() -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .rng_seed(7)
        .simulation_duration(Duration::from_secs(120))
        .build()
}

/// `FRAMES` data frames of `ROWS` rows, keys counting up, then `End`; never idle.
struct Generator {
    next: i64,
}

impl FrameInput for Generator {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        let frame = if self.next < FRAMES {
            self.next += 1;
            StreamFrame::Data(batch((self.next - 1) * ROWS))
        } else {
            StreamFrame::End
        };
        Box::pin(async move { Ok(Some(frame)) })
    }
}

/// The remote sender as a task's output.
struct Remote(RemoteSender);

impl FrameOutput for Remote {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        self.0.send(frame)
    }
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
    /// Data frames the sink had taken when the source finished.
    taken_at_source_end: Option<usize>,
    /// Sim time the source ran.
    source_elapsed: Duration,
    source: Option<Result<TaskTimes, String>>,
    sink: Option<Result<(), String>>,
    /// The sink pool's reservation once the reader was open, and the most seen after.
    reserved_open: usize,
    reserved_max: usize,
    /// The sink pool's reservation after the reader and bridge were dropped.
    reserved_end: Option<usize>,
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
                if let StreamFrame::Data(b) = &frame {
                    let col = b.data().column(0).as_any().downcast_ref::<Int64Array>();
                    r.keys.extend(col.unwrap().values().iter().copied());
                }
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
        let output = Remote(connect("sink").await?);
        let mut task = StreamTask::new(
            Generator { next: 0 },
            PassThrough,
            output,
            Arc::new(TokioClock),
        );
        let start = tokio::time::Instant::now();
        let result = task.run(&query()).await.map_err(|e| e.to_string());
        let mut r = r.lock().unwrap();
        r.source_elapsed = start.elapsed();
        r.taken_at_source_end = Some(r.keys.len() / ROWS_N);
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
    let behind = FRAMES_N - r.taken_at_source_end.unwrap();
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
    // The sink's receiver never reserved past its budget.
    assert!(r.reserved_open >= 1024 + 4096);
    assert_eq!(r.reserved_max, r.reserved_open);
    assert_eq!(r.reserved_end, Some(0));
}

#[test]
fn cancelling_a_stalled_source_ends_it_and_the_sink_frees_its_memory() {
    let run = Arc::new(Mutex::new(Run::default()));
    let mut sim = sim();
    sim.client("sink", sink(None, Arc::clone(&run)));
    let r = Arc::clone(&run);
    sim.client("source", async move {
        let output = Remote(connect("sink").await?);
        let mut task = StreamTask::new(
            Generator { next: 0 },
            PassThrough,
            output,
            Arc::new(TokioClock),
        );
        let meter = task.meter();
        let q = query();
        let stalled = tokio::time::timeout(Duration::from_secs(2), task.run(&q)).await;
        assert!(stalled.is_err(), "the source should wait for credit");
        let read = meter.read().rows_in;
        assert!(read > 0 && read < (FRAMES * ROWS) as u64, "{read}");
        q.cancel();
        let result = task.run(&q).await.map(|_| ()).map_err(|e| e.to_string());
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
