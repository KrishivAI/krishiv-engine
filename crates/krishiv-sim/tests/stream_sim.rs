// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel (0.4 S1) between simulated hosts over turmoil
//! TCP: frames cross in order with data sliced by credit, an oversized row
//! goes alone, a sender that goes away before `End` fails the receiver, and
//! a stream hash exchange rescaled from 3 to 8 tasks sends each key group to
//! its owner, the global key (no key columns) to the owner of
//! `EMPTY_KEY_GROUP` (S0 §1.3).
#![expect(clippy::unwrap_used, reason = "test code")]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, ArrayRef, Int64Array, ListArray, RecordBatch, StructArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use futures::TryStreamExt as _;
use futures::future::{join, join_all};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    BarrierFrame, BarrierKind, InputState, LocalStreamChannel, StreamChannel, StreamChannelConfig,
    StreamExchangeReader, StreamExchangeWriter, StreamFrame, StreamReceiver, StreamSender,
    WatermarkFrame, route,
};
use krishiv_exec::physical::{HashScheme, PhysNode, StreamExchangePlan};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_kernels::hash::routing::{EMPTY_KEY_GROUP, KEY_GROUPS, key_group, key_group_range};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_shuffle::stream_remote::{RemoteSender, bridge};
use krishiv_sim::stream::tcp_wire;
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, Restore, StateBackend as _, StateNamespace, StateOperatorId,
    StateSlot, StateSlots,
};
use krishiv_types::batch::Batch;
use krishiv_types::parse_data_type;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId, QueryId, WatermarkView};
use turmoil::net::{TcpListener, TcpStream};

const EDGE: EdgeId = EdgeId(7);
/// Input `from` of a receiver listens on `PORT + from`.
const PORT: u16 = 9300;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
}

fn batch(keys: impl IntoIterator<Item = i64>) -> Batch {
    let col = Int64Array::from_iter_values(keys);
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(col)]).unwrap())
}

fn keys_of(b: &Batch) -> Vec<i64> {
    let col = b.data().column(0).as_any().downcast_ref::<Int64Array>();
    col.unwrap().values().to_vec()
}

fn memory() -> (Arc<dyn MemoryPool>, Reservation) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    });
    let query = root.child("q", None);
    let id = query.register("recv", None);
    (root, Reservation::new(query, id))
}

fn small() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 1024,
        receiver_bytes: 4096,
        max_frame_bytes: 2048,
    }
}

fn tiny() -> StreamChannelConfig {
    StreamChannelConfig {
        min_input_bytes: 16,
        receiver_bytes: 16,
        max_frame_bytes: 16,
    }
}

fn barrier(e: u64) -> StreamFrame {
    StreamFrame::Barrier(BarrierFrame {
        epoch: EpochId(e),
        kind: BarrierKind::Checkpoint,
    })
}

fn kind(f: &StreamFrame) -> String {
    match f {
        StreamFrame::Data(b) => format!("data{}", b.num_rows()),
        StreamFrame::Barrier(b) => format!("barrier{}", b.epoch.0),
        StreamFrame::Watermark(w) => format!("wm{}", w.event_time_us),
        StreamFrame::EpochStart(_) => "start".into(),
        StreamFrame::End => "end".into(),
    }
}

fn sim() -> turmoil::Sim<'static> {
    turmoil::Builder::new()
        .rng_seed(5)
        .simulation_duration(Duration::from_secs(60))
        .build()
}

/// What one receiving task saw: its frames as `kind` strings, the keys of
/// its rows per input, and how it ended.
#[derive(Debug, Default)]
struct Seen {
    frames: Vec<String>,
    keys: BTreeMap<u32, Vec<i64>>,
    result: Option<Result<(), String>>,
    /// How each input's bridge ended.
    bridges: Vec<Result<(), String>>,
}

/// Receiving task `to`: listens for `inputs` senders, bridges each onto its
/// local channel and drains it into `seen`.
async fn receive(
    to: u32,
    inputs: u32,
    config: StreamChannelConfig,
    max_rows: usize,
    seen: Arc<Mutex<Seen>>,
) -> turmoil::Result {
    let ch = LocalStreamChannel::new(config);
    let (_root, mem) = memory();
    let mut rx = ch.receiver(EDGE, to, 0..inputs, mem)?;
    let mut bridges = Vec::new();
    for from in 0..inputs {
        let input = ch.bridged_input(EDGE, from, to, schema())?;
        let listener = TcpListener::bind(("0.0.0.0", PORT + u16::try_from(from)?)).await?;
        bridges.push(async move {
            let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
            let (tx, rx) = tcp_wire(stream);
            bridge(input, tx, rx, from).await.map_err(|e| e.to_string())
        });
    }
    let drain = async {
        loop {
            match rx.recv().await {
                Ok(Some((from, f))) => {
                    let mut s = seen.lock().unwrap();
                    if let StreamFrame::Data(b) = &f {
                        assert!(b.num_rows() <= max_rows, "{} rows", b.num_rows());
                        s.keys.entry(from).or_default().extend(keys_of(b));
                    }
                    s.frames.push(kind(&f));
                }
                Ok(None) => return Ok(()),
                Err(e) => return Err(e.to_string()),
            }
        }
    };
    let (bridged, drained) = join(join_all(bridges), drain).await;
    let mut s = seen.lock().unwrap();
    s.bridges = bridged;
    s.result = Some(drained);
    Ok(())
}

async fn connect(
    host: &str,
    from: u32,
    config: StreamChannelConfig,
) -> Result<RemoteSender, KrishivError> {
    let port = PORT + u16::try_from(from).unwrap();
    // The receiver may not listen yet: retry until it does.
    let stream = loop {
        match TcpStream::connect((host, port)).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    let (tx, rx) = tcp_wire(stream);
    RemoteSender::connect(tx, rx, from, config).await
}

#[test]
fn frames_cross_two_hosts_in_order_and_data_is_sliced_by_credit() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut sim = sim();
    let s = Arc::clone(&seen);
    sim.client("recv", receive(0, 1, small(), 2048 / 8, s));
    sim.client("send", async {
        let mut tx = connect("recv", 0, small()).await?;
        tx.send(barrier(1)).await?;
        tx.send(epoch_start(2)).await?;
        tx.send(StreamFrame::Data(batch(0..1000))).await?;
        tx.send(StreamFrame::Watermark(WatermarkFrame {
            event_time_us: 5,
            state: InputState::Active,
        }))
        .await?;
        tx.send(barrier(2)).await?;
        tx.send(epoch_start(3)).await?;
        tx.send(StreamFrame::Data(batch(1000..1010))).await?;
        tx.send(StreamFrame::End).await?;
        Ok(())
    });
    sim.run().unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.result, Some(Ok(())));
    assert!(seen.bridges.iter().all(Result::is_ok), "{:?}", seen.bridges);
    let f = &seen.frames;
    assert_eq!(&f[..2], ["barrier1", "start"]);
    let wm = f.iter().position(|k| k == "wm5").unwrap();
    assert!(f[2..wm].iter().all(|k| k.starts_with("data")), "{f:?}");
    assert!(wm >= 6, "1000 rows in at least 4 frames: {f:?}");
    assert_eq!(&f[wm..], ["wm5", "barrier2", "start", "data10", "end"]);
    assert_eq!(seen.keys[&0], (0..1010).collect::<Vec<_>>());
}

#[test]
fn an_oversized_row_goes_alone_over_the_wire() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut sim = sim();
    let s = Arc::clone(&seen);
    sim.client("recv", receive(0, 1, tiny(), 1, s));
    sim.client("send", async {
        let mut tx = connect("recv", 0, tiny()).await?;
        tx.send(StreamFrame::Data(batch(0..5))).await?;
        tx.send(StreamFrame::End).await?;
        Ok(())
    });
    sim.run().unwrap();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.result, Some(Ok(())));
    assert!(seen.bridges.iter().all(Result::is_ok), "{:?}", seen.bridges);
    assert_eq!(seen.keys[&0], (0..5).collect::<Vec<_>>());
}

#[test]
fn a_sender_gone_before_end_fails_the_receiver() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut sim = sim();
    let s = Arc::clone(&seen);
    sim.client("recv", receive(0, 1, small(), usize::MAX, s));
    sim.client("send", async {
        let mut tx = connect("recv", 0, small()).await?;
        tx.send(barrier(1)).await?;
        tx.send(epoch_start(2)).await?;
        tx.send(StreamFrame::Data(batch(0..10))).await?;
        // Dropped without `End`: the connection closes.
        drop(tx);
        Ok(())
    });
    sim.run().unwrap();
    let seen = seen.lock().unwrap();
    let err = seen.result.clone().unwrap().unwrap_err();
    assert!(err.contains("ended without End"), "{err}");
    let bridged = seen.bridges[0].clone().unwrap_err();
    assert!(bridged.contains("closed before End"), "{bridged}");
    assert_eq!(seen.frames, ["barrier1", "start", "data10"]);
}

#[test]
fn a_crashed_sender_host_fails_the_receiver() {
    let seen = Arc::new(Mutex::new(Seen::default()));
    let mut sim = sim();
    let s = Arc::clone(&seen);
    sim.client("recv", receive(0, 1, small(), usize::MAX, s));
    sim.host("send", || async {
        let mut tx = connect("recv", 0, small()).await?;
        tx.send(barrier(1)).await?;
        let mut e = 2;
        loop {
            tx.send(epoch_start(e)).await?;
            tx.send(StreamFrame::Data(batch(0..10))).await?;
            tx.send(barrier(e)).await?;
            e += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    while seen.lock().unwrap().frames.len() < 6 {
        sim.step().unwrap();
    }
    sim.crash("send");
    sim.run().unwrap();
    let seen = seen.lock().unwrap();
    assert!(seen.result.clone().unwrap().is_err(), "{:?}", seen.result);
    assert_eq!(
        seen.frames.last().map(String::as_str).map(|k| k == "end"),
        Some(false)
    );
}

/// `keys` as the nested key `struct<l: array<bigint>>` of `{[k, k + 1]}`.
fn nested(keys: &Int64Array) -> ArrayRef {
    let items = Int64Array::from_iter_values(keys.values().iter().flat_map(|&k| [k, k + 1]));
    let item = Arc::new(Field::new("item", DataType::Int64, false));
    let lengths = OffsetBuffer::from_lengths(std::iter::repeat_n(2, keys.len()));
    let list = ListArray::new(item, lengths, Arc::new(items), None);
    let field = Field::new("l", list.data_type().clone(), false);
    Arc::new(StructArray::new(
        vec![field].into(),
        vec![Arc::new(list)],
        None,
    ))
}

/// `rows` with their [`nested`] key as a second column.
fn with_nested(rows: &Batch) -> Batch {
    let k = Int64Array::from(keys_of(rows));
    let key = nested(&k);
    Batch::new(RecordBatch::try_from_iter([("k", Arc::new(k) as ArrayRef), ("n", key)]).unwrap())
}

/// Three sending tasks route the same rows (keys 0..300, 100 per task) by
/// `keys` to `n` receiving tasks; the keys each receiver got. Column 0 is
/// the key, column 1 the same key nested, which only `scheme` version 2
/// routes; column 0 alone crosses.
fn exchange(keys: &'static [usize], scheme: HashScheme, n: u32) -> Vec<Vec<i64>> {
    const SENDERS: u32 = 3;
    let seen: Vec<_> = (0..n)
        .map(|_| Arc::new(Mutex::new(Seen::default())))
        .collect();
    let mut sim = sim();
    for (to, s) in (0..n).zip(&seen) {
        sim.client(
            format!("r{to}"),
            receive(to, SENDERS, small(), usize::MAX, Arc::clone(s)),
        );
    }
    for from in 0..SENDERS {
        sim.client(format!("s{from}"), async move {
            let mut txs = Vec::new();
            for to in 0..n {
                txs.push(connect(&format!("r{to}"), from, small()).await?);
            }
            let start = i64::from(from) * 100;
            let rows = with_nested(&batch(start..start + 100));
            for (to, part) in route(&rows, keys, scheme, n)? {
                let part = Batch::new(part.data().project(&[0])?);
                txs[to as usize].send(StreamFrame::Data(part)).await?;
            }
            for tx in &mut txs {
                tx.send(barrier(1)).await?;
                tx.send(StreamFrame::End).await?;
            }
            Ok(())
        });
    }
    sim.run().unwrap();
    seen.iter()
        .map(|s| {
            let s = s.lock().unwrap();
            assert_eq!(s.result, Some(Ok(())));
            assert!(s.bridges.iter().all(Result::is_ok), "{:?}", s.bridges);
            let mut keys: Vec<i64> = s.keys.values().flatten().copied().collect();
            keys.sort_unstable();
            keys
        })
        .collect()
}

fn group_of_column(column: &dyn Array) -> u32 {
    let mut h = Vec::new();
    krishiv_kernels::hash::routing::hash_columns(&[column], &mut h).unwrap();
    key_group(h[0])
}

fn group_of(k: i64) -> u32 {
    group_of_column(&Int64Array::from(vec![k]))
}

#[test]
fn a_rescale_from_3_to_8_keeps_each_key_group_with_its_owner() {
    let all: Vec<i64> = (0..300).collect();
    for n in [3, 8] {
        let got = exchange(&[0], HashScheme::KeyGroupV1, n);
        for (to, keys) in (0..n).zip(&got) {
            let owned = key_group_range(to, n);
            assert!(
                keys.iter().all(|&k| owned.contains(&group_of(k))),
                "n={n} task {to}"
            );
        }
        let mut union: Vec<i64> = got.concat();
        union.sort_unstable();
        assert_eq!(union, all, "n={n}");
    }
}

/// A nested key at 1, 3 and 8 tasks (0.4 gap 5): each row reaches the owner
/// of its key's group, whichever task sent it, and none is lost.
#[test]
fn a_nested_key_rescales_with_its_key_groups() {
    let all: Vec<i64> = (0..300).collect();
    for n in [1, 3, 8] {
        let got = exchange(&[1], HashScheme::KeyGroupV2, n);
        for (to, keys) in (0..n).zip(&got) {
            let owned = key_group_range(to, n);
            assert!(!keys.is_empty(), "n={n} task {to}");
            assert!(
                keys.iter()
                    .all(|&k| owned.contains(&group_of_column(&nested(&vec![k].into())))),
                "n={n} task {to}"
            );
        }
        let mut union: Vec<i64> = got.concat();
        union.sort_unstable();
        assert_eq!(union, all, "n={n}");
    }
}

/// The state key of each row of a nested key column: its key group, then its
/// `norm v1` bytes, as a stateful operator writes it.
fn state_keys(column: &ArrayRef) -> Vec<Bytes> {
    let ty = parse_data_type("struct<l: array<bigint>>").unwrap();
    let encoder = NormKeyEncoder::new(&[ty]).unwrap();
    let columns = [Arc::clone(column)];
    let groups = encoder.key_groups(&columns, column.len()).unwrap();
    let bytes = encoder.encode(&columns, column.len()).unwrap();
    groups
        .into_iter()
        .zip(bytes)
        .map(|(g, b)| encode_key(KeyGroup::new(g.into()).unwrap(), StateSlot(0), &b))
        .collect()
}

/// A checkpoint of one task restarted at 1, 3 and 8 tasks, with a struct key
/// (0.4 gap 5): the exchange sends each row to the task that restored its
/// key's state, and no task holds a key that is not sent to it.
#[tokio::test]
async fn state_of_a_nested_key_restores_where_the_exchange_sends_it() {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(1),
    };
    let backend = MemoryBackend::new();
    let rows = with_nested(&batch(0..300));
    let slots = StateSlots::new([StateSlot(0)], []);
    let mut state = (backend.open(&ns, 1, 0..KEY_GROUPS, &slots, None).await).unwrap();
    for (key, k) in state_keys(rows.data().column(1)).into_iter().zip(0_i64..) {
        state.put(key, Bytes::copy_from_slice(&k.to_be_bytes()));
    }
    let checkpoint = state.commit_epoch(EpochId(1)).await.unwrap();
    drop(state);

    for n in [1, 3, 8] {
        let mut parts: BTreeMap<u32, Vec<Batch>> = BTreeMap::new();
        for (to, part) in route(&rows, &[1], HashScheme::KeyGroupV2, n).unwrap() {
            parts.entry(to).or_default().push(part);
        }
        let mut found = 0;
        for task in 0..n {
            let state = backend
                .open(
                    &ns,
                    1,
                    key_group_range(task, n),
                    &slots,
                    Restore::for_tests(std::slice::from_ref(&checkpoint)),
                )
                .await
                .unwrap();
            let held: BTreeMap<Bytes, Bytes> = state
                .scan_range(KeyRef(&[]), KeyRef(&[u8::MAX; 2]), EpochId(1))
                .try_collect()
                .await
                .unwrap();
            let mut sent = BTreeMap::new();
            for part in parts.remove(&task).unwrap_or_default() {
                let keys = state_keys(part.data().column(1));
                for (key, k) in keys.into_iter().zip(keys_of(&part)) {
                    sent.insert(key, Bytes::copy_from_slice(&k.to_be_bytes()));
                }
            }
            assert_eq!(sent, held, "n={n} task {task}");
            found += held.len();
        }
        assert_eq!(found, 300, "n={n}");
    }
}

#[test]
fn a_global_key_goes_to_the_owner_of_the_empty_key_group_at_3_and_8_tasks() {
    let all: Vec<i64> = (0..300).collect();
    for n in [3, 8] {
        let got = exchange(&[], HashScheme::KeyGroupV1, n);
        let owner = (0..n)
            .find(|&t| key_group_range(t, n).contains(&EMPTY_KEY_GROUP))
            .unwrap();
        for (to, keys) in (0..n).zip(&got) {
            if to == owner {
                assert_eq!(keys, &all, "n={n}");
            } else {
                assert!(keys.is_empty(), "n={n} task {to}: {keys:?}");
            }
        }
        if n == 8 {
            assert_ne!(owner, 0);
        }
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// A channel of pre-connected remote senders, one per (from, to).
struct Connected(Mutex<BTreeMap<(u32, u32), RemoteSender>>);

impl std::fmt::Debug for Connected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Connected")
    }
}

impl StreamChannel for Connected {
    fn sender(
        &self,
        _edge: EdgeId,
        from: u32,
        to: u32,
        _schema: SchemaRef,
    ) -> Result<Box<dyn StreamSender>, KrishivError> {
        let mut conns = self
            .0
            .lock()
            .map_err(|_| internal("connections poisoned".to_owned()))?;
        let tx = conns
            .remove(&(from, to))
            .ok_or_else(|| internal(format!("no connection {from} -> {to}")))?;
        Ok(Box::new(tx))
    }

    fn receiver(
        &self,
        _edge: EdgeId,
        _to: u32,
        _inputs: std::ops::Range<u32>,
        _memory: Reservation,
    ) -> Result<Box<dyn StreamReceiver>, KrishivError> {
        Err(internal("send side only".to_owned()))
    }
}

fn epoch_start(e: u64) -> StreamFrame {
    StreamFrame::EpochStart(Arc::new(EpochContext {
        epoch: EpochId(e),
        batch_timestamp_us: 0,
        watermark: WatermarkView::default(),
    }))
}

/// Receiving task `to`: like [`receive`], through a `StreamExchangeReader`.
async fn read_through(to: u32, inputs: u32, seen: Arc<Mutex<Seen>>) -> turmoil::Result {
    let ch = LocalStreamChannel::new(small());
    let (_root, mem) = memory();
    let mut reader = StreamExchangeReader::open(&ch, EDGE, to, 0..inputs, mem)?;
    let mut bridges = Vec::new();
    for from in 0..inputs {
        let input = ch.bridged_input(EDGE, from, to, schema())?;
        let listener = TcpListener::bind(("0.0.0.0", PORT + u16::try_from(from)?)).await?;
        bridges.push(async move {
            let (stream, _) = listener.accept().await.map_err(|e| e.to_string())?;
            let (tx, rx) = tcp_wire(stream);
            bridge(input, tx, rx, from).await.map_err(|e| e.to_string())
        });
    }
    let drain = async {
        loop {
            match reader.recv().await {
                Ok(Some(f)) => {
                    let mut s = seen.lock().unwrap();
                    if let StreamFrame::Data(b) = &f {
                        // Keyed by the barriers seen before: the epoch.
                        let epoch = s.frames.iter().filter(|k| k.starts_with("barrier")).count();
                        let epoch = u32::try_from(epoch).unwrap();
                        s.keys.entry(epoch).or_default().extend(keys_of(b));
                    }
                    s.frames.push(kind(&f));
                }
                Ok(None) => return Ok(()),
                Err(e) => return Err(e.to_string()),
            }
        }
    };
    let (bridged, drained) = join(join_all(bridges), drain).await;
    let mut s = seen.lock().unwrap();
    s.bridges = bridged;
    s.result = Some(drained);
    Ok(())
}

/// Two writer tasks into three reader tasks over simulated TCP: each reader
/// sees one start per epoch, the merged watermark once, one aligned barrier
/// per epoch with exactly its key groups' rows of that epoch before it, and
/// one end.
#[test]
fn two_writers_into_three_readers_align_over_the_remote_channel() {
    const WRITERS: u32 = 2;
    const READERS: u32 = 3;
    let seen: Vec<_> = (0..READERS)
        .map(|_| Arc::new(Mutex::new(Seen::default())))
        .collect();
    let mut sim = sim();
    for (to, s) in (0..READERS).zip(&seen) {
        sim.client(format!("r{to}"), read_through(to, WRITERS, Arc::clone(s)));
    }
    for from in 0..WRITERS {
        sim.client(format!("w{from}"), async move {
            let mut conns = BTreeMap::new();
            for to in 0..READERS {
                conns.insert((from, to), connect(&format!("r{to}"), from, small()).await?);
            }
            let plan = StreamExchangePlan {
                edge: EDGE,
                input: Box::new(PhysNode::OneRow),
                keys: vec![0],
                schema: schema(),
            };
            let ch = Connected(Mutex::new(conns));
            let mut w = StreamExchangeWriter::open(&ch, &plan, from, READERS)?;
            let start = i64::from(from) * 100;
            w.send(epoch_start(0)).await?;
            w.send(StreamFrame::Data(batch(start..start + 100))).await?;
            w.send(barrier(0)).await?;
            w.send(epoch_start(1)).await?;
            w.send(StreamFrame::Watermark(WatermarkFrame {
                event_time_us: 10_000,
                state: InputState::Active,
            }))
            .await?;
            w.send(StreamFrame::Data(batch(start + 1000..start + 1100)))
                .await?;
            w.send(barrier(1)).await?;
            w.send(StreamFrame::End).await?;
            Ok(())
        });
    }
    sim.run().unwrap();
    let mut all = Vec::new();
    for (to, s) in (0..READERS).zip(&seen) {
        let s = s.lock().unwrap();
        assert_eq!(s.result, Some(Ok(())), "task {to}");
        assert!(s.bridges.iter().all(Result::is_ok), "{:?}", s.bridges);
        let f = &s.frames;
        assert_eq!(f.iter().filter(|k| *k == "start").count(), 2, "{f:?}");
        assert_eq!(f.iter().filter(|k| *k == "wm10000").count(), 1, "{f:?}");
        assert_eq!(f.iter().filter(|k| *k == "barrier0").count(), 1, "{f:?}");
        assert_eq!(f.last().map(String::as_str), Some("end"));
        assert_eq!(f.iter().filter(|k| *k == "end").count(), 1);
        assert_eq!(f.iter().filter(|k| *k == "barrier1").count(), 1, "{f:?}");
        // Exactly this task's epoch-0 keys before barrier 0, its epoch-1
        // keys between the barriers, nothing after barrier 1.
        let owned = key_group_range(to, READERS);
        let mine = |r: std::ops::Range<i64>| -> Vec<i64> {
            r.filter(|&k| owned.contains(&group_of(k))).collect()
        };
        let sorted = |e: u32| -> Vec<i64> {
            let mut k = s.keys.get(&e).cloned().unwrap_or_default();
            k.sort_unstable();
            k
        };
        assert_eq!(sorted(0), mine(0..200), "task {to} epoch 0");
        assert_eq!(sorted(1), mine(1000..1200), "task {to} epoch 1");
        assert!(!s.keys.contains_key(&2), "task {to}: rows after barrier 1");
        all.extend(s.keys.values().flatten().copied());
    }
    all.sort_unstable();
    let want: Vec<i64> = (0..100)
        .chain(100..200)
        .chain(1000..1100)
        .chain(1100..1200)
        .collect();
    assert_eq!(all, want);
}
