// SPDX-License-Identifier: Apache-2.0
//! The source against the in-process server of `crate::fake`, over an in-memory checkpoint.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, SystemClock, TreePool};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::task::JoinHandle;
use tonic::Code;

use super::*;
use crate::client::method;
use crate::fake::{Fake, Fault, SERVER_TEXT, scope};

type Offsets = BTreeMap<SplitId, SourceOffset>;

/// A checkpoint that outlives the runs of its query.
struct Rig {
    fake: Fake,
    root: CheckpointRoot,
}

/// One run of the query. Dropping it is a crash.
struct Run {
    source: InboxSource,
    lanes: Vec<JoinHandle<KrishivError>>,
}

impl Drop for Run {
    fn drop(&mut self) {
        for lane in &self.lanes {
            lane.abort();
        }
    }
}

fn reservation() -> Reservation {
    let config = MemoryConfig {
        limit: Some(64 << 20),
        ..MemoryConfig::default()
    };
    let pool: Arc<dyn MemoryPool> = TreePool::new(&config);
    let query = pool.child("q", None);
    let id = query.register("receiver", None);
    Reservation::new(query, id)
}

fn message(text: &str) -> PubsubMessage {
    PubsubMessage {
        data: text.as_bytes().to_vec().into(),
        ..PubsubMessage::default()
    }
}

impl Rig {
    fn new(fake: Fake) -> Self {
        let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("ckpt/q1"));
        Self { fake, root }
    }

    async fn start() -> Self {
        Self::new(Fake::start().await)
    }

    async fn open(
        &self,
        options: &[(&str, &str)],
        offsets: &Offsets,
    ) -> Result<(InboxSource, Vec<PubsubLane>)> {
        let source = PubsubSource {
            id: SourceId(3),
            root: self.root.clone(),
            generation: 1,
            writer: WriterId([7; 16]),
            clock: Arc::new(SystemClock::new()),
        };
        let mut all = self
            .fake
            .options(&[("subscription", "orders-sub"), ("inboxMaxDelay", "20")]);
        all.extend(
            options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        source.open(&all, scope(), offsets).await
    }

    async fn run(&self, options: &[(&str, &str)]) -> Run {
        let (source, lanes) = self.open(options, &Offsets::new()).await.unwrap();
        let lanes = lanes.into_iter();
        let lanes = lanes
            .map(|lane| tokio::spawn(lane.run(reservation())))
            .collect();
        Run { source, lanes }
    }

    fn publish(&self, texts: &[&str]) {
        for text in texts {
            self.fake.offer(message(text));
        }
    }

    async fn acknowledged(&self) {
        let done = |fake: &Fake| fake.unacknowledged() == 0;
        self.fake.until("the acknowledgements", done).await;
    }
}

impl Run {
    /// Everything stored in the inbox.
    async fn batches(&self) -> Vec<RecordBatch> {
        let mut start = Offsets::new();
        for split in self.source.splits().await.unwrap() {
            let offset = self.source.initial_offset(split.clone(), true).await;
            start.insert(split, offset.unwrap());
        }
        let end = self.source.latest_offset(&start, &ReadLimit::All).await;
        let mut batches = Vec::new();
        for (split, to) in end.unwrap() {
            let from = start[&split].clone();
            let units = self.source.read_units(split, from, Some(to)).await;
            for unit in units.unwrap() {
                let mut reader = self.source.reader(unit).await.unwrap();
                loop {
                    match reader.next().await.unwrap() {
                        SplitEvent::Data(batch) => batches.push(batch.data().clone()),
                        SplitEvent::End => break,
                        _ => {}
                    }
                }
            }
        }
        batches
    }

    /// The payloads in the inbox, sorted, once there are `count`.
    async fn payloads(&self, count: usize) -> Vec<String> {
        for _ in 0..500 {
            let mut found = Vec::new();
            for batch in self.batches().await {
                let values = batch.column(0).as_binary_view().iter().flatten();
                found.extend(values.map(|v| String::from_utf8(v.to_vec()).unwrap()));
            }
            if found.len() >= count {
                found.sort();
                return found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("the inbox did not get {count} messages");
    }

    /// The error of the first lane.
    async fn failure(mut self) -> KrishivError {
        self.lanes.remove(0).await.unwrap()
    }
}

#[tokio::test]
async fn messages_are_rows_and_are_then_acknowledged() {
    let rig = Rig::start().await;
    rig.fake.state().attempt = 3;
    let run = rig.run(&[("includeHeaders", "true")]).await;
    let pairs = [("a", "1"), ("b", "2")].map(|(k, v)| (k.to_owned(), v.to_owned()));
    rig.fake.offer(PubsubMessage {
        attributes: pairs.into(),
        ordering_key: "k".to_owned(),
        ..message("a")
    });
    assert_eq!(run.payloads(1).await, ["a"]);
    rig.acknowledged().await;

    let batches = run.batches().await;
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(batch.schema(), schema(true));
    assert_eq!(batch["messageId"].as_string_view().value(0), "1");
    let time = batch["timestamp"].as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), 1_800_000_000_000_005);
    assert_eq!(batch["orderingKey"].as_string_view().value(0), "k");
    assert_eq!(
        batch["deliveryAttempt"]
            .as_primitive::<Int32Type>()
            .value(0),
        3
    );
    let headers = batch["headers"].as_list::<i32>().value(0);
    let headers = headers.as_struct();
    let keys: Vec<_> = headers
        .column(0)
        .as_string_view()
        .iter()
        .flatten()
        .collect();
    let values: Vec<_> = headers
        .column(1)
        .as_binary_view()
        .iter()
        .flatten()
        .collect();
    assert_eq!(keys, ["a", "b"]);
    assert_eq!(values, [b"1", b"2"]);
    let state = rig.fake.state();
    let name = "projects/project-1/subscriptions/orders-sub";
    assert_eq!(state.streams[0].subscription, name);
}

#[tokio::test]
async fn what_a_message_does_not_have_is_null() {
    let rig = Rig::start().await;
    let run = rig.run(&[]).await;
    rig.publish(&["a"]);
    run.payloads(1).await;
    let batches = run.batches().await;
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(batch.schema(), schema(false));
    assert!(batch["orderingKey"].is_null(0) && batch["deliveryAttempt"].is_null(0));
}

#[tokio::test]
async fn one_receiver_keeps_the_order() {
    let rig = Rig::start().await;
    let texts: Vec<String> = (0..300).map(|n| format!("{n:03}")).collect();
    rig.publish(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    let run = rig.run(&[]).await;
    run.payloads(300).await;
    let mut found = Vec::new();
    for batch in run.batches().await {
        let values = batch.column(0).as_binary_view().iter().flatten();
        found.extend(values.map(|v| String::from_utf8(v.to_vec()).unwrap()));
    }
    assert_eq!(found, texts);
}

#[tokio::test]
async fn a_restart_gets_what_came_meanwhile() {
    let rig = Rig::start().await;
    let run = rig.run(&[]).await;
    rig.publish(&["a"]);
    run.payloads(1).await;
    rig.acknowledged().await;
    drop(run);
    // The server sees that the stream is gone, so the dead stream takes nothing more.
    rig.fake.cut();
    rig.publish(&["b", "c"]);
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(3).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn a_crash_before_the_segment_loses_nothing() {
    let rig = Rig::start().await;
    // The segment is not written in this run.
    let run = rig.run(&[("inboxMaxDelay", "60000")]).await;
    rig.publish(&["a", "b"]);
    rig.fake.until("the lease", |fake| fake.leased() == 2).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(rig.fake.unacknowledged(), 2);
    drop(run);
    // The server sees that the stream is gone before the leases end. Without this the dead
    // stream could take the messages again, for a whole new lease.
    rig.fake.cut();
    rig.fake.expire();
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn a_lost_acknowledgement_gives_a_message_twice_and_loses_none() {
    let rig = Rig::start().await;
    rig.fake
        .fault(method::ACKNOWLEDGE, Fault::Code(Code::Unavailable));
    let run = rig.run(&[]).await;
    rig.publish(&["a"]);
    run.payloads(1).await;
    // The call is tried again, or the message comes again: it is acknowledged in the end.
    rig.acknowledged().await;
    assert!(rig.fake.faultless());
    let mut found = run.payloads(1).await;
    found.dedup();
    assert_eq!(found, ["a"]);
}

#[tokio::test]
async fn an_ended_stream_is_opened_again() {
    let rig = Rig::start().await;
    rig.fake
        .fault(method::STREAMING_PULL, Fault::Code(Code::Unavailable));
    let run = rig.run(&[]).await;
    rig.publish(&["a"]);
    run.payloads(1).await;
    rig.fake.cut();
    rig.publish(&["b"]);
    let mut found = run.payloads(2).await;
    found.dedup();
    assert_eq!(found, ["a", "b"]);
    rig.acknowledged().await;
    assert!(rig.fake.state().streams.len() > 1);
}

#[tokio::test]
async fn several_receivers_share_the_messages() {
    let rig = Rig::start().await;
    let run = rig.run(&[("receivers", "3")]).await;
    assert_eq!(run.lanes.len(), 3);
    let texts: Vec<String> = (0..200).map(|n| format!("{n:03}")).collect();
    rig.publish(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    assert_eq!(run.payloads(200).await, texts);
    rig.acknowledged().await;
    let state = rig.fake.state();
    let mut clients: Vec<_> = state.streams.iter().map(|s| &s.client_id).collect();
    clients.sort();
    clients.dedup();
    assert_eq!(clients.len(), 3);
}

#[tokio::test]
async fn a_refusal_ends_the_lane_and_shows_no_text_of_the_server() {
    let rig = Rig::start().await;
    rig.fake
        .fault(method::STREAMING_PULL, Fault::Code(Code::NotFound));
    let error = rig.run(&[]).await.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
    assert!(!format!("{error:?} {error}").contains(SERVER_TEXT));
}

#[tokio::test]
async fn a_service_that_is_away_is_an_error_after_the_timeout() {
    let rig = Rig::start().await;
    let run = rig.run(&[("reconnectTimeoutMs", "200")]).await;
    drop(rig);
    let error = run.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivPubsubClientError);
}
