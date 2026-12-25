// SPDX-License-Identifier: Apache-2.0
//! The source against the in-process server of `crate::fake`, over an in-memory checkpoint.

use arrow_array::cast::AsArray as _;
use arrow_array::types::TimestampMicrosecondType;
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, SystemClock, TreePool};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::task::JoinHandle;

use super::*;
use crate::amqp::Properties;
use crate::fake::{Fake, Fault, Kind, Message, scope};
use crate::value::Value;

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

impl Rig {
    fn new(fake: Fake) -> Self {
        let root = CheckpointRoot::new(Arc::new(InMemory::new()), Path::from("ckpt/q1"));
        Self { fake, root }
    }

    async fn start() -> Self {
        let fake = Fake::start().await;
        fake.queue("work");
        Self::new(fake)
    }

    async fn open(
        &self,
        options: &[(&str, &str)],
        offsets: &Offsets,
    ) -> Result<(InboxSource, Vec<RabbitmqQueueLane>)> {
        let source = RabbitmqQueueSource {
            id: SourceId(3),
            root: self.root.clone(),
            generation: 1,
            writer: WriterId([7; 16]),
            clock: Arc::new(SystemClock::new()),
        };
        let mut all = self
            .fake
            .options(&[("queue", "work"), ("inboxMaxDelay", "20")]);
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
            self.fake.offer("work", text);
        }
    }

    async fn acknowledged(&self) {
        let done = |fake: &Fake| fake.left() == 0;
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
async fn messages_become_rows_and_are_acknowledged() {
    let rig = Rig::start().await;
    let message = Message {
        exchange: "sales".into(),
        routing_key: "eu.new".into(),
        properties: Properties {
            content_type: Some("text/plain".into()),
            message_id: Some("m-1".into()),
            timestamp: Some(1_700_000_000),
            headers: vec![
                ("kind".into(), Value::text("new")),
                ("count".into(), Value::Int(3)),
            ],
            ..Properties::default()
        },
        body: b"\xff\x00".as_slice().into(),
        redelivered: false,
    };
    rig.fake.offer_message("work", message);
    let run = rig.run(&[("includeHeaders", "true")]).await;
    rig.acknowledged().await;
    let batches = run.batches().await;
    let batch = &batches[0];
    assert_eq!(batch["value"].as_binary_view().value(0), b"\xff\x00");
    let text = |name: &str| batch[name].as_string_view().value(0).to_owned();
    assert_eq!(text("exchange"), "sales");
    assert_eq!(text("routingKey"), "eu.new");
    assert_eq!(text("messageId"), "m-1");
    assert_eq!(text("contentType"), "text/plain");
    assert!(!batch["redelivered"].as_boolean().value(0));
    let sent = batch["timestamp"].as_primitive::<TimestampMicrosecondType>();
    assert_eq!(sent.value(0), 1_700_000_000_000_000);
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
    assert_eq!(keys, ["kind", "count"]);
    assert_eq!(values, [b"new".as_slice(), b"3"]);
}

#[tokio::test]
async fn properties_that_are_not_sent_are_null() {
    let rig = Rig::start().await;
    rig.publish(&["a"]);
    let run = rig.run(&[]).await;
    rig.acknowledged().await;
    let batches = run.batches().await;
    let batch = &batches[0];
    for name in ["timestamp", "messageId", "contentType"] {
        assert!(batch[name].is_null(0), "{name}");
    }
    assert!(batch.column_by_name("headers").is_none());
}

#[tokio::test]
async fn one_receiver_keeps_the_order() {
    let rig = Rig::start().await;
    let texts: Vec<String> = (0..300).map(|n| format!("{n:03}")).collect();
    rig.publish(&texts.iter().map(String::as_str).collect::<Vec<_>>());
    let run = rig.run(&[]).await;
    rig.acknowledged().await;
    let mut found = Vec::new();
    for batch in run.batches().await {
        let values = batch["value"].as_binary_view().iter().flatten();
        found.extend(values.map(|v| String::from_utf8(v.to_vec()).unwrap()));
    }
    assert_eq!(found, texts);
}

#[tokio::test]
async fn a_restart_gets_what_came_meanwhile() {
    let rig = Rig::start().await;
    rig.publish(&["a"]);
    let run = rig.run(&[]).await;
    rig.acknowledged().await;
    drop(run);
    rig.publish(&["b"]);
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn a_crash_before_the_segment_loses_nothing() {
    let rig = Rig::start().await;
    rig.publish(&["a", "b"]);
    let run = rig.run(&[("inboxMaxDelay", "60000")]).await;
    let delivered = |fake: &Fake| fake.state().unacknowledged == 2;
    rig.fake.until("the deliveries", delivered).await;
    assert!(run.batches().await.is_empty());
    drop(run);
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(2).await, ["a", "b"]);
    rig.acknowledged().await;
    let batches = run.batches().await;
    assert!(batches[0]["redelivered"].as_boolean().value(0));
}

#[tokio::test]
async fn a_lost_acknowledgement_gives_a_message_twice_and_loses_none() {
    let rig = Rig::start().await;
    rig.fake.fault(Kind::Ack, Fault::Lost);
    rig.publish(&["a"]);
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(2).await, ["a", "a"]);
    rig.acknowledged().await;
    assert!(rig.fake.faultless());
}

#[tokio::test]
async fn an_ended_connection_is_opened_again() {
    let rig = Rig::start().await;
    rig.publish(&["a"]);
    let run = rig.run(&[]).await;
    rig.acknowledged().await;
    rig.fake.cut();
    rig.publish(&["b"]);
    assert_eq!(run.payloads(2).await, ["a", "b"]);
    assert_eq!(rig.fake.state().connections, 2);
}

#[tokio::test]
async fn several_receivers_share_the_queue() {
    let rig = Rig::start().await;
    let run = rig.run(&[("receivers", "3")]).await;
    let connected = |fake: &Fake| fake.state().connections == 3;
    rig.fake.until("three consumers", connected).await;
    rig.publish(&["a", "b", "c", "d", "e", "f"]);
    let found = run.payloads(6).await;
    assert_eq!(found, ["a", "b", "c", "d", "e", "f"]);
    rig.acknowledged().await;
}

/// The error a lane ends with.
async fn lane_error(rig: &Rig, options: &[(&str, &str)]) -> KrishivError {
    let (_source, mut lanes) = rig.open(options, &Offsets::new()).await.unwrap();
    lanes.remove(0).run(reservation()).await
}

#[tokio::test]
async fn a_refusal_ends_the_lane_without_the_servers_text() {
    let rig = Rig::start().await;
    for (kind, code) in [(Kind::Login, 403), (Kind::Consume, 404)] {
        rig.fake.fault(kind, Fault::Code(code));
        let error = lane_error(&rig, &[]).await;
        assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
        let text = format!("{error} {error:?}");
        assert!(text.contains(&code.to_string()), "{text}");
        assert!(!text.contains("server text"), "{text}");
        assert!(!text.contains("secret"), "{text}");
    }
}

#[tokio::test]
async fn a_server_that_stays_away_ends_the_lane() {
    let rig = Rig::start().await;
    let (source, mut lanes) = rig
        .open(&[("reconnectTimeoutMs", "200")], &Offsets::new())
        .await
        .unwrap();
    let Rig { fake, .. } = rig;
    drop(fake);
    let error = lanes.remove(0).run(reservation()).await;
    assert_eq!(error.error_class(), ErrorClass::KrishivRabbitmqClientError);
    drop(source);
}
