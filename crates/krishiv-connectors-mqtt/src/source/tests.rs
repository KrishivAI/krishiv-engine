// SPDX-License-Identifier: Apache-2.0
//! The source against the in-memory broker of `crate::fake`, over an in-memory checkpoint.

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Int32Type, TimestampMicrosecondType};
use krishiv_common::error::ErrorClass;
use krishiv_memory::{MemoryConfig, MemoryPool, SystemClock, TreePool};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::task::JoinHandle;

use super::*;
use crate::fake::{Fake, Fault, Kind, message, scope};
use crate::packet::Publish;
use crate::subscriber::cost;

type Offsets = BTreeMap<SplitId, SourceOffset>;

const LANE: &str = "krishiv-q_2e_1-3-0";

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
        Self::new(Fake::start().await)
    }

    async fn open(
        &self,
        options: &[(&str, &str)],
        offsets: &Offsets,
    ) -> Result<(InboxSource, Vec<MqttLane>)> {
        let source = MqttSource {
            id: SourceId(3),
            query: "q.1".to_owned(),
            root: self.root.clone(),
            generation: 1,
            writer: WriterId([7; 16]),
            clock: Arc::new(SystemClock::new()),
        };
        let mut all = self
            .fake
            .options(&[("topics", "t/+"), ("inboxMaxDelay", "20")]);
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

    /// Runs the query and waits until its lanes have subscribed.
    async fn ready(&self, options: &[(&str, &str)]) -> Run {
        let run = self.run(options).await;
        let count = run.lanes.len();
        self.fake
            .until("the subscriptions", |fake| {
                let ready = |lane| !fake.filters(&format!("krishiv-q_2e_1-3-{lane}")).is_empty();
                (0..count).all(ready)
            })
            .await;
        run
    }

    fn publish(&self, texts: &[&str], qos: Qos) {
        for text in texts {
            self.fake.publish(message("t/1", text, qos));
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
    let run = rig.ready(&[("includeHeaders", "true")]).await;
    let micros = || {
        let since = std::time::UNIX_EPOCH.elapsed().unwrap();
        i64::try_from(since.as_micros()).unwrap()
    };
    let before = micros();
    rig.fake.publish(Publish {
        retain: false,
        properties: crate::packet::Properties {
            content_type: Some("text/plain".to_owned()),
            user: vec![
                ("k".to_owned(), "1".to_owned()),
                ("k".to_owned(), "2".to_owned()),
            ],
            ..Default::default()
        },
        ..message("t/1", "a", Qos::AtLeastOnce)
    });
    assert_eq!(run.payloads(1).await, ["a"]);
    rig.acknowledged().await;

    let batches = run.batches().await;
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    assert_eq!(batch.schema(), schema(true));
    assert_eq!(batch["topic"].as_string_view().value(0), "t/1");
    assert_eq!(batch["qos"].as_primitive::<Int32Type>().value(0), 1);
    assert!(!batch["retain"].as_boolean().value(0));
    let time = batch["timestamp"].as_primitive::<TimestampMicrosecondType>();
    assert!((before..=micros()).contains(&time.value(0)));
    assert_eq!(batch["contentType"].as_string_view().value(0), "text/plain");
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
    assert_eq!(keys, ["k", "k"]);
    assert_eq!(values, [b"1", b"2"]);
}

#[tokio::test]
async fn both_qos_levels_store_every_message() {
    for (option, qos) in [("1", Qos::AtLeastOnce), ("2", Qos::ExactlyOnce)] {
        let rig = Rig::start().await;
        let run = rig.ready(&[("qos", option)]).await;
        // More than the broker sends without an acknowledgement.
        let texts: Vec<String> = (0..70).map(|n| format!("{n:02}")).collect();
        rig.publish(&texts.iter().map(String::as_str).collect::<Vec<_>>(), qos);
        assert_eq!(run.payloads(70).await, texts);
        rig.acknowledged().await;
    }
}

#[tokio::test]
async fn a_restart_gets_what_came_meanwhile() {
    for version in [Version::V5, Version::V311] {
        let rig = Rig::new(Fake::with(version).await);
        let run = rig.ready(&[]).await;
        rig.publish(&["a"], Qos::AtLeastOnce);
        run.payloads(1).await;
        rig.acknowledged().await;
        drop(run);
        rig.publish(&["b", "c"], Qos::AtLeastOnce);
        let run = rig.run(&[]).await;
        assert_eq!(run.payloads(3).await, ["a", "b", "c"]);
    }
}

#[tokio::test]
async fn a_crash_before_the_segment_loses_nothing() {
    let rig = Rig::start().await;
    // The segment is not written in this run.
    let run = rig.ready(&[("inboxMaxDelay", "60000")]).await;
    rig.publish(&["a", "b"], Qos::AtLeastOnce);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(rig.fake.unacknowledged(), 2);
    drop(run);
    let run = rig.run(&[]).await;
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn a_lost_connection_is_made_again() {
    let rig = Rig::start().await;
    let run = rig.ready(&[]).await;
    rig.publish(&["a"], Qos::AtLeastOnce);
    run.payloads(1).await;
    rig.acknowledged().await;
    rig.fake.fault(Kind::Connect, Fault::Lost);
    rig.fake.cut();
    rig.publish(&["b"], Qos::AtLeastOnce);
    assert_eq!(run.payloads(2).await, ["a", "b"]);
    assert!(rig.fake.faultless());
    // The same session, never a clean one.
    let state = rig.fake.state();
    assert!(
        state
            .connects
            .iter()
            .all(|(id, clean, ..)| id == LANE && !clean)
    );
}

#[tokio::test]
async fn qos_0_gives_a_message_to_one_of_two_overlapping_processes() {
    let rig = Rig::start().await;
    let old = rig.ready(&[("qos", "0")]).await;
    let connects = rig.fake.state().connects.len();
    let new = rig.run(&[("qos", "0")]).await;
    let more = |fake: &Fake| fake.state().connects.len() > connects;
    rig.fake.until("the second process", more).await;
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for n in 0..20 {
        rig.publish(&[&format!("{n:02}")], Qos::AtMostOnce);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    // Both write to one inbox directory, so either run reads all segments.
    let found = new.payloads(1).await;
    let mut once = found.clone();
    once.dedup();
    assert_eq!(found, once, "a message came twice");
    drop(old);
}

#[tokio::test]
async fn a_lost_session_is_an_error_until_it_is_accepted() {
    let rig = Rig::start().await;
    let run = rig.ready(&[]).await;
    rig.publish(&["a"], Qos::AtLeastOnce);
    run.payloads(1).await;
    rig.acknowledged().await;
    drop(run);
    rig.fake.restart_empty();

    // The second start must report it too, although the first one made a session.
    for _ in 0..2 {
        let error = rig.run(&[]).await.failure().await;
        assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
        assert!(error.to_string().contains(LANE), "{error}");
    }
    let run = rig.ready(&[("failOnDataLoss", "false")]).await;
    rig.publish(&["b"], Qos::AtLeastOnce);
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn a_session_lost_while_running_is_an_error() {
    let rig = Rig::start().await;
    let run = rig.ready(&[]).await;
    rig.publish(&["a"], Qos::AtLeastOnce);
    run.payloads(1).await;
    rig.acknowledged().await;
    rig.fake.restart_empty();
    let error = run.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
}

#[tokio::test]
async fn a_lost_session_is_reported_after_a_failed_cleanup() {
    let rig = Rig::start().await;
    let run = rig.ready(&[]).await;
    rig.publish(&["a"], Qos::AtLeastOnce);
    run.payloads(1).await;
    rig.acknowledged().await;
    // The reconnect finds no session, and the connection that removes the new one is lost.
    rig.fake.fault(Kind::Connect, Fault::Pass);
    rig.fake.fault(Kind::Connect, Fault::Lost);
    rig.fake.restart_empty();
    let error = run.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivStreamSourceDataLoss);
    assert!(rig.fake.faultless());
}

#[tokio::test]
async fn qos_0_has_no_session_to_lose() {
    let rig = Rig::start().await;
    let run = rig.ready(&[("qos", "0")]).await;
    assert!(run.source.may_lose() && !run.source.may_duplicate());
    rig.publish(&["a"], Qos::AtMostOnce);
    run.payloads(1).await;
    drop(run);
    rig.fake.restart_empty();
    let run = rig.ready(&[("qos", "0")]).await;
    rig.publish(&["b"], Qos::AtMostOnce);
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn several_receivers_share_the_messages() {
    let rig = Rig::start().await;
    let run = rig.ready(&[("receivers", "3")]).await;
    assert!(!run.source.may_lose() && run.source.may_duplicate());
    let texts: Vec<String> = (0..60).map(|n| format!("{n:02}")).collect();
    let all: Vec<&str> = texts.iter().map(String::as_str).collect();
    rig.publish(&all, Qos::AtLeastOnce);
    assert_eq!(run.payloads(60).await, texts);
    for lane in 0..3 {
        let filters = rig.fake.filters(&format!("krishiv-q_2e_1-3-{lane}"));
        assert_eq!(filters, ["$share/krishiv-q_2e_1-3/t/+"]);
    }
}

#[tokio::test]
async fn more_receivers_replace_the_plain_subscription() {
    let rig = Rig::start().await;
    drop(rig.ready(&[]).await);
    assert_eq!(rig.fake.filters(LANE), ["t/+"]);
    let run = rig.run(&[("receivers", "2")]).await;
    let shared = |fake: &Fake| fake.filters(LANE) == ["$share/krishiv-q_2e_1-3/t/+"];
    rig.fake.until("the shared subscription", shared).await;
    let second = |fake: &Fake| !fake.filters("krishiv-q_2e_1-3-1").is_empty();
    rig.fake.until("the second receiver", second).await;
    rig.publish(&["a", "b"], Qos::AtLeastOnce);
    assert_eq!(run.payloads(2).await, ["a", "b"]);
}

#[tokio::test]
async fn a_broker_that_keeps_refusing_to_unsubscribe_ends_the_query() {
    let rig = Rig::start().await;
    drop(rig.ready(&[]).await);
    for _ in 0..200 {
        rig.fake.fault(Kind::Unsubscribe, Fault::Code(0x80));
    }
    let run = rig
        .run(&[("receivers", "2"), ("reconnectTimeoutMs", "500")])
        .await;
    let ended = tokio::time::timeout(std::time::Duration::from_secs(30), run.failure()).await;
    let error = ended.expect("the time to reconnect is over");
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
}

#[tokio::test]
async fn fewer_receivers_leave_no_message_behind() {
    let rig = Rig::start().await;
    let run = rig.ready(&[("receivers", "2")]).await;
    rig.publish(&["a", "b"], Qos::AtLeastOnce);
    run.payloads(2).await;
    drop(run);
    rig.publish(&["c", "d"], Qos::AtLeastOnce);
    let run = rig.run(&[]).await;
    assert_eq!(run.lanes.len(), 2);
    assert_eq!(run.payloads(4).await, ["a", "b", "c", "d"]);
}

#[tokio::test]
async fn an_option_of_the_sessions_cannot_change() {
    let rig = Rig::start().await;
    drop(
        rig.open(&[("topics", "a,b")], &Offsets::new())
            .await
            .unwrap(),
    );
    // The order does not matter.
    drop(
        rig.open(&[("topics", "b,a")], &Offsets::new())
            .await
            .unwrap(),
    );
    let changes = [
        [("topics", "a"), ("qos", "1")],
        [("topics", "a,b"), ("qos", "2")],
        [("topics", "a,b"), ("protocolVersion", "3.1.1")],
    ];
    for (change, option) in changes.iter().zip(["topics", "qos", "protocolVersion"]) {
        let error = rig.open(change, &Offsets::new()).await.err().unwrap();
        let text = error.to_string();
        assert!(
            text.contains(option) && text.contains("cannot change"),
            "{text}"
        );
    }
}

#[tokio::test]
async fn a_record_that_cannot_be_read_is_refused() {
    let cases = [
        (&b"{"[..], "damaged"),
        (br#"{"version":2}"#, "version"),
        (b"{}", "version"),
    ];
    for (bytes, part) in cases {
        let rig = Rig::start().await;
        rig.root
            .create("sources/3/mqtt.json", bytes.to_vec())
            .await
            .unwrap();
        let error = rig.open(&[], &Offsets::new()).await.err().unwrap();
        assert!(error.to_string().contains(part), "{error}");
    }
}

#[tokio::test]
async fn a_broker_that_cannot_keep_the_promise_is_refused() {
    let rig = Rig::start().await;
    rig.fake.state().offered = Some(Qos::AtMostOnce);
    let error = rig.run(&[]).await.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    assert!(error.to_string().contains("QoS 0"), "{error}");

    let rig = Rig::start().await;
    rig.fake.state().server.shared_available = Some(false);
    let error = rig.run(&[("receivers", "2")]).await.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
}

#[tokio::test]
async fn a_refused_login_does_not_show_the_password() {
    let rig = Rig::start().await;
    rig.fake.fault(Kind::Connect, Fault::Code(0x86));
    let run = rig
        .run(&[("username", "me"), ("password", "hunter2")])
        .await;
    let error = run.failure().await;
    assert_eq!(error.error_class(), ErrorClass::KrishivMqttClientError);
    assert!(!format!("{error:?} {error}").contains("hunter2"));
}

#[test]
fn queries_that_differ_get_different_client_ids() {
    assert_eq!(name("q.1", SourceId(3)), "krishiv-q_2e_1-3");
    assert_eq!(name("q_1", SourceId(3)), "krishiv-q_5f_1-3");
}

#[test]
fn the_content_type_counts_against_the_receive_buffer() {
    let plain = message("t/1", "", Qos::AtMostOnce);
    let mut typed = plain.clone();
    typed.properties.content_type = Some("x".repeat(1000));
    assert_eq!(cost(&typed), cost(&plain) + 1000);
}
