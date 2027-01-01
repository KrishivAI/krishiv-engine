// SPDX-License-Identifier: Apache-2.0
//! Read 2026-12-25: <https://docs.cloud.google.com/storage/docs/pubsub-notifications> (attributes and event types),
//! <https://docs.cloud.google.com/pubsub/docs/pubsub-basics> (resource names),
//! <https://docs.cloud.google.com/pubsub/docs/reference/rest/v1/projects.subscriptions/pull>.

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

const NAME: &str = "projects/proj-1/subscriptions/events";

/// A subscription of its own for each test, as a subscription has one reader in the process.
struct Name(String);

impl Default for Name {
    fn default() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        Self(format!("{NAME}-{n}"))
    }
}

/// Holds messages until they are acknowledged. Refuses calls while `down`.
#[derive(Default)]
struct Fake {
    name: Name,
    waiting: Mutex<Vec<PulledMessage>>,
    pulls: Mutex<Vec<usize>>,
    acknowledges: Mutex<Vec<usize>>,
    down: bool,
}

impl PubSubClient for Fake {
    fn pull<'a>(
        &'a self,
        subscription: &'a str,
        max: usize,
    ) -> BoxFuture<'a, Result<Vec<PulledMessage>, QueueError>> {
        Box::pin(async move {
            assert_eq!(subscription, self.name.0);
            self.pulls.lock().unwrap().push(max);
            if self.down {
                return Err(QueueError::Protocol("down"));
            }
            let waiting = self.waiting.lock().unwrap();
            Ok(waiting.iter().take(max).cloned().collect())
        })
    }

    fn acknowledge<'a>(
        &'a self,
        subscription: &'a str,
        ack_ids: &'a [String],
    ) -> BoxFuture<'a, Result<(), QueueError>> {
        Box::pin(async move {
            assert_eq!(subscription, self.name.0);
            self.acknowledges.lock().unwrap().push(ack_ids.len());
            if self.down {
                return Err(QueueError::Protocol("down"));
            }
            let mut waiting = self.waiting.lock().unwrap();
            waiting.retain(|m| !ack_ids.contains(&m.ack_id));
            Ok(())
        })
    }
}

fn options(subscription: &str, project: Option<&str>, parallelism: usize) -> NotificationOptions {
    NotificationOptions {
        queue: QueueAddress::PubSub {
            subscription: subscription.to_owned(),
            project: project.map(str::to_owned),
        },
        backfill_interval_ms: 1,
        fetch_parallelism: parallelism,
    }
}

fn queue(client: &Arc<Fake>, parallelism: usize) -> GcsQueue {
    let options = options(&client.name.0, None, parallelism);
    GcsQueue::new(&options, "gs://foo/data", None, Arc::<Fake>::clone(client)).unwrap()
}

/// The page's example values.
fn attributes(event: &str, key: &str) -> BTreeMap<String, String> {
    [
        (
            "notificationConfig",
            "projects/_/buckets/foo/notificationConfigs/3",
        ),
        ("eventType", event),
        ("payloadFormat", "JSON_API_V1"),
        ("bucketId", "foo"),
        ("objectId", key),
        ("objectGeneration", "123456"),
        ("eventTime", "2021-01-15T01:30:15.01Z"),
    ]
    .map(|(name, value)| (name.to_owned(), value.to_owned()))
    .into()
}

fn file(key: &str) -> NoticeBody {
    NoticeBody::Files(vec![NotifiedFile {
        bucket: "foo".to_owned(),
        key: key.to_owned(),
    }])
}

#[test]
fn only_new_content_names_a_file() {
    let created = attributes("OBJECT_FINALIZE", "data/a.json");
    assert_eq!(notice(&created), file("data/a.json"));
    let mut replaced = created;
    replaced.insert("overwroteGeneration".to_owned(), "352947".to_owned());
    assert_eq!(notice(&replaced), file("data/a.json"));
    for event in [
        "OBJECT_INITIALIZE",
        "OBJECT_METADATA_UPDATE",
        "OBJECT_DELETE",
        "OBJECT_ARCHIVE",
    ] {
        assert_eq!(notice(&attributes(event, "a")), NoticeBody::Nothing);
    }
}

#[test]
fn the_name_of_an_object_is_taken_as_it_is() {
    for key in ["a b+c%20d.json", "é/ü.json", "x/../y"] {
        assert_eq!(notice(&attributes("OBJECT_FINALIZE", key)), file(key));
    }
}

#[test]
fn a_message_without_the_attributes_is_malformed() {
    for missing in ["eventType", "bucketId", "objectId"] {
        let mut some = attributes("OBJECT_FINALIZE", "a");
        some.remove(missing);
        assert_eq!(notice(&some), NoticeBody::Malformed, "{missing}");
        some.insert(missing.to_owned(), String::new());
        assert_eq!(notice(&some), NoticeBody::Malformed, "{missing}");
    }
    let long = "a".repeat(MAX_ATTRIBUTE_BYTES + 1);
    for wrong in [
        attributes("created", "a"),
        attributes("OBJECT_FINALIZE", &long),
        BTreeMap::new(),
    ] {
        assert_eq!(notice(&wrong), NoticeBody::Malformed);
    }
}

#[test]
fn a_subscription_has_a_project_and_an_id() {
    let name = |s: &str, p, d| full_name(s, p, d).ok();
    let expected = Some(NAME.to_owned());
    assert_eq!(name(NAME, None, None), expected);
    assert_eq!(name(NAME, Some("proj-1"), Some("other")), expected);
    assert_eq!(name("events", Some("proj-1"), Some("other")), expected);
    assert_eq!(name("events", None, Some("proj-1")), expected);
    assert!(name("mi-t%C3%B3pico", Some("example.com:app"), None).is_some());
    for (subscription, project) in [
        ("events", None),
        (NAME, Some("other")),
        ("events", Some("a/b")),
        ("events", Some("")),
        ("mi-tópico", Some("proj-1")),
        ("ab", Some("proj-1")),
        ("1events", Some("proj-1")),
        ("google-events", Some("proj-1")),
        ("projects/proj-1/topics/events", None),
        ("projects/proj-1/subscriptions/events/x", None),
        ("projects//subscriptions/events", None),
        ("projects/../subscriptions/events", None),
    ] {
        assert_eq!(name(subscription, project, None), None, "{subscription}");
    }
    let long = "a".repeat(255);
    assert!(is_id(&long) && !is_id(&format!("{long}a")));
}

/// A URL or a token given by mistake must not come back in the error.
#[test]
fn a_refused_name_is_not_shown() {
    for (subscription, project) in [
        ("https://h/s?key=hidden", None),
        ("events?key=hidden", Some("proj-1")),
        ("projects/?key=hidden/subscriptions/events", None),
        ("hidden", None),
        ("events", Some("proj-1?access_token=hidden")),
        (NAME, Some("hidden")),
    ] {
        let error = full_name(subscription, project, None).unwrap_err();
        assert!(!error.to_string().contains("hidden"), "{error}");
    }
}

#[test]
fn a_subscription_has_one_reader_at_a_time() {
    let open = |subscription: &str, project: Option<&str>| {
        let options = options(subscription, project, 1);
        GcsQueue::new(&options, "gs://foo/data", None, Arc::new(Fake::default()))
    };
    let full = "projects/proj-1/subscriptions/one-reader";
    let first = open("one-reader", Some("proj-1")).unwrap();
    let error = open(full, None).unwrap_err().to_string();
    assert!(error.contains("another stream"), "{error}");
    assert!(!error.contains("one-reader"), "{error}");
    open("one-reader", Some("proj-2")).unwrap();
    drop(first);
    open(full, None).unwrap();
}

#[test]
fn the_path_and_the_queue_must_be_of_google_cloud() {
    let client = || Arc::new(Fake::default());
    let sub = options(NAME, None, 1);
    for path in [
        "s3://foo/data",
        "https://h/in?sig=hidden",
        "s3://k:hidden@b/x",
    ] {
        let e = GcsQueue::new(&sub, path, None, client()).unwrap_err();
        assert!(!e.to_string().contains("hidden"), "{e}");
    }
    let azure = NotificationOptions {
        queue: QueueAddress::Azure {
            name: "events".to_owned(),
            connection_string: None,
        },
        ..sub
    };
    assert!(GcsQueue::new(&azure, "gs://foo/data", None, client()).is_err());
}

#[tokio::test]
async fn messages_are_received_until_they_are_acknowledged() {
    let client = Arc::new(Fake::default());
    client.waiting.lock().unwrap().extend([
        PulledMessage {
            ack_id: "1".to_owned(),
            attributes: attributes("OBJECT_FINALIZE", "a"),
        },
        PulledMessage {
            ack_id: "2".to_owned(),
            attributes: BTreeMap::new(),
        },
    ]);
    let queue = queue(&client, 1);
    let first = queue.receive(10).await.unwrap();
    assert_eq!(first, queue.receive(10).await.unwrap());
    assert_eq!(first[0].body, file("a"));
    assert_eq!(first[1].body, NoticeBody::Malformed);
    let receipts: Vec<String> = first.into_iter().map(|n| n.receipt).collect();
    assert_eq!(queue.acknowledge(&receipts).await.unwrap(), 0);
    assert_eq!(queue.receive(10).await.unwrap(), []);
}

#[tokio::test]
async fn pulls_run_side_by_side_up_to_the_parallelism() {
    let client = Arc::new(Fake::default());
    queue(&client, 2).receive(5000).await.unwrap();
    queue(&client, 8).receive(2500).await.unwrap();
    assert_eq!(*client.pulls.lock().unwrap(), [1000, 1000, 1000, 1000, 500]);
}

#[tokio::test]
async fn acknowledgements_are_cut_into_requests() {
    let client = Arc::new(Fake::default());
    let queue = queue(&client, 1);
    let ids: Vec<String> = (0..2001).map(|i| i.to_string()).collect();
    assert_eq!(queue.acknowledge(&ids).await.unwrap(), 0);
    assert_eq!(queue.acknowledge(&[]).await.unwrap(), 0);
    let mut sizes = client.acknowledges.lock().unwrap().clone();
    sizes.sort_unstable();
    assert_eq!(sizes, [1, 1000, 1000]);

    let large = vec!["x".repeat(ID_BYTES_PER_REQUEST / 2 + 1); 3];
    assert_eq!(requests(&large).len(), 3);
}

#[tokio::test]
async fn a_failed_pull_is_an_error_and_a_failed_acknowledge_is_counted() {
    let client = Arc::new(Fake {
        down: true,
        ..Fake::default()
    });
    let queue = queue(&client, 1);
    assert!(queue.receive(1).await.is_err());
    let ids: Vec<String> = (0..1500).map(|i| i.to_string()).collect();
    assert_eq!(queue.acknowledge(&ids).await.unwrap(), 1500);
}

#[tokio::test]
async fn an_answer_with_an_unusable_acknowledgement_id_is_an_error() {
    let client = Arc::new(Fake::default());
    client.waiting.lock().unwrap().push(PulledMessage {
        ack_id: "a".repeat(5000),
        attributes: BTreeMap::new(),
    });
    assert!(queue(&client, 1).receive(1).await.is_err());
}
