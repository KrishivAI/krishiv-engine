// SPDX-License-Identifier: Apache-2.0
//! A queue on Amazon SQS that an S3 bucket sends its events to.

use std::fmt;
use std::sync::Arc;

use futures::future::{BoxFuture, try_join_all};
use futures::stream::{self, StreamExt};
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_store::PolicyConnector;
use krishiv_stream::sources::notifications::{
    Notice, NoticeBody, NotificationOptions, NotificationQueue, QueueAddress,
};
use serde_json::{Value, json};

use crate::address::{Address, SqsSettings};
use crate::claim::Claim;
use crate::client::{Client, CredentialsProvider};
use crate::error::{QueueError, invalid};
use crate::message::s3_notice;
use crate::transport::{RemovalFailures, receipt};

/// The most messages one request receives or removes.
const MESSAGES_PER_REQUEST: usize = 10;

/// How long a request waits for a first message, in seconds. With 0 the service asks only some of its servers and can
/// answer that there is nothing when there is.
const WAIT_SECONDS: u32 = 1;

/// How long a received message is hidden from others, in seconds: the time for a batch to be written to the log. One that
/// takes longer gets the message again and drops it.
const VISIBILITY_TIMEOUT_SECONDS: u32 = 300;

/// How many requests that remove messages run at the same time.
const REMOVALS_AT_ONCE: usize = 16;

/// An SQS queue with the events of S3 buckets, as `cloudFiles.queueUrl` names it. The user made it and the events' way
/// to it; nothing is created here.
pub struct SqsQueue {
    client: Client,
    url: String,
    parallelism: usize,
    _claim: Claim,
}

impl fmt::Debug for SqsQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqsQueue")
            .field("parallelism", &self.parallelism)
            .finish_non_exhaustive()
    }
}

impl SqsQueue {
    /// The queue of `options`; nothing is sent yet.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a URL that is not one of an SQS queue or of the endpoint in `settings`, or
    /// for a queue that another stream of this process reads;
    /// `KRISHIV_CLOUD_FILES_QUEUE_ERROR` when the HTTP client cannot be built.
    pub fn new(
        options: &NotificationOptions,
        settings: &SqsSettings,
        connector: &PolicyConnector,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> Result<Self, KrishivError> {
        let QueueAddress::Url(url) = &options.queue else {
            return Err(invalid(
                "cloudFiles.queueName",
                "a queue of Amazon SQS is named by 'cloudFiles.queueUrl'",
            ));
        };
        let address =
            Address::new(url, settings).map_err(|reason| invalid("cloudFiles.queueUrl", reason))?;
        let names = address.names();
        let client = Client::new(address, settings, connector, credentials).map_err(|e| {
            tracing::warn!(target: "krishiv::cloudfiles", detail = e.log_detail().as_str(), "no SQS client");
            e.during("be opened")
        })?;
        Ok(Self {
            client,
            url: url.expose().to_owned(),
            parallelism: options.fetch_parallelism.max(1),
            _claim: Claim::new("cloudFiles.queueUrl", names)?,
        })
    }

    async fn receive_some(&self, max: usize) -> Result<Vec<Notice>, QueueError> {
        let body = json!({
            "QueueUrl": self.url,
            "MaxNumberOfMessages": max,
            "WaitTimeSeconds": WAIT_SECONDS,
            "VisibilityTimeout": VISIBILITY_TIMEOUT_SECONDS,
        });
        let answer = self.client.call("ReceiveMessage", &body).await?;
        let messages = match answer.get("Messages") {
            // "the call does not return a message list" when there is none.
            None | Some(Value::Null) => return Ok(Vec::new()),
            Some(Value::Array(messages)) => messages,
            Some(_) => return Err(QueueError::Protocol("its messages are not a list")),
        };
        messages
            .iter()
            .take(max)
            .map(|message| {
                let receipt = receipt(message.get("ReceiptHandle").and_then(Value::as_str))?;
                let body = message.get("Body").and_then(Value::as_str);
                Ok(Notice {
                    receipt: receipt.to_owned(),
                    body: body.map_or(NoticeBody::Malformed, s3_notice),
                })
            })
            .collect()
    }

    /// Removes at most ten messages; returns how many are still there.
    async fn remove_some(&self, receipts: &[String], failures: &RemovalFailures) -> usize {
        if failures.give_up() {
            return receipts.len();
        }
        let entries: Vec<_> = receipts
            .iter()
            .enumerate()
            .map(|(i, receipt)| json!({"Id": i.to_string(), "ReceiptHandle": receipt}))
            .collect();
        let body = json!({"QueueUrl": self.url, "Entries": entries});
        // The client has logged the failure.
        let answer = self.client.call("DeleteMessageBatch", &body).await;
        failures.note(answer.is_ok());
        let Ok(answer) = answer else {
            return receipts.len();
        };
        // The status is 200 even when nothing was removed, so only what the answer lists counts.
        let removed = |id: &str| {
            answer
                .get("Successful")
                .and_then(Value::as_array)
                .is_some_and(|done| {
                    done.iter()
                        .any(|e| e.get("Id").and_then(Value::as_str) == Some(id))
                })
        };
        (0..receipts.len())
            .filter(|i| !removed(&i.to_string()))
            .count()
    }
}

impl NotificationQueue for SqsQueue {
    /// Sends as many requests at once as `max` needs and `cloudFiles.fetchParallelism` allows. When one of them fails, so
    /// does the call; what the others received comes back after the visibility timeout.
    fn receive(&self, max: usize) -> BoxFuture<'_, Result<Vec<Notice>>> {
        Box::pin(async move {
            let requests = max.div_ceil(MESSAGES_PER_REQUEST).min(self.parallelism);
            let received = try_join_all((0..requests).map(|i| {
                self.receive_some((max - i * MESSAGES_PER_REQUEST).min(MESSAGES_PER_REQUEST))
            }))
            .await
            .map_err(|e| e.during("be read"))?;
            Ok(received.into_iter().flatten().collect())
        })
    }

    /// Never fails: a message that could not be removed is counted, and comes back.
    fn acknowledge<'a>(&'a self, receipts: &'a [String]) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let failures = RemovalFailures::default();
            let requests: Vec<_> = receipts
                .chunks(MESSAGES_PER_REQUEST)
                .map(|some| self.remove_some(some, &failures))
                .collect();
            let left = stream::iter(requests)
                .buffer_unordered(REMOVALS_AT_ONCE)
                .fold(0, |sum, left| std::future::ready(sum + left))
                .await;
            Ok(left)
        })
    }
}

#[cfg(test)]
mod tests {
    //! Requests and answers, read 2026-12-25:
    //! <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_ReceiveMessage.html>,
    //! <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/APIReference/API_DeleteMessageBatch.html>.

    use krishiv_stream::sources::notifications::{NotifiedFile, QueueUrl};

    use super::*;
    use crate::client::Credentials;
    use crate::fake::{Fake, connector, event, keys};

    fn options(url: &str, fetch_parallelism: usize) -> NotificationOptions {
        NotificationOptions {
            queue: QueueAddress::Url(QueueUrl::new(url.to_owned())),
            backfill_interval_ms: 1,
            fetch_parallelism,
        }
    }

    fn queue_with(
        fake: &Fake,
        fetch_parallelism: usize,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> SqsQueue {
        let settings = SqsSettings {
            endpoint: Some(fake.endpoint()),
            region: Some("local".to_owned()),
            allow_http: true,
            attempts: 2,
            ..SqsSettings::default()
        };
        let options = options(&fake.queue_url(), fetch_parallelism);
        SqsQueue::new(&options, &settings, &connector(), credentials).unwrap()
    }

    fn queue(fake: &Fake, fetch_parallelism: usize) -> SqsQueue {
        queue_with(fake, fetch_parallelism, Arc::new(keys("AKID")))
    }

    fn receipts(notices: &[Notice]) -> Vec<String> {
        notices.iter().map(|n| n.receipt.clone()).collect()
    }

    #[tokio::test]
    async fn messages_are_received_and_removed() {
        let fake = Fake::start().await;
        fake.send(&event("a+b"));
        fake.send("hello");
        let queue = queue(&fake, 1);
        let notices = queue.receive(10).await.unwrap();
        let file = NotifiedFile {
            bucket: "in".to_owned(),
            key: "a b".to_owned(),
        };
        let bodies: Vec<_> = notices.iter().map(|n| n.body.clone()).collect();
        assert_eq!(
            bodies,
            [NoticeBody::Files(vec![file]), NoticeBody::Malformed]
        );
        assert_eq!(queue.acknowledge(&receipts(&notices)).await.unwrap(), 0);
        assert_eq!(fake.left(), 0);

        let (head, body) = fake.requests().remove(0);
        assert!(head.starts_with("post / http/1.1"), "{head}");
        assert!(
            head.contains("x-amz-target: amazonsqs.receivemessage"),
            "{head}"
        );
        assert!(
            head.contains("content-type: application/x-amz-json-1.0"),
            "{head}"
        );
        assert!(head.contains("/local/sqs/aws4_request"), "{head}");
        assert!(head.contains("x-amz-security-token: token-1"), "{head}");
        assert_eq!(
            body,
            json!({"QueueUrl": fake.queue_url(), "MaxNumberOfMessages": 10, "WaitTimeSeconds": 1, "VisibilityTimeout": 300})
        );
    }

    #[tokio::test]
    async fn an_empty_queue_has_no_messages() {
        let fake = Fake::start().await;
        assert_eq!(queue(&fake, 1).receive(10).await.unwrap(), []);
        assert_eq!(queue(&fake, 4).receive(0).await.unwrap(), []);
        assert_eq!(fake.requests().len(), 1);
    }

    #[tokio::test]
    async fn no_more_is_asked_for_than_wanted() {
        let fake = Fake::start().await;
        for i in 0..40 {
            fake.send(&event(&i.to_string()));
        }
        let asked = |fake: &Fake| {
            let mut asked: Vec<_> = fake
                .requests()
                .iter()
                .filter_map(|(_, body)| body["MaxNumberOfMessages"].as_u64())
                .collect();
            asked.sort_unstable();
            asked
        };
        assert_eq!(queue(&fake, 8).receive(23).await.unwrap().len(), 23);
        assert_eq!(asked(&fake), [3, 10, 10]);
        // The parallelism is a limit of its own.
        assert_eq!(queue(&fake, 1).receive(23).await.unwrap().len(), 10);
    }

    #[tokio::test]
    async fn messages_are_removed_ten_at_a_time() {
        let fake = Fake::start().await;
        for i in 0..23 {
            fake.send(&event(&i.to_string()));
        }
        let queue = queue(&fake, 3);
        let notices = queue.receive(30).await.unwrap();
        assert_eq!(queue.acknowledge(&receipts(&notices)).await.unwrap(), 0);
        assert_eq!(fake.left(), 0);
        let mut sizes: Vec<_> = fake
            .requests()
            .iter()
            .filter_map(|(_, body)| Some(body["Entries"].as_array()?.len()))
            .collect();
        sizes.sort_unstable();
        assert_eq!(sizes, [3, 10, 10]);
    }

    /// "Because the batch request can result in a combination of successful and unsuccessful actions, you should check for
    /// batch errors even when the call returns an HTTP status code of 200."
    #[tokio::test]
    async fn messages_that_could_not_be_removed_are_counted() {
        let fake = Fake::start().await;
        for i in 0..12 {
            fake.send(&event(&i.to_string()));
        }
        let queue = queue(&fake, 2);
        let receipts = receipts(&queue.receive(20).await.unwrap());
        fake.keep(&receipts[3]);
        assert_eq!(queue.acknowledge(&receipts).await.unwrap(), 1);
        assert_eq!(fake.left(), 1);
        // A request that fails altogether leaves all of its messages.
        fake.refuse(&[(403, "AccessDeniedException")]);
        assert_eq!(queue.acknowledge(&receipts[..4]).await.unwrap(), 4);
    }

    #[tokio::test]
    async fn a_failure_that_passes_is_tried_again_and_another_is_not() {
        let fake = Fake::start().await;
        fake.send(&event("a"));
        let queue = queue(&fake, 1);
        fake.refuse(&[(400, "com.amazonaws.sqs#RequestThrottled")]);
        assert_eq!(queue.receive(10).await.unwrap().len(), 1);
        assert_eq!(fake.requests().len(), 2);

        fake.refuse(&[(400, "com.amazonaws.sqs#QueueDoesNotExist")]);
        let error = queue.receive(10).await.unwrap_err().to_string();
        assert_eq!(fake.requests().len(), 3);
        assert!(error.contains("KRISHIV_CLOUD_FILES_QUEUE_ERROR"), "{error}");
        assert!(error.contains("QueueDoesNotExist"), "{error}");
        // The text of the service, and the queue.
        assert!(!error.contains("secret text"), "{error}");
        assert!(!error.contains("127.0.0.1"), "{error}");
    }

    #[derive(Debug)]
    struct Renewed;

    impl CredentialsProvider for Renewed {
        fn credentials(&self, refused: bool) -> BoxFuture<'_, Result<Credentials, String>> {
            let id = if refused { "NEW" } else { "OLD" };
            Box::pin(std::future::ready(Ok(keys(id))))
        }
    }

    #[tokio::test]
    async fn expired_credentials_are_renewed_once() {
        let fake = Fake::start().await;
        let queue = queue_with(&fake, 1, Arc::new(Renewed));
        fake.refuse(&[(400, "ExpiredTokenException")]);
        queue.receive(10).await.unwrap();
        let ids: Vec<_> = fake
            .requests()
            .iter()
            .map(|(head, _)| {
                (
                    head.contains("credential=old/"),
                    head.contains("credential=new/"),
                )
            })
            .collect();
        assert_eq!(ids, [(true, false), (false, true)]);
    }

    /// The same queue by another spelling or through another endpoint is the same queue, and a stream that ended leaves
    /// it free.
    #[test]
    fn a_queue_has_one_reader_at_a_time() {
        const VPC: &str = "https://vpce-1.sqs.us-east-2.vpce.amazonaws.com";
        let open_through = |endpoint: Option<&str>, url: &str| {
            let settings = SqsSettings {
                endpoint: endpoint.map(str::to_owned),
                region: Some("us-east-2".to_owned()),
                ..SqsSettings::default()
            };
            let credentials = Arc::new(keys("AKID"));
            SqsQueue::new(&options(url, 1), &settings, &connector(), credentials)
        };
        let open = |url: &str| open_through(None, url);
        let first = open("https://sqs.us-east-2.amazonaws.com/1/one-reader").unwrap();
        let on_vpc = format!("{VPC}/1/one-reader");
        for (endpoint, same) in [
            (None, "https://sqs.us-east-2.amazonaws.com/1/one-reader"),
            (
                None,
                "https://SQS.us-east-2.amazonaws.com:443/1/./one-reader",
            ),
            (
                Some(VPC),
                "https://sqs.us-east-2.amazonaws.com/1/one-reader",
            ),
            (Some(VPC), on_vpc.as_str()),
        ] {
            let error = open_through(endpoint, same).unwrap_err().to_string();
            assert!(error.contains("another stream"), "{error}");
            assert!(!error.contains("one-reader"), "{error}");
        }
        for other in [
            "https://sqs.us-east-2.amazonaws.com/1/one-reader-2",
            "https://sqs.us-east-2.amazonaws.com/2/one-reader",
            "https://sqs.us-east-1.amazonaws.com/1/one-reader",
        ] {
            open(other).unwrap();
        }
        drop(first);
        open("https://sqs.us-east-2.amazonaws.com/1/one-reader").unwrap();

        // One endpoint may have one queue for the URLs of two regions.
        let _first = open_through(Some(VPC), &on_vpc).unwrap();
        let other_region = "https://sqs.us-east-1.amazonaws.com/1/one-reader";
        open_through(Some(VPC), other_region).unwrap_err();
        open(other_region).unwrap();
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed() {
        let fake = Fake::start().await;
        fake.redirect();
        let error = queue(&fake, 1).receive(10).await.unwrap_err().to_string();
        assert!(
            error.contains("a redirect, which is not followed"),
            "{error}"
        );
        assert_eq!(fake.requests().len(), 1);
    }

    #[test]
    fn a_refused_url_is_not_shown() {
        let options = options("https://user:hunter2@evil.example/1/q", 1);
        let error = SqsQueue::new(
            &options,
            &SqsSettings::default(),
            &connector(),
            Arc::new(keys("AKID")),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("cloudFiles.queueUrl"), "{error}");
        assert!(
            !error.contains("hunter2") && !error.contains("evil"),
            "{error}"
        );
    }
}
