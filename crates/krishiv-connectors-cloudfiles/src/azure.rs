// SPDX-License-Identifier: Apache-2.0
//! A queue of an Azure storage account that Event Grid sends the account's blob events to.

mod address;
mod auth;
mod client;
#[cfg(test)]
mod fake;
mod message;
mod xml;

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
use reqwest::Method;
use url::Url;

pub use address::AzureSettings;
pub use auth::AzureCredentials;

use crate::claim::Claim;
use crate::client::CredentialsProvider;
use crate::error::{QueueError, invalid};
use crate::transport::{RemovalFailures, receipt};
use address::Container;
use client::Client;

/// The most messages one request receives.
const MESSAGES_PER_REQUEST: usize = 32;

/// How long a received message is hidden from others, in seconds: the time for a batch to be written to the log. One that
/// takes longer gets the message again and drops it.
const VISIBILITY_TIMEOUT_SECONDS: &str = "300";

/// How many requests that remove a message run at the same time.
const REMOVALS_AT_ONCE: usize = 16;

/// A storage queue with Event Grid's blob events, as `cloudFiles.queueName` names it. The user made it and the events'
/// way to it; nothing is created here.
pub struct AzureQueue {
    client: Client,
    container: Container,
    messages: Url,
    parallelism: usize,
    _claim: Claim,
}

impl fmt::Debug for AzureQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureQueue")
            .field("parallelism", &self.parallelism)
            .finish_non_exhaustive()
    }
}

impl AzureQueue {
    /// The queue of `options` in the storage account of `input_path`; nothing is sent yet. The credentials of a
    /// `cloudFiles.connectionString` are used instead of `credentials`.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a path that is not in a storage account, a name that no queue can have,
    /// a connection string of another account, or a queue that another stream of this process reads; `KRISHIV_CLOUD_FILES_QUEUE_ERROR` when the HTTP client cannot be built.
    pub fn new(
        options: &NotificationOptions,
        input_path: &str,
        settings: &AzureSettings,
        connector: &PolicyConnector,
        credentials: Arc<dyn CredentialsProvider<AzureCredentials>>,
    ) -> Result<Self, KrishivError> {
        let QueueAddress::Azure {
            name,
            connection_string,
        } = &options.queue
        else {
            return Err(invalid(
                "cloudFiles.queueUrl",
                "a queue of an Azure storage account is named by 'cloudFiles.queueName'",
            ));
        };
        let container = Container::of(input_path).map_err(|reason| invalid("path", reason))?;
        address::check_queue_name(name)
            .map_err(|reason| invalid("cloudFiles.queueName", reason))?;
        let messages = address::messages_url(&container, name, settings)
            .map_err(|reason| invalid("cloudFiles.queueName", reason))?;
        let credentials: Arc<dyn CredentialsProvider<AzureCredentials>> = match connection_string {
            None => credentials,
            Some(text) => Arc::new(
                auth::from_connection_string(text.expose_secret(), &container)
                    .map_err(|reason| invalid("cloudFiles.connectionString", reason))?,
            ),
        };
        let client = Client::new(container.account.clone(), settings, connector, credentials)
            .map_err(|e| {
                tracing::warn!(target: "krishiv::cloudfiles", detail = e.log_detail().as_str(), "no Azure queue client");
                e.during("be opened")
            })?;
        // An endpoint is another way to the account's queue, and may have one queue for several accounts or clouds.
        let names = vec![
            format!("azure {} {name}", container.queue_host()),
            format!("azure at {messages}"),
        ];
        let claim = Claim::new("cloudFiles.queueName", names)?;
        Ok(Self {
            client,
            container,
            messages,
            parallelism: options.fetch_parallelism.max(1),
            _claim: claim,
        })
    }

    async fn receive_some(&self, max: usize) -> Result<Vec<Notice>, QueueError> {
        let mut url = self.messages.clone();
        url.query_pairs_mut()
            .append_pair("numofmessages", &max.to_string())
            .append_pair("visibilitytimeout", VISIBILITY_TIMEOUT_SECONDS);
        let answer = self.client.call("GetMessages", &Method::GET, &url).await?;
        let list = xml::parse(&answer.body)
            .filter(|root| root.name == "QueueMessagesList")
            .ok_or(QueueError::Protocol("it is not a list of messages"))?;
        list.children
            .iter()
            .filter(|element| element.name == "QueueMessage")
            .take(max)
            .map(|message| {
                let id = message
                    .child("MessageId")
                    .filter(|id| is_message_id(id))
                    .ok_or(QueueError::Protocol("a message has no valid id"))?;
                let receipt = receipt(message.child("PopReceipt"))?;
                Ok(Notice {
                    receipt: format!("{id} {receipt}"),
                    body: message
                        .child("MessageText")
                        .map_or(NoticeBody::Malformed, |text| {
                            message::blob_notice(text, &self.container)
                        }),
                })
            })
            .collect()
    }

    /// Whether the message of `receipt` is gone. One that stays comes back, so there is no second attempt.
    async fn remove(&self, receipt: &str, failures: &RemovalFailures) -> bool {
        if failures.give_up() {
            return false;
        }
        let Some((id, pop_receipt)) = receipt.split_once(' ').filter(|(id, _)| is_message_id(id))
        else {
            return false;
        };
        let mut url = self.messages.clone();
        match url.path_segments_mut() {
            Ok(mut segments) => segments.push(id),
            Err(()) => return false,
        };
        url.query_pairs_mut().append_pair("popreceipt", pop_receipt);
        match self
            .client
            .call_once("DeleteMessage", &Method::DELETE, &url)
            .await
        {
            Ok(_) => {
                failures.note(true);
                true
            }
            // An attempt whose answer was lost, or a message that expired.
            Err(QueueError::Service {
                status: 404, code, ..
            }) if code.as_deref() == Some("MessageNotFound") => {
                failures.note(true);
                true
            }
            Err(e) => {
                // These two are about this message alone.
                let one = matches!(
                    &e,
                    QueueError::Service {
                        status: 400 | 404,
                        ..
                    }
                );
                failures.note(one);
                tracing::warn!(target: "krishiv::cloudfiles", detail = e.log_detail().as_str(), "a message was not removed");
                false
            }
        }
    }
}

/// The longest id of a message, in bytes; the service's are GUIDs, of 36.
const MAX_MESSAGE_ID_BYTES: usize = 128;

/// An id becomes a part of a URL and is kept with the receipt.
fn is_message_id(id: &str) -> bool {
    (1..=MAX_MESSAGE_ID_BYTES).contains(&id.len())
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

impl NotificationQueue for AzureQueue {
    fn receive(&self, max: usize) -> BoxFuture<'_, Result<Vec<Notice>>> {
        Box::pin(async move {
            let requests = max.div_ceil(MESSAGES_PER_REQUEST).min(self.parallelism);
            let answers = try_join_all((0..requests).map(|i| {
                self.receive_some((max - i * MESSAGES_PER_REQUEST).min(MESSAGES_PER_REQUEST))
            }))
            .await
            .map_err(|e| {
                tracing::warn!(target: "krishiv::cloudfiles", detail = e.log_detail().as_str(), "no messages received");
                e.during("be read")
            })?;
            Ok(answers.into_iter().flatten().collect())
        })
    }

    fn acknowledge<'a>(&'a self, receipts: &'a [String]) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let failures = RemovalFailures::default();
            let requests: Vec<_> = receipts.iter().map(|r| self.remove(r, &failures)).collect();
            let left = stream::iter(requests)
                .buffer_unordered(REMOVALS_AT_ONCE)
                .fold(0, |left, gone| {
                    std::future::ready(left + usize::from(!gone))
                })
                .await;
            Ok(left)
        })
    }
}

#[cfg(test)]
mod tests {
    //! Requests and answers, read 2026-12-25:
    //! <https://learn.microsoft.com/en-us/rest/api/storageservices/get-messages>,
    //! <https://learn.microsoft.com/en-us/rest/api/storageservices/delete-message2>.

    use krishiv_common::secret::SecretString;
    use krishiv_stream::sources::notifications::{NotifiedFile, QueueUrl};
    use serde_json::json;

    use super::*;
    use crate::fake::connector;
    use fake::Fake;

    #[test]
    fn the_id_of_a_message_is_short_and_plain() {
        assert!(is_message_id("5974b586-0df3-4e2d-ad0c-18e3892bfca2"));
        assert!(is_message_id(&"a".repeat(MAX_MESSAGE_ID_BYTES)));
        assert!(!is_message_id(&"a".repeat(MAX_MESSAGE_ID_BYTES + 1)));
        for id in ["", "a b", "../a", "a?b"] {
            assert!(!is_message_id(id), "{id}");
        }
    }

    const PATH: &str = "abfss://in@acct.dfs.core.windows.net/data";

    fn options(queue: QueueAddress, fetch_parallelism: usize) -> NotificationOptions {
        NotificationOptions {
            queue,
            backfill_interval_ms: 1,
            fetch_parallelism,
        }
    }

    fn named(name: &str, connection_string: Option<&str>) -> QueueAddress {
        QueueAddress::Azure {
            name: name.to_owned(),
            connection_string: connection_string.map(SecretString::new),
        }
    }

    fn token() -> Arc<dyn CredentialsProvider<AzureCredentials>> {
        Arc::new(AzureCredentials::Bearer(SecretString::new("token-1")))
    }

    fn queue_at(fake: &Fake, address: QueueAddress, parallelism: usize) -> AzureQueue {
        let settings = AzureSettings {
            endpoint: Some(fake.endpoint()),
            allow_http: true,
            attempts: 2,
            ..AzureSettings::default()
        };
        AzureQueue::new(
            &options(address, parallelism),
            PATH,
            &settings,
            &connector(),
            token(),
        )
        .unwrap()
    }

    fn event(key: &str) -> String {
        json!({
            "eventType": "Microsoft.Storage.BlobCreated",
            "subject": format!("/blobServices/default/containers/in/blobs/{key}"),
            "data": {
                "api": "PutBlob",
                "url": format!("https://acct.blob.core.windows.net/in/{key}"),
            },
        })
        .to_string()
    }

    fn receipts(notices: &[Notice]) -> Vec<String> {
        notices.iter().map(|n| n.receipt.clone()).collect()
    }

    #[tokio::test]
    async fn messages_are_received_and_removed() {
        let fake = Fake::start().await;
        fake.send(&event("data/a&b.json"));
        fake.send("not an event");
        let queue = queue_at(&fake, named(&fake.queue(), None), 1);
        let notices = queue.receive(10).await.unwrap();
        let bodies: Vec<_> = notices.iter().map(|n| n.body.clone()).collect();
        let file = NotifiedFile {
            bucket: "in@acct.dfs.core.windows.net".to_owned(),
            key: "data/a&b.json".to_owned(),
        };
        assert_eq!(
            bodies,
            [NoticeBody::Files(vec![file]), NoticeBody::Malformed]
        );
        assert_eq!(queue.acknowledge(&receipts(&notices)).await.unwrap(), 0);
        assert_eq!(fake.left(), 0);
        assert!(queue.receive(10).await.unwrap().is_empty());

        let requests = fake.requests();
        assert!(requests[0].contains("numofmessages=10&visibilitytimeout=300"));
        for head in requests {
            let head = head.to_ascii_lowercase();
            assert!(head.contains("authorization: bearer token-1"), "{head}");
            assert!(head.contains("x-ms-version: 2020-10-02"), "{head}");
        }
    }

    #[tokio::test]
    async fn more_messages_than_one_request_gives_take_several_at_once() {
        let fake = Fake::start().await;
        for i in 0..80 {
            fake.send(&event(&format!("data/{i}.json")));
        }
        let queue = queue_at(&fake, named(&fake.queue(), None), 3);
        assert_eq!(queue.receive(70).await.unwrap().len(), 70);
        assert_eq!(fake.requests().len(), 3);
        drop(queue);
        let queue = queue_at(&fake, named(&fake.queue(), None), 1);
        assert_eq!(queue.receive(1000).await.unwrap().len(), 10);
    }

    #[tokio::test]
    async fn a_message_that_stays_is_counted_and_one_that_is_gone_is_not() {
        let fake = Fake::start().await;
        for i in 0..3 {
            fake.send(&event(&format!("data/{i}.json")));
        }
        fake.keep("id-1");
        let queue = queue_at(&fake, named(&fake.queue(), None), 1);
        let mut receipts = receipts(&queue.receive(3).await.unwrap());
        assert_eq!(queue.acknowledge(&receipts).await.unwrap(), 1);
        assert_eq!(fake.left(), 1);
        // The first is gone already; the last one is not a receipt of this queue.
        receipts.truncate(1);
        receipts.push("../other x".to_owned());
        let before = fake.requests().len();
        assert_eq!(queue.acknowledge(&receipts).await.unwrap(), 1);
        assert_eq!(fake.requests().len(), before + 1);
    }

    #[tokio::test]
    async fn a_service_that_is_down_is_not_asked_to_remove_every_message() {
        let fake = Fake::start().await;
        for i in 0..10 {
            fake.send(&event(&format!("data/{i}.json")));
        }
        let queue = queue_at(&fake, named(&fake.queue(), None), 1);
        let receipts = receipts(&queue.receive(10).await.unwrap());
        let many: Vec<String> = receipts.iter().cycle().take(200).cloned().collect();
        fake.refuse(&[(503, "ServerBusy"); 200]);
        assert_eq!(queue.acknowledge(&many).await.unwrap(), 200);
        // The receive, and then no more than were sent before the limit of failures was seen.
        let sent = fake.requests().len() - 1;
        assert!((16..=32).contains(&sent), "{sent}");
        assert_eq!(fake.left(), 10);
    }

    #[tokio::test]
    async fn a_busy_service_is_asked_again_and_an_error_shows_only_its_code() {
        let fake = Fake::start().await;
        fake.send(&event("data/a.json"));
        fake.refuse(&[(503, "ServerBusy")]);
        let queue = queue_at(&fake, named(&fake.queue(), None), 1);
        assert_eq!(queue.receive(1).await.unwrap().len(), 1);

        fake.refuse(&[(404, "QueueNotFound")]);
        let text = queue.receive(1).await.unwrap_err().to_string();
        assert!(text.contains("QueueNotFound"), "{text}");
        assert!(!text.contains("secret text"), "{text}");
        assert_eq!(fake.requests().len(), 3);
    }

    #[tokio::test]
    async fn a_connection_string_is_used_instead_of_the_other_credentials() {
        let fake = Fake::start().await;
        let text = "AccountName=acct;AccountKey=a2V5;EndpointSuffix=core.windows.net";
        let queue = queue_at(&fake, named(&fake.queue(), Some(text)), 1);
        assert!(queue.receive(1).await.unwrap().is_empty());
        let head = fake.requests().remove(0).to_ascii_lowercase();
        assert!(head.contains("authorization: sharedkey acct:"), "{head}");
    }

    /// A container's files can be read through either host of the account, and both have the same queues,
    /// as has the server's endpoint for the account.
    #[test]
    fn a_queue_has_one_reader_at_a_time() {
        let open_through = |endpoint: Option<&str>, path: &str, name: &str| {
            let settings = AzureSettings {
                endpoint: endpoint.map(str::to_owned),
                ..AzureSettings::default()
            };
            let options = options(named(name, None), 1);
            AzureQueue::new(&options, path, &settings, &connector(), token())
        };
        let open = |path: &str, name: &str| open_through(None, path, name);
        let first = open(PATH, "one-reader").unwrap();
        for (endpoint, path) in [
            (None, PATH),
            (None, "wasbs://other@ACCT.blob.core.windows.net/x"),
            (Some("https://queues.internal.example/"), PATH),
        ] {
            let error = open_through(endpoint, path, "one-reader")
                .unwrap_err()
                .to_string();
            assert!(error.contains("another stream"), "{error}");
            assert!(!error.contains("one-reader"), "{error}");
        }
        open(PATH, "one-reader-2").unwrap();
        open("abfss://in@acct2.dfs.core.windows.net/data", "one-reader").unwrap();
        drop(first);
        open(PATH, "one-reader").unwrap();

        // Through one endpoint, the other cloud and the other account have the same queue.
        for (endpoint, other) in [
            (
                "https://queues.internal.example/acct",
                "abfss://in@acct.dfs.core.usgovcloudapi.net/data",
            ),
            (
                "https://queues.internal.example/",
                "abfss://in@acct2.dfs.core.windows.net/data",
            ),
        ] {
            let _first = open_through(Some(endpoint), PATH, "one-reader").unwrap();
            let error = open_through(Some(endpoint), other, "one-reader").unwrap_err();
            assert!(error.to_string().contains("another stream"), "{error}");
            open(other, "one-reader").unwrap();
        }
    }

    #[test]
    fn what_cannot_be_a_queue_is_refused_without_a_secret() {
        let url = QueueAddress::Url(QueueUrl::new("https://q.example/q?sig=hidden".to_owned()));
        let other = named("events", Some("AccountName=other;AccountKey=hidden"));
        for (address, path, option) in [
            (url, PATH, "cloudFiles.queueUrl"),
            (other, PATH, "cloudFiles.connectionString"),
            (named("a/../b", None), PATH, "cloudFiles.queueName"),
            (
                named("https://acct.queue.core.windows.net/q?sig=hidden", None),
                PATH,
                "cloudFiles.queueName",
            ),
            (named("events", None), "s3://bucket/data", "path"),
            (named("events", None), "s3://key:hidden@bucket/data", "path"),
            (
                named("events", None),
                "https://acct.blob.core.windows.net/in?sig=hidden",
                "path",
            ),
            (
                named("events", None),
                "abfss://in:hidden@acct.dfs.core.windows.net/a",
                "path",
            ),
        ] {
            let result = AzureQueue::new(
                &options(address, 1),
                path,
                &AzureSettings::default(),
                &connector(),
                token(),
            );
            let text = result.unwrap_err().to_string();
            assert!(text.contains(option), "{option}: {text}");
            assert!(!text.contains("hidden"), "{text}");
        }
    }
}
