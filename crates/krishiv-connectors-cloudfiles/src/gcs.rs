// SPDX-License-Identifier: Apache-2.0
//! A Pub/Sub subscription that Google Cloud Storage sends a bucket's events to.
//!
//! The messages, names and options are handled here. The calls to the service go through [`PubSubClient`].

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use futures::future::{BoxFuture, try_join_all};
use futures::stream::{self, StreamExt};
use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_exec::Result;
use krishiv_stream::sources::notifications::{
    Notice, NoticeBody, NotificationOptions, NotificationQueue, NotifiedFile, QueueAddress,
};

use crate::error::QueueError;
use crate::transport::{RemovalFailures, receipt};

/// The most messages one request asks for. The service may answer with fewer.
const MESSAGES_PER_REQUEST: usize = 1000;

/// The most acknowledgement ids in one request, by number and by their length together.
const IDS_PER_REQUEST: usize = 1000;
const ID_BYTES_PER_REQUEST: usize = 256 * 1024;

/// How many acknowledge requests run at the same time.
const ACKNOWLEDGES_AT_ONCE: usize = 4;

/// The longest attribute value that is read. An object's name is shorter.
const MAX_ATTRIBUTE_BYTES: usize = 4096;

/// A message as a pull returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PulledMessage {
    /// What acknowledges this delivery of the message.
    pub ack_id: String,
    /// The message's attributes. Its data is not needed.
    pub attributes: BTreeMap<String, String>,
}

/// The two calls to Pub/Sub that reading a queue needs. The client has the credentials, the endpoint, the egress rules
/// and the retries of failures that pass. A subscription is given as `projects/<project>/subscriptions/<id>`.
pub trait PubSubClient: Send + Sync {
    /// Up to `max` messages, at least 1; none when none are waiting.
    fn pull<'a>(
        &'a self,
        subscription: &'a str,
        max: usize,
    ) -> BoxFuture<'a, Result<Vec<PulledMessage>, QueueError>>;

    /// Acknowledges deliveries. Returns only after the service's answer.
    fn acknowledge<'a>(
        &'a self,
        subscription: &'a str,
        ack_ids: &'a [String],
    ) -> BoxFuture<'a, Result<(), QueueError>>;
}

/// A subscription with the events of a bucket, as `cloudFiles.subscription` names it. The user made it, its topic and
/// the bucket's notification configuration; nothing is created here.
pub struct GcsQueue {
    client: Arc<dyn PubSubClient>,
    subscription: String,
    parallelism: usize,
}

impl fmt::Debug for GcsQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsQueue")
            .field("subscription", &self.subscription)
            .field("parallelism", &self.parallelism)
            .finish_non_exhaustive()
    }
}

fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: value.to_owned(),
        option: format!("\"{option}\""),
        format: "\"cloudFiles\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

impl GcsQueue {
    /// The subscription of `options`; nothing is sent yet. Its project is the one in its name, else
    /// `cloudFiles.projectId`, else `default_project`, the project of the credentials.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for an input path that is not in Google Cloud Storage, a name that no
    /// subscription or project can have, two different projects, or no project.
    pub fn new(
        options: &NotificationOptions,
        input_path: &str,
        default_project: Option<&str>,
        client: Arc<dyn PubSubClient>,
    ) -> Result<Self, KrishivError> {
        let QueueAddress::PubSub {
            subscription,
            project,
        } = &options.queue
        else {
            return Err(invalid(
                "cloudFiles.useNotifications",
                "true",
                "the events of a Google Cloud Storage bucket need 'cloudFiles.subscription'",
            ));
        };
        if !input_path.starts_with("gs://") {
            return Err(invalid(
                "path",
                "(not shown)",
                "'cloudFiles.subscription' needs a path that starts with 'gs://'",
            ));
        }
        Ok(Self {
            client,
            subscription: full_name(subscription, project.as_deref(), default_project)?,
            parallelism: options.fetch_parallelism.max(1),
        })
    }

    async fn pull_some(&self, max: usize) -> Result<Vec<Notice>, QueueError> {
        let messages = self.client.pull(&self.subscription, max).await?;
        messages
            .into_iter()
            .take(max)
            .map(|message| {
                receipt(Some(&message.ack_id))?;
                Ok(Notice {
                    body: notice(&message.attributes),
                    receipt: message.ack_id,
                })
            })
            .collect()
    }

    async fn acknowledge_some(&self, ids: &[String], failures: &RemovalFailures) -> usize {
        if failures.give_up() {
            return ids.len();
        }
        let answer = self.client.acknowledge(&self.subscription, ids).await;
        failures.note(answer.is_ok());
        match answer {
            Ok(()) => 0,
            Err(e) => {
                tracing::warn!(target: "krishiv::cloudfiles", detail = e.log_detail().as_str(), "messages were not acknowledged");
                ids.len()
            }
        }
    }
}

/// `projects/<project>/subscriptions/<id>` for a name in that form or an id alone.
fn full_name(
    subscription: &str,
    project: Option<&str>,
    default_project: Option<&str>,
) -> Result<String, KrishivError> {
    const SUBSCRIPTION: &str = "cloudFiles.subscription";
    const PROJECT: &str = "cloudFiles.projectId";
    if let Some(project) = project.filter(|p| !is_project(p)) {
        return Err(invalid(PROJECT, project, "it is not the id of a project"));
    }
    let wrong = |reason| invalid(SUBSCRIPTION, subscription, reason);
    let (own, id) = if subscription.contains('/') {
        let parts: Vec<&str> = subscription.split('/').collect();
        let ["projects", own, "subscriptions", id] = parts[..] else {
            return Err(wrong(
                "it must be an id or 'projects/<project>/subscriptions/<id>'",
            ));
        };
        if !is_project(own) {
            return Err(wrong("its project is not the id of a project"));
        }
        (Some(own), id)
    } else {
        (None, subscription)
    };
    if !is_id(id) {
        return Err(wrong(
            "an id has 3 to 255 letters, digits and '-', '_', '.', '~', '+', '%', starts with a letter and does not start with 'goog'",
        ));
    }
    if let (Some(own), Some(project)) = (own, project)
        && own != project
    {
        return Err(invalid(
            PROJECT,
            project,
            "'cloudFiles.subscription' names another project",
        ));
    }
    let project = own
        .or(project)
        .or(default_project.filter(|p| is_project(p)))
        .ok_or_else(|| wrong("its project is not known: set 'cloudFiles.projectId'"))?;
    Ok(format!("projects/{project}/subscriptions/{id}"))
}

/// The rules for the id of a Pub/Sub resource.
fn is_id(id: &str) -> bool {
    (3..=255).contains(&id.len())
        && id.starts_with(|c: char| c.is_ascii_alphabetic())
        && !id.starts_with("goog")
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.~+%".contains(&b))
}

/// Whether `project` can stand in a resource name: an id, a number, or an id with a domain (`example.com:app`). The
/// service checks the rest.
fn is_project(project: &str) -> bool {
    project.starts_with(|c: char| c.is_ascii_alphanumeric())
        && project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-.:".contains(&b))
}

/// Reads the attributes of a Cloud Storage notification. Only `OBJECT_FINALIZE` says that an object has new content.
///
/// The object's name is taken as it is: the documentation does not say that it is encoded. If it were, the name would
/// not be found in the bucket, and the next listing would deliver the file.
fn notice(attributes: &BTreeMap<String, String>) -> NoticeBody {
    let value = |name: &str| {
        attributes
            .get(name)
            .filter(|v| !v.is_empty() && v.len() <= MAX_ATTRIBUTE_BYTES)
    };
    let (Some(event), Some(bucket), Some(key)) =
        (value("eventType"), value("bucketId"), value("objectId"))
    else {
        return NoticeBody::Malformed;
    };
    match event.as_str() {
        "OBJECT_FINALIZE" => crate::message::of(vec![NotifiedFile {
            bucket: bucket.clone(),
            key: key.clone(),
        }]),
        other if other.starts_with("OBJECT_") => NoticeBody::Nothing,
        _ => NoticeBody::Malformed,
    }
}

/// Cuts ids into requests that are not too large.
fn requests(ids: &[String]) -> Vec<&[String]> {
    let mut parts = Vec::new();
    let (mut start, mut bytes) = (0, 0);
    for (i, id) in ids.iter().enumerate() {
        if i > start && (i - start == IDS_PER_REQUEST || bytes + id.len() > ID_BYTES_PER_REQUEST) {
            parts.push(&ids[start..i]);
            (start, bytes) = (i, 0);
        }
        bytes += id.len();
    }
    if start < ids.len() {
        parts.push(&ids[start..]);
    }
    parts
}

impl NotificationQueue for GcsQueue {
    fn receive(&self, max: usize) -> BoxFuture<'_, Result<Vec<Notice>>> {
        Box::pin(async move {
            let pulls = max.div_ceil(MESSAGES_PER_REQUEST).min(self.parallelism);
            let answers = try_join_all((0..pulls).map(|i| {
                let some = (max - i * MESSAGES_PER_REQUEST).min(MESSAGES_PER_REQUEST);
                self.pull_some(some)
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
            let calls: Vec<_> = requests(receipts)
                .into_iter()
                .map(|ids| self.acknowledge_some(ids, &failures))
                .collect();
            Ok(stream::iter(calls)
                .buffer_unordered(ACKNOWLEDGES_AT_ONCE)
                .fold(0, |left, some| std::future::ready(left + some))
                .await)
        })
    }
}

#[cfg(test)]
mod tests;
