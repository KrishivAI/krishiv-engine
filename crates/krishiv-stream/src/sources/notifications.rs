// SPDX-License-Identifier: Apache-2.0
//! `cloudFiles.useNotifications`: a cloud queue tells which files arrived, so a cut does not list
//! the input directory every time.
//!
//! The source log stays the truth. A message only suggests a path: [`FileSource`] asks the store
//! for the file, applies the same rules as to a listed file and drops a file that is already in
//! the log. The directory is still listed when a query starts and every `backfillInterval`, so a
//! lost message delays a file and does not lose it.
//!
//! Messages are untrusted. `Scope` accepts a path only inside the input path, compared by whole
//! path segments; size and time come from the store and never from the message.
//!
//! The queue itself is the caller's [`NotificationQueue`]: this crate has no cloud client.
//!
//! [`FileSource`]: super::file::FileSource

use std::fmt;

use futures::future::BoxFuture;

use krishiv_common::secret::SecretString;
use krishiv_exec::Result;

use super::file::{invalid_for, path_parts};

/// The format whose options these are.
const FORMAT: &str = "cloudFiles";

/// One day, `cloudFiles.backfillInterval` when it is not given.
///
/// A deliberate difference: the documented default is no backfill, and then a lost message is a
/// lost file that nobody notices.
pub const DEFAULT_BACKFILL_INTERVAL_MS: i64 = 24 * 60 * 60 * 1000;

/// The highest `cloudFiles.fetchParallelism`.
pub const MAX_FETCH_PARALLELISM: usize = 64;

/// The URL of a queue. It can hold a credential (a SAS token), so `Debug` does not show it.
#[derive(Clone, PartialEq, Eq)]
pub struct QueueUrl(String);

impl QueueUrl {
    /// The URL as the user wrote it.
    #[must_use]
    pub fn new(url: String) -> Self {
        Self(url)
    }

    /// The URL itself. Never put it in a log or an error.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for QueueUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueueUrl(<redacted>)")
    }
}

/// Which queue the notifications come from. Its form says which cloud's client reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum QueueAddress {
    /// `cloudFiles.queueUrl`: a queue of Amazon SQS.
    Url(QueueUrl),
    /// `cloudFiles.queueName`: a queue in the Azure storage account of the input path.
    Azure {
        /// The queue's name.
        name: String,
        /// `cloudFiles.connectionString`: the credentials for the queue. None: those of the
        /// input path.
        connection_string: Option<SecretString>,
    },
    /// `cloudFiles.subscription`: a subscription of Google Cloud Pub/Sub.
    PubSub {
        /// The subscription's id, or its full name with the project.
        subscription: String,
        /// `cloudFiles.projectId`. None: the project of the full name or of the credentials.
        project: Option<String>,
    },
}

/// The options of `cloudFiles.useNotifications = true`.
///
/// They are not part of the source's identity: a query may change between listing and
/// notifications at any restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotificationOptions {
    /// The queue, made by the user.
    pub queue: QueueAddress,
    /// `cloudFiles.backfillInterval`: how long after a listing the directory is listed again.
    pub backfill_interval_ms: i64,
    /// `cloudFiles.fetchParallelism`: how many requests for messages run at the same time.
    pub fetch_parallelism: usize,
}

/// A file named by a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotifiedFile {
    /// The bucket or container, as it stands between `://` and the next `/` of a path.
    pub bucket: String,
    /// The object's key, decoded: the queue's client undoes the encoding of its message format.
    pub key: String,
}

/// One message of a queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// What acknowledges the message.
    pub receipt: String,
    /// What the message says.
    pub body: NoticeBody,
}

/// The content of a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoticeBody {
    /// Files that were created, and nothing else.
    Files(Vec<NotifiedFile>),
    /// Files that were created, beside another event, such as a removed file. The files are loaded;
    /// the message is not acknowledged, as the other event can be for another reader of the queue.
    Mixed(Vec<NotifiedFile>),
    /// A valid message about something else, such as a test event or a removed file. It is not
    /// acknowledged: it can belong to another reader of the queue.
    Nothing,
    /// Not a message of a known form.
    Malformed,
}

/// A queue of messages about new files.
pub trait NotificationQueue: Send + Sync + fmt::Debug {
    /// Up to `max` messages; none when the queue is empty for now. A message that is not
    /// acknowledged comes back later.
    fn receive(&self, max: usize) -> BoxFuture<'_, Result<Vec<Notice>>>;

    /// Removes messages from the queue; returns how many could not be removed.
    fn acknowledge<'a>(&'a self, receipts: &'a [String]) -> BoxFuture<'a, Result<usize>>;
}

/// What became of the messages and files of a queue since the source was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NotificationCounts {
    /// Messages received.
    pub received: u64,
    /// Messages of no known form. They are not acknowledged: they can belong to another reader of
    /// the queue. Each delivery counts again, until the queue drops them.
    pub malformed: u64,
    /// Files outside the input path, or with a key that is not plain. A message that names one is
    /// not acknowledged, for the same reason.
    pub refused: u64,
    /// Files below the input path that are no input: hidden, or not matched by the pattern. A
    /// message that names one is not acknowledged either.
    pub ignored: u64,
    /// Files that were loaded already.
    pub duplicate: u64,
    /// Files that were gone when the store was asked.
    pub missing: u64,
    /// Files older than `maxFileAge` allows.
    pub too_old: u64,
    /// Messages that were not acknowledged: the queue refused, or too many waited. They come back.
    pub unacknowledged: u64,
}

/// The schemes of an input path in a cloud bucket.
const SCHEMES: [&str; 8] = ["s3", "s3a", "s3n", "gs", "abfs", "abfss", "wasb", "wasbs"];

/// The longest key S3 and Google Cloud Storage have, in bytes.
const MAX_KEY_BYTES: usize = 1024;

/// Where a file named by a message lies.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// Below the input path: its path, written as the input path is.
    Input(String),
    /// Below the input path, but a directory marker.
    Ignored,
    /// Outside the input path, or not a plain path.
    Refused,
}

/// The input path, as messages are checked against it.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Scope {
    /// `scheme://bucket` as the user wrote it.
    prefix: String,
    bucket: String,
    /// The segments every key starts with.
    base: Vec<String>,
}

impl Scope {
    /// The scope of `input_path`; `glob_base` is the deepest directory above all matches when the
    /// path has a pattern.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a path that is not in a cloud bucket.
    pub(super) fn new(input_path: &str, glob_base: Option<&str>) -> Result<Self> {
        let parts = input_path.split_once("://").and_then(|(scheme, rest)| {
            let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
            let cloud = SCHEMES.iter().any(|s| scheme.eq_ignore_ascii_case(s));
            (cloud && !bucket.is_empty()).then_some((scheme, bucket, key))
        });
        let Some((scheme, bucket, key)) = parts else {
            let reason = "file notifications need an input path in a cloud bucket";
            return Err(invalid_for(
                FORMAT,
                "cloudFiles.useNotifications",
                "true",
                reason,
            ));
        };
        Ok(Self {
            prefix: format!("{scheme}://{bucket}"),
            bucket: bucket.to_owned(),
            base: path_parts(glob_base.unwrap_or(key)),
        })
    }

    /// Where `file` lies. Whole segments are compared, so `data` does not hold `data-private`, and
    /// a key with an empty segment, `.` or `..` is refused, whatever a store would make of it. So is
    /// one that has `.` or `..` only once its escapes are decoded, however often, or with `\` read
    /// as a separator, in case a store does that. A key that is too long or has a control character
    /// is refused too: a store answers it with an error, and the message would come back and fail
    /// every batch. The next listing finds such a file if it is real.
    pub(super) fn place(&self, file: &NotifiedFile) -> Place {
        let (key, marker) = match file.key.strip_suffix('/') {
            Some(key) => (key, true),
            None => (file.key.as_str(), false),
        };
        let segments: Vec<&str> = key.split('/').collect();
        let plain = segments.iter().all(|s| !matches!(*s, "" | "." | ".."));
        let plain =
            plain && key.len() <= MAX_KEY_BYTES && !key.bytes().any(|b| b.is_ascii_control());
        let plain = plain
            && fully_decoded(key)
                .split(|b| matches!(b, b'/' | b'\\'))
                .all(|s| !matches!(s, b"." | b".."));
        let inside = segments.len() >= self.base.len()
            && self.base.iter().zip(&segments).all(|(base, s)| base == s);
        if file.bucket != self.bucket || !plain || !inside {
            return Place::Refused;
        }
        if marker || segments.len() == self.base.len() {
            return Place::Ignored;
        }
        Place::Input(format!("{}/{key}", self.prefix))
    }
}

/// `key` with its percent escapes decoded until none is left, in one pass: a byte that completes an
/// escape is replaced at once, and what it gives can complete another.
fn fully_decoded(key: &str) -> Vec<u8> {
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let mut out: Vec<u8> = Vec::with_capacity(key.len());
    for mut byte in key.bytes() {
        while let [.., b'%', high] = out[..]
            && let (Some(high), Some(low)) = (digit(high), digit(byte))
        {
            out.truncate(out.len() - 2);
            byte = high << 4 | low;
        }
        out.push(byte);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn place(scope: &Scope, bucket: &str, key: &str) -> Place {
        scope.place(&NotifiedFile {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }

    /// Design note 0.4-cloudfiles-parity section 5 and its security review, point 2.
    #[test]
    fn only_whole_segments_below_the_input_path_are_accepted() {
        let scope = Scope::new("s3a://b/data/in/", None).unwrap();
        let input = |path: &str| Place::Input(path.to_owned());
        assert_eq!(
            place(&scope, "b", "data/in/x.json"),
            input("s3a://b/data/in/x.json")
        );
        assert_eq!(
            place(&scope, "b", "data/in/d/x"),
            input("s3a://b/data/in/d/x")
        );
        for key in [
            "data/in-private/x",
            "data/x",
            "data",
            "other/data/in/x",
            "data/in/../../secret",
            "data/in/./x",
            "data/in//x",
            "data/in/%2e%2E/secret",
            "data/in/.%2e/secret",
            "data/in/%2e/x",
            "data/in/..%2Fsecret",
            "data/in/a%2f..%2F..%2fsecret",
            "data/in/%252e%252E/secret",
            "data/in/..%25252fsecret",
            "data/in/%%32%65./secret",
            r"data/in/..\..\secret",
            "data/in/a%5C..%5csecret",
            "/data/in/x",
            "..",
            "",
            "/",
        ] {
            assert_eq!(place(&scope, "b", key), Place::Refused, "{key}");
        }
        // Spark writes a `/` in a partition value as `%2F`.
        for key in [
            "data/in/p=a%2Fb/x",
            "data/in/a%2Eb",
            "data/in/..x",
            "data/in/a%b",
            "data/in/100%",
            r"data/in/a\b",
        ] {
            let path = format!("s3a://b/{key}");
            assert_eq!(place(&scope, "b", key), Place::Input(path));
        }
        assert_eq!(place(&scope, "b2", "data/in/x"), Place::Refused);
        assert_eq!(place(&scope, "B", "data/in/x"), Place::Refused);
        assert_eq!(place(&scope, "b", "data/in"), Place::Ignored);
        assert_eq!(place(&scope, "b", "data/in/"), Place::Ignored);
        assert_eq!(place(&scope, "b", "data/in/d/"), Place::Ignored);
    }

    /// A store fails such a key instead of answering that there is no file.
    #[test]
    fn a_key_that_no_store_takes_is_refused() {
        let scope = Scope::new("s3a://b/in", None).unwrap();
        let of_length = |n: usize| format!("in/{}", "x".repeat(n - 3));
        let longest = of_length(MAX_KEY_BYTES);
        assert_eq!(
            place(&scope, "b", &longest),
            Place::Input(format!("s3a://b/{longest}"))
        );
        let wide = format!("in/{}", "é".repeat(MAX_KEY_BYTES / 2));
        for key in [&of_length(MAX_KEY_BYTES + 1), &wide] {
            assert_eq!(place(&scope, "b", key), Place::Refused);
        }
        for key in ["in/a\0b", "in/a\nb", "in/a\x7fb"] {
            assert_eq!(place(&scope, "b", key), Place::Refused, "{key:?}");
        }
    }

    #[test]
    fn a_whole_bucket_and_a_pattern_have_a_scope_and_a_local_path_has_none() {
        let bucket = Scope::new("s3://b", None).unwrap();
        assert_eq!(
            place(&bucket, "b", "x"),
            Place::Input("s3://b/x".to_owned())
        );
        assert_eq!(place(&bucket, "b", ""), Place::Refused);
        let glob = Scope::new("s3://b/in/*/x", Some("in/")).unwrap();
        assert_eq!(
            place(&glob, "b", "in/1/x"),
            Place::Input("s3://b/in/1/x".to_owned())
        );
        assert_eq!(place(&glob, "b", "out/1/x"), Place::Refused);
        for path in [
            "/data/in",
            "data",
            "file:///data",
            "file://localhost/data",
            "https://b/in",
            "://b/in",
        ] {
            let e = Scope::new(path, None).unwrap_err();
            assert!(e.to_string().contains("useNotifications"), "{e}");
        }
    }

    #[test]
    fn a_queue_url_is_not_shown() {
        let url = QueueUrl::new("https://q.example/in?sig=secret".to_owned());
        assert!(!format!("{url:?}").contains("secret"));
        assert!(url.expose().contains("secret"));
    }
}
