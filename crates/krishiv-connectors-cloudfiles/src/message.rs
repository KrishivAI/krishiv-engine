// SPDX-License-Identifier: Apache-2.0
//! What a message from an S3 bucket says: an event sent to the queue directly, through an SNS topic, or by EventBridge.
//!
//! Anyone who may write to the queue decides what is in a message, so nothing in it is trusted. The object's size and
//! time are not read here; the source asks the store for them.

use krishiv_stream::sources::notifications::{NoticeBody, NotifiedFile};
use serde_json::Value;

use crate::json;

/// The longest message that is read. An S3 event has at most 64 KiB, and an envelope escapes it once.
pub const MAX_MESSAGE_BYTES: usize = 256 * 1024;

/// The most records or events in a message that is read. One of the service holds a single one, or as many as fit its
/// size limit with all their fields, which is fewer.
pub(crate) const MAX_EVENTS: usize = 500;

/// The files that the message `body` names.
#[must_use]
pub fn s3_notice(body: &str) -> NoticeBody {
    read(body, true).unwrap_or(NoticeBody::Malformed)
}

/// None when the message is of no known form. An envelope is only opened when `envelope`, so that one inside another is not.
fn read(body: &str, envelope: bool) -> Option<NoticeBody> {
    if body.len() > MAX_MESSAGE_BYTES {
        return None;
    }
    let message = json::parse(body.as_bytes())?;
    if let Some(records) = message.get("Records") {
        return s3_records(records.as_array()?);
    }
    if text(&message, "Event") == Some("s3:TestEvent") {
        return Some(NoticeBody::Nothing);
    }
    if message.get("detail-type").is_some() {
        return event_bridge(&message);
    }
    match text(&message, "Type") {
        Some("Notification") if envelope => read(text(&message, "Message")?, false),
        // The topic's owner confirms a subscription. Its URL is not opened: anyone can put one in a message.
        Some("SubscriptionConfirmation" | "UnsubscribeConfirmation") if envelope => {
            Some(NoticeBody::Nothing)
        }
        _ => None,
    }
}

/// The records of an S3 event. One that cannot be read makes the whole message malformed.
fn s3_records(records: &[Value]) -> Option<NoticeBody> {
    if records.len() > MAX_EVENTS {
        return None;
    }
    let (mut files, mut others) = (Vec::new(), false);
    for record in records {
        let event = text(record, "eventName")?;
        // The prefix is what stores compatible with S3 write.
        let event = event.strip_prefix("s3:").unwrap_or(event);
        if event.starts_with("ObjectCreated:") {
            let s3 = record.get("s3")?;
            files.push(NotifiedFile {
                bucket: text(s3.get("bucket")?, "name")?.to_owned(),
                key: decoded(text(s3.get("object")?, "key")?, b' ')?,
            });
        } else {
            others = true;
        }
    }
    Some(of(files, others))
}

/// An EventBridge event. The page of its format does not say that the key is encoded, as the one of S3 events does, so
/// it is taken as it is. Were that wrong, the store would not have the file, and the next listing would find it.
fn event_bridge(event: &Value) -> Option<NoticeBody> {
    if text(event, "source")? != "aws.s3" || text(event, "detail-type")? != "Object Created" {
        return Some(NoticeBody::Nothing);
    }
    let detail = event.get("detail")?;
    Some(NoticeBody::Files(vec![NotifiedFile {
        bucket: text(detail.get("bucket")?, "name")?.to_owned(),
        key: text(detail.get("object")?, "key")?.to_owned(),
    }]))
}

/// What a message says that names `files`, and with `others` has an event too that names none.
pub(crate) fn of(files: Vec<NotifiedFile>, others: bool) -> NoticeBody {
    if files.is_empty() {
        NoticeBody::Nothing
    } else if others {
        NoticeBody::Mixed(files)
    } else {
        NoticeBody::Files(files)
    }
}

pub(crate) fn text<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value.get(name)?.as_str()
}

/// A URL-encoded key, with what a `+` in it stands for. None for a broken escape and for bytes that are not UTF-8.
pub(crate) fn decoded(key: &str, plus: u8) -> Option<String> {
    let mut out = Vec::with_capacity(key.len());
    let mut bytes = key.bytes();
    while let Some(b) = bytes.next() {
        out.push(match b {
            b'+' => plus,
            b'%' => hex(bytes.next()?)? << 4 | hex(bytes.next()?)?,
            _ => b,
        });
    }
    String::from_utf8(out).ok()
}

fn hex(digit: u8) -> Option<u8> {
    u8::try_from(char::from(digit).to_digit(16)?).ok()
}

#[cfg(test)]
mod tests {
    //! Formats, read 2026-12-25:
    //! <https://docs.aws.amazon.com/AmazonS3/latest/userguide/notification-content-structure.html>,
    //! <https://docs.aws.amazon.com/AmazonS3/latest/userguide/ev-events.html>,
    //! <https://docs.aws.amazon.com/sns/latest/dg/http-notification-json.html>.

    use serde_json::json;

    use super::*;

    fn record(event: &str, key: &str) -> Value {
        json!({
            "eventVersion": "2.1", "eventSource": "aws:s3", "awsRegion": "us-west-2", "eventName": event,
            "s3": {
                "bucket": {"name": "in", "arn": "arn:aws:s3:::in"},
                "object": {"key": key, "size": 1024, "sequencer": "0055AED6DCD90281E5"},
            },
        })
    }

    fn created(keys: &[&str]) -> Value {
        let records: Vec<_> = keys
            .iter()
            .map(|k| record("ObjectCreated:Put", k))
            .collect();
        json!({ "Records": records })
    }

    fn event(kind: &str, key: &str) -> Value {
        json!({
            "version": "0", "detail-type": kind, "source": "aws.s3",
            "detail": {"bucket": {"name": "in"}, "object": {"key": key, "size": 5}, "reason": "PutObject"},
        })
    }

    fn through_sns(message: &Value) -> Value {
        json!({
            "Type": "Notification", "TopicArn": "arn:aws:sns:us-west-2:1:t", "Message": message.to_string(),
            "SigningCertURL": "https://sns.example/cert", "UnsubscribeURL": "https://sns.example/bye",
        })
    }

    fn files(keys: &[&str]) -> NoticeBody {
        NoticeBody::Files(
            keys.iter()
                .map(|key| NotifiedFile {
                    bucket: "in".to_owned(),
                    key: (*key).to_owned(),
                })
                .collect(),
        )
    }

    fn notice(message: &Value) -> NoticeBody {
        s3_notice(&message.to_string())
    }

    #[test]
    fn a_message_with_too_many_records_is_malformed() {
        let most = created(&["a"; MAX_EVENTS]);
        assert!(
            most.to_string().len() > 64 * 1024,
            "a real message is smaller"
        );
        assert_eq!(notice(&most), files(&["a"; MAX_EVENTS]));
        let more = created(&["a"; MAX_EVENTS + 1]);
        assert!(more.to_string().len() < MAX_MESSAGE_BYTES);
        assert_eq!(notice(&more), NoticeBody::Malformed);
    }

    #[test]
    fn a_created_object_is_read_in_all_three_forms() {
        assert_eq!(notice(&created(&["a/1", "a/2"])), files(&["a/1", "a/2"]));
        assert_eq!(notice(&through_sns(&created(&["a/1"]))), files(&["a/1"]));
        assert_eq!(notice(&event("Object Created", "a/1")), files(&["a/1"]));
        assert_eq!(
            notice(&through_sns(&event("Object Created", "a/1"))),
            files(&["a/1"])
        );
    }

    #[test]
    fn every_way_to_create_an_object_counts_and_no_other_event() {
        for how in ["Put", "Post", "Copy", "CompleteMultipartUpload"] {
            for prefix in ["", "s3:"] {
                let name = format!("{prefix}ObjectCreated:{how}");
                let message = json!({ "Records": [record(&name, "k")] });
                assert_eq!(notice(&message), files(&["k"]), "{name}");
                let NoticeBody::Files(k) = files(&["k"]) else {
                    unreachable!()
                };
                let message = json!({ "Records": [record(&name, "k"), record("ObjectRemoved:Delete", "gone")] });
                assert_eq!(notice(&message), NoticeBody::Mixed(k), "{name}");
            }
        }
        assert_eq!(notice(&event("Object Deleted", "k")), NoticeBody::Nothing);
    }

    /// "The object key name value is URL encoded. For example, "red flower.jpg" becomes "red+flower.jpg"."
    #[test]
    fn the_key_of_an_s3_event_is_decoded_once() {
        for (encoded, key) in [
            ("red+flower.jpg", "red flower.jpg"),
            ("a%2Bb%2fc", "a+b/c"),
            ("caf%C3%A9", "café"),
            ("100%2525", "100%25"),
            ("%2E%2E/x", "../x"),
        ] {
            assert_eq!(notice(&created(&[encoded])), files(&[key]), "{encoded}");
        }
        for broken in ["a%", "a%2", "a%zz", "a%+1", "%FF"] {
            assert_eq!(
                notice(&created(&[broken])),
                NoticeBody::Malformed,
                "{broken}"
            );
        }
    }

    #[test]
    fn the_key_of_an_eventbridge_event_is_taken_as_it_is() {
        assert_eq!(
            notice(&event("Object Created", "a+b%20c")),
            files(&["a+b%20c"])
        );
    }

    #[test]
    fn messages_about_the_setup_name_no_file() {
        let test = json!({"Service": "Amazon S3", "Event": "s3:TestEvent", "Bucket": "in"});
        assert_eq!(notice(&test), NoticeBody::Nothing);
        assert_eq!(notice(&through_sns(&test)), NoticeBody::Nothing);
        let confirm =
            json!({"Type": "SubscriptionConfirmation", "SubscribeURL": "http://169.254.169.254/"});
        assert_eq!(notice(&confirm), NoticeBody::Nothing);
    }

    #[test]
    fn anything_else_is_malformed() {
        for body in [
            "",
            "hello",
            "[]",
            "null",
            "{}",
            r#"{"Records": {}}"#,
            r#"{"Records": [{}]}"#,
            r#"{"Records": [{"eventName": "ObjectCreated:Put", "s3": {"bucket": {"name": 1}}}]}"#,
            r#"{"Type": "Notification", "Message": {"Records": []}}"#,
            r#"{"detail-type": "Object Created", "source": "aws.s3"}"#,
        ] {
            assert_eq!(s3_notice(body), NoticeBody::Malformed, "{body}");
        }
        let nested = through_sns(&through_sns(&created(&["a"])));
        assert_eq!(notice(&nested), NoticeBody::Malformed);
    }

    #[test]
    fn a_message_that_is_too_long_is_not_read() {
        let body = created(&["a"]).to_string();
        let padded = |len: usize| format!("{body}{}", " ".repeat(len - body.len()));
        assert_eq!(s3_notice(&padded(MAX_MESSAGE_BYTES)), files(&["a"]));
        assert_eq!(
            s3_notice(&padded(MAX_MESSAGE_BYTES + 1)),
            NoticeBody::Malformed
        );
    }
}
