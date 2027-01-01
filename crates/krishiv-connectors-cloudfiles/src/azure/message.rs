// SPDX-License-Identifier: Apache-2.0
//! The Event Grid events in a storage queue's message, in the Event Grid schema or as CloudEvents.

use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use krishiv_stream::sources::notifications::{NoticeBody, NotifiedFile};
use serde_json::Value;

use super::address::Container;
use crate::json;
use crate::message::{MAX_EVENTS, MAX_MESSAGE_BYTES, decoded, of, text};

const CREATED: &str = "Microsoft.Storage.BlobCreated";
const RENAMED: &str = "Microsoft.Storage.BlobRenamed";

/// What a message says about `container`. One event that cannot be read makes the whole message malformed.
///
/// A renamed directory gives nothing here: its event does not list the files, so the next listing finds them.
pub(crate) fn blob_notice(body: &str, container: &Container) -> NoticeBody {
    read(body, container).unwrap_or(NoticeBody::Malformed)
}

/// None when the message is of no known form.
fn read(body: &str, container: &Container) -> Option<NoticeBody> {
    if body.len() > MAX_MESSAGE_BYTES {
        return None;
    }
    let body = body.trim();
    // The documentation does not say whether the text is encoded; both forms can be told apart by the first character.
    let value = if body.starts_with(['{', '[']) {
        json::parse(body.as_bytes())?
    } else {
        json::parse(&BASE64_STANDARD.decode(body).ok()?)?
    };
    let events = match &value {
        Value::Array(events) => events.as_slice(),
        Value::Object(_) => std::slice::from_ref(&value),
        _ => return None,
    };
    if events.len() > MAX_EVENTS {
        return None;
    }
    let (mut found, mut others) = (Vec::new(), false);
    for event in events {
        let file = file(event, container)?;
        others |= file.is_none();
        found.extend(file);
    }
    Some(of(found, others))
}

/// The file of an event: outer None for an event that cannot be read, inner None for one without a complete file.
#[expect(
    clippy::option_option,
    reason = "unreadable and nothing to read are different answers"
)]
fn file(event: &Value, container: &Container) -> Option<Option<NotifiedFile>> {
    // `eventType` in the Event Grid schema, `type` in CloudEvents.
    let kind = text(event, "eventType").or_else(|| text(event, "type"))?;
    if kind != CREATED && kind != RENAMED {
        return Some(None);
    }
    let data = event.get("data")?;
    let url = if kind == RENAMED {
        text(data, "destinationUrl")?
    } else {
        // These two make an empty file, and another event follows when its content is there.
        if matches!(text(data, "api"), Some("CreateFile" | "SftpCreate")) {
            return Some(None);
        }
        text(data, "url")?
    };
    let (_, rest) = url.split_once("://")?;
    let (host, path) = rest.split_once('/')?;
    let (name, key) = located(path, text(event, "subject"))?;
    let bucket = if name == container.name && container.is_served_by(host) {
        container.authority.clone()
    } else {
        // Never the stream's container, so the stream refuses the file.
        format!("{name}@{host}")
    };
    Some(Some(NotifiedFile { bucket, key }))
}

/// The container and the path. The documentation does not say whether the URL is percent-encoded. The subject has the
/// same path, so where the URL is an encoding of it the subject is the plain form; otherwise the URL is taken as it is.
fn located(path: &str, subject: Option<&str>) -> Option<(String, String)> {
    let (name, key) = path.split_once('/')?;
    if name.is_empty() || key.is_empty() {
        return None;
    }
    let plain = subject
        .and_then(|s| s.strip_prefix("/blobServices/default/containers/"))
        .and_then(|s| s.split_once("/blobs/"))
        .filter(|(container, plain)| {
            *container == name && decoded(key, b'+').as_deref() == Some(*plain)
        });
    let key = plain.map_or(key, |(_, plain)| plain);
    Some((name.to_owned(), key.to_owned()))
}

#[cfg(test)]
mod tests {
    //! Formats: <https://learn.microsoft.com/en-us/azure/event-grid/event-schema-blob-storage>, read 2026-12-25.

    use serde_json::json;

    use super::*;

    const AUTHORITY: &str = "in@acct.dfs.core.windows.net";

    fn read(body: &str) -> NoticeBody {
        let path = format!("abfss://{AUTHORITY}/a");
        blob_notice(body, &Container::of(&path).unwrap())
    }

    fn created(api: &str, url: &str, subject: &str) -> Value {
        json!({
            "topic": "/subscriptions/s/resourceGroups/g/providers/Microsoft.Storage/storageAccounts/acct",
            "subject": format!("/blobServices/default/containers/in/blobs/{subject}"),
            "eventType": CREATED,
            "id": "831e1650-001e-001b-66ab-eeb76e069631",
            "data": {"api": api, "contentLength": 524_288, "blobType": "BlockBlob", "url": url},
            "dataVersion": "", "metadataVersion": "1", "eventTime": "2017-06-26T18:41:00.9584103Z",
        })
    }

    fn found(bucket: &str, key: &str) -> NoticeBody {
        NoticeBody::Files(vec![NotifiedFile {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        }])
    }

    #[test]
    fn both_schemas_and_both_encodings_name_the_file() {
        let url = "https://acct.blob.core.windows.net/in/a/1.csv";
        let grid = created("PutBlockList", url, "a/1.csv");
        let cloud = json!({
            "source": "/subscriptions/s", "type": CREATED, "specversion": "1.0",
            "subject": "/blobServices/default/containers/in/blobs/a/1.csv",
            "data": {"api": "FlushWithClose", "url": "https://acct.dfs.core.windows.net/in/a/1.csv"},
        });
        for event in [&grid, &cloud] {
            for body in [event.to_string(), json!([event]).to_string()] {
                assert_eq!(read(&body), found(AUTHORITY, "a/1.csv"));
                assert_eq!(
                    read(&BASE64_STANDARD.encode(&body)),
                    found(AUTHORITY, "a/1.csv")
                );
            }
        }
    }

    #[test]
    fn a_message_with_too_many_events_is_malformed() {
        let url = "https://acct.blob.core.windows.net/in/a";
        let event = created("PutBlob", url, "a");
        let of = |n: usize| read(&json!(vec![event.clone(); n]).to_string());
        assert!(matches!(of(MAX_EVENTS), NoticeBody::Files(f) if f.len() == MAX_EVENTS));
        assert_eq!(of(MAX_EVENTS + 1), NoticeBody::Malformed);
    }

    #[test]
    fn a_rename_names_the_new_file() {
        let event = json!({
            "eventType": RENAMED,
            "subject": "/blobServices/default/containers/in/blobs/a/new.csv",
            "data": {
                "api": "RenameFile",
                "sourceUrl": "https://acct.dfs.core.windows.net/in/tmp/old.csv",
                "destinationUrl": "https://acct.dfs.core.windows.net/in/a/new.csv",
            },
        });
        assert_eq!(read(&event.to_string()), found(AUTHORITY, "a/new.csv"));
    }

    #[test]
    fn events_without_a_complete_file_give_nothing() {
        let url = "https://acct.dfs.core.windows.net/in/a/1.csv";
        for api in ["CreateFile", "SftpCreate"] {
            assert_eq!(
                read(&created(api, url, "a/1.csv").to_string()),
                NoticeBody::Nothing
            );
        }
        for kind in [
            "Microsoft.Storage.BlobDeleted",
            "Microsoft.Storage.DirectoryRenamed",
        ] {
            assert_eq!(
                read(&json!({"eventType": kind}).to_string()),
                NoticeBody::Nothing
            );
        }
    }

    #[test]
    fn a_file_beside_another_event_is_told_apart() {
        let url = "https://acct.blob.core.windows.net/in/a/1.csv";
        let event = created("PutBlob", url, "a/1.csv");
        let deleted = json!({"eventType": "Microsoft.Storage.BlobDeleted"});
        let NoticeBody::Files(file) = found(AUTHORITY, "a/1.csv") else {
            unreachable!()
        };
        for both in [json!([event, deleted]), json!([deleted, event])] {
            assert_eq!(read(&both.to_string()), NoticeBody::Mixed(file.clone()));
        }
    }

    #[test]
    fn an_encoded_url_is_decoded_only_when_the_subject_agrees() {
        let read = |url: &str, subject: &str| {
            let url = format!("https://acct.blob.core.windows.net/in/{url}");
            read(&created("PutBlob", &url, subject).to_string())
        };
        assert_eq!(
            read("a/x%20y+z.csv", "a/x y+z.csv"),
            found(AUTHORITY, "a/x y+z.csv")
        );
        assert_eq!(
            read("a/x y.csv", "a/x y.csv"),
            found(AUTHORITY, "a/x y.csv")
        );
        assert_eq!(
            read("a/x%20y.csv", "a/x%20y.csv"),
            found(AUTHORITY, "a/x%20y.csv")
        );
        assert_eq!(read("a/1.csv", "b/2.csv"), found(AUTHORITY, "a/1.csv"));
    }

    #[test]
    fn a_file_elsewhere_never_looks_like_one_of_the_stream() {
        for url in [
            "https://other.blob.core.windows.net/in/a/1.csv",
            "https://acct.blob.core.windows.net.evil.example/in/a/1.csv",
            "https://acct.blob.core.windows.net/other/a/1.csv",
        ] {
            let NoticeBody::Files(files) = read(&created("PutBlob", url, "a/1.csv").to_string())
            else {
                panic!("{url}");
            };
            assert_ne!(files[0].bucket, AUTHORITY, "{url}");
        }
    }

    #[test]
    fn anything_else_is_malformed() {
        let good = created("PutBlob", "https://acct.blob.core.windows.net/in/a", "a");
        for body in [
            String::new(),
            "hello".to_owned(),
            "3".to_owned(),
            "{}".to_owned(),
            json!([good, {"eventType": CREATED}]).to_string(),
            json!([good, 1]).to_string(),
            created("PutBlob", "acct/in/a", "a").to_string(),
            created("PutBlob", "https://acct.blob.core.windows.net/in/", "").to_string(),
            BASE64_STANDARD.encode("not json"),
            format!("{good}{}", " ".repeat(MAX_MESSAGE_BYTES)),
        ] {
            let shown = body.get(..60).unwrap_or(&body);
            assert_eq!(read(&body), NoticeBody::Malformed, "{shown}");
        }
    }
}
