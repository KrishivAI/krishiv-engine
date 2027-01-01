// SPDX-License-Identifier: Apache-2.0
//! `ManagedCommitter` against a fake Unity Catalog: what is sent, how each answer reaches the Delta connector, and the
//! table id every call is bound to.

#![expect(clippy::unwrap_used, reason = "test helpers")]

use std::sync::Arc;

use krishiv_connectors_delta::commit::{CatalogAnswer, CatalogCommitter as _, RatifiedCommit};
use serde_json::{Value, json};

use super::unity_commit::ManagedCommitter;
use super::unity_scan::ManagedRead;
use crate::http_test_server::{Reply, Seen, Server, serve};
use crate::unity::{RestCaller, UnityClient, UnityConfig};

const ID: &str = "8f4c1a52-6f0e-4d5e-9d0b-0b8f0f3f8a11";
const OTHER: &str = "11111111-6f0e-4d5e-9d0b-0b8f0f3f8a11";
const TABLE: &str = "/api/2.1/unity-catalog/delta/v1/catalogs/unity/schemas/default/tables/t";

fn committer(base: &str) -> ManagedCommitter {
    let mut config = UnityConfig::new(base, "unity").unwrap();
    config.allow_http = true;
    ManagedCommitter {
        table: ManagedRead {
            client: Arc::new(UnityClient::new("uc", config).unwrap()),
            caller: RestCaller::server(),
            catalog: "`uc`".into(),
            schema: "default".into(),
            name: "t".into(),
        },
        relation: "`uc`.`default`.`t`".into(),
        table_id: ID.into(),
    }
}

fn commit() -> RatifiedCommit {
    RatifiedCommit {
        version: 5,
        file_name: "00000000000000000005.x.json".into(),
        size: 42,
        modified_ms: 2005,
        timestamp_ms: 1005,
    }
}

fn body(seen: &Seen) -> Value {
    serde_json::from_str(&seen.body).unwrap()
}

fn refusing(status: u16, kind: &str) -> Server {
    let text = json!({"error": {"message": "m", "type": kind, "code": status}}).to_string();
    serve(move |_| Reply::Json(status, text.clone()))
}

fn table_of(id: &str, version: i64, size: i64) -> Server {
    let text = json!({
        "metadata": {"etag": "e", "table-type": "MANAGED", "table-uuid": id, "location": "s3://b/t",
            "created-time": 1, "updated-time": 2, "columns": {"type": "struct", "fields": []},
            "partition-columns": [], "properties": {}},
        "commits": [{"version": version, "timestamp": 1005, "file-name": "00000000000000000005.x.json",
            "file-size": size, "file-modification-timestamp": 2005}],
        "latest-table-version": version
    })
    .to_string();
    serve(move |_| Reply::Json(200, text.clone()))
}

#[tokio::test]
async fn an_accepted_commit_was_sent_with_its_file_and_the_table_id() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let answer = committer(&server.base).add(&commit()).await;
    assert!(matches!(answer, CatalogAnswer::Accepted), "{answer:?}");
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].target, TABLE);
    assert_eq!(
        body(&seen[0]),
        json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": ID}],
            "updates": [{"action": "add-commit", "commit": {
                "version": 5, "timestamp": 1005, "file-name": "00000000000000000005.x.json",
                "file-size": 42, "file-modification-timestamp": 2005}}]
        })
    );
}

#[tokio::test]
async fn each_answer_of_the_server_reaches_the_connector_as_its_own() {
    for (status, kind, want) in [
        (409, "CommitVersionConflictException", "VersionExists"),
        (429, "ResourceExhaustedException", "PublishFirst"),
        (429, "TooManyRequestsException", "Throttled"),
        (500, "CommitStateUnknownException", "Unknown"),
        (409, "UpdateRequirementConflictException", "Refused"),
        (403, "PermissionDeniedException", "Refused"),
    ] {
        let server = refusing(status, kind);
        let answer = committer(&server.base).add(&commit()).await;
        let got = format!("{answer:?}");
        assert!(got.starts_with(want), "{status} {kind}: {got}");
        assert_eq!(server.seen().len(), 1, "{status} {kind} is sent once");
    }
}

#[tokio::test]
async fn a_number_the_catalog_cannot_hold_is_refused_unsent() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let too_large = RatifiedCommit {
        size: u64::MAX,
        ..commit()
    };
    let answer = committer(&server.base).add(&too_large).await;
    assert!(matches!(answer, CatalogAnswer::Refused(_)), "{answer:?}");
    assert!(server.seen().is_empty());
}

#[tokio::test]
async fn the_commits_the_catalog_holds_are_listed() {
    let server = table_of(ID, 5, 42);
    let held = committer(&server.base).unpublished().await.unwrap();
    assert_eq!(held, [commit()]);
}

#[tokio::test]
async fn the_commits_of_another_table_or_with_bad_numbers_are_an_error() {
    // The client refuses a negative number while it reads the answer, before the committer sees it.
    for (id, size, want) in [
        (OTHER, 42, "dropped or replaced"),
        (ID, -1, "the call failed"),
    ] {
        let server = table_of(id, 5, size);
        let e = committer(&server.base).unpublished().await.unwrap_err();
        assert!(e.to_string().contains(want), "{e}");
    }
    let gone = refusing(404, "NoSuchTableException");
    let e = committer(&gone.base).unpublished().await.unwrap_err();
    assert!(e.to_string().contains("dropped or replaced"), "{e}");
}

#[tokio::test]
async fn a_published_version_is_reported_alone_and_a_failure_is_the_callers() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    committer(&server.base).published(5).await.unwrap();
    assert_eq!(
        body(&server.seen()[0]),
        json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": ID}],
            "updates": [{"action": "set-latest-backfilled-version", "latest-published-version": 5}]
        })
    );
    let server = refusing(503, "ServiceUnavailable");
    assert!(committer(&server.base).published(5).await.is_err());
}
