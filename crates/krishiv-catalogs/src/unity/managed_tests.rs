// SPDX-License-Identifier: Apache-2.0
//! The managed-table calls of `UnityClient` against a fake server: wire forms, what is refused in an answer, and which
//! commit answers are unknown rather than refused.

use std::collections::BTreeMap;

use krishiv_common::secret::SecretString;
use serde_json::{Value, json};

use super::{
    RestAuth, RestCaller, UcCommit, UcCommitAnswer, UcNewManagedTable, UcProtocol, UcWriteError,
    UnityClient, UnityConfig,
};
use crate::http_test_server::{Reply, Seen, Server, serve};

const ID: &str = "8f4c1a52-6f0e-4d5e-9d0b-0b8f0f3f8a11";
const TABLES: &str = "/api/2.1/unity-catalog/delta/v1/catalogs/unity/schemas/default/tables";

fn client_of(server: &Server) -> UnityClient {
    let mut c = UnityConfig::new(&server.base, "unity").unwrap();
    c.allow_http = true;
    c.auth = RestAuth::Token(SecretString::new("tok-w"));
    UnityClient::new("uc", c).unwrap()
}

fn body(seen: &Seen) -> Value {
    serde_json::from_str(&seen.body).unwrap()
}

fn commit_json(version: i64, file: &str) -> Value {
    json!({"version": version, "timestamp": 1000 + version, "file-name": file, "file-size": 10,
        "file-modification-timestamp": 2000 + version})
}

fn table_json() -> Value {
    json!({
        "metadata": {
            "etag": "e", "table-type": "MANAGED", "table-uuid": ID, "location": "s3://b/t",
            "created-time": 1, "updated-time": 2,
            "columns": {"type": "struct", "fields": [
                {"name": "id", "type": "long", "nullable": true, "metadata": {}}]},
            "partition-columns": ["id"],
            "properties": {"delta.enableInCommitTimestamps": "true"}
        },
        "commits": [commit_json(4, "4.b.json"), commit_json(3, "3.a.json")],
        "latest-table-version": 4
    })
}

fn staging_json() -> Value {
    json!({
        "table-id": ID, "table-type": "MANAGED", "location": "s3://b/staging",
        "storage-credentials": [{"prefix": "s3://b/staging", "operation": "READ_WRITE",
            "config": {"s3.access-key-id": "AK", "s3.secret-access-key": "hidden-sk",
                "s3.session-token": "hidden-st"},
            "expiration-time-ms": 4_102_444_800_000_i64}],
        "required-protocol": {"min-reader-version": 3, "min-writer-version": 7,
            "reader-features": ["catalogManaged"],
            "writer-features": ["catalogManaged", "inCommitTimestamp"]},
        "suggested-protocol": {"writer-features": ["rowTracking"]},
        "required-properties": {"delta.checkpointPolicy": "v2", "io.unitycatalog.tableId": ID},
        "suggested-properties": {"delta.rowTracking.materializedRowIdColumnName": null}
    })
}

fn commit() -> UcCommit {
    UcCommit {
        version: 5,
        timestamp_ms: 1005,
        file_name: "00000000000000000005.x.json".into(),
        file_size: 42,
        file_modified_ms: 2005,
    }
}

fn answer(status: u16, error: &str) -> UcCommitAnswer {
    let text = json!({"error": {"message": "m", "type": error, "code": status}}).to_string();
    let server = serve(move |_| Reply::Json(status, text.clone()));
    let got = client_of(&server).add_commit_as(
        &RestCaller::server(),
        "default",
        "t",
        ID,
        &commit(),
        None,
    );
    assert_eq!(server.seen().len(), 1, "{status} is sent once");
    got
}

#[test]
fn a_loaded_table_has_its_commits_oldest_first() {
    let server = serve(|_| Reply::Json(200, table_json().to_string()));
    let table = client_of(&server)
        .load_managed_table_as(&RestCaller::server(), "default", "t")
        .unwrap()
        .unwrap();
    assert_eq!(server.seen()[0].target, format!("{TABLES}/t"));
    assert_eq!(table.table_id, ID);
    assert_eq!(table.location, "s3://b/t");
    assert_eq!(table.latest_version, Some(4));
    assert_eq!(table.partition_columns, ["id"]);
    let commits: Vec<_> = table
        .commits
        .iter()
        .map(|c| (c.version, c.file_name.as_str()))
        .collect();
    assert_eq!(commits, [(3, "3.a.json"), (4, "4.b.json")]);
}

#[test]
fn only_the_delta_codes_make_a_table_absent() {
    for (code, absent) in [
        ("NoSuchTableException", true),
        ("NoSuchSchemaException", true),
        ("NoSuchCatalogException", false),
    ] {
        let text = json!({"error": {"message": "m", "type": code, "code": 404}}).to_string();
        let server = serve(move |_| Reply::Json(404, text.clone()));
        let got = client_of(&server).load_managed_table_as(&RestCaller::server(), "default", "t");
        assert_eq!(matches!(got, Ok(None)), absent, "{code}");
        assert_eq!(got.is_err(), !absent, "{code}");
    }
}

#[test]
fn an_unusable_table_answer_is_refused() {
    let mut bad = Vec::new();
    for file in ["../_delta_log/1.json", "a/b.json", "a\\b", "..", ""] {
        let mut t = table_json();
        t["commits"] = json!([commit_json(4, file)]);
        bad.push(t);
    }
    let mut twice = table_json();
    twice["commits"] = json!([commit_json(4, "a.json"), commit_json(4, "b.json")]);
    bad.push(twice);
    for (path, value) in [
        ("/metadata/table-uuid", json!("../x")),
        ("/metadata/columns", json!([])),
        ("/metadata/location", json!("")),
        ("/metadata/properties", json!({"a": 1})),
        ("/metadata/partition-columns", json!([1])),
        ("/latest-table-version", json!(-1)),
        ("/commits", json!({})),
        ("/metadata", Value::Null),
    ] {
        let mut t = table_json();
        *t.pointer_mut(path).unwrap() = value;
        bad.push(t);
    }
    for t in bad {
        let text = t.to_string();
        let server = serve(move |_| Reply::Json(200, text.clone()));
        let got = client_of(&server).load_managed_table_as(&RestCaller::server(), "default", "t");
        assert!(got.is_err(), "{t}");
    }
}

#[test]
fn a_staging_table_keeps_its_secrets_out_of_debug() {
    let server = serve(|_| Reply::Json(200, staging_json().to_string()));
    let staging = client_of(&server)
        .create_staging_table_as(&RestCaller::server(), "default", "t")
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen[0].method, "POST");
    assert_eq!(
        seen[0].target,
        "/api/2.1/unity-catalog/delta/v1/catalogs/unity/schemas/default/staging-tables"
    );
    assert_eq!(body(&seen[0]), json!({"name": "t"}));
    assert_eq!(staging.table_id, ID);
    assert_eq!(staging.required_protocol.min_writer_version, 7);
    assert_eq!(
        staging.required_protocol.reader_features,
        ["catalogManaged"]
    );
    assert_eq!(staging.suggested_writer_features, ["rowTracking"]);
    assert!(staging.suggested_reader_features.is_empty());
    assert_eq!(
        staging.required_properties["delta.checkpointPolicy"].as_deref(),
        Some("v2")
    );
    assert_eq!(
        staging.suggested_properties["delta.rowTracking.materializedRowIdColumnName"],
        None
    );
    assert!(!format!("{staging:?}").contains("hidden-"));
}

#[test]
fn an_unusable_staging_answer_is_unclear() {
    for path in [
        "/table-id",
        "/table-type",
        "/location",
        "/required-protocol",
        "/required-properties",
        "/storage-credentials",
    ] {
        let mut t = staging_json();
        *t.pointer_mut(path).unwrap() = Value::Null;
        let server = serve(move |_| Reply::Json(200, t.to_string()));
        let got = client_of(&server).create_staging_table_as(&RestCaller::server(), "default", "t");
        let Err(UcWriteError::Unclear(e)) = got else {
            panic!("{path} was accepted or refused otherwise");
        };
        assert!(!e.to_string().contains("hidden-"), "{path}");
    }
}

#[test]
fn staging_credentials_are_asked_by_id() {
    let text = json!({"storage-credentials": staging_json()["storage-credentials"]}).to_string();
    let server = serve(move |_| Reply::Json(200, text.clone()));
    let client = client_of(&server);
    let caller = RestCaller::server();
    client
        .staging_table_credentials_as(&caller, ID, "r")
        .unwrap();
    assert_eq!(
        server.seen()[0].target,
        format!("/api/2.1/unity-catalog/delta/v1/staging-tables/{ID}/credentials")
    );
    assert!(
        client
            .staging_table_credentials_as(&caller, "../x", "r")
            .is_err()
    );
    assert_eq!(server.seen().len(), 1);
}

#[test]
fn a_managed_table_is_registered_with_its_first_commit() {
    let server = serve(|_| Reply::Json(200, table_json().to_string()));
    let table = UcNewManagedTable {
        schema: "default".into(),
        name: "t".into(),
        location: "s3://b/staging".into(),
        comment: Some("c".into()),
        columns: json!({"type": "struct", "fields": []}),
        partition_columns: vec!["id".into()],
        protocol: UcProtocol {
            min_reader_version: 3,
            min_writer_version: 7,
            reader_features: vec!["catalogManaged".into()],
            writer_features: vec!["catalogManaged".into()],
        },
        properties: BTreeMap::from([("delta.checkpointPolicy".into(), "v2".into())]),
        timestamp_ms: 77,
    };
    client_of(&server)
        .create_managed_table_as(&RestCaller::server(), &table)
        .unwrap();
    let seen = server.seen();
    assert_eq!(
        (seen[0].method.as_str(), seen[0].target.as_str()),
        ("POST", TABLES)
    );
    assert_eq!(
        body(&seen[0]),
        json!({
            "name": "t", "location": "s3://b/staging", "table-type": "MANAGED", "comment": "c",
            "columns": {"type": "struct", "fields": []}, "partition-columns": ["id"],
            "protocol": {"min-reader-version": 3, "min-writer-version": 7,
                "reader-features": ["catalogManaged"], "writer-features": ["catalogManaged"]},
            "properties": {"delta.checkpointPolicy": "v2"}, "last-commit-timestamp-ms": 77
        })
    );
}

#[test]
fn a_commit_asserts_the_table_and_reports_the_backfill() {
    let server = serve(|_| Reply::Json(200, table_json().to_string()));
    let client = client_of(&server);
    let caller = RestCaller::server();
    let got = client.add_commit_as(&caller, "default", "t", ID, &commit(), Some(3));
    assert!(matches!(got, UcCommitAnswer::Accepted), "{got:?}");
    client
        .set_backfilled_version_as(&caller, "default", "t", ID, 5)
        .unwrap();
    let seen = server.seen();
    assert_eq!(seen[0].target, format!("{TABLES}/t"));
    let requirements = json!([{"type": "assert-table-uuid", "uuid": ID}]);
    assert_eq!(
        body(&seen[0]),
        json!({"requirements": requirements, "updates": [
            {"action": "add-commit", "commit": {"version": 5, "timestamp": 1005,
                "file-name": "00000000000000000005.x.json", "file-size": 42,
                "file-modification-timestamp": 2005}},
            {"action": "set-latest-backfilled-version", "latest-published-version": 3}]})
    );
    assert_eq!(
        body(&seen[1]),
        json!({"requirements": requirements, "updates": [
            {"action": "set-latest-backfilled-version", "latest-published-version": 5}]})
    );
}

#[test]
fn each_commit_answer_has_its_own_outcome() {
    assert!(matches!(
        answer(409, "CommitVersionConflictException"),
        UcCommitAnswer::VersionExists
    ));
    assert!(matches!(
        answer(429, "ResourceExhaustedException"),
        UcCommitAnswer::BackfillFirst(_)
    ));
    assert!(matches!(
        answer(429, "TooManyRequestsException"),
        UcCommitAnswer::Throttled(_)
    ));
    for (status, code) in [
        (408, "RequestTimeout"),
        (500, "CommitStateUnknownException"),
        (503, "ServiceUnavailable"),
    ] {
        let got = answer(status, code);
        assert!(
            matches!(got, UcCommitAnswer::Unknown(_)),
            "{status} {got:?}"
        );
    }
    for (status, code) in [
        (400, "InvalidParameterValueException"),
        (403, "PermissionDeniedException"),
        (404, "NoSuchTableException"),
        (409, "UpdateRequirementConflictException"),
        (501, "NotImplementedException"),
    ] {
        let got = answer(status, code);
        assert!(
            matches!(got, UcCommitAnswer::Refused(_)),
            "{status} {got:?}"
        );
    }
}

#[test]
fn an_unreadable_success_of_a_commit_is_unknown() {
    let server = serve(|_| Reply::Json(200, "{not json".into()));
    let got = client_of(&server).add_commit_as(
        &RestCaller::server(),
        "default",
        "t",
        ID,
        &commit(),
        None,
    );
    assert!(matches!(got, UcCommitAnswer::Unknown(_)), "{got:?}");
}

#[test]
fn a_name_or_id_that_cannot_be_sent_is_refused_before_a_request() {
    let server = serve(|_| Reply::Json(200, "{}".into()));
    let client = client_of(&server);
    let caller = RestCaller::server();
    let outside = UcCommit {
        file_name: "../x.json".into(),
        ..commit()
    };
    for got in [
        client.add_commit_as(&caller, "default", "t", ID, &outside, None),
        client.add_commit_as(&caller, "default", "t", "a/b", &commit(), None),
        client.add_commit_as(&caller, "default", "a/b", ID, &commit(), None),
    ] {
        assert!(matches!(got, UcCommitAnswer::Refused(_)), "{got:?}");
    }
    assert!(client.load_managed_table_as(&caller, "..", "t").is_err());
    assert!(
        client
            .create_staging_table_as(&caller, "default", "")
            .is_err()
    );
    assert!(server.seen().is_empty());
}
