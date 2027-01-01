// SPDX-License-Identifier: Apache-2.0
//! Writes, `ALTER TABLE` and procedures on a table whose catalog signs its storage requests, end to end: the table lies
//! on the loopback S3 stand-in, and the fake catalog's signer answers every signing request with an access key id of its
//! own (`AKIASIGNED<n>`) and lets it be cached. The stand-in records the key id of each storage request, so two
//! requests with one key id are one signature used twice.

use std::collections::BTreeSet;
use std::sync::Mutex;

use krishiv_common::error::ErrorClass;
use krishiv_connectors_iceberg::testing::{WrittenTable, apply_commit};
use krishiv_session::Session;
use serde_json::{Value, json};

use super::call_tests::{call, result_row};
use super::tests::path;
use super::vended_read_tests::{WRITER, ids, s3_table};
use super::vended_write_tests::{REWRITE, run, session};
use crate::iceberg_rest::test_server::{Reply, Seen, Server, serve};
use crate::s3_test_server::{S3Seen, S3Server, serve_s3};

const TABLE: &str = "/v1/namespaces/db/tables/t";
const DEFAULT_SIGN: &str = "/v1/aws/s3/sign";
const TABLE_SIGN: &str = "/v1/namespaces/db/tables/t/sign";
const FLAG: &str = "s3.remote-signing-enabled";
const PLANTED: &str = "planted-signing-secret";

/// How the fake catalog signs.
struct Signing {
    /// The `config` of the `loadTable` answer.
    config: Value,
    /// Its `remote-signing-config`, `Null` for none.
    signing: Value,
    /// The server advertises the table's own signing endpoint.
    advertised: bool,
    /// The signing requests answered with 403, by method and URI.
    refuses: fn(&str, &str) -> bool,
}

impl Default for Signing {
    fn default() -> Self {
        Self {
            config: json!({FLAG: "true"}),
            signing: Value::Null,
            advertised: false,
            refuses: |_, _| false,
        }
    }
}

/// A catalog with `db.t` on `s3` that vends no credential and signs as `signing` says.
fn catalog(s3: &S3Server, table: &WrittenTable, signing: Signing) -> Server {
    let state = Mutex::new((
        table.metadata.clone(),
        table.metadata_location.clone(),
        100_u32,
        0_u32,
    ));
    let (s3, root) = (s3.clone(), table.location.clone());
    let dir = tempfile::tempdir().unwrap();
    let mut endpoints = vec![
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    ];
    if signing.advertised {
        endpoints.push("POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/sign");
    }
    let server_config = json!({"defaults": {}, "overrides": {}, "endpoints": endpoints});
    serve(move |r: &Seen| {
        let mut st = state.lock().unwrap();
        let body = |metadata: &Value, location: &str| {
            let mut body = json!({"metadata-location": location, "metadata": metadata, "config": signing.config});
            if !signing.signing.is_null() {
                body["remote-signing-config"] = signing.signing.clone();
            }
            Reply::Json(200, body.to_string())
        };
        match (r.method.as_str(), path(r)) {
            (_, "/v1/config") => Reply::Json(200, server_config.to_string()),
            ("GET", "/v1/namespaces/db/tables") => {
                let tables = json!({"identifiers": [{"namespace": ["db"], "name": "t"}]});
                Reply::Json(200, tables.to_string())
            }
            ("GET", TABLE) => body(&st.0, &st.1),
            ("POST", TABLE) => {
                st.2 += 1;
                let name = format!("v{}-rest.metadata.json", st.2);
                let local = format!("file://{}/{name}", dir.path().display());
                match apply_commit(&st.0, &st.1, r.body.as_bytes(), &local) {
                    Ok(m) => {
                        let next = format!("{root}/metadata/{name}");
                        let object = next.trim_start_matches("s3://");
                        s3.put(object, serde_json::to_vec(&m).unwrap());
                        st.0 = m;
                        st.1 = next;
                        body(&st.0, &st.1)
                    }
                    Err(refusal) => Reply::Json(refusal.status, refusal.body()),
                }
            }
            ("POST", to) if to.ends_with("/sign") => {
                let asked: Value = serde_json::from_str(&r.body).unwrap();
                let text = |k: &str| asked[k].as_str().unwrap().to_owned();
                if (signing.refuses)(&text("method"), &text("uri")) {
                    return Reply::Json(403, "{}".into());
                }
                st.3 += 1;
                let auth = format!(
                    "AWS4-HMAC-SHA256 Credential=AKIASIGNED{}/20130524/us-east-1/s3/aws4_request, \
                     SignedHeaders=host, Signature={:064}",
                    st.3, 0
                );
                let body =
                    json!({"uri": asked["uri"], "headers": {"Authorization": [auth]}}).to_string();
                Reply::Raw(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nCache-Control: private\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .into_bytes(),
                )
            }
            _ => Reply::Json(404, "{}".into()),
        }
    })
}

/// `db.t` on a new stand-in, its signing catalog and a session on it; no key but a signature opens the storage.
fn signed(signing: Signing) -> (S3Server, Server, Session) {
    let s3 = serve_s3();
    let table = s3_table(&s3);
    s3.deny(WRITER);
    let server = catalog(&s3, &table, signing);
    let s = session(&server, &s3);
    s3.clear_seen();
    (s3, server, s)
}

/// The signing requests sent to `at`, with their JSON.
fn asked(server: &Server, at: &str) -> Vec<(Seen, Value)> {
    let seen = server.seen().into_iter();
    seen.filter(|r| path(r) == at)
        .map(|r| {
            let body = serde_json::from_str(&r.body).unwrap();
            (r, body)
        })
        .collect()
}

fn commits(server: &Server) -> usize {
    let seen = server.seen();
    seen.iter()
        .filter(|r| r.method == "POST" && path(r) == TABLE)
        .count()
}

/// Every storage request carries a signature, and each one that changes the storage its own. Returns those.
fn changes(s3: &S3Server, what: &str) -> Vec<S3Seen> {
    let seen = s3.seen();
    let signed = |r: &S3Seen| {
        r.key_id
            .as_deref()
            .is_some_and(|k| k.starts_with("AKIASIGNED"))
    };
    assert!(seen.iter().all(signed), "{what}: {seen:?}");
    let changes: Vec<S3Seen> = seen
        .iter()
        .filter(|r| !matches!(r.method.as_str(), "GET" | "HEAD"))
        .cloned()
        .collect();
    let keys: BTreeSet<_> = changes.iter().map(|r| r.key_id.clone()).collect();
    assert_eq!(
        keys.len(),
        changes.len(),
        "{what}: a signature was used twice: {changes:?}"
    );
    changes
}

#[test]
fn dml_and_alter_table_sign_every_storage_request() {
    for (sql, after) in [
        ("INSERT INTO lake.db.t VALUES (9, 'x')", vec![1, 2, 3, 9]),
        (
            "INSERT OVERWRITE lake.db.t SELECT id + 10, name FROM lake.db.t",
            vec![11, 12, 13],
        ),
        ("DELETE FROM lake.db.t WHERE id = 1", vec![2, 3]),
        ("UPDATE lake.db.t SET id = 20 WHERE id = 2", vec![1, 3, 20]),
        (
            "MERGE INTO lake.db.t t USING (SELECT 3L AS id) s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET id = 30",
            vec![1, 2, 30],
        ),
        ("ALTER TABLE lake.db.t ADD COLUMN extra INT", vec![1, 2, 3]),
        (
            "ALTER TABLE lake.db.t SET TBLPROPERTIES ('team' = 'me')",
            vec![1, 2, 3],
        ),
    ] {
        let (s3, server, s) = signed(Signing::default());
        run(&s, sql);
        let changed = changes(&s3, sql);
        assert_eq!(
            changed.is_empty(),
            sql.starts_with("ALTER"),
            "{sql}: {changed:?}"
        );
        assert_eq!(commits(&server), 1, "{sql}");
        assert_eq!(ids(&s), after, "{sql}");
    }
}

#[test]
fn procedures_sign_every_storage_request() {
    let (s3, server, s) = signed(Signing::default());
    let row = result_row(&s, REWRITE);
    assert_eq!((row[0].1, row[1].1), (2, 1), "{row:?}");
    assert!(changes(&s3, REWRITE).iter().any(|r| r.method == "PUT"));

    s3.clear_seen();
    let expire = "CALL lake.system.expire_snapshots(table => 'db.t', \
                  older_than => TIMESTAMP '9999-01-01 00:00:00', retain_last => 1)";
    let row = result_row(&s, expire);
    assert_eq!(row[0].1, 2, "the two small files are deleted: {row:?}");
    let deleted = changes(&s3, expire);
    assert!(
        deleted
            .iter()
            .any(|r| r.method == "DELETE" || r.query.starts_with("delete")),
        "{deleted:?}"
    );
    assert_eq!(commits(&server), 2);

    s3.put("bucket/wh/db/t/data/orphan.parquet", vec![0]);
    s3.clear_seen();
    let orphans = "CALL lake.system.remove_orphan_files(table => 'db.t', \
                   older_than => TIMESTAMP '2026-11-20 00:00:00')";
    run(&s, orphans);
    assert!(!changes(&s3, orphans).is_empty());
    assert!(
        !s3.objects().iter().any(|o| o.ends_with("orphan.parquet")),
        "{:?}",
        s3.objects()
    );
    assert_eq!(ids(&s), vec![1, 2, 3]);
}

/// A signer may refuse to sign a listing: the error says the signer did, and nothing is deleted.
#[test]
fn a_listing_the_signer_refuses_names_the_signer() {
    let (s3, _server, s) = signed(Signing {
        refuses: |method, uri| method == "GET" && uri.contains("list-type=2"),
        ..Signing::default()
    });
    s3.put("bucket/wh/db/t/data/orphan.parquet", vec![0]);
    let e = call(
        &s,
        "CALL lake.system.remove_orphan_files(table => 'db.t', \
         older_than => TIMESTAMP '2026-11-20 00:00:00')",
    );
    assert!(e.to_string().contains("request signer"), "{e}");
    assert!(changes(&s3, "refused").is_empty());
    assert!(
        s3.objects().iter().any(|o| o.ends_with("orphan.parquet")),
        "{:?}",
        s3.objects()
    );
}

/// A signer that lets the caller read only: the write fails, its cause names the signer, and nothing is committed.
#[test]
fn a_write_the_signer_refuses_commits_nothing() {
    let (s3, server, s) = signed(Signing {
        refuses: |method, _| method != "GET" && method != "HEAD",
        ..Signing::default()
    });
    let e = call(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
    assert_eq!(e.error_class(), ErrorClass::TaskWriteFailed, "{e}");
    // The reason of a failed write is for operators: it is the cause, not the client's message.
    assert!(
        e.causes().any(|c| c.to_string().contains("request signer")),
        "{e:?}"
    );
    assert!(changes(&s3, "refused").is_empty());
    assert_eq!(commits(&server), 0);
    assert_eq!(ids(&s), vec![1, 2, 3]);
}

/// The storage's 503 is retried with a signature of its own.
#[test]
fn a_retried_write_is_signed_again() {
    let (s3, _server, s) = signed(Signing::default());
    s3.fail_next("PUT");
    run(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
    let puts = changes(&s3, "retry");
    let objects: BTreeSet<_> = puts.iter().map(|r| r.object.clone()).collect();
    assert_eq!(puts.len(), objects.len() + 1, "one object twice: {puts:?}");
    assert_eq!(ids(&s), vec![1, 2, 3, 9]);
}

/// A file over the part size is uploaded in parts: the create, each part and the completion are signed one by one.
#[test]
fn each_part_of_a_large_file_is_signed() {
    let (s3, server, s) = signed(Signing::default());
    // One writer, and 1.5 million random longs do not compress: 12 MB in one file, over the 8 MiB part.
    s.conf().set("krishiv.query.maxCores", "1").unwrap();
    run(
        &s,
        "INSERT INTO lake.db.t SELECT xxhash64(id), CAST(NULL AS STRING) FROM range(1500000)",
    );
    let changed = changes(&s3, "multipart");
    let of = |method: &str, query: &str| {
        let hit = |r: &&S3Seen| r.method == method && r.query.contains(query);
        changed.iter().filter(hit).count()
    };
    let (created, parts, completed) = (
        of("POST", "uploads"),
        of("PUT", "partNumber="),
        of("POST", "uploadId="),
    );
    assert!(created >= 1 && parts >= 2 * created, "{changed:?}");
    assert_eq!(created, completed, "{changed:?}");
    let signed = asked(&server, DEFAULT_SIGN);
    let part = |(_, body): &&(Seen, Value)| body["uri"].as_str().unwrap().contains("partNumber=");
    assert_eq!(signed.iter().filter(part).count(), parts);
    assert_eq!(ids(&s).len(), 1_500_003);
}

/// Only the table's location is signed for: a table that writes elsewhere is refused before any file is written.
#[test]
fn a_signed_write_outside_the_tables_location_is_refused() {
    for property in ["write.data.path", "write.metadata.path"] {
        let s3 = serve_s3();
        let mut table = s3_table(&s3);
        table.metadata["properties"][property] = "s3://bucket/elsewhere".into();
        let server = catalog(&s3, &table, Signing::default());
        let s = session(&server, &s3);
        s3.clear_seen();
        for sql in ["INSERT INTO lake.db.t VALUES (9, 'x')", REWRITE] {
            let e = call(&s, sql);
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivCatalogLocationRefused,
                "{property}, {sql}: {e}"
            );
            assert!(changes(&s3, sql).is_empty(), "{property}, {sql}");
        }
        assert_eq!(commits(&server), 0, "{property}");
        assert_eq!(ids(&s), vec![1, 2, 3], "{property}: the table still reads");

        run(
            &s,
            &format!("ALTER TABLE lake.db.t UNSET TBLPROPERTIES ('{property}')"),
        );
        run(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
        assert_eq!(ids(&s), vec![1, 2, 3, 9], "{property}: ALTER corrects it");
    }
}

/// `remote-signing-config` goes unchanged into every signing request, alone asks for signing, and is never shown.
#[test]
fn the_signing_configuration_is_sent_with_every_request() {
    let (_s3, server, s) = signed(Signing {
        config: json!({}),
        signing: json!({
            "properties": {"session": PLANTED},
            "headers": {"X-Signer-Context": [PLANTED, "b"]},
        }),
        ..Signing::default()
    });
    run(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
    let signed = asked(&server, DEFAULT_SIGN);
    assert!(signed.iter().any(|(_, b)| b["method"] == "PUT"));
    for (r, body) in &signed {
        assert_eq!(body["provider"], "s3");
        assert_eq!(body["properties"], json!({"session": PLANTED}));
        let sent = format!("{PLANTED}, b");
        assert_eq!(r.header("x-signer-context"), Some(sent.as_str()));
    }

    let (_s3, _server, s) = signed_refusing_config();
    let e = call(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
    assert!(!format!("{e} {e:?}").contains(PLANTED), "{e}");
}

/// As above, with a signer that signs nothing.
fn signed_refusing_config() -> (S3Server, Server, Session) {
    signed(Signing {
        signing: json!({"properties": {"session": PLANTED}, "headers": {"X-Signer-Context": [PLANTED]}}),
        refuses: |_, _| true,
        ..Signing::default()
    })
}

/// A configuration that would replace a header of the client's own sends nothing.
#[test]
fn a_signing_configuration_cannot_replace_the_clients_headers() {
    let (s3, server, s) = signed(Signing {
        signing: json!({"headers": {"Authorization": [PLANTED]}}),
        ..Signing::default()
    });
    let e = call(&s, "SELECT id FROM lake.db.t");
    assert!(!format!("{e} {e:?}").contains(PLANTED), "{e}");
    assert!(asked(&server, DEFAULT_SIGN).is_empty());
    assert!(s3.seen().is_empty(), "{:?}", s3.seen());
}

/// The signer is the spec's `signer.*`, then `s3.signer.*`, then the table's endpoint if advertised, then the default.
#[test]
fn the_signer_is_found_by_the_specs_names_first() {
    let both = json!({FLAG: "true", "signer.endpoint": "v1/new/sign", "s3.signer.endpoint": "v1/old/sign"});
    let old = json!({FLAG: "true", "s3.signer.endpoint": "v1/old/sign"});
    let none = json!({FLAG: "true"});
    for (config, advertised, at) in [
        (&both, true, "/v1/new/sign"),
        (&old, true, "/v1/old/sign"),
        (&none, true, TABLE_SIGN),
        (&none, false, DEFAULT_SIGN),
    ] {
        let (_s3, server, s) = signed(Signing {
            config: config.clone(),
            advertised,
            ..Signing::default()
        });
        assert_eq!(ids(&s), vec![1, 2, 3], "{at}");
        let all = server.seen();
        let signers: BTreeSet<_> = all
            .iter()
            .map(path)
            .filter(|p| p.ends_with("/sign"))
            .collect();
        assert_eq!(signers, BTreeSet::from([at]));
    }
}

/// A signer off the catalog's origin would get the catalog's token: the write is refused and it is not called.
#[test]
fn a_signer_on_another_origin_is_never_called() {
    let other = serve(|_| Reply::Json(500, "{}".into()));
    for config in [
        json!({FLAG: "true", "signer.uri": other.base}),
        json!({FLAG: "true", "signer.endpoint": format!("{}/sign", other.base)}),
    ] {
        let (s3, server, s) = signed(Signing {
            config,
            ..Signing::default()
        });
        call(&s, "INSERT INTO lake.db.t VALUES (9, 'x')");
        assert!(s3.seen().is_empty(), "{:?}", s3.seen());
        assert_eq!(commits(&server), 0);
    }
    assert!(other.seen().is_empty(), "{:?}", other.seen());
}
