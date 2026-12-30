// SPDX-License-Identifier: Apache-2.0
//! Encrypted Parquet files whose master keys are secrets of the server: `USAGE` on the secret scope is the
//! right to a key. It is asked for on every query, and nobody learns which key ids exist.
#![cfg(unix)]
#![expect(clippy::unwrap_used, clippy::panic, reason = "a test")]
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

const MASTER: &str = "Y2FuYXJ5LW1hc3Rlci1rMQ==";
const REFUSED: &str = "the server has no such key, or you may not use it";

/// A runtime over `dir` whose Parquet master keys `ids` are all the secret `keys`.`k`.
fn runtime(dir: &Path, ids: &[&str]) -> Arc<EngineRuntime> {
    let secrets = dir.join("secrets");
    if !secrets.exists() {
        std::fs::create_dir(&secrets).unwrap();
        std::fs::write(secrets.join("k"), MASTER).unwrap();
        let private = std::fs::Permissions::from_mode(0o600);
        std::fs::set_permissions(secrets.join("k"), private).unwrap();
    }
    ids.iter()
        .fold(EngineRuntime::builder(), |b, id| {
            b.config(
                format!("krishiv.parquet.encryption.keys.{id}"),
                "secret('keys','k')",
            )
        })
        .config("krishiv.parquet.encryption.keyService", "secrets")
        .config("krishiv.secrets.keys.provider", "file")
        .config("krishiv.secrets.keys.path", secrets.to_str().unwrap())
        .config("spark.sql.warehouse.dir", dir.join("wh").to_str().unwrap())
        .build()
        .unwrap()
}

fn session(rt: &Arc<EngineRuntime>, grants: &Arc<Grants>, name: &str) -> Session {
    let admin = name == "root";
    let policy = Arc::new(GrantsPolicy::new(
        Arc::clone(grants),
        Arc::new(AllowAll),
        admin,
    ));
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(name, PrincipalKind::User))
        .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
        .grants(policy)
        .build()
        .unwrap()
}

/// The number of rows of `q`, or the text of its error.
fn run(s: &Session, q: &str) -> Result<usize, String> {
    block_on(async { s.sql(q).await?.collect().await })
        .map(|batches| batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
        .map_err(|e| e.to_string())
}

/// The text of the one-column result of `q`, or of its error.
fn text(s: &Session, q: &str) -> String {
    match block_on(async { s.sql(q).await?.collect().await }) {
        Err(e) => e.to_string(),
        Ok(batches) => batches
            .iter()
            .flat_map(|b| {
                (0..b.num_rows())
                    .map(|r| arrow_cast::display::array_value_to_string(b.column(0), r).unwrap())
            })
            .collect(),
    }
}

fn ok(s: &Session, q: &str) {
    run(s, q).unwrap_or_else(|e| panic!("{q}: {e}"));
}

/// Two rows in `dir`, encrypted with the master key `id`.
fn write(s: &Session, dir: &Path, id: &str) {
    ok(
        s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet \
             OPTIONS ('parquet.encryption.uniform.key' = '{id}') \
             SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(id, name)",
            dir.display()
        ),
    );
}

#[test]
fn usage_on_the_scope_is_the_right_to_a_key() {
    let tmp = tempfile::tempdir().unwrap();
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    // Another server knows the key `ghost`; the one under test does not.
    let other = runtime(tmp.path(), &["ghost"]);
    let (known, ghost) = (tmp.path().join("known"), tmp.path().join("ghost"));
    write(&session(&other, &grants, "root"), &ghost, "ghost");

    let rt = runtime(tmp.path(), &["k1"]);
    let root = session(&rt, &grants, "root");
    write(&root, &known, "k1");
    for (table, dir) in [("known", &known), ("ghost", &ghost)] {
        ok(
            &root,
            &format!(
                "CREATE TABLE {table} (id INT, name STRING) USING parquet LOCATION '{}'",
                dir.display()
            ),
        );
    }
    for user in ["ana", "bob"] {
        for q in [
            "USAGE ON CATALOG spark_catalog",
            "USAGE ON SCHEMA default",
            "SELECT ON TABLE known",
            "SELECT ON TABLE ghost",
        ] {
            ok(&root, &format!("GRANT {q} TO user:{user}"));
        }
    }
    ok(&root, "GRANT USAGE ON SECRET SCOPE keys TO user:ana");
    let (ana, bob) = (session(&rt, &grants, "ana"), session(&rt, &grants, "bob"));

    let read = "SELECT name FROM known";
    assert_eq!(run(&ana, read), Ok(2));
    // The keys the engine holds for ana are not used for bob. A key bob may not use and a key the server
    // does not have read the same.
    for (s, q) in [
        (&bob, read),
        (&bob, "SELECT name FROM ghost"),
        (&ana, "SELECT name FROM ghost"),
    ] {
        let e = run(s, q).unwrap_err();
        assert!(e.contains("KRISHIV_PARQUET_KEY_UNAVAILABLE"), "{q}: {e}");
        assert!(e.contains(REFUSED), "{q}: {e}");
        assert!(!e.contains(MASTER) && !e.contains("USAGE"), "{q}: {e}");
    }
    // Neither the minimum and maximum from metadata nor the estimates of a plan reach bob, also
    // after ana read the footer.
    let e = run(&bob, "SELECT min(name), max(name) FROM known").unwrap_err();
    assert!(e.contains(REFUSED), "{e}");
    let explained = text(&bob, "EXPLAIN COST SELECT * FROM known WHERE name = 'a'");
    assert!(
        !explained.contains("Statistics(") || !explained.contains("rowCount"),
        "{explained}"
    );

    assert_eq!(run(&ana, read), Ok(2));
    ok(&root, "REVOKE USAGE ON SECRET SCOPE keys FROM user:ana");
    let e = run(&ana, read).unwrap_err();
    assert!(e.contains(REFUSED), "{e}");
    ok(&root, "GRANT USAGE ON SECRET SCOPE keys TO user:ana");
    assert_eq!(run(&ana, read), Ok(2));
}
