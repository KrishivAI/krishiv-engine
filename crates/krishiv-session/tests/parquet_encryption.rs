// SPDX-License-Identifier: Apache-2.0
//! Encrypted Parquet files through a session: the write options, the read of the same files, a column whose
//! key the service refuses, and a server without a key service. The file format itself is tested in
//! `krishiv-io` (`parquet/encryption/tests.rs`, with files Spark wrote).
#![expect(clippy::unwrap_used, clippy::expect_used, reason = "a test")]
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivParquetKeyUnavailable};
use krishiv_io::{KeyRequest, ParquetKeyService, Result};
use krishiv_session::{EngineRuntime, Session};
use zeroize::Zeroizing;

const CANARY: &str = "canary-plaintext-value";

/// Knows every key but `refused`, which it wraps and never unwraps, and refuses the token `stale`.
#[derive(Debug)]
struct Kms;

impl ParquetKeyService for Kms {
    fn wrap_key<'a>(&'a self, _: KeyRequest<'a>, key: &'a [u8]) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move { Ok(STANDARD.encode(key)) })
    }

    fn unwrap_key<'a>(
        &'a self,
        r: KeyRequest<'a>,
        wrapped: &'a str,
    ) -> BoxFuture<'a, Result<Zeroizing<Vec<u8>>>> {
        Box::pin(async move {
            if denied(&r) {
                return Err(refused(r));
            }
            Ok(Zeroizing::new(STANDARD.decode(wrapped).expect("base64")))
        })
    }

    fn authorize<'a>(&'a self, r: KeyRequest<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if denied(&r) {
                return Err(refused(r));
            }
            Ok(())
        })
    }
}

fn denied(r: &KeyRequest<'_>) -> bool {
    r.master_key_id == "refused"
        || r.token
            .is_some_and(|t| t.expose_secret().starts_with("stale"))
}

fn refused(r: KeyRequest<'_>) -> KrishivError {
    KrishivError::from(KrishivParquetKeyUnavailable {
        key_id: r.master_key_id.to_owned(),
        reason: "not granted".to_owned(),
    })
}

fn session() -> Session {
    let runtime = EngineRuntime::builder()
        .parquet_key_service(Arc::new(Kms))
        .build()
        .unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

/// The rows of `q` (cells joined by `|`, rows by ` ; `), or `ERR <message>`.
fn run(s: &Session, q: &str) -> String {
    match futures::executor::block_on(async { s.sql(q).await?.collect().await }) {
        Err(e) => format!("ERR {e}"),
        Ok(batches) => {
            let mut out = Vec::new();
            for b in &batches {
                for r in 0..b.num_rows() {
                    let cells: Vec<String> = b
                        .columns()
                        .iter()
                        .map(|c| arrow_cast::display::array_value_to_string(c, r).expect("display"))
                        .collect();
                    out.push(cells.join("|"));
                }
            }
            out.join(" ; ")
        }
    }
}

/// Writes two rows to `dir` with `options` (SQL `OPTIONS` entries).
fn write(s: &Session, dir: &Path, options: &str) -> String {
    run(
        s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet OPTIONS ({options}) \
             SELECT * FROM VALUES (1, '{CANARY}'), (2, 'b') AS t(id, name)",
            dir.display()
        ),
    )
}

/// The bytes of every Parquet file in `dir`.
fn file_bytes(dir: &Path) -> Vec<Vec<u8>> {
    let files: Vec<Vec<u8>> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .map(|p| std::fs::read(p).unwrap())
        .collect();
    assert!(!files.is_empty(), "no file in {}", dir.display());
    files
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes.windows(text.len()).any(|w| w == text.as_bytes())
}

#[test]
fn a_session_writes_and_reads_an_encrypted_directory() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    let (plain, enc) = (tmp.path().join("plain"), tmp.path().join("enc"));
    assert_eq!(write(&s, &plain, "'compression' = 'none'"), "");
    assert_eq!(
        write(
            &s,
            &enc,
            "'compression' = 'none', 'parquet.encryption.uniform.key' = 'k1'"
        ),
        ""
    );
    // The plain files show that the search below would find the value.
    assert!(file_bytes(&plain).iter().any(|f| holds(f, CANARY)));
    for f in file_bytes(&enc) {
        assert!(!holds(&f, CANARY));
        assert_eq!(&f[..4], b"PARE");
    }
    let q = format!("SELECT * FROM parquet.`{}` ORDER BY id", enc.display());
    assert_eq!(run(&s, &q), format!("1|{CANARY} ; 2|b"));
    let q = format!(
        "SELECT id FROM parquet.`{}` WHERE name = '{CANARY}'",
        enc.display()
    );
    assert_eq!(run(&s, &q), "1");
}

#[test]
fn a_refused_column_key_leaves_the_other_columns_readable() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    let dir = tmp.path().join("t");
    assert_eq!(
        write(
            &s,
            &dir,
            "'parquet.encryption.footer.key' = 'k1', \
             'parquet.encryption.column.keys' = 'refused:name'"
        ),
        ""
    );
    let from = format!("FROM parquet.`{}`", dir.display());
    assert_eq!(run(&s, &format!("SELECT id {from} ORDER BY id")), "1 ; 2");
    let e = run(&s, &format!("SELECT name {from}"));
    assert!(
        e.contains("KRISHIV_PARQUET_KEY_UNAVAILABLE") && e.contains("refused"),
        "{e}"
    );
}

#[test]
fn a_server_without_a_key_service_names_its_setting() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    let options = "'parquet.encryption.uniform.key' = 'k1'";
    assert_eq!(write(&session(), &dir, options), "");
    let without = Session::new().unwrap();
    let read = format!("SELECT * FROM parquet.`{}`", dir.display());
    let other = tmp.path().join("other");
    for e in [run(&without, &read), write(&without, &other, options)] {
        assert!(e.contains("krishiv.parquet.encryption.keyService"), "{e}");
    }
}

/// An external table `enc` over an encrypted directory in `tmp`.
fn encrypted_table(s: &Session, tmp: &Path) {
    let dir = tmp.join("enc");
    let options = "'parquet.encryption.uniform.key' = 'k1'";
    assert_eq!(write(s, &dir, options), "");
    let q = format!(
        "CREATE TABLE enc (id INT, name STRING) USING parquet LOCATION '{}'",
        dir.display()
    );
    assert_eq!(run(s, &q), "");
}

#[test]
fn the_result_cache_does_not_keep_the_rows_of_an_encrypted_file() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    let plain = tmp.path().join("plain");
    assert_eq!(write(&s, &plain, "'compression' = 'none'"), "");
    encrypted_table(&s, tmp.path());
    assert!(!run(&s, "SET krishiv.resultCache.enabled = true").starts_with("ERR"));
    // Both reads are of catalog tables: a read of a path is never cached.
    let q = format!(
        "CREATE TABLE clear (id INT, name STRING) USING parquet LOCATION '{}'",
        plain.display()
    );
    assert_eq!(run(&s, &q), "");
    let plain = "SELECT name FROM clear WHERE id = 2";
    let encrypted = "SELECT name FROM enc WHERE id = 2";
    // The plain table shows that the cache is on for this query.
    for (q, hits) in [(plain, "false ; true"), (encrypted, "false ; false")] {
        assert_eq!(run(&s, q), "b");
        assert_eq!(run(&s, q), "b");
        let history = format!(
            "SELECT CAST(result_cache_hit AS STRING) FROM system.queries \
             WHERE state = 'finished' AND query_text = '{q}' ORDER BY submitted_at, query_id"
        );
        assert_eq!(run(&s, &history), hits, "{q}");
    }
}

#[test]
fn analyze_stores_no_statistics_of_an_encrypted_file() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    encrypted_table(&s, tmp.path());
    let columns = "ANALYZE TABLE enc COMPUTE STATISTICS FOR COLUMNS name";
    let refused = |q: &str| {
        let e = run(&s, q);
        assert!(e.contains("encrypted Parquet file"), "{q}: {e}");
    };
    refused(columns);
    // Neither of these stores anything from the file.
    assert_eq!(run(&s, "ANALYZE TABLE enc COMPUTE STATISTICS"), "");
    assert_eq!(run(&s, "ANALYZE TABLE enc COMPUTE STATISTICS NOSCAN"), "");
    // The cached rows do not hide where they came from.
    assert!(!run(&s, "CACHE TABLE enc").starts_with("ERR"));
    refused(columns);
    let described = run(&s, "DESCRIBE EXTENDED enc name");
    assert!(!described.starts_with("ERR"), "{described}");
    assert!(!described.contains(CANARY), "{described}");
    let table = format!(
        "CREATE TABLE p (id INT, d INT) USING parquet PARTITIONED BY (d) \
         OPTIONS ('parquet.encryption.uniform.key' = 'k1') LOCATION '{}'",
        tmp.path().join("p").display()
    );
    assert_eq!(run(&s, &table), "");
    assert_eq!(run(&s, "INSERT INTO p VALUES (1, 7), (2, 7)"), "");
    for f in file_bytes(&tmp.path().join("p/d=7")) {
        assert_eq!(&f[..4], b"PARE");
    }
    refused("ANALYZE TABLE p PARTITION (d = 7) COMPUTE STATISTICS");
    // Sizes of files are no secret.
    let sizes = "ANALYZE TABLE p PARTITION (d = 7) COMPUTE STATISTICS NOSCAN";
    assert_eq!(run(&s, sizes), "");
}

#[test]
fn cached_rows_are_not_shared_between_access_tokens() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    encrypted_table(&s, tmp.path());
    for (view, token) in [("good", "fresh"), ("bad", "stale")] {
        let q = format!(
            "CREATE TEMPORARY VIEW {view} (id INT, name STRING) USING parquet OPTIONS \
             (path '{}', 'parquet.encryption.key.access.token' '{token}')",
            tmp.path().join("enc").display()
        );
        assert_eq!(run(&s, &q), "");
    }
    assert_eq!(run(&s, "CACHE TABLE good"), "");
    assert_eq!(run(&s, "SELECT name FROM good WHERE id = 2"), "b");
    let e = run(&s, "SELECT name FROM bad WHERE id = 2");
    assert!(e.contains("KRISHIV_PARQUET_KEY_UNAVAILABLE"), "{e}");
}

/// A token is in no error and in no explained plan, whether the service takes it or not.
#[test]
fn an_access_token_is_not_shown() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    encrypted_table(&s, tmp.path());
    for (view, token) in [
        ("good", "fresh-canary-token"),
        ("bad", "stale-canary-token"),
    ] {
        let q = format!(
            "CREATE TEMPORARY VIEW {view} (id INT, name STRING) USING parquet OPTIONS \
             (path '{}', 'parquet.encryption.key.access.token' '{token}')",
            tmp.path().join("enc").display()
        );
        assert_eq!(run(&s, &q), "");
        for q in [
            format!("SELECT name FROM {view}"),
            format!("EXPLAIN EXTENDED SELECT name FROM {view}"),
            format!("DESCRIBE EXTENDED {view}"),
            format!("SHOW CREATE TABLE {view}"),
        ] {
            let shown = run(&s, &q);
            assert!(!shown.contains(token), "{q}: {shown}");
        }
    }
    let history = run(&s, "SELECT query_text, error_message FROM system.queries");
    assert!(!history.starts_with("ERR"), "{history}");
    for token in ["fresh-canary-token", "stale-canary-token"] {
        // The statements that declare the views are the user's own text.
        let others: Vec<&str> = history
            .split(" ; ")
            .filter(|row| !row.contains("CREATE TEMPORARY VIEW"))
            .collect();
        assert!(others.iter().all(|row| !row.contains(token)), "{history}");
    }
}

#[test]
fn a_distributed_plan_refuses_an_encrypted_file() {
    let (s, tmp) = (session(), tempfile::tempdir().unwrap());
    encrypted_table(&s, tmp.path());
    assert_eq!(run(&s, "SELECT count(name) FROM enc"), "2");
    assert!(!run(&s, "SET krishiv.exec.debug.planRoundTrip = true").starts_with("ERR"));
    let e = run(&s, "SELECT count(name) FROM enc");
    assert!(
        e.contains("an encrypted Parquet file in a distributed plan"),
        "{e}"
    );
}

/// [`Kms`], counting the keys it unwraps.
#[derive(Debug, Default)]
struct CountingKms(AtomicUsize);

impl ParquetKeyService for CountingKms {
    fn wrap_key<'a>(&'a self, r: KeyRequest<'a>, key: &'a [u8]) -> BoxFuture<'a, Result<String>> {
        Kms.wrap_key(r, key)
    }

    fn unwrap_key<'a>(
        &'a self,
        r: KeyRequest<'a>,
        wrapped: &'a str,
    ) -> BoxFuture<'a, Result<Zeroizing<Vec<u8>>>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Kms.unwrap_key(r, wrapped)
    }

    fn authorize<'a>(&'a self, r: KeyRequest<'a>) -> BoxFuture<'a, Result<()>> {
        Kms.authorize(r)
    }
}

/// How many keys a second read of the same files unwraps. The read's option asks for an hour of reuse.
fn unwrapped_again(max_cache_lifetime: Option<&str>) -> usize {
    let kms = Arc::new(CountingKms::default());
    let mut runtime = EngineRuntime::builder().parquet_key_service(Arc::<CountingKms>::clone(&kms));
    if let Some(limit) = max_cache_lifetime {
        runtime = runtime.config("krishiv.parquet.encryption.maxCacheLifetime", limit);
    }
    let runtime = runtime.build().unwrap();
    let s = Session::builder().runtime(runtime).build().unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("t");
    assert_eq!(
        write(&s, &dir, "'parquet.encryption.uniform.key' = 'k1'"),
        ""
    );
    let view = format!(
        "CREATE TEMPORARY VIEW v USING parquet OPTIONS (path '{}', \
         'parquet.encryption.cache.lifetime.seconds' = '3600')",
        dir.display()
    );
    assert_eq!(run(&s, &view), "");
    let read = || {
        assert_eq!(
            run(&s, "SELECT name FROM v ORDER BY id"),
            format!("{CANARY} ; b")
        );
        kms.0.load(Ordering::SeqCst)
    };
    let first = read();
    assert!(first > 0, "the first read asks the service");
    read() - first
}

#[test]
fn an_option_does_not_lengthen_the_cache_lifetime_of_the_server() {
    assert_eq!(unwrapped_again(None), 0);
    assert!(unwrapped_again(Some("0s")) > 0);
}
