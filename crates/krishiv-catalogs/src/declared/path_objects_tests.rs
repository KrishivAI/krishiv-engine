// SPDX-License-Identifier: Apache-2.0
//! Iceberg tables opened and written by their path on an object store: the loopback S3 stand-in holds a table that
//! was written to a local directory, moved to a URL of the same length so that its Avro files stay valid.

use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::Privilege;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};
use serde_json::Value;

use super::IcebergHadoopFactory;
use super::hadoop_commit_tests::{over, set_property};
use super::hadoop_tests::{class, hadoop_table, run, session};
use super::path_commit_tests::{save, save_with};
use super::path_tables_tests::{NoPaths, files, table_dir};
use super::read_tests::{pairs, rows};
use crate::s3_test_server::{S3Create, S3Server, serve_s3};

const WRITES: &str = "krishiv.iceberg.pathTables.writes";
const ROW: &str = "SELECT 10L AS id, 'x' AS name";
const PROBE: &str = "_krishiv-probe-";
const V1: &str = "v1.metadata.json";

/// A table on the stand-in.
struct Remote {
    s3: S3Server,
    url: String,
}

/// `from` replaced by `to`, of the same length, wherever it is in `bytes`.
fn replaced(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
    assert_eq!(
        from.len(),
        to.len(),
        "a longer path would break an Avro file"
    );
    let mut out = bytes.to_vec();
    let mut at = 0;
    while let Some(found) = out[at..]
        .windows(from.len())
        .position(|w| w == from.as_bytes())
    {
        out[at + found..at + found + to.len()].copy_from_slice(to.as_bytes());
        at += found + to.len();
    }
    out
}

/// The local table of `dir` on a new stand-in.
fn upload(dir: &Path) -> Remote {
    let root = table_dir(dir);
    let local = format!("file://{root}");
    let pad = local.len() - "s3://bucket//t".len();
    let url = format!("s3://bucket/{}/t", "w".repeat(pad));
    let t = Remote {
        s3: serve_s3(),
        url,
    };
    for file in files(Path::new(&root)) {
        let bytes = replaced(&std::fs::read(&file).unwrap(), &local, &t.url);
        let name = file.strip_prefix(&root).unwrap().display().to_string();
        t.s3.put(&t.object(&name), bytes);
    }
    t
}

fn remote() -> Remote {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    upload(dir.path())
}

impl Remote {
    /// The object of the table's file `name`.
    fn object(&self, name: &str) -> String {
        format!("{}/{name}", self.url.strip_prefix("s3://").unwrap())
    }

    fn metadata(&self, name: &str) -> String {
        self.object(&format!("metadata/{name}"))
    }

    fn config(&self) -> Vec<(&str, &str)> {
        vec![
            ("fs.s3a.endpoint", self.s3.endpoint.as_str()),
            ("fs.s3a.region", "us-east-1"),
            ("fs.s3a.access.key", "AK"),
            ("fs.s3a.secret.key", "secret"),
            ("krishiv.io.maxRetries", "0"),
        ]
    }

    fn session(&self, more: &[(&str, &str)]) -> Session {
        let mut config = self.config();
        config.extend_from_slice(more);
        session(DeclMode::Embedded, &[], &config)
    }

    fn writer(&self) -> Session {
        self.session(&[(WRITES, "true")])
    }

    /// The table's rows, read by a new session.
    fn rows(&self) -> Vec<(i64, String)> {
        let s = self.session(&[]);
        load(&s, &self.url).unwrap()
    }

    fn json(&self, name: &str) -> Value {
        serde_json::from_slice(&self.s3.get(&self.metadata(name)).unwrap()).unwrap()
    }

    /// Edits the table's first metadata file in place.
    fn edit(&self, edit: impl FnOnce(&mut Value)) {
        let mut json = self.json(V1);
        edit(&mut json);
        self.s3
            .put(&self.metadata(V1), serde_json::to_vec(&json).unwrap());
    }

    fn hint(&self) -> String {
        String::from_utf8(self.s3.get(&self.metadata("version-hint.text")).unwrap()).unwrap()
    }

    /// The names of the `v<N>.metadata.json` files.
    fn versions(&self) -> Vec<String> {
        let dir = self.metadata("v");
        let mut names: Vec<_> = self
            .s3
            .objects()
            .iter()
            .filter_map(|o| Some(format!("v{}", o.strip_prefix(&dir)?)))
            .filter(|n| n.ends_with(".metadata.json"))
            .collect();
        names.sort();
        names
    }

    /// The probe objects created since the requests were last cleared.
    fn probes(&self) -> usize {
        let mut names: Vec<_> = self
            .s3
            .seen()
            .into_iter()
            .filter(|r| r.method == "PUT" && r.object.contains(PROBE))
            .map(|r| r.object)
            .collect();
        names.sort();
        names.dedup();
        names.len()
    }

    /// No probe object and no staged metadata file is left.
    fn assert_tidy(&self, before: &[String]) {
        let dir = self.metadata("");
        let left: Vec<_> = self
            .s3
            .objects()
            .into_iter()
            .filter(|o| !before.contains(o))
            .filter(|o| o.contains(PROBE) || (o.starts_with(&dir) && o.ends_with(".json")))
            .filter(|o| !o[dir.len()..].starts_with('v'))
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

fn load(s: &Session, path: &str) -> Result<Vec<(i64, String)>, KrishivError> {
    block_on(async {
        let df = s.read().format("iceberg").load([path]);
        df.create_or_replace_temp_view("loaded").await?;
        // Fails here, not in `rows`, when the table cannot be read.
        s.sql("SELECT id, name FROM loaded").await?.collect().await
    })?;
    Ok(rows(s, "SELECT id, name FROM loaded"))
}

/// A refused write: the class of its error, and every object of the store as it was but for unreferenced data.
fn refused_write(t: &Remote, s: &Session) -> KrishivError {
    let versions = t.versions();
    let first = t.s3.get(&t.metadata(V1));
    let e = save(s, ROW, &t.url, "append").unwrap_err();
    assert_eq!(t.versions(), versions, "{e}");
    assert_eq!(t.s3.get(&t.metadata(V1)), first, "{e}");
    e
}

#[test]
fn an_append_and_an_overwrite_are_read_back() {
    let t = remote();
    let before = t.s3.objects();
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b")]));
    let s = t.writer();
    save(&s, ROW, &t.url, "append").unwrap();
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b"), (10, "x")]));
    assert_eq!(t.hint(), "2");
    // The same session, and the URL with a slash at its end.
    let url = format!("{}/", t.url);
    save(&s, "SELECT 11L AS id, 'y' AS name", &url, "overwrite").unwrap();
    assert_eq!(load(&s, &url).unwrap(), pairs(&[(11, "y")]));
    assert_eq!(t.rows(), pairs(&[(11, "y")]));
    assert_eq!(t.hint(), "3");
    assert_eq!(t.versions(), [V1, "v2.metadata.json", "v3.metadata.json"]);
    t.assert_tidy(&before);
}

/// The hint can be behind, unreadable or missing: the version after it is found all the same.
#[test]
fn a_stale_oversized_or_missing_hint_does_not_hide_a_version() {
    let t = remote();
    save(&t.writer(), ROW, &t.url, "append").unwrap();
    let all = pairs(&[(1, "a"), (2, "b"), (10, "x")]);
    let hint = t.metadata("version-hint.text");
    for text in ["1".to_owned(), "none".to_owned(), "1".repeat(100_000)] {
        t.s3.clear_seen();
        t.s3.put(&hint, text.clone().into_bytes());
        assert_eq!(t.rows(), all);
        let read = t.s3.seen();
        let read = read.iter().any(|r| r.method == "GET" && r.object == hint);
        assert_eq!(
            read,
            text.len() <= 64,
            "a hint is read only when it is short"
        );
    }
}

/// A store that ignores the condition, or that rejects it, is not written; nothing falls back to a plain put.
#[test]
fn a_store_without_conditional_puts_is_not_written() {
    for create in [S3Create::Ignored, S3Create::Rejected, S3Create::Failed] {
        let t = remote();
        let before = t.s3.objects();
        t.s3.on_create(PROBE, create.clone()); // data files are conditional creates too
        let s = t.writer();
        for _ in 0..2 {
            t.s3.clear_seen();
            refused_write(&t, &s);
            assert_eq!(t.probes(), 1, "{create:?}: a failed proof is not kept");
        }
        assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b")]), "{create:?}");
        t.assert_tidy(&before);
        // The same session writes once the store does honour it.
        t.s3.honour_creates();
        save(&s, ROW, &t.url, "append").unwrap();
        assert_eq!(
            t.rows(),
            pairs(&[(1, "a"), (2, "b"), (10, "x")]),
            "{create:?}"
        );
    }
}

#[test]
fn a_store_is_proven_once_and_only_for_a_write() {
    let t = remote();
    let reader = t.session(&[]);
    load(&reader, &t.url).unwrap();
    run(&reader, "EXPLAIN SELECT * FROM loaded").unwrap();
    // The key is off: refused, whatever the store does.
    refused_write(&t, &reader);
    // A table that is not there is not written, so its store is not tried.
    let s = t.writer();
    save(&s, ROW, &format!("{}-none", t.url), "append").unwrap_err();
    assert_eq!(t.probes(), 0);
    assert!(t.s3.seen().iter().all(|r| r.method != "PUT"));
    for _ in 0..2 {
        save(&s, ROW, &t.url, "append").unwrap();
    }
    assert_eq!(t.probes(), 1);
}

/// Another writer's version lands between the look at the table and the create: it stays, and this one comes after.
#[test]
fn a_writer_that_loses_the_race_commits_on_top() {
    let t = remote();
    let before = t.s3.objects();
    let mut theirs = t.json(V1);
    theirs["properties"]["theirs"] = "kept".into();
    let theirs = serde_json::to_vec(&theirs).unwrap();
    t.s3.on_create("/v2.metadata.json", S3Create::Raced(theirs.clone()));
    save(&t.writer(), ROW, &t.url, "append").unwrap();
    assert_eq!(t.s3.get(&t.metadata("v2.metadata.json")), Some(theirs));
    assert_eq!(t.json("v3.metadata.json")["properties"]["theirs"], "kept");
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b"), (10, "x")]));
    t.assert_tidy(&before);
}

#[test]
fn two_writers_on_one_url_both_land() {
    let t = remote();
    let sessions = [t.writer(), t.writer()];
    std::thread::scope(|scope| {
        for (i, s) in sessions.iter().enumerate() {
            let url = &t.url;
            scope.spawn(move || {
                let query = format!("SELECT {}L AS id, 'w' AS name", 10 + i);
                save(s, &query, url, "append").unwrap();
            });
        }
    });
    assert_eq!(t.versions().len(), 3);
    // The hint is not written conditionally, so the slower of the two may leave it one version behind.
    let hint = t.hint();
    assert!(hint == "2" || hint == "3", "{hint}");
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b"), (10, "w"), (11, "w")]));
}

/// The commit landed and its answer was lost: that is a commit, made once.
#[test]
fn a_lost_answer_is_a_commit() {
    let t = remote();
    let before = t.s3.objects();
    t.s3.on_create("/v2.metadata.json", S3Create::Lost);
    save(&t.writer(), ROW, &t.url, "append").unwrap();
    assert_eq!(t.versions(), [V1, "v2.metadata.json"]);
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b"), (10, "x")]));
    t.assert_tidy(&before);
}

/// A writer that stops between its staged file and the create leaves the table as it was, and the next one lands.
#[test]
fn a_writer_that_stops_before_the_create_changes_nothing() {
    let t = remote();
    t.s3.on_create("/v2.metadata.json", S3Create::Failed);
    let s = t.writer();
    refused_write(&t, &s);
    t.s3.put(&t.metadata("00001-staged.metadata.json"), b"{".to_vec());
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b")]));
    t.s3.honour_creates();
    save(&s, ROW, &t.url, "append").unwrap();
    assert_eq!(t.versions(), [V1, "v2.metadata.json"]);
    assert_eq!(t.rows(), pairs(&[(1, "a"), (2, "b"), (10, "x")]));
}

/// Places outside the table: another bucket, a prefix that starts as the table's does, and ways out of it.
fn outside(url: &str) -> Vec<String> {
    let other_bucket = url.replace("s3://bucket/", "s3://elsewhere/");
    vec![
        other_bucket,
        format!("{url}-elsewhere"),
        format!("{url}/../elsewhere"),
        format!("{url}/%2e%2E/elsewhere"),
        format!("{url}/x%2F..%2f..%2Felsewhere"),
        "file:///elsewhere".to_owned(),
    ]
}

fn assert_outside_refused(t: &Remote, e: &KrishivError, case: &str) {
    assert_eq!(class(e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{case}: {e}");
    assert!(!e.to_string().contains("elsewhere"), "{case}: {e}");
    let asked = t.s3.seen();
    let asked: Vec<_> = asked
        .iter()
        .filter(|r| r.object.contains("elsewhere"))
        .collect();
    assert!(asked.is_empty(), "{case}: {asked:?}");
}

#[test]
fn a_manifest_list_outside_the_table_is_refused_before_a_request() {
    let url = remote().url;
    for place in outside(&url) {
        let t = remote();
        // The same length of path every time, so the same places.
        let place = place.replace(&url, &t.url);
        t.edit(|json| {
            for snapshot in json["snapshots"].as_array_mut().unwrap() {
                let list = snapshot["manifest-list"].as_str().unwrap();
                snapshot["manifest-list"] = list.replace(&t.url, &place).into();
            }
        });
        let e = load(&t.session(&[]), &t.url).unwrap_err();
        assert_outside_refused(&t, &e, &place);
    }
}

/// The files that Avro files name: each is there under another prefix, so that only the check can refuse it.
#[test]
fn a_manifest_data_or_delete_file_outside_the_table_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_, meta) = hadoop_table(dir.path());
    let root = table_dir(dir.path());
    let old = files(Path::new(&root));
    set_property(&meta, "write.delete.mode", "merge-on-read");
    run(
        &over(dir.path(), true),
        "DELETE FROM lake.db.t WHERE id = 2",
    )
    .unwrap();
    let new: Vec<_> = files(Path::new(&root))
        .into_iter()
        .filter(|f| !old.contains(f))
        .map(|f| f.strip_prefix(&root).unwrap().display().to_string())
        .collect();
    for case in ["manifest", "data", "delete"] {
        let t = upload(dir.path());
        // Another prefix of the same length: `.../t` becomes `.../u`.
        let other = format!("{}u", t.url.strip_suffix('t').unwrap());
        let mut moved = 0;
        for object in t.s3.objects() {
            let name = object.strip_prefix(&t.object("")).unwrap().to_owned();
            let file = name.rsplit('/').next().unwrap();
            let wanted = match case {
                "manifest" => file.ends_with(".avro") && !file.starts_with("snap-"),
                "data" => file == "0.parquet",
                _ => file.ends_with(".parquet") && new.contains(&name),
            };
            if !wanted {
                continue;
            }
            moved += 1;
            let bytes = t.s3.get(&object).unwrap();
            t.s3.put(&format!("{}/{name}", &other["s3://".len()..]), bytes);
            for avro in t.s3.objects() {
                if avro.ends_with(".avro") {
                    let bytes = t.s3.get(&avro).unwrap();
                    let from = format!("{}/{name}", t.url);
                    let to = format!("{other}/{name}");
                    t.s3.put(&avro, replaced(&bytes, &from, &to));
                }
            }
        }
        assert!(moved > 0, "{case}: no such file");
        t.s3.clear_seen();
        let e = load(&t.session(&[]), &t.url).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{case}: {e}");
        assert!(!e.to_string().contains(&other), "{case}: {e}");
        let prefix = &other["s3://".len()..];
        assert!(
            t.s3.seen().iter().all(|r| !r.object.starts_with(prefix)),
            "{case}"
        );
    }
}

#[test]
fn a_table_that_would_write_outside_its_prefix_is_refused_before_the_first_byte() {
    let url = remote().url;
    for key in [
        "write.data.path",
        "write.folder-storage.path",
        "write.object-storage.path",
        "write.metadata.path",
    ] {
        for place in outside(&url) {
            let t = remote();
            let place = place.replace(&url, &t.url);
            t.edit(|json| json["properties"][key] = place.clone().into());
            t.s3.clear_seen();
            let e = refused_write(&t, &t.writer());
            assert!(!e.to_string().contains("elsewhere"), "{key}: {e}");
            let sent = t.s3.seen();
            assert!(
                sent.iter()
                    .all(|r| matches!(r.method.as_str(), "GET" | "HEAD")),
                "{key} {place}: {sent:?}"
            );
        }
    }
}

/// A table whose metadata says it is elsewhere, as a copied one does, is not written.
#[test]
fn a_table_that_says_it_is_elsewhere_is_not_written() {
    let url = remote().url;
    for place in outside(&url) {
        let t = remote();
        let place = place.replace(&url, &t.url);
        t.edit(|json| json["location"] = place.clone().into());
        t.s3.clear_seen();
        let e = refused_write(&t, &t.writer());
        assert!(!e.to_string().contains("elsewhere"), "{place}: {e}");
        assert!(t.s3.seen().iter().all(|r| r.method != "PUT"), "{place}");
    }
}

#[test]
fn a_url_with_a_way_out_is_refused_before_a_request() {
    let t = remote();
    let s = t.writer();
    for path in [
        format!("{}/../t", t.url),
        format!("{}/%2e%2e/t", t.url),
        format!("{}/x%2F..", t.url),
        t.url.replace("/t", "//t"),
    ] {
        for e in [
            load(&s, &path).unwrap_err(),
            save(&s, ROW, &path, "append").unwrap_err(),
        ] {
            assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{path}: {e}");
        }
    }
    assert!(t.s3.seen().is_empty(), "{:?}", t.s3.seen());
}

#[test]
fn metadata_over_the_limit_is_not_read() {
    let t = remote();
    let s = t.session(&[("krishiv.catalog.maxMetadataBytes", "100")]);
    let e = load(&s, &t.url).unwrap_err();
    assert!(
        e.to_string().contains("krishiv.catalog.maxMetadataBytes"),
        "{e}"
    );
    let v1 = t.metadata(V1);
    let seen = t.s3.seen();
    assert!(!seen.iter().any(|r| r.method == "GET" && r.object == v1));
}

/// Without the grant, a table and a missing one answer the same, and the store is not asked. With it, a missing one
/// is not found.
#[test]
fn a_denied_url_does_not_tell_whether_a_table_is_there() {
    let t = remote();
    let missing = format!("{}-none", t.url);
    let setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(IcebergHadoopFactory));
    let mut runtime = EngineRuntime::builder().catalogs(setup);
    for (k, v) in t.config() {
        runtime = runtime.config(k, v);
    }
    let s = Session::builder()
        .runtime(runtime.config(WRITES, "true").build().unwrap())
        .access_policy(Arc::new(NoPaths(Privilege::Modify)))
        .build()
        .unwrap();
    let text = |path: &str| {
        let e = save_with(&s, ROW, path, "append", &[]).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{e}");
        e.to_string().replace(path, "<path>")
    };
    assert_eq!(text(&t.url), text(&missing));
    assert!(t.s3.seen().is_empty(), "{:?}", t.s3.seen());

    let e = load(&t.session(&[]), &missing).unwrap_err();
    assert_eq!(class(&e), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
}
