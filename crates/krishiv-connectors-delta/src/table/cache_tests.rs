// SPDX-License-Identifier: Apache-2.0
//! The snapshot cache ([`SnapshotCache`]) and the table's name in errors, on the oracle table
//! `session-appends` (three commits; the last one is put back while the cache holds the second)
//! and on delta-spark's session probes (`SESSION.json`).

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_io::StoreId;
use serde_json::Value;

use super::oracle_tests::{Env, copy_dir, fixtures};
use super::*;

const LAST: &str = "_delta_log/00000000000000000002";

/// `session-appends` without its last commit, which is kept aside in the table directory's parent.
fn two_commits() -> Env {
    let env = Env::fixture("session-appends");
    for ext in ["json", "crc"] {
        let from = env.dir.join(format!("{LAST}.{ext}"));
        std::fs::rename(&from, env.dir.with_extension(ext)).unwrap();
    }
    env
}

/// Puts the last commit back.
fn commit_last(env: &Env) {
    for ext in ["crc", "json"] {
        std::fs::rename(
            env.dir.with_extension(ext),
            env.dir.join(format!("{LAST}.{ext}")),
        )
        .unwrap();
    }
}

fn key(env: &Env, credential: &str) -> CacheKey {
    CacheKey {
        root: env.engine.table_root().as_str().to_owned(),
        store: StoreId::new("file"),
        credential: credential.to_owned(),
    }
}

/// A configuration with `krishiv.optimizer.metadataAnswers` = `mode`.
fn answers(mode: &str) -> Config {
    let mut config = Config::new();
    config
        .set("krishiv.optimizer.metadataAnswers", mode)
        .unwrap();
    config
}

fn open_cached(env: &Env, cache: &Arc<SnapshotCache>, key: CacheKey) -> DeltaTable {
    open_cached_with(env, cache, key, &answers("all"))
}

fn open_cached_with(
    env: &Env,
    cache: &Arc<SnapshotCache>,
    key: CacheKey,
    config: &Config,
) -> DeltaTable {
    let options = OpenOptions {
        cache: Some((Arc::clone(cache), key)),
        ..OpenOptions::default()
    };
    env.block_on(DeltaTable::open_with(env.engine.clone(), options, config))
        .unwrap()
}

#[test]
fn a_cached_snapshot_is_brought_up_to_date() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(4));
    let first = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!((first.version(), cache.hits(), cache.misses()), (1, 0, 1));
    // Unchanged: the cached listing is reused, no new listing.
    let again = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!((again.version(), cache.hits()), (1, 1));
    assert!(Arc::ptr_eq(&first.inner.units, &again.inner.units));
    // A commit lands: the next open sees it, and the cache now holds it.
    commit_last(&env);
    let newer = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(
        (newer.version(), newer.units().len(), cache.hits()),
        (2, 2, 2)
    );
    assert_eq!(cache.cached_version(&key(&env, "alice")), Some(2));
    // The table opened before the commit still reads its own version.
    assert_eq!((first.version(), first.units().len()), (1, 1));
}

#[test]
fn another_credential_misses() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(4));
    open_cached(&env, &cache, key(&env, "alice"));
    open_cached(&env, &cache, key(&env, "bob"));
    assert_eq!((cache.hits(), cache.misses(), cache.len()), (0, 2, 2));
    let mut other_store = key(&env, "alice");
    other_store.store = StoreId::new("file#cfg:1");
    open_cached(&env, &cache, other_store);
    assert_eq!(cache.misses(), 3);
}

#[test]
fn the_cache_is_bounded_and_time_travel_bypasses_it() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(1));
    open_cached(&env, &cache, key(&env, "alice"));
    open_cached(&env, &cache, key(&env, "bob"));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.cached_version(&key(&env, "alice")), None);
    let options = OpenOptions {
        version: Some(0),
        cache: Some((Arc::clone(&cache), key(&env, "carol"))),
        ..OpenOptions::default()
    };
    let old = env
        .block_on(DeltaTable::open_with(
            env.engine.clone(),
            options,
            &Config::new(),
        ))
        .unwrap();
    assert_eq!(old.version(), 0);
    assert_eq!((cache.hits(), cache.misses(), cache.len()), (0, 2, 1));
}

fn try_open_cached(
    env: &Env,
    cache: &Arc<SnapshotCache>,
    key: CacheKey,
) -> Result<DeltaTable, KrishivError> {
    let options = OpenOptions {
        cache: Some((Arc::clone(cache), key)),
        ..OpenOptions::default()
    };
    env.block_on(DeltaTable::open_with(
        env.engine.clone(),
        options,
        &Config::new(),
    ))
}

/// The table at `env`'s root replaced by the oracle table `name` (same path, a new log).
fn recreate(env: &Env, name: &str) {
    std::fs::remove_dir_all(&env.dir).unwrap();
    copy_dir(&fixtures().join(name), &env.dir);
}

/// A table removed after a cached open is not served from the cache: the path holds no Delta
/// table now, and the entry is dropped.
#[test]
fn a_removed_table_is_not_served_from_the_cache() {
    let env = Env::fixture("session-appends");
    let cache = Arc::new(SnapshotCache::new(4));
    let first = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(first.version(), 2);
    std::fs::remove_dir_all(env.dir.join("_delta_log")).unwrap();
    let fresh = env.open().map(|t| t.version());
    let e = try_open_cached(&env, &cache, key(&env, "alice")).map(|t| t.version());
    assert!(fresh.is_err(), "{fresh:?}");
    // The same outcome as an uncached open, never the old snapshot.
    assert_eq!(
        e.as_ref().unwrap_err().error_class(),
        fresh.as_ref().unwrap_err().error_class(),
    );
    assert_eq!(cache.cached_version(&key(&env, "alice")), None);
}

/// A table recreated at the same path with fewer commits reads as the new table, not as the
/// kernel's "older than the cached snapshot" error, and its entry is replaced.
#[test]
fn a_table_recreated_with_fewer_commits_reads_the_new_one() {
    let env = Env::fixture("session-appends");
    let cache = Arc::new(SnapshotCache::new(4));
    assert_eq!(open_cached(&env, &cache, key(&env, "alice")).version(), 2);
    recreate(&env, "partitioned");
    let want = env.open().unwrap();
    let got = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(got.version(), want.version());
    assert_eq!(got.schema(), want.schema());
    assert_eq!(got.units().len(), want.units().len());
    assert_eq!(
        cache.cached_version(&key(&env, "alice")),
        Some(want.version())
    );
}

/// A table recreated with as many commits: the cached last commit no longer matches (its
/// modification time moved), so the listing is read again rather than reused.
#[test]
fn a_rewritten_last_commit_is_read_again() {
    let env = Env::fixture("session-appends");
    let cache = Arc::new(SnapshotCache::new(4));
    let first = open_cached(&env, &cache, key(&env, "alice"));
    recreate(&env, "session-appends");
    let last = std::fs::File::options()
        .write(true)
        .open(env.dir.join(format!("{LAST}.json")))
        .unwrap();
    last.set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(3_600))
        .unwrap();
    let again = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(again.version(), 2);
    assert!(!Arc::ptr_eq(&first.inner.units, &again.inner.units));
    // Unchanged since: the listing is reused.
    let third = open_cached(&env, &cache, key(&env, "alice"));
    assert!(Arc::ptr_eq(&again.inner.units, &third.inner.units));
}

/// A cached entry whose refresh fails is dropped, so the table reads again once it is fixed.
#[test]
fn a_cached_entry_whose_refresh_fails_is_dropped() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(4));
    assert_eq!(open_cached(&env, &cache, key(&env, "alice")).version(), 1);
    // A broken next commit: the refresh from the cached snapshot fails, and so does a fresh build.
    std::fs::write(env.dir.join(format!("{LAST}.json")), "{not json\n").unwrap();
    assert!(try_open_cached(&env, &cache, key(&env, "alice")).is_err());
    assert_eq!(cache.cached_version(&key(&env, "alice")), None);
    std::fs::remove_file(env.dir.join(format!("{LAST}.json"))).unwrap();
    commit_last(&env);
    assert_eq!(open_cached(&env, &cache, key(&env, "alice")).version(), 2);
}

/// The cache is bounded by its estimated bytes: a second table that does not fit beside the
/// first pushes it out.
#[test]
fn the_cache_is_bounded_by_bytes() {
    let env = two_commits();
    let table = open_cached(&env, &Arc::new(SnapshotCache::new(1)), key(&env, "alice"));
    let listing = listing_bytes(table.units());
    let summary = table.inner.summary.as_ref().unwrap().bytes();
    assert!(listing > 0 && summary > 0);
    let one = cache::ENTRY_BYTES + listing + summary;
    let cache = Arc::new(SnapshotCache::bounded(8, one + one / 2));
    open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(cache.bytes(), one);
    open_cached(&env, &cache, key(&env, "bob"));
    assert_eq!((cache.len(), cache.bytes()), (1, one));
    assert_eq!(cache.cached_version(&key(&env, "alice")), None);
    assert_eq!(cache.cached_version(&key(&env, "bob")), Some(1));
}

/// Only a listing made with `metadataAnswers` = `all` has a summary of the statistics: the first
/// query under it lists the files again, and later ones under any value reuse that listing.
#[test]
fn a_listing_without_a_summary_is_made_again_for_one() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(4));
    let first = open_cached_with(&env, &cache, key(&env, "alice"), &answers("off"));
    assert!(first.inner.summary.is_none());
    let default = open_cached_with(&env, &cache, key(&env, "alice"), &Config::new());
    assert!(default.inner.summary.is_none());
    assert!(Arc::ptr_eq(&first.inner.units, &default.inner.units));
    let second = open_cached(&env, &cache, key(&env, "alice"));
    assert!(second.inner.summary.is_some());
    assert!(!Arc::ptr_eq(&first.inner.units, &second.inner.units));
    for config in [&answers("off"), &Config::new()] {
        let t = open_cached_with(&env, &cache, key(&env, "alice"), config);
        assert!(Arc::ptr_eq(&second.inner.units, &t.inner.units));
    }
    // A commit brings a new listing, and a new summary with it.
    commit_last(&env);
    let newer = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(newer.version(), 2);
    let (old, new) = (second.inner.summary.as_ref(), newer.inner.summary.as_ref());
    assert!(!Arc::ptr_eq(old.unwrap(), new.unwrap()));
}

/// A table whose listing alone exceeds the bound keeps only its snapshot: the next query
/// starts from it and lists the files again.
#[test]
fn a_listing_over_the_bound_is_not_kept() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::bounded(8, cache::ENTRY_BYTES + 1));
    let first = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!(cache.cached_version(&key(&env, "alice")), Some(1));
    assert!(!cache.keeps_listing(&key(&env, "alice")));
    assert_eq!(cache.bytes(), cache::ENTRY_BYTES);
    let again = open_cached(&env, &cache, key(&env, "alice"));
    assert_eq!((again.version(), cache.hits()), (1, 1));
    assert!(!Arc::ptr_eq(&first.inner.units, &again.inner.units));
    assert_eq!(again.units().len(), first.units().len());
    // Nothing fits under a bound below one snapshot.
    let tiny = Arc::new(SnapshotCache::bounded(8, 1));
    open_cached(&env, &tiny, key(&env, "alice"));
    assert!(tiny.is_empty());
}

#[test]
fn hadoop_paths() {
    let url = |s: &str| url::Url::parse(s).unwrap();
    assert_eq!(hadoop_path(&url("file:///a/b/")), "file:/a/b");
    assert_eq!(hadoop_path(&url("file:///a/b%20c/")), "file:/a/b c");
    assert_eq!(hadoop_path(&url("file:///")), "file:/");
    // A Windows root in Hadoop's form on every platform; a stray `%` stays.
    assert_eq!(hadoop_path(&url("file:///C:/x/t/")), "file:/C:/x/t");
    assert_eq!(hadoop_path(&url("file:///a/%C3%A9%2/")), "file:/a/\u{e9}%2");
    assert_eq!(hadoop_path(&url("s3://bucket/k/t/")), "s3://bucket/k/t");
}

/// `text` with each `%XX` escape decoded (UTF-8), as Hadoop's `Path` shows a URL path.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| char::from(b).to_digit(16);
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(h), Some(l)) = (hex(bytes[i + 1]), hex(bytes[i + 2]))
        {
            out.push(u8::try_from(h * 16 + l).unwrap_or(b'?'));
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// `text` with the table directory `dir` as `<path>`, in each form a message can hold it: the
/// path of its URL as written and canonical (on Windows `/C:/Users/RUNNER~1/...` and the long
/// name `/C:/Users/runneradmin/...` a listing returns), the native text, and the
/// percent-decoded URL path Hadoop shows.
fn masked(text: &str, dir: &std::path::Path) -> String {
    let url_path = |p: &std::path::Path| {
        url::Url::from_directory_path(p)
            .map(|u| u.path().trim_end_matches('/').to_owned())
            .unwrap_or_default()
    };
    let canonical = dir.canonicalize().unwrap();
    let mut out = text.to_owned();
    // `hadoop_path` names a table by its percent-decoded URL path (`/C:/Users/Jane Doe/..` on Windows).
    let decoded = |p: &std::path::Path| percent_decode(&url_path(p));
    for form in [
        url_path(&canonical),
        url_path(dir),
        decoded(&canonical),
        decoded(dir),
        dir.to_string_lossy().into_owned(),
    ] {
        if !form.is_empty() {
            out = out.replace(&form, "<path>");
        }
    }
    out
}

fn session_probe(name: &str) -> Value {
    let all: Value =
        serde_json::from_slice(&std::fs::read(fixtures().join("SESSION.json")).unwrap()).unwrap();
    all[name]["error"].clone()
}

/// `session-appends` with the probe's unknown reader feature added by a new commit.
fn refused() -> Env {
    let env = two_commits();
    std::fs::write(
        env.dir.join("_delta_log/00000000000000000002.json"),
        r#"{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["krishivProbeFeature"],"writerFeatures":["krishivProbeFeature"]}}
"#,
    )
    .unwrap();
    env
}

fn table_name_or_path(e: &KrishivError) -> String {
    e.message_parameters()
        .iter()
        .find(|(k, _)| *k == "tableNameOrPath")
        .map(|(_, v)| v.clone())
        .unwrap()
}

#[test]
fn a_refused_table_is_named_as_delta_spark_names_it() {
    let env = refused();
    // By path: the Hadoop form, also when the path was written with a trailing slash.
    let e = env.open().unwrap_err();
    let want = session_probe("refused_path_sql");
    assert_eq!(e.error_class().name(), want["condition"].as_str().unwrap());
    assert_eq!(
        masked(&table_name_or_path(&e), &env.dir),
        want["parameters"]["tableNameOrPath"].as_str().unwrap()
    );
    assert_eq!(
        session_probe("refused_path_trailing_slash")["parameters"]["tableNameOrPath"],
        want["parameters"]["tableNameOrPath"]
    );
    // A catalog table: its `namespace.table`, as the session passes it.
    let options = OpenOptions {
        name: Some("default.refused".to_owned()),
        ..OpenOptions::default()
    };
    let e = env
        .block_on(DeltaTable::open_with(
            env.engine.clone(),
            options,
            &Config::new(),
        ))
        .unwrap_err();
    let want = session_probe("refused_catalog_table");
    assert_eq!(e.error_class().name(), want["condition"].as_str().unwrap());
    assert_eq!(e.sql_state(), want["sqlstate"].as_str());
    assert_eq!(
        table_name_or_path(&e),
        want["parameters"]["tableNameOrPath"].as_str().unwrap()
    );
}

#[test]
fn the_delta_log_is_found_or_not() {
    let env = two_commits();
    assert!(env.block_on(has_delta_log(&env.engine)).unwrap());
    let empty = Env::empty();
    assert!(!empty.block_on(has_delta_log(&empty.engine)).unwrap());
}

/// R1-Q-1: delta-spark's path check: a root that is not there is `PATH_NOT_FOUND`, one with no log is
/// `DELTA_TABLE_NOT_FOUND` named `` delta.`<path>` ``, never `INTERNAL_ERROR`.
#[test]
fn a_missing_or_logless_root_is_a_path_or_table_error() {
    let empty = Env::empty();
    let Err(e) = empty.open() else {
        panic!("no commit in the log: the open succeeded");
    };
    assert_eq!(e.error_class().name(), "DELTA_TABLE_NOT_FOUND", "{e}");
    assert!(e.to_string().contains("delta.`file:"), "{e}");
    std::fs::write(empty.dir.join("part-0.parquet"), b"x").unwrap();
    let Err(e) = empty.open() else {
        panic!("a Parquet directory: the open succeeded");
    };
    assert_eq!(e.error_class().name(), "DELTA_TABLE_NOT_FOUND", "{e}");
    let missing = Env::at(empty.dir.join("missing"));
    let Err(e) = missing.open() else {
        panic!("no directory: the open succeeded");
    };
    assert_eq!(e.error_class().name(), "PATH_NOT_FOUND", "{e}");
    assert!(e.to_string().contains("file:"), "{e}");
}

#[test]
fn a_root_holds_files_or_not() {
    let empty = Env::empty();
    assert!(
        !empty.block_on(root_holds_files(&empty.engine)).unwrap(),
        "an empty log directory is no file"
    );
    std::fs::write(empty.dir.join("part-0.parquet"), b"x").unwrap();
    assert!(empty.block_on(root_holds_files(&empty.engine)).unwrap());
    let missing = Env::at(empty.dir.join("missing"));
    assert!(!missing.block_on(root_holds_files(&missing.engine)).unwrap());
}

#[test]
fn a_corrupt_commit_is_a_failed_read_of_that_file() {
    let env = two_commits();
    let commit = env.dir.join("_delta_log/00000000000000000001.json");
    std::fs::write(&commit, "{not json\n").unwrap();
    for entry in std::fs::read_dir(env.dir.join("_delta_log")).unwrap() {
        let p = entry.unwrap().path();
        if p.extension().is_some_and(|e| e == "crc") {
            std::fs::remove_file(p).unwrap();
        }
    }
    let e = env.open().unwrap_err();
    let want = &session_probe("corrupt_commit");
    assert_eq!(
        e.error_class().name(),
        want["condition"].as_str().unwrap(),
        "{e}"
    );
    assert_eq!(e.sql_state(), want["sqlstate"].as_str());
    let path = e
        .message_parameters()
        .iter()
        .find(|(k, _)| *k == "path")
        .map(|(_, v)| v.clone())
        .unwrap();
    assert_eq!(
        masked(&path, &env.dir),
        want["parameters"]["path"].as_str().unwrap()
    );
}

/// A query that found an entry stale drops only that entry: a newer one another query stored
/// meanwhile stays (re-review N2), and its hit is counted as a miss (N7).
#[test]
fn a_stale_drop_keeps_a_newer_entry() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::new(4));
    assert_eq!(open_cached(&env, &cache, key(&env, "alice")).version(), 1);
    let seen = cache.lookup(&key(&env, "alice")).unwrap();
    commit_last(&env);
    assert_eq!(open_cached(&env, &cache, key(&env, "alice")).version(), 2);
    let counts = (cache.hits(), cache.misses());
    cache.invalidate_if(&key(&env, "alice"), seen.snapshot.version(), seen.last);
    assert_eq!(cache.cached_version(&key(&env, "alice")), Some(2));
    // The stale hit is counted as a miss (re-review N7).
    assert_eq!((cache.hits(), cache.misses()), (counts.0 - 1, counts.1 + 1));
    let now = cache.lookup(&key(&env, "alice")).unwrap();
    cache.invalidate_if(&key(&env, "alice"), now.snapshot.version(), now.last);
    assert_eq!(cache.cached_version(&key(&env, "alice")), None);
}

/// `invalidate` drops one key, `invalidate_root` every key of a root; a store never replaces a
/// newer entry of its key with an older snapshot; the default and configured caches start empty.
#[test]
fn invalidation_and_stores_keep_the_newest_entry() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::default());
    assert!(cache.is_empty());
    let configured = SnapshotCache::from_config(&Config::new());
    assert!(configured.is_empty());
    let mine = key(&env, "me");
    let theirs = key(&env, "them");
    open_cached(&env, &cache, mine.clone());
    open_cached(&env, &cache, theirs.clone());
    assert_eq!(cache.len(), 2);
    cache.invalidate(&mine);
    assert_eq!(cache.len(), 1);
    assert!(cache.lookup(&mine).is_none());
    // A newer snapshot cached for `theirs`, then the older one offered again: the newer stays.
    let older = cache.lookup(&theirs).unwrap();
    commit_last(&env);
    open_cached(&env, &cache, theirs.clone());
    assert_eq!(cache.lookup(&theirs).unwrap().snapshot.version(), 2);
    cache.store(theirs.clone(), older);
    assert_eq!(cache.lookup(&theirs).unwrap().snapshot.version(), 2);
    cache.invalidate_root(&theirs.root);
    assert!(cache.is_empty());
}

/// The table's partition columns come from the log's `metaData.partitionColumns`.
#[test]
fn partition_columns_come_from_the_log() {
    let env = two_commits();
    let cache = Arc::new(SnapshotCache::default());
    let table = open_cached(&env, &cache, key(&env, "me"));
    let declared: Vec<String> = serde_json::from_str::<Value>(
        std::fs::read_to_string(env.dir.join("_delta_log/00000000000000000000.json"))
            .unwrap()
            .lines()
            .find(|l| l.contains("\"metaData\""))
            .unwrap(),
    )
    .unwrap()["metaData"]["partitionColumns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    assert_eq!(table.partition_columns(), declared);
}
