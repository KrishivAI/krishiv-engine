// SPDX-License-Identifier: Apache-2.0
//! `VACUUM` core tests: delta-spark's delete-set rules on synthetic listings, independence from
//! the listing order (a reordering adapter between the listing and the comparison), path forms,
//! and the valid set replayed from hand-written logs and from the oracle tables' checkpoints
//! (classic, multi-part, V2 with a sidecar, deletion vectors), checked against the kernel's scan.

use std::path::Path as FsPath;

use delta_kernel::Snapshot;
use krishiv_common::error::ErrorClass;
use object_store::path::Path;
use url::Url;

use super::*;
use crate::engine::paths::TableRoot;
use crate::engine::tests::Fixture;

fn p(s: &str) -> Path {
    Path::from(s)
}

fn file(path: &str, modified_ms: i64, size: u64) -> ListedEntry {
    ListedEntry {
        path: p(path),
        is_dir: false,
        modified_ms,
        size,
    }
}

fn dir(path: &str, modified_ms: i64) -> ListedEntry {
    ListedEntry {
        path: p(path),
        is_dir: true,
        modified_ms,
        size: 0,
    }
}

fn valid(files: &[&str]) -> ValidSet {
    let mut v = ValidSet::default();
    for f in files {
        v.insert_file(p(f));
    }
    v
}

fn names(set: &DeleteSet) -> Vec<String> {
    set.entries.iter().map(|e| e.path.to_string()).collect()
}

const CUT: i64 = 1_000;

/// A table root with old and new files, live and dead, and the directory shapes of §3.1 item 8.
fn listing() -> Vec<ListedEntry> {
    vec![
        // Root files: one live, one untracked old, one untracked new.
        file("live.parquet", 10, 100),
        file("old.parquet", 10, 7),
        file("new.parquet", 5_000, 9),
        // A partition holding a live file and an untracked old one.
        dir("p=a", 10),
        file("p=a/live.parquet", 10, 100),
        file("p=a/old.parquet", 10, 11),
        // A partition emptied of live files: its old file goes, the directory stays (count 2).
        dir("p=b", 10),
        file("p=b/gone.parquet", 10, 13),
        // A directory holding only an untracked new file: tried (count 1), not empty.
        dir("p=c", 10),
        file("p=c/new.parquet", 5_000, 17),
        // An empty directory, and one holding only an empty sub-directory.
        dir("empty", 10),
        dir("a", 10),
        dir("a/b", 10),
        // Hidden: the log, a dot file, an underscore directory with an old file in it.
        dir("_delta_log", 10),
        file("_delta_log/00000000000000000000.json", 10, 1),
        file(".hidden.crc", 10, 1),
        dir("_tmp", 10),
        file("_tmp/old.parquet", 10, 1),
        // Not hidden: `_delta_index*`, `_change_data*`.
        dir("_delta_index", 10),
        file("_delta_index/old.idx", 10, 19),
        dir("_change_data", 10),
        file("_change_data/cdc.parquet", 10, 23),
    ]
}

fn table_valid() -> ValidSet {
    valid(&["live.parquet", "p=a/live.parquet"])
}

#[test]
fn delete_set_follows_delta_spark_grouping() {
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let set = delete_set(listing(), &hidden, CUT, &table_valid());
    assert_eq!(
        names(&set),
        [
            // Files, by path.
            "_change_data/cdc.parquet",
            "_delta_index/old.idx",
            "old.parquet",
            "p=a/old.parquet",
            "p=b/gone.parquet",
            // Directories, deepest first: `a/b` before `a` (removed in the same run).
            "a/b",
            "a",
            "empty",
            "p=c",
        ]
    );
    assert_eq!(set.size, 23 + 19 + 7 + 11 + 13);
    // Listed directories after the hidden filter (`p=a`, `p=b`, `p=c`, `empty`, `a`, `a/b`,
    // `_delta_index`, `_change_data`) plus the root.
    assert_eq!(set.directories, 9);
    assert!(
        set.entries
            .iter()
            .all(|e| e.is_dir == !e.path.as_ref().contains('.'))
    );
}

#[test]
fn a_directory_with_a_valid_file_below_is_kept_whatever_its_time() {
    // `p=d` holds only a live file newer than the cut: the file is not a candidate, but the
    // valid set holds its parent, so the directory is not tried.
    let listing = vec![dir("p=d", 10), file("p=d/live.parquet", 5_000, 1)];
    let set = delete_set(
        listing,
        &HiddenNames::default(),
        CUT,
        &valid(&["p=d/live.parquet"]),
    );
    assert!(set.entries.is_empty(), "{set:?}");
}

#[test]
fn the_cut_is_strict() {
    let listing = vec![
        file("at.parquet", CUT, 1),
        file("before.parquet", CUT - 1, 1),
    ];
    let set = delete_set(listing, &HiddenNames::default(), CUT, &ValidSet::default());
    assert_eq!(names(&set), ["before.parquet"]);
}

#[test]
fn hidden_names_as_delta_spark() {
    let h = HiddenNames::new(&["_p".to_owned(), "q".to_owned()], false);
    for name in ["_delta_log", "_tmp", ".x", "_", "."] {
        assert!(h.is_hidden(name), "{name}");
    }
    for name in [
        "_delta_index",
        "_delta_index_x",
        "_change_data",
        "_p=1",
        "q=_1",
        "metadata",
        "x_",
    ] {
        assert!(!h.is_hidden(name), "{name}");
    }
    // `_q=` is not a partition directory of `q`.
    assert!(h.is_hidden("_q=1"));
    let iceberg = HiddenNames::new(&[], true);
    assert!(iceberg.is_hidden("metadata"));
    assert!(!iceberg.is_hidden("metadata2"));
    assert!(!h.admits(&p("ok/_tmp/x")));
    assert!(h.admits(&p("_p=1/x")));
}

#[test]
fn parents_are_every_directory_below_the_root() {
    let got: Vec<String> = parents(&p("a/b/c.parquet"))
        .map(|x| x.to_string())
        .collect();
    assert_eq!(got, ["a", "a/b"]);
    assert_eq!(parents(&p("c.parquet")).count(), 0);
}

/// A deterministic permutation of `items` from `seed` (xorshift; no `rand` in the crate).
pub(super) fn shuffled<T>(mut items: Vec<T>, seed: u64) -> Vec<T> {
    let mut x = seed.max(1);
    for i in (1..items.len()).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let j = usize::try_from(x % (i as u64 + 1)).unwrap();
        items.swap(i, j);
    }
    items
}

/// The reordering adapter of design §3.2: it sits between the listing and the comparison.
#[derive(Clone, Copy, Debug)]
enum Reorder {
    AsListed,
    Reversed,
    Shuffled(u64),
    /// One key listed a second time, older and with another length (the newest is kept).
    OneKeyTwice,
}

fn reorder(listing: Vec<ListedEntry>, how: Reorder) -> Vec<ListedEntry> {
    match how {
        Reorder::AsListed => listing,
        Reorder::Reversed => listing.into_iter().rev().collect(),
        Reorder::Shuffled(seed) => shuffled(listing, seed),
        Reorder::OneKeyTwice => {
            let mut out = listing;
            let mut stale = file("p=a/old.parquet", 5, 999);
            out.insert(0, stale.clone());
            stale.modified_ms = 1;
            out.push(stale);
            out
        }
    }
}

#[test]
fn listing_order_does_not_change_the_delete_set() {
    let hidden = HiddenNames::new(&["p".to_owned()], false);
    let want = delete_set(listing(), &hidden, CUT, &table_valid());
    let mut orders = vec![Reorder::AsListed, Reorder::Reversed, Reorder::OneKeyTwice];
    orders.extend((1..=20).map(Reorder::Shuffled));
    for how in orders {
        let got = delete_set(reorder(listing(), how), &hidden, CUT, &table_valid());
        assert_eq!(got, want, "{how:?}");
    }
}

#[test]
fn a_twice_listed_path_keeps_its_newest_entry() {
    // The newest copy is past the cut, so the file is kept although an older copy is not.
    let listing = vec![file("x.parquet", 10, 1), file("x.parquet", 5_000, 2)];
    for l in [listing.clone(), listing.into_iter().rev().collect()] {
        let set = delete_set(l, &HiddenNames::default(), CUT, &ValidSet::default());
        assert!(set.entries.is_empty(), "{set:?}");
        assert_eq!(set.listed, 1);
    }
}

fn root(url: &str) -> TableRoot {
    TableRoot::new(Url::parse(url).unwrap())
}

#[test]
fn log_paths_become_decoded_root_relative_paths() {
    let r = root("file:///data/t/");
    let rel = |raw: &str| relative_path(&r, raw).unwrap().map(|x| x.to_string());
    assert_eq!(rel("p=a/x.parquet").as_deref(), Some("p=a/x.parquet"));
    // URI-encoded characters decode: space, `%`, `:`, `+`, non-ASCII.
    assert_eq!(rel("p=a%20b/x.parquet").as_deref(), Some("p=a b/x.parquet"));
    assert_eq!(
        rel("p=a%253Ab/x.parquet").as_deref(),
        Some("p=a%3Ab/x.parquet")
    );
    assert_eq!(rel("p=a%3Ab/x.parquet").as_deref(), Some("p=a:b/x.parquet"));
    assert_eq!(rel("p=a+b/x.parquet").as_deref(), Some("p=a+b/x.parquet"));
    assert_eq!(rel("p=%C3%A9/x.parquet").as_deref(), Some("p=é/x.parquet"));
    // Absolute inside the root; outside it (another directory, `..`, another store).
    assert_eq!(
        rel("file:///data/t/abs.parquet").as_deref(),
        Some("abs.parquet")
    );
    assert_eq!(
        rel("file:/data/t/p=a/abs.parquet").as_deref(),
        Some("p=a/abs.parquet")
    );
    assert_eq!(rel("file:///data/other/x.parquet"), None);
    assert_eq!(rel("file:///data/t2/x.parquet"), None);
    assert_eq!(rel("../other/x.parquet"), None);
    assert_eq!(rel("file:///data/t/"), None);
    // An unreadable path stops the VACUUM.
    for raw in ["x.parquet?y", "x.parquet#y", "http://[::1/x"] {
        let err = relative_path(&r, raw).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivDeltaVacuumPathUnreadable,
            "{raw}"
        );
    }
    // The same characters, encoded or not, are the same path.
    let spelled = root("file:///data/p=1/t/");
    for raw in [
        "file:///data/p%3D1/t/x.parquet",
        "file:///data/p=1/%74/x.parquet",
    ] {
        let rel = relative_path(&spelled, raw).unwrap();
        assert_eq!(rel, Some(p("x.parquet")), "{raw}");
    }
    // Another store: whether the file is the table's own cannot be told, so the VACUUM stops.
    let other_store = |r: &TableRoot, raw: &str| {
        let err = relative_path(r, raw).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{raw}"
        );
    };
    other_store(&r, "s3://b/data/t/x.parquet");
    other_store(&r, "file://host/data/t/x.parquet");
    let s3 = root("s3://bucket/t");
    let rel = |raw: &str| relative_path(&s3, raw).unwrap().map(|x| x.to_string());
    assert_eq!(rel("s3://bucket/t/x.parquet").as_deref(), Some("x.parquet"));
    assert_eq!(
        rel("s3a://bucket/t/x.parquet").as_deref(),
        Some("x.parquet")
    );
    assert_eq!(
        rel("s3://bucket/%74/x.parquet").as_deref(),
        Some("x.parquet")
    );
    assert_eq!(rel("s3a://bucket/t2/x.parquet"), None);
    assert_eq!(rel("x%20y.parquet").as_deref(), Some("x y.parquet"));
    other_store(&s3, "s3://other/t/x.parquet");
    other_store(&s3, "gs://bucket/t/x.parquet");
    let abfss = root("abfss://c@acct.dfs.core.windows.net/t");
    let raw = "abfs://c@acct.dfs.core.windows.net/t/x.parquet";
    assert_eq!(relative_path(&abfss, raw).unwrap(), Some(p("x.parquet")));
    // `az://c` names no account, so it may be another one's container.
    other_store(&abfss, "az://c/t/x.parquet");
}

pub(super) const META: &str = concat!(
    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
    "\n",
    r#"{"metaData":{"id":"6f3e4f0a-1111-2222-3333-444455556666","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"p\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":["p"],"configuration":{},"createdTime":1700000000000}}"#,
    "\n",
);

pub(super) fn add(path: &str, dv: Option<&str>) -> String {
    let dv = dv.map_or(String::new(), |d| {
        format!(r#","deletionVector":{{"storageType":"u","pathOrInlineDv":"{d}","offset":1,"sizeInBytes":10,"cardinality":1}}"#)
    });
    format!(
        r#"{{"add":{{"path":"{path}","partitionValues":{{}},"size":1,"modificationTime":1,"dataChange":true{dv}}}}}"#
    ) + "\n"
}

pub(super) fn remove(path: &str, at: Option<i64>) -> String {
    let at = at.map_or(String::new(), |t| format!(r#","deletionTimestamp":{t}"#));
    format!(r#"{{"remove":{{"path":"{path}","dataChange":true{at}}}}}"#) + "\n"
}

/// Delta PROTOCOL.md's example: prefix `ab` and the z85 id of
/// `d2c639aa-8816-431a-aaf6-d3fe2512ff61`.
pub(super) const DV_ID: &str = "ab^-aqEH.-t@S}K{vb[*k^";
pub(super) const DV_FILE: &str = "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin";

fn valid_of(f: &Fixture, cut_ms: i64) -> Result<ValidSet, krishiv_common::error::KrishivError> {
    let root = f.root.clone();
    f.run(move |e| {
        let snapshot = Snapshot::builder_for(root.as_str()).build(e).unwrap();
        valid_set(e, &snapshot, &Horizon::at(cut_ms), root.as_str())
    })
}

fn sorted(v: &ValidSet) -> Vec<String> {
    let mut out: Vec<String> = v.iter().map(ToString::to_string).collect();
    out.sort();
    out
}

#[test]
fn the_valid_set_replays_adds_and_tombstones() {
    let f = Fixture::new();
    let abs = f.url("p=c/abs.parquet");
    f.write("_delta_log/00000000000000000000.json", META);
    f.write(
        "_delta_log/00000000000000000001.json",
        &[
            add("p=a/old.parquet", None),
            add("p=b/kept.parquet", None),
            add("dv.parquet", Some(DV_ID)),
            add("back.parquet", None),
        ]
        .concat(),
    );
    f.write(
        "_delta_log/00000000000000000002.json",
        &[
            // Expired (before the cut), kept (at the cut: the cut is strict), no timestamp (0).
            remove("p=a/old.parquet", Some(2_999)),
            remove("p=b/kept.parquet", Some(3_000)),
            remove("never-added.parquet", None),
            remove("back.parquet", Some(1)),
            add(abs.as_str(), None),
            add("file:///elsewhere/out.parquet", None),
            add("p=a%20b/sp.parquet", None),
        ]
        .concat(),
    );
    // Re-added after an expired remove: live again.
    f.write(
        "_delta_log/00000000000000000003.json",
        &add("back.parquet", None),
    );
    let v = valid_of(&f, 3_000).unwrap();
    assert_eq!(
        sorted(&v),
        [
            DV_FILE,
            "back.parquet",
            "dv.parquet",
            "p=a b",
            "p=a b/sp.parquet",
            "p=b",
            "p=b/kept.parquet",
            "p=c",
            "p=c/abs.parquet",
        ]
    );
    // Live: dv, back, abs, out (outside the root: counted, protects nothing), sp.
    assert_eq!(v.live_files(), 5);
    assert_eq!(v.tombstones(), 1);
    // With an earlier cut every tombstone is kept.
    let all = valid_of(&f, 0).unwrap();
    assert!(all.contains(&p("p=a/old.parquet")) && all.contains(&p("never-added.parquet")));
    assert_eq!(all.tombstones(), 3);
    assert!(all.estimated_bytes() > 0 && !all.is_empty() && all.len() == 12);
}

#[test]
fn an_unknown_deletion_vector_storage_type_stops_the_vacuum() {
    let f = Fixture::new();
    f.write("_delta_log/00000000000000000000.json", META);
    f.write(
        "_delta_log/00000000000000000001.json",
        &add("x.parquet", Some("abc")).replace(r#""storageType":"u""#, r#""storageType":"z""#),
    );
    let err = valid_of(&f, 0).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError, "{err}");
}

#[cfg(unix)]
#[test]
fn a_log_path_the_disk_refuses_keeps_the_reason() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().canonicalize().unwrap();
    std::os::unix::fs::symlink(at.join("loop"), at.join("loop")).unwrap();
    let r = TableRoot::new(Url::from_directory_path(&at).unwrap());
    let err = relative_path(&r, "loop/x.parquet").unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::KrishivDeltaVacuumPathUnreadable
    );
    let text = err.to_string();
    assert!(
        text.contains("loop/x.parquet") && text.contains("too many links"),
        "{text}"
    );
}

pub(super) fn fixtures() -> std::path::PathBuf {
    FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/delta-4.4.1")
}

fn copy_dir(from: &FsPath, to: &FsPath) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The oracle table `name` in a fixture; with `checkpoint_only`, its commits before the
/// checkpoint removed, so the state can only come from the checkpoint (and its sidecars).
fn oracle(name: &str, checkpoint_only: bool) -> Fixture {
    let f = Fixture::new();
    copy_dir(&fixtures().join(name), &f.dir);
    if checkpoint_only {
        let last: serde_json::Value = serde_json::from_slice(
            &std::fs::read(f.dir.join("_delta_log/_last_checkpoint")).unwrap(),
        )
        .unwrap();
        for v in 0..last["version"].as_u64().unwrap() {
            std::fs::remove_file(f.dir.join(format!("_delta_log/{v:020}.json"))).unwrap();
            let _ = std::fs::remove_file(f.dir.join(format!("_delta_log/{v:020}.crc")));
        }
    }
    f
}

/// The live files of the kernel's scan.
fn kernel_live(f: &Fixture) -> Vec<String> {
    let root = f.root.clone();
    let mut paths = f.run(move |e| {
        let snapshot = Snapshot::builder_for(root.as_str()).build(e).unwrap();
        let scan = snapshot.scan_builder().build().unwrap();
        let mut out: Vec<String> = Vec::new();
        for m in scan.scan_metadata(e).unwrap() {
            out = m
                .unwrap()
                .visit_scan_files(out, |acc, file| acc.push(file.path))
                .unwrap();
        }
        out
    });
    paths.sort();
    paths
}

#[test]
fn the_replay_reads_every_checkpoint_form_and_agrees_with_the_kernel() {
    for (name, checkpoint_only) in [
        ("v1-checkpoint", true),
        ("v1-checkpoint", false),
        ("multipart-checkpoint", true),
        ("v2-checkpoint", true),
        ("deletion-vectors", false),
        ("partitioned", false),
    ] {
        let f = oracle(name, checkpoint_only);
        let live = kernel_live(&f);
        let v = valid_of(&f, i64::MAX).unwrap();
        assert_eq!(v.live_files(), live.len() as u64, "{name}");
        let root = TableRoot::new(f.root.clone());
        for raw in &live {
            // The log's path is URI-encoded; the decoded one is the file Spark wrote.
            let path = relative_path(&root, raw).unwrap().unwrap();
            assert!(v.contains(&path), "{name}: {raw}");
            assert!(f.dir.join(path.as_ref()).is_file(), "{name}: {path}");
        }
        // Nothing but the live files, their directories and their vectors once every tombstone
        // has expired: so the delete set of the table's own tree is exactly its dead files.
        assert_eq!(v.tombstones(), 0, "{name}");
    }
}

/// The files and directories under the fixture's root, as a listing adapter would give them.
fn walk(root: &FsPath) -> Vec<ListedEntry> {
    fn go(base: &FsPath, at: &FsPath, out: &mut Vec<ListedEntry>) {
        for entry in std::fs::read_dir(at).unwrap() {
            let entry = entry.unwrap();
            let rel = entry.path().strip_prefix(base).unwrap().to_owned();
            let path = Path::from_iter(rel.iter().map(|c| c.to_str().unwrap().to_owned()));
            let meta = entry.metadata().unwrap();
            out.push(ListedEntry {
                path,
                is_dir: meta.is_dir(),
                modified_ms: 0,
                size: if meta.is_dir() { 0 } else { meta.len() },
            });
            if meta.is_dir() {
                go(base, &entry.path(), out);
            }
        }
    }
    let mut out = Vec::new();
    go(root, root, &mut out);
    out
}

#[test]
fn a_tombstoned_deletion_vector_goes_once_its_remove_expires() {
    let f = oracle("deletion-vectors", false);
    let listing = walk(&f.dir);
    let hidden = HiddenNames::new(&[], false);
    // Every tombstone kept: nothing to delete but the fixture's own `EXPECTED.json`.
    let keep = valid_of(&f, 0).unwrap();
    let set = delete_set(listing.clone(), &hidden, 1, &keep);
    assert_eq!(names(&set), ["EXPECTED.json"]);
    // Every tombstone expired: the vector only the remove named goes too.
    let expired = valid_of(&f, i64::MAX).unwrap();
    let set = delete_set(listing, &hidden, 1, &expired);
    assert_eq!(
        names(&set),
        [
            "EXPECTED.json",
            "deletion_vector_4f030160-9a86-4637-b5dc-8e10ac9fd2b8.bin"
        ],
        "{set:?}"
    );
}

#[test]
fn a_missing_sidecar_fails_the_replay() {
    let f = oracle("v2-checkpoint", true);
    let sidecars = f.dir.join("_delta_log/_sidecars");
    for entry in std::fs::read_dir(&sidecars).unwrap() {
        std::fs::remove_file(entry.unwrap().path()).unwrap();
    }
    let err = valid_of(&f, 0).unwrap_err();
    assert!(err.to_string().contains("_sidecars"), "{err}");
}
