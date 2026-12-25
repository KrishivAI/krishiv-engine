// SPDX-License-Identifier: Apache-2.0
//! The confined reads and writes: what is opened is what was checked.

use std::fs;
use std::os::unix::fs::symlink;

use futures::{FutureExt, TryStreamExt};

use super::*;

const INSIDE: &[u8] = b"inside";
const OUTER: &[u8] = b"outside";

fn block_on<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

/// `<tmp>/root` (the one allowed root) with `d/f`, and `<tmp>/out` with `f`.
struct Tree {
    _tmp: tempfile::TempDir,
    root: PathBuf,
    out: PathBuf,
    roots: Roots,
}

impl Tree {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(tmp.path()).unwrap();
        let (root, out) = (base.join("root"), base.join("out"));
        fs::create_dir_all(root.join("d")).unwrap();
        fs::create_dir(&out).unwrap();
        fs::write(root.join("d/f"), INSIDE).unwrap();
        fs::write(out.join("f"), OUTER).unwrap();
        Self {
            _tmp: tmp,
            roots: Roots::new(vec![root.clone()]),
            root,
            out,
        }
    }

    fn read(&self, path: &FsPath, between: &mut dyn FnMut()) -> StoreResult<Vec<u8>> {
        let location = location_of(path)?;
        let got = self
            .roots
            .get(path, &location, &GetOptions::default(), between)?;
        let bytes = got.bytes().now_or_never().expect("a local read is ready")?;
        Ok(bytes.to_vec())
    }

    fn names(&self, dir: &FsPath, between: &mut dyn FnMut()) -> StoreResult<Vec<String>> {
        let listed = self.roots.list(dir, &AtomicBool::new(false), between)?;
        Ok(self.relative(listed.iter().map(|m| &m.location)))
    }

    fn relative<'a>(&self, locations: impl Iterator<Item = &'a Path>) -> Vec<String> {
        let root = location_of(&self.root).unwrap();
        let mut names: Vec<String> = locations
            .map(|l| {
                l.as_ref()
                    .strip_prefix(root.as_ref())
                    .unwrap()
                    .trim_start_matches('/')
                    .to_owned()
            })
            .collect();
        names.sort();
        names
    }
}

/// Runs `change` the first time it is called.
fn once(change: impl FnOnce()) -> impl FnMut() {
    let mut change = Some(change);
    move || {
        if let Some(change) = change.take() {
            change();
        }
    }
}

fn refused<T: fmt::Debug>(r: StoreResult<T>) {
    match r {
        Ok(v) => panic!("not refused: {v:?}"),
        Err(e) => assert!(is_refusal(&e), "{e:?}"),
    }
}

fn missing<T: fmt::Debug>(r: StoreResult<T>) {
    match r {
        Ok(v) => panic!("found: {v:?}"),
        Err(e) => assert!(matches!(e, object_store::Error::NotFound { .. }), "{e:?}"),
    }
}

#[test]
fn links_within_the_roots_are_read_and_links_out_are_refused() {
    let t = Tree::new();
    symlink("d/f", t.root.join("file")).unwrap();
    symlink(t.root.join("d"), t.root.join("dir")).unwrap();
    symlink(t.out.join("f"), t.root.join("file_out")).unwrap();
    symlink("../out", t.root.join("dir_out")).unwrap();
    for inside in ["d/f", "file", "dir/f"] {
        assert_eq!(t.read(&t.root.join(inside), &mut || {}).unwrap(), INSIDE);
    }
    for outside in ["file_out", "dir_out/f"] {
        refused(t.read(&t.root.join(outside), &mut || {}));
    }
    refused(t.read(&t.out.join("f"), &mut || {}));
}

#[test]
fn a_root_does_not_cover_a_directory_whose_name_starts_like_it() {
    let t = Tree::new();
    let sibling = t.root.with_file_name("root2");
    fs::create_dir(&sibling).unwrap();
    fs::write(sibling.join("f"), OUTER).unwrap();
    refused(t.read(&sibling.join("f"), &mut || {}));
}

#[test]
fn a_missing_file_is_not_found_inside_the_roots_and_refused_outside() {
    let t = Tree::new();
    symlink(t.root.join("gone"), t.root.join("dangling")).unwrap();
    symlink(t.out.join("gone"), t.root.join("dangling_out")).unwrap();
    missing(t.read(&t.root.join("gone"), &mut || {}));
    missing(t.read(&t.root.join("dangling"), &mut || {}));
    refused(t.read(&t.root.join("dangling_out"), &mut || {}));
    refused(t.read(&t.out.join("gone"), &mut || {}));
}

#[test]
fn a_directory_or_a_fifo_is_not_found() {
    let t = Tree::new();
    missing(t.read(&t.root.join("d"), &mut || {}));
    #[cfg(target_os = "linux")]
    {
        let fifo = t.root.join("fifo");
        rustix::fs::mknodat(CWD, &fifo, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0).unwrap();
        missing(t.read(&fifo, &mut || {}));
    }
}

#[test]
fn a_file_that_leads_outside_the_roots_at_open_is_refused() {
    let t = Tree::new();
    let path = t.root.join("d/f");
    refused(t.read(
        &path,
        &mut once(|| {
            fs::remove_file(&path).unwrap();
            symlink(t.out.join("f"), &path).unwrap();
        }),
    ));
}

#[test]
fn a_parent_that_leads_outside_the_roots_at_open_is_refused() {
    let t = Tree::new();
    let path = t.root.join("d/f");
    refused(t.read(
        &path,
        &mut once(|| {
            fs::rename(t.root.join("d"), t.root.join("old")).unwrap();
            symlink(&t.out, t.root.join("d")).unwrap();
        }),
    ));
}

#[test]
fn a_link_repointed_after_the_check_reads_what_was_checked() {
    let t = Tree::new();
    let link = t.root.join("link");
    symlink("d/f", &link).unwrap();
    let read = t.read(
        &link,
        &mut once(|| {
            fs::remove_file(&link).unwrap();
            symlink(t.out.join("f"), &link).unwrap();
        }),
    );
    assert_eq!(read.unwrap(), INSIDE);
    refused(t.read(&link, &mut || {}));
}

#[test]
fn a_file_moved_behind_a_link_within_the_roots_is_still_read() {
    let t = Tree::new();
    let path = t.root.join("d/f");
    let read = t.read(
        &path,
        &mut once(|| {
            fs::rename(&path, t.root.join("moved")).unwrap();
            symlink(t.root.join("moved"), &path).unwrap();
        }),
    );
    assert_eq!(read.unwrap(), INSIDE);
}

#[test]
fn ranges_come_from_the_checked_file() {
    let t = Tree::new();
    let path = t.root.join("d/f");
    let location = location_of(&path).unwrap();
    let ranges = [0..2, 2..6];
    let got = t
        .roots
        .get_ranges(&path, &location, &ranges, &mut || {})
        .unwrap()
        .unwrap();
    assert_eq!(got.concat(), INSIDE);
    refused(t.roots.get_ranges(
        &path,
        &location,
        &ranges,
        &mut once(|| {
            fs::remove_file(&path).unwrap();
            symlink(t.out.join("f"), &path).unwrap();
        }),
    ));
}

#[test]
fn a_streamed_read_keeps_the_checked_file() {
    let t = Tree::new();
    let path = t.root.join("d/f");
    let location = location_of(&path).unwrap();
    let got = t
        .roots
        .get(&path, &location, &GetOptions::default(), &mut || {})
        .unwrap();
    assert_eq!(got.meta.size, INSIDE.len() as u64);
    fs::remove_file(&path).unwrap();
    symlink(t.out.join("f"), &path).unwrap();
    let bytes: Vec<bytes::Bytes> = got
        .into_stream()
        .try_collect()
        .now_or_never()
        .expect("a local read is ready")
        .unwrap();
    assert_eq!(bytes.concat(), INSIDE);
}

#[test]
fn a_listing_follows_links_within_the_roots_and_refuses_links_out() {
    let t = Tree::new();
    fs::create_dir(t.root.join("e")).unwrap();
    symlink("../d", t.root.join("e/dir")).unwrap();
    symlink("../d/f", t.root.join("e/file")).unwrap();
    symlink(t.root.join("gone"), t.root.join("e/dangling")).unwrap();
    symlink(t.out.join("gone"), t.root.join("e/dangling_out")).unwrap();
    assert_eq!(
        t.names(&t.root, &mut || {}).unwrap(),
        ["d/f", "e/dir/f", "e/file"]
    );
    for target in [t.out.join("f"), t.out.clone()] {
        let link = t.root.join("e/leaves");
        symlink(target, &link).unwrap();
        refused(t.names(&t.root, &mut || {}));
        fs::remove_file(&link).unwrap();
    }
    refused(t.names(&t.out, &mut || {}));
}

#[test]
fn a_listing_stays_inside_the_allowed_roots() {
    // At every point where the listing can be overtaken, not only the first.
    let mut points = 0;
    for at in 0.. {
        let t = Tree::new();
        let mut calls = 0;
        let mut swapped = false;
        let listed = t.names(&t.root, &mut || {
            if calls == at {
                fs::rename(t.root.join("d"), t.root.with_file_name("old")).unwrap();
                fs::write(t.out.join("only_outside"), OUTER).unwrap();
                symlink(&t.out, t.root.join("d")).unwrap();
                swapped = true;
            }
            calls += 1;
        });
        if !swapped {
            assert_eq!(listed.unwrap(), ["d/f"]);
            break;
        }
        points += 1;
        match listed {
            Ok(names) => assert_eq!(names, ["d/f"], "at {at}"),
            Err(e) => assert!(is_refusal(&e), "at {at}: {e}"),
        }
    }
    assert!(points >= 3, "{points}");
}

#[test]
fn one_level_has_the_files_and_the_directories() {
    let t = Tree::new();
    fs::write(t.root.join("top"), INSIDE).unwrap();
    symlink("d", t.root.join("dir")).unwrap();
    let level = |between: &mut dyn FnMut()| {
        t.roots
            .list_level(&t.root, &AtomicBool::new(false), between)
    };
    let got = level(&mut || {}).unwrap();
    assert_eq!(t.relative(got.files.iter().map(|m| &m.location)), ["top"]);
    assert_eq!(t.relative(got.dirs.iter()), ["d", "dir"]);
    symlink(&t.out, t.root.join("leaves")).unwrap();
    refused(level(&mut || {}));
}

#[test]
fn a_dropped_listing_stops() {
    let t = Tree::new();
    let e = t
        .roots
        .list(&t.root, &AtomicBool::new(true), &mut || {})
        .unwrap_err();
    assert!(e.to_string().contains("dropped"), "{e}");
}

#[test]
fn a_sweep_follows_no_link_below_its_directory() {
    let t = Tree::new();
    let staged = ".f#1";
    for dir in [t.root.join("d"), t.out.clone()] {
        fs::write(dir.join(staged), b"x").unwrap();
    }
    symlink(&t.out, t.root.join("leaves")).unwrap();
    t.roots.sweep(&t.root, &|_, _| true, &mut || {}).unwrap();
    assert!(!t.root.join("d").join(staged).exists());
    assert!(t.root.join("d/f").exists());
    assert!(t.out.join(staged).exists());

    let e = t
        .roots
        .sweep(&t.root.join("leaves"), &|_, _| true, &mut || {})
        .unwrap_err();
    assert_eq!(e.kind(), ErrorKind::PermissionDenied);
    assert!(t.out.join(staged).exists());
}

#[test]
fn opening_by_component_follows_no_link_either() {
    let t = Tree::new();
    symlink("d", t.root.join("dir")).unwrap();
    symlink("d/f", t.root.join("file")).unwrap();
    for open in [open_exact, open_by_component] {
        assert!(open(&t.root.join("d/f"), FILE_FLAGS).is_ok());
        assert!(open(&t.root.join("d"), LIST_FLAGS).is_ok());
        assert!(open(FsPath::new("/"), LIST_FLAGS).is_ok());
        for linked in ["dir/f", "file"] {
            for flags in [FILE_FLAGS, STAT_FLAGS] {
                let e = open(&t.root.join(linked), flags).unwrap_err();
                assert!(
                    matches!(e, Errno::LOOP | Errno::MLINK | Errno::NOTDIR),
                    "{linked}: {e}"
                );
            }
        }
    }
}

#[test]
fn a_file_is_removed_inside_the_roots_only() {
    let t = Tree::new();
    let remove = |path: &FsPath, between: &mut dyn FnMut()| {
        t.roots
            .remove_file(path, &location_of(path).unwrap(), between)
    };
    symlink(&t.out, t.root.join("away")).unwrap();
    refused(remove(&t.root.join("away/f"), &mut || {}));
    refused(remove(&t.out.join("f"), &mut || {}));
    missing(remove(&t.root.join("d/none"), &mut || {}));

    // A link is removed, what it points to stays.
    remove(&t.root.join("away"), &mut || {}).unwrap();
    assert!(t.out.join("f").exists());

    // The directory now leads outside the roots.
    let (d, kept) = (t.root.join("d"), t.root.join("kept"));
    refused(remove(
        &d.join("f"),
        &mut once(|| {
            fs::rename(&d, &kept).unwrap();
            symlink(&t.out, &d).unwrap();
        }),
    ));
    assert!(t.out.join("f").exists());
    remove(&kept.join("f"), &mut || {}).unwrap();
    assert!(!kept.join("f").exists());
}

impl Tree {
    fn put(&self, path: &FsPath, create: bool, between: &mut dyn FnMut()) -> StoreResult<()> {
        let payload = PutPayload::from_static(b"written");
        self.roots
            .put(path, &location_of(path)?, &payload, create, between)
            .map(|_| ())
    }

    /// Writes `path` as an upload of two parts, the second sent first.
    fn upload(&self, path: &FsPath, between: &mut dyn FnMut()) -> StoreResult<()> {
        let mut up = self.roots.upload(path, &location_of(path)?, between)?;
        let first = up.put_part(PutPayload::from_static(b"writ"));
        let second = up.put_part(PutPayload::from_static(b"ten"));
        block_on(async {
            second.await?;
            first.await?;
            up.complete().await.map(|_| ())
        })
    }
}

/// The names in `dir`, staging files included.
fn entries(dir: &FsPath) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

type Write = fn(&Tree, &FsPath, &mut dyn FnMut()) -> StoreResult<()>;

/// Every way to write a file.
const WRITES: [(&str, Write); 3] = [
    ("overwrite", |t, p, b| t.put(p, false, b)),
    ("create", |t, p, b| t.put(p, true, b)),
    ("upload", |t, p, b| t.upload(p, b)),
];

#[test]
fn a_file_is_written_whole_and_leaves_no_staging_file() {
    for (what, write) in WRITES {
        let t = Tree::new();
        write(&t, &t.root.join("d/new"), &mut || {}).unwrap();
        assert_eq!(
            fs::read(t.root.join("d/new")).unwrap(),
            b"written",
            "{what}"
        );
        assert_eq!(entries(&t.root.join("d")), ["f", "new"], "{what}");

        // Missing directories are made, also directly in the root.
        write(&t, &t.root.join("x/y/z/new"), &mut || {}).unwrap();
        assert_eq!(entries(&t.root.join("x/y/z")), ["new"], "{what}");
    }
}

#[test]
fn an_existing_file_is_replaced_or_kept() {
    let t = Tree::new();
    let f = t.root.join("d/f");
    let e = t.put(&f, true, &mut || {}).unwrap_err();
    assert!(
        matches!(e, object_store::Error::AlreadyExists { .. }),
        "{e}"
    );
    assert_eq!(fs::read(&f).unwrap(), INSIDE);
    assert_eq!(entries(&t.root.join("d")), ["f"]);
    t.put(&f, false, &mut || {}).unwrap();
    assert_eq!(fs::read(&f).unwrap(), b"written");
    fs::write(&f, INSIDE).unwrap();
    t.upload(&f, &mut || {}).unwrap();
    assert_eq!(fs::read(&f).unwrap(), b"written");
}

#[test]
fn a_write_follows_links_inside_the_roots_only() {
    for (what, write) in WRITES {
        let t = Tree::new();
        symlink(t.root.join("d"), t.root.join("near")).unwrap();
        symlink(&t.out, t.root.join("away")).unwrap();
        write(&t, &t.root.join("near/new"), &mut || {}).unwrap();
        assert_eq!(entries(&t.root.join("d")), ["f", "new"], "{what}");

        refused(write(&t, &t.root.join("away/new"), &mut || {}));
        refused(write(&t, &t.root.join("away/x/new"), &mut || {}));
        refused(write(&t, &t.out.join("new"), &mut || {}));
        refused(write(&t, &t.out.join("x/new"), &mut || {}));
        assert_eq!(entries(&t.out), ["f"], "{what}");
    }
}

#[test]
fn a_link_in_the_files_place_is_replaced_itself() {
    let t = Tree::new();
    let link = t.root.join("d/link");
    for (what, write) in WRITES {
        let _ = fs::remove_file(&link);
        symlink(t.out.join("f"), &link).unwrap();
        let written = write(&t, &link, &mut || {});
        assert_eq!(written.is_err(), what == "create", "{what}");
        assert_eq!(fs::read(t.out.join("f")).unwrap(), OUTER, "{what}");
        let is_link = fs::symlink_metadata(&link).unwrap().is_symlink();
        assert_eq!(is_link, what == "create", "{what}");
    }
}

#[test]
fn a_write_stays_in_the_directory_it_opened() {
    for (what, write) in WRITES {
        for file in ["new", "x/y/new"] {
            let t = Tree::new();
            let (d, kept) = (t.root.join("d"), t.root.join("kept"));
            refused(write(
                &t,
                &d.join(file),
                &mut once(|| {
                    fs::rename(&d, &kept).unwrap();
                    symlink(&t.out, &d).unwrap();
                }),
            ));
            assert_eq!(entries(&t.out), ["f"], "{what} {file}");
            assert_eq!(entries(&kept), ["f"], "{what} {file}");
        }
    }
}

/// A missing directory that appears as a link while the write makes it is resolved again.
#[test]
fn a_write_resolves_a_directory_that_became_a_link() {
    for (what, write) in WRITES {
        let t = Tree::new();
        let (link, target) = (t.root.join("d/x"), t.root.join("target"));
        fs::create_dir(&target).unwrap();
        let path = link.join("new");
        write(&t, &path, &mut once(|| symlink(&target, &link).unwrap())).unwrap();
        assert!(fs::symlink_metadata(&link).unwrap().is_symlink(), "{what}");
        assert_eq!(entries(&target), ["new"], "{what}");

        let t = Tree::new();
        let link = t.root.join("d/x");
        let path = link.join("new");
        refused(write(
            &t,
            &path,
            &mut once(|| symlink(&t.out, &link).unwrap()),
        ));
        assert_eq!(entries(&t.out), ["f"], "{what}");
    }
}

#[test]
fn an_upload_stays_in_the_directory_it_started_in() {
    let t = Tree::new();
    let (d, kept) = (t.root.join("d"), t.root.join("kept"));
    let path = d.join("new");
    let mut up = t
        .roots
        .upload(&path, &location_of(&path).unwrap(), &mut || {})
        .unwrap();
    fs::rename(&d, &kept).unwrap();
    symlink(&t.out, &d).unwrap();
    block_on(async {
        up.put_part(PutPayload::from_static(b"written")).await?;
        up.complete().await
    })
    .unwrap();
    assert_eq!(entries(&t.out), ["f"]);
    assert_eq!(entries(&kept), ["f", "new"]);
}

#[test]
fn an_unfinished_upload_leaves_nothing() {
    let t = Tree::new();
    let path = t.root.join("d/new");
    let start = || {
        t.roots
            .upload(&path, &location_of(&path).unwrap(), &mut || {})
            .unwrap()
    };
    let dropped = start();
    assert_eq!(entries(&t.root.join("d")).len(), 2);
    drop(dropped);
    assert_eq!(entries(&t.root.join("d")), ["f"]);

    let mut aborted = start();
    block_on(async {
        aborted.abort().await.unwrap();
        aborted.abort().await.unwrap();
        let late = aborted.put_part(PutPayload::from_static(b"late"));
        assert!(late.await.is_err());
        assert!(aborted.complete().await.is_err());
    });
    assert_eq!(entries(&t.root.join("d")), ["f"]);
}

#[tokio::test]
async fn a_confined_store_writes_through_the_roots() {
    use object_store::{Attribute, Attributes, ObjectStore, ObjectStoreExt, PutMode, PutOptions};

    use crate::io::local_listing::SettledLocalFileSystem;

    let t = Tree::new();
    let store = SettledLocalFileSystem::confined(vec![t.root.clone()]);
    symlink(&t.out, t.root.join("away")).unwrap();
    let inside = location_of(&t.root.join("d/new")).unwrap();
    let outside = location_of(&t.root.join("away/new")).unwrap();
    let payload = || PutPayload::from_static(b"written");

    let put = store.put(&inside, payload()).await.unwrap();
    assert_eq!(put.e_tag, store.head(&inside).await.unwrap().e_tag);
    refused(store.put(&outside, payload()).await);
    refused(store.put_multipart(&outside).await);
    let mut up = store.put_multipart(&inside).await.unwrap();
    up.put_part(payload()).await.unwrap();
    up.complete().await.unwrap();
    assert_eq!(fs::read(t.root.join("d/new")).unwrap(), b"written");

    let mut attributes = Attributes::new();
    attributes.insert(Attribute::ContentType, "text/plain".into());
    let version = object_store::UpdateVersion {
        e_tag: put.e_tag,
        version: None,
    };
    for opts in [
        PutOptions::from(PutMode::Update(version)),
        PutOptions::from(attributes),
    ] {
        let e = store.put_opts(&inside, payload(), opts).await.unwrap_err();
        assert!(matches!(e, object_store::Error::NotSupported { .. }), "{e}");
    }
    assert_eq!(entries(&t.out), ["f"]);
}

#[tokio::test]
async fn a_small_file_is_read_whole_within_its_cap_and_the_roots() {
    use crate::io::local_listing::SettledLocalFileSystem;
    use crate::io::{IoConfig, IoScheduler, SmallFile, StoreId};

    let t = Tree::new();
    symlink(&t.out, t.root.join("away")).unwrap();
    symlink(t.root.join("d/f"), t.root.join("near")).unwrap();
    let sched = IoScheduler::new(IoConfig::default());
    let id = StoreId::new("file://");
    let store = SettledLocalFileSystem::confined(vec![t.root.clone()]);
    sched.register_store(id.clone(), std::sync::Arc::new(store));
    let io = sched.context();
    let read = async |name: &str, max: u64| {
        let path = location_of(&t.root.join(name)).unwrap();
        io.small_file(&id, &path, max).await
    };

    let inside = SmallFile::Bytes(INSIDE.into());
    let len = INSIDE.len() as u64;
    assert_eq!(read("d/f", len).await.unwrap(), inside);
    assert_eq!(read("near", len).await.unwrap(), inside);
    assert_eq!(
        read("d/f", len - 1).await.unwrap(),
        SmallFile::Unreadable,
        "one byte past the cap"
    );
    assert_eq!(read("d/none", len).await.unwrap(), SmallFile::Missing);
    assert_eq!(read("d", len).await.unwrap(), SmallFile::Unreadable);
    #[cfg(target_os = "linux")]
    {
        use rustix::fs::{CWD, FileType, Mode, mknodat};
        let mode = Mode::RUSR | Mode::WUSR;
        mknodat(CWD, t.root.join("pipe"), FileType::Fifo, mode, 0).unwrap();
        assert_eq!(read("pipe", len).await.unwrap(), SmallFile::Unreadable);
    }
    for name in ["away/f", "away/none"] {
        let e = read(name, 1 << 10).await.unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INSUFFICIENT_PERMISSIONS",
            "{name}: {e}"
        );
    }
}
