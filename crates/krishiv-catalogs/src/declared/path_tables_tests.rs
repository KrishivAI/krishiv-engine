// SPDX-License-Identifier: Apache-2.0
//! Iceberg tables opened by their path: a read through a session, another writer's commit, what is refused, the
//! privilege on the path asked before the table is looked for, and files outside the table's directory.

use krishiv_common::secret::OptionValue;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use futures::executor::block_on;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, PolicyVersion, Principal, Privilege, Securable,
};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::{EngineRuntime, Session};

use super::IcebergHadoopFactory;
use super::hadoop_commit_tests::{over, set_property};
use super::hadoop_tests::{class, hadoop_table, run, session};

fn embedded() -> Session {
    session(DeclMode::Embedded, &[], &[])
}

fn count(s: &Session, path: &str) -> Result<usize, KrishivError> {
    block_on(async {
        let df = s.read().format("iceberg").load([path]);
        let batches = df.collect().await?;
        Ok(batches.iter().map(arrow_array::RecordBatch::num_rows).sum())
    })
}

pub(super) fn table_dir(dir: &Path) -> String {
    dir.join("db").join("t").display().to_string()
}

/// Edits the table's first metadata file in place.
pub(super) fn repoint(meta: &Path, edit: impl Fn(&mut serde_json::Value)) {
    let file = meta.join("v1.metadata.json");
    let mut json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    edit(&mut json);
    std::fs::write(&file, serde_json::to_vec(&json).unwrap()).unwrap();
}

#[test]
fn a_path_is_read_and_the_next_commit_is_seen() {
    let dir = tempfile::tempdir().unwrap();
    let (table, meta) = hadoop_table(dir.path());
    let s = embedded();
    let path = table_dir(dir.path());
    assert_eq!(count(&s, &path).unwrap(), 2);
    // The same table by the other spellings of its path.
    assert_eq!(count(&s, &format!("{path}/")).unwrap(), 2);
    assert_eq!(count(&s, &format!("file://{path}")).unwrap(), 2);

    let location = table.metadata_location.as_str();
    let next = std::fs::read(location.strip_prefix("file://").unwrap_or(location)).unwrap();
    std::fs::write(meta.join("v2.metadata.json"), next).unwrap();
    std::fs::write(meta.join("version-hint.text"), "2").unwrap();
    assert_eq!(count(&s, &path).unwrap(), 3);
}

#[test]
fn a_view_over_a_path_is_read_and_the_internal_name_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let s = embedded();
    let path = table_dir(dir.path());
    let df = s.read().format("iceberg").load([path.as_str()]);
    block_on(df.create_or_replace_temp_view("v")).unwrap();
    let read = run(&s, "SELECT * FROM v WHERE id IN (SELECT id FROM v)").unwrap();
    assert_eq!(
        read.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );

    let e = run(&s, &format!("SELECT * FROM default_iceberg.`file:{path}`")).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE");
}

#[test]
fn a_directory_without_a_table_is_not_found_and_stays_empty() {
    let dir = tempfile::tempdir().unwrap();
    let s = embedded();
    let empty = dir.path().join("empty");
    std::fs::create_dir(&empty).unwrap();
    for path in [empty.clone(), dir.path().join("missing")] {
        let e = count(&s, &path.display().to_string()).unwrap_err();
        assert_eq!(class(&e), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
    }
    assert_eq!(std::fs::read_dir(&empty).unwrap().count(), 0);
}

/// Allows everything but this privilege on paths.
pub(super) struct NoPaths(pub(super) Privilege);

impl AccessPolicy for NoPaths {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if matches!(securable, Securable::Path(_)) && privilege == self.0 {
            AccessDecision::Deny {
                reason: "not by path".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(async move { Ok(decision) })
    }
}

/// Without the grant, a table, a missing one and an empty directory all answer the same.
#[test]
fn a_denied_path_does_not_tell_whether_a_table_is_there() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(IcebergHadoopFactory));
    let s = Session::builder()
        .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap())
        .access_policy(Arc::new(NoPaths(Privilege::Select)))
        .build()
        .unwrap();
    let there = table_dir(dir.path());
    let missing = dir.path().join("db").join("u").display().to_string();
    let text = |path: &str| {
        let e = count(&s, path).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_INSUFFICIENT_PERMISSIONS", "{e}");
        e.to_string().replace(path, "<path>")
    };
    assert_eq!(text(&there), text(&missing));
}

/// Copies the directory `from` to `to`.
pub(super) fn copy_dir(from: &Path, to: &Path) {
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

/// The metadata of a table is input: a manifest list it names elsewhere is not opened, whether that is a sibling
/// directory whose name starts as the table's does, a way out through `..`, another store, or a link.
#[test]
fn files_outside_the_directory_are_refused() {
    let outside: BTreeMap<&str, fn(&str, &str) -> String> = BTreeMap::from([
        (
            "sibling",
            (|root, name| format!("file://{root}-other/metadata/{name}"))
                as fn(&str, &str) -> String,
        ),
        ("dots", |root, name| {
            format!("file://{root}/../t-other/metadata/{name}")
        }),
        ("store", |_, name| {
            format!("s3://elsewhere/t/metadata/{name}")
        }),
        ("link", |root, name| {
            format!("file://{root}/out/metadata/{name}")
        }),
    ]);
    for (case, place) in outside {
        let dir = tempfile::tempdir().unwrap();
        let (_, meta) = hadoop_table(dir.path());
        let root = table_dir(dir.path());
        let other = format!("{root}-other");
        // The files are there, so that only the check can refuse them.
        copy_dir(Path::new(&root), Path::new(&other));
        std::os::unix::fs::symlink(&other, Path::new(&root).join("out")).unwrap();
        repoint(&meta, |json| {
            for snapshot in json["snapshots"].as_array_mut().unwrap() {
                let list = snapshot["manifest-list"].as_str().unwrap().to_owned();
                let name = list.rsplit('/').next().unwrap();
                snapshot["manifest-list"] = place(&root, name).into();
            }
        });
        let e = count(&embedded(), &root).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{case}: {e}");
        let text = e.to_string();
        assert!(
            !text.contains("t-other") && !text.contains("elsewhere"),
            "{case}: {text}"
        );
    }
}

/// A table copied to another directory still names the files of the first one: those are not the copy's to read.
#[test]
fn a_copied_table_does_not_read_the_original() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let root = table_dir(dir.path());
    let copy = dir.path().join("copy");
    copy_dir(Path::new(&root), &copy);
    let e = count(&embedded(), &copy.display().to_string()).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
}

/// Every file below `dir`.
pub(super) fn files(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else {
            found.push(path);
        }
    }
    found
}

/// Moves `file` out of the table to `outside` and leaves a link to it in its place.
fn move_out(file: &Path, outside: &Path) {
    let to = outside.join(file.file_name().unwrap());
    std::fs::rename(file, &to).unwrap();
    std::os::unix::fs::symlink(&to, file).unwrap();
}

/// The check holds for each kind of file a scan opens, not only for the first one: a manifest, a data file and a
/// position-delete file that are links out of the directory are refused, each on its own.
#[test]
fn a_manifest_data_file_or_delete_file_that_leads_outside_is_refused() {
    fn name(p: &Path) -> &str {
        p.file_name().unwrap().to_str().unwrap()
    }
    let manifest: fn(&Path, &[std::path::PathBuf]) -> bool =
        |p, _| name(p).ends_with(".avro") && !name(p).starts_with("snap-");
    let data: fn(&Path, &[std::path::PathBuf]) -> bool = |p, _| name(p) == "0.parquet";
    // What the `DELETE` added, apart from its metadata.
    let delete: fn(&Path, &[std::path::PathBuf]) -> bool = |p, before| {
        !before.contains(&p.to_path_buf()) && p.extension().is_some_and(|e| e == "parquet")
    };
    for (case, wanted) in [("manifest", manifest), ("data", data), ("delete", delete)] {
        let dir = tempfile::tempdir().unwrap();
        let (_, meta) = hadoop_table(dir.path());
        let root = table_dir(dir.path());
        let before = files(Path::new(&root));
        set_property(&meta, "write.delete.mode", "merge-on-read");
        run(
            &over(dir.path(), true),
            "DELETE FROM lake.db.t WHERE id = 2",
        )
        .unwrap();
        assert_eq!(count(&embedded(), &root).unwrap(), 1, "{case}");

        let outside = dir.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let moved: Vec<_> = files(Path::new(&root))
            .into_iter()
            .filter(|p| wanted(p, &before))
            .collect();
        assert!(!moved.is_empty(), "{case}: no such file");
        for file in &moved {
            move_out(file, &outside);
        }
        let e = count(&embedded(), &root).unwrap_err();
        assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{case}: {e}");
        assert!(!e.to_string().contains("outside/"), "{case}: {e}");
    }
}

/// The same for a manifest named outright: the copy's own manifest list still names the original's manifests.
#[test]
fn a_manifest_named_in_another_directory_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let root = table_dir(dir.path());
    let copy = dir.path().join("copy");
    copy_dir(Path::new(&root), &copy);
    let to = copy.display().to_string();
    repoint(&copy.join("metadata"), |json| {
        for snapshot in json["snapshots"].as_array_mut().unwrap() {
            let list = snapshot["manifest-list"].as_str().unwrap();
            snapshot["manifest-list"] = list.replace(&root, &to).into();
        }
    });
    let e = count(&embedded(), &to).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_CATALOG_LOCATION_REFUSED", "{e}");
}

/// Allows everything and keeps the paths it is asked about.
#[derive(Default)]
struct AskedPaths(std::sync::Mutex<Vec<String>>);

impl AccessPolicy for AskedPaths {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let shown = format!("{securable:?}");
        assert!(!shown.contains("default_iceberg"), "{shown}");
        if matches!(securable, Securable::Path(_)) {
            self.0.lock().unwrap().push(shown);
        }
        Box::pin(async { Ok(AccessDecision::Allow) })
    }
}

/// Every spelling of a path, a link to the directory included, asks the policy about one path.
#[test]
fn the_policy_is_asked_about_one_path_for_every_spelling() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(dir.path().join("db"), &link).unwrap();
    let path = table_dir(dir.path());
    let spellings = [
        path.clone(),
        format!("{path}/"),
        format!("file:{path}"),
        format!("file://{path}"),
        dir.path().join("db/../db/t").display().to_string(),
        link.join("t").display().to_string(),
    ];
    let mut asked = std::collections::BTreeSet::new();
    for spelling in spellings {
        let policy = Arc::new(AskedPaths::default());
        let setup = CatalogSetup::new(DeclMode::Embedded).factory(Arc::new(IcebergHadoopFactory));
        let s = Session::builder()
            .runtime(EngineRuntime::builder().catalogs(setup).build().unwrap())
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .build()
            .unwrap();
        assert_eq!(count(&s, &spelling).unwrap(), 2, "{spelling}");
        let paths = policy.0.lock().unwrap();
        assert!(!paths.is_empty(), "{spelling}");
        asked.extend(paths.iter().cloned());
    }
    let canonical = std::fs::canonicalize(&path).unwrap();
    let canonical = OptionValue::from_user("path", format!("file:{}", canonical.display()));
    let expected = format!("{:?}", Securable::Path(canonical));
    assert_eq!(asked, std::collections::BTreeSet::from([expected]));
}

/// A catalog the user declared as `default_iceberg` keeps its name: its tables are read by name, and a
/// path is refused rather than looked up in it.
#[test]
fn a_declared_catalog_of_the_internal_name_stays_the_users() {
    let dir = tempfile::tempdir().unwrap();
    hadoop_table(dir.path());
    let warehouse = dir.path().display().to_string();
    let s = session(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.default_iceberg.type", "hadoop"),
            ("krishiv.catalog.default_iceberg.warehouse", &warehouse),
        ],
        &[],
    );
    let read = run(&s, "SELECT * FROM default_iceberg.db.t").unwrap();
    assert_eq!(
        read.iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
    let e = count(&s, &table_dir(dir.path())).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_UNSUPPORTED_FEATURE", "{e}");
}
