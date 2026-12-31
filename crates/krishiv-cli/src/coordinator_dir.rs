// SPDX-License-Identifier: Apache-2.0
//! `krishiv.coordinator.dir`: checks the folder of the cluster record and
//! opens the record before the server listens.
//!
//! No query may reach the folder: whoever can write a file there can change
//! which cluster this server is. So it must be apart from every root that
//! file paths are confined to, and from every folder that the server itself
//! fills or empties.

use std::path::{Path, PathBuf};

use krishiv_common::config::{
    CHECKPOINT_DIR, COORDINATOR_DIR, Config, ConfigValue, EVENTS_FILE_PATH, HISTORY_PATH,
    IO_CACHE_PATH, IO_LOCAL_ALLOWED_ROOTS, OPENLINEAGE_FILE_PATH, SPILL_DIR, STATEMENT_RESULT_DIR,
};
use krishiv_common::error::KrishivCoordinatorStartRefused;
use krishiv_common::error::KrishivError;
use krishiv_metadata::Coordinator;
use krishiv_session::catalog_registry::CatalogSetup;
use krishiv_session::places::{allowed_roots, overlap, resolve_links};

/// Opens the cluster record of `krishiv.coordinator.dir`. `None`, and nothing
/// written, when the key is not set.
///
/// # Errors
/// `KRISHIV_COORDINATOR_START_REFUSED`: the folder is not apart from the other
/// folders, another server holds it, or its log cannot be used.
#[expect(
    clippy::print_stdout,
    clippy::print_stderr,
    reason = "CLI binary: the start lines are its interface"
)]
pub(crate) fn open(
    config: &Config,
    catalogs: &CatalogSetup,
    authenticated: bool,
) -> Result<Option<Coordinator>, String> {
    let Some(dir) = setting(config, &COORDINATOR_DIR) else {
        println!(
            "krishiv server: no cluster record ({} is not set)",
            COORDINATOR_DIR.key
        );
        return Ok(None);
    };
    let dir = checked_folder(config, catalogs, dir)?;
    if !authenticated {
        eprintln!(
            "krishiv server: warning: without authentication every client can read and write any \
             file that this server can, the cluster record in {} included; set krishiv.auth.* and {}",
            dir.display(),
            IO_LOCAL_ALLOWED_ROOTS.key
        );
    }
    let coordinator = Coordinator::open(&dir, env!("CARGO_PKG_VERSION"))
        .map_err(|e| refused(format!("{e}. {}", e.way_out())))?;
    println!(
        "krishiv server: cluster {} (incarnation {}), term {}, {} in {}",
        coordinator.cluster_id(),
        coordinator.incarnation(),
        coordinator.term(),
        if coordinator.is_first_start() {
            "new cluster record"
        } else {
            "cluster record"
        },
        dir.display()
    );
    Ok(Some(coordinator))
}

/// `dir` with its links resolved, when it is apart from every folder that a
/// query or the server itself uses.
fn checked_folder(config: &Config, catalogs: &CatalogSetup, dir: &str) -> Result<PathBuf, String> {
    let folder = resolved(Path::new(dir)).ok_or_else(|| {
        refused(format!(
            "the links and `..` in `{dir}` cannot be resolved; give the full path of a folder"
        ))
    })?;
    for root in allowed_roots(config).map_err(|e| e.to_string())? {
        if overlap(&folder, &root) {
            return Err(not_apart(&folder, IO_LOCAL_ALLOWED_ROOTS.key, &root));
        }
    }
    // The spill folder has a default, which counts too.
    let spill = krishiv_memory::SpillConfig::from_config(config).dir;
    // Their users take these as paths and know no scheme: `file:/a` is the
    // folder `file:` in the working directory. Only the OpenLineage sink
    // leaves out the spaces around its path.
    let paths = [
        &IO_CACHE_PATH,
        &STATEMENT_RESULT_DIR,
        &HISTORY_PATH,
        &EVENTS_FILE_PATH,
        &OPENLINEAGE_FILE_PATH,
        &CHECKPOINT_DIR,
    ]
    .into_iter()
    .filter_map(|entry| {
        let text = setting(config, entry)?;
        let trimmed = entry.key == OPENLINEAGE_FILE_PATH.key;
        Some((
            entry.key,
            PathBuf::from(if trimmed { text.trim() } else { text }),
        ))
    });
    for (key, other) in std::iter::once((SPILL_DIR.key, spill))
        .chain(paths)
        .chain(warehouses(config, catalogs))
    {
        let other = resolved(&other).ok_or_else(|| {
            refused(format!(
                "`{}` of {key} cannot be resolved, so it cannot be compared with `{}`",
                other.display(),
                folder.display()
            ))
        })?;
        if overlap(&folder, &other) {
            return Err(not_apart(&folder, key, &other));
        }
    }
    Ok(folder)
}

/// The local warehouse folders, which statements such as `DROP DATABASE ..
/// CASCADE` delete from. The server keeps the declarations of its catalogs
/// apart from `config`. A catalog's warehouse without a `/` is a name in its
/// service and not a folder.
fn warehouses<'a>(
    config: &'a Config,
    catalogs: &'a CatalogSetup,
) -> impl Iterator<Item = (&'a str, PathBuf)> {
    const SESSION_WAREHOUSE: &str = "spark.sql.warehouse.dir";
    config
        .get_unregistered(SESSION_WAREHOUSE)
        .map(|value| (SESSION_WAREHOUSE, value))
        .into_iter()
        .chain(catalogs.warehouses().filter(|(_, v)| v.contains('/')))
        .filter(|(_, value)| !value.trim().is_empty())
        .filter_map(|(key, value)| Some((key, local_path(value)?)))
}

/// The text of a setting; an empty one counts as not set.
fn setting<'a>(
    config: &'a Config,
    entry: &'static krishiv_common::config::ConfigEntry,
) -> Option<&'a str> {
    config
        .get(entry)
        .and_then(ConfigValue::as_str)
        .filter(|s| !s.trim().is_empty())
}

/// The path of a folder setting; `None` for an object store.
fn local_path(text: &str) -> Option<PathBuf> {
    if let Some(rest) = text.strip_prefix("file:") {
        // `file:/a` and `file:///a`; a host is not a local folder.
        let rest = rest.strip_prefix("//").unwrap_or(rest);
        return rest.starts_with('/').then(|| PathBuf::from(rest));
    }
    (!text.contains("://")).then(|| PathBuf::from(text))
}

/// `path` from the root, with its links resolved.
fn resolved(path: &Path) -> Option<PathBuf> {
    resolve_links(&std::path::absolute(path).ok()?)
}

fn not_apart(folder: &Path, key: &str, other: &Path) -> String {
    refused(format!(
        "`{}` is not apart from `{}` of {key}; choose a folder that neither holds the other nor \
         lies inside it",
        folder.display(),
        other.display()
    ))
}

fn refused(reason: String) -> String {
    KrishivError::from(KrishivCoordinatorStartRefused { reason }).to_string()
}

#[cfg(test)]
mod tests {
    use krishiv_session::catalog_decl::DeclMode;

    use super::*;

    /// A configuration whose spill folder is inside `base`.
    fn config(base: &Path, settings: &[(&str, &Path)]) -> Config {
        let mut c = Config::new();
        c.set("krishiv.spill.dir", base.join("spill").to_str().unwrap())
            .unwrap();
        for (k, v) in settings {
            c.set(k, v.to_str().unwrap()).unwrap();
        }
        c
    }

    fn check(c: &Config, dir: &Path) -> Result<PathBuf, String> {
        checked_folder(
            c,
            &CatalogSetup::new(DeclMode::Server),
            dir.to_str().unwrap(),
        )
    }

    #[test]
    fn a_folder_apart_from_all_others_is_taken_with_its_links_resolved() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let data = base.join("data");
        std::fs::create_dir(&data).unwrap();
        let c = config(&base, &[("krishiv.io.local.allowedRoots", &data)]);
        // A name that only begins like the root is another folder.
        let dir = base.join("data-coordinator");
        assert_eq!(check(&c, &dir).unwrap(), dir);
        assert!(!dir.exists(), "a check writes nothing");
    }

    #[test]
    fn a_folder_inside_or_around_an_allowed_root_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let data = base.join("outer/data");
        std::fs::create_dir_all(&data).unwrap();
        let c = config(&base, &[("krishiv.io.local.allowedRoots", &data)]);
        for dir in [data.clone(), data.join("a/b"), base.join("outer")] {
            let e = check(&c, &dir).unwrap_err();
            assert!(e.contains("KRISHIV_COORDINATOR_START_REFUSED"), "{e}");
            assert!(e.contains("krishiv.io.local.allowedRoots"), "{e}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_link_into_an_allowed_root_is_followed_and_a_dangling_one_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let data = base.join("data");
        std::fs::create_dir(&data).unwrap();
        let c = config(&base, &[("krishiv.io.local.allowedRoots", &data)]);
        std::os::unix::fs::symlink(&data, base.join("link")).unwrap();
        let e = check(&c, &base.join("link/coordinator")).unwrap_err();
        assert!(e.contains("krishiv.io.local.allowedRoots"), "{e}");
        std::os::unix::fs::symlink(base.join("nowhere"), base.join("dangling")).unwrap();
        let e = check(&c, &base.join("dangling")).unwrap_err();
        assert!(e.contains("cannot be resolved"), "{e}");
    }

    #[test]
    fn a_folder_that_shares_a_place_with_the_servers_own_folders_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let used = base.join("state/used");
        for key in [
            "krishiv.spill.dir",
            "krishiv.io.cache.path",
            "krishiv.statement.resultDir",
            "krishiv.history.path",
            "krishiv.events.file.path",
            "krishiv.openlineage.file.path",
            "krishiv.checkpoint.dir",
        ] {
            let c = config(&base, &[(key, &used)]);
            for dir in [base.join("state"), used.clone(), used.join("coordinator")] {
                let e = check(&c, &dir).unwrap_err();
                assert!(e.contains(key), "{key}: {e}");
            }
            assert!(check(&c, &base.join("state/coordinator")).is_ok(), "{key}");
        }
    }

    /// The check compares the folder that the server writes to.
    #[test]
    fn a_path_setting_is_compared_as_the_server_uses_it() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        for key in [
            "krishiv.io.cache.path",
            "krishiv.statement.resultDir",
            "krishiv.history.path",
            "krishiv.events.file.path",
            "krishiv.openlineage.file.path",
            "krishiv.checkpoint.dir",
        ] {
            for used in ["file:/state/used", "s3://bucket/used"] {
                let c = config(&base, &[(key, Path::new(used))]);
                let written = std::path::absolute(used).unwrap();
                let e = check(&c, &written.join("coordinator")).unwrap_err();
                assert!(e.contains(key), "{key}: {e}");
            }
        }
    }

    /// The OpenLineage sink leaves out the spaces around its path; the event
    /// file keeps them, so there ` /a` is a folder in the working directory.
    #[test]
    fn spaces_around_a_path_count_as_its_user_counts_them() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let dir = base.join("state");
        let spaced = format!(" {} ", dir.join("raft/events").display());
        let key = "krishiv.openlineage.file.path";
        let e = check(&config(&base, &[(key, Path::new(&spaced))]), &dir).unwrap_err();
        assert!(e.contains(key), "{e}");
        let key = "krishiv.events.file.path";
        let c = config(&base, &[(key, Path::new(&spaced))]);
        assert!(check(&c, &dir).is_ok());
        let e = check(&c, &std::path::absolute(&spaced).unwrap()).unwrap_err();
        assert!(e.contains(key), "{e}");
    }

    /// The settings go through the server's own reading of `--conf`, which keeps
    /// the declarations of catalogs out of the configuration.
    #[test]
    fn a_folder_that_shares_a_place_with_a_warehouse_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let base = tmp.path().canonicalize().unwrap();
        let used = base.join("state/used");
        let spill = base.join("spill").to_str().unwrap().to_owned();
        let load = |settings: &[(&str, &str)]| {
            let conf: Vec<(String, String)> = [("krishiv.spill.dir", spill.as_str())]
                .iter()
                .chain(settings)
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect();
            crate::server::load_settings(&conf).unwrap()
        };
        let path = used.to_str().unwrap();
        let uri = format!("file://{path}");
        for key in [
            "spark.sql.warehouse.dir",
            "spark.sql.catalog.lake.warehouse",
            "krishiv.catalog.lake.warehouse",
            // The prefix of a declaration counts in any letter case.
            "Krishiv.Catalog.lake.warehouse",
        ] {
            for value in [path, uri.as_str()] {
                let s = load(&[(key, value)]);
                let check =
                    |dir: &Path| checked_folder(&s.config, &s.catalogs, dir.to_str().unwrap());
                for dir in [base.join("state"), used.clone(), used.join("coordinator")] {
                    let e = check(&dir).unwrap_err();
                    assert!(e.contains(key), "{key}: {e}");
                }
                assert!(check(&base.join("state/coordinator")).is_ok(), "{key}");
            }
        }
        // A warehouse that a catalog service knows by name, or in an object
        // store, is no folder; a repeated key has its last value.
        let key = "krishiv.catalog.lake.warehouse";
        for settings in [
            &[(key, "sales")][..],
            &[(key, "s3://bucket/sales")],
            &[(key, path), (key, "sales")],
        ] {
            let s = load(settings);
            assert_eq!(warehouses(&s.config, &s.catalogs).count(), 0);
        }
    }

    #[test]
    fn only_local_folders_are_compared() {
        assert_eq!(local_path("s3://bucket/key"), None);
        assert_eq!(local_path("file:///a/b"), Some(PathBuf::from("/a/b")));
        assert_eq!(local_path("file:/a/b"), Some(PathBuf::from("/a/b")));
        assert_eq!(local_path("file://host/a"), None);
        assert_eq!(local_path("a/b"), Some(PathBuf::from("a/b")));
    }
}
