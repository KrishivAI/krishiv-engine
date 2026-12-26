// SPDX-License-Identifier: Apache-2.0
//! Which places a catalog's root may be, in embedded and in server mode.
#![expect(clippy::unwrap_used, reason = "test helpers")]

use super::*;

const KEY: &str = "krishiv.catalog.lake.uri";

fn stores(mode: DeclMode, settings: &[(&str, &str)]) -> CatalogStores {
    let mut config = Config::new();
    for (key, value) in settings {
        config.set(key, value).unwrap();
    }
    let io = IoScheduler::new(krishiv_io::IoConfig::default());
    CatalogStores::new(mode, &config, &io).unwrap()
}

/// A folder whose own path holds no link, so what is opened is what is written.
fn folder() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().canonicalize().unwrap();
    (dir, path.to_str().unwrap().to_owned())
}

fn refusal(stores: &CatalogStores, uri: &str) -> String {
    let error = stores.open(KEY, uri).unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    let shown = error.to_string();
    assert!(shown.contains(KEY), "{shown}");
    shown
}

#[test]
fn embedded_opens_a_path_and_a_file_uri() {
    let (_dir, path) = folder();
    let stores = stores(DeclMode::Embedded, &[]);
    for uri in [
        path.clone(),
        format!("file:{path}"),
        format!("file://{path}"),
    ] {
        let root = stores.open(KEY, &uri).unwrap();
        assert_eq!(format!("/{}", root.path), path, "{uri}");
        assert!(root.display.ends_with(&path), "{}", root.display);
    }
}

#[test]
fn a_path_with_parent_steps_is_refused() {
    let (_dir, path) = folder();
    let stores = stores(DeclMode::Embedded, &[]);
    let shown = refusal(&stores, &format!("{path}/a/../b"));
    assert!(shown.contains("without `..`"), "{shown}");
}

#[test]
fn a_server_opens_only_its_allowed_roots() {
    let (_dir, path) = folder();
    let (_other, outside) = folder();
    std::fs::create_dir(format!("{path}/lake")).unwrap();
    let stores = stores(
        DeclMode::Server,
        &[("krishiv.io.local.allowedRoots", &path)],
    );
    let root = stores.open(KEY, &format!("{path}/lake")).unwrap();
    assert_eq!(
        root.path.as_ref(),
        format!("{}/lake", path.trim_start_matches('/'))
    );
    let shown = refusal(&stores, &outside);
    assert!(shown.contains("krishiv.io.local.allowedRoots"), "{shown}");
}

#[test]
fn a_server_without_allowed_places_opens_nothing() {
    let (_dir, path) = folder();
    let stores = stores(DeclMode::Server, &[]);
    refusal(&stores, &path);
    refusal(&stores, "s3://bucket/lake");
}

#[test]
fn a_link_out_of_an_allowed_root_is_refused() {
    let (_dir, path) = folder();
    let (_other, outside) = folder();
    std::os::unix::fs::symlink(&outside, format!("{path}/link")).unwrap();
    let stores = stores(
        DeclMode::Server,
        &[("krishiv.io.local.allowedRoots", &path)],
    );
    refusal(&stores, &format!("{path}/link"));
}

#[test]
fn a_refusal_shows_no_credentials() {
    let stores = stores(DeclMode::Server, &[]);
    let shown = refusal(&stores, "s3://user:hunter2@bucket/lake");
    assert!(!shown.contains("hunter2"), "{shown}");
}
