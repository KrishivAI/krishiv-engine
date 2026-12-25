// SPDX-License-Identifier: Apache-2.0
//! `INSTALL` and `SHOW EXTENSIONS` (ADR 0064). `data/unsigned.kext` is a ZIP file, stored without
//! compression, of a manifest (`acme_geo` 1.2.0) and an empty WebAssembly component.
// Unix only: a case plants a symbolic link and the paths are Unix paths.
#![cfg(unix)]
#![cfg(test)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, BoxFuture, EngineRuntime, PathPrefixPolicy,
    PolicyVersion, Principal, Privilege, Securable, Session,
};

const PACKAGE: &[u8] = include_bytes!("data/unsigned.kext");

/// A folder with a package in `in/`, one in `out/` and a store in `store/`, links resolved.
struct Setup {
    _folder: tempfile::TempDir,
    root: PathBuf,
}

impl Setup {
    fn new() -> Self {
        let folder = tempfile::tempdir().unwrap();
        let root = folder.path().canonicalize().unwrap();
        for name in ["in", "out"] {
            fs::create_dir(root.join(name)).unwrap();
            fs::write(root.join(name).join("geo.kext"), PACKAGE).unwrap();
        }
        Self {
            _folder: folder,
            root,
        }
    }

    fn path(&self, name: &str) -> String {
        self.root.join(name).to_str().unwrap().to_owned()
    }

    fn runtime(&self, config: &[(&str, &str)]) -> Arc<EngineRuntime> {
        let start =
            EngineRuntime::builder().config("krishiv.extensions.directory", self.path("store"));
        let with = config.iter().fold(start, |b, (k, v)| b.config(*k, *v));
        with.build().unwrap()
    }

    fn session(&self, config: &[(&str, &str)]) -> Session {
        Session::builder()
            .runtime(self.runtime(config))
            .build()
            .unwrap()
    }
}

const UNSIGNED: (&str, &str) = ("krishiv.extensions.allowUnsigned", "true");

fn run(s: &Session, sql: &str) -> Result<Vec<Vec<String>>, KrishivError> {
    let batches = block_on(async { s.sql(sql).await?.collect().await })?;
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let columns = batch.columns().iter();
            rows.push(
                columns
                    .map(|c| match c.as_string_view_opt() {
                        Some(view) => view.value(row).to_owned(),
                        None => c.as_string::<i32>().value(row).to_owned(),
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

fn refused(s: &Session, sql: &str, part: &str) {
    let e = run(s, sql).unwrap_err().to_string();
    assert!(e.contains(part), "{sql}: {e}");
}

#[test]
fn an_installed_package_is_listed_in_every_session() {
    let setup = Setup::new();
    let s = setup.session(&[UNSIGNED]);
    assert!(run(&s, "SHOW EXTENSIONS").unwrap().is_empty());
    let install = format!("INSTALL ACME_geo FROM '{}'", setup.path("in/geo.kext"));
    assert!(run(&s, &install).unwrap().is_empty());
    let listed = run(&s, "SHOW EXTENSIONS").unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0][..2], ["acme_geo", "1.2.0"]);
    assert_eq!(listed[0][2].len(), 64);
    let other = setup.session(&[]);
    assert_eq!(run(&other, "SHOW EXTENSIONS").unwrap(), listed);
    // The same file again, also as a `file:` address, changes nothing.
    let again = format!(
        "FORCE INSTALL acme_geo FROM 'file://{}' VERSION '1.2.0'",
        setup.path("in/geo.kext")
    );
    run(&s, &again).unwrap();
    assert_eq!(run(&s, "SHOW EXTENSIONS").unwrap(), listed);
}

#[test]
fn a_package_that_fails_a_check_is_not_stored() {
    let setup = Setup::new();
    let from = format!("FROM '{}'", setup.path("in/geo.kext"));
    let strict = setup.session(&[]);
    refused(
        &strict,
        &format!("INSTALL acme_geo {from}"),
        "KRISHIV_EXTENSION_INVALID",
    );
    let s = setup.session(&[UNSIGNED]);
    refused(
        &s,
        &format!("INSTALL other {from}"),
        "KRISHIV_EXTENSION_INVALID",
    );
    refused(
        &s,
        &format!("INSTALL acme_geo {from} VERSION '9.0.0'"),
        "KRISHIV_EXTENSION_INVALID",
    );
    refused(
        &s,
        &format!("INSTALL acme_geo FROM '{}'", setup.path("in/none.kext")),
        "KRISHIV_EXTENSION_NOT_AVAILABLE",
    );
    assert!(run(&s, "SHOW EXTENSIONS").unwrap().is_empty());
    assert!(!Path::new(&setup.path("store")).exists());
}

#[test]
fn sources_that_are_not_files_are_not_supported_yet() {
    let s = Setup::new().session(&[UNSIGNED]);
    for sql in [
        "INSTALL geo",
        "INSTALL geo FROM core",
        "INSTALL geo FROM community",
        "INSTALL geo FROM 'https://example.com/geo.kext'",
        "INSTALL geo FROM 's3://bucket/geo.kext'",
    ] {
        refused(&s, sql, "KRISHIV_UNSUPPORTED_FEATURE");
    }
}

#[test]
fn a_package_outside_the_callers_paths_is_refused() {
    const DENIED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";
    let setup = Setup::new();
    std::os::unix::fs::symlink(setup.path("out/geo.kext"), setup.path("in/link.kext")).unwrap();
    std::os::unix::fs::symlink(
        setup.path("out/geo.kext"),
        setup.path("in/geo.kext.sigstore.json"),
    )
    .unwrap();
    let roots = setup.path("in");
    let policy = PathPrefixPolicy::new([&roots], Arc::new(AllowAll)).unwrap();
    let by_policy = Session::builder()
        .runtime(setup.runtime(&[UNSIGNED]))
        .access_policy(Arc::new(policy))
        .build()
        .unwrap();
    let by_roots = setup.session(&[UNSIGNED, ("krishiv.io.local.allowedRoots", &roots)]);
    for s in [&by_policy, &by_roots] {
        // `in/geo.kext` itself is inside, but its bundle is a link to a file outside.
        for file in ["out/geo.kext", "in/link.kext", "in/geo.kext"] {
            let sql = format!("INSTALL acme_geo FROM '{}'", setup.path(file));
            let e = run(s, &sql).unwrap_err().to_string();
            assert!(e.contains(DENIED), "{file}: {e}");
            // The denial does not tell where a link leads.
            assert!(
                file.starts_with("out") || !e.contains(&setup.path("out")),
                "{file}: {e}"
            );
        }
    }
    fs::remove_file(setup.path("in/geo.kext.sigstore.json")).unwrap();
    for s in [&by_policy, &by_roots] {
        let sql = format!("INSTALL acme_geo FROM '{}'", setup.path("in/geo.kext"));
        run(s, &sql).unwrap();
    }
}

/// Allows everything but `MANAGE`.
struct NoManage;

impl AccessPolicy for NoManage {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = if privilege == Privilege::Manage {
            AccessDecision::Deny {
                reason: "private".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn install_needs_manage_on_the_cluster() {
    let setup = Setup::new();
    let s = Session::builder()
        .runtime(setup.runtime(&[UNSIGNED]))
        .access_policy(Arc::new(NoManage))
        .build()
        .unwrap();
    // Refused the same way whether or not the file exists.
    for (force, file) in [("", "in/geo.kext"), ("FORCE ", "in/geo.kext"), ("", "none")] {
        let sql = format!("{force}INSTALL acme_geo FROM '{}'", setup.path(file));
        refused(&s, &sql, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    }
    assert!(!Path::new(&setup.path("store")).exists());
}

/// A file of our release 0.3.2 with the attestation our release workflow made for it. Only a workflow run
/// can sign, so there is no signed package here: this file is refused right after its signature.
#[test]
fn install_verifies_the_bundle_next_to_the_file() {
    const FILE: &[u8] =
        include_bytes!("../../krishiv-ext-package/tests/data/krishiv-0.3.2-SHA256SUMS");
    const BUNDLE: &[u8] =
        include_bytes!("../../krishiv-ext-package/tests/data/krishiv-0.3.2.sigstore.json");
    const ALLOWED: &str = r#"[{ repository = "KrishivAI/krishiv-engine", repository_id = 1422194682, workflow = ".github/workflows/publish-release-assets.yml", ref = "refs/tags/v*", names = ["acme_*"] }]"#;
    let setup = Setup::new();
    let s = setup.session(&[("krishiv.extensions.allowed", ALLOWED)]);
    let sql = format!("INSTALL sums FROM '{}'", setup.path("in/sums.kext"));
    let install = |file: &[u8]| {
        fs::write(setup.path("in/sums.kext"), file).unwrap();
        run(&s, &sql).unwrap_err().to_string()
    };
    let unsigned = install(FILE);
    fs::write(setup.path("in/sums.kext.sigstore.json"), BUNDLE).unwrap();
    let signed = install(FILE);
    let changed = install(&[FILE, b"x"].concat());
    for (error, part) in [
        (&unsigned, "the package is not signed"),
        (&signed, "the package file is not valid"),
        (&changed, "the signature could not be verified"),
    ] {
        assert!(error.contains(part), "{part}: {error}");
    }
    assert!(!Path::new(&setup.path("store")).exists());
}
