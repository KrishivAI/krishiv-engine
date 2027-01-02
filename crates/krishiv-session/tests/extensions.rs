// SPDX-License-Identifier: Apache-2.0
//! `INSTALL`, `LOAD` and `SHOW EXTENSIONS` (ADR 0064). `data/unsigned.kext` is a ZIP file, stored without
//! compression, of a manifest (`acme_geo` 1.2.0) and an empty WebAssembly component.
//! `data/builtin-name.kext` and `data/unknown-type.kext` differ from it in the function they declare.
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
    assert_eq!(
        listed[0][2],
        krishiv_ext_package::Digest::of(PACKAGE).to_string()
    );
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
fn tiers_and_store_addresses_are_not_supported_yet() {
    let s = Setup::new().session(&[UNSIGNED]);
    for sql in [
        "INSTALL geo",
        "INSTALL geo FROM core",
        "INSTALL geo FROM community",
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

/// Where `LOAD` stops when every check has passed: nothing here can run a component yet.
const NO_HOST: &str = "WebAssembly host";

#[test]
fn load_checks_the_package_again_and_stops_before_running_it() {
    let setup = Setup::new();
    let s = setup.session(&[UNSIGNED]);
    let file = setup.path("in/geo.kext");
    refused(&s, "LOAD acme_geo", "KRISHIV_EXTENSION_NOT_AVAILABLE");
    // A file is loaded without being installed.
    for sql in [
        format!("LOAD '{file}'"),
        format!("LOAD EXTENSION 'file://{file}'"),
    ] {
        refused(&s, &sql, NO_HOST);
        refused(&s, &sql, "KRISHIV_UNSUPPORTED_FEATURE");
    }
    assert!(run(&s, "SHOW EXTENSIONS").unwrap().is_empty());
    run(&s, &format!("INSTALL acme_geo FROM '{file}'")).unwrap();
    for sql in ["LOAD acme_geo", "LOAD EXTENSION ACME_geo"] {
        refused(&s, sql, NO_HOST);
    }
    // No function was added.
    assert!(run(&s, "SELECT acme_distance(1D, 2D)").is_err());
    // What one engine accepted, an engine with stricter settings refuses.
    let strict = setup.session(&[]);
    for sql in ["LOAD acme_geo".to_owned(), format!("LOAD '{file}'")] {
        refused(&strict, &sql, "the package is not signed");
    }
    refused(&s, "LOAD other", "KRISHIV_EXTENSION_NOT_AVAILABLE");
    refused(
        &s,
        &format!("LOAD '{}'", setup.path("in/none.kext")),
        "KRISHIV_EXTENSION_NOT_AVAILABLE",
    );
    for address in ["https://example.com/geo.kext", "s3://bucket/geo.kext"] {
        refused(&s, &format!("LOAD '{address}'"), "LOAD from an address");
    }
}

#[test]
fn load_refuses_functions_the_session_cannot_add() {
    let setup = Setup::new();
    let s = setup.session(&[UNSIGNED]);
    for (package, part) in [
        (
            include_bytes!("data/builtin-name.kext").as_slice(),
            "the function abs has the name of a built-in function",
        ),
        (
            include_bytes!("data/unknown-type.kext").as_slice(),
            "a type of the function acme_distance is not valid",
        ),
    ] {
        fs::write(setup.path("in/geo.kext"), package).unwrap();
        let sql = format!("LOAD '{}'", setup.path("in/geo.kext"));
        refused(&s, &sql, part);
        refused(&s, &sql, "KRISHIV_EXTENSION_INVALID");
    }
}

#[test]
fn load_needs_manage_on_the_cluster_and_its_paths() {
    let setup = Setup::new();
    let install = format!("INSTALL acme_geo FROM '{}'", setup.path("in/geo.kext"));
    run(&setup.session(&[UNSIGNED]), &install).unwrap();
    let no_manage = Session::builder()
        .runtime(setup.runtime(&[UNSIGNED]))
        .access_policy(Arc::new(NoManage))
        .build()
        .unwrap();
    // Refused the same way whether or not there is such an extension or file.
    for target in ["acme_geo", "other", "'/none.kext'"] {
        let sql = format!("LOAD {target}");
        refused(&no_manage, &sql, "KRISHIV_INSUFFICIENT_PERMISSIONS");
    }
    let roots = setup.path("in");
    let by_roots = setup.session(&[UNSIGNED, ("krishiv.io.local.allowedRoots", &roots)]);
    let outside = format!("LOAD '{}'", setup.path("out/geo.kext"));
    refused(&by_roots, &outside, "KRISHIV_INSUFFICIENT_PERMISSIONS");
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

/// `INSTALL` from a web address. The store clients allow `http://` for this machine only, so the tests use it.
#[cfg(feature = "cloud")]
mod download {
    use std::io::{BufRead, BufReader, Write};
    use std::sync::Mutex;

    use super::*;

    /// A plain web server on this machine: it answers `GET` with the whole file or 404 and any other request with
    /// 405. It logs the request lines.
    fn serve(files: Vec<(&'static str, Vec<u8>)>) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let log = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&log);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut header = String::new();
                while reader.read_line(&mut header).unwrap_or(0) > 0 && !header.trim().is_empty() {
                    header.clear();
                }
                let file = request
                    .strip_prefix("GET /")
                    .and_then(|rest| rest.split_once(' '))
                    .map(|(name, _)| files.iter().find(|(file, _)| *file == name));
                let (status, body) = match file {
                    Some(Some((_, body))) => ("200 OK", body.as_slice()),
                    Some(None) => ("404 Not Found", &[][..]),
                    None => ("405 Method Not Allowed", &[][..]),
                };
                seen.lock().unwrap().push(request.trim().to_owned());
                let head = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                // The client may close the connection before it has read the body.
                let _ = stream.write_all(head.as_bytes());
                let _ = stream.write_all(body);
            }
        });
        (address, log)
    }

    #[test]
    fn a_package_is_installed_from_a_web_server() {
        let setup = Setup::new();
        let (address, log) = serve(vec![("geo.kext", PACKAGE.to_vec())]);
        let install = format!("INSTALL acme_geo FROM '{address}/geo.kext'");
        // Without a bundle the package is unsigned, and that is refused by default.
        refused(&setup.session(&[]), &install, "is not signed");
        let s = setup.session(&[UNSIGNED]);
        assert!(run(&s, "SHOW EXTENSIONS").unwrap().is_empty());
        run(&s, &install).unwrap();
        assert_eq!(run(&s, "SHOW EXTENSIONS").unwrap()[0][0], "acme_geo");
        let seen = log.lock().unwrap();
        assert_eq!(seen.len(), 4, "{seen:?}");
        assert!(seen[0].starts_with("GET /geo.kext "), "{seen:?}");
        assert!(
            seen[1].starts_with("GET /geo.kext.sigstore.json "),
            "{seen:?}"
        );
    }

    #[test]
    fn a_bundle_from_the_server_is_checked() {
        let setup = Setup::new();
        let (address, _) = serve(vec![
            ("geo.kext", PACKAGE.to_vec()),
            ("geo.kext.sigstore.json", b"{}".to_vec()),
            ("big.kext", PACKAGE.to_vec()),
            ("big.kext.sigstore.json", vec![b' '; (1 << 20) + 1]),
        ]);
        let s = setup.session(&[]);
        for (file, part) in [
            ("geo.kext", "the signature could not be verified"),
            ("big.kext", "the bundle is too large"),
        ] {
            let sql = format!("INSTALL acme_geo FROM '{address}/{file}'");
            refused(&s, &sql, part);
            refused(&s, &sql, "KRISHIV_EXTENSION_INVALID");
        }
        assert!(run(&s, "SHOW EXTENSIONS").unwrap().is_empty());
    }

    #[test]
    fn a_missing_or_too_large_package_stops_before_its_bundle() {
        let setup = Setup::new();
        let (address, log) = serve(vec![("geo.kext", PACKAGE.to_vec())]);
        let s = setup.session(&[UNSIGNED, ("krishiv.extensions.maxPackageBytes", "10")]);
        let missing = format!("INSTALL acme_geo FROM '{address}/none.kext'");
        refused(&s, &missing, "KRISHIV_EXTENSION_NOT_AVAILABLE");
        let large = format!("INSTALL acme_geo FROM '{address}/geo.kext'");
        refused(&s, &large, "more than the limit of 10");
        let seen = log.lock().unwrap();
        assert!(
            seen.iter().all(|r| !r.contains("sigstore")),
            "a bundle was requested: {seen:?}"
        );
    }

    /// Denies reading paths that end in a suffix.
    struct NoRead(&'static str);

    impl AccessPolicy for NoRead {
        fn version(&self) -> PolicyVersion {
            NoManage.version()
        }

        fn check<'a>(
            &'a self,
            _: &'a Principal,
            securable: &'a Securable,
            privilege: Privilege,
        ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
            let denied = privilege == Privilege::Select
                && matches!(securable, Securable::Path(path) if path.as_plain().is_some_and(|p| p.ends_with(self.0)));
            let decision = if denied {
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
    fn a_denied_address_is_never_requested() {
        let setup = Setup::new();
        let (address, log) = serve(vec![("geo.kext", PACKAGE.to_vec())]);
        let policies: [Arc<dyn AccessPolicy>; 3] = [
            Arc::new(NoManage),
            Arc::new(NoRead(".kext")),
            Arc::new(NoRead(".sigstore.json")),
        ];
        for policy in policies {
            let s = Session::builder()
                .runtime(setup.runtime(&[UNSIGNED]))
                .access_policy(policy)
                .build()
                .unwrap();
            let sql = format!("INSTALL acme_geo FROM '{address}/geo.kext'");
            refused(&s, &sql, "KRISHIV_INSUFFICIENT_PERMISSIONS");
        }
        assert!(log.lock().unwrap().is_empty());
    }

    #[test]
    fn plain_http_to_another_machine_is_refused() {
        let s = Setup::new().session(&[UNSIGNED]);
        let sql = "INSTALL acme_geo FROM 'http://example.com/geo.kext'";
        refused(&s, sql, "http:// paths to a host other than the loopback");
    }
}
