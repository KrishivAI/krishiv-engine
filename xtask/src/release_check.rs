// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask release-check [VERSION]`: a read-only preflight for a release (RELEASING.md, "Release checklist").
//!
//! It publishes nothing and writes nothing. It checks what can be checked from the checkout: the workspace
//! version, that every crate inherits it, that `.github/scripts/publish-crates.txt` names real crates in
//! dependency order, that the changelog has the section (or fragments to assemble it), that the release
//! workflows and the stability doc exist, that every binary artifact ships its third-party notices, and that
//! the tag is not taken. Every line is `ok` or `FAIL`; any
//! `FAIL` makes the command exit non-zero.

#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::Command;

/// The released builder names of the generated function surfaces (ADR 0063, design D7).
const RELEASED_NAMES: &str = "crates/krishiv-functions/src/surfaces/released-names.json";

/// The test of the released names file, run in strict mode (every builder listed, none changed). The write
/// switch is removed from the environment: a shell that kept it from release step 1 would make the test
/// rewrite the file and pass without checking.
fn released_names_command(root: &Path) -> Command {
    let mut cmd = Command::new("cargo");
    cmd.args([
        "test",
        "--locked",
        "-p",
        "krishiv-functions",
        "released_names_match_the_tree",
        "--",
        "--exact",
        "surfaces::released::tests::released_names_match_the_tree",
    ])
    .env("KRISHIV_RELEASE_CHECK", "1")
    .env_remove("KRISHIV_WRITE_RELEASED_NAMES")
    .current_dir(root);
    cmd
}

/// Whether that test ran (exactly one) and passed; a filter that matches nothing exits 0, so a renamed test
/// would otherwise turn the check green.
fn released_names_match(root: &Path) -> bool {
    released_names_command(root).output().is_ok_and(|o| {
        o.status.success() && String::from_utf8_lossy(&o.stdout).contains("1 passed")
    })
}

/// Files a release depends on; a missing one is a failed check.
const REQUIRED_FILES: &[&str] = &[
    "RELEASING.md",
    "CHANGELOG.md",
    "docs/concepts/stability.md",
    ".github/workflows/release.yml",
    ".github/workflows/publish-pypi.yml",
    ".github/workflows/publish-crates.yml",
    ".github/workflows/publish-testpypi.yml",
    ".github/scripts/publish-crates.txt",
    NOTICES_SCRIPT,
];

/// The script that writes a binary artifact's third-party notices (crates linked in, their license texts).
const NOTICES_SCRIPT: &str = ".github/scripts/third_party_notices.py";

/// Where each binary artifact gets its third-party notices: (file, text it must contain, artifact).
/// The release bundle check fails a release whose wheels or CLI binaries lack them.
const NOTICES_USES: &[(&str, &str, &str)] = &[
    (
        ".github/workflows/wheels.yml",
        "third_party_notices.py",
        "the wheels",
    ),
    (
        ".github/workflows/binaries.yml",
        "third_party_notices.py",
        "the CLI binaries",
    ),
    (
        ".github/scripts/node-addon-build.sh",
        "third_party_notices.py",
        "the npm engine packages",
    ),
    (
        "docker/Dockerfile",
        "third_party_notices.py",
        "the container image",
    ),
    (
        ".github/workflows/release.yml",
        "THIRD-PARTY-NOTICES.txt",
        "the release bundle",
    ),
];

/// `X.Y.Z` with an optional `-pre` suffix: the shape cargo and PyPI both accept here.
pub(crate) fn is_version(v: &str) -> bool {
    let (core, pre) = v.split_once('-').map_or((v, None), |(c, p)| (c, Some(p)));
    let parts: Vec<&str> = core.split('.').collect();
    parts.len() == 3
        && parts
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
        && pre.is_none_or(|p| {
            !p.is_empty() && p.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.')
        })
}

/// The npm package's own version and its lockfile's two root entries (`version`, `packages[""].version`), which
/// follow the workspace version: the package refuses an engine binary of another version.
pub(crate) const JS_VERSION_FILES: &[&str] = &["js/package.json", "js/package-lock.json"];

/// The root versions of an npm `package.json` or `package-lock.json` (one or two values).
pub(crate) fn js_versions(text: &str) -> Result<Vec<String>, String> {
    let v: serde_json::Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for found in [
        v.get("version"),
        v.get("packages")
            .and_then(|p| p.get(""))
            .and_then(|r| r.get("version")),
    ]
    .into_iter()
    .flatten()
    {
        out.push(
            found
                .as_str()
                .ok_or("a version that is not a string")?
                .to_owned(),
        );
    }
    Ok(out)
}

/// The pure-Python packages that ship in lockstep with the engine: each one's `[project] version` and its exact
/// `krishiv[dbapi]==` pin follow the workspace version.
pub(crate) const PY_VERSION_FILES: &[&str] = &["integrations/krishiv-sqlalchemy/pyproject.toml"];

/// The byte ranges of those two version numbers in such a `pyproject.toml`.
pub(crate) fn python_version_spans(text: &str) -> Vec<(usize, usize)> {
    const PIN: &str = "\"krishiv[dbapi]==";
    let mut spans = Vec::new();
    let mut in_project = false;
    let mut start = 0;
    for line in text.split_inclusive('\n') {
        if line.trim_start().starts_with('[') {
            in_project = line.trim() == "[project]";
        }
        if in_project {
            if let Some((lo, hi)) = crate::release_bump::version_value(line) {
                spans.push((start + lo, start + hi));
            } else if let Some(at) = line.find(PIN) {
                let lo = at + PIN.len();
                if let Some(len) = line[lo..].find('"') {
                    spans.push((start + lo, start + lo + len));
                }
            }
        }
        start += line.len();
    }
    spans
}

/// The npm scope of every package (the `@krishiv` scope belongs to someone else): the platform packages are
/// `@krishivai/engine-<platform>`, one per `js/npm/<platform>`.
pub(crate) const NPM_SCOPE: &str = "@krishivai";

/// The main npm package: npm refuses the unscoped name `krishiv` as too similar to another package.
const NPM_MAIN_PACKAGE: &str = "@krishivai/krishiv";

/// The `name` of an npm `package.json`.
fn npm_name(text: &str) -> Result<String, String> {
    let v: serde_json::Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
    v.get("name")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "no name".to_owned())
}

/// The workspace version from the root manifest.
pub(crate) fn workspace_version(root_manifest: &str) -> Result<String, String> {
    let doc: toml::Table = toml::from_str(root_manifest).map_err(|e| format!("Cargo.toml: {e}"))?;
    doc.get("workspace")
        .and_then(|w| w.get("package"))
        .and_then(|p| p.get("version"))
        .and_then(toml::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| "Cargo.toml: no [workspace.package] version".to_owned())
}

/// Crates published as experimental under their own `0.0.x` version, with no semver promise (owner decision
/// 2026-12-21 11:35): they need not inherit the workspace version. Their dependents pin them with `=`.
const EXPERIMENTAL_VERSION: &[&str] = &["krishiv-connector-sdk"];

/// The crates whose manifest names an experimental crate without `version = "=<its version>"`: a release
/// builds a dependent against the version it pins, so a pin that lags the crate's source ships a mismatch.
/// Every dependency table is read as TOML (`[dependencies]`, `[dev-dependencies]`, `[build-dependencies]`,
/// their target-specific forms and the workspace root's `[workspace.dependencies]`, named `(workspace)`),
/// in the short, inline-table and `[dependencies.name]` forms. An entry of `workspace = true` is checked
/// at the root's entry.
fn unpinned_experimental(manifests: &BTreeMap<String, String>, root: Option<&str>) -> Vec<String> {
    let mut bad = Vec::new();
    let parse = |m: &str| toml::from_str::<toml::Table>(m).ok();
    for name in EXPERIMENTAL_VERSION {
        let Some(version) = manifests.get(*name).and_then(|m| own_version(m)) else {
            continue;
        };
        let want = format!("={version}");
        // The short form is `name = "=0.0.2"`; the long ones carry `version = "=0.0.2"`.
        let pinned = |dep: &toml::Value| {
            dep.as_str().or_else(|| {
                dep.as_table()
                    .and_then(|t| t.get("version"))
                    .and_then(toml::Value::as_str)
            }) == Some(want.as_str())
        };
        // A dependency is the crate by its key or, renamed, by its `package` value.
        let names_it = |key: &str, dep: &toml::Value| {
            key == *name
                || dep
                    .as_table()
                    .and_then(|t| t.get("package"))
                    .and_then(toml::Value::as_str)
                    == Some(*name)
        };
        let root_table = root.and_then(parse);
        let root_dep = root_table
            .as_ref()
            .and_then(|r| r.get("workspace")?.get("dependencies")?.as_table())
            .and_then(|deps| deps.iter().find(|(k, d)| names_it(k, d)).map(|(_, d)| d));
        if root_dep.is_some_and(|d| !pinned(d)) {
            bad.push(format!("(workspace) -> {name}"));
        }
        for (dependent, manifest) in manifests {
            if dependent == name {
                continue;
            }
            let Some(doc) = parse(manifest) else {
                continue;
            };
            let mut tables = Vec::new();
            for key in ["dependencies", "dev-dependencies", "build-dependencies"] {
                tables.extend(doc.get(key).and_then(toml::Value::as_table));
                for target in doc
                    .get("target")
                    .and_then(toml::Value::as_table)
                    .into_iter()
                    .flat_map(toml::map::Map::values)
                {
                    tables.extend(target.get(key).and_then(toml::Value::as_table));
                }
            }
            let uses_loosely = tables.iter().any(|t| {
                t.iter().filter(|(k, d)| names_it(k, d)).any(|(_, dep)| {
                    let inherits = dep
                        .as_table()
                        .and_then(|d| d.get("workspace"))
                        .and_then(toml::Value::as_bool)
                        == Some(true);
                    if inherits {
                        root_dep.is_none_or(|d| !pinned(d))
                    } else {
                        !pinned(dep)
                    }
                })
            });
            if uses_loosely {
                bad.push(format!("{dependent} -> {name}"));
            }
        }
    }
    bad
}

/// A crate's own `package.version`.
fn own_version(manifest: &str) -> Option<String> {
    toml::from_str::<toml::Table>(manifest)
        .ok()?
        .get("package")?
        .get("version")?
        .as_str()
        .map(str::to_owned)
}

/// True when a crate manifest takes its version from the workspace.
fn inherits_version(manifest: &str) -> bool {
    toml::from_str::<toml::Table>(manifest)
        .ok()
        .and_then(|d| {
            d.get("package")?
                .get("version")?
                .get("workspace")?
                .as_bool()
        })
        .unwrap_or(false)
}

/// Adds the `krishiv*` packages named by one dependency table; a renamed dependency counts under its
/// `package` value.
fn table_deps(table: &toml::Table, out: &mut BTreeSet<String>) {
    for (key, spec) in table {
        let package = spec
            .get("package")
            .and_then(toml::Value::as_str)
            .unwrap_or(key);
        if package.starts_with("krishiv") {
            out.insert(package.to_owned());
        }
    }
}

/// The `krishiv*` crates a manifest depends on at build or run time (not dev-dependencies), by package
/// name, including `[target.*.dependencies]` and renamed dependencies.
fn internal_deps(manifest: &str) -> BTreeSet<String> {
    let Ok(doc) = toml::from_str::<toml::Table>(manifest) else {
        return BTreeSet::new();
    };
    let mut out = BTreeSet::new();
    let sections = ["dependencies", "build-dependencies"];
    for section in sections {
        if let Some(t) = doc.get(section).and_then(toml::Value::as_table) {
            table_deps(t, &mut out);
        }
    }
    if let Some(targets) = doc.get("target").and_then(toml::Value::as_table) {
        for target in targets.values() {
            for section in sections {
                if let Some(t) = target.get(section).and_then(toml::Value::as_table) {
                    table_deps(t, &mut out);
                }
            }
        }
    }
    out
}

/// The crates in the text of `.github/scripts/publish-crates.txt`, in its order.
fn listed_crates(list: &str) -> Vec<String> {
    list.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(str::to_owned)
        .collect()
}

/// The dependencies, also optional ones, of a crate for crates.io on a crate of this workspace that is not for
/// crates.io, as `(crate, dependency)`: cargo refuses to upload the first of the two.
///
/// # Errors
/// Returns an error when the list or the manifest of a listed crate cannot be read.
pub(crate) fn unlisted_dependencies(root: &Path) -> Result<Vec<(String, String)>, String> {
    let read =
        |path: &str| std::fs::read_to_string(root.join(path)).map_err(|e| format!("{path}: {e}"));
    let listed = listed_crates(&read(".github/scripts/publish-crates.txt")?);
    let mut found = Vec::new();
    for name in &listed {
        let deps = internal_deps(&read(&format!("crates/{name}/Cargo.toml"))?);
        // A `krishiv*` crate without a folder here, such as `krishiv-client`, comes from crates.io.
        let ours = |d: &String| root.join("crates").join(d).is_dir();
        let unlisted = deps.into_iter().filter(|d| ours(d) && !listed.contains(d));
        found.extend(unlisted.map(|d| (name.clone(), d)));
    }
    Ok(found)
}

/// Crates of `order` that depend on a crate listed after them (or not listed), as `(crate, dependency)`.
fn order_violations(
    order: &[String],
    deps: &BTreeMap<String, BTreeSet<String>>,
) -> Vec<(String, String)> {
    let position: BTreeMap<&str, usize> = order
        .iter()
        .enumerate()
        .map(|(i, n)| (n.as_str(), i))
        .collect();
    let mut bad = Vec::new();
    for (i, name) in order.iter().enumerate() {
        for dep in deps.get(name).into_iter().flatten() {
            match position.get(dep.as_str()) {
                Some(&j) if j > i => bad.push((name.clone(), dep.clone())),
                None => bad.push((name.clone(), format!("{dep} (not in the list)"))),
                _ => {}
            }
        }
    }
    bad
}

/// Whether the changelog has a `## <version>` section.
fn has_section(changelog: &str, version: &str) -> bool {
    let heading = format!("## {version}");
    changelog.lines().any(|l| l.trim_end() == heading)
}

#[derive(Default)]
struct Report {
    lines: Vec<String>,
    failed: usize,
}

impl Report {
    fn check(&mut self, ok: bool, what: impl Into<String>) {
        let what = what.into();
        if !ok {
            self.failed += 1;
        }
        self.lines
            .push(format!("{} {what}", if ok { "ok  " } else { "FAIL" }));
    }
}

/// Entry point of `cargo xtask release-check [VERSION]`.
///
/// # Errors
/// Returns the failed checks, or a message when a file cannot be read.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let (version, r) = check(root, flags)?;
    for l in &r.lines {
        println!("{l}");
    }
    if r.failed == 0 {
        println!("release-check: {version} is ready to hand to the owner");
        Ok(())
    } else {
        Err(format!("release-check: {} check(s) failed", r.failed))
    }
}

/// Runs every check; returns the release version and the report.
fn check(root: &Path, flags: &[&str]) -> Result<(String, Report), String> {
    let read = |p: &str| std::fs::read_to_string(root.join(p)).map_err(|e| format!("{p}: {e}"));
    let current = workspace_version(&read("Cargo.toml")?)?;
    let version = match flags {
        [] => current.clone(),
        [v] => (*v).to_owned(),
        other => return Err(format!("unknown flags {other:?}")),
    };
    let mut r = Report::default();
    r.check(
        is_version(&version),
        format!("{version} is a version (X.Y.Z[-pre])"),
    );
    r.check(
        current == version,
        format!("[workspace.package] version is {current} (release is {version})"),
    );

    for f in REQUIRED_FILES {
        r.check(root.join(f).is_file(), format!("{f} exists"));
    }
    for f in JS_VERSION_FILES {
        if root.join(f).is_file() {
            let found = js_versions(&read(f)?).map_err(|e| format!("{f}: {e}"))?;
            r.check(
                !found.is_empty() && found.iter().all(|v| *v == current),
                format!("{f} version is the workspace's {current} (found {found:?})"),
            );
        }
    }

    for f in PY_VERSION_FILES {
        if root.join(f).is_file() {
            let text = read(f)?;
            let found: Vec<&str> = python_version_spans(&text)
                .into_iter()
                .map(|(lo, hi)| &text[lo..hi])
                .collect();
            r.check(
                found.len() == 2 && found.iter().all(|v| *v == current),
                format!(
                    "{f} version and krishiv pin are the workspace's {current} (found {found:?})"
                ),
            );
        }
    }

    if root.join("js/package.json").is_file() {
        let name =
            npm_name(&read("js/package.json")?).map_err(|e| format!("js/package.json: {e}"))?;
        r.check(
            name == NPM_MAIN_PACKAGE,
            format!("js/package.json is the package {NPM_MAIN_PACKAGE} (found {name})"),
        );
    }
    // `js/npm` is optional (no npm packages yet); any other failure to list it is an error, not a pass.
    let platform_dir = match std::fs::read_dir(root.join("js/npm")) {
        Ok(entries) => Some(entries),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(format!("js/npm: {e}")),
    };
    if let Some(entries) = platform_dir {
        let mut platforms = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| format!("js/npm: {e}"))?;
            let kind = entry
                .file_type()
                .map_err(|e| format!("js/npm/{}: {e}", entry.file_name().to_string_lossy()))?;
            // A platform is a directory: a stray file (a macOS `.DS_Store`) is not one.
            if kind.is_dir() {
                platforms.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        platforms.sort();
        for platform in platforms {
            let f = format!("js/npm/{platform}/package.json");
            let name = npm_name(&read(&f)?).map_err(|e| format!("{f}: {e}"))?;
            let want = format!("{NPM_SCOPE}/engine-{platform}");
            r.check(name == want, format!("{f} is {want} (found {name})"));
        }
    }

    let expired = crate::patches::expired(root)?;
    r.check(
        expired.is_empty(),
        format!("no [patch] entry is past its end date (ADR 0028; expired: {expired:?})"),
    );

    let mut manifests = BTreeMap::new();
    let entries = std::fs::read_dir(root.join("crates")).map_err(|e| format!("crates: {e}"))?;
    for entry in entries.filter_map(Result::ok) {
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Ok(text) = std::fs::read_to_string(entry.path().join("Cargo.toml")) {
            manifests.insert(name, text);
        }
    }
    let loose: Vec<_> = manifests
        .iter()
        .filter(|(n, m)| !EXPERIMENTAL_VERSION.contains(&n.as_str()) && !inherits_version(m))
        .map(|(n, _)| n.as_str())
        .collect();
    r.check(
        loose.is_empty(),
        format!("every crate inherits the workspace version (not: {loose:?})"),
    );
    let root_manifest = read("Cargo.toml").ok();
    let unpinned = unpinned_experimental(&manifests, root_manifest.as_deref());
    r.check(
        unpinned.is_empty(),
        format!(
            "every dependent of an experimental crate pins its own version with `=` (not: {unpinned:?})"
        ),
    );

    let list = read(".github/scripts/publish-crates.txt").unwrap_or_default();
    // The publishing scripts treat every non-empty line as a package name, so a comment would block them.
    let comments: Vec<_> = list
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with('#'))
        .collect();
    r.check(
        comments.is_empty(),
        format!("publish-crates.txt has no comment lines (the publish scripts read every line as a crate): {comments:?}"),
    );
    let order = listed_crates(&list);
    let unique: BTreeSet<_> = order.iter().collect();
    r.check(
        unique.len() == order.len(),
        "publish-crates.txt has no duplicates",
    );
    let missing: Vec<_> = order
        .iter()
        .filter(|n| !manifests.contains_key(*n))
        .collect();
    r.check(
        missing.is_empty(),
        format!("publish-crates.txt names only crates in crates/ (unknown: {missing:?})"),
    );
    let deps: BTreeMap<_, _> = order
        .iter()
        .filter_map(|n| manifests.get(n).map(|m| (n.clone(), internal_deps(m))))
        .collect();
    let bad = order_violations(&order, &deps);
    r.check(
        bad.is_empty(),
        format!("publish-crates.txt is in dependency order (violations: {bad:?})"),
    );

    let changelog = read("CHANGELOG.md").unwrap_or_default();
    let fragments = crate::changelog::read_fragments(&root.join("changelog.d"));
    let (pending, fragment_error) = match &fragments {
        Ok(f) => (f.len(), String::new()),
        Err(e) => (0, format!("; {e}")),
    };
    r.check(
        fragment_error.is_empty(),
        format!("changelog.d fragments are readable{fragment_error}"),
    );
    r.check(
        has_section(&changelog, &version) || pending > 0,
        format!(
            "CHANGELOG.md has `## {version}` or changelog.d has fragments to assemble ({pending} pending)"
        ),
    );

    for (file, needle, artifact) in NOTICES_USES {
        let text = read(file).unwrap_or_default();
        r.check(
            text.contains(needle),
            format!("third-party notices in {artifact} ({file} names {needle})"),
        );
    }

    if root.join(RELEASED_NAMES).is_file() {
        r.check(
            released_names_match(root),
            format!(
                "{RELEASED_NAMES} lists exactly the generated builders (fix: KRISHIV_WRITE_RELEASED_NAMES={version} cargo test -p krishiv-functions released_names)"
            ),
        );
    }

    let tag = format!("v{version}");
    let listed = Command::new("git")
        .args(["tag", "--list", &tag])
        .current_dir(root)
        .output()
        .map_err(|e| format!("git tag --list: {e}"))
        .and_then(|o| {
            if o.status.success() {
                Ok(String::from_utf8_lossy(&o.stdout).trim().to_owned())
            } else {
                Err(format!(
                    "git tag --list exited with {}: {}",
                    o.status,
                    String::from_utf8_lossy(&o.stderr).trim()
                ))
            }
        });
    match listed {
        Ok(out) => r.check(out.is_empty(), format!("tag {tag} is not taken locally")),
        Err(e) => r.check(false, format!("tag {tag} could not be checked: {e}")),
    }

    Ok((version, r))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_released_names_check_never_writes() {
        let cmd = released_names_command(Path::new("."));
        let envs: Vec<_> = cmd.get_envs().collect();
        assert!(envs.contains(&(std::ffi::OsStr::new("KRISHIV_WRITE_RELEASED_NAMES"), None)));
        let args: Vec<_> = cmd.get_args().collect();
        assert!(args.contains(&std::ffi::OsStr::new("--exact")));
    }

    #[test]
    fn versions() {
        assert!(is_version("0.3.0"));
        assert!(is_version("0.3.0-rc.1"));
        assert!(!is_version("0.3"));
        assert!(!is_version("v0.3.0"));
        assert!(!is_version("0.3.x"));
        assert!(!is_version("0.3.0-"));
    }

    #[test]
    fn workspace_version_is_read() {
        let m = "[workspace]\nmembers = []\n[workspace.package]\nversion = \"0.3.0\"\n";
        assert_eq!(workspace_version(m).unwrap_or_default(), "0.3.0");
        assert!(workspace_version("[workspace]\n").is_err());
    }

    #[test]
    fn inheriting_the_version() {
        assert!(inherits_version(
            "[package]\nname = \"a\"\nversion.workspace = true\n"
        ));
        assert!(!inherits_version(
            "[package]\nname = \"a\"\nversion = \"1.0.0\"\n"
        ));
    }

    #[test]
    fn internal_dependencies_skip_dev() {
        let m = "[dependencies]\nkrishiv-a = { workspace = true }\nserde = \"1\"\n[dev-dependencies]\nkrishiv-b = { workspace = true }\n[build-dependencies]\nkrishiv-c = { workspace = true }\n";
        let d: Vec<_> = internal_deps(m).into_iter().collect();
        assert_eq!(d, ["krishiv-a", "krishiv-c"]);
    }

    #[test]
    fn target_specific_and_renamed_dependencies_count() {
        let m = "[target.'cfg(unix)'.dependencies]\nkrishiv-a = \"1\"\n[dependencies]\nbridge = { package = \"krishiv-b\", version = \"1\" }\nother = { package = \"serde\", version = \"1\" }\n[target.'cfg(unix)'.dev-dependencies]\nkrishiv-c = \"1\"\n";
        let d: Vec<_> = internal_deps(m).into_iter().collect();
        assert_eq!(d, ["krishiv-a", "krishiv-b"]);
    }

    #[test]
    fn a_readme_alone_is_not_a_pending_fragment() {
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::write(d.path().join("CHANGELOG.md"), "").expect("write");
        std::fs::write(d.path().join("changelog.d/README.md"), "x").expect("write");
        assert!(run(d.path(), &[]).is_err());
        std::fs::write(d.path().join("changelog.d/1.added.md"), "x").expect("write");
        run(d.path(), &[]).expect("a real fragment is enough");
    }

    #[test]
    fn dependency_order() {
        let order = vec!["a".to_owned(), "b".to_owned()];
        let mut deps = BTreeMap::new();
        deps.insert("a".to_owned(), BTreeSet::from(["b".to_owned()]));
        assert_eq!(
            order_violations(&order, &deps),
            [("a".to_owned(), "b".to_owned())]
        );
        deps.insert("a".to_owned(), BTreeSet::new());
        deps.insert("b".to_owned(), BTreeSet::from(["a".to_owned()]));
        assert!(order_violations(&order, &deps).is_empty());
        deps.insert("b".to_owned(), BTreeSet::from(["z".to_owned()]));
        assert_eq!(order_violations(&order, &deps).len(), 1);
    }

    #[test]
    fn js_root_versions() {
        assert_eq!(js_versions(r#"{"version": "1.2.3"}"#).unwrap(), ["1.2.3"]);
        assert_eq!(
            js_versions(r#"{"version": "1", "packages": {"": {"version": "1"}, "node_modules/a": {"version": "9"}}}"#)
                .unwrap(),
            ["1", "1"]
        );
        assert!(js_versions(r#"{"version": 1}"#).is_err());
        assert!(js_versions("not json").is_err());
    }

    #[test]
    fn changelog_section() {
        assert!(has_section("# C\n\n## 0.3.0\n\nx\n", "0.3.0"));
        assert!(!has_section("## 0.3.0-rc.1\n", "0.3.0"));
    }
    fn fixture(version: &str, list: &str, b_dep: &str) -> tempfile::TempDir {
        let d = tempfile::tempdir().expect("tempdir");
        // The tag check needs a repository.
        let init = Command::new("git")
            .args(["init", "-q"])
            .current_dir(d.path())
            .status();
        assert!(init.is_ok_and(|s| s.success()), "git init");
        let w = |p: &str, t: &str| {
            let f = d.path().join(p);
            std::fs::create_dir_all(f.parent().expect("parent")).expect("mkdir");
            std::fs::write(f, t).expect("write");
        };
        w(
            "Cargo.toml",
            &format!("[workspace.package]\nversion = \"{version}\"\n"),
        );
        for f in REQUIRED_FILES {
            w(f, "");
        }
        for (f, needle, _) in NOTICES_USES {
            let old = std::fs::read_to_string(d.path().join(f)).unwrap_or_default();
            w(f, &format!("{old}{needle}\n"));
        }
        w(".github/scripts/publish-crates.txt", list);
        w("CHANGELOG.md", "## 0.3.0\n");
        std::fs::create_dir_all(d.path().join("changelog.d")).expect("mkdir");
        let inherit = "[package]\nname = \"x\"\nversion.workspace = true\n";
        w("crates/krishiv-a/Cargo.toml", inherit);
        w(
            "crates/krishiv-b/Cargo.toml",
            &format!("{inherit}[dependencies]\n{b_dep}\n"),
        );
        d
    }

    #[test]
    fn a_consistent_tree_passes() {
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        run(d.path(), &[]).expect("passes");
        run(d.path(), &["0.3.0"]).expect("passes with the version given");
    }

    #[test]
    fn a_broken_tree_fails() {
        let d = fixture(
            "0.3.0",
            "krishiv-b\nkrishiv-a\nkrishiv-a\nkrishiv-zz\n",
            "krishiv-a = \"1\"",
        );
        let err = run(d.path(), &["0.4.0"]).expect_err("fails");
        assert!(err.contains("check(s) failed"), "{err}");
        assert!(run(d.path(), &["1", "2"]).is_err());
    }

    #[test]
    fn the_npm_packages_carry_their_names() {
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        let w = |p: &str, name: &str| {
            let f = d.path().join(p);
            std::fs::create_dir_all(f.parent().expect("parent")).expect("mkdir");
            std::fs::write(
                f,
                format!("{{\"name\": \"{name}\", \"version\": \"0.3.0\"}}"),
            )
            .expect("write");
        };
        w("js/package.json", "@krishivai/krishiv");
        w(
            "js/npm/linux-x64-gnu/package.json",
            "@krishivai/engine-linux-x64-gnu",
        );
        assert!(failures(&d).is_empty(), "{:?}", failures(&d));
        // A stray file beside the platform directories is not a platform.
        std::fs::write(d.path().join("js/npm/.DS_Store"), "x").expect("write");
        assert!(failures(&d).is_empty(), "{:?}", failures(&d));
        // The scope someone else holds, or a package named after another platform, fails.
        w(
            "js/npm/darwin-arm64/package.json",
            "@krishiv/engine-darwin-arm64",
        );
        let fails = failures(&d);
        assert_eq!(fails.len(), 1, "{fails:?}");
        assert!(
            fails[0].contains("is @krishivai/engine-darwin-arm64"),
            "{fails:?}"
        );
        w(
            "js/npm/darwin-arm64/package.json",
            "@krishivai/engine-darwin-arm64",
        );
        // The unscoped name npm refused fails.
        w("js/package.json", "krishiv");
        let fails = failures(&d);
        assert_eq!(fails.len(), 1, "{fails:?}");
        assert!(
            fails[0].contains("is the package @krishivai/krishiv"),
            "{fails:?}"
        );
    }

    #[test]
    fn an_unreadable_platform_directory_is_an_error() {
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        // No `js/npm` at all: nothing to check, no failure.
        assert!(failures(&d).is_empty(), "{:?}", failures(&d));
        // A `js/npm` that cannot be listed (a file here) is never a silent pass.
        std::fs::create_dir_all(d.path().join("js")).expect("mkdir");
        std::fs::write(d.path().join("js/npm"), "x").expect("write");
        let Err(err) = check(d.path(), &[]) else {
            panic!("an unreadable js/npm passed");
        };
        assert!(err.starts_with("js/npm: "), "{err}");
    }

    /// The `FAIL` lines of a tree.
    fn failures(d: &tempfile::TempDir) -> Vec<String> {
        let (_, r) = check(d.path(), &[]).expect("checks ran");
        r.lines
            .into_iter()
            .filter(|l| l.starts_with("FAIL"))
            .collect()
    }

    #[test]
    fn each_defect_fails_its_own_check() {
        let one = |fails: Vec<String>, needle: &str| {
            assert_eq!(fails.len(), 1, "{fails:?}");
            assert!(fails[0].contains(needle), "{fails:?}");
        };
        let d = fixture("0.3.0", "krishiv-b\nkrishiv-a\n", "krishiv-a = \"1\"");
        one(failures(&d), "dependency order");
        let d = fixture(
            "0.3.0",
            "krishiv-a\nkrishiv-a\nkrishiv-b\n",
            "krishiv-a = \"1\"",
        );
        one(failures(&d), "no duplicates");
        let d = fixture(
            "0.3.0",
            "krishiv-a\nkrishiv-b\nkrishiv-zz\n",
            "krishiv-a = \"1\"",
        );
        one(failures(&d), "only crates in crates/");
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::write(
            d.path().join("crates/krishiv-a/Cargo.toml"),
            "[package]\nname = \"x\"\nversion = \"1.0.0\"\n",
        )
        .expect("write");
        one(failures(&d), "inherits the workspace version");
        // A dependent of the experimental crate must pin the crate's own version with `=`.
        let sdk = "[package]\nname = \"krishiv-connector-sdk\"\nversion = \"0.0.2\"\n".to_owned();
        let pinned = |v: &str| {
            format!(
                "[dependencies]\nkrishiv-connector-sdk = {{ path = \"../x\", version = \"={v}\" }}\n"
            )
        };
        let mut m = BTreeMap::new();
        m.insert("krishiv-connector-sdk".to_owned(), sdk);
        m.insert("krishiv-exec".to_owned(), pinned("0.0.2"));
        assert!(unpinned_experimental(&m, None).is_empty());
        m.insert("krishiv-exec".to_owned(), pinned("0.0.1"));
        assert_eq!(
            unpinned_experimental(&m, None),
            ["krishiv-exec -> krishiv-connector-sdk"]
        );
        // The workspace form is checked at the root's entry, and a `[dependencies.name]` table is read.
        let ws = "[dependencies]\nkrishiv-connector-sdk.workspace = true\n".to_owned();
        m.insert("krishiv-exec".to_owned(), ws);
        let root = |v: &str| {
            format!(
                "[workspace.dependencies]\nkrishiv-connector-sdk = {{ path = \"x\", version = \"={v}\" }}\n"
            )
        };
        assert!(unpinned_experimental(&m, Some(&root("0.0.2"))).is_empty());
        assert_eq!(
            unpinned_experimental(&m, Some(&root("0.0.1"))),
            [
                "(workspace) -> krishiv-connector-sdk",
                "krishiv-exec -> krishiv-connector-sdk"
            ]
        );
        assert_eq!(
            unpinned_experimental(&m, None),
            ["krishiv-exec -> krishiv-connector-sdk"]
        );
        m.insert(
            "krishiv-exec".to_owned(),
            "[dependencies.krishiv-connector-sdk]\npath = \"x\"\nversion = \"0.0.2\"\n".to_owned(),
        );
        assert_eq!(
            unpinned_experimental(&m, None),
            ["krishiv-exec -> krishiv-connector-sdk"]
        );
        // The short form with the pin is pinned; a renamed dependency is checked by its package.
        m.insert(
            "krishiv-exec".to_owned(),
            "[dependencies]\nkrishiv-connector-sdk = \"=0.0.2\"\n".to_owned(),
        );
        assert!(unpinned_experimental(&m, None).is_empty());
        m.insert(
            "krishiv-exec".to_owned(),
            "[dependencies]\nsdk = { package = \"krishiv-connector-sdk\", path = \"x\", version = \"0.0.2\" }\n"
                .to_owned(),
        );
        assert_eq!(
            unpinned_experimental(&m, None),
            ["krishiv-exec -> krishiv-connector-sdk"]
        );
        // An experimental crate keeps its own version.
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::create_dir_all(d.path().join("crates/krishiv-connector-sdk")).expect("mkdir");
        std::fs::write(
            d.path().join("crates/krishiv-connector-sdk/Cargo.toml"),
            "[package]\nname = \"krishiv-connector-sdk\"\nversion = \"0.0.2\"\n",
        )
        .expect("write");
        assert!(
            failures(&d)
                .iter()
                .all(|f| !f.contains("inherits the workspace version")),
            "{:?}",
            failures(&d)
        );
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::remove_file(d.path().join("RELEASING.md")).expect("rm");
        one(failures(&d), "RELEASING.md exists");
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::write(d.path().join("CHANGELOG.md"), "").expect("write");
        std::fs::write(d.path().join("changelog.d/README.md"), "x").expect("write");
        one(failures(&d), "CHANGELOG.md has");
        let d = fixture(
            "0.3.0",
            "# order\nkrishiv-a\nkrishiv-b\n",
            "krishiv-a = \"1\"",
        );
        one(failures(&d), "no comment lines");
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::write(d.path().join("changelog.d/not-a-fragment.md"), "x").expect("write");
        one(failures(&d), "fragments are readable");
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::create_dir_all(d.path().join("js")).expect("mkdir");
        std::fs::write(
            d.path().join("js/package.json"),
            r#"{"name": "@krishivai/krishiv", "version": "0.3.0"}"#,
        )
        .expect("write");
        std::fs::write(
            d.path().join("js/package-lock.json"),
            r#"{"version": "0.3.0", "packages": {"": {"version": "0.3.1"}}}"#,
        )
        .expect("write");
        one(failures(&d), "js/package-lock.json version");
        let d = fixture("0.3.0", "krishiv-a\nkrishiv-b\n", "krishiv-a = \"1\"");
        std::fs::write(d.path().join("docker/Dockerfile"), "FROM x\n").expect("write");
        one(failures(&d), "third-party notices in the container image");
    }

    #[test]
    fn a_missing_manifest_is_an_error() {
        let d = tempfile::tempdir().expect("tempdir");
        assert!(run(d.path(), &[]).is_err());
    }
}
