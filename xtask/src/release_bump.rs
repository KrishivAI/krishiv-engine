// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask release-bump VERSION [--check]`: moves the workspace to a release version in one step
//! (RELEASING.md, "Release checklist").
//!
//! It rewrites `[workspace.package] version` in the root manifest and every exact `version = "=X"` pin of an
//! internal path dependency in the crate manifests, then prints the lockfile step. `--check` writes nothing and
//! fails when any file would change. It touches no prose (README, docs): those name a release by hand.
//! Python's version is dynamic (`pyproject.toml`) and follows the crate version, so it needs no edit. The npm
//! package's root versions (`js/package.json`, `js/package-lock.json`) are rewritten too.

#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::{Path, PathBuf};

use crate::release_check::{
    JS_VERSION_FILES, PY_VERSION_FILES, is_version, js_versions, python_version_spans,
    workspace_version,
};

/// Directories that never hold a manifest of ours.
const SKIP: &[&str] = &["target", ".git", ".worktrees", "node_modules", ".venv"];

/// The byte range of the version digits of an exact pin (`version = "=X.Y.Z"`) on a one-line dependency that also
/// declares `path`. A pin on a dependency without `path` is an external crate and is not ours to move.
fn internal_pin(line: &str) -> Option<(usize, usize)> {
    if !line.contains("path") {
        return None;
    }
    let key = line.find("version")?;
    let rest = line[key + "version".len()..].trim_start();
    let rest = rest.strip_prefix('=')?.trim_start().strip_prefix("\"=")?;
    let lo = line.len() - rest.len();
    Some((lo, lo + rest.find('"')?))
}

/// The byte range of the value of a `version = "X.Y.Z"` line, in any spacing and with a trailing comment.
pub(crate) fn version_value(line: &str) -> Option<(usize, usize)> {
    let rest = line.trim_start().strip_prefix("version")?;
    let rest = rest
        .trim_start()
        .strip_prefix('=')?
        .trim_start()
        .strip_prefix('"')?;
    let lo = line.len() - rest.len();
    Some((lo, lo + rest.find('"')?))
}

/// `text` with the workspace version line (the root manifest) and every exact internal path pin moved to `new`,
/// whatever version they hold now (so a half-done bump is repaired). `None` when nothing changes.
fn bump_manifest(text: &str, new: &str, root: bool) -> Option<String> {
    let mut changed = false;
    let mut in_package = false;
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.starts_with('[') {
            in_package = trimmed == "[workspace.package]";
        }
        let span = if root && in_package {
            version_value(line)
        } else {
            internal_pin(line)
        };
        match span {
            Some((lo, hi)) if &line[lo..hi] != new => {
                out.push_str(&line[..lo]);
                out.push_str(new);
                out.push_str(&line[hi..]);
                changed = true;
            }
            _ => out.push_str(line),
        }
    }
    changed.then_some(out)
}

/// `text` (a lockstep package's `pyproject.toml`) with its version and `krishiv` pin set to `new`, or `None` when
/// they already are.
fn bump_python(text: &str, new: &str) -> Option<String> {
    let mut out = text.to_owned();
    // From the end, so a replacement does not move the ranges still to do.
    for (lo, hi) in python_version_spans(text).into_iter().rev() {
        out.replace_range(lo..hi, new);
    }
    (out != text).then_some(out)
}

/// `text` with its root `"version": "X"` lines set to `new` (the top-level `version`, and in a lockfile the one of
/// `packages[""]`), or `None` when they already are. Lines are found by their JSON path, not by order, so a
/// `scripts.version` or a dependency's `version` is untouched. npm writes one key per line, which this relies on.
fn bump_js(text: &str, new: &str) -> Result<Option<String>, String> {
    let want = js_versions(text)?.len();
    let mut out = String::with_capacity(text.len());
    let mut done = 0;
    // The keys of the objects the scan is inside (the root object is `[]`), and the last key read.
    let mut path: Vec<String> = Vec::new();
    let mut depth = 0usize;
    let mut key: Option<String> = None;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_start();
        let at_root = depth == 1;
        let at_lock_root =
            depth == 3 && path.len() == 2 && path[0] == "packages" && path[1].is_empty();
        if (at_root || at_lock_root) && trimmed.starts_with("\"version\"") {
            let indent = &line[..line.len() - trimmed.len()];
            let comma = if trimmed.trim_end().ends_with(',') {
                ","
            } else {
                ""
            };
            let end = &line[line.trim_end().len()..];
            out.push_str(&format!("{indent}\"version\": \"{new}\"{comma}{end}"));
            done += 1;
        } else {
            out.push_str(line);
        }
        scan_json_line(line, &mut path, &mut depth, &mut key);
    }
    if done != want {
        return Err(format!("found {done} of {want} root version lines"));
    }
    Ok((out != text).then_some(out))
}

/// Advances the object nesting of a JSON scan over `line`: `{` enters the object of the last key read (an object
/// in an array or the root enters with no key), `}` leaves it; `[`/`]` count as nesting with no key.
fn scan_json_line(line: &str, path: &mut Vec<String>, depth: &mut usize, key: &mut Option<String>) {
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                let mut s = String::new();
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => {
                            if let Some(n) = chars.next() {
                                s.push(n);
                            }
                        }
                        '"' => break,
                        c => s.push(c),
                    }
                }
                *key = Some(s);
            }
            '{' | '[' => {
                if *depth > 0 {
                    path.push(if c == '{' {
                        key.take().unwrap_or_default()
                    } else {
                        String::new()
                    });
                }
                *depth += 1;
                *key = None;
            }
            '}' | ']' => {
                *depth = depth.saturating_sub(1);
                if *depth > 0 {
                    path.pop();
                }
                *key = None;
            }
            ',' => *key = None,
            _ => {}
        }
    }
}

/// Every `Cargo.toml` under `dir`, skipping build output and worktrees.
fn manifests(dir: &Path, found: &mut Vec<PathBuf>) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        let name = entry.file_name();
        if path.is_dir() {
            if !SKIP.iter().any(|s| name == *s) {
                manifests(&path, found)?;
            }
        } else if name == "Cargo.toml" {
            found.push(path);
        }
    }
    Ok(())
}

/// Runs the command.
///
/// # Errors
/// An unreadable manifest, a bad version, or (`--check`) a manifest that is not at the version.
pub fn run(root: &Path, flags: &[&str]) -> Result<(), String> {
    let (version, check) = match flags {
        [v] => (*v, false),
        [v, "--check"] | ["--check", v] => (*v, true),
        other => {
            return Err(format!(
                "usage: release-bump VERSION [--check], got {other:?}"
            ));
        }
    };
    if !is_version(version) {
        return Err(format!("{version} is not a version (X.Y.Z[-pre])"));
    }
    let root_manifest = root.join("Cargo.toml");
    let text = std::fs::read_to_string(&root_manifest).map_err(|e| format!("Cargo.toml: {e}"))?;
    let old = workspace_version(&text)?;
    let mut files = Vec::new();
    manifests(root, &mut files)?;
    // The root manifest goes last: a failed write leaves the old root version, so a re-run still finds the work.
    files.sort_by_key(|p| (*p == root_manifest, p.clone()));
    let mut touched = 0;
    for path in files {
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let Some(new_text) = bump_manifest(&text, version, path == root_manifest) else {
            continue;
        };
        touched += 1;
        let rel = path.strip_prefix(root).unwrap_or(&path);
        if check {
            println!("would change {}", rel.display());
        } else {
            std::fs::write(&path, new_text).map_err(|e| format!("{}: {e}", path.display()))?;
            println!("bumped {}", rel.display());
        }
    }
    for f in JS_VERSION_FILES {
        let path = root.join(f);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            // A checkout without the npm package has nothing to bump; any other failure is reported.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{f}: {e}")),
        };
        let Some(new_text) = bump_js(&text, version).map_err(|e| format!("{f}: {e}"))? else {
            continue;
        };
        touched += 1;
        if check {
            println!("would change {f}");
        } else {
            std::fs::write(&path, new_text).map_err(|e| format!("{f}: {e}"))?;
            println!("bumped {f}");
        }
    }
    for f in PY_VERSION_FILES {
        let path = root.join(f);
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{f}: {e}")),
        };
        let Some(new_text) = bump_python(&text, version) else {
            continue;
        };
        touched += 1;
        if check {
            println!("would change {f}");
        } else {
            std::fs::write(&path, new_text).map_err(|e| format!("{f}: {e}"))?;
            println!("bumped {f}");
        }
    }
    if touched == 0 {
        println!("release-bump: the workspace is already at {version}");
        return Ok(());
    }
    if check {
        return Err(format!(
            "release-bump: {touched} manifest(s) are not at {version}"
        ));
    }
    println!(
        "release-bump: {touched} manifest(s) moved {old} -> {version}; now run `cargo update --workspace` \
         (refreshes Cargo.lock) and `cargo xtask release-check {version}`"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_python_package_follows_the_version_and_the_pin() {
        let text = "[project]\nversion = \"0.3.0\"\ndependencies = [\"krishiv[dbapi]==0.3.0\", \"a>=1\"]\n\
                    [tool.x]\nversion = \"9\"\n";
        let bumped = super::bump_python(text, "0.4.0").unwrap();
        assert_eq!(bumped, text.replace("0.3.0", "0.4.0"));
        assert!(super::bump_python(&bumped, "0.4.0").is_none());
    }

    use super::*;

    #[test]
    fn the_npm_root_versions_move_and_dependencies_stay() {
        let lock = "{\n  \"name\": \"krishiv\",\n  \"version\": \"0.2.1\",\n  \"packages\": {\n    \"\": {\n      \"name\": \"krishiv\",\n      \"version\": \"0.2.1\",\n      \"license\": \"x\"\n    },\n    \"node_modules/a\": {\n      \"version\": \"0.2.1\"\n    }\n  }\n}\n";
        let bumped = bump_js(lock, "0.3.1").unwrap().unwrap();
        assert_eq!(js_versions(&bumped).unwrap(), ["0.3.1", "0.3.1"]);
        assert!(bumped.contains("\"node_modules/a\": {\n      \"version\": \"0.2.1\"\n"));
        assert_eq!(bump_js(&bumped, "0.3.1").unwrap(), None);
        let pkg = "{\n  \"name\": \"krishiv\",\n  \"version\": \"0.2.1\"\n}\n";
        let bumped = bump_js(pkg, "1.0.0").unwrap().unwrap();
        assert_eq!(
            bumped,
            "{\n  \"name\": \"krishiv\",\n  \"version\": \"1.0.0\"\n}\n"
        );
    }

    #[test]
    fn a_nested_version_before_the_root_one_stays() {
        let pkg = "{\n  \"name\": \"krishiv\",\n  \"scripts\": {\n    \"version\": \"npm run build\"\n  },\n  \"files\": [\n    { \"version\": \"x\" }\n  ],\n  \"version\": \"0.2.1\"\n}\n";
        let bumped = bump_js(pkg, "0.3.1").unwrap().unwrap();
        assert_eq!(js_versions(&bumped).unwrap(), ["0.3.1"]);
        assert!(bumped.contains("\"version\": \"npm run build\"\n"));
        assert!(bumped.contains("{ \"version\": \"x\" }"));
    }

    #[test]
    fn an_unreadable_npm_file_is_an_error_not_a_skip() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let root = dir.path();
        std::fs::write(
            root.join("Cargo.toml"),
            "[workspace.package]\nversion = \"0.3.1\"\n",
        )
        .unwrap_or_else(|e| panic!("{e}"));
        // A directory where the file should be: reading it fails with something other than NotFound.
        std::fs::create_dir_all(root.join("js/package.json")).unwrap_or_else(|e| panic!("{e}"));
        let err = run(root, &["0.3.1"]).unwrap_err();
        assert!(err.starts_with("js/package.json: "), "{err}");
    }

    #[test]
    fn a_root_version_not_on_its_own_line_is_refused() {
        let one_line = "{\"name\": \"krishiv\", \"version\": \"0.2.1\"}\n";
        assert_eq!(
            bump_js(one_line, "0.3.1"),
            Err("found 0 of 1 root version lines".to_owned())
        );
    }

    #[test]
    fn the_npm_files_move_with_the_workspace() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let root = dir.path();
        std::fs::create_dir_all(root.join("js")).unwrap_or_default();
        let write = |p: &str, t: &str| std::fs::write(root.join(p), t).unwrap_or_default();
        let read = |p: &str| std::fs::read_to_string(root.join(p)).unwrap_or_default();
        write("Cargo.toml", "[workspace.package]\nversion = \"0.3.0\"\n");
        write(
            "js/package.json",
            "{\n  \"name\": \"krishiv\",\n  \"version\": \"0.2.1\"\n}\n",
        );
        // Only the npm file is behind: `--check` fails and writes nothing, the bump moves it.
        assert!(run(root, &["0.3.0", "--check"]).is_err());
        assert!(read("js/package.json").contains("\"0.2.1\""));
        assert!(run(root, &["0.3.0"]).is_ok());
        assert!(read("js/package.json").contains("\"version\": \"0.3.0\""));
        assert!(run(root, &["0.3.0", "--check"]).is_ok());
        // A malformed npm file names itself.
        write("js/package-lock.json", "{\"version\": \"0.2.1\"}");
        let e = run(root, &["0.3.0"]).unwrap_err();
        assert!(e.starts_with("js/package-lock.json: "), "{e}");
    }

    #[test]
    fn the_root_version_and_the_pins_move() {
        let root = "[workspace.package]\nversion = \"0.2.1\"\n[workspace.dependencies]\nlibc = { version = \"0.2.1\" }\n";
        let out = bump_manifest(root, "0.3.0", true).unwrap_or_default();
        assert!(out.contains("[workspace.package]\nversion = \"0.3.0\""));
        assert!(out.contains("libc = { version = \"0.2.1\" }"), "{out}");
        let krate =
            "[dependencies]\na = { path = \"../a\", version = \"=0.2.1\", optional = true }\n";
        assert_eq!(
            bump_manifest(krate, "0.3.0", false).unwrap_or_default(),
            "[dependencies]\na = { path = \"../a\", version = \"=0.3.0\", optional = true }\n"
        );
    }

    #[test]
    fn a_manifest_at_another_version_is_untouched() {
        assert!(
            bump_manifest(
                "a = { version = \"=0.3.0\", path = \"../a\" }\n",
                "0.3.0",
                false
            )
            .is_none()
        );
        assert!(bump_manifest("[package]\nversion = \"0.2.1\"\n", "0.3.0", false).is_none());
    }

    #[test]
    fn a_workspace_moves_and_check_reports_the_rest() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let root = dir.path();
        std::fs::create_dir_all(root.join("crates/a")).unwrap_or_default();
        std::fs::create_dir_all(root.join("target/x")).unwrap_or_default();
        let write = |p: &str, t: &str| std::fs::write(root.join(p), t).unwrap_or_default();
        write("Cargo.toml", "[workspace.package]\nversion = \"0.2.1\"\n");
        write(
            "crates/a/Cargo.toml",
            "b = { path = \"../b\", version = \"=0.2.1\" }\n",
        );
        write("target/x/Cargo.toml", "b = { version = \"=0.2.1\" }\n");
        assert!(run(root, &["0.3.0", "--check"]).is_err());
        assert!(run(root, &["0.3"]).is_err());
        assert!(run(root, &["0.3.0"]).is_ok());
        let read = |p: &str| std::fs::read_to_string(root.join(p)).unwrap_or_default();
        assert!(read("Cargo.toml").contains("version = \"0.3.0\""));
        assert!(read("crates/a/Cargo.toml").contains("=0.3.0"));
        assert!(
            read("target/x/Cargo.toml").contains("=0.2.1"),
            "skipped dirs stay"
        );
        assert!(run(root, &["0.3.0", "--check"]).is_ok());
    }

    #[test]
    fn an_external_pin_stays_and_root_spacing_is_free() {
        let ext = "x = { version = \"=0.2.1\" }\n";
        assert!(bump_manifest(ext, "0.3.0", false).is_none());
        let root = "[workspace.package]\nversion=\"0.2.1\" # release\n";
        assert_eq!(
            bump_manifest(root, "0.3.0", true).unwrap_or_default(),
            "[workspace.package]\nversion=\"0.3.0\" # release\n"
        );
    }

    #[test]
    fn a_root_at_the_version_with_a_stale_pin_is_repaired() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let root = dir.path();
        std::fs::create_dir_all(root.join("crates/a")).unwrap_or_default();
        let write = |p: &str, t: &str| std::fs::write(root.join(p), t).unwrap_or_default();
        write("Cargo.toml", "[workspace.package]\nversion = \"0.3.0\"\n");
        write(
            "crates/a/Cargo.toml",
            "b = { path = \"../b\", version = \"=0.2.1\" }\n",
        );
        assert!(run(root, &["0.3.0", "--check"]).is_err());
        assert!(run(root, &["0.3.0"]).is_ok());
        let pin = std::fs::read_to_string(root.join("crates/a/Cargo.toml")).unwrap_or_default();
        assert!(pin.contains("=0.3.0"), "{pin}");
        assert!(run(root, &["0.3.0", "--check"]).is_ok());
    }
}
