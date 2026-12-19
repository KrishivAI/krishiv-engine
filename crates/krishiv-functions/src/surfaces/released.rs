// SPDX-License-Identifier: Apache-2.0
//! The released builder names of each surface (ADR 0063 Decision 6, design D7).
//!
//! `released-names.json` lists, per surface, every generated builder (name and signature) that a release
//! shipped. Removing or renaming one is a public-surface change that needs an ADR, so the test
//! `no_released_name_is_dropped` refuses a tree that lacks a listed name unless the file's `removed` table
//! gives the ADR. The release PR rewrites the file (`KRISHIV_WRITE_RELEASED_NAMES=1`), and
//! `cargo xtask release-check` runs `released_names_match_the_tree` with `KRISHIV_RELEASE_CHECK=1`, which
//! fails when the file differs from the tree being released. (A shallow CI clone has no tag to diff against.)

use std::collections::BTreeMap;
use std::path::Path;

use super::python::generate_for_registry as python_files;
use super::rust::generate_for_registry as rust_files;

/// The file, relative to the workspace root.
pub(crate) const PATH: &str = "crates/krishiv-functions/src/surfaces/released-names.json";

/// Surface name, then builder name, then signature.
pub(crate) type Names = BTreeMap<String, BTreeMap<String, String>>;

/// The builders of `text` that start a line with `keyword`, as `(name, signature)`; the signature is the
/// parameter list and return type on one line.
pub(crate) fn signatures(text: &str, keyword: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(found) = text[at..].find(keyword) {
        let start = at + found;
        at = start + keyword.len();
        if start != 0 && text.as_bytes()[start - 1] != b'\n' {
            continue;
        }
        let rest = &text[at..];
        let Some(open) = rest.find('(') else { break };
        let name = rest[..open].trim();
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            continue;
        }
        let mut depth = 0usize;
        let mut close = None;
        for (i, b) in rest.bytes().enumerate().skip(open) {
            match b {
                b'(' => depth += 1,
                b')' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(close) = close else { break };
        let tail_end = rest[close..].find('\n').map_or(rest.len(), |n| close + n);
        let raw = &rest[open..tail_end];
        let mut sig = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        sig = sig
            .replace("( ", "(")
            .replace(", )", ")")
            .replace(",)", ")");
        let sig = sig
            .trim_end_matches('{')
            .trim_end_matches("...")
            .trim_end()
            .trim_end_matches(':')
            .trim_end()
            .to_owned();
        out.push((name.to_owned(), sig));
        at = start + keyword.len() + close;
    }
    out
}

/// The builders the tree generates now, per surface.
///
/// # Errors
/// A generation failure.
pub(crate) fn current() -> Result<Names, String> {
    let py = python_files()?;
    let mut names = Names::new();
    names.insert(
        "python".into(),
        unique("python", signatures(&py.pyi, "def "))?,
    );
    let rust = rust_files()?;
    names.insert(
        "rust".into(),
        unique(
            "rust",
            rust.files
                .iter()
                .flat_map(|(_, t)| signatures(t, "pub fn ")),
        )?,
    );
    let js = super::js::generate_for_registry()?;
    names.insert(
        "js".into(),
        unique(
            "js",
            js.iter()
                .flat_map(|(_, t)| signatures(t, "export function ")),
        )?,
    );
    Ok(names)
}

/// The builders as a map; a name twice (an overload, or the same function in two files) is an error, since
/// the record keeps one signature per name.
pub(crate) fn unique(
    surface: &str,
    pairs: impl IntoIterator<Item = (String, String)>,
) -> Result<BTreeMap<String, String>, String> {
    let mut out = BTreeMap::new();
    for (name, sig) in pairs {
        if out.insert(name.clone(), sig).is_some() {
            return Err(format!(
                "{surface}: `{name}` is generated twice; released-names.json keeps one signature per name"
            ));
        }
    }
    Ok(out)
}

/// The `(major, minor)` of a `x.y.z` version.
fn minor_line(version: &str) -> Option<(&str, &str)> {
    let mut parts = version.split('.');
    Some((parts.next()?, parts.next()?))
}

/// Why writing `now` as `version` over a file at `old_release` must be refused: a released builder gone
/// without an ADR, and (for a patch release of the same 0.y line) a changed signature (design D7: signatures
/// change only in a 0.y.0).
pub(crate) fn write_problems(
    old_release: &str,
    old: &Names,
    removed: &Names,
    now: &Names,
    version: &str,
) -> Vec<String> {
    let mut out = problems(old, removed, now, false);
    let patch = old_release != version
        && minor_line(old_release).is_some()
        && minor_line(old_release) == minor_line(version);
    if patch {
        for (surface, names) in old {
            for (name, sig) in names {
                if let Some(now_sig) = now.get(surface).and_then(|l| l.get(name))
                    && now_sig != sig
                {
                    out.push(format!(
                        "{surface}: `{name}` changed signature in the patch release {version}: was `{sig}`, now `{now_sig}`"
                    ));
                }
            }
        }
    }
    out
}

/// The text of the file for `names`: sorted, one entry per line.
pub(crate) fn render(names: &Names, release: &str) -> String {
    let surfaces = serde_json::to_value(names).unwrap_or_default();
    let doc = serde_json::json!({ "release": release, "surfaces": surfaces, "removed": {} });
    let mut text = serde_json::to_string_pretty(&doc).unwrap_or_default();
    text.push('\n');
    text
}

/// The released names of `file`, with the `removed` table (surface, then name, then ADR).
///
/// # Errors
/// A message when the file is not the expected shape.
pub(crate) fn parse(file: &str) -> Result<(String, Names, Names), String> {
    let v: serde_json::Value = serde_json::from_str(file).map_err(|e| e.to_string())?;
    let table = |key: &str| -> Result<Names, String> {
        serde_json::from_value(v.get(key).cloned().unwrap_or_default())
            .map_err(|e| format!("{key}: {e}"))
    };
    let release = v
        .get("release")
        .and_then(|r| r.as_str())
        .ok_or("no `release`")?
        .to_owned();
    Ok((release, table("surfaces")?, table("removed")?))
}

/// Problems of `released` against `now`: a dropped name without an ADR in `removed`, and (with `strict`)
/// every difference.
pub(crate) fn problems(
    released: &Names,
    removed: &Names,
    now: &Names,
    strict: bool,
) -> Vec<String> {
    let mut out = Vec::new();
    for (surface, names) in released {
        let live = now.get(surface);
        for (name, sig) in names {
            match live.and_then(|l| l.get(name)) {
                None if removed.get(surface).is_some_and(|r| r.contains_key(name)) => {}
                None => out.push(format!(
                    "{surface}: released `{name}` is gone; removing a builder needs an ADR (`removed`)"
                )),
                Some(now_sig) if now_sig != sig && strict => out.push(format!(
                    "{surface}: `{name}` was `{sig}`, now `{now_sig}`"
                )),
                Some(_) => {}
            }
        }
    }
    if strict {
        for (surface, names) in now {
            for name in names.keys() {
                if !released.get(surface).is_some_and(|r| r.contains_key(name)) {
                    out.push(format!("{surface}: `{name}` is not in released-names.json"));
                }
            }
        }
    }
    out
}

/// Reads the file under `root`.
///
/// # Errors
/// A message when it is unreadable or malformed.
pub(crate) fn read(root: &Path) -> Result<(String, Names, Names), String> {
    let text = std::fs::read_to_string(root.join(PATH)).map_err(|e| format!("{PATH}: {e}"))?;
    parse(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(rows: &[(&str, &str, &str)]) -> Names {
        let mut n = Names::new();
        for (surface, name, sig) in rows {
            n.entry((*surface).into())
                .or_default()
                .insert((*name).into(), (*sig).into());
        }
        n
    }

    #[test]
    fn signatures_are_one_line_per_builder() {
        let rust = "/// doc\n#[must_use]\npub fn abs(\n    col: Column,\n    n: Option<Column>,\n) -> Column {\n    x\n}\n\npub fn ascii(col: Column) -> Column {\n}\n";
        assert_eq!(
            signatures(rust, "pub fn "),
            [
                (
                    "abs".into(),
                    "(col: Column, n: Option<Column>) -> Column".into()
                ),
                ("ascii".into(), "(col: Column) -> Column".into())
            ]
        );
        let js = "export function abs(col: ColumnOrName, n?: number): Column {\n  x\n}\n";
        assert_eq!(
            signatures(js, "export function "),
            [(
                "abs".into(),
                "(col: ColumnOrName, n?: number): Column".into()
            )]
        );
        let pyi = "def abs(col: ColumnOrName) -> Column: ...\n    def nested(x): ...\n";
        assert_eq!(
            signatures(pyi, "def "),
            [("abs".into(), "(col: ColumnOrName) -> Column".into())]
        );
    }

    #[test]
    fn a_dropped_name_needs_its_adr() {
        let released = names(&[("rust", "abs", "(c: Column) -> Column")]);
        let none = Names::new();
        let gone = problems(&released, &none, &none, false);
        assert_eq!(gone.len(), 1, "{gone:?}");
        let removed = names(&[("rust", "abs", "ADR 0099")]);
        assert!(problems(&released, &removed, &none, false).is_empty());
    }

    #[test]
    fn a_new_name_passes_until_the_release_is_checked() {
        let released = names(&[("js", "abs", "(c: Column): Column")]);
        let now = names(&[
            ("js", "abs", "(c: Column): Column"),
            ("js", "ascii", "(c: Column): Column"),
        ]);
        assert!(problems(&released, &Names::new(), &now, false).is_empty());
        let strict = problems(&released, &Names::new(), &now, true);
        assert_eq!(strict.len(), 1, "{strict:?}");
        assert!(strict[0].contains("ascii"));
    }

    #[test]
    fn a_changed_signature_fails_only_the_release_check() {
        let released = names(&[("rust", "abs", "(c: Column) -> Column")]);
        let now = names(&[("rust", "abs", "(c: Column, n: Column) -> Column")]);
        assert!(problems(&released, &Names::new(), &now, false).is_empty());
        assert_eq!(problems(&released, &Names::new(), &now, true).len(), 1);
    }

    #[test]
    fn writing_refuses_a_drop_and_a_patch_signature_change() {
        let old = names(&[("rust", "abs", "(c: Column) -> Column")]);
        let none = Names::new();
        // A drop is refused in any release.
        assert_eq!(
            write_problems("0.3.2", &old, &none, &none, "0.4.0").len(),
            1
        );
        // A changed signature: fine in a new 0.y.0, refused in a patch of the same line.
        let changed = names(&[("rust", "abs", "(c: Column, n: Column) -> Column")]);
        assert!(write_problems("0.3.2", &old, &none, &changed, "0.4.0").is_empty());
        let refused = write_problems("0.3.2", &old, &none, &changed, "0.3.3");
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert!(refused[0].contains("patch release"));
        // An addition is always fine.
        let more = names(&[
            ("rust", "abs", "(c: Column) -> Column"),
            ("rust", "ascii", "(c: Column) -> Column"),
        ]);
        assert!(write_problems("0.3.2", &old, &none, &more, "0.3.3").is_empty());
    }

    #[test]
    fn a_name_generated_twice_is_refused() {
        let twice = [
            ("f".to_owned(), "(a)".to_owned()),
            ("f".to_owned(), "(b)".to_owned()),
        ];
        assert!(unique("js", twice).is_err());
        assert!(unique("js", [("f".to_owned(), "(a)".to_owned())]).is_ok());
    }

    #[test]
    fn the_file_round_trips() {
        let n = names(&[("python", "abs", "(col) -> Column")]);
        let (release, surfaces, removed) = parse(&render(&n, "0.4.0")).expect("parses");
        assert_eq!((release.as_str(), &surfaces), ("0.4.0", &n));
        assert!(removed.is_empty());
        assert!(parse("{}").is_err());
    }

    /// Every surface lists builders now (the extraction finds the generated text's shape).
    #[test]
    fn the_tree_has_builders_on_every_surface() {
        let now = current().expect("generates");
        for surface in ["python", "rust", "js"] {
            assert!(
                now[surface].len() > 150,
                "{surface}: {}",
                now[surface].len()
            );
        }
    }

    fn root() -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    /// No released builder is gone. The release PR sets `KRISHIV_WRITE_RELEASED_NAMES=<version>` to rewrite
    /// the file from the tree; `cargo xtask release-check` sets `KRISHIV_RELEASE_CHECK=1`, which also fails
    /// on any addition or changed signature the file does not list.
    #[test]
    fn released_names_match_the_tree() {
        let now = current().expect("generates");
        if let Ok(version) = std::env::var("KRISHIV_WRITE_RELEASED_NAMES") {
            let (old_release, old, removed) = read(&root()).expect("released-names.json");
            let refused = write_problems(&old_release, &old, &removed, &now, &version);
            assert!(refused.is_empty(), "refusing to write: {refused:#?}");
            std::fs::write(root().join(PATH), render(&now, &version)).expect("writes");
            return;
        }
        let (_, released, removed) = read(&root()).expect("released-names.json");
        let strict = std::env::var_os("KRISHIV_RELEASE_CHECK").is_some();
        let found = problems(&released, &removed, &now, strict);
        assert!(
            found.is_empty(),
            "{found:#?}\nthe release PR rewrites the file: KRISHIV_WRITE_RELEASED_NAMES=<version> cargo test -p krishiv-functions released_names"
        );
    }
}
