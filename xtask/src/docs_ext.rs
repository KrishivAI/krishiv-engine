// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask docs-python [--check]` and `cargo xtask docs-rust [--check]`: the Python and Rust
//! API references, generated into `docs/reference/python/` and `docs/reference/rust/`.
//!
//! Python: `tests/scripts/gen_python_docs.py` (standard library `ast`; nothing imported).
//! Rust: rustdoc JSON (nightly rustdoc) converted to Markdown by `rustdoc-md` (a tool installed with
//! `cargo install rustdoc-md --version 0.2.0 --locked`, not a workspace dependency; ADR 0028).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The nightly that produces rustdoc JSON; its format version must be one `rustdoc-md` reads.
pub const RUSTDOC_NIGHTLY: &str = "nightly-2026-08-12";

/// The crates whose public API is documented on the site: the facade, the session and the UDF SDK (the connector SDK is an empty skeleton; `krishiv-common` is mostly
/// registry constants, covered by the configuration reference).
pub const RUST_CRATES: &[&str] = &[
    "krishiv",
    "krishiv-session",
    "krishiv-udf-sdk",
    "krishiv-types",
];

/// Runs the Python generator (`--check` compares instead of writing).
///
/// # Errors
/// When Python is missing or the generator fails.
pub fn run_python(root: &Path, check: bool) -> Result<(), String> {
    let mut cmd = Command::new("python3");
    cmd.current_dir(root)
        .args(["-I", "tests/scripts/gen_python_docs.py"]);
    if check {
        cmd.arg("--check");
    }
    match cmd.status() {
        Ok(s) if s.success() => Ok(()),
        Ok(s) => Err(format!("gen_python_docs.py failed: {s}")),
        Err(e) => Err(format!("cannot run python3: {e}")),
    }
}

fn markdown_of(json: &Path, out: &Path) -> Result<String, String> {
    let status = Command::new("rustdoc-md")
        .arg("--path")
        .arg(json)
        .arg("--output")
        .arg(out)
        .status()
        .map_err(|e| format!("cannot run rustdoc-md ({e}); install it: cargo install rustdoc-md --version 0.2.0 --locked"))?;
    if !status.success() {
        return Err(format!("rustdoc-md failed on {}: {status}", json.display()));
    }
    let text = std::fs::read_to_string(out).map_err(|e| format!("{}: {e}", out.display()))?;
    let json_text =
        std::fs::read_to_string(json).map_err(|e| format!("{}: {e}", json.display()))?;
    let paragraphs = first_paragraphs(&json_text)?;
    Ok(tidy(&expand_first_lines(&text, &paragraphs)))
}

/// The doc comments of the rustdoc JSON whose first paragraph spans several lines, keyed by their
/// first line, with the whole paragraph as the value. `None` marks a first line that two items
/// share with different paragraphs (it cannot be told which item a Markdown line belongs to).
/// `rustdoc-md` 0.2.0 prints only `docs.lines().next()` for a method, which cuts a sentence in
/// the middle.
fn first_paragraphs(json_text: &str) -> Result<HashMap<String, Option<String>>, String> {
    let doc: serde_json::Value =
        serde_json::from_str(json_text).map_err(|e| format!("rustdoc JSON: {e}"))?;
    let mut map: HashMap<String, Option<String>> = HashMap::new();
    let Some(index) = doc.get("index").and_then(serde_json::Value::as_object) else {
        return Ok(map);
    };
    for item in index.values() {
        let Some(docs) = item.get("docs").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let Some(first) = docs.lines().next() else {
            continue;
        };
        let paragraph = docs
            .lines()
            .take_while(|l| !l.trim().is_empty() && !l.trim_start().starts_with("```"))
            .collect::<Vec<_>>()
            .join("\n");
        match map.get_mut(first) {
            Some(known) if known.as_deref() != Some(paragraph.as_str()) => *known = None,
            Some(_) => {}
            None => {
                map.insert(first.to_string(), Some(paragraph));
            }
        }
    }
    // A one-line paragraph has nothing to expand; it was recorded only so that a longer paragraph
    // with the same first line is seen as ambiguous.
    map.retain(|_, paragraph| paragraph.as_deref().is_none_or(|p| p.contains('\n')));
    Ok(map)
}

/// Replaces a method's one-line description (the indented line after its closing code fence) by
/// the whole first paragraph of its doc comment.
fn expand_first_lines(md: &str, paragraphs: &HashMap<String, Option<String>>) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut after_fence = false;
    for line in md.lines() {
        let full = after_fence
            .then(|| line.strip_prefix("  "))
            .flatten()
            .and_then(|first| paragraphs.get(first))
            .and_then(Option::as_deref);
        if let Some(paragraph) = full {
            out.extend(paragraph.lines().map(|l| format!("  {l}")));
        } else {
            out.push(line.to_string());
        }
        after_fence = line == "  ```";
    }
    let mut text = out.join("\n");
    text.push('\n');
    text
}

/// Rewrites a rustdoc intra-doc link whose target is an item path (`[`name`](ScalarUdf::name)`) to
/// its label: the converter copies the path through as if it were a file, and the link checker of
/// the docs (`tests/scripts/check_docs_links.py`) rightly rejects it.
fn drop_item_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(open) = rest.find("](") {
        let (head, tail) = rest.split_at(open);
        let after = &tail[2..];
        let item = after.find(')').and_then(|end| {
            let target = &after[..end];
            let is_item = target.contains("::")
                && target
                    .chars()
                    .all(|c| c.is_alphanumeric() || c == '_' || c == ':');
            head.rfind('[')
                .filter(|_| is_item)
                .map(|open_label| (open_label, end))
        });
        if let Some((open_label, end)) = item {
            out.push_str(&head[..open_label]);
            out.push_str(&head[open_label + 1..]);
            rest = &after[end + 1..];
        } else {
            out.push_str(head);
            out.push_str("](");
            rest = after;
        }
    }
    out.push_str(rest);
    out
}

/// Drops the converter's version banner (the format version changes with the nightly, not the API).
fn tidy(text: &str) -> String {
    let mut lines = text.lines().peekable();
    let mut out = Vec::new();
    while let Some(l) = lines.next() {
        if l.starts_with("**Format Version:**") || l == "# Crate Documentation" {
            while lines.peek().is_some_and(|n| n.is_empty()) {
                lines.next();
            }
            continue;
        }
        out.push(fix_signature(&drop_item_links(l)));
    }
    format!("{}\n", unhide_examples(&out).join("\n").trim())
}

/// Makes each Rust example valid for a reader who copies it: rustdoc hides lines that start with
/// `# ` (setup lines and a closing `Ok::<(), E>(())`), but the Markdown shows them literally. The
/// marker is removed, and an example that ends in `Ok::<_, E>(())` is wrapped in a function
/// returning that `Result`, so its `?` operators compile.
fn unhide_examples(lines: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(lines.len());
    let mut i = 0;
    while i < lines.len() {
        out.push(lines[i].clone());
        if !lines[i].starts_with("```") {
            i += 1;
            continue;
        }
        // Every fence opens a block that the next bare fence closes; only Rust ones are rewritten.
        let rust = lines[i] == "```rust" || lines[i] == "```";
        let start = i + 1;
        let end = lines[start..]
            .iter()
            .position(|l| l.starts_with("```"))
            .map_or(lines.len(), |n| start + n);
        let body: Vec<&str> = lines[start..end]
            .iter()
            .map(|l| {
                if l == "#" {
                    ""
                } else {
                    l.strip_prefix("# ").unwrap_or(l)
                }
            })
            .collect();
        if !rust {
            out.extend(lines[start..end].iter().cloned());
            if end < lines.len() {
                out.push(lines[end].clone());
            }
            i = end + 1;
            continue;
        }
        let hidden = lines[start..end]
            .iter()
            .any(|l| l == "#" || l.starts_with("# "));
        let ok_err = body.last().and_then(|l| {
            l.strip_prefix("Ok::<(), ")
                .and_then(|r| r.strip_suffix(">(())"))
        });
        match (hidden, ok_err) {
            (true, Some(err)) => {
                out.push(format!("fn example() -> Result<(), {err}> {{"));
                for l in &body[..body.len() - 1] {
                    out.push(if l.is_empty() {
                        String::new()
                    } else {
                        format!("    {l}")
                    });
                }
                out.push("    Ok(())".to_owned());
                out.push("}".to_owned());
            }
            _ => out.extend(body.iter().map(|l| (*l).to_owned())),
        }
        // The closing fence ends the block; the next line is prose again.
        if end < lines.len() {
            out.push(lines[end].clone());
        }
        i = end + 1;
    }
    out
}

/// Repairs what the converter renders in signatures: a lifetime comes out doubled (`''a`, one
/// apostrophe is the valid form), and a function's argument-position `impl Trait` appears as a
/// synthetic generic parameter (`</* synthetic */ impl IntoIterator<..>: IntoIterator<..>>`), which is
/// not valid Rust in the signature. The synthetic parameter is removed; the `impl` argument stays.
fn fix_signature(line: &str) -> String {
    let line = line.replace("''", "'");
    let marker = "/* synthetic */ impl ";
    let Some(at) = line.find(marker) else {
        return line;
    };
    // The synthetic parameter ends at the `>` that closes the parameter list, so the argument list
    // is the first `>(` after the marker (a `(` alone also occurs inside it, in a tuple type).
    let Some(paren) = line[at..].find(">(").map(|i| at + i + 1) else {
        return line;
    };
    if line[..at].ends_with(", ") {
        // `<S: Into, /* synthetic */ ...>(`: the list's own `>` closes the parameters that remain.
        format!("{}>{}", &line[..at - 2], &line[paren..])
    } else if line[..at].ends_with('<') {
        // `lambda</* synthetic */ ...>(` has no other parameter: drop the whole list.
        format!("{}{}", &line[..at - 1], &line[paren..])
    } else {
        line
    }
}

/// The `description:` front matter of a generated page: one double-quoted line, then a blank line.
#[must_use]
pub fn front_matter(description: &str) -> String {
    let one_line = description.split_whitespace().collect::<Vec<_>>().join(" ");
    let escaped = one_line.replace('\\', "\\\\").replace('"', "\\\"");
    format!("---\ndescription: \"{escaped}\"\n---\n\n")
}

/// [`front_matter`] of a page that the docs site leaves out of its menu. The page keeps its address
/// and stays in the search; an index page links to it.
#[must_use]
pub fn hidden_front_matter(description: &str) -> String {
    front_matter(description).replacen("\n---\n\n", "\nhide: true\n---\n\n", 1)
}

/// Builds rustdoc JSON for [`RUST_CRATES`] and writes (or with `check` compares) the Markdown pages.
///
/// # Errors
/// When the nightly or `rustdoc-md` is missing, a build fails, or with `check` a page is stale.
pub fn run_rust(root: &Path, check: bool) -> Result<(), String> {
    let target = root.join("target/rustdoc-json");
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .arg(format!("+{RUSTDOC_NIGHTLY}"))
        .args(["doc", "--no-deps", "--locked"])
        .env("CARGO_TARGET_DIR", &target)
        .env("RUSTDOCFLAGS", "-Zunstable-options --output-format json");
    for c in RUST_CRATES {
        cmd.args(["-p", c]);
    }
    let status = cmd.status().map_err(|e| format!("cannot run cargo: {e}"))?;
    if !status.success() {
        return Err(format!("cargo doc ({RUSTDOC_NIGHTLY}) failed: {status}"));
    }
    let out_dir = root.join("docs/reference/rust");
    let tmp = target.join("md");
    std::fs::create_dir_all(&tmp).map_err(|e| e.to_string())?;
    let mut mds: Vec<(&str, String)> = Vec::new();
    for c in RUST_CRATES {
        let stem = c.replace('-', "_");
        mds.push((
            c,
            markdown_of(
                &target.join(format!("doc/{stem}.json")),
                &tmp.join(format!("{c}.md")),
            )?,
        ));
    }
    write_or_check(&out_dir, &rust_pages(&out_dir, &mds), check)
}

/// The crate pages plus the index and `_meta.json`, as `(path, text)`.
fn rust_pages(out_dir: &Path, mds: &[(&str, String)]) -> Vec<(PathBuf, String)> {
    let mut pages: Vec<(PathBuf, String)> = Vec::new();
    let mut index = String::from(
        "---\ndescription: \"The public Rust API of the crates users build against, one page per crate.\"\n---\n\n\
         # Rust API reference\n\n<!-- @generated by `cargo xtask docs-rust`; do not edit. -->\n\n\
         The public API of the crates users build against. Published versions are also on docs.rs.\n\n\
         | Crate | Summary |\n|---|---|\n",
    );
    for (c, md) in mds {
        let summary = md
            .lines()
            .skip_while(|l| !l.starts_with("# Module"))
            .skip(1)
            .find(|l| !l.trim().is_empty())
            .unwrap_or("")
            .replace('|', "\\|");
        index.push_str(&format!("| [`{c}`]({c}.md) | {summary} |\n"));
        let fm = front_matter(&summary.replace("\\|", "|"));
        pages.push((out_dir.join(format!("{c}.md")), format!("{fm}{md}")));
    }
    pages.push((out_dir.join("index.md"), index));
    pages.push((
        out_dir.join("_meta.json"),
        "{\n  \"index\": \"Rust API\"\n}\n".to_owned(),
    ));
    pages
}

/// Writes the pages, or with `check` compares them with the files on disk.
fn write_or_check(out_dir: &Path, pages: &[(PathBuf, String)], check: bool) -> Result<(), String> {
    if check {
        let bad: Vec<String> = pages
            .iter()
            .filter(|(p, t)| std::fs::read_to_string(p).ok().as_deref() != Some(t.as_str()))
            .map(|(p, _)| p.display().to_string())
            .collect();
        return if bad.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "docs/reference/rust is stale (first: {}); run `cargo xtask docs-rust`",
                bad[0]
            ))
        };
    }
    std::fs::create_dir_all(out_dir).map_err(|e| e.to_string())?;
    for (p, t) in pages {
        std::fs::write(p, t).map_err(|e| format!("{}: {e}", p.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn front_matter_is_one_quoted_line() {
        assert_eq!(
            hidden_front_matter("Says \"hi\"."),
            "---\ndescription: \"Says \\\"hi\\\".\"\nhide: true\n---\n\n"
        );
        assert_eq!(
            front_matter("Says \"hi\"\n  and a \\ too."),
            "---\ndescription: \"Says \\\"hi\\\" and a \\\\ too.\"\n---\n\n"
        );
    }

    #[test]
    fn run_python_and_rust_report_a_missing_root() {
        let nowhere = Path::new("/no/such/root");
        assert!(run_python(nowhere, true).unwrap_err().contains("python3"));
        assert!(run_rust(nowhere, true).is_err());
    }

    #[test]
    fn fix_signature_drops_synthetic_generics_and_doubled_lifetimes() {
        assert_eq!(
            fix_signature(
                "pub fn coalesce</* synthetic */ impl IntoIterator<Item = Column>: IntoIterator<Item = crate::Column>>(cols: impl IntoIterator<Item = crate::Column>) -> crate::Column { /* ... */ }"
            ),
            "pub fn coalesce(cols: impl IntoIterator<Item = crate::Column>) -> crate::Column { /* ... */ }"
        );
        assert_eq!(
            fix_signature("pub struct Credentials<''a> {"),
            "pub struct Credentials<'a> {"
        );
        assert_eq!(
            fix_signature(
                "pub fn lambda<S: Into, /* synthetic */ impl IntoIterator<Item = S>: IntoIterator<Item = S>>(params: impl IntoIterator<Item = S>, body: crate::Column) -> crate::Column { /* ... */ }"
            ),
            "pub fn lambda<S: Into>(params: impl IntoIterator<Item = S>, body: crate::Column) -> crate::Column { /* ... */ }"
        );
        assert_eq!(
            fix_signature("pub fn plain<T>(x: T)"),
            "pub fn plain<T>(x: T)"
        );
        // A tuple type inside the synthetic parameter does not end the parameter list early.
        assert_eq!(
            fix_signature(
                "pub fn parse<'a, /* synthetic */ impl IntoIterator<Item = (&'a str, &'a str)>: IntoIterator<Item = (&'a str, &'a str)>>(s: impl IntoIterator<Item = (&'a str, &'a str)>) -> u8"
            ),
            "pub fn parse<'a>(s: impl IntoIterator<Item = (&'a str, &'a str)>) -> u8"
        );
        // A marker with no argument list after it, or with an unexpected prefix, is left as it is.
        assert_eq!(
            fix_signature("pub trait T</* synthetic */ impl Foo"),
            "pub trait T</* synthetic */ impl Foo"
        );
        assert_eq!(
            fix_signature("fn f where /* synthetic */ impl Foo()"),
            "fn f where /* synthetic */ impl Foo()"
        );
    }

    #[test]
    fn a_method_description_is_expanded_to_its_first_paragraph() {
        let json = r#"{"index":{"1":{"docs":"Swaps the tree for the one `json`\ndescribes (other keys).\n\n# Errors\n\nNone."},
            "2":{"docs":"One line only."},"3":{"docs":"Same start\nfirst."},"4":{"docs":"Same start\nsecond."},
            "5":{"docs":"Same line"},"6":{"docs":"Same line\nlonger."},
            "7":{"docs":"Fenced first\n```\ncode\n```"}}}"#;
        let map = first_paragraphs(json).unwrap();
        let md = "- ```rust\n  pub fn a() {}\n  ```\n  Swaps the tree for the one `json`\n\n- ```rust\n  pub fn b() {}\n  ```\n  Same start\n\n  Swaps the tree for the one `json`\n\n- ```rust\n  pub fn c() {}\n  ```\n  Same line\n\n- ```rust\n  pub fn d() {}\n  ```\n  Fenced first\n";
        assert_eq!(
            expand_first_lines(md, &map),
            "- ```rust\n  pub fn a() {}\n  ```\n  Swaps the tree for the one `json`\n  describes (other keys).\n\n- ```rust\n  pub fn b() {}\n  ```\n  Same start\n\n  Swaps the tree for the one `json`\n\n- ```rust\n  pub fn c() {}\n  ```\n  Same line\n\n- ```rust\n  pub fn d() {}\n  ```\n  Fenced first\n"
        );
    }

    #[test]
    fn tidy_drops_the_banner_and_the_blank_lines_after_it() {
        let t = tidy("# Crate Documentation\n\n**Format Version:** 57\n\n# Module `x`\n\nBody\n");
        assert_eq!(t, "# Module `x`\n\nBody\n");
    }

    #[test]
    fn item_path_links_become_their_label_and_file_links_stay() {
        assert_eq!(
            drop_item_links(
                "by [`name`](ScalarUdf::name) and [`v`](ScalarUdf::version) only, see [a](b.md#c) [x](Y::z"
            ),
            "by `name` and `v` only, see [a](b.md#c) [x](Y::z"
        );
        // A link whose `)` is on the next line, or an item link with no label bracket, is left alone.
        assert_eq!(drop_item_links("see [`a`](B::c"), "see [`a`](B::c");
        assert_eq!(drop_item_links("](A::b) and é[é](É::é)"), "](A::b) and éé");
    }

    #[test]
    fn the_index_lists_each_crate_with_its_first_module_line() {
        let out = Path::new("o");
        let pages = rust_pages(
            out,
            &[(
                "krishiv",
                "# Module `krishiv`\n\nThe | facade.\n".to_owned(),
            )],
        );
        let index = &pages[1].1;
        assert!(
            index.contains("| [`krishiv`](krishiv.md) | The \\| facade. |"),
            "{index}"
        );
        assert_eq!(pages.len(), 3);
        assert!(pages[2].0.ends_with("_meta.json"));
    }

    #[test]
    fn write_then_check_then_stale() {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let out = dir.path().join("rust");
        let pages = || vec![(out.join("a.md"), "A\n".to_owned())];
        assert!(write_or_check(&out, &pages(), true).is_err());
        assert!(write_or_check(&out, &pages(), false).is_ok());
        assert!(write_or_check(&out, &pages(), true).is_ok());
        std::fs::write(out.join("a.md"), "B\n").unwrap_or_default();
        let err = write_or_check(&out, &pages(), true)
            .err()
            .unwrap_or_default();
        assert!(err.contains("stale"), "{err}");
    }

    #[test]
    fn unhide_examples_wraps_a_result_example_and_unhides_setup() {
        let lines: Vec<String> = [
            "```rust",
            "# use a::B;",
            "let x = B::new()?;",
            "#",
            "# Ok::<(), a::Error>(())",
            "```",
            "```rust",
            "# use a::B;",
            "B::run();",
            "```",
            "```rust",
            "plain();",
            "```",
            "# Errors",
            "#",
            "Prose between blocks keeps its heading marker.",
            "```",
            "# hidden();",
            "```",
            "# Panics",
            "```text",
            "# not rust",
            "```",
            "# Examples",
            "```",
            "# use a::C;",
            "```",
        ]
        .map(String::from)
        .to_vec();
        let want = [
            "```rust",
            "fn example() -> Result<(), a::Error> {",
            "    use a::B;",
            "    let x = B::new()?;",
            "",
            "    Ok(())",
            "}",
            "```",
            "```rust",
            "use a::B;",
            "B::run();",
            "```",
            "```rust",
            "plain();",
            "```",
            "# Errors",
            "#",
            "Prose between blocks keeps its heading marker.",
            "```",
            "hidden();",
            "```",
            "# Panics",
            "```text",
            "# not rust",
            "```",
            "# Examples",
            "```",
            "use a::C;",
            "```",
        ];
        assert_eq!(unhide_examples(&lines), want);
    }
}
