// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask package-pages [--check]`: writes the "What's new in X.Y" section of the package pages
//! (`python/PYPI.md`, the `krishiv` and `krishiv-cli` crate READMEs) from the Highlights of the newest
//! `docs/releases/X.Y.Z.md`.
//!
//! The section sits between `<!-- whats-new:begin -->` and `<!-- whats-new:end -->`. Each highlight becomes one bullet:
//! its bold lead and first sentence, with links reduced to their text (a relative link does not resolve on PyPI or
//! crates.io). `--check` writes nothing and fails when a page is out of date, so a release cannot ship a page that
//! still describes the last one; `source-guard` runs the same check.

#![expect(clippy::print_stdout, reason = "command output is the interface")]

use std::path::Path;

/// The pages that carry the section, relative to the repository root.
const PAGES: &[&str] = &[
    "python/PYPI.md",
    "crates/krishiv/README.md",
    "crates/krishiv-cli/README.md",
];
const BEGIN: &str = "<!-- whats-new:begin -->";
const END: &str = "<!-- whats-new:end -->";

/// `[text](target)` reduced to `text`.
fn strip_links(line: &str) -> String {
    let mut out = String::new();
    let mut rest = line;
    while let Some(open) = rest.find('[') {
        let after = &rest[open + 1..];
        let linked = after.find("](").and_then(|mid| {
            let close = after[mid + 2..].find(')')?;
            Some((mid, mid + 2 + close))
        });
        match linked {
            Some((mid, close)) => {
                out.push_str(&rest[..open]);
                out.push_str(&after[..mid]);
                rest = &after[close + 1..];
            }
            None => {
                out.push_str(&rest[..=open]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

/// The first sentence of `text`: up to and including the first `. ` (or the whole text).
fn first_sentence(text: &str) -> &str {
    text.find(". ").map_or(text, |i| &text[..=i])
}

/// The bullets of the `## Highlights` section of a release page, one string per bullet.
fn highlights(notes: &str) -> Vec<String> {
    let mut bullets: Vec<String> = Vec::new();
    let mut inside = false;
    for line in notes.lines() {
        if let Some(title) = line.strip_prefix("## ") {
            inside = title.trim() == "Highlights";
        } else if inside {
            if let Some(item) = line.strip_prefix("- ") {
                bullets.push(item.to_owned());
            } else if let (Some(last), true) = (bullets.last_mut(), line.starts_with("  ")) {
                last.push(' ');
                last.push_str(line.trim());
            }
        }
    }
    bullets
        .iter()
        .map(|b| format!("- {}", first_sentence(&strip_links(b))))
        .collect()
}

/// The newest release page: `(major.minor, text)` of the highest `docs/releases/N.N.N.md`.
fn newest_release(root: &Path) -> Result<(String, String), String> {
    let dir = root.join("docs/releases");
    let mut best: Option<((u32, u32, u32), std::path::PathBuf)> = None;
    for entry in std::fs::read_dir(&dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let parts: Vec<u32> = stem.split('.').filter_map(|p| p.parse().ok()).collect();
        if let ([a, b, c], 3) = (parts.as_slice(), stem.split('.').count()) {
            let key = (*a, *b, *c);
            if best.as_ref().is_none_or(|(k, _)| key > *k) {
                best = Some((key, path));
            }
        }
    }
    let ((a, b, _), path) = best.ok_or("docs/releases has no N.N.N.md page")?;
    let text = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok((format!("{a}.{b}"), text))
}

/// `page` with the text between the markers replaced by `section`; `None` when it already matches.
fn replaced(page: &str, section: &str) -> Result<Option<String>, String> {
    let begin = page
        .find(BEGIN)
        .ok_or_else(|| format!("no {BEGIN} marker"))?;
    let end = page.find(END).ok_or_else(|| format!("no {END} marker"))?;
    if end < begin {
        return Err(format!("{END} comes before {BEGIN}"));
    }
    let new = format!("{}{BEGIN}\n{section}\n{}", &page[..begin], &page[end..]);
    Ok((new != page).then_some(new))
}

/// The section text for the newest release.
fn section(root: &Path) -> Result<String, String> {
    let (minor, notes) = newest_release(root)?;
    let bullets = highlights(&notes);
    if bullets.is_empty() {
        return Err(format!(
            "the {minor} release page has no Highlights bullets"
        ));
    }
    Ok(format!(
        "## What's new in {minor}\n\n{}\n",
        bullets.join("\n")
    ))
}

/// The pages that are out of date, one message each. A tree with none of the package pages (a `source-guard`
/// fixture) has nothing to check.
///
/// # Errors
/// A missing release page, a page without Highlights or a package page without its markers.
pub fn stale_pages(root: &Path) -> Result<Vec<String>, String> {
    if !PAGES.iter().any(|rel| root.join(rel).is_file()) {
        return Ok(Vec::new());
    }
    let section = section(root)?;
    let mut stale = Vec::new();
    for rel in PAGES {
        let page = std::fs::read_to_string(root.join(rel)).map_err(|e| format!("{rel}: {e}"))?;
        if replaced(&page, section.trim_end())
            .map_err(|e| format!("{rel}: {e}"))?
            .is_some()
        {
            stale.push(format!(
                "{rel}: the What's new section is out of date; run `cargo xtask package-pages`"
            ));
        }
    }
    Ok(stale)
}

/// Runs the command.
///
/// # Errors
/// As [`stale_pages`], a write failure, or (with `check`) any out-of-date page.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    if check {
        let stale = stale_pages(root)?;
        return if stale.is_empty() {
            Ok(())
        } else {
            Err(stale.join("\n"))
        };
    }
    let section = section(root)?;
    for rel in PAGES {
        let path = root.join(rel);
        let page = std::fs::read_to_string(&path).map_err(|e| format!("{rel}: {e}"))?;
        if let Some(new) = replaced(&page, section.trim_end()).map_err(|e| format!("{rel}: {e}"))? {
            std::fs::write(&path, new).map_err(|e| format!("{rel}: {e}"))?;
            println!("updated {rel}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn highlights_are_first_sentences_without_links() {
        let notes = "# R\n\n## Highlights\n\n- **A.** One thing. See [the guide](../g.md) too.\n- **B.** Wraps\n  over lines. More.\n\n## Next\n- skip\n";
        assert_eq!(
            highlights(notes),
            vec!["- **A.** One thing.", "- **B.** Wraps over lines."]
        );
        assert_eq!(strip_links("a [b](c) d [e"), "a b d [e");
    }

    #[test]
    fn a_tree_without_package_pages_has_nothing_stale() {
        let root = std::env::temp_dir().join(format!("package-pages-{}", std::process::id()));
        std::fs::create_dir_all(root.join("python")).unwrap();
        assert_eq!(stale_pages(&root), Ok(Vec::new()));
        // One page is enough to demand the release notes.
        std::fs::write(root.join(PAGES[0]), "no markers").unwrap();
        assert!(stale_pages(&root).is_err());
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn replaced_rewrites_between_markers_only() {
        let page = format!("top\n{BEGIN}\nold\n{END}\nbottom\n");
        let new = replaced(&page, "new").unwrap().unwrap();
        assert_eq!(new, format!("top\n{BEGIN}\nnew\n{END}\nbottom\n"));
        assert_eq!(replaced(&new, "new").unwrap(), None);
        assert!(replaced("no markers", "x").is_err());
    }
}
