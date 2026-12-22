// SPDX-License-Identifier: Apache-2.0
//! `cargo xtask docs-mv-reasons [--check]`: the two tables of
//! `docs/guides/incremental-views.md` that come from the refresh reasons in `krishiv-plan`, so
//! the page says what `EXPLAIN INCREMENTAL` prints.

use std::fmt::Write as _;
use std::path::Path;

use krishiv_plan::ivm::reason::{IncrementalMode, ModeAction, NonIncrementalOp, RefreshReason};

const PAGE: &str = "docs/guides/incremental-views.md";

fn action(reason: &RefreshReason, mode: IncrementalMode) -> &'static str {
    match reason.action(mode) {
        ModeAction::Full => "full refresh",
        ModeAction::ErrorAtCreate => "refused at CREATE",
        ModeAction::ErrorAtRefresh => "refresh fails",
        ModeAction::NotApplicable => "does not arise",
    }
}

fn reasons_table() -> String {
    use IncrementalMode::{Always, Auto, Never};
    let mut out = String::from("| Id | Meaning | AUTO | ALWAYS | NEVER |\n|---|---|---|---|---|\n");
    for reason in RefreshReason::known_in_precedence_order() {
        let (id, text) = match &reason {
            RefreshReason::NonIncrementalOperator(_) => (
                "non_incremental_operator(operator)".to_owned(),
                "the query has an operator with no incremental rule (see Operators that need a full refresh)".to_owned(),
            ),
            other => (other.kind().to_owned(), other.plain_text().into_owned()),
        };
        let _ = writeln!(
            out,
            "| `{id}` | {text} | {} | {} | {} |",
            action(&reason, Auto),
            action(&reason, Always),
            action(&reason, Never),
        );
    }
    out
}

fn operators_table() -> String {
    let mut out = String::from("| Operator | What it is | What to do |\n|---|---|---|\n");
    for op in NonIncrementalOp::all_known() {
        let _ = writeln!(
            out,
            "| `{}` | {} | {} |",
            op.as_str(),
            op.plain_text(),
            op.advice()
        );
    }
    out
}

/// `page` with the text between the `name` markers replaced by `table`.
fn splice(page: &str, name: &str, table: &str) -> Result<String, String> {
    let begin = format!("<!-- begin generated: {name} -->\n");
    let end = format!("<!-- end generated: {name} -->");
    let missing = || format!("{PAGE} has no markers for {name}");
    let (head, rest) = page.split_once(&begin).ok_or_else(missing)?;
    let (_, tail) = rest.split_once(&end).ok_or_else(missing)?;
    Ok(format!("{head}{begin}\n{table}\n{end}{tail}"))
}

/// Writes the tables into the page, or with `check` fails when they are stale.
///
/// # Errors
///
/// The page cannot be read or written, lacks a marker, or (with `check`) is stale.
pub fn run(root: &Path, check: bool) -> Result<(), String> {
    let path = root.join(PAGE);
    let page = std::fs::read_to_string(&path).map_err(|e| format!("{PAGE}: {e}"))?;
    let fresh = splice(&page, "reasons", &reasons_table())?;
    let fresh = splice(&fresh, "operators", &operators_table())?;
    if fresh == page {
        Ok(())
    } else if check {
        Err(format!(
            "{PAGE} is stale: run `cargo xtask docs-mv-reasons`"
        ))
    } else {
        std::fs::write(&path, fresh).map_err(|e| format!("{PAGE}: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_committed_page_is_current() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        run(&root, true).unwrap();
    }

    #[test]
    fn a_page_without_markers_is_refused() {
        assert!(splice("text", "reasons", "table").is_err());
    }
}
