// SPDX-License-Identifier: Apache-2.0
//! `EXPLAIN INCREMENTAL` (P4-T046): the fixed output sections and the two
//! lints, as plain data with no planner behind it.
//!
//! This is the shell. The incrementalization pass (M1) fills the plan, the
//! per-operator state, the refresh-level reasons and the operator
//! annotations; until then those sections say so. The lints read facts the
//! pass will also supply (an arrangement key, the two sides of a join key),
//! so they are functions over those facts and need no plan.

use std::fmt::Write as _;

/// The section headings, in output order. Fixed: a golden pins them.
pub const SECTIONS: [&str; 5] = [
    "== Incremental Plan ==",
    "== State per Operator ==",
    "== Refresh-Level Reasons ==",
    "== Operator Annotations ==",
    "== Lints ==",
];

/// The text of a section the incrementalization pass has not filled yet.
const NOT_AVAILABLE: &str = "(not available: the incrementalization pass is not in this build)";
/// The text of the lints section when no lint ran: not the same as finding none.
const LINTS_NOT_EVALUATED: &str =
    "(not evaluated: no lint runs in this build, so an empty list does not mean the view is clean)";

/// A finding about an incremental view definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lint {
    /// A stable code.
    pub code: &'static str,
    /// What is wrong and what to do.
    pub message: String,
}

/// The arrangement key of a join or aggregate, against the view's declared
/// `PRIMARY KEY`.
///
/// Every output column in the key with no `PRIMARY KEY` means state keyed on
/// whole rows: it grows with the data, not with the keys.
#[must_use]
pub fn lint_all_columns_key(
    output_columns: &[String],
    key_columns: &[String],
    primary_key: &[String],
) -> Option<Lint> {
    let all = !output_columns.is_empty()
        && output_columns
            .iter()
            .all(|c| key_columns.iter().any(|k| k.eq_ignore_ascii_case(c)));
    (all && primary_key.is_empty()).then(|| Lint {
        code: "ALL_COLUMNS_KEY_NO_PRIMARY_KEY",
        message: "the arrangement key is every output column and the view has no PRIMARY KEY; \
                  declare PRIMARY KEY (...) so state is keyed on it"
            .to_owned(),
    })
}

/// One equi-join key pair with the type of each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinKey {
    /// The left expression's text.
    pub left: String,
    /// The left type's name.
    pub left_type: String,
    /// The right expression's text.
    pub right: String,
    /// The right type's name.
    pub right_type: String,
}

/// A join key whose sides differ in type: the engine casts one side, and the
/// arrangement is keyed on the cast value.
#[must_use]
pub fn lint_implicit_cast_join_keys(keys: &[JoinKey]) -> Vec<Lint> {
    keys.iter()
        .filter(|k| !k.left_type.eq_ignore_ascii_case(&k.right_type))
        .map(|k| Lint {
            code: "IMPLICIT_CAST_JOIN_KEY",
            message: format!(
                "join key {} = {} compares {} with {}: cast one side explicitly so the \
                 arrangement key has one type",
                k.left, k.right, k.left_type, k.right_type
            ),
        })
        .collect()
}

/// What `EXPLAIN INCREMENTAL` prints.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IncrementalExplain {
    /// The incremental plan, one line each; empty until M1.
    pub plan: Vec<String>,
    /// State per operator; empty until M1.
    pub state: Vec<String>,
    /// Refresh-level reasons (`as_str()` of M1's enum); empty until M1.
    pub reasons: Vec<String>,
    /// Operator annotations; empty until M1.
    pub annotations: Vec<String>,
    /// The lints; `None` when none was evaluated, `Some` of an empty list when
    /// they ran and found nothing.
    pub lints: Option<Vec<Lint>>,
}

impl IncrementalExplain {
    /// The output of a build with no incrementalization pass: the sections,
    /// each saying it is not available, and the lints not evaluated.
    #[must_use]
    pub fn shell() -> Self {
        Self::default()
    }

    /// The shell with the lints evaluated: an empty list prints `(none)`.
    #[must_use]
    pub fn with_lints(lints: Vec<Lint>) -> Self {
        Self {
            lints: Some(lints),
            ..Self::default()
        }
    }

    /// The text: every section heading in [`SECTIONS`] order, each followed
    /// by its lines.
    #[must_use]
    pub fn render(&self) -> String {
        let bodies: [Vec<String>; 5] = [
            self.plan.clone(),
            self.state.clone(),
            self.reasons.clone(),
            self.annotations.clone(),
            self.lints
                .iter()
                .flatten()
                .map(|l| format!("{}: {}", l.code, l.message))
                .collect(),
        ];
        let mut out = String::new();
        for (i, (heading, body)) in SECTIONS.iter().zip(bodies).enumerate() {
            let _ = writeln!(out, "{heading}");
            if body.is_empty() {
                // The lints section is "(none)" only once they ran.
                let text = match (i, &self.lints) {
                    (4, Some(_)) => "(none)",
                    (4, None) => LINTS_NOT_EVALUATED,
                    _ => NOT_AVAILABLE,
                };
                let _ = writeln!(out, "{text}");
            }
            for line in body {
                let _ = writeln!(out, "{line}");
            }
        }
        out
    }
}
