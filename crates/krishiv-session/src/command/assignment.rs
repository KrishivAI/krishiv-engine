// SPDX-License-Identifier: Apache-2.0
//! Helpers of `SET` assignments: the key shapes, duplicate targets and
//! unresolved names, and the padded query an assigned value is read with.

use std::collections::HashSet;

use super::*;

/// `name` on `search_path`, which it is not shaped like, as Spark reports
/// an unresolvable variable name: the written parts quoted, at the name.
pub(crate) fn unresolved_variable(
    name: &ObjectName,
    search_path: &str,
    text: &RedactedSql,
) -> KrishivError {
    KrishivError::from(UnresolvedVariable {
        variable_name: quote_name(name),
        search_path: search_path.to_owned(),
    })
    .with_query_context(ErrorQueryContext::sql(
        text.fragment(name.span.start..name.span.end),
        name.span.start,
        name.span.end.saturating_sub(1),
    ))
}

/// The duplicate targets of one assignment, as Spark reports them: the
/// lower-case name quoted, like `` `var1` ``.
pub(crate) fn duplicate_targets(keys: &[String]) -> Result<(), KrishivError> {
    let mut seen = HashSet::new();
    for key in keys {
        if !seen.insert(key) {
            return Err(DuplicateAssignments {
                name_list: format!("`{}`", key.replace('`', "``")),
            }
            .into());
        }
    }
    Ok(())
}

/// The parts of a plain `SET key = ...` assignment when the key is shaped
/// like a variable (`v`, `session.v` or `system.session.v`, in any letter
/// case): a backquoted key is one part, whatever dots it holds. The shape
/// check is [`variable_name`]'s, so resolution here cannot drift from the
/// analyzer's.
pub(super) fn assign_variable_parts(
    key: &str,
    key_span: Span,
    text: &RedactedSql,
) -> Option<Vec<String>> {
    if key.is_empty() {
        return None;
    }
    let parts: Vec<String> = if text.fragment(key_span.start..key_span.end).starts_with('`') {
        vec![key.to_owned()]
    } else {
        key.split('.').map(str::to_owned).collect()
    };
    let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
    variable_name(&refs).is_some().then_some(parts)
}

/// `prefix + slice + suffix` with `slice` starting at its offset in the
/// command: spaces pad the gap, so error spans inside `slice` keep the
/// command's coordinates.
pub(crate) fn padded_select(prefix: &str, slice: &str, slice_start: usize, suffix: &str) -> String {
    let mut sql = String::new();
    sql.push_str(prefix);
    for _ in 0..slice_start.saturating_sub(prefix.len()) {
        sql.push(' ');
    }
    sql.push_str(slice);
    sql.push_str(suffix);
    sql
}
