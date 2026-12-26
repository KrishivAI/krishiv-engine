// SPDX-License-Identifier: Apache-2.0
//! Which operators skip the rows their expressions fail on: those between
//! scans with `onBadRecord=skip` or `dead_letter` and the first stateful
//! operator.

use std::collections::BTreeMap;

use krishiv_common::secret::OptionValue;
use krishiv_io::ON_BAD_RECORD;
use krishiv_plan::{Expr, ReadSource, is_deterministic};

use crate::operators::BadRows;
use crate::physical::{PhysNode, ProjectItemPlan};

/// The skipped-row count for an operator over `input` that evaluates
/// `exprs`, or `None` when a failing row must fail the query: a scan below
/// says neither `skip` nor `dead_letter`, an operator in between is not a stateless one, or an
/// expression cannot be evaluated a second time for part of a batch (it is
/// not deterministic, or the node reads a subquery). The rows are kept as
/// `operator`'s when any scan below says `dead_letter`.
pub(super) fn bad_rows<'a>(
    operator: &'static str,
    input: &PhysNode,
    exprs: impl IntoIterator<Item = &'a Expr>,
    has_subqueries: bool,
) -> Option<BadRows> {
    if has_subqueries || !exprs.into_iter().all(is_deterministic) {
        return None;
    }
    let mut scans = Vec::new();
    if !scans_of(input, &mut scans) {
        return None;
    }
    let mut keeps = false;
    for (_, options) in &scans {
        keeps |= match on_bad_record(options) {
            Some(v) if v.eq_ignore_ascii_case("dead_letter") => true,
            Some(v) if v.eq_ignore_ascii_case("skip") => false,
            _ => return None,
        };
    }
    if !keeps {
        return Some(BadRows::default());
    }
    let source = match scans.as_slice() {
        [(source, _)] => Some(source.clone()),
        _ => None,
    };
    Some(BadRows::keeping(operator, source))
}

/// The expressions of a `Project` node's items.
pub(super) fn item_exprs(items: &[ProjectItemPlan]) -> impl Iterator<Item = &Expr> {
    items.iter().filter_map(|i| match i {
        ProjectItemPlan::Expr { expr, .. } => Some(&**expr),
        ProjectItemPlan::Column { .. } | ProjectItemPlan::NullOf { .. } => None,
    })
}

type Options = BTreeMap<String, OptionValue>;

/// Adds the scans `node`'s rows come from to `scans`, each with its name (the
/// table's, or the paths read); `false` when a row may come from anything
/// else than a scan of a table or of files through stateless operators.
fn scans_of<'a>(node: &'a PhysNode, scans: &mut Vec<(String, &'a Options)>) -> bool {
    match node {
        PhysNode::Scan(s) => match &s.scan.source {
            ReadSource::Table { name, options, .. } => {
                scans.push((name.join("."), options));
                true
            }
            ReadSource::Files { paths, options, .. } => {
                // `Display` leaves out the secret parts of a path.
                let paths: Vec<String> = paths.iter().map(ToString::to_string).collect();
                scans.push((paths.join(","), options));
                true
            }
            _ => false,
        },
        PhysNode::Filter { input, .. }
        | PhysNode::Project { input, .. }
        | PhysNode::Generate { input, .. }
        | PhysNode::ReplicateRows { input, .. }
        | PhysNode::Sample { input, .. } => scans_of(input, scans),
        PhysNode::Union { inputs } => inputs.iter().all(|i| scans_of(i, scans)),
        _ => false,
    }
}

fn on_bad_record(options: &Options) -> Option<&str> {
    options
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(ON_BAD_RECORD))
        .and_then(|(_, v)| v.as_plain())
}
