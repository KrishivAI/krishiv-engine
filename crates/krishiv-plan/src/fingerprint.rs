// SPDX-License-Identifier: Apache-2.0
//! The definition fingerprint of a pipeline member (0.4 M4, design `0.4-M4-pipeline-deploy.md`
//! §3.2): `plan_fp`, the hash a deploy compares to tell whether a member's definition changed.
//!
//! It is a function over the **analyzed** [`Plan`], never decoded and never stored as a plan, so
//! no codec is involved. It is the plan's normalized encoding ([`crate::cache`]: attribute ids
//! renumbered in first-use order, origins out) with these differences:
//! - a scan is its resolved **name** and only the columns the plan references (name, type,
//!   nullability): never a table id, a pinned version or a column nothing reads, so a column
//!   added to a source leaves the fingerprint equal (design F7) and a referenced column whose
//!   type changed does not;
//! - a literal secret's value and a Python UDF's registration version are out, both being
//!   per process or per session;
//! - a subquery alias's spelling is out (references are ids by now); a column list stays;
//! - the result-affecting analysis configuration is in ([`ResolutionConf`], every field, and
//!   the Spark profile): a change to ANSI mode, the session time zone or a legacy flag changes
//!   the analysis, so it is a definition change.
//!
//! Types, literals, join kinds, frame bounds and every other enum enter as tags spelled out in
//! `cache/stable.rs`, never as their `Debug` text or discriminant: renaming or reordering a
//! variant in a later release leaves the fingerprint equal.
//!
//! What is **not** here: comments, table properties, schedules, `INCREMENTAL` mode and code
//! locations (they are deployment options, design §4.1); client code bytes (the deploy hashes
//! those and the artifacts beside the plan, §3.2 r3 F5, in the session crate that sees them).
//!
//! The fingerprint starts with [`FINGERPRINT_VERSION`]. A change to what the walk writes bumps
//! it, and the deploy then reads both the old and the new walk (design §3.2: N and N-1) or treats
//! the difference as `analyzer_changed`. [`ResolutionConf`] is destructured without `..`, so a
//! new flag does not compile until it is written here and the version is considered (a flag
//! written only when it is not the default leaves every recorded value as it was). The golden
//! values in `tests/fingerprint.rs` pin what version 3 writes.
//!
//! Scan and CTE reference columns are pruned to the referenced ones only when every node of the
//! plan is one the walk proves: scans and ranges, the one-row relation, project, filter,
//! aggregate (partial too), sort, limit, offset, tail, window, sample, observe, hints, subquery
//! aliases, joins, unions, distinct, set operations, `WITH` and its references. With any other
//! node (a shifted instance, a recursive loop, an unresolved form, ...) every such column
//! counts, so an added source column reads as a change: the fingerprint can over-report, never
//! under-report.

use std::collections::HashSet;
use std::sync::Arc;

use twox_hash::XxHash3_128;

use crate::analyzer::{ResolutionConf, SessionZone, SparkProfile};
use crate::cache::{self, stable};
use crate::{
    AttrId, CteRef, Expr, ExprNode, JoinCondition, LogicalPlan, Plan, PlanNode, ResolvedExpr,
};

/// The version of what [`plan_fingerprint`] writes.
pub const FINGERPRINT_VERSION: u8 = 3;

/// A member's `plan_fp`: XXH3-128, for change detection only (no security decision reads it).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlanFingerprint(u128);

impl PlanFingerprint {
    /// The 128 bits.
    #[must_use]
    pub const fn as_u128(self) -> u128 {
        self.0
    }

    /// The 16 bytes, big-endian: what a catalog stores.
    #[must_use]
    pub const fn to_bytes(self) -> [u8; 16] {
        self.0.to_be_bytes()
    }

    /// The fingerprint a catalog stored.
    #[must_use]
    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(bytes))
    }
}

/// The `plan_fp` of the analyzed `plan` under `profile` and `conf` (see the module docs).
#[must_use]
pub fn plan_fingerprint(
    plan: &Plan,
    profile: SparkProfile,
    conf: &ResolutionConf,
) -> PlanFingerprint {
    let keep = referenced_scan_columns(plan.root());
    let body = cache::fingerprint_digest(plan.root(), keep);
    let mut bytes = vec![FINGERPRINT_VERSION, profile.code()];
    write_conf(&mut bytes, conf);
    bytes.extend_from_slice(&body.to_le_bytes());
    PlanFingerprint(XxHash3_128::oneshot(&bytes))
}

/// The columns of its scans that the analyzed `plan` reads, exactly those [`plan_fingerprint`] covers: a change
/// of any other source column leaves the fingerprint equal. `None` when that is not known; then every column
/// counts as read.
#[must_use]
pub fn scan_columns_read(plan: &Plan) -> Option<HashSet<AttrId>> {
    let ids = referenced_scan_columns(plan.root())?;
    Some(ids.into_iter().map(AttrId).collect())
}

/// `key_fp`: the declared primary-key columns in order; no key is a fixed value, so "no key"
/// and "a key" never collide.
///
/// The names are hashed as given: pass them as the member's analyzed schema spells them, not as
/// the `PRIMARY KEY` clause does. Folding them here would make `a` and `A` one column under
/// case-sensitive analysis.
#[must_use]
pub fn key_fingerprint(key_columns: &[&str]) -> PlanFingerprint {
    let mut bytes = vec![FINGERPRINT_VERSION, b'k'];
    bytes.extend_from_slice(&(key_columns.len() as u64).to_le_bytes());
    for c in key_columns {
        write_text(&mut bytes, c);
    }
    PlanFingerprint(XxHash3_128::oneshot(&bytes))
}

fn write_text(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u64).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn write_flags(out: &mut Vec<u8>, flags: &[bool]) {
    out.extend_from_slice(&(flags.len() as u64).to_le_bytes());
    out.extend(flags.iter().map(|f| u8::from(*f)));
}

/// Writes every field of `conf`. Booleans go in declaration order; the others by the
/// spelled tags of `cache::stable`, the zone by its offset or id; a flag newer than version 1
/// only when it is not the default. Destructured without `..` on purpose.
fn write_conf(out: &mut Vec<u8>, conf: &ResolutionConf) {
    let ResolutionConf {
        case_sensitive,
        ansi,
        group_by_aliases,
        group_by_ordinal,
        order_by_ordinal,
        lateral_column_alias,
        decimal_precision_loss,
        map_key_dedup_last_win,
        legacy_java_charsets,
        legacy_coding_error_action,
        run_sql_on_files,
        legacy_percentile_disc,
        timestamp_ntz,
        session_zone,
        legacy_negative_index_in_array_insert,
        cte_precedence,
        allow_parameterless_count,
        allow_star_with_single_table_identifier_in_count,
        udf_parameter_shadows_function,
        legacy_time_parser,
        time_type,
        legacy_interval,
        legacy_null_in_empty_list,
        concat_binary_as_string,
        allow_hash_on_map,
        legacy_exists_in_count,
        legacy_scalar_count,
        scalar_single_join,
        legacy_group_by_non_equality,
        decorrelate_limit,
        decorrelate_offset,
        in_join_condition_as_join,
        legacy_count_bug,
        decorrelate_inner_query,
        char_varchar_as_string,
        timestamp_nanos_types,
        default_collation,
        prioritize_ordinal_in_sort,
        optimize_one_row_subquery,
        insert_map_sort_in_distinct,
        elt_output_as_string,
        json_ignore_null_fields,
    } = conf;
    write_flags(
        out,
        &[
            *case_sensitive,
            *ansi,
            *group_by_aliases,
            *group_by_ordinal,
            *order_by_ordinal,
            *lateral_column_alias,
            *decimal_precision_loss,
            *map_key_dedup_last_win,
            *legacy_java_charsets,
            *legacy_coding_error_action,
            *run_sql_on_files,
            *legacy_percentile_disc,
            *timestamp_ntz,
            *legacy_negative_index_in_array_insert,
            *allow_parameterless_count,
            *allow_star_with_single_table_identifier_in_count,
            *udf_parameter_shadows_function,
            *legacy_time_parser,
            *time_type,
            *legacy_interval,
            *legacy_null_in_empty_list,
            *concat_binary_as_string,
            *allow_hash_on_map,
            *legacy_exists_in_count,
            *legacy_scalar_count,
            *scalar_single_join,
            *legacy_group_by_non_equality,
            *decorrelate_limit,
            *decorrelate_offset,
            *in_join_condition_as_join,
            *legacy_count_bug,
            *decorrelate_inner_query,
            *char_varchar_as_string,
            *timestamp_nanos_types,
            *prioritize_ordinal_in_sort,
            *optimize_one_row_subquery,
            *insert_map_sort_in_distinct,
        ],
    );
    match session_zone {
        None => write_text(out, "none"),
        Some(SessionZone::Fixed(seconds)) => {
            write_text(out, "fixed");
            out.extend_from_slice(&seconds.to_le_bytes());
        }
        Some(SessionZone::Region(region)) => {
            write_text(out, "region");
            write_text(out, region.id());
        }
    }
    write_text(out, stable::cte_precedence(*cte_precedence));
    out.extend_from_slice(&default_collation.id().to_le_bytes());
    // Flags added after version 1 was pinned: written by name, and only when they differ from
    // the default, so a value recorded before the flag existed still compares equal.
    let defaults = ResolutionConf::default();
    for (name, value, default) in [
        (
            "elt_output_as_string",
            *elt_output_as_string,
            defaults.elt_output_as_string,
        ),
        (
            "json_ignore_null_fields",
            *json_ignore_null_fields,
            defaults.json_ignore_null_fields,
        ),
    ] {
        if value != default {
            write_text(out, name);
        }
    }
}

/// The raw ids of the scan columns the plan references, or `None` when the walk meets a node it
/// does not prove (every scan column then counts, so the fingerprint only over-reports change).
///
/// A column is referenced when an expression anywhere names it (subquery plans included), when
/// it reaches the root's output, or when a node consumes its input by position (a union, a set
/// operation, a distinct, a join `USING`, a column-list alias): such a node references every
/// output of its inputs. Projections pass a column through only if it is named in them, which
/// the expression walk already counts.
fn referenced_scan_columns(root: &LogicalPlan) -> Option<HashSet<u64>> {
    let mut refs: HashSet<u64> = HashSet::new();
    let mut seen: HashSet<*const LogicalPlan> = HashSet::new();
    // Expressions share subtrees too: one visit each, or a chain of reuses is exponential.
    let mut seen_exprs: HashSet<*const Expr> = HashSet::new();
    let mut stack: Vec<&LogicalPlan> = vec![root];
    let mut cte_refs: Vec<&CteRef> = Vec::new();
    for c in root.resolved_output()? {
        refs.insert(c.id.0);
    }
    while let Some(p) = stack.pop() {
        if !seen.insert(std::ptr::from_ref(p)) {
            continue;
        }
        let mut subplans: Vec<&LogicalPlan> = Vec::new();
        p.for_each_expr(&mut |e| collect(e, &mut refs, &mut subplans, &mut seen_exprs));
        let positional = match &p.node {
            PlanNode::Scan(_)
            | PlanNode::StreamScan(_)
            | PlanNode::OneRowRelation
            | PlanNode::Range { .. }
            | PlanNode::Project { .. }
            | PlanNode::Filter { .. }
            | PlanNode::Aggregate { .. }
            | PlanNode::PartialAggregate { .. }
            | PlanNode::Sort { .. }
            | PlanNode::Limit { .. }
            | PlanNode::Offset { .. }
            | PlanNode::Tail { .. }
            | PlanNode::Window { .. }
            | PlanNode::EventTimeWatermark { .. }
            | PlanNode::StreamDeduplicate { .. }
            | PlanNode::CollectMetrics { .. }
            | PlanNode::Sample { .. }
            | PlanNode::Hint { .. }
            | PlanNode::JoinHint { .. }
            | PlanNode::WithCte { .. } => false,
            PlanNode::CteRef(r) => {
                cte_refs.push(r);
                false
            }
            PlanNode::SubqueryAlias { columns, .. } => !columns.is_empty(),
            PlanNode::Join { condition, .. } => {
                matches!(condition, JoinCondition::Using(_) | JoinCondition::Natural)
            }
            PlanNode::Union { .. } | PlanNode::Distinct { .. } | PlanNode::SetOp { .. } => true,
            // Anything else (a shifted instance, a loop, an unresolved form, a node with
            // ids outside its expressions): no pruning at all.
            _ => return None,
        };
        let mut children: Vec<&LogicalPlan> = Vec::new();
        p.for_each_child(&mut |c: &Arc<LogicalPlan>| children.push(c));
        if positional {
            for c in &children {
                for col in c.resolved_output()? {
                    refs.insert(col.id.0);
                }
            }
        }
        stack.extend(children);
        for s in subplans {
            // A subquery's output is what its expression consumes.
            for col in s.resolved_output()? {
                refs.insert(col.id.0);
            }
            stack.push(s);
        }
    }
    // A reference reads its definition's columns under new ids. Repeat, since a definition
    // may itself read an earlier one.
    let mut grew = true;
    while grew {
        grew = false;
        for r in &cte_refs {
            for (source, output) in r.source.iter().zip(&r.output) {
                if refs.contains(&output.id.0) {
                    grew |= refs.insert(source.0);
                }
            }
        }
    }
    Some(refs)
}

fn collect<'a>(
    e: &'a Expr,
    refs: &mut HashSet<u64>,
    subplans: &mut Vec<&'a LogicalPlan>,
    seen: &mut HashSet<*const Expr>,
) {
    if !seen.insert(std::ptr::from_ref(e)) {
        return;
    }
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(b) | ResolvedExpr::OuterColumn(b)) => {
            refs.insert(b.id.0);
        }
        ExprNode::Subquery { plan, .. } => subplans.push(plan),
        _ => {}
    }
    e.for_each_child(&mut |c| collect(c, refs, subplans, seen));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Builtin;

    /// Each level uses the one below twice, sharing its arguments: 2^60 paths, 121 nodes.
    #[test]
    fn a_shared_expression_is_walked_once_per_node() {
        let mut e = Expr::column(["a"]);
        for _ in 0..60 {
            e = Expr::builtin(Builtin::Add, vec![e.clone(), e]);
        }
        let (mut refs, mut subplans, mut seen) = (HashSet::new(), Vec::new(), HashSet::new());
        collect(&e, &mut refs, &mut subplans, &mut seen);
        assert_eq!(seen.len(), 121);
    }
}
