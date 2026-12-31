// SPDX-License-Identifier: Apache-2.0
//! What a deploy reads off its members' unresolved plans before any of them is analysed: the
//! tables they name, the client code they call, and the order in which they can be analysed.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{Expr, ExprNode, LogicalPlan, PlanNode, ReadSource, SqlArgs};

use super::DatasetName;
use super::analysis::folded;
use super::conf::Lower;

/// What one unresolved plan names. Views and functions of others are not expanded.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Names {
    /// The tables and views it reads, as written.
    pub(crate) tables: Vec<Vec<String>>,
    /// The client code it calls: the names under which the translator registered it.
    pub(crate) code: BTreeSet<String>,
}

/// Collects the [`Names`] of `plan`. `lower` gives the plan of SQL text embedded in it. A name a
/// `WITH` clause in scope defines, compared by `case_sensitive`, is not a table the plan reads.
pub(crate) fn names(
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    lower: Lower<'_>,
) -> Result<Names, KrishivError> {
    let mut out = Names::default();
    // Each plan with the folded `WITH` names in scope where it stands.
    let mut plans = vec![(Arc::clone(plan), Arc::new(BTreeSet::<String>::new()))];
    let mut visited = Vec::new();
    let mut seen = BTreeSet::new();
    while let Some((plan, ctes)) = plans.pop() {
        // A shared plan can read a name as a table in one place and as a `WITH` name in another.
        if !seen.insert((Arc::as_ptr(&plan) as usize, Arc::clone(&ctes))) {
            continue;
        }
        let mut exprs: Vec<Arc<Expr>> = Vec::new();
        match &plan.node {
            PlanNode::Read(ReadSource::Table { name, .. }) => {
                push_table(&mut out, name, &ctes, case_sensitive);
            }
            PlanNode::TableFunction { name, args } => {
                if is_client_code(name) {
                    out.code.insert(name.clone());
                }
                exprs.extend(args.iter().cloned());
            }
            PlanNode::Sql { query, args } => {
                // SQL text is a query of its own: no outer `WITH` name reaches into it.
                plans.push((lower(query, args)?, Arc::default()));
                match args {
                    SqlArgs::None => {}
                    SqlArgs::Positional(args) => exprs.extend(args.iter().cloned()),
                    SqlArgs::Named(args) => exprs.extend(args.values().cloned()),
                    _ => {
                        return Err(super::unsupported(
                            "this kind of SQL argument in a declarative pipeline",
                        ));
                    }
                }
            }
            PlanNode::Scan(scan) => {
                if let ReadSource::Table { name, .. } = &scan.source {
                    push_table(&mut out, name, &ctes, case_sensitive);
                }
            }
            PlanNode::MapPartitions { udf, .. }
            | PlanNode::GroupMap { udf, .. }
            | PlanNode::CoGroupMap { udf, .. }
            | PlanNode::PythonTableFunction { udf, .. } => {
                out.code.insert(udf.name.clone());
            }
            PlanNode::StatefulMap(map) => {
                out.code.insert(map.udf.name.clone());
            }
            _ => {}
        }
        if let PlanNode::WithCte {
            input,
            ctes: defined,
        } = &plan.node
        {
            // A definition sees the ones before it, the main query sees them all.
            let mut scope = Arc::clone(&ctes);
            for cte in defined {
                plans.push((Arc::clone(&cte.plan), Arc::clone(&scope)));
                Arc::make_mut(&mut scope).insert(folded(&cte.name, case_sensitive));
            }
            plans.push((Arc::clone(input), scope));
        } else {
            plan.for_each_child(&mut |child| {
                plans.push((Arc::clone(child), Arc::clone(&ctes)));
            });
        }
        plan.for_each_expr(&mut |expr| exprs.push(Arc::clone(expr)));
        while let Some(expr) = exprs.pop() {
            match &expr.node {
                ExprNode::Subquery { plan, .. } => {
                    plans.push((Arc::clone(plan), Arc::clone(&ctes)));
                }
                ExprNode::Function(call) if is_client_code(&call.name) => {
                    out.code.insert(call.name.clone());
                }
                _ => {}
            }
            expr.for_each_child(&mut |child| exprs.push(Arc::clone(child)));
        }
        // Pointers in `seen` must stay unique, so no visited plan may be freed before the walk ends.
        visited.push(plan);
    }
    Ok(out)
}

fn push_table(out: &mut Names, name: &[String], ctes: &BTreeSet<String>, case_sensitive: bool) {
    if let [single] = name
        && ctes.contains(&folded(single, case_sensitive))
    {
        return;
    }
    out.tables.push(name.to_vec());
}

/// Whether `name` is one a client's unregistered Python function or table function is called
/// under. Both hold a NUL, which SQL text can write only in a backquoted identifier; such a name
/// is client code too.
fn is_client_code(name: &str) -> bool {
    name.contains('\0')
}

/// The members in an order in which each comes after those it reads, by index into `reads`.
/// Among members that are ready the first of the graph goes first. `Err` lists the members on a
/// cycle or behind one.
///
/// `reads[i]` holds the datasets member `i` reads, itself not among them unless it does.
pub(crate) fn order(
    members: &[DatasetName],
    reads: &[BTreeSet<DatasetName>],
) -> Result<Vec<usize>, Vec<DatasetName>> {
    let index: BTreeMap<&DatasetName, usize> =
        members.iter().enumerate().map(|(i, m)| (m, i)).collect();
    let mut waits: Vec<BTreeSet<usize>> = reads
        .iter()
        .map(|r| r.iter().filter_map(|n| index.get(n).copied()).collect())
        .collect();
    let mut left: BTreeSet<usize> = (0..members.len()).collect();
    let mut out = Vec::with_capacity(members.len());
    while let Some(next) = left
        .iter()
        .copied()
        .find(|i| waits.get(*i).is_none_or(BTreeSet::is_empty))
    {
        left.remove(&next);
        for w in &mut waits {
            w.remove(&next);
        }
        out.push(next);
    }
    if left.is_empty() {
        Ok(out)
    } else {
        Err(left
            .iter()
            .filter_map(|i| members.get(*i).cloned())
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(text: &str) -> DatasetName {
        vec![text.to_owned()]
    }

    fn reads(of: &[&[&str]]) -> Vec<BTreeSet<DatasetName>> {
        of.iter()
            .map(|r| r.iter().map(|n| name(n)).collect())
            .collect()
    }

    #[test]
    fn a_member_comes_after_what_it_reads() {
        let members = [name("c"), name("a"), name("b"), name("d")];
        let r = reads(&[&["b"], &["elsewhere"], &["a"], &[]]);
        assert_eq!(order(&members, &r), Ok(vec![1, 2, 0, 3]));
    }

    #[test]
    fn a_cycle_names_its_members() {
        let members = [name("a"), name("b"), name("c")];
        let r = reads(&[&["b"], &["a"], &[]]);
        assert_eq!(order(&members, &r), Err(vec![name("a"), name("b")]));
        assert_eq!(
            order(&members[..1], &reads(&[&["a"]])),
            Err(vec![name("a")])
        );
    }
}
