// SPDX-License-Identifier: Apache-2.0
//! What a loader query reads, as a hash that is compared when a plan is
//! loaded.
//!
//! The hash covers a **list of facts**, not the analyzed plan: the encoding
//! of a plan may change with a release, and a plan file must outlive that.
//! The facts are the table, the columns read with their types, the functions
//! called and the output schema. The list has a version of its own; a release
//! that adds a fact computes the version before it as well.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_plan::analyzer::AnalyzedPlan;
use krishiv_plan::{Expr, ExprNode, FunctionId, LogicalPlan, PlanNode, ResolvedExpr};
use sha2::{Digest as _, Sha256};

use super::plan::{Fields, ReadHash, hex};
use crate::physical::PhysicalPlan;
use crate::planner::eval::EvalEnv;

/// The version of the list of facts.
pub const READ_HASH_VERSION: u32 = 1;

/// The hashes of what `analyzed` reads of `table`, one for each version of
/// the list of facts this release knows, the newest first. `schema` is the
/// output schema as Spark's schema JSON.
///
/// A query that [`super::check_query`] refuses has facts that are not listed.
#[must_use]
pub fn read_hashes(analyzed: &AnalyzedPlan, table: &str, schema: &str) -> Vec<ReadHash> {
    let mut facts = Facts::default();
    let mut node: &LogicalPlan = analyzed.plan.root();
    let scan = loop {
        node.for_each_expr(&mut |e| facts.expr(e));
        match &node.node {
            PlanNode::Project { input, .. }
            | PlanNode::WithColumns { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::SubqueryAlias { input, .. } => node = input,
            PlanNode::Scan(scan) => break scan.output.as_slice(),
            _ => break &[],
        }
    };
    facts.columns.extend(analyzed.output.iter().map(|c| c.id.0));
    // By name, so that a reordered table schema is the same read.
    let columns: BTreeMap<&str, String> = scan
        .iter()
        .filter(|c| facts.columns.contains(&c.id.0))
        .map(|c| (c.name.as_str(), c.data_type.to_string()))
        .collect();

    let mut hash = Fields(Sha256::new());
    hash.text("krishiv loader read 1");
    hash.text(table);
    hash.number(columns.len() as u64);
    for (name, data_type) in &columns {
        hash.text(name);
        hash.text(data_type);
    }
    hash.number(facts.functions.len() as u64);
    for (kind, name, data_type) in &facts.functions {
        hash.text(kind);
        hash.text(name);
        hash.text(data_type);
    }
    hash.text(schema);
    vec![ReadHash {
        version: READ_HASH_VERSION,
        hash: hex(&hash.0.finalize()),
    }]
}

/// The engine settings that `plan`'s expressions are evaluated with, as a
/// loader plan stores them.
#[must_use]
pub fn loader_settings(plan: &PhysicalPlan) -> BTreeMap<String, String> {
    EvalEnv::from_plan(plan.env())
        .plain_bind_options()
        .stored_settings()
}

#[derive(Default)]
struct Facts {
    /// The attributes the query names.
    columns: BTreeSet<u64>,
    /// Kind, name and result type of every function it calls. No version of
    /// a registered function: that number counts registrations in one
    /// process.
    functions: BTreeSet<(&'static str, String, String)>,
}

impl Facts {
    fn expr(&mut self, expr: &Expr) {
        match &expr.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                self.columns.insert(c.id.0);
            }
            ExprNode::Resolved(ResolvedExpr::Function(f)) => {
                let (kind, name) = match &f.id {
                    FunctionId::Builtin(b) => ("operator", format!("{b:?}")),
                    FunctionId::Registry { name, .. } => ("builtin", name.to_ascii_lowercase()),
                    FunctionId::Udf { name, .. } => ("registered", name.to_ascii_lowercase()),
                    FunctionId::PythonUdf { name, .. } => ("python", name.to_ascii_lowercase()),
                    _ => ("other", String::new()),
                };
                self.functions.insert((kind, name, f.data_type.to_string()));
            }
            _ => {}
        }
        expr.for_each_child(&mut |child| self.expr(child));
    }
}
