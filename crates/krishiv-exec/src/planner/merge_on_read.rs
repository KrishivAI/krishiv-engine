// SPDX-License-Identifier: Apache-2.0
//! Scans of tables that keep several versions of a row in several files (merge on read, ADR 0079): the
//! provider names the reads ([`MergeOnRead`]) and the planner merges the versions with
//! [`KeyedMerge`](crate::KeyedMerge), over the exchange and the spilling sort every query uses.
//!
//! ```text
//! Filter                      the whole filter, on the rows that are left
//!   Union
//!     Scan settled            files with one version of each row: every pushdown
//!     Project                 the hidden columns dropped
//!       KeyedMerge
//!         Sort key, sequence
//!           Exchange key
//!             Scan versions   filtered only by columns every version of a row agrees on
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::Schema;
use krishiv_plan::{AttrId, BoundColumn, Expr, ReadSource, Scan};
use krishiv_types::StructField;

use super::build::{Planned, Planner, columns, columns_read, internal, narrow_scan};
use super::explain::ExplainNode;
use super::properties::Placement;
use super::python_udf::conjoined;
use crate::error::Result;
use crate::operator::Operator;
use crate::operators::{KeyedMerge, KeyedMergePlan, MergeRule};
use crate::physical::{PhysNode, ProjectItemPlan, project_op};

/// How a merge-on-read table is read ([`TableProvider::merge_on_read`](super::TableProvider::merge_on_read)).
///
/// The scans of both sources have the table's columns under its names; the versions' scan has every one of
/// them nullable (a delete has no values) and the [`hidden`](Self::hidden) columns as well.
#[derive(Clone, Debug)]
pub struct MergeOnRead {
    /// The files whose rows are rows of the table; `None` when every file has versions to merge.
    pub settled: Option<ReadSource>,
    /// The files whose rows are versions.
    pub versions: ReadSource,
    /// The columns the merge needs, which are not the table's.
    pub hidden: Vec<StructField>,
    /// The merge, as names of hidden columns.
    pub merge: NamedMerge,
    /// The table's columns that every version of a row agrees on, deletes too (partition columns): a
    /// filter on them alone may run before the merge.
    pub agreed: Vec<String>,
}

/// A [`KeyedMergePlan`] by column name.
#[derive(Clone, Debug)]
pub struct NamedMerge {
    /// The scope, then the key.
    pub key: Vec<String>,
    /// The order the versions apply in.
    pub sequence: String,
    /// The [`RowKind`](crate::RowKind) of each row.
    pub kind: String,
    /// The ordering value of Hudi's event-time merge.
    pub ordering: Option<String>,
}

impl Planner<'_> {
    /// A scan as the planner reads it: merged when its table keeps versions of its rows.
    pub(super) fn scan(
        &mut self,
        plan: &Arc<krishiv_plan::LogicalPlan>,
        scan: &Scan,
        filter: Option<&Arc<Expr>>,
        demand: Option<&HashSet<AttrId>>,
    ) -> Result<Planned> {
        let Some(read) = self.cx.tables.provider(scan)?.merge_on_read() else {
            return self.scan_reading(plan, scan, filter, false, demand);
        };
        let narrowed = demand
            .filter(|_| self.instance_projection)
            .and_then(|d| narrow_scan(scan, d));
        let scan = narrowed.as_ref().unwrap_or(scan);
        let merged = self.merged_versions(plan, scan, &read, filter)?;
        let merged = match filter {
            Some(predicate) => self.filter(merged, predicate)?,
            None => merged,
        };
        let Some(source) = read.settled else {
            return Ok(merged);
        };
        let settled = Scan {
            source,
            ..scan.clone()
        };
        let settled = self.scan_reading(plan, &settled, filter, false, None)?;
        let settled = self.widened(settled, &merged.schema, &scan.output)?;
        if settled.layout != merged.layout
            || !crate::physical::same_columns(&settled.schema, &merged.schema)
        {
            return Err(internal(&crate::physical::union_mismatch(
                &settled.schema,
                &merged.schema,
            )));
        }
        Ok(Planned {
            ordering: Vec::new(),
            node: PhysNode::Union {
                inputs: vec![settled.node, merged.node],
            },
            schema: settled.schema,
            layout: settled.layout,
            explain: ExplainNode::new(
                "Union",
                columns(&scan.output),
                vec![settled.explain, merged.explain],
            ),
            // A runtime filter reaches the settled files only: it would drop some versions of a row.
            sites: settled.sites,
            placement: Placement::Unknown,
        })
    }

    /// `settled` with a column nullable where the merged side's is: a union's inputs meet at the
    /// nullability of either (a row address column is one, not null in the settled files).
    fn widened(
        &mut self,
        settled: Planned,
        merged: &Schema,
        output: &[BoundColumn],
    ) -> Result<Planned> {
        let nullable: Vec<bool> = merged.fields().iter().map(|f| f.is_nullable()).collect();
        let widens = (settled.schema.fields().iter())
            .zip(&nullable)
            .any(|(f, n)| *n && !f.is_nullable());
        if !widens {
            return Ok(settled);
        }
        let items: Vec<ProjectItemPlan> = (0..nullable.len())
            .map(|index| ProjectItemPlan::Column { index, name: None })
            .collect();
        let layout = settled.layout.clone();
        let project = project_op(
            &settled.schema,
            &layout,
            &items,
            Some(&nullable),
            &self.no_values(),
        )?;
        Ok(settled.wrap(
            |input| PhysNode::Project {
                input,
                layout: layout.clone(),
                items,
                nullable: Some(nullable),
                subqueries: Vec::new(),
            },
            project.schema(),
            layout.clone(),
            ("Project", columns(output)),
        ))
    }

    /// The rows of `scan` that the versions of `read` leave.
    fn merged_versions(
        &mut self,
        plan: &Arc<krishiv_plan::LogicalPlan>,
        scan: &Scan,
        read: &MergeOnRead,
        filter: Option<&Arc<Expr>>,
    ) -> Result<Planned> {
        let width = scan.output.len();
        let nullable: Vec<bool> = scan.output.iter().map(|c| c.nullable).collect();
        let mut output: Vec<BoundColumn> = scan
            .output
            .iter()
            .map(|c| BoundColumn {
                nullable: true,
                ..c.clone()
            })
            .collect();
        for f in &read.hidden {
            output.push(BoundColumn {
                id: self.fresh_id(),
                name: f.name().to_owned(),
                data_type: f.data_type().clone(),
                nullable: f.nullable(),
            });
        }
        let at = |name: &String| {
            output
                .iter()
                .skip(width)
                .position(|c| c.name == *name)
                .map(|i| width + i)
                .ok_or_else(|| internal(&format!("no hidden merge column {name}")))
        };
        let names = &read.merge;
        let merge = KeyedMergePlan {
            key: names.key.iter().map(at).collect::<Result<_>>()?,
            sequence: at(&names.sequence)?,
            rule: MergeRule::Hudi {
                kind: at(&names.kind)?,
                ordering: names.ordering.as_ref().map(at).transpose()?,
            },
        };
        let agreed: HashSet<AttrId> = scan
            .output
            .iter()
            .filter(|c| read.agreed.contains(&c.name))
            .map(|c| c.id)
            .collect();
        let early = filter.and_then(|f| early_filter(f, &agreed, self.env.ansi));
        let versions = Scan {
            source: read.versions.clone(),
            output,
            ..scan.clone()
        };
        let mut input = self.scan_reading(plan, &versions, early.as_ref(), false, None)?;
        input.sites.clear();
        let input = self.clustered_and_sorted(input, &merge.key, &[merge.sequence])?;
        let op = KeyedMerge::new(Arc::clone(&input.schema), &merge)?;
        let detail = format!("[{}]", names.key.join(", "));
        let layout = input.layout.clone();
        let merged = input.wrap(
            |input| PhysNode::KeyedMerge { input, merge },
            op.schema(),
            layout.clone(),
            ("KeyedMerge", detail),
        );
        let items: Vec<ProjectItemPlan> = (0..width)
            .map(|index| ProjectItemPlan::Column { index, name: None })
            .collect();
        let project = project_op(
            &merged.schema,
            &layout,
            &items,
            Some(&nullable),
            &self.no_values(),
        )?;
        Ok(merged.wrap(
            |input| PhysNode::Project {
                input,
                layout,
                items,
                nullable: Some(nullable),
                subqueries: Vec::new(),
            },
            project.schema(),
            scan.output.iter().map(|c| c.id).collect(),
            ("Project", columns(&scan.output)),
        ))
    }
}

/// The conjuncts of `filter` that read only `agreed` columns and cannot raise: they drop every version of a
/// row or none. The whole filter runs again on the merged rows.
fn early_filter(filter: &Arc<Expr>, agreed: &HashSet<AttrId>, ansi: bool) -> Option<Arc<Expr>> {
    let mut conjuncts = Vec::new();
    super::join::conjuncts_of(filter, &mut conjuncts);
    conjuncts.retain(|c| {
        columns_read([&**c]).is_some_and(|read| !read.is_empty() && read.is_subset(agreed))
            && !krishiv_plan::may_raise(c, ansi)
            && krishiv_plan::is_deterministic(c)
    });
    conjoined(conjuncts)
}
