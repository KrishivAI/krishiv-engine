// SPDX-License-Identifier: Apache-2.0
//! Predicate transfer (F-39, experiment E28): extra reads of the join keys of the plan's scans, run
//! before the joins, whose runtime filters carry each scan's predicate to every scan it joins.
//!
//! Joins record an [`Edge`] per pair of scan columns an inner equi-join equates. The scans and edges
//! of a plan form a graph; each connected part gets a tree rooted at its largest scan. A forward pass
//! filters from the leaves to the root, a backward pass from the root to the leaves
//! (Robust Predicate Transfer, SIGMOD 2025).
//!
//! A filter holds a superset of the keys its relation can bring to the join, and it targets only
//! scans a join's own runtime filter could target ([`Site`]), so no result changes: a step may leave
//! out any predicate or filter, and a filter may be dropped when it grows past its limits.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::DataType;
use krishiv_io::{ColumnPath, FilterId};
use krishiv_plan::{AttrId, Expr, ExprNode, ReadSource, ResolvedExpr};

use super::ExplainNode;
use super::build::util::column_of;
use super::build::{Planned, Planner, variant};
use super::runtime_filter::{Site, column_type};
use crate::error::Result;
use crate::physical::{
    PhysNode, ScanId, ScanNode, ScanRuntimeFilter, TransferFilter, TransferStep,
};

/// One side of an [`Edge`]: a column of a scan.
#[derive(Debug, Clone)]
struct End {
    scan: ScanId,
    column: ColumnPath,
    /// Whether the scan's rows hold every key its relation brings to the join, in the key's type.
    source: bool,
    rows: f64,
    name: String,
}

/// Two scan columns an inner join equates.
#[derive(Debug, Clone)]
struct Edge {
    a: End,
    b: End,
    key_type: DataType,
}

/// The edges the joins planned so far recorded.
#[derive(Debug, Default)]
pub(super) struct Edges(Vec<Edge>);

impl Edges {
    /// Records the keys of an inner join; `null_safe[i]` marks `<=>`, which matches NULLs no filter
    /// holds.
    pub(super) fn record(
        &mut self,
        (probe, probe_exprs): (&Planned, &[Arc<Expr>]),
        (build, build_exprs): (&Planned, &[Arc<Expr>]),
        null_safe: impl Iterator<Item = bool>,
    ) {
        for ((p, b), null_safe) in probe_exprs.iter().zip(build_exprs).zip(null_safe) {
            let (Some(p), Some(b)) = (column_of(p), column_of(b)) else {
                continue;
            };
            let Some(key_type) = column_type(probe, p).filter(|t| {
                !null_safe
                    && krishiv_io::runtime_filter::supported_key_type(t)
                    && column_type(build, b).as_ref() == Some(t)
            }) else {
                continue;
            };
            for x in ends(probe, p, &key_type) {
                for y in ends(build, b, &key_type) {
                    self.add(&x, &y, &key_type);
                }
            }
        }
    }

    fn add(&mut self, x: &End, y: &End, key_type: &DataType) {
        if x.scan == y.scan || !(x.source || y.source) {
            return;
        }
        let (a, b) = if x.scan.0 < y.scan.0 { (x, y) } else { (y, x) };
        let known = self.0.iter().any(|e| {
            e.a.scan == a.scan
                && e.b.scan == b.scan
                && e.a.column == a.column
                && e.b.column == b.column
        });
        if !known {
            self.0.push(Edge {
                a: a.clone(),
                b: b.clone(),
                key_type: key_type.clone(),
            });
        }
    }
}

/// The scan columns behind attribute `id` of `p`.
fn ends(p: &Planned, id: AttrId, key_type: &DataType) -> Vec<End> {
    p.sites
        .iter()
        .filter(|s| s.attr == id && !s.dpp_only && s.column.0.len() == 1)
        .map(|s: &Site| End {
            scan: s.scan,
            column: s.column.clone(),
            source: s.keys.as_ref() == Some(key_type),
            rows: s.scan_rows,
            name: s.scan_name.clone(),
        })
        .collect()
}

/// A scan of the plan and the filter directly above it.
#[derive(Clone, Copy)]
struct Found<'a> {
    scan: &'a ScanNode,
    above: Option<&'a Arc<Expr>>,
}

fn find<'a>(n: &'a PhysNode, above: Option<&'a Arc<Expr>>, out: &mut HashMap<ScanId, Found<'a>>) {
    let predicate = match n {
        PhysNode::Scan(scan) => {
            out.insert(scan.id, Found { scan, above });
            return;
        }
        PhysNode::Filter {
            predicate,
            subqueries,
            ..
        } if subqueries.is_empty() => Some(predicate),
        _ => None,
    };
    for c in n.children() {
        find(c, predicate, out);
    }
}

/// The columns `e` reads; `None` when a step cannot evaluate it on its own (a subquery or a column
/// of an outer query), or must not (it may raise, or differs from one evaluation to the next).
fn step_columns(e: &Arc<Expr>, ansi: bool) -> Option<HashSet<AttrId>> {
    if krishiv_plan::may_raise(e, ansi)
        || !krishiv_plan::is_deterministic(e)
        || krishiv_plan::has_subquery(e)
    {
        return None;
    }
    let (mut out, mut todo) = (HashSet::new(), vec![e]);
    while let Some(e) = todo.pop() {
        match &e.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) => {
                out.insert(c.id);
            }
            ExprNode::Resolved(ResolvedExpr::OuterColumn(_)) => return None,
            _ => {}
        }
        e.for_each_child(&mut |c| todo.push(c));
    }
    Some(out)
}

/// Whether a second read of the scan gives the rows of the first, and a read of fewer columns no
/// fewer rows. A JSON/CSV corrupt-record column depends on which other columns are read, so a
/// scan of one is not read again.
fn repeatable(planner: &Planner<'_>, scan: &ScanNode) -> Result<bool> {
    let factory = planner.cx.tables.provider(&scan.scan)?.scan()?;
    let corrupt = scan
        .scan
        .output
        .iter()
        .any(|c| factory.only_reads_corrupt_record(&[c.name.as_str()]));
    Ok(!corrupt
        && scan.scan.variant_requests.is_empty()
        && scan.scan.output.len() == scan.projection.len()
        && matches!(
            scan.scan.source,
            ReadSource::Table { .. } | ReadSource::Files { .. } | ReadSource::Local(_)
        ))
}

/// A scan in the transfer graph.
struct Node<'a> {
    found: Found<'a>,
    rows: f64,
    name: String,
    /// Whether steps may read it.
    repeatable: bool,
    /// Whether a predicate of its own reduces a step's rows.
    filtered: bool,
    /// The filters given so far, each with the node it came from.
    incoming: Vec<(usize, ScanRuntimeFilter)>,
}

/// A key two nodes share, seen from the node that gives the filter.
struct Key<'a> {
    from: &'a End,
    to: &'a End,
    key_type: &'a DataType,
}

/// The transfer steps of the plan `root`; their filters are added to the planner's scan filters.
pub(super) fn plan_steps(planner: &mut Planner<'_>, root: &PhysNode) -> Result<Vec<TransferStep>> {
    let edges = std::mem::take(&mut planner.transfer).0;
    if edges.is_empty() {
        return Ok(Vec::new());
    }
    let mut scans = HashMap::new();
    find(root, None, &mut scans);
    scans.retain(|id, f| {
        !planner.guarded.contains(id)
            && f.scan.decided.is_none()
            && !f.scan.row_id
            && !variant::may_raise(&f.scan.scan)
    });
    let ansi = planner.env.ansi;
    let mut nodes: Vec<Node<'_>> = Vec::new();
    let mut index: HashMap<ScanId, usize> = HashMap::new();
    let mut links: Vec<(usize, usize, &Edge)> = Vec::new();
    for e in &edges {
        if !(scans.contains_key(&e.a.scan) && scans.contains_key(&e.b.scan)) {
            continue;
        }
        let mut ends = [0; 2];
        for (slot, end) in ends.iter_mut().zip([&e.a, &e.b]) {
            *slot = match index.get(&end.scan) {
                Some(&n) => n,
                None => {
                    let found = scans[&end.scan];
                    let usable =
                        |e: Option<&Arc<Expr>>| e.is_some_and(|e| step_columns(e, ansi).is_some());
                    nodes.push(Node {
                        found,
                        rows: end.rows,
                        name: end.name.clone(),
                        repeatable: repeatable(planner, found.scan)?,
                        filtered: usable(found.above)
                            || usable(found.scan.filter.as_ref().map(|f| &f.predicate)),
                        incoming: Vec::new(),
                    });
                    index.insert(end.scan, nodes.len() - 1);
                    nodes.len() - 1
                }
            };
        }
        let [a, b] = ends;
        links.push((a, b, e));
    }
    let mut steps = Vec::new();
    for tree in trees(&nodes, &links) {
        // Forward: every node after the nodes below it.
        for &(n, parent) in tree.iter().rev() {
            if let Some(parent) = parent {
                step(planner, &mut nodes, &links, n, &[parent], &mut steps)?;
            }
        }
        // Backward: every node before the nodes below it.
        for &(n, _) in &tree {
            let below: Vec<usize> = tree
                .iter()
                .filter(|(_, p)| *p == Some(n))
                .map(|(c, _)| *c)
                .collect();
            step(planner, &mut nodes, &links, n, &below, &mut steps)?;
        }
    }
    Ok(steps)
}

/// A tree per connected part, as its nodes in the order they joined it, each with its parent. The
/// root is the largest scan; the next node is the one linked by the most keys, then the largest.
fn trees(nodes: &[Node<'_>], links: &[(usize, usize, &Edge)]) -> Vec<Vec<(usize, Option<usize>)>> {
    let id = |n: usize| std::cmp::Reverse(nodes[n].found.scan.id.0);
    let larger = |a: usize, b: usize| {
        nodes[a]
            .rows
            .total_cmp(&nodes[b].rows)
            .then(id(a).cmp(&id(b)))
    };
    let mut free: HashSet<usize> = (0..nodes.len()).collect();
    let mut out = Vec::new();
    while let Some(root) = free.iter().copied().max_by(|a, b| larger(*a, *b)) {
        free.remove(&root);
        let mut tree = vec![(root, None)];
        loop {
            let mut keys: HashMap<(usize, usize), usize> = HashMap::new();
            for &(a, b, _) in links {
                for (inside, new) in [(a, b), (b, a)] {
                    if free.contains(&new) && tree.iter().any(|(n, _)| *n == inside) {
                        *keys.entry((inside, new)).or_default() += 1;
                    }
                }
            }
            let next = keys.into_iter().max_by(|((p, a), x), ((q, b), y)| {
                x.cmp(y)
                    .then_with(|| larger(*a, *b))
                    .then_with(|| larger(*p, *q))
            });
            let Some(((parent, new), _)) = next else {
                break;
            };
            free.remove(&new);
            tree.push((new, Some(parent)));
        }
        out.push(tree);
    }
    out
}

/// Adds the step that reads node `n` and filters `targets`, unless nothing reduces its rows.
fn step(
    planner: &mut Planner<'_>,
    nodes: &mut [Node<'_>],
    links: &[(usize, usize, &Edge)],
    n: usize,
    targets: &[usize],
    steps: &mut Vec<TransferStep>,
) -> Result<()> {
    if !nodes[n].repeatable {
        return Ok(());
    }
    let mut gives = Vec::new();
    for &t in targets {
        // A target's own filter coming back drops none of its rows.
        if !nodes[n].filtered && nodes[n].incoming.iter().all(|(from, _)| *from == t) {
            continue;
        }
        let Some(options) = planner.rf.transfer_options(nodes[t].rows, nodes[n].rows) else {
            continue;
        };
        for &(a, b, e) in links {
            let key = if (a, b) == (n, t) {
                Key {
                    from: &e.a,
                    to: &e.b,
                    key_type: &e.key_type,
                }
            } else if (b, a) == (n, t) {
                Key {
                    from: &e.b,
                    to: &e.a,
                    key_type: &e.key_type,
                }
            } else {
                continue;
            };
            if key.from.source {
                gives.push((t, key, options));
            }
        }
    }
    if gives.is_empty() {
        return Ok(());
    }
    let node = &nodes[n];
    let wanted: HashSet<&ColumnPath> = gives.iter().map(|(_, k, _)| &k.from.column).collect();
    let applied = node.incoming.iter().map(|(_, f)| f.clone()).collect();
    let (plan, columns) = read(planner, node.found, &wanted, applied)?;
    let mut filters = Vec::new();
    let mut lines = Vec::new();
    let mut given = Vec::new();
    for (t, key, options) in gives {
        let Some(column) = columns.iter().position(|c| *c == key.from.column) else {
            continue;
        };
        let id = FilterId(planner.next_filter);
        planner.next_filter += 1;
        lines.push(format!(
            "RuntimeFilter {id}: {} -> {}.{}{}",
            key.from.column,
            nodes[t].name,
            key.to.column,
            if options.bloom { " (bloom)" } else { "" }
        ));
        filters.push(TransferFilter {
            id,
            column,
            options,
        });
        given.push((
            t,
            ScanRuntimeFilter {
                id,
                column: key.to.column.clone(),
                key_type: key.key_type.clone(),
                spark_dpp: false,
            },
        ));
    }
    let applied: Vec<String> = nodes[n]
        .incoming
        .iter()
        .map(|(_, f)| f.id.to_string())
        .collect();
    let mut detail = format!("{}, {}", nodes[n].name, lines.join(", "));
    if !applied.is_empty() {
        detail.push_str(", applies ");
        detail.push_str(&applied.join(", "));
    }
    steps.push(TransferStep {
        plan,
        filters,
        explain: ExplainNode::leaf("Scan", detail),
    });
    for (t, filter) in given {
        let scan = nodes[t].found.scan.id;
        planner
            .scan_filters
            .entry(scan)
            .or_default()
            .push(filter.clone());
        nodes[t].incoming.push((n, filter));
    }
    Ok(())
}

/// A read of the columns `wanted` of a scan, under the predicates a step may evaluate, and the
/// table columns it returns.
fn read(
    planner: &mut Planner<'_>,
    found: Found<'_>,
    wanted: &HashSet<&ColumnPath>,
    runtime_filters: Vec<ScanRuntimeFilter>,
) -> Result<(PhysNode, Vec<ColumnPath>)> {
    let ansi = planner.env.ansi;
    let above = found.above.and_then(|e| Some((e, step_columns(e, ansi)?)));
    let mut scan = found.scan.clone();
    scan.id = planner.next_scan_id()?;
    scan.runtime_filters = runtime_filters;
    scan.filter = scan
        .filter
        .filter(|f| step_columns(&f.predicate, ansi).is_some());
    let (output, projection) = std::mem::take(&mut scan.scan.output)
        .into_iter()
        .zip(std::mem::take(&mut scan.projection))
        .filter(|(c, column)| {
            wanted.contains(column) || above.as_ref().is_some_and(|(_, used)| used.contains(&c.id))
        })
        .unzip();
    scan.scan.output = output;
    scan.projection = projection;
    let layout: Vec<AttrId> = scan.scan.output.iter().map(|c| c.id).collect();
    let columns = scan.projection.clone();
    let node = PhysNode::Scan(scan);
    let node = match above {
        Some((predicate, _)) => PhysNode::Filter {
            input: Box::new(node),
            layout,
            predicate: Arc::clone(predicate),
            subqueries: Vec::new(),
        },
        None => node,
    };
    Ok((node, columns))
}
