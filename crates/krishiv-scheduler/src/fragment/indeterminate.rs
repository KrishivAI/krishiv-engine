// SPDX-License-Identifier: Apache-2.0
//! Which stages may give other rows when one of their tasks runs again (design
//! `P5-T021-fault-tolerance.md` §5). A stage is marked unless everything in it is known to be safe:
//! a missing entry then costs a larger rerun, never wrong rows.

use std::fmt;

use arrow_schema::Schema;
use krishiv_exec::physical::{HashScheme, Partitioning, PhysNode, PhysicalPlan, ScanNode};
use krishiv_plan::{ReadSource, Repeatability};

/// Why a second run of a stage's task may give other rows than the first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// It reads through a connector. Whether that repeats is the connector's promise, known when
    /// the query runs.
    ConnectorScan,
    /// It reads a Python data source.
    PythonDataSource,
    /// It reads a table or files whose version the plan does not pin.
    UnpinnedScan,
    /// This operator's rows depend on the order of its input or on a value of one run.
    Operator(&'static str),
    /// It deals rows by their place in a batch: a round-robin exchange of rows without a column
    /// the routing hash covers.
    RowPlaces,
    /// It places rows by bounds sampled in the run.
    SampledBounds,
    /// A stage that reads its output numbers the rows: the build of a split nested-loop join.
    NumberedRows,
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConnectorScan => f.write_str("connector scan, decided when the query runs"),
            Self::PythonDataSource => f.write_str("python data source"),
            Self::UnpinnedScan => f.write_str("scan without a pinned version"),
            Self::Operator(name) => write!(f, "{name} may give other rows in a second run"),
            Self::RowPlaces => f.write_str("round-robin by the place of a row"),
            Self::SampledBounds => f.write_str("range bounds sampled from the rows"),
            Self::NumberedRows => f.write_str("a consumer numbers its rows"),
        }
    }
}

/// Why the stage that runs `fragment` is indeterminate, by the fragment alone. `output` holds the
/// columns of the exchange at its root. A stage that reads this one may add a reason
/// ([`Reason::NumberedRows`]).
pub(super) fn reason(fragment: &PhysicalPlan, output: &Schema) -> Option<Reason> {
    let ansi = fragment.env().ansi;
    let mut stack: Vec<&PhysNode> = fragment.roots().collect();
    while let Some(n) = stack.pop() {
        let found = match n {
            // A fragment writes one exchange, at its root.
            PhysNode::Exchange(e) => exchange_reason(&e.partitioning, output),
            PhysNode::Scan(s) | PhysNode::LateFetch { scan: s, .. } => scan_reason(s),
            _ => None,
        };
        // An exchange is judged above by its columns, which the operator's own rule cannot see.
        let judged = matches!(n, PhysNode::Exchange(_));
        if let Some(r) = found {
            return Some(r);
        }
        if !judged && !n.order_insensitive(ansi, None) {
            return Some(Reason::Operator(name(n)));
        }
        stack.extend(n.children());
    }
    None
}

fn exchange_reason(p: &Partitioning, columns: &Schema) -> Option<Reason> {
    match p {
        Partitioning::RoundRobin => {
            let mut fields = columns.fields().iter();
            // The rule `route` places a row by.
            let hashed = fields.any(|f| HashScheme::KeyGroupV1.routes(f.data_type()));
            (!hashed).then_some(Reason::RowPlaces)
        }
        Partitioning::Range { .. } => Some(Reason::SampledBounds),
        other => (!other.order_insensitive()).then_some(Reason::Operator("Exchange")),
    }
}

fn scan_reason(s: &ScanNode) -> Option<Reason> {
    if s.decided.is_some() {
        return Some(Reason::PythonDataSource);
    }
    let connector = match &s.scan.source {
        ReadSource::Connector { .. } => true,
        // A JDBC read is planned as a read of files.
        ReadSource::Files { format, .. } => format.eq_ignore_ascii_case("jdbc"),
        // `repeatability` judges the others, also one added later.
        _ => false,
    };
    if connector {
        return Some(Reason::ConnectorScan);
    }
    match s.scan.repeatability() {
        // A file is compared with the first read's when it is read again.
        Repeatability::Pinned | Repeatability::IfUnchanged => None,
        _ => Some(Reason::UnpinnedScan),
    }
}

/// The operator's name in a [`Reason`].
fn name(n: &PhysNode) -> &'static str {
    match n {
        PhysNode::Scan(_) => "Scan",
        PhysNode::Filter { .. } => "Filter",
        PhysNode::Project { .. } => "Project",
        PhysNode::Expand { .. } => "Expand",
        PhysNode::ReplicateRows { .. } => "ReplicateRows",
        PhysNode::Generate { .. } => "Generate",
        PhysNode::Limit { .. } => "Limit",
        PhysNode::Tail { .. } => "Tail",
        PhysNode::TopN { .. } => "TopN",
        PhysNode::Sample { .. } => "Sample",
        PhysNode::Aggregate { .. } => "Aggregate",
        PhysNode::Window { .. } => "Window",
        PhysNode::WindowGroupLimit { .. } => "WindowGroupLimit",
        PhysNode::HashJoin(_) => "HashJoin",
        PhysNode::SortMergeJoin(_) => "SortMergeJoin",
        PhysNode::NestedLoopJoin(_) => "NestedLoopJoin",
        PhysNode::UnmatchedBuild(_) => "UnmatchedBuild",
        PhysNode::UnionLoop { .. } | PhysNode::LoopRef { .. } => "UnionLoop",
        PhysNode::CollectMetrics { .. } => "CollectMetrics",
        PhysNode::WriteFiles { .. } | PhysNode::TableWrite { .. } => "Write",
        PhysNode::PythonEval { .. }
        | PhysNode::PythonMap { .. }
        | PhysNode::PythonGroupMap { .. }
        | PhysNode::PythonCoGroupMap { .. }
        | PhysNode::PythonUdtf { .. }
        | PhysNode::PythonAggregate { .. } => "Python",
        _ => "an operator",
    }
}

#[cfg(test)]
#[path = "indeterminate_tests.rs"]
mod tests;
