// SPDX-License-Identifier: Apache-2.0
//! The question a person answers before an expensive query runs (ADR 0041).

use std::fmt::Debug;

use futures::future::BoxFuture;

/// A query whose scan estimate reaches the gate, as it is shown to the person who decides.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CostQuestion {
    /// The query, exactly as it runs after a yes. The model wrote it: show it as plain text.
    pub sql: String,
    /// Bytes the query is estimated to scan.
    pub scan_bytes: u64,
    /// The gate it reached, `krishiv.agent.gateBytes`.
    pub gate_bytes: u64,
    /// Rows it is estimated to return, when known.
    pub rows: Option<u64>,
    /// The outline of its plan, one step per line.
    pub plan: Vec<String>,
}

/// Puts a [`CostQuestion`] to a person.
///
/// Without one the tools run no query at or above the gate. An answer covers the one call that
/// asked; the same query sent again asks again.
pub trait CostApproval: Debug + Send + Sync {
    /// Whether the query may run. The wait does not count against the call's time limit and has no
    /// limit of its own: answer `false` when nobody can be asked or nobody answers in time. A caller
    /// that drops the tool call drops this future too, and the query does not run.
    fn approve<'a>(&'a self, question: &'a CostQuestion) -> BoxFuture<'a, bool>;
}
