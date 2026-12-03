// SPDX-License-Identifier: Apache-2.0
//! The analysis an access check is asked for: the session runs each analysis of a plan inside an
//! [`AnalysisStage`] of its own, so a policy provider that keeps state between a stage's
//! `prefetch`, its checks and the `version()` the analysis is fingerprinted with (`krishiv-server`'s
//! `external`) keeps that state per analysis. Two analyses running at once in one session (two
//! Spark Connect requests) then never reset each other's state. A task-local: a check made outside
//! any analysis (a statement's write checks, a listing) sees none.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};

tokio::task_local! {
    static STAGE: AnalysisStage;
}

/// The next stage number; never reused within the process.
static NEXT: AtomicU64 = AtomicU64::new(1);

/// One analysis of a plan (see the module docs). Equal stages are the same analysis.
#[derive(Debug, Clone)]
pub struct AnalysisStage {
    id: u64,
    alive: Arc<()>,
}

impl AnalysisStage {
    fn new() -> Self {
        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
            alive: Arc::new(()),
        }
    }

    /// The analysis the current task runs, if it runs one.
    #[must_use]
    pub fn current() -> Option<Self> {
        STAGE.try_with(Clone::clone).ok()
    }

    /// The stage's number, unique within the process.
    #[must_use]
    pub fn id(&self) -> u64 {
        self.id
    }

    /// A handle that tells whether the analysis still runs: [`StageWatch::ended`] is true once
    /// its scope ended and every [`AnalysisStage`] clone is dropped, so a provider can forget
    /// the state it kept for it.
    #[must_use]
    pub fn watch(&self) -> StageWatch {
        StageWatch(Arc::downgrade(&self.alive))
    }

    /// Runs `work` as a new analysis; one inside it (a definer view's query) is its own. The
    /// session runs each of its analyses this way; a caller that analyses a plan itself with a
    /// session's policy does the same.
    pub async fn scope<F: Future>(work: F) -> F::Output {
        STAGE.scope(Self::new(), work).await
    }
}

impl PartialEq for AnalysisStage {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for AnalysisStage {}

/// Whether an [`AnalysisStage`] has ended (see [`AnalysisStage::watch`]).
#[derive(Debug, Clone)]
pub struct StageWatch(Weak<()>);

impl StageWatch {
    /// Whether the analysis ended.
    #[must_use]
    pub fn ended(&self) -> bool {
        self.0.strong_count() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::AnalysisStage;

    #[tokio::test]
    async fn each_scope_is_its_own_stage_and_ends_with_it() {
        assert!(AnalysisStage::current().is_none());
        let (outer, inner, watch) = AnalysisStage::scope(async {
            let outer = AnalysisStage::current();
            let inner = AnalysisStage::scope(async { AnalysisStage::current() }).await;
            let watch = outer.as_ref().map(AnalysisStage::watch);
            (outer.map(|s| s.id()), inner.map(|s| s.id()), watch)
        })
        .await;
        assert!(outer.is_some() && inner.is_some());
        assert_ne!(outer, inner, "a nested analysis is its own stage");
        assert!(
            watch.is_some_and(|w| w.ended()),
            "the stage ended with its scope"
        );
        let a = AnalysisStage::scope(async { AnalysisStage::current() }).await;
        let b = a.clone();
        assert_eq!(a, b);
        assert!(
            a.as_ref().is_some_and(|s| !s.watch().ended()),
            "a held clone keeps it"
        );
    }
}
