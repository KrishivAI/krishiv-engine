// SPDX-License-Identifier: Apache-2.0
//! The analysis a frame keeps for its later actions, and when a later action may use it again.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use krishiv_plan::analyzer::AnalyzedPlan;

use crate::session::QueryEnv;

/// An analysis and the query inputs it was made with.
pub(crate) struct Analysis {
    pub(crate) env: Arc<QueryEnv>,
    pub(crate) analyzed: Arc<AnalyzedPlan>,
    /// The policy version read in the analysis' own stage after its last check
    /// ([`Session::analyze_in_keyed`]); a later action reuses the analysis only when the version
    /// it reads equals this one too.
    pub(crate) policy_version: u64,
    /// When the analysis began: a catalog's answers may hold for a time only
    /// (`Catalog::answers_hold_for`).
    pub(crate) began: Instant,
    /// No run has used this analysis yet. The first run of a frame may use an analysis that
    /// listed files (made moments before by `sql` or the frame's last change), so a statement
    /// lists each path once; every later run analyzes again, listing them again.
    pub(crate) unrun: AtomicBool,
    /// The warnings of the physical plan a run of this analysis was planned into, for
    /// [`DataFrame::warnings`]: unset until a run was planned.
    pub(super) ran: Arc<OnceLock<Vec<String>>>,
}

impl Analysis {
    /// This analysis with the query inputs `env`.
    pub(super) fn with_env(&self, env: QueryEnv) -> Self {
        Self {
            env: Arc::new(env),
            analyzed: Arc::clone(&self.analyzed),
            policy_version: self.policy_version,
            began: self.began,
            unrun: AtomicBool::new(self.unrun.load(Ordering::Acquire)),
            ran: Arc::clone(&self.ran),
        }
    }

    /// Whether `env`, a new one, has the versions this analysis was made with. Says nothing about
    /// the files it read: those are listed again by every run.
    pub(super) fn is_current(&self, env: &QueryEnv) -> bool {
        self.env.conf_version == env.conf_version
            && self.env.catalog_epoch == env.catalog_epoch
            && self.env.variables_version == env.variables_version
            && self.env.cache_generation == env.cache_generation
            && self.env.functions_version == env.functions_version
            // Both policy comparisons are needed: the first is the version before the analysis,
            // the second the one its own stage gave after the last check. A stale answer that was
            // the analysis' last call leaves them unequal, so no single later version matches both.
            && self.env.policy_version == env.policy_version
            && self.policy_version == env.policy_version
            && env.catalogs_at(
                &self.analyzed.context.catalog_epochs,
                self.began.elapsed(),
                self.env.credential,
            )
    }
}
