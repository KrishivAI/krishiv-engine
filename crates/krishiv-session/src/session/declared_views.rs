// SPDX-License-Identifier: Apache-2.0
//! The analysis of a query that may read metric views of declared catalogs. Such a catalog is asked
//! about a name only when the analysis looks it up; a round that found metric views it did not know
//! is analyzed again with them inlined. One more round per nesting level, none for a query that
//! reads tables only.

use super::*;

/// Spark's default `spark.sql.view.maxNestedViewDepth`.
const MAX_ROUNDS: usize = 100;

impl Session {
    /// The body of [`Self::analyze_in_keyed`], inside its stage.
    pub(super) async fn analyze_in_stage(
        &self,
        plan: &Arc<LogicalPlan>,
        env: &QueryEnv,
        text: Option<&RedactedSql>,
    ) -> Result<(AnalyzedPlan, Vec<crate::catalog::Keep>), KrishivError> {
        // One round more than the levels: the last analyzes with the deepest view already loaded.
        for _ in 0..=MAX_ROUNDS {
            if let Some(done) = Box::pin(self.analyze_in_round(plan, env, text)).await? {
                return Ok(done);
            }
        }
        Err(krishiv_common::error::InternalError {
            message: format!("metric views nest deeper than {MAX_ROUNDS} levels"),
        }
        .into())
    }
}
