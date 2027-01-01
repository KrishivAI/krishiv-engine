// SPDX-License-Identifier: Apache-2.0
//! Why the query of a view cannot be refreshed incrementally: what `EXPLAIN INCREMENTAL` answers for the same
//! query (`explain/incremental.rs`), here from the analysis a refresh already made.

use krishiv_common::error::KrishivError;
use krishiv_optimizer::ivm::{
    IvmOptions, Rewrite, incrementalize, refresh_reasons_with, unique_keys,
};
use krishiv_optimizer::{NoStatistics, Options, optimize_with_udfs_options};
use krishiv_plan::Plan;
use krishiv_plan::ivm::reason::RefreshReason;

use crate::dataframe::Analysis;
use crate::session::Session;

/// What the view's query itself says about its refreshes.
pub(super) struct PlanReasons {
    /// Empty when a refresh can run the query incrementally.
    pub(super) reasons: Vec<RefreshReason>,
    /// How the query is refreshed from the changes; `None` when there are reasons.
    #[cfg(feature = "streaming-state")]
    pub(super) delta: Option<DeltaPlan>,
}

/// A query that can be refreshed from its sources' changes.
#[cfg(feature = "streaming-state")]
pub(super) struct DeltaPlan {
    /// The optimized query, with its joins as written.
    pub(super) plan: Plan,
    options: IvmOptions,
    delta: krishiv_optimizer::ivm::IncrementalPlan,
}

#[cfg(feature = "streaming-state")]
impl DeltaPlan {
    /// The delta plan with the joins as written.
    pub(super) fn written(&self) -> &krishiv_optimizer::ivm::IncrementalPlan {
        &self.delta
    }

    /// The delta plan with the joins in the order that keeps the least state, for the row counts of `stats`;
    /// `None` when that is the order as written, cannot be refreshed from the changes or loses the proof that the
    /// view's `PRIMARY KEY` is unique. Equal counts give an equal plan.
    ///
    /// # Errors
    /// An optimizer rule's error.
    pub(super) fn ordered(
        &self,
        stats: &dyn krishiv_optimizer::Statistics,
    ) -> Result<Option<krishiv_optimizer::ivm::IncrementalPlan>, KrishivError> {
        let plan = krishiv_optimizer::ivm::order_joins(&self.plan, stats)?;
        if std::sync::Arc::ptr_eq(plan.root(), self.plan.root()) {
            return Ok(None);
        }
        // The rewrite takes the key as proven, and what a plan proves depends on the order of its joins.
        if let Some(key) = &self.options.primary_key
            && !proves_unique(&plan, key)
        {
            return Ok(None);
        }
        Ok(match incrementalize(&plan, &self.options)? {
            Rewrite::Incremental(delta) => Some(delta),
            Rewrite::Full(_) => None,
        })
    }
}

impl Session {
    /// The reasons in the view query `analysis` itself, for a view with `primary_key`, and its delta
    /// plan when there are none.
    pub(super) fn plan_reasons(
        &self,
        analysis: &Analysis,
        primary_key: &[String],
    ) -> Result<PlanReasons, KrishivError> {
        // No statistics: the answer must not change with the data.
        let plan = optimize_with_udfs_options(
            &analysis.analyzed.plan,
            &NoStatistics,
            &self.state.udfs,
            &analysis.env.config,
            &Options::for_incremental(),
        )?;
        let output = &analysis.analyzed.output;
        let columns: Vec<&str> = output.iter().map(|c| c.name.as_str()).collect();
        let key = key_positions(&columns, primary_key, analysis.env.parser.case_sensitive);
        let options = ivm_options(&plan, key);
        let mut reasons = refresh_reasons_with(&plan, &options).as_slice().to_vec();
        // The rewrite can refuse a plan the classification accepts.
        let rewrite = incrementalize(&plan, &options)?;
        if let Rewrite::Full(reason) = &rewrite
            && !reasons.contains(reason)
        {
            reasons.push(reason.clone());
        }
        Ok(PlanReasons {
            #[cfg(feature = "streaming-state")]
            delta: match rewrite {
                Rewrite::Incremental(delta) if reasons.is_empty() => Some(DeltaPlan {
                    plan,
                    options,
                    delta,
                }),
                _ => None,
            },
            reasons,
        })
    }
}

/// The columns named by `key`; `None` when a name is not exactly one of them.
fn key_positions(columns: &[&str], key: &[String], case_sensitive: bool) -> Option<Vec<usize>> {
    let same = |a: &str, b: &str| {
        if case_sensitive {
            a == b
        } else {
            a.to_lowercase() == b.to_lowercase()
        }
    };
    key.iter()
        .map(|name| {
            let mut at = (0..columns.len()).filter(|i| same(columns[*i], name));
            at.next().filter(|_| at.next().is_none())
        })
        .collect()
}

/// Whether the plan proves that no two rows agree on the output columns `key`.
fn proves_unique(plan: &Plan, key: &[usize]) -> bool {
    !key.is_empty()
        && unique_keys(plan.root())
            .iter()
            .any(|unique| unique.iter().all(|c| key.contains(c)))
}

/// The pass's options: with `key` only when it holds one the plan proves unique.
fn ivm_options(plan: &Plan, key: Option<Vec<usize>>) -> IvmOptions {
    let options = IvmOptions::default();
    match key.filter(|key| proves_unique(plan, key)) {
        Some(key) => options.with_primary_key(key),
        None => options,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_name_must_be_exactly_one_column() {
        let key = |names: &[&str], case_sensitive| {
            let names: Vec<String> = names.iter().map(ToString::to_string).collect();
            key_positions(&["a", "b", "B"], &names, case_sensitive)
        };
        assert_eq!(key(&["B", "a"], true), Some(vec![2, 0]));
        assert_eq!(key(&["A"], false), Some(vec![0]));
        assert_eq!(key(&["A"], true), None);
        assert_eq!(key(&["b"], false), None);
        assert_eq!(key(&["c"], false), None);
    }
}
