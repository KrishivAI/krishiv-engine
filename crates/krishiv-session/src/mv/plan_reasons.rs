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
    /// The delta plan of the query; `None` when there are reasons.
    #[cfg(feature = "streaming-state")]
    pub(super) delta: Option<krishiv_optimizer::ivm::IncrementalPlan>,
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
                Rewrite::Incremental(delta) if reasons.is_empty() => Some(delta),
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

/// The pass's options: with `key` only when it holds one the plan proves unique.
fn ivm_options(plan: &Plan, key: Option<Vec<usize>>) -> IvmOptions {
    let proven = |key: &Vec<usize>| {
        !key.is_empty()
            && unique_keys(plan.root())
                .iter()
                .any(|unique| unique.iter().all(|c| key.contains(c)))
    };
    let options = IvmOptions::default();
    match key.filter(proven) {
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
