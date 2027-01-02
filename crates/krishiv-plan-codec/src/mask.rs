// SPDX-License-Identifier: Apache-2.0
//! Masking [`Optimization`](crate::FeatureKind::Optimization) features while
//! some live worker lacks them (ADR 0040, rolling upgrades).
//!
//! The scheduler publishes the features every live worker reads (their
//! intersection); a planner given [`masked_config`] of its configuration
//! avoids each optimization feature missing from it, so the plan it makes
//! runs on every worker instead of being refused by the older ones. A
//! masked plan computes the same rows: each switch only turns off a rewrite
//! the planner has an equivalent plan for.
//!
//! A configuration cannot avoid two optimization features. The fragmenter
//! writes [`Feature::ExchangeFilters`] when it cuts a plan into stages, so the
//! scheduler drops them itself (`krishiv_scheduler::FragmentOptions`). The
//! session leaves [`Feature::TableWriteConflict`] out of a row-level write's
//! request, and the commit's check then takes every row as read.

use krishiv_common::config::{
    Config, EAGER_AGGREGATION, EXEC_JOIN_BUILD_SIDE, EXEC_JOIN_FUSE_PROBE_SELECT,
    LATE_FETCH_MAX_ROWS, ROLLUP_FINALIZE_PER_SET, RUNTIME_FILTER_RESIDUAL_BOUNDS,
    WINDOW_GROUP_LIMIT_THRESHOLD,
};
use krishiv_common::error::KrishivError;

use crate::features::{Feature, FeatureKind, ReaderFeatures};

/// The planner setting (key, value) under which a plan never uses
/// `feature`: `None` for a semantic feature, [`Feature::ExchangeFilters`] and
/// [`Feature::TableWriteConflict`] (see the module docs).
#[must_use]
pub fn mask_of(feature: Feature) -> Option<(&'static str, &'static str)> {
    if feature.kind() != FeatureKind::Optimization {
        return None;
    }
    let setting = match feature {
        // Partial aggregates below a join come from eager aggregation only.
        Feature::PartialAggregate => (EAGER_AGGREGATION.key, "false"),
        // Merged partials finalised per row come from the rollup chain's
        // per-set finalisation only (F-C2b); without it the chain merges the
        // sets above the union.
        Feature::FinalizeState => (ROLLUP_FINALIZE_PER_SET.key, "false"),
        Feature::FusedProbe => (EXEC_JOIN_FUSE_PROBE_SELECT.key, "false"),
        // The right joins come from choosing the build side by statistics
        // only (Spark's own right joins are planned as left joins).
        Feature::JoinBuildPreserved => (EXEC_JOIN_BUILD_SIDE.key, "false"),
        Feature::JoinFilterBound => (RUNTIME_FILTER_RESIDUAL_BOUNDS.key, "false"),
        Feature::LateFetch => (LATE_FETCH_MAX_ROWS.key, "0"),
        // Spark's off value of `spark.sql.optimizer.windowGroupLimitThreshold`.
        Feature::WindowGroupLimit => (WINDOW_GROUP_LIMIT_THRESHOLD.key, "-1"),
        _ => return None,
    };
    Some(setting)
}

/// The optimization features `reader` lacks, in registry order.
#[must_use]
pub fn masked_features(reader: &ReaderFeatures) -> Vec<Feature> {
    Feature::ALL
        .iter()
        .copied()
        .filter(|f| f.kind() == FeatureKind::Optimization && !reader.contains(*f))
        .collect()
}

/// `config` with every optimization feature `reader` lacks switched off
/// ([`mask_of`]); `config` itself when it lacks none. The copy is for
/// planning only: what a session shows (`SET`, `spark.conf.get`) stays the
/// user's.
///
/// # Errors
/// A setting the configuration refuses (none of the fixed ones does).
pub fn masked_config(config: &Config, reader: &ReaderFeatures) -> Result<Config, KrishivError> {
    let mut out = config.clone();
    for feature in masked_features(reader) {
        if let Some((key, value)) = mask_of(feature) {
            out.set(key, value)?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {

    use krishiv_common::config::ConfigValue;

    use super::*;

    #[test]
    fn every_optimization_feature_a_configuration_can_avoid_has_a_mask() {
        for f in Feature::ALL {
            let mask = mask_of(*f);
            match f.kind() {
                FeatureKind::Semantic => assert!(mask.is_none(), "{f:?}"),
                FeatureKind::Optimization
                    if matches!(f, Feature::ExchangeFilters | Feature::TableWriteConflict) =>
                {
                    assert!(mask.is_none());
                }
                FeatureKind::Optimization => assert!(mask.is_some(), "{f:?} has no mask"),
            }
        }
    }

    #[test]
    fn a_full_reader_leaves_the_config_alone() {
        let config = Config::from_pairs([(LATE_FETCH_MAX_ROWS.key, "500")])
            .unwrap()
            .0;
        assert!(masked_features(&ReaderFeatures::all()).is_empty());
        assert_eq!(
            masked_config(&config, &ReaderFeatures::all()).unwrap(),
            config
        );
    }

    #[test]
    fn a_reader_without_optimizations_gets_each_switch_off() {
        let semantic = Feature::ALL
            .iter()
            .copied()
            .filter(|f| f.kind() == FeatureKind::Semantic);
        let reader = ReaderFeatures::only(semantic);
        let masked = masked_config(&Config::new(), &reader).unwrap();
        let get = |e| masked.get(e).cloned();
        assert_eq!(get(&EAGER_AGGREGATION), Some(ConfigValue::Bool(false)));
        assert_eq!(
            get(&EXEC_JOIN_FUSE_PROBE_SELECT),
            Some(ConfigValue::Bool(false))
        );
        assert_eq!(get(&EXEC_JOIN_BUILD_SIDE), Some(ConfigValue::Bool(false)));
        assert_eq!(
            get(&RUNTIME_FILTER_RESIDUAL_BOUNDS),
            Some(ConfigValue::Bool(false))
        );
        assert_eq!(get(&LATE_FETCH_MAX_ROWS), Some(ConfigValue::Int(0)));
        assert_eq!(
            get(&WINDOW_GROUP_LIMIT_THRESHOLD),
            Some(ConfigValue::Int(-1))
        );
        assert_eq!(
            get(&ROLLUP_FINALIZE_PER_SET),
            Some(ConfigValue::Bool(false))
        );
        // Only the missing ones: a reader lacking just late fetch keeps the rest.
        let all_but = ReaderFeatures::only(
            Feature::ALL
                .iter()
                .copied()
                .filter(|f| *f != Feature::LateFetch),
        );
        let masked = masked_config(&Config::new(), &all_but).unwrap();
        assert_eq!(masked.get(&LATE_FETCH_MAX_ROWS), Some(&ConfigValue::Int(0)));
        assert!(!masked.is_set(&EAGER_AGGREGATION));
    }
}
