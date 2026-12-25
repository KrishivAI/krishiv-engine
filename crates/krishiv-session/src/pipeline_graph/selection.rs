// SPDX-License-Identifier: Apache-2.0
//! Which datasets a run updates: the `refresh` and `full_refresh` options of a run, checked in Spark's
//! order (`PipelinesHandler.createTableFilters`).

use std::collections::BTreeSet;

use krishiv_common::error::{KrishivError, KrishivPipelineSelectionInvalid};
use krishiv_sql::ParserOptions;

use super::{GraphName, NameScope, parse_name};

/// The datasets a run updates. A run also refreshes every dataset that reads a selected one, so a
/// selection never leaves the pipeline out of step; Spark refreshes only the named ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunSelection {
    /// Every dataset, from where the last run stopped.
    Refresh,
    /// Every dataset, reset and recomputed.
    FullRefresh,
    /// The named datasets and those downstream of them; one of the two sets may be empty, never both.
    Datasets {
        /// The datasets to update.
        refresh: BTreeSet<GraphName>,
        /// The datasets to reset and recompute.
        full_refresh: BTreeSet<GraphName>,
    },
}

impl RunSelection {
    /// The selection a client asked for. Names are parsed with `parser` and qualified with `scope`,
    /// the graph's own catalog and schema. A name that is no dataset of the graph is not an error here.
    ///
    /// # Errors
    /// `KRISHIV_PIPELINE_SELECTION_INVALID` (Spark raises a classless `IllegalArgumentException` with
    /// the same text) for a named dataset beside `full_refresh_all`, or one named in both lists; the
    /// parser's error for a name that is no identifier.
    pub fn new(
        full_refresh_all: bool,
        refresh: &[String],
        full_refresh: &[String],
        scope: &NameScope,
        parser: &ParserOptions,
    ) -> Result<Self, KrishivError> {
        if full_refresh_all && !refresh.is_empty() {
            return Err(invalid(
                "Cannot specify a subset to refresh when full refresh all is set to true.",
            ));
        }
        if full_refresh_all && !full_refresh.is_empty() {
            return Err(invalid(
                "Cannot specify a subset to full refresh when full refresh all is set to true.",
            ));
        }
        let names = |list: &[String]| -> Result<BTreeSet<GraphName>, KrishivError> {
            list.iter()
                .map(|name| GraphName::qualified(parse_name(name, parser)?, scope))
                .collect()
        };
        let refresh = names(refresh)?;
        let full_refresh = names(full_refresh)?;
        let both: Vec<String> = refresh
            .intersection(&full_refresh)
            .map(GraphName::quoted)
            .collect();
        if !both.is_empty() {
            return Err(invalid(&format!(
                "Datasets specified for refresh and full refresh cannot overlap: {}",
                both.join(", ")
            )));
        }
        Ok(if full_refresh_all {
            Self::FullRefresh
        } else if refresh.is_empty() && full_refresh.is_empty() {
            Self::Refresh
        } else {
            Self::Datasets {
                refresh,
                full_refresh,
            }
        })
    }
}

fn invalid(message: &str) -> KrishivError {
    KrishivPipelineSelectionInvalid {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(all: bool, refresh: &[&str], full: &[&str]) -> Result<RunSelection, KrishivError> {
        let owned = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
        let scope = NameScope {
            catalog: "spark_catalog".into(),
            database: "default".into(),
        };
        RunSelection::new(
            all,
            &owned(refresh),
            &owned(full),
            &scope,
            &ParserOptions::default(),
        )
    }

    fn names(names: &[[&str; 3]]) -> BTreeSet<GraphName> {
        names
            .iter()
            .map(|n| GraphName::unqualified(n.iter().map(|p| (*p).to_owned()).collect()))
            .collect()
    }

    #[test]
    fn a_run_updates_every_dataset_unless_some_are_named() {
        assert_eq!(select(false, &[], &[]).unwrap(), RunSelection::Refresh);
        assert_eq!(select(true, &[], &[]).unwrap(), RunSelection::FullRefresh);
        assert_eq!(
            select(false, &["a", "s.a", "`default`.a"], &[]).unwrap(),
            RunSelection::Datasets {
                refresh: names(&[
                    ["spark_catalog", "default", "a"],
                    ["spark_catalog", "s", "a"]
                ]),
                full_refresh: BTreeSet::new(),
            }
        );
        assert_eq!(
            select(false, &["a"], &["c.s.`b.x`"]).unwrap(),
            RunSelection::Datasets {
                refresh: names(&[["spark_catalog", "default", "a"]]),
                full_refresh: names(&[["c", "s", "b.x"]]),
            }
        );
    }

    #[test]
    fn contradicting_selections_are_refused_in_sparks_order() {
        let message = |all, refresh: &[&str], full: &[&str]| {
            let error = select(all, refresh, full).unwrap_err();
            assert_eq!(
                error.error_class().name(),
                "KRISHIV_PIPELINE_SELECTION_INVALID"
            );
            error.message().to_owned()
        };
        // The refresh list is looked at first, and before any name is parsed.
        let refresh = "Cannot specify a subset to refresh when full refresh all is set to true.";
        assert!(message(true, &["not a name"], &["b"]).contains(refresh));
        let full = "Cannot specify a subset to full refresh when full refresh all is set to true.";
        assert!(message(true, &[], &["b"]).contains(full));
        let overlap = "Datasets specified for refresh and full refresh cannot overlap: \
                       `spark_catalog`.`default`.`a`, `spark_catalog`.`default`.`b`";
        assert!(message(false, &["b", "a", "c"], &["default.a", "b"]).contains(overlap));
    }

    #[test]
    fn a_selection_that_is_no_name_is_a_parse_error() {
        let error = select(false, &["a b c"], &[]).unwrap_err();
        assert_eq!(error.error_class().name(), "PARSE_SYNTAX_ERROR");
    }
}
