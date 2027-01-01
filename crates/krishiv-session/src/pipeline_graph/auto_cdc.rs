// SPDX-License-Identifier: Apache-2.0
//! An Auto CDC flow as its definition says it, the same for SQL and Spark Connect, and the checks of such
//! flows against the finished graph.
//!
//! A graph with a flow that nothing applies, such as one with case-sensitive names, is refused as well.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use krishiv_common::error::{
    AutocdcMultipleFlowsToTarget, InvalidFlowQueryTypeAutocdcRelationForTemporaryView,
    KrishivError, KrishivUnsupportedFeature,
};
use krishiv_common::names::quote_parts;

use super::{FlowQuery, GraphFlow, GraphName, PipelineGraphBuilder};

/// An expression of an Auto CDC flow, over the columns of its source.
#[derive(Clone, PartialEq, Eq)]
pub enum CdcExpr {
    /// SQL text.
    Sql(String),
    /// An encoded Spark Connect expression.
    Connect {
        /// The encoded `spark.connect.Expression`.
        expression: Vec<u8>,
        /// The Spark version line of the client's session (`4.3`).
        spark_version: String,
    },
}

impl fmt::Debug for CdcExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Sql(text) => write!(f, "Sql(<{} bytes>)", text.len()),
            Self::Connect {
                expression,
                spark_version,
            } => write!(f, "Connect(<{} bytes>, {spark_version})", expression.len()),
        }
    }
}

/// Columns by name, or all but some.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CdcColumns {
    /// These columns.
    Only(Vec<String>),
    /// Every column but these.
    Except(Vec<String>),
}

/// How the target keeps the changes of a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScdType {
    /// The newest state of each key.
    Type1,
    /// Every state of each key, with when it held.
    Type2,
}

/// What an Auto CDC flow applies to its target.
#[derive(Clone, PartialEq, Eq)]
pub struct AutoCdcSpec {
    /// The change feed as a `FROM` item (``STREAM `db`.`feed` ``).
    pub source: String,
    /// The key columns, at least one.
    pub keys: Vec<String>,
    /// The order of the changes of a key.
    pub sequence_by: CdcExpr,
    /// Which changes delete their key.
    pub delete_when: Option<CdcExpr>,
    /// The source columns the target gets; all of them if `None`.
    pub columns: Option<CdcColumns>,
    /// How the target keeps the changes.
    pub scd_type: ScdType,
    /// The columns whose changes start a new state; only with [`ScdType::Type2`].
    pub track_history: Option<CdcColumns>,
    /// Whether the column names above compare with their case.
    pub case_sensitive: bool,
}

impl fmt::Debug for AutoCdcSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The source can carry options, so its text is not shown.
        f.debug_struct("AutoCdcSpec")
            .field("keys", &self.keys)
            .field("sequence_by", &self.sequence_by)
            .field("scd_type", &self.scd_type)
            .finish_non_exhaustive()
    }
}

impl AutoCdcSpec {
    /// `keys` without order and repeats, as names compare for this flow.
    fn key_set(&self, keys: &[String]) -> BTreeSet<String> {
        keys.iter()
            .map(|key| {
                if self.case_sensitive {
                    key.clone()
                } else {
                    key.to_lowercase()
                }
            })
            .collect()
    }
}

/// Refuses a flow whose changes nothing applies.
#[cfg(feature = "streaming")]
fn applied(spec: &AutoCdcSpec) -> Result<(), KrishivError> {
    crate::pipelines::auto_cdc::supported(spec)
}

#[cfg(not(feature = "streaming"))]
fn applied(_: &AutoCdcSpec) -> Result<(), KrishivError> {
    Err(KrishivUnsupportedFeature {
        feature: "AUTO CDC flows".to_owned(),
    }
    .into())
}

/// Checks the Auto CDC flows of `graph` against their targets, in definition order.
///
/// Keys that are not the primary key the target declares are refused: neither of the two may win silently.
pub(super) fn check(graph: &PipelineGraphBuilder, flows: &[GraphFlow]) -> Result<(), KrishivError> {
    let mut by_target: BTreeMap<&GraphName, Vec<&GraphFlow>> = BTreeMap::new();
    for flow in flows {
        by_target.entry(&flow.target).or_default().push(flow);
    }
    for flow in flows {
        let FlowQuery::AutoCdc(spec) = &flow.query else {
            continue;
        };
        if graph.is_temporary_view(&flow.target) {
            return Err(InvalidFlowQueryTypeAutocdcRelationForTemporaryView {
                flow_identifier: flow.name.quoted(),
                view_identifier: flow.target.quoted(),
            }
            .into());
        }
        if let Some(flows) = by_target.get(&flow.target)
            && flows.len() > 1
        {
            let names: Vec<String> = flows.iter().map(|flow| flow.name.quoted()).collect();
            return Err(AutocdcMultipleFlowsToTarget {
                table_name: flow.target.quoted(),
                flows: names.join(", "),
            }
            .into());
        }
        let declared = graph
            .tables
            .iter()
            .find(|table| table.name == flow.target)
            .map(|table| table.primary_key.as_slice())
            .filter(|key| !key.is_empty());
        if let Some(declared) = declared
            && spec.key_set(declared) != spec.key_set(&spec.keys)
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "AUTO CDC with KEYS ({}) into {}, which declares PRIMARY KEY ({}),",
                    quoted_list(&spec.keys),
                    flow.target.quoted(),
                    quoted_list(declared),
                ),
            }
            .into());
        }
        applied(spec)?;
    }
    Ok(())
}

fn quoted_list(columns: &[String]) -> String {
    let quoted: Vec<String> = columns
        .iter()
        .map(|column| quote_parts(std::slice::from_ref(column)))
        .collect();
    quoted.join(", ")
}
