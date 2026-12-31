// SPDX-License-Identifier: Apache-2.0
//! The details of an Auto CDC flow (`DefineFlow.AutoCdcFlowDetails`), checked in the order of
//! `PipelinesHandler.buildAutoCdcFlow` of Spark 4.3.
//!
//! The sequencing and delete expressions stay in the message: the server hands them to the
//! session as they came. Recorded differences: Spark ignores `apply_as_truncates` and the
//! ignore-null-updates lists (SPARK-57092, SPARK-57093), Krishiv refuses them; and the text of an
//! expression that is not a column names its kind, not its SQL.

use std::fmt;

use krishiv_common::error::{
    AutocdcBothColumnListAndExceptColumnList, AutocdcBothTrackHistoryColumnListAndExceptColumnList,
    AutocdcEmptyKeys, AutocdcMissingSequenceBy, AutocdcMissingSource,
    AutocdcMultipartColumnIdentifier, AutocdcNonColumnIdentifier, AutocdcTrackHistoryRequiresScd2,
};
use krishiv_common::names::parse_attribute_name;

use super::Result;
use crate::proto::v4_3 as pb;
use crate::proto::v4_3::expression::ExprType;
use crate::proto::v4_3::pipeline_command::define_flow::{AutoCdcFlowDetails, ScdType};
use crate::translate::errors::{invalid_enum, unsupported};
use crate::translate::names::parse_multipart_identifier;

/// The checked details of an Auto CDC flow, without its two expressions.
#[derive(Clone, PartialEq, Eq)]
pub struct AutoCdcDetails {
    /// The name parts of the change source, which is read as a stream.
    pub source: Vec<String>,
    /// The key columns; at least one.
    pub keys: Vec<String>,
    /// The source columns the target gets; all of them when not set.
    pub columns: Option<AutoCdcColumns>,
    /// Whether the target keeps history (SCD type 2) or only the current rows (type 1).
    pub scd_type_2: bool,
    /// The columns whose changes start a new history row; only with SCD type 2.
    pub track_history: Option<AutoCdcColumns>,
}

/// A column selection of an Auto CDC flow.
#[derive(Clone, PartialEq, Eq)]
pub enum AutoCdcColumns {
    /// Only these columns.
    Only(Vec<String>),
    /// Every column but these.
    Except(Vec<String>),
}

impl fmt::Debug for AutoCdcDetails {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AutoCdcDetails")
            .field("keys", &self.keys.len())
            .field("scd_type_2", &self.scd_type_2)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for AutoCdcColumns {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, names) = match self {
            Self::Only(names) => ("Only", names),
            Self::Except(names) => ("Except", names),
        };
        f.debug_tuple(kind).field(&names.len()).finish()
    }
}

/// Reads and checks the details.
pub(super) fn details(d: &AutoCdcFlowDetails) -> Result<AutoCdcDetails> {
    let Some(source) = &d.source else {
        return Err(AutocdcMissingSource {}.into());
    };
    if d.sequence_by.is_none() {
        return Err(AutocdcMissingSequenceBy {}.into());
    }
    let source = parse_multipart_identifier(source)?;
    let keys = columns(&d.keys)?;
    if !d.column_list.is_empty() && !d.except_column_list.is_empty() {
        return Err(AutocdcBothColumnListAndExceptColumnList {}.into());
    }
    let selected = selection(&d.column_list, &d.except_column_list)?;
    let scd_type = d.stored_as_scd_type;
    let scd_type_2 = match ScdType::try_from(scd_type) {
        Ok(ScdType::Unspecified | ScdType::ScdType1) => false,
        Ok(ScdType::ScdType2) => true,
        Err(_) => {
            return Err(invalid_enum(
                "spark.connect.PipelineCommand.DefineFlow.SCDType",
                "UNRECOGNIZED",
                scd_type,
            ));
        }
    };
    if !d.track_history_column_list.is_empty() && !d.track_history_except_column_list.is_empty() {
        return Err(AutocdcBothTrackHistoryColumnListAndExceptColumnList {}.into());
    }
    let track_history = selection(
        &d.track_history_column_list,
        &d.track_history_except_column_list,
    )?;
    if track_history.is_some() && !scd_type_2 {
        return Err(AutocdcTrackHistoryRequiresScd2 {}.into());
    }
    if keys.is_empty() {
        return Err(AutocdcEmptyKeys {}.into());
    }
    if d.apply_as_truncates.is_some() {
        return Err(unsupported("apply_as_truncates of an AUTO CDC flow"));
    }
    if !d.ignore_null_updates_column_list.is_empty()
        || !d.ignore_null_updates_except_column_list.is_empty()
    {
        return Err(unsupported("ignore_null_updates of an AUTO CDC flow"));
    }
    Ok(AutoCdcDetails {
        source,
        keys,
        columns: selected,
        scd_type_2,
        track_history,
    })
}

/// At most one of the lists has columns.
fn selection(only: &[pb::Expression], except: &[pb::Expression]) -> Result<Option<AutoCdcColumns>> {
    Ok(if !only.is_empty() {
        Some(AutoCdcColumns::Only(columns(only)?))
    } else if !except.is_empty() {
        Some(AutoCdcColumns::Except(columns(except)?))
    } else {
        None
    })
}

fn columns(expressions: &[pb::Expression]) -> Result<Vec<String>> {
    expressions.iter().map(column).collect()
}

/// A column named by one identifier, as written.
fn column(expression: &pb::Expression) -> Result<String> {
    let written = match &expression.expr_type {
        Some(ExprType::UnresolvedAttribute(a)) => &a.unparsed_identifier,
        other => {
            return Err(AutocdcNonColumnIdentifier {
                expression: kind(other.as_ref()),
            }
            .into());
        }
    };
    let mut parts = parse_attribute_name(written)?;
    match (parts.pop(), parts.is_empty()) {
        (Some(name), true) => Ok(name),
        (last, _) => {
            parts.extend(last);
            Err(AutocdcMultipartColumnIdentifier {
                column_name: written.clone(),
                name_parts: parts.join(", "),
            }
            .into())
        }
    }
}

/// What an expression that is not a column is; its literals stay out of the message.
fn kind(expression: Option<&ExprType>) -> String {
    match expression {
        Some(ExprType::UnresolvedFunction(f)) => format!("{}(...)", f.function_name),
        Some(ExprType::Literal(_)) => "a literal".to_owned(),
        Some(ExprType::UnresolvedStar(_)) => "*".to_owned(),
        Some(ExprType::Alias(_)) => "an alias".to_owned(),
        Some(ExprType::Cast(_)) => "a cast".to_owned(),
        Some(ExprType::ExpressionString(_)) => "an expression string".to_owned(),
        _ => "an expression".to_owned(),
    }
}
