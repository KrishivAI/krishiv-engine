// SPDX-License-Identifier: Apache-2.0
//! The checks Spark's `AstBuilder` makes on `AUTO CDC` after parsing.

use krishiv_common::error::{DuplicateClauses, LegacyErrorTemp0035, MissingClausesForOperation};

use super::{Checker, R, at};
use crate::ast::{AutoCdc, StreamRelation, TableFactorKind};

impl Checker<'_> {
    /// The parameters of `AUTO CDC`. Which columns exist, and what goes with which SCD type, is checked when the flow
    /// is registered, as in Spark.
    pub(super) fn auto_cdc(&self, cdc: &AutoCdc) -> R {
        if let Some(clause) = cdc.duplicate_clause {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                cdc.span,
            ));
        }
        if !matches!(cdc.source.kind, TableFactorKind::Stream(_)) {
            return Err(at(
                LegacyErrorTemp0035 {
                    message: "AUTO CDC source must be a streaming query, e.g. STREAM(<table>)."
                        .to_owned(),
                },
                cdc.source.span,
            ));
        }
        self.factor_kind(&cdc.source)?;
        if let Some(delete_when) = &cdc.delete_when {
            self.expr(delete_when)?;
        }
        let Some(sequence_by) = &cdc.sequence_by else {
            return Err(at(
                MissingClausesForOperation {
                    clauses: "SEQUENCE BY".to_owned(),
                    operation: "AUTO CDC".to_owned(),
                },
                cdc.span,
            ));
        };
        self.expr(sequence_by)?;
        match cdc.scd_type.as_deref() {
            None | Some("1" | "2") => Ok(()),
            Some(other) => Err(at(
                LegacyErrorTemp0035 {
                    message: format!(
                        "Unsupported SCD type: {other}. AUTO CDC only supports STORED AS SCD TYPE 1 or SCD TYPE 2."
                    ),
                },
                cdc.span,
            )),
        }
    }

    /// A `STREAM` read.
    pub(super) fn stream_relation(&self, stream: &StreamRelation) -> R {
        self.factor_kind(&stream.relation)?;
        if let Some(watermark) = &stream.watermark {
            self.expr(&watermark.expr)?;
            self.expr(&watermark.delay)?;
        }
        Ok(())
    }
}
