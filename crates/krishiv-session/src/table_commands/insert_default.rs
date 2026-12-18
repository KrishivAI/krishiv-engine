// SPDX-License-Identifier: Apache-2.0
//! The `DEFAULT` keyword in the rows of `INSERT ... VALUES` or the select list of `INSERT ... SELECT` (Spark's `ResolveDefaultColumns`): each
//! bare `DEFAULT` becomes the target column's default expression cast to its type, or a typed NULL
//! when the column has none (`tests/fixtures/delta-4.4.1/DEFAULTS.json` `insert_forms`).

use krishiv_common::error::KrishivError;
use krishiv_sql::ast::{Expr, ExprKind, Query, SetExprKind};

use super::*;

impl Session {
    /// `query` with each bare `DEFAULT` of its `VALUES` rows replaced by the default of the column
    /// it lands in: `listed` names the target columns, else they are `columns` (the table's, without
    /// the static partition columns) by position. A query that is not `VALUES` is returned as is.
    ///
    /// # Errors
    /// A default the column cannot parse as an expression.
    pub(super) fn fill_default_keywords(
        &self,
        query: &Query,
        listed: &[String],
        columns: &[StoreColumn],
    ) -> Result<Option<Query>, KrishivError> {
        let has_default = |e: &Expr| match &e.kind {
            ExprKind::Row(items) => items
                .iter()
                .any(|i| crate::command::contains_default(&i.expr)),
            _ => crate::command::contains_default(e),
        };
        let found = match &query.body.kind {
            SetExprKind::Values(values) => values.rows.iter().any(has_default),
            SetExprKind::Select(select) => select
                .projection
                .iter()
                .any(|i| crate::command::contains_default(&i.expr)),
            _ => false,
        };
        if !found {
            return Ok(None);
        }
        let target: Vec<&StoreColumn> = if listed.is_empty() {
            columns.iter().collect()
        } else {
            listed
                .iter()
                .filter_map(|n| columns.iter().find(|c| c.name.eq_ignore_ascii_case(n)))
                .collect()
        };
        let options = self.parser_options();
        let fill = |item: &Expr, column: Option<&&StoreColumn>| -> Result<Expr, KrishivError> {
            if !crate::command::is_bare_default(item) {
                // `DEFAULT + 1`: it cannot read a default there (Spark's `DEFAULT_PLACEMENT_INVALID`).
                if crate::command::contains_default(item) {
                    return Err(krishiv_common::error::DefaultPlacementInvalid {}.into());
                }
                return Ok(item.clone());
            }
            let Some(column) = column else {
                return Ok(item.clone());
            };
            let text = match &column.default {
                Some(d) => format!("CAST(({d}) AS {})", column.data_type.sql()),
                None => format!("CAST(NULL AS {})", column.data_type.sql()),
            };
            let mut parsed = krishiv_sql::parse_named_expression(&text, &options)
                .map_err(|e| e.error)?
                .expr;
            parsed.span = item.span;
            Ok(parsed)
        };
        let mut rewritten = query.clone();
        match &mut rewritten.body.kind {
            SetExprKind::Values(v) => {
                for row in &mut v.rows {
                    if let ExprKind::Row(items) = &mut row.kind {
                        for (i, item) in items.iter_mut().enumerate() {
                            item.expr = fill(&item.expr, target.get(i))?;
                        }
                    } else {
                        *row = fill(row, target.first())?;
                    }
                }
            }
            SetExprKind::Select(select) => {
                for (i, item) in select.projection.iter_mut().enumerate() {
                    item.expr = fill(&item.expr, target.get(i))?;
                }
            }
            _ => {}
        }
        Ok(Some(rewritten))
    }
}
