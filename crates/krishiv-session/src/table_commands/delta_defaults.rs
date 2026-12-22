// SPDX-License-Identifier: Apache-2.0
//! Column defaults on Delta tables (D5, DF-7): the checks Spark's analyzer makes on a `DEFAULT`
//! expression before delta-spark stores it (`ResolveDefaultColumns`), and the Delta DDL Krishiv
//! refuses by name (CHECK constraints, generated and identity columns, design note
//! 0.4-delta-actions section 3.3). The oracle is `tests/fixtures/delta-4.4.1/DEFAULTS.json`.
//!
//! A default is checked in Spark's order: a subquery (`SUBQUERY_EXPRESSION`), a column reference
//! (`NOT_CONSTANT`), the expression's analysis (an unknown function is `UNRESOLVED_ROUTINE`), an
//! aggregate (`UNSUPPORTED_EXPR_FOR_OPERATOR`), a non-deterministic call (`NON_DETERMINISTIC`),
//! then its type against the column's: equal, an up-cast, or a literal whose `try_cast` to the
//! column's type is not NULL (`DATA_TYPE` otherwise). The rules beyond the oracle's cases follow
//! Spark 4.2's `ResolveDefaultColumns.coerceDefaultValue`, `unverified-by-run`.

use krishiv_sql::ast::{ColumnDef, Expr, ExprKind, TableElement};
use krishiv_types::DataType;

use super::*;

/// Whether `e` reads a column (a default must be a constant).
fn references_column(e: &Expr) -> bool {
    let mut stack = vec![e];
    while let Some(node) = stack.pop() {
        if matches!(node.kind, ExprKind::Column(_)) {
            return true;
        }
        node.for_each_child(&mut |child| stack.push(child));
    }
    false
}

/// Whether `plan` (or a plan below it) aggregates.
fn aggregates(plan: &krishiv_plan::LogicalPlan) -> bool {
    let mut stack = vec![plan];
    while let Some(p) = stack.pop() {
        if matches!(p.node, krishiv_plan::PlanNode::Aggregate { .. }) {
            return true;
        }
        p.for_each_child(&mut |c| stack.push(c.as_ref()));
    }
    false
}

/// Whether a type is one Spark's wider-type literal rule never casts to or from.
fn not_literal_castable(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Boolean | DataType::Array(_) | DataType::Struct(_) | DataType::Map(_)
    )
}

impl Session {
    /// Spark's checks of the `DEFAULT` `expr` (written as `text`) of the column `column` of type
    /// `data_type`, for the statement `statement` (`CREATE TABLE`, `ALTER TABLE ALTER COLUMN`,
    /// `ALTER TABLE ADD COLUMNS`): see the module.
    ///
    /// # Errors
    /// `INVALID_DEFAULT_VALUE.*`, `UNSUPPORTED_EXPR_FOR_OPERATOR` and the analysis errors of the
    /// expression.
    pub(super) async fn check_column_default(
        &self,
        column: &str,
        data_type: &DataType,
        expr: &Expr,
        text: &str,
        statement: &str,
    ) -> Result<(), KrishivError> {
        let col_name = krishiv_common::names::quote_parts(&[column.to_owned()]);
        let default_value = text.to_owned();
        let statement = statement.to_owned();
        if crate::command::contains_subquery(expr) {
            return Err(
                krishiv_common::error::InvalidDefaultValueSubqueryExpression {
                    statement,
                    col_name,
                    default_value,
                }
                .into(),
            );
        }
        if references_column(expr) {
            return Err(krishiv_common::error::InvalidDefaultValueNotConstant {
                statement,
                col_name,
                default_value,
            }
            .into());
        }
        let analysis = self
            .analyze_variable_query(&format!("SELECT ({text})"))
            .await?;
        let plan = analysis.analyzed.plan.root();
        if aggregates(plan) {
            // Spark 4.3 names the operator; the 4.2 message (the oracle's) has none.
            // `unverified-by-run` for 4.3.
            return Err(krishiv_common::error::UnsupportedExprForOperator {
                operator: "Project".to_owned(),
                invalid_expr_sqls: format!("\"{text}\""),
            }
            .into());
        }
        if !krishiv_plan::plan_is_deterministic(plan) {
            return Err(krishiv_common::error::InvalidDefaultValueNonDeterministic {
                statement,
                col_name,
                default_value,
            }
            .into());
        }
        let actual = analysis
            .analyzed
            .output
            .first()
            .map_or(DataType::Null, |c| c.data_type.clone());
        if actual == *data_type
            || matches!(actual, DataType::Null)
            || krishiv_plan::analyzer::can_up_cast(&actual, data_type)
        {
            return Ok(());
        }
        // `defaultValueFromWiderTypeLiteral`: Spark folds the constant expression first (the checks
        // above left no column, subquery, aggregate or non-deterministic call, so `1 + 1` is the
        // literal 2: `DEFAULTS.json` `create_default_folded_sum`); the folded value's `try_cast`
        // to the column's type must hold a value.
        if !not_literal_castable(&actual) && !not_literal_castable(data_type) {
            // A constant that does not evaluate (`1 / 0`) holds no value: `DATA_TYPE` below.
            let held = match self
                .analyze_variable_query(&format!(
                    "SELECT try_cast(({text}) AS {}) IS NOT NULL",
                    data_type.sql()
                ))
                .await
            {
                Ok(cast) => self
                    .run_analyzed_variable_query(&cast)
                    .await
                    .is_ok_and(|rows| {
                        rows.iter().find(|b| b.num_rows() > 0).is_some_and(|b| {
                            b.column(0)
                                .as_any()
                                .downcast_ref::<arrow_array::BooleanArray>()
                                .is_some_and(|a| arrow_array::Array::is_valid(a, 0) && a.value(0))
                        })
                    }),
                Err(_) => false,
            };
            if held {
                return Ok(());
            }
        }
        Err(krishiv_common::error::InvalidDefaultValueDataType {
            statement,
            col_name,
            default_value,
            expected_type: format!("\"{}\"", data_type.sql()),
            actual_type: format!("\"{}\"", actual.sql()),
        }
        .into())
    }

    /// The `DEFAULT` of each column of `defs` checked (see [`Self::check_column_default`]),
    /// with `columns` the same columns as stored (their types).
    pub(super) async fn check_column_defaults(
        &self,
        defs: &[&ColumnDef],
        columns: &[StoreColumn],
        original: &str,
        statement: &str,
    ) -> Result<(), KrishivError> {
        for (def, column) in defs.iter().zip(columns) {
            if let Some(default) = &def.default {
                let text = original
                    .get(default.span.start..default.span.end)
                    .unwrap_or_default();
                self.check_column_default(
                    &column.name,
                    &column.data_type,
                    default,
                    text,
                    statement,
                )
                .await?;
            }
        }
        Ok(())
    }

    /// The refusals of a Delta `CREATE TABLE` before anything is read or written: a table
    /// constraint is Spark's own `UNSUPPORTED_FEATURE.TABLE_OPERATION` (`DEFAULTS.json`
    /// `create_with_check`); a generated or identity column is refused by name with the writer
    /// feature it needs (design note 0.4-delta-actions section 3.3: the kernel refuses every
    /// later write to such a table). Then each column default is checked.
    ///
    /// `quoted` names the table in a refusal by name; `qualified` in Spark's (with its catalog).
    pub(super) async fn check_delta_create(
        &self,
        t: &CreateTable,
        quoted: &str,
        qualified: &str,
        original: &str,
    ) -> Result<(), KrishivError> {
        let constraint = t.elements.iter().any(|e| match e {
            TableElement::Column(def) => !def.constraints.is_empty(),
            _ => true,
        });
        if constraint {
            return Err(spark_table_constraint(qualified));
        }
        let mut features: Vec<&str> = Vec::new();
        for e in &t.elements {
            if let TableElement::Column(def) = e
                && let Some(g) = &def.generated
            {
                let feature = match g.kind {
                    krishiv_sql::ast::GeneratedKind::Identity(_) => "identityColumns",
                    _ => "generatedColumns",
                };
                if !features.contains(&feature) {
                    features.push(feature);
                }
            }
        }
        if !features.is_empty() {
            return Err(krishiv_connectors_delta::features::refuse_for_write(
                quoted, &features,
            ));
        }
        let defs: Vec<&ColumnDef> = t
            .elements
            .iter()
            .filter_map(|e| match e {
                TableElement::Column(def) => Some(&**def),
                _ => None,
            })
            .collect();
        if defs.iter().all(|d| d.default.is_none()) {
            return Ok(());
        }
        let columns = self.columns_of(t, original)?;
        self.check_column_defaults(&defs, &columns, original, "CREATE TABLE")
            .await
    }
}

/// Spark's refusal of a table constraint on a table whose catalog does not take constraints
/// (`UNSUPPORTED_FEATURE.TABLE_OPERATION`, operation `table constraint`, the name with its
/// catalog).
pub(super) fn spark_table_constraint(qualified: &str) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: qualified.to_owned(),
        operation: "table constraint".to_owned(),
    }
    .into()
}
