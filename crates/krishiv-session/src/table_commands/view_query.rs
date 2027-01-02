// SPDX-License-Identifier: Apache-2.0
//! The query of a `CREATE VIEW`: analysed once, refused when it reads something of the session, and its
//! output named by the statement's column list. The session catalog's views and a declared catalog's share it.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::names::check_column_name_duplication;
use krishiv_plan::LogicalPlan;
use krishiv_plan::analyzer::views::ViewExpansion;
use krishiv_sql::ast::{ColumnName, PermanentViewColumn, Query, Span};

use super::unsupported;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::store::StoreColumn;

/// The analysed query of a new view.
pub(super) struct ViewQuery {
    /// The query's text as written.
    pub(super) sql: String,
    /// The unresolved plan.
    pub(super) root: Arc<LogicalPlan>,
    /// The view's columns, under the statement's names and comments.
    pub(super) columns: Vec<StoreColumn>,
    /// The names the query itself gives its columns.
    pub(super) query_columns: Vec<String>,
    /// Every view the query reads, through other views too.
    pub(super) views: Vec<ViewExpansion>,
}

impl Session {
    /// Analyses `query` for the view `view` (quoted, for the errors) with the column list `aliases`.
    pub(super) async fn view_query(
        &self,
        view: &str,
        aliases: &[PermanentViewColumn],
        query: &Query,
        original: &str,
        ids: &[Span],
        env: &QueryEnv,
    ) -> Result<ViewQuery, KrishivError> {
        let sql = original
            .get(query.span.start..query.span.end)
            .unwrap_or_default()
            .to_owned();
        let plan = krishiv_sql::lower_identified(
            query,
            self.next_source_id(),
            self.parser_options().case_sensitive,
            ids,
        )
        .map_err(|e| e.error)?;
        let df = DataFrame::new(self.clone(), Arc::clone(plan.root()));
        let case_sensitive = env.analysis.conf.case_sensitive;
        let analysis = df.analyzed_in(env.clone()).await?;
        env.catalog
            .check_reference_options(analysis.analyzed.plan.root())?;
        if let Some(temp) = crate::catalog::reads_temporary(
            &self.state.catalog,
            &self.with_searched_tables(plan.root(), &env.parser),
            env.analysis.conf.case_sensitive,
            self.session_qualifier(),
        ) {
            return Err(crate::view_session_refs::refusal(
                view,
                temp.in_view(),
                "VIEW",
            ));
        }
        self.refuse_session_objects(view, plan.root(), env).await?;
        // Refused before it is stored: it could not be read, and would replace a view that can.
        crate::lerobot::refuse_in_views(std::iter::once(plan.root()))?;
        let query_columns: Vec<String> = analysis
            .analyzed
            .output
            .iter()
            .map(|c| c.name.clone())
            .collect();
        crate::char_write::refuse_indeterminate_schema(&analysis.analyzed)?;
        let mut columns = crate::char_write::output_columns(&analysis.analyzed, None);
        if !aliases.is_empty() {
            let mut declared = Vec::with_capacity(aliases.len());
            for alias in aliases {
                let ColumnName::Ident(ident) = &alias.name else {
                    return Err(unsupported("IDENTIFIER() column names"));
                };
                declared.push(ident.value.clone());
            }
            let quote = |n: &str| format!("`{}`", n.replace('`', "``"));
            let list = |names: &[String]| {
                names
                    .iter()
                    .map(|n| quote(n))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            match declared.len().cmp(&columns.len()) {
                std::cmp::Ordering::Greater => {
                    return Err(
                        krishiv_common::error::CreateViewColumnArityMismatchNotEnoughDataColumns {
                            view_name: view.to_owned(),
                            view_columns: list(&declared),
                            data_columns: list(&query_columns),
                        }
                        .into(),
                    );
                }
                std::cmp::Ordering::Less => {
                    return Err(
                        krishiv_common::error::CreateViewColumnArityMismatchTooManyDataColumns {
                            view_name: view.to_owned(),
                            view_columns: list(&declared),
                            data_columns: list(&query_columns),
                        }
                        .into(),
                    );
                }
                std::cmp::Ordering::Equal => {}
            }
            for (column, alias) in columns.iter_mut().zip(aliases) {
                let ColumnName::Ident(ident) = &alias.name else {
                    return Err(unsupported("IDENTIFIER() column names"));
                };
                ident.value.clone_into(&mut column.name);
                // Spark's `aliasPlan`: a listed comment replaces the column's; without one the alias keeps the
                // query column's metadata, its comment included.
                if alias.comment.is_some() {
                    column.comment.clone_from(&alias.comment);
                }
            }
        }
        // Spark checks the names after the aliases: a repeated one is `COLUMN_ALREADY_EXISTS`.
        check_column_name_duplication(columns.iter().map(|c| c.name.as_str()), case_sensitive)?;
        Ok(ViewQuery {
            sql,
            root: Arc::clone(plan.root()),
            columns,
            query_columns,
            views: analysis.analyzed.views.clone(),
        })
    }
}
