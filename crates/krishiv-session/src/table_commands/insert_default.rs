// SPDX-License-Identifier: Apache-2.0
//! The `DEFAULT` keyword in the rows of `INSERT ... VALUES` or the select list of `INSERT ... SELECT` (Spark's `ResolveDefaultColumns`): each
//! bare `DEFAULT` becomes the target column's default expression cast to its type, or a typed NULL
//! when the column has none (`tests/fixtures/delta-4.4.1/DEFAULTS.json` `insert_forms`).

use krishiv_common::error::KrishivError;
use krishiv_sql::ast::{Expr, ExprKind, Query, SetExprKind};

use super::*;

impl Session {
    /// The columns of the Delta table `source` reads, each with its `CURRENT_DEFAULT` as the log
    /// has it now: delta-spark fills an omitted column from the statement's own snapshot, so a
    /// default another writer changed, or a table by path (no catalog entry), is read here and
    /// not from a catalog entry's copy.
    #[cfg(feature = "delta")]
    pub(super) async fn logged_columns(
        &self,
        source: &krishiv_plan::ReadSource,
        label: Option<String>,
        env: &crate::session::QueryEnv,
    ) -> Result<Vec<StoreColumn>, KrishivError> {
        let columns = env.catalog.delta.columns(source, label.clone()).await?;
        let defaults = env.catalog.delta.column_defaults(source, label).await?;
        Ok(columns
            .iter()
            .map(|c| {
                let mut column =
                    StoreColumn::plain(c.name.clone(), c.data_type.clone(), c.nullable);
                column.default = defaults
                    .iter()
                    .find(|(n, _)| *n == c.name)
                    .and_then(|(_, d)| d.clone());
                column
            })
            .collect())
    }

    /// `table` with the defaults of a Delta table read from its log now (see
    /// [`Self::logged_columns`]); any other table as it is.
    ///
    /// # Errors
    /// The log's read errors.
    pub(super) async fn with_logged_defaults(
        &self,
        table: Arc<crate::store::CatalogTable>,
        env: &crate::session::QueryEnv,
    ) -> Result<Arc<crate::store::CatalogTable>, KrishivError> {
        #[cfg(feature = "delta")]
        if super::is_delta_table(&table) {
            let source = crate::catalog::table_source(&table);
            let label = Some(format!("{}.{}", table.namespace, table.name));
            let logged = self.logged_columns(&source, label, env).await?;
            let mut fresh = (*table).clone();
            for column in &mut fresh.columns {
                if let Some(l) = logged.iter().find(|l| l.name == column.name) {
                    column.default.clone_from(&l.default);
                }
            }
            return Ok(Arc::new(fresh));
        }
        let _ = env;
        Ok(table)
    }

    /// The table a declared catalog's write fills: `declared`'s columns, each with the
    /// `CURRENT_DEFAULT` of the table opened now (its catalog's answer carries none).
    ///
    /// # Errors
    /// The table's load, open and scan errors.
    pub(super) async fn with_declared_defaults(
        &self,
        declared: &super::declared_writes::DeclaredTarget,
        env: &crate::session::QueryEnv,
    ) -> Result<Arc<crate::store::CatalogTable>, KrishivError> {
        // Loaded in this analysis, so the open below finds the table.
        let loaded = self
            .load_declared_as(&declared.written, &declared.read, env)
            .await?;
        let mut table = (*declared.entry().1).clone();
        let key = crate::catalog_registry::DeclaredKey::of(&loaded.meta);
        env.catalog
            .open_declared_table(&key, &BTreeMap::new())
            .await?;
        if let Some(provider) = env.catalog.declared_provider(&key) {
            if let Some(p) = provider.partitioning() {
                table.layout.partition_columns = p.identity;
            }
            let schema = provider.scan()?.table_schema();
            for column in &mut table.columns {
                column.default = schema
                    .fields()
                    .iter()
                    .find(|f| *f.name() == column.name)
                    .and_then(|f| f.metadata().get("CURRENT_DEFAULT").cloned());
            }
        }
        Ok(Arc::new(table))
    }

    /// The columns of the row-level target `(name, quoted)` of an `UPDATE` or `MERGE`: a
    /// declared catalog's table (`declared`, its name parts) as it is now (never the session
    /// catalog's table of the same name), a Delta table's (by name or by path) as its log has them now, any other table's from its catalog
    /// entry; `None` when there is no entry.
    ///
    /// # Errors
    /// The log's read errors.
    pub(super) async fn target_columns(
        &self,
        name: &super::TableName,
        quoted: &str,
        declared: Option<Vec<String>>,
        env: &crate::session::QueryEnv,
    ) -> Result<Option<Vec<StoreColumn>>, KrishivError> {
        use crate::store::CatalogStore as _;
        if let Some(parts) = declared {
            let target = self.load_declared_target(&parts, env).await?;
            let table = self.with_declared_defaults(&target, env).await?;
            return Ok(Some(table.columns.clone()));
        }
        #[cfg(feature = "delta")]
        if let Some(path) = quoted
            .strip_prefix("delta.`")
            .and_then(|r| r.strip_suffix('`'))
        {
            let source = super::delta_source(&self.qualify_path(&path.replace("``", "`"))?);
            return Ok(Some(self.logged_columns(&source, None, env).await?));
        }
        // Hudi's own columns take no value.
        #[cfg(feature = "hudi")]
        if let Some(path) = quoted
            .strip_prefix("hudi.`")
            .and_then(|r| r.strip_suffix('`'))
        {
            let path = self.qualify_path(&path.replace("``", "`"))?;
            return super::hudi_writes::path_columns(&path, env).await;
        }
        let _ = quoted;
        let Some(entry) = self.state.catalog.store.table(&name.namespace, &name.name) else {
            return Ok(None);
        };
        let entry = self.with_logged_defaults(entry, env).await?;
        Ok(Some(entry.columns.clone()))
    }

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
        // By position: a listed name that is no column leaves its value as written (a later step
        // raises the unknown column) and never shifts the defaults of the values after it.
        let target: Vec<Option<&StoreColumn>> = if listed.is_empty() {
            columns.iter().map(Some).collect()
        } else {
            listed
                .iter()
                .map(|n| columns.iter().find(|c| c.name.eq_ignore_ascii_case(n)))
                .collect()
        };
        let options = self.parser_options();
        let fill = |item: &Expr, column: Option<&StoreColumn>| -> Result<Expr, KrishivError> {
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
                            item.expr = fill(&item.expr, target.get(i).copied().flatten())?;
                        }
                    } else {
                        *row = fill(row, target.first().copied().flatten())?;
                    }
                }
            }
            SetExprKind::Select(select) => {
                for (i, item) in select.projection.iter_mut().enumerate() {
                    item.expr = fill(&item.expr, target.get(i).copied().flatten())?;
                }
            }
            _ => {}
        }
        Ok(Some(rewritten))
    }
}
