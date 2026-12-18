// SPDX-License-Identifier: Apache-2.0
//! The names a temporary view may be created under, `session.view` and `system.session.view`
//! included, and the `CREATE TEMPORARY VIEW` forms read as a full view statement.

use super::*;

impl Session {
    /// Whether `DROP TABLE name` drops a temporary entry: [`Self::temp_entry_of`], but never a Python
    /// data source's derived name, which the user did not make and cannot drop.
    pub(crate) fn drops_temp_entry(&self, name: &TableName, env: &QueryEnv) -> bool {
        self.temp_entry_of(name, env) && !crate::python_sources::is_python_source_name(&name.name)
    }

    /// The name a temporary view is created under: one part, or from Spark 4.2 on the view of
    /// `session.view` or `system.session.view`.
    pub(super) fn own_temp_view_name<'n>(&self, parts: &'n [String]) -> Option<&'n str> {
        match parts {
            [name] => Some(name),
            _ if self.session_qualifier() => crate::catalog::session_view_name(parts),
            _ => None,
        }
    }

    /// Whether `v` is a `CREATE TEMPORARY VIEW .. AS query` the parser's short form did not take:
    /// a session-qualified name (quoted, or written as `IDENTIFIER(..)`) or a view-level
    /// `COMMENT`, which Spark accepts and does not keep. No other clause that form lacks.
    pub(super) fn is_requalified_temp_view(
        &self,
        v: &CreatePermanentView,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        let plain = v.temporary
            && v.query.is_some()
            && !v.if_not_exists
            && !v.partitioned_on
            && v.options.is_empty()
            && v.tblproperties.is_empty()
            && v.schema_binding.is_none()
            && v.security.is_none();
        if !plain {
            return Ok(false);
        }
        let parts = crate::access::ddl_parts(&v.name, env)?;
        // The short form reads a one-part name that has no view-level `COMMENT`.
        let full = parts.len() > 1 || v.comment.is_some();
        Ok(full && self.own_temp_view_name(&parts).is_some())
    }

    /// `CREATE [OR REPLACE] [GLOBAL] TEMPORARY VIEW name [(columns)] AS query` read as a full view
    /// statement: a global view, kept in `global_temp`, or a session-qualified temporary one.
    pub(super) async fn create_named_temp_view(
        &self,
        v: &CreatePermanentView,
        env: &QueryEnv,
        ids: &[krishiv_sql::ast::Span],
    ) -> Result<DataFrame, KrishivError> {
        let parts = crate::access::ddl_parts(&v.name, env)?;
        let (Some(query), Some(name)) = (&v.query, self.own_temp_view_name(&parts)) else {
            return Err(unsupported("qualified global temporary views"));
        };
        let columns = v
            .columns
            .iter()
            .map(|c| match &c.name {
                ColumnName::Ident(name) => Ok(ViewColumn {
                    name: name.clone(),
                    comment: c.comment.clone(),
                    span: c.span,
                }),
                _ => Err(unsupported("IDENTIFIER() column names in views")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let view = CreateView {
            or_replace: v.or_replace,
            if_not_exists: v.if_not_exists,
            name: Ident {
                value: name.to_owned(),
                quoted: false,
                span: v.span,
            },
            columns,
            collation: v.collation.as_ref().map(|c| Ident {
                value: c
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join("."),
                quoted: false,
                span: v.span,
            }),
            query: query.clone(),
            span: v.span,
        };
        self.create_temp_view(&view, v.global, ids, None).await
    }
}
