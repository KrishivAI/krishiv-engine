// SPDX-License-Identifier: Apache-2.0
//! `SHOW VIEWS`, `DESCRIBE`, `SHOW CREATE TABLE` and `SHOW TBLPROPERTIES` of a view a declared catalog
//! stores (an Iceberg view), as Spark with Iceberg 1.12.0 prints them
//! (`tests/fixtures/iceberg-1.12.0/view-spark-*.json`). Each entry point answers `None` when the
//! statement names no such view, and the caller goes on as before.

use krishiv_common::error::{
    InternalError, KrishivError, SchemaNotFound, UnresolvedColumnWithoutSuggestion,
};
use krishiv_common::names::{quote_if_needed, quote_parts};
use krishiv_plan::analyzer::{NameForm, Privilege, Securable, StoredView, TableIdent};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::{ColumnName, DdlName, DescribeMode, ShowKind, ShowPattern};

use super::{Cell, cols, keep, redact, s, sql_literal, unsupported};
use crate::catalog::CATALOG;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// The properties the statements never list: Spark's own bookkeeping, and the comment, which has a line of its own.
const HIDDEN: &[&str] = &[
    "comment",
    "owner",
    "create_engine_version",
    "engine_version",
    "spark.query-column-names",
];
/// The properties Iceberg derives from the view itself; a stored one of the same name is not shown.
const DERIVED: &[&str] = &["location", "provider", "format-version"];

/// The properties the statements list: the derived ones first, then the view's own by key.
fn shown_properties(view: &StoredView) -> Vec<(&str, &str)> {
    let derived = [
        ("location", view.location.as_str()),
        ("provider", "iceberg"),
        ("format-version", "1"),
    ];
    let own = view
        .properties
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .filter(|(k, _)| !HIDDEN.contains(k) && !DERIVED.contains(k));
    derived.into_iter().chain(own).collect()
}

/// [`shown_properties`] sorted by key, each as `'key' = 'value'`.
fn property_literals(view: &StoredView) -> Vec<String> {
    let mut all = shown_properties(view);
    all.sort_unstable();
    all.into_iter()
        .map(|(k, v)| format!("{} = {}", sql_literal(k), sql_literal(redact(k, v))))
        .collect()
}

fn property<'a>(view: &'a StoredView, key: &str) -> &'a str {
    view.properties.get(key).map_or("", String::as_str)
}

impl Session {
    /// The view of a declared catalog `name` names, once the principal is known to hold `privilege` on it;
    /// `None` for any other name. The policy is asked before the catalog, so a denial does not tell
    /// whether the view exists.
    async fn declared_view(
        &self,
        name: &DdlName,
        privilege: Privilege,
        env: &QueryEnv,
    ) -> Result<Option<StoredView>, KrishivError> {
        let Some(parts) = self.declared_write_parts(name, env)? else {
            return Ok(None);
        };
        let [catalog, namespace @ .., view] = parts.as_slice() else {
            return Ok(None);
        };
        if namespace.is_empty() {
            return Ok(None);
        }
        let Some(found) = self.declared_view_catalogs(false).catalog(catalog) else {
            return Ok(None);
        };
        let Some(views) = found.as_view_catalog() else {
            return Ok(None);
        };
        let id = TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: view.clone(),
        };
        self.authorize_privilege(
            &Securable::View(id.clone()),
            privilege,
            StatementClass::Read,
        )
        .await?;
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        views.load_view(&id, form).await
    }

    /// `SHOW VIEWS`, `SHOW TBLPROPERTIES` and `SHOW CREATE TABLE` over a declared catalog's views.
    pub(super) async fn declared_view_show(
        &self,
        kind: &ShowKind,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let env = self.query_env();
        match kind {
            ShowKind::Views {
                namespace, pattern, ..
            } => {
                self.show_declared_views(namespace.as_ref(), pattern.as_ref(), &env)
                    .await
            }
            ShowKind::TblProperties { name, key, .. } => {
                let Some(view) = self.declared_view(name, Privilege::Browse, &env).await? else {
                    return Ok(None);
                };
                let shown = shown_properties(&view);
                let rows = match key {
                    None => shown
                        .into_iter()
                        .map(|(k, v)| vec![s(k), s(redact(k, v))])
                        .collect(),
                    Some(key) => {
                        let value = shown.iter().find(|(k, _)| k == key).map_or_else(
                            || {
                                format!(
                                    "View {} does not have property: {key}",
                                    self.shown_name(&view.ident)
                                )
                            },
                            |(k, v)| redact(k, v).to_owned(),
                        );
                        vec![vec![s(key), s(value)]]
                    }
                };
                Ok(Some(
                    self.ordered_frame(cols::SHOW_TBLPROPERTIES, &[], rows)
                        .await?,
                ))
            }
            ShowKind::CreateTable { name, serde, .. } => {
                let Some(view) = self.declared_view(name, Privilege::Browse, &env).await? else {
                    return Ok(None);
                };
                if *serde {
                    return Err(unsupported(
                        "SHOW CREATE TABLE AS SERDE of a catalog's view",
                    ));
                }
                let row = vec![s(self.create_view_text(&view)?)];
                Ok(Some(
                    self.ordered_frame(cols::SHOW_CREATE_TABLE, &[], vec![row])
                        .await?,
                ))
            }
            _ => Ok(None),
        }
    }

    /// `DESCRIBE [EXTENDED] view [column]`.
    pub(super) async fn declared_view_describe(
        &self,
        name: &DdlName,
        mode: Option<&DescribeMode>,
        partitioned: bool,
        column: &[ColumnName],
        as_json: bool,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let privilege = if mode.is_some() || partitioned {
            Privilege::Select
        } else {
            Privilege::Browse
        };
        let Some(view) = self.declared_view(name, privilege, env).await? else {
            return Ok(None);
        };
        if partitioned {
            return Err(unsupported("DESCRIBE ... PARTITION of a catalog's view"));
        }
        if as_json {
            return Err(unsupported("DESCRIBE ... AS JSON of a catalog's view"));
        }
        if !column.is_empty() {
            // Spark finds no column of such a view, one it has included.
            let parts: Vec<String> = column.iter().map(ColumnName::error_label).collect();
            return Err(UnresolvedColumnWithoutSuggestion {
                object_name: quote_parts(&parts),
            }
            .into());
        }
        let mut rows: Vec<Vec<Cell>> = view
            .columns
            .iter()
            .map(|c| {
                let comment = view.column_comments.get(&c.name);
                vec![
                    s(&c.name),
                    s(c.data_type.catalog_string()),
                    s(comment.map_or("", String::as_str)),
                ]
            })
            .collect();
        if mode.is_some() {
            let namespace = std::iter::once(&view.ident.catalog)
                .chain(&view.ident.namespace)
                .cloned()
                .collect::<Vec<_>>();
            let output = property(&view, "spark.query-column-names")
                .split(',')
                .collect::<Vec<_>>()
                .join(", ");
            let details = [
                ("", String::new()),
                ("# Detailed View Information", String::new()),
                ("Comment", property(&view, "comment").to_owned()),
                ("View Catalog and Namespace", self.shown_parts(&namespace)),
                ("View Query Output Columns", format!("[{output}]")),
                (
                    "View Properties",
                    format!("[{}]", property_literals(&view).join(", ")),
                ),
                (
                    "Created By",
                    property(&view, "create_engine_version").to_owned(),
                ),
            ];
            rows.extend(details.into_iter().map(|(k, v)| vec![s(k), s(v), s("")]));
        }
        Ok(Some(
            self.ordered_frame(cols::DESCRIBE_TABLE, &[], rows).await?,
        ))
    }

    /// `SHOW VIEWS [IN namespace] [LIKE pattern]` where the namespace is a declared catalog's: its
    /// views the principal may see, then the session's temporary views.
    async fn show_declared_views(
        &self,
        namespace: Option<&DdlName>,
        pattern: Option<&ShowPattern>,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some((catalog, namespace)) = self.declared_namespace_of(namespace, env)? else {
            return Ok(None);
        };
        let Some(found) = self.declared_view_catalogs(false).catalog(&catalog) else {
            return Ok(None);
        };
        let Some(views) = found.as_view_catalog() else {
            return Ok(None);
        };
        let full: Vec<String> = std::iter::once(catalog.clone())
            .chain(namespace.iter().cloned())
            .collect();
        // A namespace the principal may not see reads as a missing one.
        let listed =
            if namespace.is_empty() || !self.may_list(&Securable::Namespace(full.clone())).await {
                None
            } else {
                views.list_views(&namespace).await?
            };
        let Some(mut names) = listed else {
            return Err(SchemaNotFound {
                schema_name: quote_parts(&full),
            }
            .into());
        };
        names.sort_unstable();
        let shown = self.shown_parts(&namespace);
        let mut rows: Vec<Vec<Cell>> = Vec::new();
        for name in names.into_iter().filter(|n| keep(pattern, n)) {
            let id = TableIdent {
                catalog: catalog.clone(),
                namespace: namespace.clone(),
                name: name.clone(),
            };
            if self.may_list(&Securable::View(id)).await {
                rows.push(vec![s(&shown), s(name), s("false")]);
            }
        }
        rows.extend(
            self.temp_view_names(pattern)
                .into_iter()
                .map(|n| vec![s(""), s(n), s("true")]),
        );
        Ok(Some(
            self.ordered_frame(cols::SHOW_VIEWS, &["isTemporary"], rows)
                .await?,
        ))
    }

    /// The declared catalog (canonical name) and namespace a `SHOW ... [IN name]` names: `cat`,
    /// `cat.db`, or `db` and no name at all under a declared current catalog.
    fn declared_namespace_of(
        &self,
        name: Option<&DdlName>,
        env: &QueryEnv,
    ) -> Result<Option<(String, Vec<String>)>, KrishivError> {
        let parts = match name {
            Some(n) => crate::access::ddl_parts(n, env)?,
            None => Vec::new(),
        };
        let declared = self.declared_catalogs();
        if let [first, rest @ ..] = parts.as_slice() {
            if first.eq_ignore_ascii_case(CATALOG) {
                return Ok(None);
            }
            if let Some(catalog) = declared.canonical(first) {
                return Ok(Some((catalog, rest.to_vec())));
            }
            if self.is_catalog_name(first)
                || first.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
            {
                return Ok(None);
            }
        }
        let catalogs = &env.analysis.catalogs;
        let Some(catalog) = declared.canonical(catalogs.current_catalog()) else {
            return Ok(None);
        };
        let namespace = if name.is_some() {
            parts
        } else {
            catalogs.current_namespace().to_vec()
        };
        Ok(Some((catalog, namespace)))
    }

    /// The `CREATE VIEW` statement of `view`.
    fn create_view_text(&self, view: &StoredView) -> Result<String, KrishivError> {
        let name = self.shown_name(&view.ident);
        let Some(text) = view.text() else {
            return Err(InternalError {
                message: format!("Cannot load SQL for view {name}"),
            }
            .into());
        };
        let rule = self.state.profile.name_rule();
        let columns: Vec<String> = view
            .columns
            .iter()
            .map(|c| {
                let column = quote_if_needed(&c.name, rule);
                match view.column_comments.get(&c.name) {
                    Some(comment) => format!("  {column} COMMENT {}", sql_literal(comment)),
                    None => format!("  {column}"),
                }
            })
            .collect();
        let mut out = format!("CREATE VIEW {name} (\n{})\n", columns.join(",\n"));
        if let Some(comment) = view.properties.get("comment") {
            out.push_str(&format!("COMMENT {}\n", sql_literal(comment)));
        }
        let properties: Vec<String> = property_literals(view)
            .into_iter()
            .map(|p| format!("  {p}"))
            .collect();
        out.push_str(&format!(
            "TBLPROPERTIES (\n{})\nAS\n{}\n",
            properties.join(",\n"),
            text.sql
        ));
        Ok(out)
    }

    /// `id` as the statements print it: `cat.db.v`, quoting only the parts that need it.
    fn shown_name(&self, id: &TableIdent) -> String {
        let parts: Vec<String> = std::iter::once(&id.catalog)
            .chain(&id.namespace)
            .chain([&id.name])
            .cloned()
            .collect();
        self.shown_parts(&parts)
    }

    fn shown_parts(&self, parts: &[String]) -> String {
        let rule = self.state.profile.name_rule();
        parts
            .iter()
            .map(|p| quote_if_needed(p, rule))
            .collect::<Vec<_>>()
            .join(".")
    }
}
