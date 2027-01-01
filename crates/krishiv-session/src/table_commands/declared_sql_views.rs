// SPDX-License-Identifier: Apache-2.0
//! `CREATE VIEW` and `ALTER VIEW` of a view a declared catalog stores itself (an Iceberg view).
//!
//! Every function answers `None` for a name that is not a declared catalog's: the session's own
//! statement runs. Reserved properties and refusals follow Iceberg 1.12's Spark extensions.

use std::collections::BTreeMap;

use krishiv_common::error::{
    CreateViewWithIfNotExistsAndReplace, KrishivError, KrishivIcebergViewUnsupported,
    RecursiveView, TableOrViewNotFound, UnsupportedFeatureCatalogOperation,
    UnsupportedFeatureSetTableProperty, ViewAlreadyExists,
};
use krishiv_common::names::quote_parts;
use krishiv_plan::analyzer::views::ViewExpansion;
use krishiv_plan::analyzer::{
    Catalog, NameForm, TableColumn, TableIdent, ViewCatalog, ViewDraft, ViewText,
};
use krishiv_sql::ast::{AlterView, AlterViewAction, CreatePermanentView, Query, Span, SqlSecurity};

use super::declared_ddl::{ident, refused};
use super::view_query::ViewQuery;
use super::{options_of, unsupported};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// The property Iceberg keeps a view's query column names in.
const QUERY_COLUMNS: &str = "spark.query-column-names";

/// The view's name as Spark's errors about an existing or a missing view write it: no catalog.
/// The view half of `catalog` for a statement that writes. A probe of a lazy catalog does not
/// build it, so this builds it and asks again.
pub(super) fn stored_views(catalog: &dyn Catalog) -> Option<&dyn ViewCatalog> {
    catalog.as_sql_views()?.writes_views();
    catalog.as_sql_views()
}

fn short_name(id: &TableIdent) -> String {
    let mut parts = id.namespace.clone();
    parts.push(id.name.clone());
    quote_parts(&parts)
}

/// The view's name with its catalog.
fn full_name(id: &TableIdent) -> String {
    quote_parts(&full_parts(id))
}

fn full_parts(id: &TableIdent) -> Vec<String> {
    let mut parts = vec![id.catalog.clone()];
    parts.extend(id.namespace.iter().cloned());
    parts.push(id.name.clone());
    parts
}

/// A change of the view this catalog's format or Iceberg's rules refuse.
fn refusal(id: &TableIdent, message: impl Into<String>) -> KrishivError {
    KrishivIcebergViewUnsupported {
        view: full_name(id),
        message: message.into(),
    }
    .into()
}

/// `error`, with an existing view or table named as Spark names it.
fn taken(error: KrishivError, id: &TableIdent) -> KrishivError {
    if already_exists(&error) {
        ViewAlreadyExists {
            relation_name: short_name(id),
        }
        .into()
    } else {
        error
    }
}

fn already_exists(error: &KrishivError) -> bool {
    error.error_class().name() == "VIEW_ALREADY_EXISTS"
}

/// The refusal of `SET` / `UNSET TBLPROPERTIES` of a key a clause sets, if `key` is one.
fn clause_property(key: &str) -> Option<KrishivError> {
    let clause = match key {
        "provider" => "USING",
        "location" => "LOCATION",
        _ => return None,
    };
    Some(
        UnsupportedFeatureSetTableProperty {
            property: key.to_owned(),
            msg: format!("please use the {clause} clause to specify it"),
        }
        .into(),
    )
}

/// Refuses a replacement whose query reads the view it replaces.
fn check_cycle(id: &TableIdent, views: &[ViewExpansion]) -> Result<(), KrishivError> {
    let target = full_parts(id);
    let Some(at) = views.iter().position(|view| view.name == target) else {
        return Ok(());
    };
    // Expansions keep no parent, so a longer cycle shows its first view only.
    let name = full_name(id);
    let mut path = vec![name.clone()];
    if at > 0 {
        path.extend(views.first().map(|view| quote_parts(&view.name)));
    }
    path.push(name.clone());
    Err(RecursiveView {
        view_ident: name,
        new_path: path.join(" -> "),
    }
    .into())
}

/// The view a `CREATE VIEW` over `query` writes.
fn draft_of(
    id: &TableIdent,
    v: &CreatePermanentView,
    query: ViewQuery,
    text: String,
    original: &str,
    env: &QueryEnv,
) -> Result<ViewDraft, KrishivError> {
    let mut comments = BTreeMap::new();
    let columns = query
        .columns
        .into_iter()
        .map(|column| {
            if let Some(comment) = column.comment {
                comments.insert(column.name.clone(), comment);
            }
            let mut out = TableColumn::new(column.name, column.data_type, column.nullable);
            out.char_varchar = column.char_varchar;
            out
        })
        .collect();
    let mut draft = ViewDraft::new(
        columns,
        ViewText {
            sql: text,
            dialect: "spark".to_owned(),
        },
    );
    draft.column_comments = comments;
    let current = env.analysis.catalogs.current_catalog();
    draft.default_catalog = (current != id.catalog).then(|| current.to_owned());
    draft.default_namespace = env.analysis.catalogs.current_namespace().to_vec();

    let mut properties = options_of(&v.tblproperties, original);
    if let Some(format) = properties.get("provider") {
        return Err(refusal(
            id,
            format!("Unsupported format in USING: {format}"),
        ));
    }
    draft.location = properties.remove("location");
    if let Some(comment) = &v.comment {
        properties.insert("comment".to_owned(), comment.clone());
    }
    properties.insert(QUERY_COLUMNS.to_owned(), query.query_columns.join(","));
    let version = env!("CARGO_PKG_VERSION");
    let engine = format!("Krishiv {version}");
    properties.insert("engine_version".to_owned(), engine.clone());
    draft.properties = properties;
    draft.create_properties = BTreeMap::from([("create_engine_version".to_owned(), engine)]);
    draft.summary = BTreeMap::from([
        ("engine-name".to_owned(), "krishiv".to_owned()),
        ("engine-version".to_owned(), version.to_owned()),
    ]);
    Ok(draft)
}

impl Session {
    /// `CREATE [OR REPLACE] VIEW` in a declared catalog; `None` when the name is not one's.
    pub(super) async fn declared_create_view(
        &self,
        v: &CreatePermanentView,
        query: &Query,
        original: &str,
        (ids, written): (&[Span], &[String]),
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        let Some(id) = self
            .declared_write_parts(&v.name, env)?
            .and_then(|parts| ident(&parts))
        else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_view_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        let Some(views) = stored_views(&*catalog) else {
            return Err(unsupported(&format!(
                "CREATE VIEW in the catalog `{}` (it stores no views)",
                id.catalog
            )));
        };
        if !views.writes_views() {
            return Err(refused(&id.catalog, "CREATE VIEW"));
        }
        if v.or_replace && v.if_not_exists {
            return Err(CreateViewWithIfNotExistsAndReplace {
                view_name: short_name(&id),
            }
            .into());
        }
        // The format has no place for either, so a reader would not honour them.
        if v.security == Some(SqlSecurity::Definer) {
            return Err(refusal(&id, "SQL SECURITY DEFINER cannot be stored"));
        }
        if v.collation.is_some() {
            return Err(refusal(&id, "DEFAULT COLLATION cannot be stored"));
        }
        let analyzed = self
            .view_query(&full_name(&id), &v.columns, query, original, ids, env)
            .await?;
        if v.or_replace {
            check_cycle(&id, &analyzed.views)?;
        }
        let text = crate::identifier_clause::written_within(original, ids, written, query.span);
        let draft = draft_of(&id, v, analyzed, text, original, env)?;
        let done = if v.or_replace {
            views.replace_view(&id, &draft).await
        } else {
            views.create_view(&id, &draft).await
        };
        match done {
            Err(error) if v.if_not_exists && already_exists(&error) => {}
            Err(error) if !v.or_replace => return Err(taken(error, &id)),
            other => other?,
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// `ALTER VIEW` in a declared catalog; `None` when the name is not one's.
    pub(super) async fn declared_alter_view(
        &self,
        a: &AlterView,
        original: &str,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        // A global temporary view belongs to the session, whatever catalog is current.
        let parts = crate::access::ddl_parts(&a.name, env)?;
        if let [first, _] = parts.as_slice()
            && first.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
        {
            return Ok(None);
        }
        let Some(id) = self
            .declared_parts(parts, env)
            .and_then(|parts| ident(&parts))
        else {
            return Ok(None);
        };
        let Some(catalog) = self.declared_view_catalogs().catalog(&id.catalog) else {
            return Ok(None);
        };
        let no_views = || {
            KrishivError::from(UnsupportedFeatureCatalogOperation {
                catalog_name: quote_parts(std::slice::from_ref(&id.catalog)),
                operation: "views".to_owned(),
            })
        };
        let views = stored_views(&*catalog).ok_or_else(no_views)?;
        if !views.writes_views() {
            return Err(refused(&id.catalog, "ALTER VIEW"));
        }
        match &a.action {
            // Spark says that a view is missing before Iceberg refuses the change.
            AlterViewAction::SetQuery { .. } | AlterViewAction::SetSchemaBinding(_)
                if views.load_view(&id, name_form(env)).await?.is_none() =>
            {
                return Err(no_views());
            }
            AlterViewAction::SetQuery { .. } => {
                return Err(refusal(
                    &id,
                    format!(
                        "ALTER VIEW {} AS is not supported. Use CREATE OR REPLACE VIEW instead",
                        full_name(&id)
                    ),
                ));
            }
            AlterViewAction::SetSchemaBinding(_) => {
                return Err(refusal(&id, "ALTER VIEW WITH SCHEMA is not supported"));
            }
            AlterViewAction::SetTblProperties(options) => {
                let set = options_of(options, original);
                for key in set.keys() {
                    if let Some(error) = clause_property(key) {
                        return Err(error);
                    }
                    if key == "format-version" || key == QUERY_COLUMNS {
                        return Err(refusal(
                            &id,
                            format!("Cannot set reserved property: '{key}'"),
                        ));
                    }
                }
                if !views.alter_view_properties(&id, &set, &[]).await? {
                    // Iceberg's rule leaves a missing view to Spark, which says this.
                    return Err(no_views());
                }
            }
            AlterViewAction::UnsetTblProperties {
                if_exists, keys, ..
            } => {
                let keys: Vec<String> = options_of(keys, original).into_keys().collect();
                self.check_unset(views, &id, &keys, *if_exists, env)
                    .await?
                    .ok_or_else(no_views)?;
                if !views
                    .alter_view_properties(&id, &BTreeMap::new(), &keys)
                    .await?
                {
                    return Err(no_views());
                }
            }
            AlterViewAction::RenameTo { name, .. } => {
                let to = self
                    .declared_write_parts(name, env)?
                    .and_then(|parts| ident(&parts));
                let to = match to {
                    Some(to) if to.catalog == id.catalog => to,
                    other => {
                        let target =
                            other.map_or_else(|| "spark_catalog".to_owned(), |to| to.catalog);
                        return Err(refusal(
                            &id,
                            format!(
                                "Cannot move view between catalogs: from={} and to={target}",
                                id.catalog
                            ),
                        ));
                    }
                };
                let renamed = views
                    .rename_view(&id, &to)
                    .await
                    .map_err(|error| taken(error, &to))?;
                if !renamed {
                    return Err(TableOrViewNotFound {
                        relation_name: full_name(&id),
                        search_path: self.search_path(),
                    }
                    .into());
                }
            }
            _ => return Err(unsupported("this ALTER VIEW")),
        }
        Ok(Some(self.empty_frame().await?))
    }

    /// Checks the keys of an `UNSET TBLPROPERTIES`; `None` when there is no such view.
    async fn check_unset(
        &self,
        views: &dyn ViewCatalog,
        id: &TableIdent,
        keys: &[String],
        if_exists: bool,
        env: &QueryEnv,
    ) -> Result<Option<()>, KrishivError> {
        for key in keys {
            if let Some(error) = clause_property(key) {
                return Err(error);
            }
            if key == "format-version" {
                return Err(refusal(
                    id,
                    "Cannot unset reserved property: 'format-version'",
                ));
            }
        }
        let Some(stored) = views.load_view(id, name_form(env)).await? else {
            return Ok(None);
        };
        // The query column names are the writer's: a reader sees no such property to remove.
        let missing = keys.iter().find(|key| {
            key.as_str() == QUERY_COLUMNS
                || (!if_exists && !stored.properties.contains_key(key.as_str()))
        });
        match missing {
            Some(key) => Err(refusal(
                id,
                format!("Cannot remove property that is not set: '{key}'"),
            )),
            None => Ok(Some(())),
        }
    }
}

/// How an `ALTER VIEW` names its view.
fn name_form(env: &QueryEnv) -> NameForm {
    NameForm {
        case_sensitive: env.analysis.conf.case_sensitive,
        qualified: true,
        temporary_only: false,
    }
}

#[cfg(test)]
mod tests {
    use super::clause_property;

    #[test]
    fn a_property_a_clause_sets_names_that_clause() {
        for (key, clause) in [("provider", "USING"), ("location", "LOCATION")] {
            let e = clause_property(key).unwrap();
            assert_eq!(
                e.error_class().name(),
                "UNSUPPORTED_FEATURE.SET_TABLE_PROPERTY"
            );
            let text = format!("please use the {clause} clause to specify it");
            assert!(e.to_string().contains(&text), "{e}");
        }
        assert!(clause_property("comment").is_none());
    }
}
