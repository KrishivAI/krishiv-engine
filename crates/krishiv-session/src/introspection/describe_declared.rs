// SPDX-License-Identifier: Apache-2.0
//! `DESCRIBE [TABLE] [EXTENDED]` of a table in a declared Iceberg catalog: what a dbt incremental
//! model or snapshot reads before it writes (the columns, and `Provider: iceberg`).
//!
//! Only catalogs that hold Iceberg tables and nothing else answer (`iceberg-rest`, `sqlite`); every
//! other catalog keeps its refusal. The extended part lists the name and the provider only: no
//! partitioning, location or properties yet.

use krishiv_common::error::{KrishivError, TableOrViewNotFound};
use krishiv_common::names::quote_parts;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{
    NameForm, Privilege, Securable, TableIdent, TableKind, authorize_quietly,
};
use krishiv_sql::ast::DdlName;

use super::s;
use crate::access::ddl_parts;
use crate::analyze::command_schema as cols;
use crate::catalog::{GLOBAL_NAMESPACE, global_key};
use crate::catalog_decl::CatalogType;
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};

/// What a declared catalog says of a name as a table.
pub(super) enum TableDescribe {
    /// The statement's answer.
    Done(Result<DataFrame, KrishivError>),
    /// The catalog holds no table of the name: the view of that name answers, if there is one.
    Missing(KrishivError),
}

impl Session {
    /// Whether `name` is a temporary view written with its qualifier (`session.v`,
    /// `global_temp.v`), which no catalog answers for. A bare temporary name is never read as a
    /// catalog's.
    pub(super) fn describes_temp_view(
        &self,
        name: &DdlName,
        env: &QueryEnv,
    ) -> Result<bool, KrishivError> {
        let parts = ddl_parts(name, env)?;
        let global = matches!(parts.as_slice(), [namespace, view]
            if namespace.eq_ignore_ascii_case(GLOBAL_NAMESPACE)
                && self
                    .state
                    .catalog
                    .exists(&global_key(view), env.analysis.conf.case_sensitive));
        Ok(global || self.session_view_target(&parts, env)?.is_some())
    }

    /// The answer for `parts` (canonical catalog first), or `None` when this is not a name a
    /// declared Iceberg catalog describes as a table, so the caller's own path (and refusal)
    /// applies.
    pub(super) async fn describe_declared_table(
        &self,
        parts: &[String],
        extended: bool,
        env: &QueryEnv,
    ) -> Option<TableDescribe> {
        let [catalog, namespace @ .., name] = parts else {
            return None;
        };
        let declared = self.declared_catalogs();
        if !matches!(
            declared.kind(catalog),
            Some(CatalogType::IcebergRest | CatalogType::Sqlite)
        ) {
            return None;
        }
        let built = declared.catalog(catalog)?;
        let id = TableIdent {
            catalog: catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        };
        // The rights a table of the session catalog asks for.
        let privilege = if extended {
            Privilege::Select
        } else {
            Privilege::Browse
        };
        let written = Securable::Table(id.clone());
        // `t.branch_b` selects a branch of `t`, whose rights the analyzer asks for; it may also
        // be a table of the namespace `t`, which only the catalog knows. The catalog is asked
        // when the principal may see one of the two, never before.
        let base = built.base_table(&id).map(Securable::Table);
        let may = async |on: &Securable| {
            authorize_quietly(&*self.state.policy, &self.state.principal, on, privilege)
                .await
                .is_ok()
        };
        let (may_base, may_written) = match &base {
            Some(base) => (may(base).await, may(&written).await),
            None => (false, false),
        };
        if (base.is_none() || (!may_base && !may_written))
            && let Err(e) = self.authorize_shown(&written, privilege).await
        {
            return Some(TableDescribe::Done(Err(e)));
        }
        let form = NameForm {
            case_sensitive: env.analysis.conf.case_sensitive,
            qualified: true,
            temporary_only: false,
        };
        let missing = || {
            TableOrViewNotFound {
                relation_name: quote_parts(parts),
                search_path: self.search_path(),
            }
            .into()
        };
        let meta = match built.load_table(&id, TableRead::Current, form).await {
            Ok(Some(meta)) => meta,
            Ok(None) => {
                // With a base the name may stand for either object: the one asked for is the
                // one the principal may not see, so the answer tells nothing of it.
                if let Some(base) = &base {
                    let on = if may_base { &written } else { base };
                    if let Err(e) = self.authorize_shown(on, privilege).await {
                        return Some(TableDescribe::Done(Err(e)));
                    }
                }
                return Some(TableDescribe::Missing(missing()));
            }
            Err(e) => {
                // The failure (an unknown branch) is shown to who may see the base table only.
                if let Some(base) = &base
                    && !may_base
                    && let Err(denied) = self.authorize_shown(base, privilege).await
                {
                    return Some(TableDescribe::Done(Err(denied)));
                }
                return Some(TableDescribe::Done(Err(e)));
            }
        };
        if base.is_some()
            && let Err(e) = self
                .authorize_shown(&Securable::Table(meta.ident.clone()), privilege)
                .await
        {
            return Some(TableDescribe::Done(Err(e)));
        }
        if meta.kind != TableKind::Table {
            return None;
        }
        let mut rows: Vec<Vec<Option<String>>> = meta
            .columns
            .iter()
            .map(|c| {
                vec![
                    s(&c.name),
                    s(c.char_varchar
                        .clone()
                        .unwrap_or_else(|| c.data_type.catalog_string())),
                    meta.column_comments.get(&c.name).cloned(),
                ]
            })
            .collect();
        if extended {
            rows.push(vec![s(""), s(""), s("")]);
            rows.push(vec![s("# Detailed Table Information"), s(""), s("")]);
            rows.push(vec![s("Name"), s(parts.join(".")), s("")]);
            rows.push(vec![s("Provider"), s("iceberg"), s("")]);
        }
        Some(TableDescribe::Done(
            self.ordered_frame(cols::DESCRIBE_TABLE, &[], rows).await,
        ))
    }
}
