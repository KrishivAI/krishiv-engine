// SPDX-License-Identifier: Apache-2.0
//! `UNDROP TABLE|SCHEMA|CATALOG` and `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` (Databricks SQL).
//!
//! The statements parse and are authorized like any other. A catalog that keeps dropped objects
//! (`Catalog::as_soft_delete`, Krishiv Platform's) lists and restores them; every other catalog
//! answers `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog the name resolves to.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogSoftDeleteUnsupported, KrishivError};
use krishiv_plan::analyzer::{
    Catalog, CatalogResolver, DroppedKind as Kind, DroppedObject, namespace_parts, table_ident,
};
use krishiv_sql::ast::{DroppedKind, ShowDropped, Undrop};

use krishiv_types::{DataType, DecimalType};

use crate::analyze::command_schema::CommandColumn;
use crate::catalog::QueryCatalogs;
use crate::functions::col;
use crate::session::QueryEnv;
use crate::{DataFrame, Session};

const SHOW_DROPPED: &[CommandColumn] = &[
    CommandColumn::new("id"),
    CommandColumn::new("name"),
    CommandColumn::new("kind"),
    CommandColumn::new("dropped_at"),
    CommandColumn::new("dropped_by"),
];

fn kind_of(kind: DroppedKind) -> Kind {
    match kind {
        DroppedKind::Table => Kind::Table,
        DroppedKind::Schema => Kind::Schema,
        DroppedKind::Catalog => Kind::Catalog,
    }
}

/// The catalog a name of `kind` resolves to and the name below it, resolved once by the rules the
/// access check uses (`table_ident`, `namespace_parts`: a first part that is a registered catalog
/// qualifies the name, whatever its length; else the current catalog, and for a one-part table the
/// current namespace). A catalog's own name is answered by the current catalog.
fn split(
    parts: &[String],
    kind: DroppedKind,
    env: &QueryEnv,
) -> Result<(String, Vec<String>), KrishivError> {
    let catalogs = &*env.analysis.catalogs;
    match kind {
        DroppedKind::Table => {
            let ident = table_ident(catalogs, parts).ok_or_else(empty_name)?;
            let mut below = ident.namespace;
            below.push(ident.name);
            Ok((ident.catalog, below))
        }
        DroppedKind::Schema => {
            let mut full = namespace_parts(catalogs, parts).into_iter();
            let catalog = full.next().ok_or_else(empty_name)?;
            Ok((catalog, full.collect()))
        }
        DroppedKind::Catalog => Ok((catalogs.current_catalog().to_owned(), parts.to_vec())),
    }
}

fn empty_name() -> KrishivError {
    KrishivCatalogSoftDeleteUnsupported {
        statement: "UNDROP".to_owned(),
        catalog: String::new(),
    }
    .into()
}

fn refusal(statement: String, catalog: String) -> KrishivError {
    KrishivCatalogSoftDeleteUnsupported { statement, catalog }.into()
}

/// The soft-delete half of `catalog`, or the refusal naming it.
fn soft_delete(
    env: &QueryEnv,
    catalog: &str,
    statement: &str,
) -> Result<Arc<dyn Catalog>, KrishivError> {
    QueryCatalogs(Arc::clone(&env.catalog))
        .catalog(catalog)
        .filter(|c| c.as_soft_delete().is_some())
        .ok_or_else(|| refusal(statement.to_owned(), catalog.to_owned()))
}

/// UTC microseconds as decimal seconds (`1733000000.123456`), cast to a timestamp by the frame.
fn seconds(micros: i64) -> String {
    format!(
        "{}.{:06}",
        micros.div_euclid(1_000_000),
        micros.rem_euclid(1_000_000)
    )
}

fn row(o: &DroppedObject) -> Vec<Option<String>> {
    let kind = match o.kind {
        Kind::Table => "TABLE",
        Kind::Schema => "SCHEMA",
        Kind::Catalog => "CATALOG",
    };
    vec![
        Some(o.id.clone()),
        Some(o.name.join(".")),
        Some(kind.to_owned()),
        Some(seconds(o.dropped_at_micros)),
        o.dropped_by.clone(),
    ]
}

impl Session {
    /// `UNDROP ..`.
    pub(crate) async fn exec_undrop(&self, u: &Undrop) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let statement = format!("UNDROP {}", u.kind.keyword());
        let parts = match &u.name {
            Some(name) => crate::access::ddl_parts(name, &env)?,
            None => Vec::new(),
        };
        // `WITH ID` alone names no object: the current catalog restores it by id.
        let (catalog, name) = if parts.is_empty() {
            (
                env.analysis.catalogs.current_catalog().to_owned(),
                Vec::new(),
            )
        } else {
            split(&parts, u.kind, &env)?
        };
        let found = soft_delete(&env, &catalog, &statement)?;
        if let Some(sd) = found.as_soft_delete() {
            sd.undrop(kind_of(u.kind), &name, u.id.as_deref()).await?;
        }
        self.empty_frame().await
    }

    /// `SHOW .. DROPPED`.
    pub(crate) async fn exec_show_dropped(
        &self,
        s: &ShowDropped,
    ) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let statement = format!("SHOW {}S DROPPED", s.kind.keyword());
        let (catalog, scope) = match (&s.scope, s.kind) {
            // `IN schema`: resolved as a namespace name; without it the current schema.
            (Some(scope), DroppedKind::Table) => {
                let parts = crate::access::ddl_parts(scope, &env)?;
                split(&parts, DroppedKind::Schema, &env)?
            }
            (None, DroppedKind::Table) => (
                env.analysis.catalogs.current_catalog().to_owned(),
                env.analysis.catalogs.current_namespace().to_vec(),
            ),
            // `IN catalog` of schemas.
            (Some(scope), _) => {
                let parts = crate::access::ddl_parts(scope, &env)?;
                let name = parts.last().cloned().unwrap_or_default();
                if env.analysis.catalogs.catalog(&name).is_none() {
                    return Err(krishiv_common::error::CatalogNotFound {
                        catalog_name: krishiv_common::names::to_sql_id(&name)?,
                        config: format!("\"spark.sql.catalog.{name}\""),
                    }
                    .into());
                }
                (name, Vec::new())
            }
            (None, _) => (
                env.analysis.catalogs.current_catalog().to_owned(),
                Vec::new(),
            ),
        };
        let found = soft_delete(&env, &catalog, &statement)?;
        let mut rows = Vec::new();
        if let Some(sd) = found.as_soft_delete() {
            rows = sd
                .list_dropped(kind_of(s.kind), &scope)
                .await?
                .iter()
                .map(row)
                .collect();
        }
        if let Some(limit) = s.limit {
            rows.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        }
        let frame = self.ordered_frame(SHOW_DROPPED, &[], rows).await?;
        // `dropped_at` is a timestamp, not text: seconds since the epoch cast through a decimal.
        let seconds = DecimalType::try_new(20, 6)?;
        let typed = frame.select(SHOW_DROPPED.iter().map(|c| {
            if c.name == "dropped_at" {
                col(c.name)
                    .cast(DataType::Decimal(seconds))
                    .cast(DataType::Timestamp)
                    .alias(c.name)
            } else {
                col(c.name)
            }
        }));
        typed.analyzed_in(self.query_env()).await?;
        Ok(typed)
    }
}
