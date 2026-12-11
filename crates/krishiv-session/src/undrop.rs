// SPDX-License-Identifier: Apache-2.0
//! `UNDROP TABLE|SCHEMA|CATALOG` and `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` (Databricks SQL).
//!
//! The statements parse and are authorized like any other. A catalog that keeps dropped objects
//! (`Catalog::as_soft_delete`, Krishiv Platform's) lists and restores them; every other catalog
//! answers `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog the name resolves to.

use std::sync::Arc;

use krishiv_common::error::{KrishivCatalogSoftDeleteUnsupported, KrishivError};
use krishiv_plan::analyzer::{Catalog, CatalogResolver, DroppedKind as Kind, DroppedObject};
use krishiv_sql::ast::{DroppedKind, ShowDropped, Undrop};

use crate::analyze::command_schema::CommandColumn;
use crate::catalog::QueryCatalogs;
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

/// The catalog a name of `kind` (`depth` parts when qualified up to the catalog) resolves to and
/// the name below it: the written parts after a leading catalog, else the current namespace and
/// the parts, in the current catalog.
fn split(parts: Vec<String>, kind: DroppedKind, env: &QueryCatalogs) -> (String, Vec<String>) {
    let depth = match kind {
        DroppedKind::Table => 3,
        DroppedKind::Schema => 2,
        DroppedKind::Catalog => 1,
    };
    if kind == DroppedKind::Catalog {
        return (parts.into_iter().next().unwrap_or_default(), Vec::new());
    }
    if parts.len() == depth {
        let mut it = parts.into_iter();
        let catalog = it.next().unwrap_or_default();
        return (catalog, it.collect());
    }
    let mut below = if kind == DroppedKind::Table && parts.len() == 1 {
        env.current_namespace().to_vec()
    } else {
        Vec::new()
    };
    below.extend(parts);
    (env.current_catalog().to_owned(), below)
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

/// UTC microseconds as `yyyy-MM-dd HH:mm:ss.SSSSSS` (days to a civil date by Hinnant's algorithm).
fn timestamp(micros: i64) -> String {
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let day_secs = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{frac:06}",
        day_secs / 3_600,
        day_secs % 3_600 / 60,
        day_secs % 60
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
        Some(timestamp(o.dropped_at_micros)),
        o.dropped_by.clone(),
    ]
}

impl Session {
    /// `UNDROP ..`.
    pub(crate) async fn exec_undrop(&self, u: &Undrop) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        let here = QueryCatalogs(Arc::clone(&env.catalog));
        let statement = format!("UNDROP {}", u.kind.keyword());
        let (catalog, name) = split(crate::access::ddl_parts(&u.name, &env)?, u.kind, &here);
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
        let here = QueryCatalogs(Arc::clone(&env.catalog));
        let statement = format!("SHOW {}S DROPPED", s.kind.keyword());
        // `IN schema` names `catalog.schema`, `IN catalog` a catalog.
        let (catalog, scope) = match &s.scope {
            Some(scope) => {
                let scope_kind = match s.kind {
                    DroppedKind::Table => DroppedKind::Schema,
                    _ => DroppedKind::Catalog,
                };
                split(crate::access::ddl_parts(scope, &env)?, scope_kind, &here)
            }
            None => (here.current_catalog().to_owned(), Vec::new()),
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
        self.ordered_frame(SHOW_DROPPED, &[], rows).await
    }
}
