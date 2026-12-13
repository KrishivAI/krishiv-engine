// SPDX-License-Identifier: Apache-2.0
//! `UNDROP TABLE|SCHEMA|CATALOG` and `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` (Databricks SQL).
//!
//! The statements parse and are authorized like any other. A catalog that keeps dropped objects
//! (`Catalog::as_soft_delete`, Krishiv Platform's) lists and restores them; every other catalog
//! answers `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED` naming the catalog the name resolves to.

use std::sync::Arc;

use krishiv_common::error::{
    KrishivCatalogSoftDeleteUnsupported, KrishivError, TableOrViewNotFound,
};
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
    CommandColumn::nullable("dropped_by"),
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
    statement: &str,
    listing: bool,
) -> Result<(String, Vec<String>), KrishivError> {
    let catalogs = &*env.analysis.catalogs;
    match kind {
        DroppedKind::Table => {
            let ident = table_ident(catalogs, parts).ok_or_else(empty_name)?;
            reserved(&ident.namespace, parts, statement, false)?;
            let mut below = ident.namespace;
            below.push(ident.name);
            Ok((ident.catalog, below))
        }
        DroppedKind::Schema => {
            let mut full = namespace_parts(catalogs, parts).into_iter();
            let catalog = full.next().ok_or_else(empty_name)?;
            let below: Vec<String> = full.collect();
            reserved(&below, parts, statement, listing)?;
            Ok((catalog, below))
        }
        DroppedKind::Catalog => Ok((catalogs.current_catalog().to_owned(), parts.to_vec())),
    }
}

/// `global_temp` and `system` are not the catalog this name resolves to: the access check reads
/// `global_temp` as the session catalog's registry and `system` as the system catalog, which
/// hold no dropped objects. Refused here, so the check and the listing cannot name different places.
/// The `system` rule is the access check of `SHOW TABLES DROPPED IN` alone (`listing`): `UNDROP`'s
/// checks read a last part `system` as a plain name.
fn reserved(
    namespace: &[String],
    written: &[String],
    statement: &str,
    listing: bool,
) -> Result<(), KrishivError> {
    let global_temp = namespace
        .first()
        .is_some_and(|n| n.eq_ignore_ascii_case(crate::access::GLOBAL_TEMP));
    let system = listing
        && written.last().is_some_and(|n| crate::system::is_system(n))
        && (written.len() == 1
            || (written.len() == 2 && written[0].eq_ignore_ascii_case(crate::catalog::CATALOG)));
    if global_temp || system {
        let name = if global_temp {
            crate::catalog::CATALOG
        } else {
            crate::system::SYSTEM
        };
        return Err(refusal(statement.to_owned(), name.to_owned()));
    }
    Ok(())
}

fn empty_name() -> KrishivError {
    KrishivCatalogSoftDeleteUnsupported {
        statement: "UNDROP".to_owned(),
        catalog: String::new(),
    }
    .into()
}

/// The id names nothing dropped in the scope the statement was authorized for.
fn not_listed(id: &Option<String>, catalog: &str, scope: &[String]) -> KrishivError {
    let mut parts = vec![catalog.to_owned()];
    parts.extend(scope.iter().cloned());
    parts.push(id.clone().unwrap_or_default());
    TableOrViewNotFound {
        relation_name: parts
            .iter()
            .map(|p| krishiv_common::names::to_sql_id(p).unwrap_or_else(|_| p.clone()))
            .collect::<Vec<_>>()
            .join("."),
        search_path: String::new(),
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

/// UTC microseconds as decimal seconds (`1733000000.123456`, `-1.500000`), cast to a timestamp by the frame.
fn seconds(micros: i64) -> String {
    let sign = if micros < 0 { "-" } else { "" };
    let magnitude = micros.unsigned_abs();
    format!(
        "{sign}{}.{:06}",
        magnitude / 1_000_000,
        magnitude % 1_000_000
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
    ///
    /// `env` is the one the statement was authorized under: a concurrent `USE` changes the session's
    /// position, never what this statement resolves or restores into.
    pub(crate) async fn exec_undrop(
        &self,
        u: &Undrop,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let statement = format!("UNDROP {}", u.kind.keyword());
        let parts = match &u.name {
            Some(name) => crate::access::ddl_parts(name, env)?,
            None => Vec::new(),
        };
        // `WITH ID` alone names no object: the current catalog restores it by id.
        let (catalog, name) = if parts.is_empty() {
            (
                env.analysis.catalogs.current_catalog().to_owned(),
                Vec::new(),
            )
        } else {
            split(&parts, u.kind, env, &statement, false)?
        };
        let found = soft_delete(env, &catalog, &statement)?;
        if let Some(sd) = found.as_soft_delete() {
            // A catalog that restores by id may restore into a parent other than the one the
            // statement was authorized for (`CREATE` on the named parent, the current namespace
            // or, for a schema by id alone, the current catalog). Restore only an id the
            // authorized parent lists directly: a table of that exact namespace, a schema of the
            // catalog.
            if let Some(id) = u.id.as_deref() {
                let (scope, depth) = match (u.kind, name.split_last()) {
                    (DroppedKind::Table | DroppedKind::Schema, Some((_, parent))) => {
                        (parent.to_vec(), name.len())
                    }
                    (DroppedKind::Table, None) => {
                        let ns = env.analysis.catalogs.current_namespace().to_vec();
                        let depth = ns.len() + 1;
                        (ns, depth)
                    }
                    (DroppedKind::Schema, None) | (DroppedKind::Catalog, _) => (Vec::new(), 0),
                };
                let listed = sd.list_dropped(kind_of(u.kind), &scope).await?;
                let direct = |o: &&DroppedObject| match u.kind {
                    DroppedKind::Table => {
                        o.name.len() == depth
                            && o.name
                                .iter()
                                .zip(&scope)
                                .all(|(a, b)| a.eq_ignore_ascii_case(b))
                            && (name.is_empty()
                                || o.name.last().is_some_and(|n| {
                                    name.last().is_some_and(|m| n.eq_ignore_ascii_case(m))
                                }))
                    }
                    DroppedKind::Schema if !name.is_empty() => {
                        o.name.len() == depth
                            && o.name
                                .iter()
                                .zip(&name)
                                .all(|(a, b)| a.eq_ignore_ascii_case(b))
                    }
                    // An id alone for a schema was authorized on the catalog: only a schema directly
                    // below it, never a nested one (`UNDROP SCHEMA a.b` asks `CREATE` on `a`).
                    DroppedKind::Schema => o.name.len() == 1,
                    DroppedKind::Catalog => true,
                };
                if !listed.iter().filter(direct).any(|o| o.id == id) {
                    return Err(not_listed(&u.id, &catalog, &scope));
                }
            }
            sd.undrop(kind_of(u.kind), &name, u.id.as_deref()).await?;
        }
        self.empty_frame().await
    }

    /// `SHOW .. DROPPED`.
    pub(crate) async fn exec_show_dropped(
        &self,
        s: &ShowDropped,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let statement = format!("SHOW {}S DROPPED", s.kind.keyword());
        let (catalog, scope) = match (&s.scope, s.kind) {
            // `IN schema`: resolved as a namespace name; without it the current schema.
            (Some(scope), DroppedKind::Table) => {
                let parts = crate::access::ddl_parts(scope, env)?;
                split(&parts, DroppedKind::Schema, env, &statement, true)?
            }
            (None, DroppedKind::Table) => (
                env.analysis.catalogs.current_catalog().to_owned(),
                env.analysis.catalogs.current_namespace().to_vec(),
            ),
            // `IN catalog` of schemas.
            (Some(scope), _) => {
                let parts = crate::access::ddl_parts(scope, env)?;
                // Only a catalog's own name: a longer name was authorized as a namespace, and
                // listing another catalog's schemas under it would read what it did not cover.
                let name = match parts.as_slice() {
                    [only] => only.clone(),
                    _ => parts.join("."),
                };
                if parts.len() != 1 || env.analysis.catalogs.catalog(&name).is_none() {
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
        let found = soft_delete(env, &catalog, &statement)?;
        let mut rows = Vec::new();
        if let Some(sd) = found.as_soft_delete() {
            let listed = sd.list_dropped(kind_of(s.kind), &scope).await?;
            // LIMIT before the rows are built: a discarded object is never formatted.
            let keep = s
                .limit
                .map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
            rows = listed.iter().take(keep).map(row).collect();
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

#[cfg(test)]
mod tests {
    use super::seconds;

    #[test]
    fn seconds_keep_the_sign_of_the_whole_value() {
        assert_eq!(seconds(1_733_000_000_123_456), "1733000000.123456");
        assert_eq!(seconds(0), "0.000000");
        assert_eq!(seconds(-1_500_000), "-1.500000");
        assert_eq!(seconds(-1), "-0.000001");
        assert_eq!(seconds(i64::MIN), "-9223372036854.775808");
    }
}
