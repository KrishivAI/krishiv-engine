// SPDX-License-Identifier: Apache-2.0
//! The table side of an AI index: which table a statement names, its `krishiv.ai-index`
//! property, and whether the folder that property names is really this table's index.
//!
//! The property is text that anyone who may alter the table could have written or copied, so its
//! location is used only when it is the one `CREATE AI INDEX` would have chosen for this table
//! ([`State::held`]). Any other pointer is foreign: the index is ignored and nothing below its
//! location is read or deleted.

use std::sync::Arc;

use arrow_array::{Array as _, RecordBatch, cast::AsArray as _};
use krishiv_common::error::{
    ErrorClass, KrishivAiIndexUnsupportedTable, KrishivError, TableOrViewNotFound,
};
use krishiv_plan::analyzer::{Privilege, Securable, TableIdent};
use krishiv_plan::procedure::{ProcedureContext, ProcedureValue};
use krishiv_sql::StatementClass;
use krishiv_sql::ast::DdlName;

use super::Result;
use super::manifest::{Folder, Pointer};
use crate::catalog_decl::CatalogStorage;
use crate::session::{QueryEnv, Session, internal};
#[cfg(feature = "delta")]
use crate::store::{CatalogStore as _, CatalogTable};

/// The table property that names the index.
#[cfg(feature = "delta")]
const PROPERTY: &str = "krishiv.ai-index";
/// The catalog's internal procedure (`krishiv-connectors-iceberg` `maintenance::ALTER_AI_INDEX`).
const ALTER_AI_INDEX: &str = "__alter_ai_index";
/// How the name of every index folder starts.
const PREFIX: &str = "__ai_index_";
/// The longest part of a folder's name that comes from the index's name.
const NAME_CHARS: usize = 64;

/// The table an index statement names.
pub(super) struct On {
    place: Place,
    /// Its quoted name, for SQL and errors.
    pub(super) shown: String,
    pub(super) id: TableIdent,
}

enum Place {
    /// A Delta table of the session catalog.
    #[cfg(feature = "delta")]
    Delta(Arc<CatalogTable>),
    /// A table of a declared catalog, by its name below the catalog.
    Declared { catalog: String, named: Vec<String> },
}

/// What to do with the property.
#[derive(Clone, Copy)]
pub(super) enum Op<'a> {
    Get,
    /// Writes it when the table has none.
    Set(&'a str),
    /// Removes it while it has this value.
    Remove(&'a str),
}

/// The property after an [`Op`]; the caller compares `value` to learn whether it was applied.
pub(super) struct State {
    /// The table's own id.
    pub(super) uuid: String,
    /// The folder index folders of this table go in.
    parent: String,
    pub(super) value: Option<String>,
}

/// Whose index the property names.
pub(super) enum Held {
    None,
    /// Not one made for this table: the property's text.
    Foreign(String),
    Ours(Pointer, String),
}

impl State {
    pub(super) fn held(&self) -> Held {
        let Some(text) = &self.value else {
            return Held::None;
        };
        match Pointer::parse(text) {
            Some(p)
                if p.table_uuid == self.uuid && is_below(&p.location, &self.parent, &p.name) =>
            {
                Held::Ours(p, text.clone())
            }
            _ => Held::Foreign(text.clone()),
        }
    }

    /// A folder for a new index.
    pub(super) fn new_location(&self, name: &str) -> String {
        let id = crate::session::job_uuid();
        format!("{}/{PREFIX}{}-{id}", self.parent, folder_name(name))
    }
}

/// `name` as part of a folder's name.
fn folder_name(name: &str) -> String {
    name.chars()
        .take(NAME_CHARS)
        .map(|c| match c {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '_' | '-' => c,
            _ => '_',
        })
        .collect()
}

/// Whether `location` is a folder [`State::new_location`] makes for `name` in `parent`.
fn is_below(location: &str, parent: &str, name: &str) -> bool {
    location
        .strip_prefix(parent)
        .and_then(|rest| rest.strip_prefix('/'))
        .and_then(|rest| rest.strip_prefix(PREFIX))
        .and_then(|rest| rest.strip_prefix(folder_name(name).as_str()))
        .and_then(|rest| rest.strip_prefix('-'))
        .is_some_and(|id| !id.is_empty() && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-'))
}

/// The folder a table's location is in; `None` when it is the root of its store.
fn parent_of(location: &str) -> Option<&str> {
    let trimmed = location.trim_end_matches('/');
    let below = trimmed.split_once("://").map_or(trimmed, |(_, rest)| rest);
    let (_, last) = below.rsplit_once('/')?;
    if matches!(last, "" | "." | "..") {
        return None;
    }
    trimmed.strip_suffix(last)?.strip_suffix('/')
}

pub(super) fn unsupported_table(index: &str, table: &str, kind: &str) -> KrishivError {
    KrishivAiIndexUnsupportedTable {
        index: crate::call::quote_all(&[index.to_owned()]),
        table: table.to_owned(),
        kind: kind.to_owned(),
    }
    .into()
}

impl On {
    /// A Delta table of the session catalog.
    #[cfg(feature = "delta")]
    pub(super) fn delta(table: Arc<CatalogTable>) -> Self {
        let parts = [table.namespace.clone(), table.name.clone()];
        Self {
            shown: crate::call::quote_all(&parts),
            id: TableIdent {
                catalog: crate::catalog::CATALOG.to_owned(),
                namespace: vec![table.namespace.clone()],
                name: table.name.clone(),
            },
            place: Place::Delta(table),
        }
    }

    /// The table `parts` (its catalog first) of a declared catalog.
    pub(super) fn declared(parts: &[String]) -> Result<Self> {
        let [catalog, named @ ..] = parts else {
            return Err(internal("an AI index statement without a table".to_owned()));
        };
        Ok(Self {
            shown: crate::call::quote_all(parts),
            id: crate::call::table_ident(catalog, &crate::call::quote_all(named))?,
            place: Place::Declared {
                catalog: catalog.clone(),
                named: named.to_vec(),
            },
        })
    }
}

impl Session {
    /// The table an index statement names. A table no index can be built over is refused.
    pub(super) fn ai_index_on(
        &self,
        table: &DdlName,
        index: &str,
        command: &str,
        env: &QueryEnv,
    ) -> Result<On> {
        if let Some(parts) = self.declared_write_parts(table, env)? {
            let on = On::declared(&parts)?;
            let vends = parts.first().is_some_and(|catalog| {
                self.declared_catalogs().storage(catalog) == Some(CatalogStorage::Vended)
            });
            if vends {
                // The index's folder is outside the table, where vended credentials do not reach.
                let kind = "a table of a catalog that vends credentials";
                return Err(unsupported_table(index, &on.shown, kind));
            }
            return Ok(on);
        }
        let name = self.table_name(table, env)?;
        // `` delta.`/path` `` has no catalog entry: no owner to ask, no folder an index goes by.
        #[cfg(feature = "delta")]
        if let [format, path] = crate::access::ddl_parts(table, env)?.as_slice()
            && format.eq_ignore_ascii_case("delta")
            && crate::table_commands::is_absolute_path(path)
            && self
                .state
                .catalog
                .store
                .table(&name.namespace, &name.name)
                .is_none()
        {
            let shown = crate::call::quote_all(&[format.clone(), path.clone()]);
            let kind = "a Delta table named by its path";
            return Err(unsupported_table(index, &shown, kind));
        }
        let found = self.table_for_read_command(&name, command, env)?;
        #[cfg(feature = "delta")]
        if crate::table_commands::is_delta_table(&found) {
            return Ok(On::delta(found));
        }
        let kind = format!("a {} table", found.provider);
        Err(unsupported_table(index, &name.quoted(), &kind))
    }

    /// Reads or changes the table's index property.
    pub(super) async fn ai_index_property(
        &self,
        on: &On,
        index: &str,
        op: Op<'_>,
    ) -> Result<State> {
        match &on.place {
            #[cfg(feature = "delta")]
            Place::Delta(table) => self.delta_property(on, table, index, op).await,
            Place::Declared { catalog, named } => {
                self.declared_property(on, catalog, named, index, op).await
            }
        }
    }

    #[cfg(feature = "delta")]
    async fn delta_property(
        &self,
        on: &On,
        table: &CatalogTable,
        index: &str,
        op: Op<'_>,
    ) -> Result<State> {
        use krishiv_connectors_delta::alter::{AlterAction, AlterRequest};

        // A new environment every time: its Delta tables are a snapshot.
        let env = self.query_env();
        let source = crate::catalog::table_source(table);
        let label = Some(format!("{}.{}", table.namespace, table.name));
        let opened = env.catalog.delta.open(&source, label).await?;
        let mut value = opened.property(PROPERTY).map(str::to_owned);
        let change = match op {
            Op::Set(text) if value.is_none() => Some((
                AlterAction::SetProperty {
                    key: PROPERTY.to_owned(),
                    value: text.to_owned(),
                },
                Some(text.to_owned()),
            )),
            Op::Remove(text) if value.as_deref() == Some(text) => {
                Some((AlterAction::UnsetProperty(PROPERTY.to_owned()), None))
            }
            _ => None,
        };
        if let Some((action, after)) = change {
            // From the snapshot the property was read in: a commit since then that touched the
            // table's metadata is a conflict.
            let request = AlterRequest {
                action,
                table: on.shown.clone(),
                case_sensitive: env.analysis.conf.case_sensitive,
                user_metadata: crate::conf::get(
                    &env.config,
                    crate::table_commands::row_level::USER_METADATA_CONF,
                ),
            };
            opened.alter(&request).await?;
            self.refresh_files();
            value = after;
        }
        let beside = crate::store::managed_location(&table.root, &table.namespace, "t");
        let beside = std::path::absolute(&beside)
            .map_err(|e| internal(format!("the schema's folder has no absolute path: {e}")))?;
        // The platform's own separator, so not `parent_of`, which reads locations.
        let parent = beside
            .parent()
            .and_then(std::path::Path::to_str)
            .ok_or_else(|| {
                let kind = "a table whose schema folder has a name that is not UTF-8";
                unsupported_table(index, &on.shown, kind)
            })?
            .to_owned();
        Ok(State {
            uuid: opened.table_id().to_owned(),
            parent,
            value,
        })
    }

    async fn declared_property(
        &self,
        on: &On,
        catalog: &str,
        named: &[String],
        index: &str,
        op: Op<'_>,
    ) -> Result<State> {
        let unsupported = |kind: &str| unsupported_table(index, &on.shown, kind);
        let not_iceberg = "a table of a catalog that is not an Iceberg catalog";
        let text = |s: &str| ProcedureValue::String(s.to_owned());
        let shown = crate::call::quote_all(named);
        let args = match op {
            Op::Get => vec![text(&shown), text("get"), ProcedureValue::Null],
            Op::Set(value) => vec![text(&shown), text("set"), text(value)],
            Op::Remove(value) => vec![text(&shown), text("remove"), text(value)],
        };
        let changes = !matches!(op, Op::Get);
        if changes {
            let table = Securable::Table(on.id.clone());
            self.authorize_privilege(&table, Privilege::Modify, StatementClass::Ddl)
                .await?;
        }
        let view = self.declared_catalogs();
        let Some(built) = view.built(catalog) else {
            return Err(unsupported(not_iceberg));
        };
        let (built, caller) = built?;
        let inputs = self.ai_index_inputs(catalog)?;
        let procedure = built
            .load_procedure(&caller, inputs, ALTER_AI_INDEX)
            .await
            .map_err(|e| match e.error_class() {
                ErrorClass::MissingCatalogAbilityProcedures => unsupported(not_iceberg),
                _ => e,
            })?
            .ok_or_else(|| unsupported(not_iceberg))?;
        let memory = Some(Arc::clone(&self.state.memory));
        let ctx = ProcedureContext::new(catalog.to_owned(), memory);
        let result = procedure.call(&ctx, args).await;
        if changes {
            // Whether or not it landed: an unknown commit may have.
            built.invalidate(&caller, &on.id);
        }
        let row = result.map_err(|e| match e.error_class() {
            ErrorClass::KrishivIcebergProcedureTableNotFound => TableOrViewNotFound {
                relation_name: on.shown.clone(),
                search_path: self.search_path(),
            }
            .into(),
            _ => e,
        })?;
        let missing = || internal(format!("{ALTER_AI_INDEX} returned no table"));
        let location = text_of(&row, "location").ok_or_else(missing)?;
        let parent = parent_of(&location)
            .ok_or_else(|| unsupported("a table whose location has no parent folder"))?;
        Ok(State {
            uuid: text_of(&row, "table_uuid").ok_or_else(missing)?,
            parent: parent.to_owned(),
            value: text_of(&row, "value"),
        })
    }

    /// What a declared catalog's code may reach.
    fn ai_index_inputs(&self, catalog: &str) -> Result<crate::catalog_registry::ScanInputs> {
        let inputs = self.procedure_inputs();
        if !self.declared_catalogs().confines() {
            return Ok(inputs);
        }
        let within = [
            catalog.to_owned(),
            "system".to_owned(),
            ALTER_AI_INDEX.to_owned(),
        ];
        crate::catalog::confined_inputs(inputs, &within)
    }

    /// Opens the index folder at `location`, with what the table's catalog may reach.
    pub(super) fn ai_index_folder(&self, on: &On, location: &str) -> Result<Folder> {
        let inputs = match &on.place {
            #[cfg(feature = "delta")]
            Place::Delta(_) => self.procedure_inputs(),
            Place::Declared { catalog, .. } => self.ai_index_inputs(catalog)?,
        };
        Folder::open(&inputs.io, &*inputs.paths, location)
    }
}

/// The text in `column` of a one-row batch.
fn text_of(row: &RecordBatch, column: &str) -> Option<String> {
    let values = row.column_by_name(column)?.as_string_opt::<i32>()?;
    (values.len() == 1 && values.is_valid(0)).then(|| values.value(0).to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(value: Option<String>) -> State {
        State {
            uuid: "u1".to_owned(),
            parent: "s3://b/ns".to_owned(),
            value,
        }
    }

    fn pointer(name: &str, location: &str, uuid: &str) -> Option<String> {
        let pointer = Pointer {
            name: name.to_owned(),
            location: location.to_owned(),
            table_uuid: uuid.to_owned(),
            metric: crate::ai_index::options::Metric::Cosine,
            column_id: "3".to_owned(),
            format: 1,
        };
        Some(pointer.to_text())
    }

    #[test]
    fn the_parent_of_a_location() {
        assert_eq!(parent_of("s3://b/ns/t/"), Some("s3://b/ns"));
        assert_eq!(parent_of("s3://b/t"), Some("s3://b"));
        assert_eq!(parent_of("file:///t"), Some("file://"));
        assert_eq!(parent_of("/wh/ns/t"), Some("/wh/ns"));
        assert_eq!(parent_of("/t"), Some(""));
        for root in ["s3://b", "s3://b/", "/", "", "t", "/wh/.."] {
            assert_eq!(parent_of(root), None, "{root}");
        }
    }

    #[test]
    fn a_new_location_is_ours() {
        for name in ["docs", "my index/../x", "é", &"n".repeat(300)] {
            let location = state(None).new_location(name);
            assert_eq!(location.matches('/').count(), 4, "{location}");
            let held = state(pointer(name, &location, "u1")).held();
            assert!(matches!(held, Held::Ours(p, _) if p.name == name));
        }
    }

    #[test]
    fn any_other_pointer_is_foreign() {
        let good = "s3://b/ns/__ai_index_i-0a";
        assert!(matches!(state(None).held(), Held::None));
        assert!(matches!(
            state(pointer("i", good, "u1")).held(),
            Held::Ours(..)
        ));
        for value in [
            pointer("i", good, "u2"),
            pointer("j", good, "u1"),
            pointer("i", "s3://b/ns/t", "u1"),
            pointer("i", "s3://b/ns/__ai_index_i-", "u1"),
            pointer("i", "s3://b/ns/__ai_index_i-0a/..", "u1"),
            pointer("i", "s3://b/ns/x/__ai_index_i-0a", "u1"),
            pointer("i", "s3://b/other/__ai_index_i-0a", "u1"),
            Some("not a pointer".to_owned()),
        ] {
            assert!(
                matches!(state(value.clone()).held(), Held::Foreign(_)),
                "{value:?}"
            );
        }
    }
}
