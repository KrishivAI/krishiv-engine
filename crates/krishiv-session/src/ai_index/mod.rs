// SPDX-License-Identifier: Apache-2.0
//! AI indexes: `CREATE`, `REFRESH`, `DROP AI INDEX` and `SHOW AI INDEXES`.
//!
//! An index is a folder beside its table (never below the table's own location, where
//! `remove_orphan_files` would delete it) and one table property that names it. The property is
//! written by `CREATE` and removed by `DROP`; a refresh writes only the folder, whose numbered log
//! decides which of two refreshes wins. Files are written first and named last, so a statement
//! that fails or is cancelled leaves at most files that nothing names.

mod build;
mod keyword_search;
mod manifest;
mod options;
mod pq;
mod property;
mod search;
mod show;

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use krishiv_common::error::{
    ErrorClass, KrishivAiIndexAlreadyExists, KrishivAiIndexConflict, KrishivAiIndexDamaged,
    KrishivAiIndexFormatTooNew, KrishivAiIndexNotFound, KrishivAiIndexNotOwner,
    KrishivAiIndexUnsupportedColumn, KrishivAiIndexUnsupportedOption, KrishivError,
    UnresolvedColumnWithSuggestion,
};
use krishiv_exec::planner::{DataFiles, RowLevelOperation, TableProviderResolver as _};
use krishiv_exec::{ROW_FILE_COLUMN, ROW_POSITION_COLUMN};
use krishiv_plan::analyzer::{Securable, TableColumn};
use krishiv_sql::ast::{AiIndex, AiIndexCommand, DdlName};
use krishiv_types::DataType;

use self::build::Source;
use self::manifest::{Folder, Keyword, Loaded, Manifest, Pointer};
use self::options::IndexSpec;
use self::property::{Held, On, Op, unsupported_table};
use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session};
use crate::table_commands::row_level::{Swept, first_scan, ident};

type Result<T> = std::result::Result<T, KrishivError>;

/// The index of a table that `DROP TABLE` is about to drop.
pub(crate) struct Dropped {
    folder: Folder,
    table: String,
}

impl Dropped {
    /// Deletes the index's folder, once its table is gone. The drop has happened, so a failure is
    /// only logged.
    pub(crate) async fn remove(self) {
        if let Err(e) = self.folder.remove("").await {
            tracing::warn!(table = %self.table, error = %e, "the folder of a dropped table's AI index was not deleted");
        }
    }
}

/// The names an error of an index statement gives.
struct Names {
    index: String,
    table: String,
}

impl Names {
    fn new(index: &str, on: &On) -> Self {
        Self {
            index: crate::call::quote_all(&[index.to_owned()]),
            table: on.shown.clone(),
        }
    }

    fn not_found(self) -> KrishivError {
        let Self { index, table } = self;
        KrishivAiIndexNotFound { index, table }.into()
    }

    fn conflict(self) -> KrishivError {
        let Self { index, table } = self;
        KrishivAiIndexConflict { index, table }.into()
    }

    fn exists(self, existing: &str) -> KrishivError {
        let Self { index, table } = self;
        KrishivAiIndexAlreadyExists {
            index,
            table,
            existing: crate::call::quote_all(&[existing.to_owned()]),
        }
        .into()
    }

    fn damaged(self, reason: String) -> KrishivError {
        let Self { index, table } = self;
        KrishivAiIndexDamaged {
            index,
            table,
            reason,
        }
        .into()
    }
}

fn same_name(a: &str, b: &str) -> bool {
    a.to_lowercase() == b.to_lowercase()
}

/// Which column a build reads.
enum Wanted<'a> {
    /// The one the statement names.
    Named,
    /// The one the index was built over, by the table format's id: it may have a new name.
    Built(&'a Manifest),
}

/// The position of `name` in `columns`.
fn position(columns: &[TableColumn], name: &str, case_sensitive: bool) -> Result<usize> {
    let found = columns.iter().position(|c| {
        if case_sensitive {
            c.name == name
        } else {
            same_name(&c.name, name)
        }
    });
    found.ok_or_else(|| {
        let known: Vec<String> = columns.iter().map(|c| ident(&c.name)).collect();
        UnresolvedColumnWithSuggestion {
            object_name: ident(name),
            proposal: known.join(", "),
        }
        .into()
    })
}

/// The present name of the column with the id `id`; `None` when the table no longer has it.
fn present_name<'a>(id: &str, files: &'a DataFiles) -> Option<&'a str> {
    // Without ids in the table the id is the name.
    files
        .columns
        .iter()
        .find(|(_, i)| i == id)
        .map(|(name, _)| name.as_str())
}

/// Whether the folder may be deleted with its index: it is this table's, or was never published.
async fn deletable(folder: &Folder, uuid: &str) -> Result<bool> {
    Ok(match folder.current().await? {
        None => true,
        Some((_, Loaded::Ready(m))) => m.table_uuid == uuid,
        Some((_, Loaded::TooNew { table_uuid, .. })) => table_uuid.as_deref() == Some(uuid),
        Some((_, Loaded::Damaged(_))) => false,
    })
}

/// Removes what a failed statement wrote; its own error is the one to report.
async fn discard(folder: &Folder, relative: &str) {
    if let Err(e) = folder.remove(relative).await {
        tracing::warn!(error = %e, "the files of an unfinished AI index build were not deleted");
    }
}

impl Session {
    /// Runs an AI index statement, whose targets are authorized already.
    pub(crate) async fn exec_ai_index(&self, a: &AiIndex) -> Result<DataFrame> {
        let env = self.query_env();
        match &a.command {
            AiIndexCommand::Create {
                name,
                table,
                columns,
                key,
                model,
                options,
                if_not_exists,
            } => {
                let on = self.ai_index_on(table, name, "CREATE AI INDEX", &env)?;
                self.check_ai_index_owner(&on, name)?;
                let spec = IndexSpec::of(name, &on.shown, columns, key, model.as_deref(), options)?;
                self.create_ai_index(&on, spec, *if_not_exists).await?;
            }
            AiIndexCommand::Refresh { name, table } => {
                let on = self.ai_index_on(table, name, "REFRESH AI INDEX", &env)?;
                self.check_ai_index_owner(&on, name)?;
                self.refresh_ai_index(&on, name).await?;
            }
            AiIndexCommand::Drop {
                name,
                table,
                if_exists,
            } => {
                self.drop_ai_index(name, table, *if_exists, &env).await?;
            }
            AiIndexCommand::Show { table } => {
                return self.show_ai_indexes(table.as_ref(), &env).await;
            }
        }
        self.empty_frame().await
    }

    /// Only the table's owner builds or drops its index: the index holds the table's vectors
    /// outside the table. Without grants there are no owners; a table with no recorded owner is an
    /// administrator's.
    fn check_ai_index_owner(&self, on: &On, index: &str) -> Result<()> {
        let owns = self.state.grants.as_ref().is_none_or(|g| {
            g.is_admin()
                || g.owner_of(&Securable::Table(on.id.clone()))
                    .is_some_and(|owner| owner == self.state.principal.name)
        });
        if owns {
            return Ok(());
        }
        let Names { index, table } = Names::new(index, on);
        Err(KrishivAiIndexNotOwner { index, table }.into())
    }

    async fn create_ai_index(&self, on: &On, spec: IndexSpec, if_not_exists: bool) -> Result<()> {
        let name = spec.name.clone();
        let names = || Names::new(&name, on);
        let state = self.ai_index_property(on, &name, Op::Get).await?;
        let foreign = match state.held() {
            Held::Ours(p, _) if if_not_exists && same_name(&p.name, &name) => return Ok(()),
            Held::Ours(p, _) => return Err(names().exists(&p.name)),
            Held::Foreign(text) => Some(text),
            Held::None => None,
        };
        let location = state.new_location(&name);
        let folder = self.ai_index_folder(on, &location)?;
        let written = async {
            let manifest = self
                .build_ai_index(on, spec, &Wanted::Named, &state.uuid, &folder)
                .await?;
            // The folder is new: its first log entry is free.
            if folder.commit(0, &manifest).await? {
                Ok((manifest.metric, manifest.column_id))
            } else {
                Err(names().conflict())
            }
        }
        .await;
        let (metric, column_id) = match written {
            Ok(built) => built,
            Err(e) => {
                discard(&folder, "").await;
                return Err(e);
            }
        };
        if let Some(text) = &foreign {
            // A copied or damaged pointer; if it is not removed, the write below finds it.
            if let Err(e) = self.ai_index_property(on, &name, Op::Remove(text)).await {
                discard(&folder, "").await;
                return Err(e);
            }
        }
        let pointer = Pointer {
            name: name.clone(),
            location,
            table_uuid: state.uuid.clone(),
            metric,
            column_id,
            format: manifest::FORMAT,
        }
        .to_text();
        let after = match self.ai_index_property(on, &name, Op::Set(&pointer)).await {
            Ok(after) => after,
            Err(e) => {
                // The commit may have landed all the same: the folder goes only when it did not.
                let unknown =
                    e.error_class() == ErrorClass::KrishivIcebergPropertyCommitStateUnknown;
                return match self.ai_index_property(on, &name, Op::Get).await {
                    Ok(now) if now.value.as_deref() == Some(&pointer) && now.uuid == state.uuid => {
                        Ok(())
                    }
                    Ok(now) if !unknown && now.value.as_deref() != Some(&pointer) => {
                        discard(&folder, "").await;
                        Err(e)
                    }
                    _ => Err(e),
                };
            }
        };
        if after.value.as_deref() == Some(&pointer) {
            if after.uuid == state.uuid {
                return Ok(());
            }
            // The table was replaced during the build; the pointer is foreign to the new one.
            if let Err(e) = self
                .ai_index_property(on, &name, Op::Remove(&pointer))
                .await
            {
                tracing::warn!(table = %on.shown, error = %e, "the AI index property of a replaced table was not removed");
            }
        }
        discard(&folder, "").await;
        Err(match after.held() {
            Held::Ours(p, text) if text != pointer => names().exists(&p.name),
            _ => names().conflict(),
        })
    }

    async fn refresh_ai_index(&self, on: &On, name: &str) -> Result<()> {
        let names = || Names::new(name, on);
        let state = self.ai_index_property(on, name, Op::Get).await?;
        let (pointer, text) = match state.held() {
            Held::Ours(p, text) if same_name(&p.name, name) => (p, text),
            _ => return Err(names().not_found()),
        };
        let folder = self.ai_index_folder(on, &pointer.location)?;
        let (number, old) = match folder.current().await? {
            Some((number, Loaded::Ready(m))) if m.table_uuid == state.uuid => (number, m),
            Some((_, Loaded::Ready(_))) => {
                return Err(names().damaged("they belong to another table".to_owned()));
            }
            Some((_, Loaded::TooNew { required, .. })) => {
                let Names { index, table } = names();
                return Err(KrishivAiIndexFormatTooNew {
                    index,
                    table,
                    required: required.to_string(),
                    supported: manifest::READER.to_string(),
                }
                .into());
            }
            Some((_, Loaded::Damaged(reason))) => return Err(names().damaged(reason)),
            None => return Err(names().damaged("the folder has no manifest".to_owned())),
        };
        let spec = IndexSpec {
            name: pointer.name.clone(),
            column: old.column.clone(),
            keyword: old.keyword.as_ref().map(|k| k.column.clone()),
            key: old.key.clone(),
            kind: old.requested,
            metric: old.metric,
        };
        let new = self
            .build_ai_index(on, spec, &Wanted::Built(&old), &state.uuid, &folder)
            .await?;
        match folder.commit(number, &new).await {
            Ok(true) => {}
            Ok(false) => {
                discard(&folder, &new.build).await;
                return Err(names().conflict());
            }
            Err(e) => match folder.current().await {
                Ok(Some((_, Loaded::Ready(m)))) if m.build == new.build => {}
                // Unknown, or the write may still land: the files stay, a later refresh
                // deletes them if nothing names them.
                _ => return Err(e),
            },
        }
        // A DROP during the build deleted the folder, and this build made it again.
        let now = self.ai_index_property(on, name, Op::Get).await?;
        if now.uuid != state.uuid || now.value.as_deref() != Some(&text) {
            discard(&folder, "").await;
            return Err(names().not_found());
        }
        folder.sweep(number + 1, &new).await;
        Ok(())
    }

    async fn drop_ai_index(
        &self,
        name: &str,
        table: &DdlName,
        if_exists: bool,
        env: &QueryEnv,
    ) -> Result<()> {
        let on = self.ai_index_on(table, name, "DROP AI INDEX", env)?;
        self.check_ai_index_owner(&on, name)?;
        let state = self.ai_index_property(&on, name, Op::Get).await?;
        let (text, location) = match state.held() {
            Held::Ours(p, text) if same_name(&p.name, name) => (text, Some(p.location)),
            // Only the property: the folder it names is not this table's.
            Held::Foreign(text)
                if Pointer::parse(&text).is_none_or(|p| same_name(&p.name, name)) =>
            {
                (text, None)
            }
            _ if if_exists => return Ok(()),
            _ => return Err(Names::new(name, &on).not_found()),
        };
        let left = match self.ai_index_property(&on, name, Op::Remove(&text)).await {
            Ok(after) => after.value,
            Err(e) => match self.ai_index_property(&on, name, Op::Get).await {
                Ok(now) if now.value.as_deref() != Some(&text) => now.value,
                _ => return Err(e),
            },
        };
        if left.is_some_and(|left| left == text) {
            return Err(Names::new(name, &on).conflict());
        }
        let Some(location) = location else {
            return Ok(());
        };
        // The index is dropped; what follows only frees space.
        let folder = self.ai_index_folder(&on, &location)?;
        match deletable(&folder, &state.uuid).await {
            Ok(true) => discard(&folder, "").await,
            Ok(false) => {
                tracing::warn!(table = %on.shown, "the folder of a dropped AI index was kept: its manifest does not name this table");
            }
            Err(e) => {
                tracing::warn!(table = %on.shown, error = %e, "the folder of a dropped AI index was kept: its manifest was not read");
            }
        }
        Ok(())
    }

    /// Builds the index of `on` as it is now into a new build folder of `folder`, and returns the
    /// manifest to publish. A failed build removes its files.
    async fn build_ai_index(
        &self,
        on: &On,
        spec: IndexSpec,
        wanted: &Wanted<'_>,
        uuid: &str,
        folder: &Folder,
    ) -> Result<Manifest> {
        let build = format!("build-{}", crate::session::job_uuid());
        let catalog = Arc::clone(&self.state.catalog);
        let work = self.write_ai_index(on, spec, wanted, uuid, folder, &build);
        let built = Swept::new(catalog, work).await;
        if built.is_err() {
            discard(folder, &build).await;
        }
        built
    }

    async fn write_ai_index(
        &self,
        on: &On,
        mut spec: IndexSpec,
        wanted: &Wanted<'_>,
        uuid: &str,
        folder: &Folder,
        build: &str,
    ) -> Result<Manifest> {
        let refused = |kind: &str| unsupported_table(&spec.name, &on.shown, kind);
        let plain = self.for_rewrite();
        let query = format!("SELECT * FROM {}", on.shown);
        let probe = plain.analyze_variable_query(&query).await?;
        let (_, physical) = plain.physical_probe(&probe.analyzed, &probe.env).await?;
        let scan = first_scan(physical.root())
            .ok_or_else(|| refused("a relation that is not a stored table"))?;
        let provider = probe.env.catalog.provider(&scan)?;
        // Both from one provider, so of one version of the table.
        let table = provider
            .row_level(RowLevelOperation::Delete)
            .ok_or_else(|| refused("a table whose rows have no position"))?;
        let files = provider
            .data_files()?
            .ok_or_else(|| refused("a table that does not list its files"))?;
        let mut columns: Vec<TableColumn> = probe
            .analyzed
            .output
            .iter()
            .zip(&probe.analyzed.output_declared)
            .map(|(c, declared)| TableColumn {
                name: c.name.clone(),
                data_type: c.data_type.clone(),
                nullable: c.nullable,
                char_varchar: declared.clone(),
            })
            .collect();

        let case_sensitive = probe.env.analysis.conf.case_sensitive;
        let unsupported = |column: &TableColumn| -> KrishivError {
            let Names { index, table } = Names::new(&spec.name, on);
            KrishivAiIndexUnsupportedColumn {
                index,
                table,
                column: ident(&column.name),
                r#type: column.data_type.simple_string(),
            }
            .into()
        };
        // Where a column the index was built over is now. Another column may have its old name;
        // that one is not the indexed one.
        let indexed = |id: &str, name: &str| -> Result<usize> {
            if let Some(now) = present_name(id, &files) {
                return position(&columns, now, true);
            }
            let others = columns.iter().filter(|c| c.name != name);
            Err(UnresolvedColumnWithSuggestion {
                object_name: ident(name),
                proposal: others
                    .map(|c| ident(&c.name))
                    .collect::<Vec<_>>()
                    .join(", "),
            }
            .into())
        };
        let has_vectors = spec.has_vectors();
        let keyword = match &spec.keyword {
            None => None,
            Some(name) => {
                let built = match wanted {
                    Wanted::Named => None,
                    Wanted::Built(old) => old.keyword.as_ref(),
                };
                let at = match built {
                    None => position(&columns, name, case_sensitive)?,
                    Some(k) => indexed(&k.column_id, &k.column)?,
                };
                if columns[at].data_type != DataType::String {
                    return Err(unsupported(&columns[at]));
                }
                Some(columns[at].name.clone())
            }
        };
        let column = match &keyword {
            Some(text) if !has_vectors => text.clone(),
            _ => {
                let at = match wanted {
                    Wanted::Named => position(&columns, &spec.column, case_sensitive)?,
                    Wanted::Built(old) => indexed(&old.column_id, &old.column)?,
                };
                let vectors = matches!(
                    &columns[at].data_type,
                    DataType::Array(a) if *a.element_type() == DataType::Float
                );
                if !vectors {
                    return Err(unsupported(&columns[at]));
                }
                columns[at].name.clone()
            }
        };
        spec.column = column;
        spec.keyword = keyword;
        let mut keyed = HashSet::new();
        for key in &mut spec.key {
            let at = position(&columns, key, case_sensitive)?;
            if !keyed.insert(at) {
                let Names { index, table } = Names::new(&spec.name, on);
                return Err(KrishivAiIndexUnsupportedOption {
                    index,
                    table,
                    option: format!("KEY with {key} twice"),
                    hint: "Name each key column once.".to_owned(),
                }
                .into());
            }
            key.clone_from(&columns[at].name);
        }
        let id_of = |column: &str| {
            let found = files.columns.iter().find(|(name, _)| name == column);
            found.map_or_else(|| column.to_owned(), |(_, id)| id.clone())
        };
        let column_id = id_of(&spec.column);
        let keyword_id = spec.keyword.as_deref().map(id_of);
        let version = files.version.clone();
        for (name, data_type) in [
            (ROW_FILE_COLUMN, DataType::Binary),
            (ROW_POSITION_COLUMN, DataType::Long),
        ] {
            columns.push(TableColumn {
                name: name.to_owned(),
                data_type,
                nullable: false,
                char_varchar: None,
            });
        }

        let built = Source {
            session: &plain,
            parser: &probe.env.parser,
            table,
            columns,
            files,
            shown: on.shown.clone(),
            spec: &spec,
            threads: std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
        }
        .build(folder, build)
        .await?;
        Ok(Manifest {
            column: spec.column,
            column_id,
            key: spec.key,
            requested: spec.kind,
            kind: built.kind,
            metric: spec.metric,
            dimension: built.dimension,
            table_uuid: uuid.to_owned(),
            version,
            rows: built.rows,
            lists: built.lists,
            seed: built.seed,
            owner: self.state.principal.name.clone(),
            build: build.to_owned(),
            centroids: built.centroids,
            list_files: built.list_files,
            files: built.files,
            pq: built.pq,
            keyword: built
                .keyword
                .zip(keyword_id)
                .map(|(k, column_id)| Keyword { column_id, ..k }),
        })
    }

    /// The index of a Delta table of the session catalog that is about to be dropped.
    #[cfg(feature = "delta")]
    pub(crate) async fn ai_index_of_dropped(
        &self,
        table: Arc<crate::store::CatalogTable>,
    ) -> Option<Dropped> {
        if !crate::table_commands::is_delta_table(&table) {
            return None;
        }
        self.dropped_ai_index(On::delta(table)).await
    }

    /// The index of a table of a declared catalog (`parts`: the catalog first) that is about to be
    /// dropped.
    pub(crate) async fn ai_index_of_dropped_declared(&self, parts: &[String]) -> Option<Dropped> {
        self.dropped_ai_index(On::declared(parts).ok()?).await
    }

    /// A table that cannot be read can still be dropped, so every failure is `None`.
    async fn dropped_ai_index(&self, on: On) -> Option<Dropped> {
        let found = async {
            let state = self.ai_index_property(&on, "", Op::Get).await?;
            let Held::Ours(pointer, _) = state.held() else {
                return Ok(None);
            };
            let folder = self.ai_index_folder(&on, &pointer.location)?;
            Ok::<_, KrishivError>(deletable(&folder, &state.uuid).await?.then_some(folder))
        }
        .await;
        match found {
            Ok(folder) => folder.map(|folder| Dropped {
                folder,
                table: on.shown,
            }),
            Err(e) => {
                tracing::debug!(table = %on.shown, error = %e, "the AI index of a table to drop was not looked up");
                None
            }
        }
    }
}
