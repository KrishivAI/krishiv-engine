// SPDX-License-Identifier: Apache-2.0
//! Renaming a table or a temporary view, and the refusal of a rename into another database.

use super::*;

impl Session {
    /// A new name of more than two parts is refused on every `RENAME TO` whose old name exists, before the
    /// old name's kind is looked at (runs of 3.5.7 to 4.3.0); a missing old name is reported first.
    pub(super) fn check_new_name_parts(
        &self,
        from: &DdlName,
        to: &DdlName,
        env: &QueryEnv,
    ) -> Result<(), KrishivError> {
        let DdlName::Parts(n) = to else {
            return Ok(());
        };
        if n.parts.len() <= 2 {
            return Ok(());
        }
        let name = self.table_name(from, env)?;
        let stored = self.state.catalog.store.table(&name.namespace, &name.name);
        if stored.is_none() && !self.temp_entry_of(&name, env) && !self.global_entry_of(&name, env)
        {
            return Ok(());
        }
        Err(krishiv_common::error::IdentifierTooManyNameParts {
            identifier: written_parts(to).unwrap_or_default(),
            limit: "2".to_owned(),
        }
        .into())
    }

    /// `ALTER VIEW|TABLE tv RENAME TO` of a temporary view, local or global; `None` when `name` is none.
    pub(super) async fn rename_if_temporary(
        &self,
        from: &DdlName,
        name: &TableName,
        to: &DdlName,
        env: &QueryEnv,
    ) -> Result<Option<DataFrame>, KrishivError> {
        if self.global_entry_of(name, env) {
            self.may_rename_view(true)?;
            return self.rename_global_view(name, to, env).await.map(Some);
        }
        if self.temp_entry_of(name, env) {
            self.may_rename_view(false)?;
            return self.rename_temp_view(from, name, to, env).await.map(Some);
        }
        Ok(None)
    }

    /// A rename into another database: Spark 4.3 gave the error its own class and quotes both names (a run of
    /// 4.2.0 and 4.3.0); before it, `_LEGACY_ERROR_TEMP_1073`.
    pub(super) fn database_mismatch(&self, db: &str, new_db: &str) -> KrishivError {
        if self.state.profile >= krishiv_plan::analyzer::SparkProfile::V4_3 {
            let quote = |n: &str| format!("`{}`", n.replace('`', "``"));
            return krishiv_common::error::RenameTableSourceDestinationDatabaseMismatch {
                db: quote(db),
                new_db: quote(new_db),
            }
            .into();
        }
        krishiv_common::error::LegacyErrorTemp1073 {
            db: db.to_owned(),
            new_db: new_db.to_owned(),
        }
        .into()
    }

    /// `ALTER VIEW|TABLE tv RENAME TO name` of a temporary view (`SessionCatalog.renameTable`, Spark 4.3.0): the
    /// databases are compared first, then a name written with a database is refused, then a taken name.
    async fn rename_temp_view(
        &self,
        from: &DdlName,
        name: &TableName,
        to: &DdlName,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        let target = self.table_name(to, env)?;
        if target.namespace != name.namespace {
            return Err(self.database_mismatch(&name.namespace, &target.namespace));
        }
        if !target.bare {
            let old_name = written_parts(from).unwrap_or_else(|| name.quoted());
            let new_name = written_parts(to).unwrap_or_else(|| target.quoted());
            // The class is new in 4.3, which also quotes the database; before it `_LEGACY_ERROR_TEMP_1074`.
            if self.state.profile >= krishiv_plan::analyzer::SparkProfile::V4_3 {
                return Err(krishiv_common::error::RenameTempViewWithDatabase {
                    old_name,
                    new_name,
                    db: format!("`{}`", target.namespace.replace('`', "``")),
                }
                .into());
            }
            return Err(krishiv_common::error::LegacyErrorTemp1074 {
                old_name,
                new_name,
                db: target.namespace.clone(),
            }
            .into());
        }
        if crate::python_sources::is_python_source_name(&target.name) {
            return Err(crate::catalog::reserved_temp_view_name(&target.name));
        }
        let case_sensitive = env.analysis.conf.case_sensitive;
        match self
            .state
            .catalog
            .rename_table(&name.name, &target.name, case_sensitive)
        {
            TempRename::Renamed => {
                crate::grants::changed_temporary_view();
                self.state.cache.forget_view(&name.name, case_sensitive);
                self.state.cache.forget_view(&target.name, case_sensitive);
                self.empty_frame().await
            }
            TempRename::Missing => Err(name.not_found(self.search_path())),
            TempRename::Taken => Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: format!("`{}`", target.name.replace('`', "``")),
            }
            .into()),
        }
    }

    /// `ALTER VIEW global_temp.gv RENAME TO name` (`SessionCatalog.renameTable` reaches
    /// `GlobalTempViewManager.rename`): the new name stays in `global_temp`; one written with another database is
    /// the database mismatch, a taken name is refused.
    async fn rename_global_view(
        &self,
        name: &TableName,
        to: &DdlName,
        env: &QueryEnv,
    ) -> Result<DataFrame, KrishivError> {
        // A bare new name stays in the global temporary database, whatever catalog is current.
        let parts = crate::access::ddl_parts(to, env)?;
        let target = if parts.len() == 1 {
            TableName::resolve(&parts, crate::catalog::GLOBAL_NAMESPACE, env)?
        } else {
            self.table_name(to, env)?
        };
        if !target.bare
            && !target
                .namespace
                .eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
        {
            return Err(self.database_mismatch(&name.namespace, &target.namespace));
        }
        let case_sensitive = env.analysis.conf.case_sensitive;
        match self.state.catalog.rename_table(
            &crate::catalog::global_key(&name.name),
            &crate::catalog::global_key(&target.name),
            case_sensitive,
        ) {
            TempRename::Renamed => {
                crate::grants::changed_temporary_view();
                self.empty_frame().await
            }
            TempRename::Missing => Err(name.not_found(self.search_path())),
            TempRename::Taken => Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: format!("`{}`", target.name.replace('`', "``")),
            }
            .into()),
        }
    }

    /// `ALTER TABLE old RENAME TO new`: a managed table's directory moves first, then the metadata; a failure in
    /// between puts the directory back.
    pub(super) async fn rename_table(
        &self,
        table: &Arc<CatalogTable>,
        to: &TableName,
    ) -> Result<DataFrame, KrishivError> {
        let to = &self.rename_target(table, to)?;
        if !self.views_of(table)?.is_empty() {
            // The view's record names the table and its directory.
            return Err(super::unsupported("renaming a materialized view"));
        }
        let store = &self.state.catalog.store;
        let mut renamed = (**table).clone();
        renamed.namespace.clone_from(&to.namespace);
        renamed.name.clone_from(&to.name);
        // The canonical directories moved (to, from), to move back on a failure.
        let mut moved: Option<(PathBuf, PathBuf)> = None;
        if table.managed {
            let warehouse = self.warehouse_dir()?;
            renamed.location = managed_location(&warehouse, &to.namespace, &to.name);
            renamed.root = warehouse;
            // Partitions inside the table's directory move with it.
            for p in &mut renamed.layout.partitions {
                if let Ok(rest) = p.location.strip_prefix(&table.location) {
                    p.location = renamed.location.join(rest);
                }
            }
            // Authorized before any file moves: the source must be deletable and the target creatable.
            // Ordering: the files move first, on the canonical paths checked and verified after the move
            // (`move_checked_dir`, which moves them back if a link was swapped in), then the catalog. If the
            // catalog change fails the files move back. A move back that fails is the one state left where
            // the catalog names an empty location: it is logged at error level with both paths and the
            // statement fails with an internal error; the catalog is never pointed outside the checked paths.
            let source = self.deletable_dir(table).await?;
            self.allow_managed_location(&renamed.namespace, &renamed.name, &renamed.location);
            let target = crate::grants::engine_dir(
                table.managed,
                &renamed.location,
                self.authorize_path(&renamed.location, &[Privilege::Create], StatementClass::Ddl),
            )
            .await?;
            let source = source.unwrap_or_else(|| table.location.clone());
            self.move_checked_dir(&source, &target, StatementClass::Ddl)?;
            moved = Some((target.path, source));
        }
        self.state
            .cache
            .invalidate_table(&format!("{}.{}", table.namespace, table.name));
        // The entry read, swapped for the renamed one under one store lock: both names or neither,
        // and no window where a reader finds neither or a restore replaces a newer object.
        let failed = match store.rename_table_entry(table, renamed) {
            Ok(Some(_)) => None,
            Ok(None) => Some(internal(format!(
                "{} was changed by another statement while this one ran; retry",
                quoted(&table.namespace, &table.name)
            ))),
            Err(e) => Some(e),
        };
        if let Some(e) = failed {
            if let Some((target, source)) = moved {
                self.move_back(&target, &source)?;
            }
            return Err(e);
        }
        self.empty_frame().await
    }
}

/// The table a wrong-kind `ALTER VIEW` refusal names: Spark prints the database and the table as the statement
/// wrote them, and the current database when it wrote none.
pub(super) fn written_view_target(written: &DdlName, name: &TableName) -> String {
    let DdlName::Parts(n) = written else {
        return name.quoted();
    };
    let mut parts = n.parts.iter().rev().map(|p| p.value.clone());
    let table = parts.next().unwrap_or_else(|| name.name.clone());
    let namespace = parts.next().unwrap_or_else(|| name.namespace.clone());
    quoted(&namespace, &table)
}
