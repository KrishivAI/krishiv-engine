// SPDX-License-Identifier: Apache-2.0
//! Renaming a temporary view, and the refusal of a rename into another database.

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
            return self.rename_global_view(name, to, env).await.map(Some);
        }
        if self.temp_entry_of(name, env) {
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
        let case_sensitive = env.analysis.conf.case_sensitive;
        match self
            .state
            .catalog
            .rename_table(&name.name, &target.name, case_sensitive)
        {
            TempRename::Renamed => {
                self.state.cache.forget_table(&name.name);
                self.state.cache.forget_table(&target.name);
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
        let target = self.table_name(to, env)?;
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
            TempRename::Renamed => self.empty_frame().await,
            TempRename::Missing => Err(name.not_found(self.search_path())),
            TempRename::Taken => Err(krishiv_common::error::TableOrViewAlreadyExists {
                relation_name: format!("`{}`", target.name.replace('`', "``")),
            }
            .into()),
        }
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
