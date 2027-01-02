// SPDX-License-Identifier: Apache-2.0
//! `DROP [TEMPORARY] FUNCTION` and `REFRESH FUNCTION`, with Spark's refusals of built-in,
//! temporary and `system` names, which changed in Spark 4.2; and the `session` qualifier of a
//! temporary view in `UNCACHE` / `REFRESH TABLE`.

use krishiv_common::error::{
    CannotLoadFunctionClass, ErrorClass, ExpectPersistentFunctionNotTemp, ForbiddenOperation,
    KrishivError, LegacyErrorTemp1017, LegacyErrorTemp1255, LegacyErrorTemp1256,
    LegacyErrorTemp1257, RoutineNotFound, UnresolvedRoutine,
};
use krishiv_plan::analyzer::{
    FunctionLookup, SparkProfile, TableFunctionKind, TableFunctionLookup, TableFunctionRegistry,
};
use krishiv_sql::ast::{DdlName, DropFunction, ObjectName};

use crate::dataframe::DataFrame;
use crate::session::{QueryEnv, Session, internal};
use crate::store::CatalogStore;
use crate::table_commands::{TableName, nested_namespace};

/// The schema `session` and `system.session` name from Spark 4.2 on.
const SESSION: &str = "session";
/// The catalog of the `session` and `builtin` schemas.
const SYSTEM: &str = "system";

impl Session {
    /// Whether the profile takes `session.` names for temporary objects (Spark 4.2 on).
    pub(crate) fn session_qualifier(&self) -> bool {
        self.state.profile >= SparkProfile::V4_2
    }

    /// The temporary view that `parts`, written `session.view` or `system.session.view`, names in a
    /// command (4.2 on), by its bare name; `None` where they are not written so or there is no such
    /// view, and then they name a table of a database `session`.
    pub(crate) fn session_view_target(
        &self,
        parts: &[String],
        env: &QueryEnv,
    ) -> Result<Option<TableName>, KrishivError> {
        if self.session_qualifier()
            && let Some(view) = crate::catalog::session_view_name(parts)
            // A hidden name, a global view's key or a Python source's derived name is never written
            // behind the qualifier.
            && !crate::catalog::is_unwritable_view_name(view)
            && self
                .state
                .catalog
                .exists(view, env.analysis.conf.case_sensitive)
        {
            let bare = [view.to_owned()];
            let mut target = TableName::resolve(&bare, &self.namespace_for(&bare, env)?, env)?;
            target.session_view = true;
            return Ok(Some(target));
        }
        Ok(None)
    }

    /// [`Self::table_name`] for a command that takes such a temporary view before a table:
    /// `INSERT`, `DROP TABLE`, `DESCRIBE` and `SHOW COLUMNS`.
    pub(crate) fn table_or_session_view(
        &self,
        name: &DdlName,
        env: &QueryEnv,
    ) -> Result<TableName, KrishivError> {
        let parts = crate::access::ddl_parts(name, env)?;
        match self.session_view_target(&parts, env)? {
            Some(view) => Ok(view),
            None => self.table_name(name, env),
        }
    }

    /// Whether `name` is a built-in scalar, aggregate, window or generator function.
    pub(crate) fn is_builtin_function(&self, name: &str) -> bool {
        let qualified = [SYSTEM.to_owned(), "builtin".to_owned(), name.to_owned()];
        !self.is_table_only_function(name)
            && !self.state.sql_functions.snapshot().dropped_table(name)
            && (krishiv_plan::function::Builtin::from_name(name).is_some()
                || !matches!(
                    self.state.functions.lookup(&qualified, self.state.profile),
                    FunctionLookup::NotFound
                ))
    }

    /// Whether `name` is a built-in function that is only a table function.
    pub(crate) fn is_table_only_function(&self, name: &str) -> bool {
        matches!(
            self.table_functions().lookup(name, self.state.profile),
            TableFunctionLookup::Found(TableFunctionKind::Range | TableFunctionKind::SqlKeywords)
        )
    }

    /// Whether the session has a temporary function `name`: a SQL one or a registered UDF.
    fn is_temporary_function(&self, name: &str) -> bool {
        let qualified = [SESSION.to_owned(), name.to_owned()];
        self.state.sql_functions.snapshot().get(name).is_some()
            || !matches!(
                self.state.functions.lookup(&qualified, self.state.profile),
                FunctionLookup::NotFound
            )
    }

    /// Whether the session's temporary function `name` is a Python or WebAssembly function: not a native UDF
    /// alone, and no SQL temporary function or built-in.
    fn is_registration_only(&self, name: &str) -> bool {
        self.state.sql_functions.snapshot().get(name).is_none()
            && !self.is_builtin_function(name)
            && !self.is_table_only_function(name)
            && (self.state.python_udfs.get(name).is_some()
                || self.state.wasm_udfs.get(name).is_some())
    }

    /// Runs `DROP [TEMPORARY] FUNCTION [IF EXISTS] name`, returning an empty frame as in Spark.
    /// Functions that call the dropped one fail when next used. Before Spark 4.2 `TEMPORARY` with
    /// a built-in table function (`range`, `sql_keywords`) takes it out of the session.
    ///
    /// # Errors
    /// For a built-in function: `FORBIDDEN_OPERATION` (before Spark 4.2
    /// `_LEGACY_ERROR_TEMP_1255` with `TEMPORARY`, `_LEGACY_ERROR_TEMP_1017` without). Without
    /// `TEMPORARY`, for a temporary function `EXPECT_PERSISTENT_FUNCTION_NOT_TEMP` (Spark 4.3)
    /// or `_LEGACY_ERROR_TEMP_1017`. For a function nobody defines, unless `IF EXISTS`:
    /// `ROUTINE_NOT_FOUND` (before 4.2 `UNRESOLVED_ROUTINE` without `TEMPORARY`).
    pub(crate) async fn exec_drop_function(
        &self,
        f: &DropFunction,
    ) -> Result<DataFrame, KrishivError> {
        if f.temporary {
            self.drop_temporary_function(f)?;
        } else {
            self.drop_stored_function(f).await?;
        }
        self.empty_frame().await
    }

    fn drop_temporary_function(&self, f: &DropFunction) -> Result<(), KrishivError> {
        // The parser admits a qualifier only from Spark 4.2 and only the session's.
        let Some(name) = f.name.parts.last().map(|p| p.value.as_str()) else {
            return Err(internal("a function without a name".to_owned()));
        };
        if self.state.sql_functions.drop_function(name)
            || self.state.python_udfs.drop_function(name)
            || self.state.wasm_udfs.drop_function(name)
        {
            return Ok(());
        }
        if self.session_qualifier() {
            if f.if_exists {
                return Ok(());
            }
            if self.is_builtin_function(name) || self.is_table_only_function(name) {
                return Err(forbidden("DROP", name));
            }
        } else if self.is_table_only_function(name) {
            self.state.sql_functions.drop_table_function(name);
            return Ok(());
        } else if self.is_builtin_function(name) {
            return Err(LegacyErrorTemp1255 {
                function_name: name.to_owned(),
            }
            .into());
        }
        if f.if_exists {
            return Ok(());
        }
        Err(RoutineNotFound {
            routine_name: quote(name),
        }
        .into())
    }

    async fn drop_stored_function(&self, f: &DropFunction) -> Result<(), KrishivError> {
        let written = words(&f.name);
        self.refuse_system_function("DROP", &written)?;
        if let [name] = written.as_slice()
            && let Err(refusal) = self.refuse_unstored_drop(name)
        {
            // A persisted Python UDF is stored from a registration of its name in the session,
            // which does not keep it from being removed. Every other refusal stands.
            let stored = match self.persisted_functions() {
                Some(hook) if self.is_registration_only(name) => hook.exists(self, name).await?,
                _ => false,
            };
            if !stored {
                return Err(refusal);
            }
        }
        let (namespace, part) = match self.stored_function_name(&f.name.parts) {
            Ok(found) => found,
            Err(e) if e.error_class() == ErrorClass::SchemaNotFound => {
                return if f.if_exists {
                    Ok(())
                } else if self.session_qualifier() {
                    Err(e)
                } else {
                    Err(self.unresolved_function(&written))
                };
            }
            Err(e) => return Err(e),
        };
        if self
            .state
            .catalog
            .store
            .drop_function(&namespace, &part.value)
        {
            return Ok(());
        }
        // Not a SQL function of the catalog: a persisted Python UDF of the same name.
        if written.len() == 1
            && let Some(hook) = self.persisted_functions()
            && hook.exists(self, &part.value).await?
        {
            return hook.remove(self, &part.value).await;
        }
        if f.if_exists {
            Ok(())
        } else if self.session_qualifier() {
            Err(not_found(&[namespace, part.value.clone()]))
        } else {
            Err(self.unresolved_function(&written))
        }
    }

    /// What `DROP FUNCTION name` refuses before it looks in the catalog: a built-in or a
    /// temporary function, `IF EXISTS` or not.
    fn refuse_unstored_drop(&self, name: &str) -> Result<(), KrishivError> {
        let builtin = self.is_builtin_function(name);
        if !self.session_qualifier() {
            // Of the table functions, Spark before 4.2 refuses `range` here and no other.
            let range = name.eq_ignore_ascii_case("range") && self.is_table_only_function(name);
            if builtin || range || self.is_temporary_function(name) {
                return Err(expects_persistent(
                    name,
                    "DROP FUNCTION",
                    " Please use fully qualified identifier to drop the persistent function.",
                ));
            }
            return Ok(());
        }
        if builtin || self.is_table_only_function(name) {
            return Err(forbidden("DROP", name));
        }
        if !self.is_temporary_function(name) {
            return Ok(());
        }
        let hint = " Please use DROP TEMPORARY FUNCTION to drop a temporary function.";
        if self.state.profile >= SparkProfile::V4_3 {
            return Err(ExpectPersistentFunctionNotTemp {
                function_name: quote(name),
                operation: "DROP FUNCTION".to_owned(),
                alternative: hint.to_owned(),
            }
            .into());
        }
        Err(expects_persistent(name, "DROP FUNCTION", hint))
    }

    /// `REFRESH FUNCTION name`. A function holds no cache, so only the refusals happen.
    ///
    /// # Errors
    /// For a built-in or temporary function: `_LEGACY_ERROR_TEMP_1256` / `1257` (before Spark
    /// 4.2 `_LEGACY_ERROR_TEMP_1017`), and `FORBIDDEN_OPERATION` for `system.builtin`. For a
    /// stored SQL function `CANNOT_LOAD_FUNCTION_CLASS`, as Spark, which looks for its class. For
    /// a function nobody defines: `ROUTINE_NOT_FOUND` (before 4.2 `UNRESOLVED_ROUTINE`).
    pub(crate) async fn refresh_function(&self, name: &ObjectName) -> Result<(), KrishivError> {
        let written = words(name);
        self.refuse_system_function("REFRESH", &written)?;
        self.refuse_nested_name(&written)?;
        // A declared catalog's function: nothing of it is held here.
        if let [catalog, _, _] = written.as_slice()
            && !catalog.eq_ignore_ascii_case(crate::catalog::CATALOG)
        {
            return Ok(());
        }
        if let [only] = written.as_slice() {
            let builtin = self.is_builtin_function(only)
                || (self.session_qualifier() && self.is_table_only_function(only));
            let temporary = self.is_temporary_function(only);
            if !self.session_qualifier() {
                if builtin || temporary {
                    return Err(expects_persistent(only, "REFRESH FUNCTION", ""));
                }
            } else if builtin {
                return Err(LegacyErrorTemp1256 {
                    function_name: only.clone(),
                }
                .into());
            } else if temporary {
                return Err(LegacyErrorTemp1257 {
                    function_name: only.clone(),
                }
                .into());
            }
        }
        let missing = match self.stored_function_name(&name.parts) {
            Ok((namespace, part)) => {
                let functions = self.state.catalog.store.functions();
                if functions.get(&namespace, &part.value).is_some() {
                    return Err(CannotLoadFunctionClass {
                        class_name: "sqlFunction.".to_owned(),
                        function_name: quote_all(&[
                            crate::catalog::CATALOG.to_owned(),
                            namespace,
                            part.value.clone(),
                        ]),
                    }
                    .into());
                }
                if written.len() == 1
                    && let Some(hook) = self.persisted_functions()
                    && hook.exists(self, &part.value).await?
                {
                    return Ok(());
                }
                vec![namespace, part.value.clone()]
            }
            Err(e) if e.error_class() == ErrorClass::SchemaNotFound => written.clone(),
            Err(e) => return Err(e),
        };
        Err(if self.session_qualifier() {
            not_found(&missing)
        } else {
            self.unresolved_function(&written)
        })
    }

    /// `system.<schema>.<function>` names no stored function: `FORBIDDEN_OPERATION` for a
    /// built-in one from Spark 4.2 on, else `REQUIRES_SINGLE_PART_NAMESPACE`.
    fn refuse_system_function(
        &self,
        statement: &str,
        written: &[String],
    ) -> Result<(), KrishivError> {
        match written {
            [system, schema, name] if system.eq_ignore_ascii_case(SYSTEM) => {
                if self.session_qualifier() && schema.eq_ignore_ascii_case("builtin") {
                    Err(forbidden(statement, name))
                } else {
                    Err(nested_namespace(written))
                }
            }
            _ => Ok(()),
        }
    }

    fn unresolved_function(&self, written: &[String]) -> KrishivError {
        UnresolvedRoutine {
            routine_name: quote_all(written),
            search_path: self.search_path(),
        }
        .into()
    }

    /// The temporary view `parts` names as `session.view` or `system.session.view` (Spark 4.2
    /// on), which comes before a database named `session`.
    pub(crate) fn session_view<'a>(&self, parts: &'a [String]) -> Option<&'a String> {
        let view = match parts {
            [session, view] if session.eq_ignore_ascii_case(SESSION) => view,
            [system, session, view]
                if system.eq_ignore_ascii_case(SYSTEM) && session.eq_ignore_ascii_case(SESSION) =>
            {
                view
            }
            _ => return None,
        };
        let case_sensitive = self.query_env().analysis.conf.case_sensitive;
        (self.session_qualifier()
            && !crate::catalog::is_reserved_view_name(view)
            && self.state.catalog.exists(view, case_sensitive))
        .then_some(view)
    }

    /// `REQUIRES_SINGLE_PART_NAMESPACE` for a `system.x.table` name that is no temporary view.
    /// Spark 4.2 on lets `UNCACHE TABLE` call a missing `system.session` view not found.
    pub(crate) fn refuse_system_table(
        &self,
        parts: &[String],
        uncache: bool,
    ) -> Result<(), KrishivError> {
        match parts {
            [system, schema, _]
                if system.eq_ignore_ascii_case(SYSTEM)
                    && !(uncache
                        && self.session_qualifier()
                        && schema.eq_ignore_ascii_case(SESSION)) =>
            {
                Err(nested_namespace(parts))
            }
            _ => Ok(()),
        }
    }
}

/// The parts of `name` as written.
fn words(name: &ObjectName) -> Vec<String> {
    name.parts.iter().map(|p| p.value.clone()).collect()
}

/// A name as Spark quotes it in errors: `` `name` ``.
fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Every part of a name as Spark quotes it in errors: `` `a`.`b` ``.
fn quote_all(parts: &[String]) -> String {
    parts.iter().map(|p| quote(p)).collect::<Vec<_>>().join(".")
}

fn not_found(parts: &[String]) -> KrishivError {
    RoutineNotFound {
        routine_name: quote_all(parts),
    }
    .into()
}

fn forbidden(statement: &str, function: &str) -> KrishivError {
    ForbiddenOperation {
        statement: statement.to_owned(),
        object_type: "FUNCTION".to_owned(),
        object_name: quote(function),
    }
    .into()
}

/// `_LEGACY_ERROR_TEMP_1017`: `command` takes a stored function.
fn expects_persistent(name: &str, command: &str, hint: &str) -> KrishivError {
    LegacyErrorTemp1017 {
        name: name.to_owned(),
        cmd: command.to_owned(),
        hint_str: hint.to_owned(),
    }
    .into()
}
