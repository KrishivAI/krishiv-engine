// SPDX-License-Identifier: Apache-2.0
//! The Iceberg maintenance procedures behind `CALL cat.system.<name>(..)` (design P3-T027
//! PR-36e): [`procedure`] gives the `system` procedures of this build, with Iceberg's
//! parameter lists in Java's order; `expire_snapshots` (`expire.rs`), `remove_orphan_files` and
//! `rewrite_manifests` (`rewrite_manifests.rs`) and `rewrite_position_delete_files`
//! (`rewrite_deletes.rs`) run here, as does `convert_equality_deletes` (`convert_deletes.rs`,
//! Krishiv's own: Iceberg's Spark procedures have none); `rewrite_data_files` and
//! `compute_table_stats` (`table_stats.rs`) in the session;
//! the procedures that move `main` or a branch, and `ancestors_of`, change refs only (`refs.rs`);
//! `register_table` makes a table from an existing metadata file (`register.rs`);
//! `cherrypick_snapshot` and `publish_changes` do so too, or copy the snapshot (`cherrypick.rs`);
//! a name outside this build is refused.

use std::fmt;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::{
    KrishivError, KrishivIcebergProcedureArgument, KrishivUnsupportedFeature,
};
use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::procedure::{
    Procedure, ProcedureContext, ProcedureParameter, ProcedureSource, ProcedureType, ProcedureValue,
};

use super::sink::{WriteTarget, io_clock};
use super::storage::StorageRegistration;
use super::table::{IcebergMetadata, IcebergTable};
use super::validate::DEFAULT_MAX_INTERVENING;
use super::write::DEFAULT_MAX_OPEN_FILES;

pub(crate) mod add_files;
pub(crate) mod alter;
pub(crate) mod cherrypick;
pub(crate) mod convert_deletes;
pub(crate) mod curve;
pub(crate) mod expire;
pub(crate) mod orphans;
pub(crate) mod paths;
pub(crate) mod refs;
pub(crate) mod register;
pub(crate) mod rewrite_deletes;
pub(crate) mod rewrite_deletes_plan;
pub(crate) mod rewrite_manifests;
pub(crate) mod rewrite_options;
pub(crate) mod rewrite_plan;
pub(crate) mod snapshot;
pub(crate) mod sort_order;
pub(crate) mod table_stats;

/// `(name, location)` of each other table of a namespace.
pub type SiblingLocations = Vec<(String, String)>;

/// Where a procedure finds its table: the catalog that serves `CALL cat.system.p(table => ..)`.
pub trait ProcedureTables: fmt::Debug + Send + Sync {
    /// The table `name` (`ns.t`, as the call wrote it) of the catalog, loaded to commit through
    /// the catalog's commit endpoint.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_TABLE_NOT_FOUND`, or the catalog's failure.
    fn open<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>>;

    /// The current metadata of the table `name`, for a procedure that only reads it: no write
    /// access is needed. The default opens the table to commit; a catalog that can be read-only
    /// answers without that.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_TABLE_NOT_FOUND`, or the catalog's failure.
    fn metadata<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<IcebergMetadata, KrishivError>> {
        Box::pin(async move {
            let (committer, _, _) = self.open(name).await?.maintenance_parts(io_clock)?;
            Ok(IcebergMetadata::of(committer.load(true).await?))
        })
    }

    /// The other tables of `name`'s namespace as `(name, location)`, for `remove_orphan_files`'s
    /// nested-table check (design 36e §4.4); `None` when the catalog cannot list (the check is
    /// then skipped with a warning).
    ///
    /// # Errors
    /// The catalog's failure.
    fn sibling_locations<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SiblingLocations>, KrishivError>> {
        let _ = name;
        Box::pin(async { Ok(None) })
    }

    /// The storage `register_table` reads `name`'s metadata file through before the catalog is
    /// asked, and the most bytes one metadata file may have (`krishiv.catalog.maxMetadataBytes`).
    ///
    /// # Errors
    /// A name that cannot be a table of the catalog, or a catalog that registers no table.
    fn register_storage(&self, name: &str) -> Result<(StorageRegistration, u64), KrishivError> {
        let _ = name;
        Err(unsupported("register_table"))
    }

    /// Makes the table `name` from the existing metadata file `metadata_file`, and returns the new
    /// table's metadata as the catalog answered it. The table is not opened, so no write access is
    /// needed. The request is never sent again after an answer that does not say whether it applied.
    ///
    /// # Errors
    /// A table that exists, a namespace that does not, or the catalog's failure.
    fn register<'a>(
        &'a self,
        name: &'a str,
        metadata_file: &'a str,
    ) -> BoxFuture<'a, Result<IcebergMetadata, KrishivError>> {
        let _ = (name, metadata_file);
        Box::pin(async { Err(unsupported("register_table")) })
    }

    /// The session catalog's table `name` (as the call wrote it) whose files `add_files` imports;
    /// `None` when there is no such table.
    ///
    /// # Errors
    /// The catalog's failure.
    fn source_table<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<add_files::SourceTable>, KrishivError>> {
        let _ = name;
        Box::pin(async { Ok(None) })
    }

    /// The new table `name` of the catalog, staged: nothing exists until the first commit through the returned
    /// table's committer, which creates the table together with what it commits, and fails when a table of that
    /// name exists by then.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` when the catalog cannot stage a table; a missing namespace, a table that
    /// exists, or the catalog's failure.
    fn stage_table<'a>(
        &'a self,
        name: &'a str,
        table: snapshot::NewTable,
    ) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        let _ = (name, table);
        Box::pin(async { Err(unsupported("snapshot")) })
    }
}

const fn req(name: &'static str, data_type: ProcedureType) -> ProcedureParameter {
    ProcedureParameter {
        name,
        data_type,
        required: true,
    }
}

const fn opt(name: &'static str, data_type: ProcedureType) -> ProcedureParameter {
    ProcedureParameter {
        name,
        data_type,
        required: false,
    }
}

use ProcedureType as T;

const EXPIRE_SNAPSHOTS: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("older_than", T::Timestamp),
    opt("retain_last", T::Int),
    opt("max_concurrent_deletes", T::Int),
    opt("stream_results", T::Boolean),
    opt("snapshot_ids", T::LongArray),
    opt("clean_expired_metadata", T::Boolean),
];
const REWRITE_MANIFESTS: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("use_caching", T::Boolean),
    opt("spec_id", T::Int),
    opt("sort_by", T::StringArray),
];
const REWRITE_POSITION_DELETE_FILES: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("options", T::StringMap),
    opt("where", T::String),
];
/// Krishiv's own procedure; it takes no `where`.
const CONVERT_EQUALITY_DELETES: &[ProcedureParameter] =
    &[req("table", T::String), opt("options", T::StringMap)];
const REWRITE_DATA_FILES: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("strategy", T::String),
    opt("sort_order", T::String),
    opt("options", T::StringMap),
    opt("where", T::String),
    opt("branch", T::String),
];
const ADD_FILES: &[ProcedureParameter] = &[
    req("table", T::String),
    req("source_table", T::String),
    opt("partition_filter", T::StringMap),
    opt("check_duplicate_files", T::Boolean),
    opt("parallelism", T::Int),
];
const MIGRATE: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("properties", T::StringMap),
    opt("drop_backup", T::Boolean),
    opt("backup_table_name", T::String),
    opt("parallelism", T::Int),
    opt("ignore_missing_files", T::Boolean),
];
const COMPUTE_TABLE_STATS: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("snapshot_id", T::Long),
    opt("columns", T::StringArray),
];
const REMOVE_ORPHAN_FILES: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("older_than", T::Timestamp),
    opt("location", T::String),
    opt("dry_run", T::Boolean),
    opt("max_concurrent_deletes", T::Int),
    opt("file_list_view", T::String),
    opt("equal_schemes", T::StringMap),
    opt("equal_authorities", T::StringMap),
    opt("prefix_mismatch_mode", T::String),
    opt("prefix_listing", T::Boolean),
    opt("stream_results", T::Boolean),
];

/// `op` is `create` or `drop`; `kind` `branch` or `tag`; `mode` is `create`, `if_not_exists`,
/// `replace` or `create_or_replace` for `create`, `if_exists` or `must_exist` for `drop`.
const ALTER_REFS_PARAMETERS: &[ProcedureParameter] = &[
    req("table", T::String),
    req("op", T::String),
    req("kind", T::String),
    req("name", T::String),
    req("mode", T::String),
    opt("snapshot_id", T::Long),
    opt("retain_ms", T::Long),
    opt("min_snapshots", T::Long),
    opt("max_snapshot_age_ms", T::Long),
];
const FAST_FORWARD: &[ProcedureParameter] = &[
    req("table", T::String),
    req("branch", T::String),
    req("to", T::String),
];
const SET_CURRENT_SNAPSHOT: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("snapshot_id", T::Long),
    opt("ref", T::String),
];
const ROLLBACK_TO_SNAPSHOT: &[ProcedureParameter] =
    &[req("table", T::String), req("snapshot_id", T::Long)];
const ROLLBACK_TO_TIMESTAMP: &[ProcedureParameter] =
    &[req("table", T::String), req("timestamp", T::Timestamp)];
const CHERRYPICK_SNAPSHOT: &[ProcedureParameter] =
    &[req("table", T::String), req("snapshot_id", T::Long)];
const PUBLISH_CHANGES: &[ProcedureParameter] = &[req("table", T::String), req("wap_id", T::String)];
const ANCESTORS_OF: &[ProcedureParameter] = &[req("table", T::String), opt("snapshot_id", T::Long)];
const REGISTER_TABLE: &[ProcedureParameter] =
    &[req("table", T::String), req("metadata_file", T::String)];
/// `CreateChangelogViewProcedure`'s parameters.
const CREATE_CHANGELOG_VIEW: &[ProcedureParameter] = &[
    req("table", T::String),
    opt("changelog_view", T::String),
    opt("options", T::StringMap),
    opt("compute_updates", T::Boolean),
    opt("identifier_columns", T::StringArray),
    opt("net_changes", T::Boolean),
];

/// Spark's candidate order of each procedure's parameter names (`Seq(..).toSet.toSeq` in Scala
/// 2.13, printed by a Spark 4.1.0 + Iceberg 1.12.0 run, 2026-11-23, and checked through the
/// proposals of an equidistant unknown name). `rewrite_manifests` has four names: its signature
/// order.
const EXPIRE_SNAPSHOTS_ORDER: &[&str] = &[
    "stream_results",
    "clean_expired_metadata",
    "older_than",
    "max_concurrent_deletes",
    "table",
    "retain_last",
    "snapshot_ids",
];
const REWRITE_DATA_FILES_ORDER: &[&str] = &[
    "branch",
    "options",
    "strategy",
    "where",
    "sort_order",
    "table",
];
const REMOVE_ORPHAN_FILES_ORDER: &[&str] = &[
    "prefix_listing",
    "location",
    "stream_results",
    "equal_schemes",
    "file_list_view",
    "dry_run",
    "equal_authorities",
    "max_concurrent_deletes",
    "table",
    "prefix_mismatch_mode",
    "older_than",
];
/// Printed by a Spark 4.1.0 run (2026-12-31), as the orders above.
const CREATE_CHANGELOG_VIEW_ORDER: &[&str] = &[
    "changelog_view",
    "compute_updates",
    "identifier_columns",
    "table",
    "options",
    "net_changes",
];
/// Computed with Scala 2.13's `HashSet` hashing, which gives the printed orders above.
const ADD_FILES_ORDER: &[&str] = &[
    "parallelism",
    "check_duplicate_files",
    "partition_filter",
    "source_table",
    "table",
];
/// Computed as `ADD_FILES_ORDER` is.
const MIGRATE_ORDER: &[&str] = &[
    "parallelism",
    "ignore_missing_files",
    "properties",
    "drop_backup",
    "backup_table_name",
    "table",
];

/// `SnapshotTableProcedure`'s parameters.
const SNAPSHOT: &[ProcedureParameter] = &[
    req("source_table", T::String),
    req("table", T::String),
    opt("location", T::String),
    opt("properties", T::StringMap),
    opt("parallelism", T::Int),
    opt("ignore_missing_files", T::Boolean),
];
/// Computed as `ADD_FILES_ORDER` is.
const SNAPSHOT_ORDER: &[&str] = &[
    "parallelism",
    "location",
    "ignore_missing_files",
    "source_table",
    "properties",
    "table",
];

/// `changes` is the JSON form of the plan's `TableChange` list (`table_changes_to_json`); `case_sensitive` is how the
/// names of columns match (default: ignoring case).
const ALTER_TABLE_PARAMETERS: &[ProcedureParameter] = &[
    req("table", T::String),
    req("changes", T::String),
    opt("case_sensitive", T::Boolean),
];

/// The procedures of an Iceberg catalog's `system` namespace.
const NAMES: [&str; 21] = [
    "add_files",
    "migrate",
    "snapshot",
    "expire_snapshots",
    "rewrite_manifests",
    "rewrite_data_files",
    "rewrite_position_delete_files",
    "convert_equality_deletes",
    "remove_orphan_files",
    "compute_table_stats",
    "fast_forward",
    "set_current_snapshot",
    "rollback_to_snapshot",
    "rollback_to_timestamp",
    "ancestors_of",
    "register_table",
    "cherrypick_snapshot",
    "publish_changes",
    "create_changelog_view",
    ALTER_REFS,
    ALTER_TABLE,
];

/// The internal procedure behind `ALTER TABLE .. CREATE|REPLACE|DROP BRANCH|TAG`: the session fills
/// its arguments from the statement. It changes what `CALL` of its name does no more than the
/// statement does (the same privilege, the same commit).
pub(crate) const ALTER_REFS: &str = "__alter_refs";

/// The internal procedure behind the other `ALTER TABLE` statements and `COMMENT ON TABLE`, filled
/// by the session as `ALTER_REFS` is.
pub(crate) const ALTER_TABLE: &str = "__alter_table";

/// The procedure `name` (lower-case) over `tables`; `None` for a name Iceberg's `system`
/// namespace does not have in this build (Spark's other procedures are not offered).
#[must_use]
pub fn procedure(name: &str, tables: Arc<dyn ProcedureTables>) -> Option<Arc<dyn Procedure>> {
    let name = NAMES.iter().copied().find(|n| *n == name)?;
    Some(Arc::new(Maintenance { name, tables }))
}

struct Maintenance {
    name: &'static str,
    tables: Arc<dyn ProcedureTables>,
}

impl fmt::Debug for Maintenance {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Maintenance")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

fn unsupported(name: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("the Iceberg procedure {name} (not in this build yet)"),
    }
    .into()
}

fn long(v: &ProcedureValue) -> Option<i64> {
    match v {
        ProcedureValue::Long(n) => Some(*n),
        _ => None,
    }
}

/// A required identifier argument, refused as Iceberg's `BaseProcedure` does.
fn identifier_argument<'a>(v: &'a ProcedureValue, name: &str) -> Result<&'a str, KrishivError> {
    let message = match v {
        ProcedureValue::String(s) if !s.is_empty() => return Ok(s),
        ProcedureValue::String(_) => {
            format!("Cannot handle an empty identifier for parameter '{name}'")
        }
        _ => format!("Parameter '{name}' is not set"),
    };
    Err(KrishivIcebergProcedureArgument { message }.into())
}

/// The answer of `migrate`, which replaces a table of the session catalog in place. Every catalog
/// that offers these procedures is an Iceberg catalog of its own, where Spark refuses the call
/// before it reads the other arguments or looks the table up.
fn refuse_migrate(args: &[ProcedureValue], catalog: &str) -> KrishivError {
    let message = match args.first() {
        Some(ProcedureValue::String(table)) if !table.is_empty() => format!(
            "Cannot migrate a table from a non-Iceberg Spark Session Catalog. Found {catalog} of \
             class org.apache.iceberg.spark.SparkCatalog as the source catalog."
        ),
        _ => "Cannot handle an empty identifier for argument table".to_owned(),
    };
    KrishivIcebergProcedureArgument { message }.into()
}

/// `max_concurrent_deletes`, checked as Iceberg's `Preconditions` do.
fn check_concurrency(v: &ProcedureValue) -> Result<(), KrishivError> {
    if let Some(n) = long(v)
        && n <= 0
    {
        return Err(KrishivIcebergProcedureArgument {
            message: format!("max_concurrent_deletes should have value > 0, value: {n}"),
        }
        .into());
    }
    Ok(())
}

impl Procedure for Maintenance {
    fn name(&self) -> &str {
        self.name
    }

    fn parameters(&self) -> &[ProcedureParameter] {
        match self.name {
            "add_files" => ADD_FILES,
            "migrate" => MIGRATE,
            "snapshot" => SNAPSHOT,
            "expire_snapshots" => EXPIRE_SNAPSHOTS,
            "rewrite_manifests" => REWRITE_MANIFESTS,
            "rewrite_data_files" => REWRITE_DATA_FILES,
            "rewrite_position_delete_files" => REWRITE_POSITION_DELETE_FILES,
            "convert_equality_deletes" => CONVERT_EQUALITY_DELETES,
            "compute_table_stats" => COMPUTE_TABLE_STATS,
            "fast_forward" => FAST_FORWARD,
            "set_current_snapshot" => SET_CURRENT_SNAPSHOT,
            "rollback_to_snapshot" => ROLLBACK_TO_SNAPSHOT,
            "rollback_to_timestamp" => ROLLBACK_TO_TIMESTAMP,
            "ancestors_of" => ANCESTORS_OF,
            "register_table" => REGISTER_TABLE,
            "cherrypick_snapshot" => CHERRYPICK_SNAPSHOT,
            "publish_changes" => PUBLISH_CHANGES,
            "create_changelog_view" => CREATE_CHANGELOG_VIEW,
            ALTER_REFS => ALTER_REFS_PARAMETERS,
            ALTER_TABLE => ALTER_TABLE_PARAMETERS,
            _ => REMOVE_ORPHAN_FILES,
        }
    }

    fn name_order(&self) -> Vec<&str> {
        match self.name {
            "add_files" => ADD_FILES_ORDER.to_vec(),
            "migrate" => MIGRATE_ORDER.to_vec(),
            "snapshot" => SNAPSHOT_ORDER.to_vec(),
            "expire_snapshots" => EXPIRE_SNAPSHOTS_ORDER.to_vec(),
            "rewrite_data_files" => REWRITE_DATA_FILES_ORDER.to_vec(),
            "remove_orphan_files" => REMOVE_ORPHAN_FILES_ORDER.to_vec(),
            "create_changelog_view" => CREATE_CHANGELOG_VIEW_ORDER.to_vec(),
            _ => self.parameters().iter().map(|p| p.name).collect(),
        }
    }

    fn modifies_table(&self) -> bool {
        !matches!(
            self.name,
            "remove_orphan_files" | "ancestors_of" | "register_table" | "create_changelog_view"
        )
    }

    fn creates_table(&self) -> bool {
        matches!(self.name, "register_table" | "snapshot")
    }

    fn reads_table(&self) -> bool {
        matches!(self.name, "ancestors_of" | "create_changelog_view")
    }

    fn read_path(&self, args: &[ProcedureValue]) -> Option<String> {
        if self.name != "register_table" {
            return None;
        }
        register::metadata_file(args).ok().map(str::to_owned)
    }

    fn source_table(&self, args: &[ProcedureValue]) -> Option<String> {
        let at = match self.name {
            "add_files" => 1,
            "snapshot" => 0,
            _ => return None,
        };
        match args.get(at) {
            Some(ProcedureValue::String(t)) => Some(t.clone()),
            _ => None,
        }
    }

    fn new_location(&self, args: &[ProcedureValue]) -> Option<String> {
        (self.name == "snapshot")
            .then(|| snapshot::location(args))
            .flatten()
    }

    fn table(&self, args: &[ProcedureValue]) -> Option<String> {
        match args.get(usize::from(self.name == "snapshot")) {
            Some(ProcedureValue::String(t)) => Some(t.clone()),
            _ => None,
        }
    }

    fn call<'a>(
        &'a self,
        ctx: &'a ProcedureContext,
        args: Vec<ProcedureValue>,
    ) -> BoxFuture<'a, Result<RecordBatch, KrishivError>> {
        Box::pin(async move {
            if self.name == "add_files" {
                return self.add_files(&args, ctx.source.as_ref()).await;
            }
            if self.name == "snapshot" {
                let files = snapshot::run(self.tables.as_ref(), ctx, &args).await?;
                return batch(
                    self.name,
                    vec![Field::new("imported_files_count", DataType::Int64, false)],
                    vec![Arc::new(Int64Array::from(vec![files]))],
                );
            }
            if self.name == "migrate" {
                return Err(refuse_migrate(&args, &ctx.catalog));
            }
            let table = table_argument(self.name, &args)?;
            match self.name {
                "expire_snapshots" => self.expire(table, &args, ctx.memory.as_ref()).await,
                "rewrite_data_files" | "compute_table_stats" => self.open_for_rewrite(table).await,
                "rewrite_manifests" => {
                    self.rewrite_manifests(table, &args, ctx.memory.as_ref())
                        .await
                }
                "rewrite_position_delete_files" => self.rewrite_deletes(table, &args, ctx).await,
                "convert_equality_deletes" => self.convert_deletes(table, &args, ctx).await,
                "remove_orphan_files" => self.orphans(table, &args, ctx.memory.as_ref()).await,
                "ancestors_of" => self.ancestors(table, &args).await,
                // The session makes the view, a query over `t.changes` (`krishiv-session`
                // `table_commands/changelog_view.rs`), and asks here for the identifier fields.
                "create_changelog_view" => self.identifier_fields(table).await,
                "register_table" => self.register(table, &args, ctx).await,
                "cherrypick_snapshot" | "publish_changes" => self.cherry_pick(table, &args).await,
                ALTER_REFS => self.alter_refs(table, &args).await,
                ALTER_TABLE => self.alter_table(table, &args).await,
                "fast_forward"
                | "set_current_snapshot"
                | "rollback_to_snapshot"
                | "rollback_to_timestamp" => self.move_ref(table, &args).await,
                other => Err(unsupported(other)),
            }
        })
    }
}

/// The name in a call's `table` argument. `register_table` reads its arguments with another of
/// Java's helpers than the older procedures, so its texts differ.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a `NULL` or empty name.
pub(in crate::iceberg_v0) fn table_argument<'a>(
    procedure: &str,
    args: &'a [ProcedureValue],
) -> Result<&'a str, KrishivError> {
    let message = match args.first() {
        Some(ProcedureValue::String(table)) if !table.is_empty() => return Ok(table),
        Some(ProcedureValue::String(_)) if procedure == "register_table" => {
            "Cannot handle an empty identifier for argument table"
        }
        _ if procedure == "register_table" => "Parameter 'table' is not set",
        _ => "Cannot handle an empty identifier for parameter 'table'",
    };
    Err(KrishivIcebergProcedureArgument {
        message: message.to_owned(),
    }
    .into())
}

impl Maintenance {
    /// `add_files`: the number of files added and, when the commit's summary has it, of partitions
    /// changed.
    async fn add_files(
        &self,
        args: &[ProcedureValue],
        session: Option<&ProcedureSource>,
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of `ADD_FILES`; checked in Java's order.
        let arg = |i: usize| args.get(i).unwrap_or(&ProcedureValue::Null);
        let table = identifier_argument(arg(0), "table")?;
        let source = identifier_argument(arg(1), "source_table")?;
        let filter = match arg(2) {
            ProcedureValue::StringMap(m) => m.clone(),
            _ => Vec::new(),
        };
        let check_duplicates = !matches!(arg(3), ProcedureValue::Boolean(false));
        let parallelism = match long(arg(4)) {
            None => 1,
            Some(n) => usize::try_from(n).ok().filter(|n| *n > 0).ok_or_else(|| {
                KrishivError::from(KrishivIcebergProcedureArgument {
                    message: "Parallelism should be larger than 0".to_owned(),
                })
            })?,
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let added = add_files::run(
            &add_files::Target {
                registered: &t.registered,
                table: committer.as_ref(),
                io: &io,
                clock: clock.as_ref(),
                max_metadata_bytes: t.max_metadata_bytes,
            },
            self.tables.as_ref(),
            session,
            &add_files::Request {
                source: source.to_owned(),
                filter,
                check_duplicates,
                ignore_missing_files: false,
                parallelism,
            },
        )
        .await?;
        batch(
            self.name,
            vec![
                Field::new("added_files_count", DataType::Int64, false),
                Field::new("changed_partition_count", DataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(vec![added.files])),
                Arc::new(Int64Array::from(vec![added.changed_partitions])),
            ],
        )
    }

    /// `ancestors_of`: the snapshots from the given one (the current one by default) back to the
    /// oldest the table still has, with their times in milliseconds.
    async fn ancestors(
        &self,
        table: &str,
        args: &[ProcedureValue],
    ) -> Result<RecordBatch, KrishivError> {
        let t = self.tables.open(table).await?;
        let (committer, _, _) = t.maintenance_parts(io_clock)?;
        let meta = committer.load(true).await?;
        let rows = refs::ancestors_of(&meta, args.get(1).and_then(long))?;
        let (ids, times): (Vec<i64>, Vec<i64>) = rows.into_iter().unzip();
        batch(
            self.name,
            vec![
                Field::new("snapshot_id", DataType::Int64, true),
                Field::new("timestamp", DataType::Int64, true),
            ],
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(times)),
            ],
        )
    }

    /// The names of the table's identifier fields, quoted as SQL writes a column, one per row.
    async fn identifier_fields(&self, table: &str) -> Result<RecordBatch, KrishivError> {
        let meta = self.tables.metadata(table).await?;
        let schema = meta.document().current_schema();
        // Bare where SQL allows it: the procedure's errors list the names so.
        let quoted = |name: &str| quote_if_needed(name, NameRule::Spark4).into_owned();
        let mut ids: Vec<i32> = schema.identifier_field_ids().collect();
        ids.sort_unstable();
        let names: Vec<String> = ids
            .into_iter()
            .filter_map(|id| {
                // A top-level field's name may hold a dot; a nested one is its path.
                let top = schema.as_struct().field_by_id(id);
                match top {
                    Some(f) => Some(quoted(&f.name)),
                    None => schema
                        .name_by_field_id(id)
                        .map(|path| path.split('.').map(quoted).collect::<Vec<_>>().join(".")),
                }
            })
            .collect();
        batch(
            self.name,
            vec![Field::new("identifier_field", DataType::Utf8, false)],
            vec![Arc::new(StringArray::from(names))],
        )
    }

    /// `cherrypick_snapshot` and `publish_changes`: one row, the picked snapshot and `main`'s
    /// current one after it.
    async fn cherry_pick(
        &self,
        table: &str,
        args: &[ProcedureValue],
    ) -> Result<RecordBatch, KrishivError> {
        let unset = |parameter: &str| -> KrishivError {
            KrishivIcebergProcedureArgument {
                message: format!("Parameter '{parameter}' is not set"),
            }
            .into()
        };
        let given = match (self.name, args.get(1)) {
            (_, Some(v @ (ProcedureValue::Long(_) | ProcedureValue::String(_)))) => v,
            ("publish_changes", _) => return Err(unset("wap_id")),
            _ => return Err(unset("snapshot_id")),
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let cx = super::commit::CommitContext {
            io: &io,
            clock: clock.as_ref(),
            max_metadata_bytes: t.max_metadata_bytes(),
        };
        let (source, current) = match given {
            ProcedureValue::Long(id) => cherrypick::pick(committer.as_ref(), cx, *id).await?,
            ProcedureValue::String(id) => cherrypick::publish(committer.as_ref(), cx, id).await?,
            _ => return Err(unset("snapshot_id")),
        };
        batch(
            self.name,
            vec![
                Field::new("source_snapshot_id", DataType::Int64, false),
                Field::new("current_snapshot_id", DataType::Int64, false),
            ],
            vec![
                Arc::new(Int64Array::from(vec![source])),
                Arc::new(Int64Array::from(vec![current])),
            ],
        )
    }

    /// The procedures that point `main` or a branch at another snapshot: one row, where it
    /// pointed before and points now.
    async fn move_ref(
        &self,
        table: &str,
        args: &[ProcedureValue],
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of each signature.
        let arg = |i: usize| args.get(i).unwrap_or(&ProcedureValue::Null);
        let text = |i: usize| match arg(i) {
            ProcedureValue::String(s) => Some(s.clone()),
            _ => None,
        };
        let missing = |parameter: &str| -> KrishivError {
            KrishivIcebergProcedureArgument {
                message: format!("{parameter} cannot be null"),
            }
            .into()
        };
        let change = match self.name {
            "fast_forward" => refs::RefChange::FastForward {
                branch: text(1).ok_or_else(|| missing("branch"))?,
                to: text(2).ok_or_else(|| missing("to"))?,
            },
            "set_current_snapshot" => match (long(arg(1)), text(2)) {
                (Some(snapshot_id), None) => refs::RefChange::SetCurrent { snapshot_id },
                (None, Some(name)) => refs::RefChange::SetCurrentRef { name },
                _ => {
                    return Err(KrishivIcebergProcedureArgument {
                        message: "Either snapshot_id or ref must be provided, not both".to_owned(),
                    }
                    .into());
                }
            },
            "rollback_to_snapshot" => refs::RefChange::RollbackTo {
                snapshot_id: long(arg(1)).ok_or_else(|| missing("snapshot_id"))?,
            },
            _ => refs::RefChange::RollbackToTime {
                timestamp_ms: match arg(1) {
                    ProcedureValue::TimestampMicros(us) => us.div_euclid(1000),
                    _ => return Err(missing("timestamp")),
                },
            },
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let cx = super::commit::CommitContext {
            io: &io,
            clock: clock.as_ref(),
            max_metadata_bytes: t.max_metadata_bytes(),
        };
        let moved = refs::change_refs(committer.as_ref(), cx, &change).await?;
        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        let (before, after, before_nullable) = match &change {
            refs::RefChange::FastForward { branch, .. } => {
                fields.push(Field::new("branch_updated", DataType::Utf8, false));
                columns.push(Arc::new(arrow_array::StringArray::from(vec![
                    branch.as_str(),
                ])));
                ("previous_ref", "updated_ref", true)
            }
            refs::RefChange::SetCurrent { .. } | refs::RefChange::SetCurrentRef { .. } => {
                ("previous_snapshot_id", "current_snapshot_id", true)
            }
            _ => ("previous_snapshot_id", "current_snapshot_id", false),
        };
        fields.push(Field::new(before, DataType::Int64, before_nullable));
        fields.push(Field::new(after, DataType::Int64, false));
        columns.push(Arc::new(Int64Array::from(vec![moved.before])));
        columns.push(Arc::new(Int64Array::from(vec![moved.after])));
        batch(self.name, fields, columns)
    }

    /// The other `ALTER TABLE` statements: one commit of schema and property updates, no rows.
    async fn alter_table(
        &self,
        table: &str,
        args: &[ProcedureValue],
    ) -> Result<RecordBatch, KrishivError> {
        let Some(ProcedureValue::String(text)) = args.get(1) else {
            return Err(KrishivIcebergProcedureArgument {
                message: "The changes of the table must be a JSON text".to_owned(),
            }
            .into());
        };
        let changes = krishiv_plan::analyzer::table_changes_from_json(text)
            .map_err(|message| KrishivIcebergProcedureArgument { message })?;
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let cx = super::commit::CommitContext {
            io: &io,
            clock: clock.as_ref(),
            max_metadata_bytes: t.max_metadata_bytes(),
        };
        let case_sensitive = matches!(args.get(2), Some(ProcedureValue::Boolean(true)));
        alter::alter_table(committer.as_ref(), cx, &changes, case_sensitive).await?;
        Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
    }

    /// `ALTER TABLE .. CREATE|REPLACE|DROP BRANCH|TAG`: one commit of ref updates, no rows.
    async fn alter_refs(
        &self,
        table: &str,
        args: &[ProcedureValue],
    ) -> Result<RecordBatch, KrishivError> {
        let text = |i: usize| match args.get(i) {
            Some(ProcedureValue::String(s)) => s.as_str(),
            _ => "",
        };
        let number = |i: usize| args.get(i).and_then(long);
        let refused = |message: String| -> KrishivError {
            KrishivIcebergProcedureArgument { message }.into()
        };
        // `CALL` reaches this procedure too, so every word is checked, not defaulted.
        let kind = match text(2) {
            "tag" => refs::RefKind::Tag,
            "branch" => refs::RefKind::Branch,
            other => return Err(refused(format!("Invalid ref kind: '{other}'"))),
        };
        let name = text(3).to_owned();
        if name.is_empty() {
            return Err(refused("A branch or tag name must not be empty".to_owned()));
        }
        let drop = match text(1) {
            "drop" => true,
            "create" => false,
            other => return Err(refused(format!("Invalid ref operation: '{other}'"))),
        };
        let change = if drop {
            refs::RefChange::Drop {
                kind,
                name,
                if_exists: match text(4) {
                    "if_exists" => true,
                    "must_exist" => false,
                    other => return Err(refused(format!("Invalid drop mode: '{other}'"))),
                },
            }
        } else {
            let min_snapshots_to_keep = number(7)
                .map(|n| {
                    i32::try_from(n)
                        .map_err(|_| refused(format!("Min snapshots to keep is out of range: {n}")))
                })
                .transpose()?;
            refs::RefChange::Put {
                kind,
                name,
                mode: match text(4) {
                    "if_not_exists" => refs::CreateMode::IfNotExists,
                    "replace" => refs::CreateMode::Replace,
                    "create_or_replace" => refs::CreateMode::CreateOrReplace,
                    "create" => refs::CreateMode::Create,
                    other => return Err(refused(format!("Invalid create mode: '{other}'"))),
                },
                snapshot_id: number(5),
                retention: refs::Retention {
                    max_ref_age_ms: number(6),
                    min_snapshots_to_keep,
                    max_snapshot_age_ms: number(8),
                },
            }
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let cx = super::commit::CommitContext {
            io: &io,
            clock: clock.as_ref(),
            max_metadata_bytes: t.max_metadata_bytes(),
        };
        refs::change_refs(committer.as_ref(), cx, &change).await?;
        Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
    }

    /// `rewrite_data_files` and `compute_table_stats` run in the session, which has the query
    /// context their scans and writes need (`krishiv-session` `table_commands/row_level/`:
    /// `rewrite_files.rs`, `table_stats.rs`); this call only
    /// opens the table for maintenance first, so the call gets the catalog's own refusals (a
    /// read-only catalog, vended credentials, a table the catalog does not know) exactly as
    /// `expire_snapshots` does, before any file is planned. No rows.
    async fn open_for_rewrite(&self, table: &str) -> Result<RecordBatch, KrishivError> {
        let t = self.tables.open(table).await?;
        t.maintenance_parts(io_clock)?;
        Ok(RecordBatch::new_empty(Arc::new(Schema::empty())))
    }

    /// `rewrite_manifests`: one row, `rewritten_manifests_count`, `added_manifests_count`
    /// (`int`, not null). `use_caching` is accepted and has no effect (it toggles a Spark
    /// `cache()`).
    async fn rewrite_manifests(
        &self,
        table: &str,
        args: &[ProcedureValue],
        memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of `REWRITE_MANIFESTS`.
        let arg = |i: usize| args.get(i).unwrap_or(&ProcedureValue::Null);
        let opts = rewrite_manifests::RewriteManifestsArgs {
            spec_id: long(arg(2)),
            sort_by: match arg(3) {
                ProcedureValue::StringArray(names) => Some(names.clone()),
                _ => None,
            },
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let done = rewrite_manifests::rewrite_manifests(
            committer.as_ref(),
            &io,
            clock.as_ref(),
            t.max_metadata_bytes(),
            &opts,
            memory,
        )
        .await?;
        rewrite_manifests_row(done)
    }

    /// `rewrite_position_delete_files`: one row, the files and bytes rewritten and added.
    async fn rewrite_deletes(
        &self,
        table: &str,
        args: &[ProcedureValue],
        ctx: &ProcedureContext,
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of `REWRITE_POSITION_DELETE_FILES`.
        let options = match args.get(1) {
            Some(ProcedureValue::StringMap(m)) => m.iter().cloned().collect(),
            _ => std::collections::BTreeMap::new(),
        };
        // Never run without the filter that was asked for: it would rewrite the whole table.
        if matches!(args.get(2), Some(ProcedureValue::String(_))) && ctx.filter.is_none() {
            return Err(krishiv_common::error::InternalError {
                message: format!("{}: the caller did not resolve where", self.name),
            }
            .into());
        }
        let t = self.tables.open(table).await?;
        let (committer, file_io, clock) = t.maintenance_parts(io_clock)?;
        let target = WriteTarget {
            committer,
            base: t.table.metadata().clone(),
            registered: t.registered.clone(),
            file_io,
            max_metadata_bytes: t.max_metadata_bytes(),
            max_open_files: DEFAULT_MAX_OPEN_FILES,
            statistics: false,
            max_intervening: DEFAULT_MAX_INTERVENING,
            branch: super::append::MAIN_BRANCH.to_owned(),
        };
        let done = rewrite_deletes::rewrite_position_delete_files(
            &target,
            clock.as_ref(),
            &options,
            ctx.filter.as_ref(),
            ctx.memory.as_ref(),
        )
        .await?;
        rewrite_deletes_row(&done)
    }

    /// `convert_equality_deletes`: one row, the delete files removed and added and the rows deleted.
    async fn convert_deletes(
        &self,
        table: &str,
        args: &[ProcedureValue],
        ctx: &ProcedureContext,
    ) -> Result<RecordBatch, KrishivError> {
        let options = match args.get(1) {
            Some(ProcedureValue::StringMap(m)) => m.iter().cloned().collect(),
            _ => std::collections::BTreeMap::new(),
        };
        let t = self.tables.open(table).await?;
        let (committer, file_io, clock) = t.maintenance_parts(io_clock)?;
        let target = WriteTarget {
            committer,
            branch: super::append::MAIN_BRANCH.to_owned(),
            base: t.table.metadata().clone(),
            registered: t.registered.clone(),
            file_io,
            max_metadata_bytes: t.max_metadata_bytes(),
            max_open_files: DEFAULT_MAX_OPEN_FILES,
            statistics: false,
            max_intervening: DEFAULT_MAX_INTERVENING,
        };
        let done = convert_deletes::convert_equality_deletes(
            &target,
            &t,
            clock.as_ref(),
            &options,
            ctx.memory.as_ref(),
        )
        .await?;
        convert_deletes_row(&done)
    }

    /// `remove_orphan_files`: one row per orphan file (`orphan_file_location`).
    async fn orphans(
        &self,
        table: &str,
        args: &[ProcedureValue],
        memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of `REMOVE_ORPHAN_FILES`.
        let arg = |i: usize| args.get(i).unwrap_or(&ProcedureValue::Null);
        check_concurrency(arg(4))?;
        let map = |v: &ProcedureValue| -> std::collections::BTreeMap<String, String> {
            match v {
                ProcedureValue::StringMap(m) => m.iter().cloned().collect(),
                _ => std::collections::BTreeMap::new(),
            }
        };
        for (i, name) in [(5, "file_list_view"), (9, "prefix_listing")] {
            let given = !matches!(
                arg(i),
                ProcedureValue::Null | ProcedureValue::Boolean(false)
            );
            if given {
                return Err(KrishivUnsupportedFeature {
                    feature: format!("remove_orphan_files with {name}"),
                }
                .into());
            }
        }
        let opts = orphans::OrphanArgs {
            older_than_ms: match arg(1) {
                ProcedureValue::TimestampMicros(us) => Some(us.div_euclid(1000)),
                _ => None,
            },
            location: match arg(2) {
                ProcedureValue::String(l) => Some(l.clone()),
                _ => None,
            },
            dry_run: matches!(arg(3), ProcedureValue::Boolean(true)),
            max_concurrent_deletes: long(arg(4)).and_then(|n| usize::try_from(n).ok()),
            equivalences: paths::Equivalences::with(&map(arg(6)), &map(arg(7))),
            mode: orphans::Mode::parse(match arg(8) {
                ProcedureValue::String(m) => Some(m.as_str()),
                _ => None,
            })?,
            stream_results: matches!(arg(10), ProcedureValue::Boolean(true)),
            siblings: None,
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let mut opts = opts;
        opts.siblings = self.tables.sibling_locations(table).await?;
        let list = |location: String| {
            let t = &t;
            async move { t.list_under(&location).await }
        };
        let done = orphans::remove(
            committer.as_ref(),
            &io,
            clock.as_ref(),
            &list,
            t.max_metadata_bytes(),
            memory,
            &opts,
        )
        .await?;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "orphan_file_location",
            DataType::Utf8,
            false,
        )]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::StringArray::from(done.orphans)) as ArrayRef],
        )
        .map_err(|e| {
            krishiv_common::error::InternalError {
                message: format!("the remove_orphan_files result: {e}"),
            }
            .into()
        })
    }

    async fn expire(
        &self,
        table: &str,
        args: &[ProcedureValue],
        memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
    ) -> Result<RecordBatch, KrishivError> {
        // The parameters, in the order of `EXPIRE_SNAPSHOTS`.
        let arg = |i: usize| args.get(i).unwrap_or(&ProcedureValue::Null);
        check_concurrency(arg(3))?;
        let opts = expire::ExpireArgs {
            // Timestamps arrive as microseconds and are truncated to milliseconds.
            older_than_ms: match arg(1) {
                ProcedureValue::TimestampMicros(us) => Some(us.div_euclid(1000)),
                _ => None,
            },
            retain_last: long(arg(2)),
            snapshot_ids: match arg(5) {
                ProcedureValue::LongArray(ids) => ids.clone(),
                _ => Vec::new(),
            },
            clean_expired_metadata: matches!(arg(6), ProcedureValue::Boolean(true)),
            max_concurrent_deletes: long(arg(3)).and_then(|n| usize::try_from(n).ok()),
            automatic: false,
        };
        let t = self.tables.open(table).await?;
        let (committer, io, clock) = t.maintenance_parts(io_clock)?;
        let done = expire::expire(
            committer.as_ref(),
            &io,
            clock.as_ref(),
            t.max_metadata_bytes(),
            &opts,
            memory,
        )
        .await?;
        let d = done.deleted;
        let names = [
            "deleted_data_files_count",
            "deleted_position_delete_files_count",
            "deleted_equality_delete_files_count",
            "deleted_manifest_files_count",
            "deleted_manifest_lists_count",
            "deleted_statistics_files_count",
        ];
        let values = [
            d.data_files,
            d.position_delete_files,
            d.equality_delete_files,
            d.manifests,
            d.manifest_lists,
            d.statistics_files,
        ];
        let schema = Arc::new(Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, true))
                .collect::<Vec<_>>(),
        ));
        let columns: Vec<ArrayRef> = values
            .iter()
            .map(|v| Arc::new(Int64Array::from(vec![*v])) as ArrayRef)
            .collect();
        RecordBatch::try_new(schema, columns).map_err(|e| {
            krishiv_common::error::InternalError {
                message: format!("the expire_snapshots result: {e}"),
            }
            .into()
        })
    }
}

/// The result of the procedure `name`.
fn batch(
    name: &str,
    fields: Vec<Field>,
    columns: Vec<ArrayRef>,
) -> Result<RecordBatch, KrishivError> {
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(|e| {
        krishiv_common::error::InternalError {
            message: format!("the {name} result: {e}"),
        }
        .into()
    })
}

/// A file count as the `int` column of a result row.
fn int(n: usize) -> Result<ArrayRef, KrishivError> {
    let n = i32::try_from(n).map_err(|_| krishiv_common::error::InternalError {
        message: format!("a file count of {n} exceeds the int range"),
    })?;
    Ok(Arc::new(arrow_array::Int32Array::from(vec![n])))
}

/// The result row of `rewrite_position_delete_files` (Java's two `int` and two `bigint` columns, not null).
fn rewrite_deletes_row(
    done: &rewrite_deletes::DeletesRewritten,
) -> Result<RecordBatch, KrishivError> {
    let long = |n: i64| -> ArrayRef { Arc::new(Int64Array::from(vec![n])) };
    batch(
        "rewrite_position_delete_files",
        vec![
            Field::new("rewritten_delete_files_count", DataType::Int32, false),
            Field::new("added_delete_files_count", DataType::Int32, false),
            Field::new("rewritten_bytes_count", DataType::Int64, false),
            Field::new("added_bytes_count", DataType::Int64, false),
        ],
        vec![
            int(done.rewritten_files)?,
            int(done.added_files)?,
            long(done.rewritten_bytes),
            long(done.added_bytes),
        ],
    )
}

/// The result row of `convert_equality_deletes` (no column is null).
fn convert_deletes_row(done: &convert_deletes::Converted) -> Result<RecordBatch, KrishivError> {
    let rows = i64::try_from(done.rows).map_err(|_| krishiv_common::error::InternalError {
        message: format!("convert_equality_deletes deleted {} rows", done.rows),
    })?;
    batch(
        "convert_equality_deletes",
        vec![
            Field::new(
                "converted_equality_delete_files_count",
                DataType::Int32,
                false,
            ),
            Field::new("added_deletion_vectors_count", DataType::Int32, false),
            Field::new("replaced_delete_files_count", DataType::Int32, false),
            Field::new("deleted_rows_count", DataType::Int64, false),
            Field::new("failed_batches_count", DataType::Int32, false),
        ],
        vec![
            int(done.equality_files)?,
            int(done.added_dvs)?,
            int(done.replaced_files)?,
            Arc::new(Int64Array::from(vec![rows])),
            int(done.failed_batches)?,
        ],
    )
}

/// The result row of `rewrite_manifests` (Java's two `int` columns, not null).
fn rewrite_manifests_row(
    done: rewrite_manifests::ManifestsRewritten,
) -> Result<RecordBatch, KrishivError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("rewritten_manifests_count", DataType::Int32, false),
        Field::new("added_manifests_count", DataType::Int32, false),
    ]));
    RecordBatch::try_new(schema, vec![int(done.rewritten)?, int(done.added)?]).map_err(|e| {
        krishiv_common::error::InternalError {
            message: format!("the rewrite_manifests result: {e}"),
        }
        .into()
    })
}

#[cfg(test)]
mod order_tests {
    use super::*;

    /// Each candidate order holds exactly its signature's names: a parameter added to a
    /// signature but not to its order would drop out of every proposal.
    #[test]
    fn every_name_order_is_a_permutation_of_its_signature() {
        for (order, signature) in [
            (ADD_FILES_ORDER, ADD_FILES),
            (MIGRATE_ORDER, MIGRATE),
            (EXPIRE_SNAPSHOTS_ORDER, EXPIRE_SNAPSHOTS),
            (REWRITE_DATA_FILES_ORDER, REWRITE_DATA_FILES),
            (REMOVE_ORPHAN_FILES_ORDER, REMOVE_ORPHAN_FILES),
            (CREATE_CHANGELOG_VIEW_ORDER, CREATE_CHANGELOG_VIEW),
        ] {
            let mut a: Vec<&str> = order.to_vec();
            let mut b: Vec<&str> = signature.iter().map(|p| p.name).collect();
            a.sort_unstable();
            b.sort_unstable();
            assert_eq!(a, b);
        }
        // Four names or fewer: Scala's `Set1`..`Set4` keep insertion order, the default.
        for signature in [
            REWRITE_MANIFESTS,
            REWRITE_POSITION_DELETE_FILES,
            CONVERT_EQUALITY_DELETES,
            FAST_FORWARD,
            SET_CURRENT_SNAPSHOT,
            ROLLBACK_TO_SNAPSHOT,
            ROLLBACK_TO_TIMESTAMP,
            ANCESTORS_OF,
            COMPUTE_TABLE_STATS,
            REGISTER_TABLE,
        ] {
            assert!(signature.len() <= 4);
        }
    }
}
