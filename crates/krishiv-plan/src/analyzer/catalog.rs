// SPDX-License-Identifier: Apache-2.0
//! What the analyzer resolves names against: catalogs (metadata only),
//! functions, the access policy and the SQL front end (spec 13 §7, ADR
//! 0036 R2).

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use krishiv_common::access_control::Privilege;
use krishiv_common::error::{
    KrishivError, KrishivUnsupportedFeature, UnsupportedFeatureTimeTravel,
};
use krishiv_common::redact::RedactedSql;
use krishiv_common::secret::OptionValue;
use krishiv_types::DataType;

use super::{AnalysisError, SparkProfile, SqlFunction};
use crate::{
    Canonical, Expr, FunctionId, FunctionKind, Plan, SourceId, SqlArgs, TableIdentity, TableRead,
    TableVersion, TimeTravel, WriteBranchRequest,
};

/// How a relation name was written, for the catalog that loads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NameForm {
    /// Names match as written; otherwise case-insensitively, as Spark's
    /// catalogs do.
    pub case_sensitive: bool,
    /// The name carried a namespace or catalog part. Spark resolves
    /// temporary views only for names that did not.
    pub qualified: bool,
    /// The SQL path names no schema of this catalog, only the session: the
    /// name may reach temporary views and nothing stored.
    pub temporary_only: bool,
}

/// A boxed `Send` future, as trait methods that may do I/O return.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The version and identity of a table read by path ([`FileSchemaResolver::table_state`]).
pub type TableState = (TableVersion, Arc<TableIdentity>);

/// A table's identity in its catalog.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableIdent {
    /// The catalog name.
    pub catalog: String,
    /// The namespace parts (a database is one part).
    pub namespace: Vec<String>,
    /// The table name.
    pub name: String,
}

impl TableIdent {
    /// Every part: catalog, namespace, name.
    #[must_use]
    pub fn parts(&self) -> Vec<String> {
        let mut out = vec![self.catalog.clone()];
        out.extend(self.namespace.iter().cloned());
        out.push(self.name.clone());
        out
    }
}

impl fmt::Display for TableIdent {
    /// The quoted name, as Spark's errors print it: `` `cat`.`db`.`t` ``.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&quoted(&self.parts()))
    }
}

/// `parts` quoted as Spark's `toSQLId` does: `` `a`.`b` ``.
pub(crate) fn quoted(parts: &[String]) -> String {
    let quote = |p: &String| format!("`{}`", p.replace('`', "``"));
    parts.iter().map(quote).collect::<Vec<_>>().join(".")
}

/// A column of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableColumn {
    /// The name.
    pub name: String,
    /// The type.
    pub data_type: DataType,
    /// Whether it may be null.
    pub nullable: bool,
    /// The catalog string a `CHAR(n)` / `VARCHAR(n)` column was declared with (`char(5)`; the type is `string`),
    /// Spark's `__CHAR_VARCHAR_TYPE_STRING` field metadata; `None` for any other column.
    pub char_varchar: Option<String>,
}

impl TableColumn {
    /// A column that is not `CHAR` / `VARCHAR`.
    #[must_use]
    pub fn new(name: impl Into<String>, data_type: DataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
            char_varchar: None,
        }
    }
}

/// What a catalog entry is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableKind {
    /// A table.
    Table,
    /// A view (expanded by a later analyzer pass; rejected until then).
    View,
}

/// The `_metadata` column a file-backed table's scan can add (Spark's
/// hidden metadata column of file sources).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum FileMetadata {
    /// The table has none (memory tables, versioned table formats).
    #[default]
    None,
    /// `file_path`, `file_name`, `file_size`, `file_block_start`,
    /// `file_block_length`, `file_modification_time`.
    Basic,
    /// [`Self::Basic`] and `row_index` (Parquet).
    WithRowIndex,
}

/// The metadata of a table at one version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    /// Its identity, as the catalog spells it.
    pub ident: TableIdent,
    /// Its columns.
    pub columns: Vec<TableColumn>,
    /// What was read of it, for versioned formats: the version and its schema.
    pub pin: Option<crate::Pin>,
    /// Which of its versions the read names; [`Canonical::Current`] for a catalog that does not
    /// travel.
    pub canonical: Canonical,
    /// Table or view.
    pub kind: TableKind,
    /// The hidden `_metadata` column a read of it can add.
    pub file_metadata: FileMetadata,
    /// Column comments by column name (Spark's `comment` field metadata); a column without one is absent.
    pub column_comments: BTreeMap<String, String>,
    /// Which table this is, for a process without the catalog; `None` when it is not an Iceberg or Delta table.
    pub identity: Option<Arc<crate::TableIdentity>>,
}

impl TableMeta {
    /// The version read, for versioned formats.
    #[must_use]
    pub fn version(&self) -> Option<TableVersion> {
        self.pin.map(|p| p.version)
    }

    /// The key this read is pinned under.
    #[must_use]
    pub fn pin_key(&self) -> PinKey {
        PinKey {
            table: self.ident.clone(),
            // A table and what is derived from it (`t.files`) are read at one version.
            canonical: self.canonical.version().clone(),
            // A snapshot read with the snapshot's own schema and one with another schema are two reads.
            schema_id: match self.canonical.version() {
                Canonical::Snapshot(_) => self.pin.and_then(|pin| pin.schema_id),
                _ => None,
            },
        }
    }
}

/// What a query pins once: a table and which of its versions is read (ADR 0037 §4). Two spellings
/// of one branch share a key; a table and one of its snapshots do not.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PinKey {
    /// The table, as its catalog spells it.
    pub table: TableIdent,
    /// Which of its versions.
    pub canonical: Canonical,
    /// The schema a snapshot read asks for, when it is not the snapshot's own. `None` for every other selector.
    pub schema_id: Option<i32>,
}

/// The pin `read` asks of the table `id` in a catalog without time travel.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TIME_TRAVEL` naming the table when `read` selects a version;
/// `KRISHIV_UNSUPPORTED_FEATURE` when a write option names a branch.
pub fn pin_without_time_travel(
    id: &TableIdent,
    read: &TableRead,
) -> Result<Option<crate::Pin>, KrishivError> {
    match read {
        TableRead::Spec(_) => Err(UnsupportedFeatureTimeTravel {
            relation_id: id.to_string(),
        }
        .into()),
        TableRead::WriteBranch(WriteBranchRequest {
            option: Some(branch),
            ..
        }) => Err(KrishivUnsupportedFeature {
            feature: format!(
                "writing to the branch `{branch}` of the table {id}, whose catalog has no branches"
            ),
        }
        .into()),
        read => Ok(read.pin()),
    }
}

/// The metadata half of a catalog (spec 13 §7); scans and writes are an
/// execution-layer concern.
pub trait Catalog: Send + Sync {
    /// The catalog's name.
    fn name(&self) -> &str;
    /// Bumped on every change made through Krishiv; part of the context
    /// fingerprint.
    fn epoch(&self) -> u64;
    /// Whether table names in this catalog take exactly one namespace part
    /// (Spark's session catalog): the analyzer raises
    /// `REQUIRES_SINGLE_PART_NAMESPACE` for any other name, without
    /// loading it.
    fn single_part_namespace(&self) -> bool {
        false
    }
    /// What the catalog supports; the DDL commands check it before calling a
    /// method. A catalog that declares nothing is read-only.
    fn capabilities(&self) -> super::CatalogCapabilities {
        super::CatalogCapabilities::default()
    }
    /// The write half, when the catalog has one. A read-only catalog (Unity
    /// in P3) returns `None`, so no write method exists on it.
    fn as_write(&self) -> Option<&dyn super::CatalogWrite> {
        None
    }
    /// The soft-delete half, when the catalog keeps dropped objects (`UNDROP`,
    /// `SHOW .. DROPPED`). Most do not: the statements are then
    /// `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED`.
    fn as_soft_delete(&self) -> Option<&dyn super::CatalogSoftDelete> {
        None
    }
    /// The tables whose version or metadata `id` may select by its last parts, in the order they are
    /// tried, from the spelling alone: `t` for Iceberg's `t.branch_x`, `t.files` and then `t` for
    /// `t.files.branch_x`, none for any other name. Access to such a name is the table's: a reader
    /// allowed only `t` may load it, and sees nothing unless `t` is what [`Self::load_table`] answers
    /// with (in [`TableMeta::ident`]) or, without a table, tells of ([`super::told_of`]).
    fn base_tables(&self, id: &TableIdent) -> Vec<TableIdent> {
        let _ = id;
        Vec::new()
    }

    /// The catalog's metric views, when it keeps them ([`super::CatalogViews`]).
    fn as_views(&self) -> Option<&dyn super::CatalogViews> {
        None
    }

    /// The view half, when the catalog stores views itself. Most do not:
    /// creating a view in them is refused, and a name in them is a table's.
    fn as_sql_views(&self) -> Option<&dyn super::ViewCatalog> {
        None
    }
    /// The table `id` (as written; the catalog applies `form`, as Spark's
    /// catalogs do) as `read` asks; `None` when it does not exist. A catalog
    /// without time travel refuses [`TableRead::Spec`] of a table it has
    /// ([`pin_without_time_travel`]); one with it reports the version it chose
    /// in [`TableMeta::canonical`] and [`TableMeta::pin`].
    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>>;
}

/// The session's catalogs: the current catalog and namespace, and the
/// catalogs by name.
pub trait CatalogResolver: Send + Sync {
    /// The current catalog's name.
    fn current_catalog(&self) -> &str;
    /// The current namespace.
    fn current_namespace(&self) -> &[String];
    /// The catalog named `name`.
    fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>>;
    /// Changes whenever the set of catalogs or their names change; part of
    /// the context fingerprint.
    fn epoch(&self) -> u64;
    /// The SQL path unqualified routines and relations resolve through, in
    /// order, each entry as its parts (`SET PATH`). The default is Spark's:
    /// `system.builtin`, `system.session`, the current namespace.
    fn sql_path(&self) -> Vec<Vec<String>> {
        let mut current = vec![self.current_catalog().to_owned()];
        current.extend(self.current_namespace().iter().cloned());
        vec![
            vec!["system".to_owned(), "builtin".to_owned()],
            vec!["system".to_owned(), "session".to_owned()],
            current,
        ]
    }
}

pub use krishiv_functions::signature::{
    ArgType, Arity, CallTypes, Constant, InputBuilder, InputType, Inputs, Operator, ResultType,
};

/// A function the registry knows. The canonical operators
/// ([`crate::Builtin`]) are not registry functions: the analyzer types
/// them as Spark types its operators.
#[derive(Clone)]
pub struct FunctionEntry {
    /// Its identity.
    pub id: FunctionId,
    /// Scalar, aggregate, ...
    pub kind: FunctionKind,
    /// The argument counts it takes (`WRONG_NUM_ARGS` otherwise).
    pub arity: Arity,
    /// How its arguments are implicitly cast.
    pub inputs: Inputs,
    /// The result type for the (cast) argument types.
    pub result: ResultType,
    /// Whether a call is deterministic (the optimizer never moves or
    /// duplicates a nondeterministic one).
    pub deterministic: bool,
}

impl fmt::Debug for FunctionEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FunctionEntry")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("arity", &self.arity)
            .field("inputs", &self.inputs)
            .field("deterministic", &self.deterministic)
            .finish_non_exhaustive()
    }
}

/// A registry lookup.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum FunctionLookup {
    /// Found.
    Found(FunctionEntry),
    /// A SQL-bodied function of the session: calls are replaced by its
    /// body (see [`SqlFunction`]).
    Sql(Arc<SqlFunction>),
    /// Spark has it in this profile but Krishiv does not implement it.
    KnownUnsupported,
    /// Spark does not have it in this profile.
    NotFound,
}

/// The function registry: built-in functions resolve in-process, so the
/// lookup is synchronous. It is not asked about the canonical operators
/// ([`crate::Builtin`] names). Registries hosting session UDFs also answer
/// [`FunctionRegistry::resolve_udf`].
pub trait FunctionRegistry: Send + Sync {
    /// The function named by `name`'s parts (as written, case-insensitive;
    /// one part for a bare built-in, more for a qualified name) in
    /// `profile`.
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup;
    /// Whether Spark analyzes the built-in `name` (case-insensitive) as
    /// deterministic: `None` when the registry does not know. Inline
    /// tables use it for functions the engine does not implement (which
    /// [`FunctionLookup::KnownUnsupported`] does not say).
    fn spark_deterministic(&self, _name: &str) -> Option<bool> {
        None
    }
    /// The session UDF named `name` (already lower-case) at `version`, for
    /// constant folding: `None` when the registry hosts no UDFs, or none
    /// at that name and version. The default has none.
    fn resolve_udf(
        &self,
        _name: &str,
        _version: u32,
    ) -> Option<Arc<dyn krishiv_udf_sdk::ScalarUdf>> {
        None
    }
    /// Whether the session aggregate UDF named `name` (already
    /// lower-case) refuses `DISTINCT` (ADR 0045: its
    /// `AggregateProperties::distinct` is `false`). The default refuses
    /// nothing.
    fn rejects_distinct(&self, _name: &str) -> bool {
        false
    }
    /// Changes whenever a lookup could answer differently (temporary and
    /// session functions); part of the context fingerprint.
    fn version(&self) -> u64;
}

/// A table-valued function the analyzer knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
/// What a table-function name resolves to.
pub enum TableFunctionKind {
    /// `range(start, end, step, numSlices)`.
    Range,
    /// `sql_keywords()`.
    SqlKeywords,
    /// A Spark generator TVF (`explode`, `inline`, `stack`, ...) the
    /// engine does not implement yet: lowering used to reject it with
    /// `KRISHIV_UNSUPPORTED_FEATURE` and the analyzer keeps doing so.
    UnsupportedGenerator,
}

/// What a table-function lookup found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TableFunctionLookup {
    /// A built-in table function.
    Found(TableFunctionKind),
    /// Not a table function Spark has in this profile.
    NotFound,
}

/// The table-function registry: the built-in table-valued functions,
/// looked up by lower-case name beside [`FunctionRegistry`]. No
/// per-function logic lives in lowering; the analyzer resolves through
/// this table.
pub trait TableFunctionRegistry: Send + Sync {
    /// The table function named `name` (as written; matched
    /// case-insensitively) in `profile`.
    fn lookup(&self, name: &str, profile: SparkProfile) -> TableFunctionLookup;
    /// Changes whenever a lookup could answer differently; part of the
    /// context fingerprint.
    fn version(&self) -> u64;

    /// The Python UDTF the session registered as `name` (any case), which
    /// a call resolves to when no built-in table function has the name
    /// (Spark's `spark.udtf.register` makes a temporary table function, which
    /// 4.2.0's `sessionOrder` default resolves after the built-ins). `name` is
    /// the call's name as [`PlanNode::TableFunction`](crate::PlanNode)
    /// carries it. The default has none.
    fn python_udtf(&self, _name: &str) -> Option<crate::udtf::ResolvedUdtf> {
        None
    }

    /// Runs the static `analyze` of a Python UDTF registered without a
    /// return type, for one call (design P3-T085 §3.3 "UDTF analyze").
    /// The default runs none.
    ///
    /// # Errors
    /// `KRISHIV_UDF_NOT_AVAILABLE` without a runtime that runs it;
    /// `TABLE_VALUED_FUNCTION_FAILED_TO_ANALYZE_IN_PYTHON` when `analyze`
    /// fails or returns something Spark refuses.
    fn analyze_python_udtf(
        &self,
        spec: &crate::udtf::UdtfAnalyzeSpec,
    ) -> Result<crate::udtf::UdtfAnalysis, KrishivError> {
        Err(krishiv_common::error::KrishivUdfNotAvailable {
            name: spec.name.clone(),
            version: spec.version.to_string(),
        }
        .into())
    }
}

/// The built-in table functions: `range` and `sql_keywords`, plus the
/// Spark generator TVFs the engine rejects as unsupported (as lowering
/// did before they lowered).
#[derive(Debug, Clone, Copy, Default)]
pub struct BuiltinTableFunctions;

impl BuiltinTableFunctions {
    /// A new registry.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }

    /// Whether `name` (lower-case) is a generator TVF Spark has but the
    /// engine does not implement yet.
    fn is_generator(lower: &str) -> bool {
        matches!(
            lower,
            "explode"
                | "explode_outer"
                | "inline"
                | "inline_outer"
                | "posexplode"
                | "posexplode_outer"
                | "json_tuple"
                | "stack"
        )
    }
}

impl TableFunctionRegistry for BuiltinTableFunctions {
    fn lookup(&self, name: &str, _profile: SparkProfile) -> TableFunctionLookup {
        let mut lower = String::with_capacity(name.len());
        lower.extend(name.chars().flat_map(char::to_lowercase));
        match lower.as_str() {
            "range" => TableFunctionLookup::Found(TableFunctionKind::Range),
            "sql_keywords" => TableFunctionLookup::Found(TableFunctionKind::SqlKeywords),
            n if Self::is_generator(n) => {
                TableFunctionLookup::Found(TableFunctionKind::UnsupportedGenerator)
            }
            _ => TableFunctionLookup::NotFound,
        }
    }

    fn version(&self) -> u64 {
        0
    }
}

pub use krishiv_common::{Principal, PrincipalKind};

/// Something a privilege is granted on (ADR 0036 R2).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Securable {
    /// A table.
    Table(TableIdent),
    /// A view.
    View(TableIdent),
    /// A catalog function.
    Function(Vec<String>),
    /// Files read or written by path (`volume`/path grant), in the
    /// qualified form the read or write uses; a URL's credentials stay
    /// typed.
    Path(OptionValue),
    /// A namespace (database or schema): the catalog name, then the
    /// namespace parts. Just the catalog name stands for the catalog
    /// itself (where namespaces are created).
    Namespace(Vec<String>),
    /// A system object: `system.*` tables (`Monitor` reads other
    /// principals' rows), or `cluster` for the cluster-scope statements
    /// of the `ADMIN` class.
    System(String),
    /// A secret, named by the scope of its `secret('scope', 'key')`
    /// reference: a principal may make the engine resolve it only with
    /// [`Privilege::Usage`] on it (E12).
    Secret {
        /// The secret's scope.
        scope: String,
    },
    /// A named connection (credentials plus endpoint) a statement uses.
    Connection(String),
    /// One column of a table or view (P3-T062): asked per referenced column after analysis, only
    /// of a policy that [decides columns](AccessPolicy::column_level). A grant on the table
    /// covers all its columns.
    Column {
        /// The table or view.
        table: TableIdent,
        /// The column, in the catalog's spelling.
        column: String,
    },
}

impl fmt::Display for Securable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Table(t) => write!(f, "table {t}"),
            Self::View(t) => write!(f, "view {t}"),
            Self::Function(n) => write!(f, "function {}", quoted(n)),
            // krishiv-session's `read_only_refusal` matches the `path '` prefix: keep the two in step.
            Self::Path(p) => write!(f, "path '{p}'"),
            Self::Namespace(n) => write!(f, "namespace {}", quoted(n)),
            Self::System(n) => write!(f, "system {}", quoted(std::slice::from_ref(n))),
            Self::Secret { scope } => write!(f, "secret {}", quoted(std::slice::from_ref(scope))),
            Self::Connection(n) => write!(f, "connection {}", quoted(std::slice::from_ref(n))),
            Self::Column { table, column } => write!(
                f,
                "column {} of table {table}",
                quoted(std::slice::from_ref(column))
            ),
        }
    }
}

/// Row filter and column masks for a securable, as unresolved expressions
/// over its columns.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RowColumnPolicy {
    /// Rows the principal may see.
    pub row_filter: Option<Arc<Expr>>,
    /// Column name → mask expression.
    pub column_masks: BTreeMap<String, Arc<Expr>>,
}

/// An access decision.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessDecision {
    /// Allowed.
    Allow,
    /// Denied; `reason` is for audit, never shown to the user.
    Deny {
        /// Why.
        reason: String,
    },
    /// Allowed through a row filter and column masks (applied from P5-T045;
    /// rejected until then).
    AllowWith(RowColumnPolicy),
}

/// The version of an access policy; part of the context fingerprint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PolicyVersion(pub u64);

/// The access-policy hook (ADR 0036 R2): called once per securable and
/// privilege a statement uses, with the session's principal, before the
/// resolver sees any of its metadata and before any side effect. Every
/// error and every denial fails the statement (see [`super::authorize`]).
pub trait AccessPolicy: Send + Sync {
    /// The policy version.
    fn version(&self) -> PolicyVersion;
    /// The decision for `principal` on `securable`.
    ///
    /// It may also be asked speculatively: `analyze` and `EXPLAIN FORMAT JSON` of a write ask the run's target
    /// checks quietly ([`super::authorize_quietly`]: no audit record, no denial count, no [`Self::denied`]
    /// call) to decide whether to list the target's directories, and a plain `EXPLAIN` first tries the ordinary
    /// analysis of a read, which asks the session's policy behind the session's `QuietPolicy` (its `check`
    /// answers, but its `denied` is never called). A policy that logs or counts its own `check` answers sees
    /// those trial questions too.
    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>>;
    /// Whether the policy decides reads per column (P3-T062 grants): analysis then asks
    /// [`Privilege::Browse`] on each table and view it binds (to see its schema) and, once the
    /// query is resolved, [`Privilege::Select`] on a [`Securable::Column`] per referenced column
    /// (on the table itself when none is). The default, `false`, asks `Select` on the table.
    /// A wrapper that forwards `check` forwards this too; one that does not stays at the
    /// stricter table-level question.
    fn column_level(&self) -> bool {
        false
    }
    /// Told once per refusal [`super::authorize`] returns (after any `Browse` fallback), so a
    /// provider can write its audit record and count the denial; never for a trial
    /// ([`super::authorize_quietly`]). The default does nothing.
    fn denied(&self, _principal: &Principal, _securable: &Securable, _privilege: Privilege) {}
    /// Told, before the individual checks of a stage of analysis, the `(securable, privilege)`
    /// pairs that stage expects to ask for `principal`, so a remote provider can decide them in
    /// one round trip (ADR 0049 §3: Bind's table reads, then the column pass). A hint only:
    /// every pair is still asked through [`Self::check`], which may answer from what this call
    /// fetched; pairs it never asks may be listed, and asked ones may be missing. Never an
    /// error: a failed fetch is the provider's to settle, fail closed (the `external` provider
    /// keeps its pairs' denials for their checks; another may leave each check to ask on its
    /// own). The default does nothing; a
    /// wrapper that forwards `check` forwards this too.
    fn prefetch<'a>(
        &'a self,
        _principal: &'a Principal,
        _items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        Box::pin(std::future::ready(()))
    }
    /// Whether this policy decides `securable` at all (provider lists, ADR 0049 §1): a list asks
    /// only its members that decide a securable, and refuses one that none decides. The default,
    /// `true`, decides everything.
    fn decides(&self, _securable: &Securable) -> bool {
        true
    }
    /// The audit and counter label (`provider`) of the provider behind this policy's latest
    /// refusal, when it is not the role matrix (`external`; ADR 0049 §3). The default, `None`,
    /// reads as `roles`; a wrapper that forwards `check` forwards this too.
    fn refusal_label(&self) -> Option<&'static str> {
        None
    }
}

/// The embedded default policy: everything is allowed.
#[derive(Debug, Clone, Copy, Default)]
pub struct AllowAll;

impl AccessPolicy for AllowAll {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(std::future::ready(Ok(AccessDecision::Allow)))
    }
}

/// A policy that denies everything (tests, and a closed default to build
/// grants on).
#[derive(Debug, Clone, Copy, Default)]
pub struct DenyAll;

impl AccessPolicy for DenyAll {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(0)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(std::future::ready(Ok(AccessDecision::Deny {
            reason: "deny-all policy".to_owned(),
        })))
    }
}

/// The SQL front end, for `PlanNode::Sql` (and later view text): keeps this
/// crate free of the parser.
pub trait SqlFrontend: Send + Sync {
    /// Parses and lowers `query`, its spans indexing `source`.
    ///
    /// # Errors
    /// The parse or lowering error.
    fn lower(&self, query: &str, source: SourceId) -> Result<Plan, AnalysisError>;
    /// `query` with its parameter markers bound to `args` (a parameterised
    /// `spark.sql`).
    ///
    /// # Errors
    /// The binding errors; by default `KRISHIV_UNSUPPORTED_FEATURE`.
    fn bind(&self, query: &str, args: &SqlArgs) -> Result<String, KrishivError> {
        let _ = (query, args);
        Err(KrishivUnsupportedFeature {
            feature: "SQL parameters".to_owned(),
        }
        .into())
    }
    /// `query` with its secrets replaced.
    fn redact(&self, query: &str) -> RedactedSql;
    /// A digest of the options that change how text parses; part of the
    /// context fingerprint.
    fn fingerprint(&self) -> u64;
    /// The rows of `sql_keywords()`: `(keyword, reserved)` with the
    /// session's enforced-keywords flag applied. The list comes from the
    /// SQL front end so the analyzer never duplicates the parser's table.
    fn keywords(&self) -> Vec<(String, bool)>;
}

/// What a data source name in `` format.`path` `` is, for Spark's
/// `ResolveSQLOnFile`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SourceKind {
    /// A file format: the name reads files by path.
    File,
    /// A data source that does not read files (`jdbc`, `noop`, ...):
    /// `UNSUPPORTED_DATASOURCE_FOR_DIRECT_QUERY`.
    Other,
    /// Not a data source: the name stays a table name.
    Unknown,
}

/// Lists and reads the files of a read by path (`spark.read.parquet(path)`,
/// `` parquet.`path` ``), for their schema. The session implements it over
/// its file formats and stores; the analyzer stays free of I/O crates.
///
/// A plan that reads files depends on what the files hold when they are
/// listed, which no context input captures: [`super::AnalyzedPlan::reads_files`]
/// marks such plans, and a resolved-plan cache must list them again
/// (ADR 0037). An implementation serves one query: it lists each read once
/// and lets execution read the same files, and a new query gets a new
/// resolver (so it lists the files again).
///
/// The analyzer asks the access policy about each path in the form
/// [`Self::qualify`] gives, which is also the form the scan reads, so a
/// policy never sees one path while the query reads another.
pub trait FileSchemaResolver: Send + Sync {
    /// What the data source `name` is (case-insensitive).
    fn source_kind(&self, name: &str) -> SourceKind;
    /// `path` in the form the read uses: relative paths made absolute,
    /// `.` and `..` resolved, URLs in one spelling. The default keeps it
    /// as written.
    ///
    /// # Errors
    /// For a path the session cannot place (`KRISHIV_UNSUPPORTED_FEATURE`).
    fn qualify(&self, path: &OptionValue) -> Result<OptionValue, KrishivError> {
        Ok(path.clone())
    }
    /// The columns of reading `paths` as `format` with `options`, as the
    /// format infers them (the analyzer makes them nullable, as Spark does
    /// for every file source).
    ///
    /// # Errors
    /// `PATH_NOT_FOUND` for a path that does not exist,
    /// `UNABLE_TO_INFER_SCHEMA` when no file is left to infer from,
    /// `KRISHIV_UNSUPPORTED_FEATURE` for what the session cannot read yet,
    /// and storage failures.
    fn infer<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>>;
    /// The columns of reading `paths` as `format` with `options` and the
    /// user's `schema` (`spark.read.schema(..)`): nothing is inferred from
    /// the files' contents. As Spark, the data columns are the schema's in
    /// its order and the partition columns found under the paths come last,
    /// typed as the schema names them (inferred when it does not). The
    /// default refuses the read.
    ///
    /// # Errors
    /// As [`Self::infer`], except that no files is not an error, plus
    /// `INVALID_PARTITION_VALUE` for a partition value that is not of the
    /// schema's type and the format's checks of the schema.
    fn with_schema<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
        schema: &'a krishiv_types::StructType,
    ) -> BoxFuture<'a, Result<Vec<TableColumn>, KrishivError>> {
        let _ = (format, paths, options, schema);
        Box::pin(async {
            Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "a user schema on a read by path".to_owned(),
            }
            .into())
        })
    }
    /// The version and identity of the table a read by path scans, for a table format whose log
    /// has both (Delta); `None` for files, a change feed and a read this resolver cannot pin. The
    /// scan must then read exactly that version.
    ///
    /// # Errors
    /// The failure to open the table, as [`Self::infer`] gives it.
    fn table_state<'a>(
        &'a self,
        format: &'a str,
        paths: &'a [OptionValue],
        options: &'a BTreeMap<String, OptionValue>,
        time_travel: Option<&'a TimeTravel>,
    ) -> BoxFuture<'a, Result<Option<TableState>, KrishivError>> {
        let _ = (format, paths, options, time_travel);
        Box::pin(async { Ok(None) })
    }

    /// The bytes of the protobuf descriptor file at `qualified`, the path the access policy
    /// allowed; `path` is the path as written, for the error. A resolver without files refuses.
    ///
    /// # Errors
    /// `PROTOBUF_DESCRIPTOR_FILE_NOT_FOUND`, `CANNOT_PARSE_PROTOBUF_DESCRIPTOR` for a file that
    /// cannot be read, and `KRISHIV_INSUFFICIENT_PERMISSIONS` when the store refuses the path.
    fn read_descriptor<'a>(
        &'a self,
        path: &'a str,
        qualified: &'a OptionValue,
    ) -> BoxFuture<'a, Result<Vec<u8>, KrishivError>> {
        let _ = (path, qualified);
        Box::pin(async {
            Err(krishiv_common::error::KrishivUnsupportedFeature {
                feature: "reading a protobuf descriptor file by path".to_owned(),
            }
            .into())
        })
    }

    /// Whether a read of `format` keeps the nullability [`Self::infer`] gives. A file source's
    /// columns are made nullable at every depth (`HadoopFsRelation` over `dataSchema.asNullable`);
    /// a table format whose log declares the schema (Delta) keeps its `NOT NULL` columns and
    /// fields, as the catalog table over it does. The default is `false`.
    fn keeps_nullability(&self, format: &str) -> bool {
        let _ = format;
        false
    }

    /// What reading `format` with `options` reaches besides its paths (design 0.3.3-postgres-reader
    /// 6.5): the analyzer asks for `SELECT` on each before the schema is asked for.
    ///
    /// # Errors
    ///
    /// The options do not say what would be reached.
    fn also_reads(
        &self,
        _format: &str,
        _options: &BTreeMap<String, OptionValue>,
    ) -> Result<Vec<OptionValue>, KrishivError> {
        Ok(Vec::new())
    }
}

/// What a connector reports of a read when it is analyzed.
#[derive(Debug, Clone)]
pub struct ConnectorSchema {
    /// The columns of the read.
    pub columns: Vec<TableColumn>,
    /// The version of the data the connector opened, when it has versions. The plan keeps it, and
    /// every later open of the read asks for the same one.
    pub snapshot: Option<u64>,
    /// The options of the read as the plan carries them: a value the connector does not declare
    /// harmless is an inline secret.
    pub options: BTreeMap<String, OptionValue>,
}

/// Names the columns of a read through a registered connector (IE-11d). The session implements
/// it over its connector registry and checks `krishiv.experimental.connectorSdk` there, so the
/// analyzer stays free of the SDK. A plan that reads through a connector depends on what the
/// connector reports, which no context input captures: it is marked like a read of files
/// ([`super::AnalyzedPlan::reads_files`]) and never served from a cache.
pub trait ConnectorResolver: Send + Sync {
    /// The columns of reading connector `name` with `options` (and the user's `schema`, when
    /// one was given), and the snapshot it opened.
    ///
    /// # Errors
    /// `KRISHIV_EXPERIMENTAL_FEATURE_DISABLED` when the key is off, `DATA_SOURCE_NOT_FOUND`
    /// for a name nobody registered, and the connector's own failures
    /// (`KRISHIV_CONNECTOR_*`).
    fn schema<'a>(
        &'a self,
        name: &'a str,
        options: &'a BTreeMap<String, OptionValue>,
        schema: Option<&'a krishiv_types::StructType>,
    ) -> BoxFuture<'a, Result<ConnectorSchema, KrishivError>>;

    /// The version of the connector `name`, which the scan carries to the processes that run it.
    ///
    /// # Errors
    /// `DATA_SOURCE_NOT_FOUND` for a name nobody registered.
    fn version(&self, name: &str) -> Result<crate::ConnectorVersion, KrishivError>;
}

/// Tables in memory, by namespace and name, stored lower-case like Spark's
/// session catalog: lookups fold case unless `case_sensitive`.
#[derive(Debug, Clone, Default)]
pub struct MemoryCatalog {
    name: String,
    epoch: u64,
    tables: BTreeMap<(Vec<String>, String), TableMeta>,
}

impl MemoryCatalog {
    /// An empty catalog named `name`.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }

    /// Adds (or replaces) a table and bumps the epoch.
    #[must_use]
    pub fn with_table(
        mut self,
        namespace: &[&str],
        name: &str,
        columns: Vec<TableColumn>,
        version: Option<TableVersion>,
    ) -> Self {
        let namespace: Vec<String> = namespace
            .iter()
            .map(|s| krishiv_types::fold_name(s))
            .collect();
        let ident = TableIdent {
            catalog: self.name.clone(),
            namespace: namespace.clone(),
            name: krishiv_types::fold_name(name),
        };
        let meta = TableMeta {
            ident: ident.clone(),
            columns,
            pin: version.map(crate::Pin::from),
            canonical: Canonical::Current,
            kind: TableKind::Table,
            file_metadata: FileMetadata::None,
            column_comments: BTreeMap::new(),
            identity: None,
        };
        self.tables.insert((namespace, ident.name), meta);
        self.epoch += 1;
        self
    }
}

impl Catalog for MemoryCatalog {
    fn name(&self) -> &str {
        &self.name
    }

    fn epoch(&self) -> u64 {
        self.epoch
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let read = read.without_reference_options();
        let fold = |s: &String| {
            if form.case_sensitive {
                s.clone()
            } else {
                krishiv_types::fold_name(s)
            }
        };
        let key = (id.namespace.iter().map(fold).collect(), fold(&id.name));
        let found = self
            .tables
            .get(&key)
            .map(|m| {
                Ok(TableMeta {
                    pin: pin_without_time_travel(&m.ident, &read)?.or(m.pin),
                    ..m.clone()
                })
            })
            .transpose();
        Box::pin(std::future::ready(found))
    }
}

#[cfg(test)]
mod tests {
    use super::super::BuiltinFunctions;
    use super::FunctionRegistry;

    #[test]
    fn registries_without_udfs_resolve_none() {
        // The default `resolve_udf`: registries hosting no UDFs answer `None`,
        // so constant folding leaves UDF calls alone.
        let builtins = BuiltinFunctions::new();
        assert!(builtins.resolve_udf("my_udf", 1).is_none());
        assert!(builtins.resolve_udf("upper", 2).is_none());
    }
}
