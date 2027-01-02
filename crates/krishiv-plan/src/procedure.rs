// SPDX-License-Identifier: Apache-2.0
//! Catalog procedures, `CALL cat.system.p(args)` (design P3-T027 PR-36e §2, §3): what a catalog
//! offers and the session runs. A procedure names its parameters (`IN` only, as Spark's
//! `validateParameterModes`), takes constant arguments the session has cast to the parameter
//! types, and returns its result rows. No plan node: a `CALL` is a command, never shipped to a
//! worker.

use std::collections::BTreeMap;
use std::fmt;

use arrow_array::RecordBatch;
use krishiv_common::error::KrishivError;

use crate::analyzer::{BoxFuture, TableColumn};

/// The type of a procedure parameter: the types Iceberg's maintenance procedures take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProcedureType {
    /// `STRING`.
    String,
    /// `INT`.
    Int,
    /// `BIGINT`.
    Long,
    /// `BOOLEAN`.
    Boolean,
    /// `TIMESTAMP`.
    Timestamp,
    /// `MAP<STRING, STRING>`.
    StringMap,
    /// `ARRAY<BIGINT>`.
    LongArray,
    /// `ARRAY<STRING>`.
    StringArray,
}

impl ProcedureType {
    /// The SQL type an argument is cast to.
    #[must_use]
    pub const fn sql(self) -> &'static str {
        match self {
            Self::String => "STRING",
            Self::Int => "INT",
            Self::Long => "BIGINT",
            Self::Boolean => "BOOLEAN",
            Self::Timestamp => "TIMESTAMP",
            Self::StringMap => "MAP<STRING, STRING>",
            Self::LongArray => "ARRAY<BIGINT>",
            Self::StringArray => "ARRAY<STRING>",
        }
    }
}

/// One `IN` parameter of a procedure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcedureParameter {
    /// The parameter's name.
    pub name: &'static str,
    /// Its type.
    pub data_type: ProcedureType,
    /// Whether a call must give it; an optional one is `NULL` when missing.
    pub required: bool,
}

/// An argument, after the session cast it to its parameter's type.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ProcedureValue {
    /// `NULL`, or a missing optional parameter.
    Null,
    /// A string.
    String(String),
    /// An integer (`INT` and `BIGINT`).
    Long(i64),
    /// A boolean.
    Boolean(bool),
    /// A timestamp, in microseconds since the epoch (UTC).
    TimestampMicros(i64),
    /// A map of strings, in the map's order.
    StringMap(Vec<(String, String)>),
    /// An array of longs.
    LongArray(Vec<i64>),
    /// An array of strings.
    StringArray(Vec<String>),
}

/// A table of the session catalog that a procedure reads files from (`add_files`, `snapshot`), as the session
/// resolved it after the caller's right to read it was checked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProcedureSource {
    /// Where the table's files are.
    pub location: String,
    /// The format, in lower case (`parquet`); `None` for a view.
    pub provider: Option<String>,
    /// The partition columns, in the table's order.
    pub partition_columns: Vec<String>,
    /// The partitions the catalog tracks: the values by column name, as text, and the location.
    pub partitions: Vec<(Vec<(String, String)>, String)>,
    /// The table's name without its catalog (`ns.t`).
    pub name: String,
    /// The columns, partition columns in their places.
    pub columns: Vec<TableColumn>,
    /// The columns' comments, by column name.
    pub column_comments: BTreeMap<String, String>,
    /// The user's table properties.
    pub properties: BTreeMap<String, String>,
    /// The bucketing as Spark's `BucketSpec` prints it (`2 buckets, bucket columns: [id]`).
    pub bucketing: Option<String>,
}

impl ProcedureSource {
    /// A source at `location` in `provider`'s format, not partitioned.
    #[must_use]
    pub fn new(location: String, provider: Option<String>) -> Self {
        Self {
            location,
            provider,
            ..Self::default()
        }
    }

    /// The same source, partitioned by `columns` with the tracked `partitions`.
    #[must_use]
    pub fn with_partitions(
        mut self,
        columns: Vec<String>,
        partitions: Vec<(Vec<(String, String)>, String)>,
    ) -> Self {
        self.partition_columns = columns;
        self.partitions = partitions;
        self
    }

    /// The same source with its name (`ns.t`), columns, their comments and the table properties, as
    /// a table made after it (`snapshot`) needs them.
    #[must_use]
    pub fn with_definition(
        mut self,
        name: String,
        columns: Vec<TableColumn>,
        column_comments: BTreeMap<String, String>,
        properties: BTreeMap<String, String>,
    ) -> Self {
        self.name = name;
        self.columns = columns;
        self.column_comments = column_comments;
        self.properties = properties;
        self
    }

    /// The same source, bucketed as `bucketing` says.
    #[must_use]
    pub fn with_bucketing(mut self, bucketing: Option<String>) -> Self {
        self.bucketing = bucketing;
        self
    }
}

/// Why [`ProcedureContext::source`] is `None` though the arguments name a source.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AbsentSource {
    /// The session catalog has no such table; the name without the catalog.
    Missing(String),
    /// The name is another catalog's; that catalog.
    OtherCatalog(String),
}

/// Who runs a procedure, for the table rights and the commit identity.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ProcedureContext {
    /// The catalog's name as the statement wrote or resolved it.
    pub catalog: String,
    /// The pool a procedure charges its working sets to (the session's); `None` leaves them
    /// uncharged, as a caller without a pool does.
    pub memory: Option<std::sync::Arc<dyn krishiv_memory::MemoryPool>>,
    /// The call's `where` text, resolved against the table by the session. A procedure given a
    /// `where` argument without it refuses the call: it cannot read the text itself.
    pub filter: Option<krishiv_io::PushdownExpr>,
    /// Whether the session confines the paths its statements read (server mode): a procedure that
    /// takes a file's path from its arguments checks what that file names before it acts on it.
    pub confined: bool,
    /// The session catalog's table that [`Procedure::source_table`] names; `None` when the name is
    /// not one of the session catalog's.
    pub source: Option<ProcedureSource>,
    /// Why `source` is `None`, when the arguments name one; `None` for a path.
    pub absent_source: Option<AbsentSource>,
    /// The session's current catalog, where Spark resolves a table name written without one; `None`
    /// when the caller has none, which stands for `catalog`.
    pub current_catalog: Option<String>,
}

impl ProcedureContext {
    /// The context of a procedure run in `catalog`, charging `memory`.
    #[must_use]
    pub fn new(
        catalog: String,
        memory: Option<std::sync::Arc<dyn krishiv_memory::MemoryPool>>,
    ) -> Self {
        Self {
            catalog,
            memory,
            filter: None,
            confined: false,
            source: None,
            absent_source: None,
            current_catalog: None,
        }
    }

    /// The same context, in a session that confines paths when `confined`.
    #[must_use]
    pub fn with_confined(mut self, confined: bool) -> Self {
        self.confined = confined;
        self
    }

    /// The same context with the session's current catalog.
    #[must_use]
    pub fn with_current_catalog(mut self, current: String) -> Self {
        self.current_catalog = Some(current);
        self
    }

    /// The same context with the session catalog's source table.
    #[must_use]
    pub fn with_source(mut self, source: Option<ProcedureSource>) -> Self {
        self.source = source;
        self
    }

    /// The same context with the reason its source is absent.
    #[must_use]
    pub fn with_absent_source(mut self, absent: AbsentSource) -> Self {
        self.source = None;
        self.absent_source = Some(absent);
        self
    }
}

/// A procedure of a catalog.
pub trait Procedure: fmt::Debug + Send + Sync {
    /// The lower-case name (`expire_snapshots`).
    fn name(&self) -> &str;

    /// The parameters, in positional order.
    fn parameters(&self) -> &[ProcedureParameter];

    /// The parameter names in the order Spark lists them as candidates for
    /// `UNRECOGNIZED_PARAMETER_NAME`: `parameterNamesSet.toSeq`, a Scala immutable `Set`'s order,
    /// which is insertion order up to four names and hash order beyond. Ties of edit distance
    /// keep this order. The default is the signature's order (right for four names or fewer).
    fn name_order(&self) -> Vec<&str> {
        self.parameters().iter().map(|p| p.name).collect()
    }

    /// Whether it changes the table it names, so the session drops what it cached of it
    /// (Spark's `modifyIcebergTable`, against `withIcebergTable`).
    fn modifies_table(&self) -> bool;

    /// Whether it creates the table it names (`register_table`, `snapshot`), so the session asks for
    /// the create privilege on the table's namespace, as `CREATE TABLE` does, not for one on a table
    /// that does not exist yet, and drops what it cached of the name.
    fn creates_table(&self) -> bool {
        false
    }

    /// The storage location the arguments give the table it [creates](Self::creates_table), for the
    /// session to check the right to create there.
    fn new_location(&self, _args: &[ProcedureValue]) -> Option<String> {
        None
    }

    /// The other storage locations the arguments have the table it [creates](Self::creates_table) write
    /// its files to (`write.data.path`), for the session to check the right to create there.
    fn new_write_locations(&self, _args: &[ProcedureValue]) -> Vec<String> {
        Vec::new()
    }

    /// Whether its rows tell the caller about the table it names, so the session asks for the read
    /// privilege on that table. Only asked of a procedure that does not
    /// [modify](Self::modifies_table) it.
    fn reads_table(&self) -> bool {
        false
    }

    /// The file the arguments name for the procedure to read (`register_table`'s `metadata_file`),
    /// so the session asks for the read privilege on its path before the procedure runs, as it
    /// does for a read by path. `None` when they name none, and for an argument the procedure
    /// itself refuses (`NULL`, empty).
    fn read_path(&self, _args: &[ProcedureValue]) -> Option<String> {
        None
    }

    /// The table the arguments name as the source of files (`add_files`' `source_table`), for the
    /// session to check the right to read it and to resolve it when it is the session catalog's.
    fn source_table(&self, _args: &[ProcedureValue]) -> Option<String> {
        None
    }

    /// The table the arguments name (`table`), for the session's cache refresh and access check.
    fn table(&self, args: &[ProcedureValue]) -> Option<String>;

    /// Runs the procedure with `args`, one per parameter, cast and with defaults filled in.
    ///
    /// # Errors
    /// The procedure's failure, with a Spark error class.
    fn call<'a>(
        &'a self,
        ctx: &'a ProcedureContext,
        args: Vec<ProcedureValue>,
    ) -> BoxFuture<'a, Result<RecordBatch, KrishivError>>;
}
