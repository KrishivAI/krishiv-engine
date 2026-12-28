// SPDX-License-Identifier: Apache-2.0
//! Catalog procedures, `CALL cat.system.p(args)` (design P3-T027 PR-36e §2, §3): what a catalog
//! offers and the session runs. A procedure names its parameters (`IN` only, as Spark's
//! `validateParameterModes`), takes constant arguments the session has cast to the parameter
//! types, and returns its result rows. No plan node: a `CALL` is a command, never shipped to a
//! worker.

use std::fmt;

use arrow_array::RecordBatch;
use krishiv_common::error::KrishivError;

use crate::analyzer::BoxFuture;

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
        }
    }

    /// The same context, in a session that confines paths when `confined`.
    #[must_use]
    pub fn with_confined(mut self, confined: bool) -> Self {
        self.confined = confined;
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

    /// Whether its rows tell the caller about the table it names, so the session asks for the read
    /// privilege on that table. Only asked of a procedure that does not
    /// [modify](Self::modifies_table) it.
    fn reads_table(&self) -> bool {
        false
    }

    /// Whether it creates the table it names (`register_table`), so the session asks for the create
    /// privilege on the table's namespace, not for one on a table that does not exist yet, and
    /// drops what it cached of the name.
    fn creates_table(&self) -> bool {
        false
    }

    /// The file the arguments name for the procedure to read (`register_table`'s `metadata_file`),
    /// so the session asks for the read privilege on its path before the procedure runs, as it
    /// does for a read by path. `None` when they name none, and for an argument the procedure
    /// itself refuses (`NULL`, empty).
    fn read_path(&self, _args: &[ProcedureValue]) -> Option<String> {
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
