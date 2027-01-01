// SPDX-License-Identifier: Apache-2.0
//! AST nodes of the pipeline-dataset statements (`CREATE MATERIALIZED VIEW`, `CREATE STREAMING TABLE`,
//! `CREATE FLOW`), `LOAD DATA` and `INSERT OVERWRITE [LOCAL] DIRECTORY`.

use super::*;

/// What a [`CreatePipelineDataset`] creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PipelineDatasetKind {
    /// `CREATE MATERIALIZED VIEW`.
    MaterializedView,
    /// `CREATE STREAMING TABLE`.
    StreamingTable,
}

impl PipelineDatasetKind {
    /// The words Spark shows for it (`<pipelineDatasetType>`).
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::MaterializedView => "MATERIALIZED VIEW",
            Self::StreamingTable => "STREAMING TABLE",
        }
    }
}

/// `CREATE MATERIALIZED VIEW | STREAMING TABLE [IF NOT EXISTS] name [(columns)] [clauses] [AS query]`:
/// the `CREATE TABLE` clauses over a pipeline dataset.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CreatePipelineDataset {
    /// Which dataset.
    pub kind: PipelineDatasetKind,
    /// The name, columns, clauses and query, as a `CREATE TABLE` reads them.
    pub table: CreateTable,
    /// The incremental maintenance clauses of a materialized view (a Krishiv extension, ADR 0018); `None` when
    /// none is written, which is Spark's own pipeline form.
    pub maintenance: Option<ViewMaintenance>,
    /// The `FLOW AUTO CDC` tail of a streaming table.
    pub auto_cdc: Option<AutoCdc>,
    /// Source text, from `CREATE` to the end of the statement.
    pub span: Span,
}

/// `[PRIMARY KEY (columns)] [REFRESH ...] [INCREMENTAL ...]` of a `CREATE MATERIALIZED VIEW`, and
/// `[ON DEFINITION CHANGE ERROR]` of a `CREATE OR REPLACE` one, in any order among the table clauses.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct ViewMaintenance {
    /// `PRIMARY KEY (columns)` written as a clause; empty when not written.
    pub primary_key: Vec<Ident>,
    /// `REFRESH ...`.
    pub refresh: Option<RefreshSchedule>,
    /// `INCREMENTAL ...`.
    pub incremental: Option<IncrementalMode>,
    /// `ON DEFINITION CHANGE ERROR`: the replace is refused when the stored definition differs, instead of
    /// recomputing the view.
    pub on_definition_change_error: bool,
    /// The first of these clauses written a second time (`DUPLICATE_CLAUSES`).
    pub duplicate_clause: Option<&'static str>,
}

/// When a materialized view is refreshed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RefreshSchedule {
    /// `REFRESH MANUAL`.
    Manual,
    /// `REFRESH EVERY '<interval>'`: the interval text as written.
    Every(String),
    /// `REFRESH CONTINUOUS`: parsed so the refusal can name it.
    Continuous,
}

/// How a refresh may compute a materialized view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum IncrementalMode {
    /// `INCREMENTAL AUTO`: incremental when possible, else a full recompute.
    Auto,
    /// `INCREMENTAL ALWAYS`: a view that cannot be maintained incrementally is refused.
    Always,
    /// `INCREMENTAL NEVER`: every refresh recomputes.
    Never,
}

/// `CREATE FLOW name [COMMENT '...'] AS` and an insert or `AUTO CDC INTO target`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CreateFlow {
    /// The flow name.
    pub name: DdlName,
    /// `COMMENT '...'`.
    pub comment: Option<String>,
    /// What the flow does.
    pub body: FlowBody,
    /// Source text, from `CREATE` to the end of the statement.
    pub span: Span,
}

/// `LOAD DATA [LOCAL] INPATH 'path' [OVERWRITE] INTO TABLE name [PARTITION (...)]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LoadData {
    /// `LOCAL`.
    pub local: bool,
    /// The path.
    pub path: String,
    /// `OVERWRITE`.
    pub overwrite: bool,
    /// The target table.
    pub table: DdlName,
    /// `PARTITION (...)`.
    pub partition: Option<PartitionSpec>,
    /// Source text, from `LOAD` to the end of the statement.
    pub span: Span,
}

/// How an [`InsertDirectory`] writes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DirectoryFormat {
    /// `USING provider [OPTIONS (...)]`.
    Provider {
        /// The data source.
        provider: ObjectName,
        /// The options.
        options: Vec<TableOption>,
    },
    /// `[ROW FORMAT ...] [STORED AS ...]` (the Hive form).
    Hive {
        /// `ROW FORMAT ...`.
        row_format: Option<RowFormat>,
        /// `STORED AS ...`.
        file_format: Option<FileFormat>,
    },
}

/// `INSERT OVERWRITE [LOCAL] DIRECTORY ['path'] format query`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InsertDirectory {
    /// `LOCAL`.
    pub local: bool,
    /// The directory, when written outside `OPTIONS`.
    pub path: Option<String>,
    /// The format.
    pub format: DirectoryFormat,
    /// The rows to write.
    pub query: Box<Query>,
    /// Source text of the insert header, from `INSERT` to the end of the format (Spark's `insertInto` context).
    pub header_span: Span,
    /// Source text, from `INSERT` to the end of the statement.
    pub span: Span,
}

impl InsertDirectory {
    /// The `path` key of `OPTIONS`, if written: its string value (`""` when the value is not a string
    /// literal).
    #[must_use]
    pub fn option_path(&self) -> Option<&str> {
        let DirectoryFormat::Provider { options, .. } = &self.format else {
            return None;
        };
        let option = options.iter().find(|o| {
            o.key.parts.len() == 1
                && o.key
                    .parts
                    .first()
                    .is_some_and(|p| p.value.eq_ignore_ascii_case("path"))
        })?;
        Some(match option.value.as_ref().map(|e| &e.kind) {
            Some(ExprKind::Literal(Literal::String(s))) => s,
            _ => "",
        })
    }

    /// Whether the directory is written outside `OPTIONS` (Spark counts an empty literal as none).
    #[must_use]
    pub fn has_path(&self) -> bool {
        self.path.as_deref().is_some_and(|p| !p.is_empty())
    }

    /// Whether `OPTIONS` carries a `path` (an empty value counts as none, as in Spark).
    #[must_use]
    pub fn has_path_option(&self) -> bool {
        self.option_path().is_some_and(|p| !p.is_empty())
    }
}

/// What a flow does.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum FlowBody {
    /// `INSERT INTO|OVERWRITE target query`.
    Insert(Box<Insert>),
    /// `AUTO CDC INTO target ...`.
    AutoCdc(Box<AutoCdcInto>),
}

/// `AUTO CDC INTO target` with its parameters.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AutoCdcInto {
    /// The table the changes are applied to.
    pub target: DdlName,
    /// The parameters.
    pub params: AutoCdc,
}

/// The parameters of `AUTO CDC`: `FROM source KEYS (..)` and the clauses after them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AutoCdc {
    /// The change feed. Spark takes only a stream, `STREAM t`; validation refuses anything else.
    pub source: TableFactor,
    /// `KEYS (a, b)`.
    pub keys: Vec<Ident>,
    /// `APPLY AS DELETE WHEN expr`.
    pub delete_when: Option<Expr>,
    /// `SEQUENCE BY expr`. Required; validation reports its absence.
    pub sequence_by: Option<Expr>,
    /// `COLUMNS (a, b)` or `COLUMNS * EXCEPT (a, b)`.
    pub columns: Option<ColumnSelection>,
    /// The number of `STORED AS SCD TYPE n`, as written. Validation takes 1 and 2; without the clause the type is 1.
    pub scd_type: Option<String>,
    /// `TRACK HISTORY ON (a, b)` or `TRACK HISTORY ON * EXCEPT (a, b)`.
    pub track_history: Option<ColumnSelection>,
    /// The first clause that is written twice, which validation refuses.
    pub duplicate_clause: Option<&'static str>,
    /// From `FROM` to the end of the last clause.
    pub span: Span,
}

/// Columns by name, or all but some.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ColumnSelection {
    /// `(a, b)`.
    Only(Vec<Ident>),
    /// `* EXCEPT (a, b)`.
    Except(Vec<Ident>),
}

/// `ALTER PIPELINE name OWNER TO [USER: | SERVICE:] owner`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AlterPipeline {
    /// The pipeline's name, as written.
    pub name: String,
    /// Whether the new owner is a service (`SERVICE:`), not a user.
    pub service: bool,
    /// The new owner's name.
    pub owner: String,
    /// Source text, from `ALTER` to the end of the statement.
    pub span: Span,
}

/// The relation of [`TableFactorKind::Stream`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamRelation {
    /// The table or table function after `STREAM`, without an alias: the alias belongs to the stream.
    pub relation: TableFactor,
    /// `WATERMARK expr [AS name] DELAY OF interval`.
    pub watermark: Option<StreamWatermark>,
}

/// `WATERMARK expr [AS name] DELAY OF interval`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamWatermark {
    /// The event time.
    pub expr: Expr,
    /// The name of the event time column when `expr` is not a column.
    pub name: Option<Ident>,
    /// How late a row may be.
    pub delay: Expr,
    /// The clause.
    pub span: Span,
}
