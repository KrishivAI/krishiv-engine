// SPDX-License-Identifier: Apache-2.0
//! The checks Spark's `AstBuilder` makes while it builds a plan from a
//! parse tree: `ParseException`s (and a few other errors) for statements
//! the grammar accepts. The parser keeps the facts they need in the tree;
//! these checks walk the finished tree in the order `AstBuilder` visits it
//! (a query's body before its `WITH` clause; `FROM`, the select list,
//! `WHERE`, `GROUP BY`, `HAVING` and `WINDOW` in that order; a cast's type
//! before its operand) and report the first error.
//!
//! | Check | Error class |
//! |---|---|
//! | data types | see [`types`] |
//! | numeric literals out of range / too precise | `INVALID_NUMERIC_LITERAL_RANGE`, `DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION` |
//! | typed literals (`DATE '...'`, ...) | `INVALID_TYPED_LITERAL`, `UNSUPPORTED_TYPED_LITERAL` |
//! | interval literals | see [`interval`] |
//! | a string unit in `TIMESTAMPADD` and friends | `INVALID_PARAMETER_VALUE.DATETIME_UNIT` |
//! | `IN ()` | `INVALID_SQL_SYNTAX.EMPTY_IN_PREDICATE` |
//! | `LIKE ANY ()`, a frame bound that is not a literal | `_LEGACY_ERROR_TEMP_0064` |
//! | `TRANSFORM`: a quantifier, a SerDe, a line terminator other than `\n` | see [`transform`] |
//! | pipe operators and result clause combinations | see [`pipe`] |
//! | `NEAREST BY` joins, `TABLE(...)` arguments | see [`relation`] |
//! | `TABLESAMPLE` with no method, an out-of-range percentage, `SYSTEM` misuse, byte and column forms | see [`sample`] |
//! | duplicate CTE names, duplicate window names | `DUPLICATED_CTE_NAMES`, `INVALID_SQL_SYNTAX.REPETITIVE_WINDOW_DEFINITION` |
//! | `MAX RECURSION LEVEL` without `RECURSIVE`, a table option without a value | `_LEGACY_ERROR_TEMP_0035` |
//! | `NATURAL JOIN LATERAL`, `JOIN LATERAL ... USING` | `INCOMPATIBLE_JOIN_TYPES`, `UNSUPPORTED_FEATURE.LATERAL_JOIN_USING` |
//! | `VALUES` rows of different widths | `INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH` |
//! | `()` in `ROLLUP` / `CUBE` | `_LEGACY_ERROR_TEMP_0051` |
//! | `CREATE FUNCTION` parameters with `GENERATED` or constraints; a characteristic written twice | `INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_GENERATED_COLUMNS_AS_PARAMETERS`, `INVALID_SQL_SYNTAX.CREATE_FUNC_WITH_COLUMN_CONSTRAINTS`, `DUPLICATE_CLAUSES` |
//! | a `CREATE TABLE` column descriptor or clause written twice | `CREATE_TABLE_COLUMN_DESCRIPTOR_DUPLICATE`, `DUPLICATE_CLAUSES` |
//! | a repeated or zero identity option | `IDENTITY_COLUMNS_DUPLICATED_SEQUENCE_GENERATOR_OPTION`, `IDENTITY_COLUMNS_ILLEGAL_STEP` |
//! | `SKEWED BY`; `USING` with `STORED AS` / `ROW FORMAT`; a CTAS with a schema or typed partition columns | `INVALID_STATEMENT_OR_CLAUSE`, `_LEGACY_ERROR_TEMP_0035` |
//! | a bucket count of 0 or above `bucketing.maxBuckets` | `INVALID_BUCKET_COUNT` |
//! | a `DESCRIBE` with `AS JSON` but no `EXTENDED`/`FORMATTED`, with a column and `AS JSON`, or with a column and a partition | `DESCRIBE_JSON_NOT_EXTENDED`, `UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_JSON`, `UNSUPPORTED_FEATURE.DESC_TABLE_COLUMN_PARTITION` |
//! | a `DESCRIBE` partition key without a value | `INVALID_SQL_SYNTAX.EMPTY_PARTITION_VALUE` |
//! | a partition key written twice; a property key written twice (`TBLPROPERTIES`, `OPTIONS` but a `CREATE TABLE`'s, `DBPROPERTIES`, `SERDEPROPERTIES`, `WITH (...)`) | `DUPLICATE_KEY` (see [`keys`]) |
//! | a property list key without a value (`SET`) or with one (`UNSET`); a `CREATE TABLE` option without a value | `_LEGACY_ERROR_TEMP_0035` |
//!
//! Not checked here (the analyzer raises it, `Resolver::inline_table`): an inline table whose expressions fail when Spark
//! evaluates them while parsing (`INVALID_INLINE_TABLE.FAILED_SQL_EXPRESSION_EVALUATION`),
//! which needs expression evaluation.

mod analyze;
mod constraints;
mod helpers;
pub(crate) mod interval;
mod keys;
use helpers::{ddl_label, foldable, non_optional};
pub(crate) mod literal;
mod metric_view;
mod named_args;
mod pipe;
mod pipeline;
mod relation;
mod sample;
mod script;
mod spans;
mod temporal;
mod transform;
mod types;

use std::collections::HashSet;

use self::analyze::analyze_option;
use self::keys::{duplicate_key, key_text, misvalued_keys, reserved_namespace_properties};
use self::spans::{context_children_text, property_list_span};
use krishiv_common::error::{
    AlterTableColumnDescriptorDuplicate, ColumnAliasesNotAllowed,
    CreateTableColumnDescriptorDuplicate, DescribeJsonNotExtended, DuplicateClauses,
    DuplicatedCteNames, FeatureNotEnabled, IdentityColumnsDuplicatedSequenceGeneratorOption,
    IdentityColumnsIllegalStep, IncompatibleJoinTypes, InsertReplaceOnColumnListNotAllowed,
    InsertReplaceWhereTableAliasNotAllowed, InvalidBucketCount,
    InvalidInlineTableNumColumnsMismatch, InvalidParameterValueDatetimeUnit, InvalidSetSyntax,
    InvalidSqlSyntaxCreateFuncWithColumnConstraints,
    InvalidSqlSyntaxCreateFuncWithGeneratedColumnsAsParameters, InvalidSqlSyntaxEmptyInPredicate,
    InvalidSqlSyntaxEmptyPartitionValue, InvalidSqlSyntaxEmptyQuantifiedPattern,
    InvalidSqlSyntaxInvalidTableValuedFuncName, InvalidSqlSyntaxInvalidWindowFrameBound,
    InvalidSqlSyntaxInvalidWindowReference, InvalidSqlSyntaxRepetitiveWindowDefinition,
    InvalidSqlSyntaxShowFunctionsInvalidPattern, InvalidSqlSyntaxUnresolvedWindowReference,
    InvalidSqlSyntaxVariableTypeOrDefaultRequired, InvalidStatementOrClause, KrishivError,
    LegacyErrorTemp0035, LegacyErrorTemp0051, LegacyErrorTemp0064, LegacyErrorTemp1292,
    UnsupportedFeatureContinueExceptionHandler, UnsupportedFeatureDescTableColumnJson,
    UnsupportedFeatureDescTableColumnPartition, UnsupportedFeatureLateralJoinUsing,
    UnsupportedFeatureSchemaLevelCollations, UnsupportedFeatureSetPropertiesAndDbproperties,
    UnsupportedFeatureSqlCursor, UnsupportedFeatureTemporaryViewWithSchemaBindingMode,
};

pub(crate) use self::types::data_type;
use crate::ParserOptions;
use crate::ast::{
    AlterColumnAction, AlterNamespaceAction, AlterTable, AlterTableAction, AlterView,
    AlterViewAction, CacheKind, ChangeColumnAction, ColumnConstraintKind, ColumnDef, ColumnName,
    CreateFunction, CreateNamespace, CreatePermanentView, CreateTable, CreateTableLike, DdlName,
    Delete, Describe, DescribeKind, Expr, ExprKind, FileFormat, FileFormatKind, FrameBoundKind,
    FromClause, Function, FunctionBodyKind, FunctionReturnsKind, GeneratedKind, GroupBy, GroupItem,
    GroupItemKind, GroupWith, GroupingSet, Insert, InsertClause, Join, JoinConstraint, Literal,
    Merge, MergeAction, MergeInsert, MergeSource, NamedWindow, NumKind, ObjectName,
    PartitionFieldKind, PartitionSpec, Query, Relation, RelationExt, RowFormat, RowFormatKind,
    SchemaBindingClause, Select, SelectItem, SetExpr, SetExprKind, SetVariableKind, Show, ShowKind,
    SortItem, Span, Statement, StructField, TableAlias, TableConstraintKind, TableElement,
    TableFactor, TableFactorKind, TableOption, TemporalClause, Truncate, Update, UpdateAssignment,
    WindowRef, WindowSpec, With,
};
use crate::error::{self, ParseError};
use crate::lexer::tokenize;

type R = Result<(), ParseError>;

fn at(error: impl Into<KrishivError>, span: Span) -> ParseError {
    ParseError {
        error: error.into(),
        span,
    }
}

/// Checks a statement; `sql` is its text. An `EXPLAIN` chain walks
/// from the outside in without recursion, as the parser builds it
/// without recursion.
pub(crate) fn statement(mut s: &Statement, sql: &str, opts: ParserOptions) -> R {
    loop {
        match s {
            Statement::Query(q) => return query(q, sql, opts),
            Statement::Explain(e) => {
                s = &e.statement;
            }
            // Assignments and resets carry raw strings; drops, namespaces and
            // `USE` name one object (a view, table, namespace or variable):
            // nothing Spark's builder checks. A created view's query, and a
            // CTAS query, are checked as statements of their own; `TABLE ...
            // LIKE` names two tables. The remaining commands hold no
            // expressions either, or only names and string options.
            Statement::Set(_)
            | Statement::Reset(_)
            | Statement::DropView(_)
            | Statement::DropFunction(_)
            | Statement::CreatePersistedFunction(_)
            | Statement::DropTable(_)
            | Statement::DropNamespace(_)
            | Statement::Use(_)
            | Statement::DropVariable(_)
            | Statement::AddResource(_)
            | Statement::ListResource(_)
            | Statement::Undrop(_)
            | Statement::ShowDropped(_)
            | Statement::ShowIndexes(_)
            | Statement::AccessControl(_) => return Ok(()),
            // A procedure's name, and each argument as the expression it is.
            Statement::Call(c) => {
                let checker = Checker { sql, opts };
                checker.ddl_name(&c.name)?;
                for arg in &c.args {
                    checker.expr(&arg.expr)?;
                }
                return Ok(());
            }
            Statement::CreateNamespace(n) => return Checker { sql, opts }.create_namespace(n),
            Statement::DropPermanentView(v) => return Checker { sql, opts }.ddl_name(&v.name),
            Statement::AlterNamespace(a) => {
                let checker = Checker { sql, opts };
                checker.ddl_name(&a.name)?;
                match &a.action {
                    AlterNamespaceAction::SetProperties(properties) => {
                        checker.property_list(properties, true, a.span)?;
                        checker.option_values(properties)?;
                        reserved_namespace_properties(properties, a.span)?;
                    }
                    // Schema-level collations are off in Spark 4.2
                    // (`spark.sql.collation.schemaLevel.enabled`).
                    AlterNamespaceAction::DefaultCollation(_) if !opts.schema_level_collations => {
                        return Err(at(UnsupportedFeatureSchemaLevelCollations {}, a.span));
                    }
                    _ => {}
                }
                return Ok(());
            }
            Statement::Show(s) => return Checker { sql, opts }.show(s),
            Statement::Refresh(r) => {
                return r
                    .kind
                    .name()
                    .map_or(Ok(()), |n| Checker { sql, opts }.ddl_name(n));
            }
            Statement::Repair(r) => return Checker { sql, opts }.ddl_name(&r.table),
            Statement::CreatePermanentView(v) => {
                return Checker { sql, opts }.create_permanent_view(v);
            }
            Statement::CreateMetricView(v) => {
                return Checker { sql, opts }.create_metric_view(v);
            }
            Statement::AlterTable(a) => return Checker { sql, opts }.alter_table(a),
            Statement::AlterView(a) => return Checker { sql, opts }.alter_view(a),
            Statement::Insert(i) => return Checker { sql, opts }.insert(i),
            Statement::Delete(d) => return Checker { sql, opts }.delete(d),
            Statement::Update(u) => return Checker { sql, opts }.update(u),
            Statement::Merge(m) => return Checker { sql, opts }.merge(m),
            Statement::Truncate(t) => return Checker { sql, opts }.truncate(t),
            Statement::Optimize(o) => {
                return Checker { sql, opts }.layout(&o.table, o.where_clause.as_ref());
            }
            Statement::Reorg(r) => {
                return Checker { sql, opts }.layout(&r.table, r.where_clause.as_ref());
            }
            Statement::Describe(d) => return Checker { sql, opts }.describe(d),
            Statement::Cache(c) => match &c.kind {
                CacheKind::Cache {
                    name,
                    query,
                    options,
                    ..
                } => {
                    let checker = Checker { sql, opts };
                    checker.ddl_name(name)?;
                    checker.property_list(options, true, c.span)?;
                    options
                        .iter()
                        .filter_map(|o| o.value.as_ref())
                        .try_for_each(|e| checker.expr(e))?;
                    if let Some(q) = query {
                        checker.query(q)?;
                    }
                    return Ok(());
                }
                CacheKind::Uncache { name, .. } => return Checker { sql, opts }.ddl_name(name),
                _ => return Ok(()),
            },
            Statement::Analyze(a) => {
                analyze_option(a.unexpected.as_ref(), a.span)?;
                let checker = Checker { sql, opts };
                checker.ddl_name(&a.table)?;
                checker.partition_values(a.partition.as_ref())?;
                return Ok(());
            }
            Statement::AnalyzeTables(a) => {
                analyze_option(a.unexpected.as_ref(), a.span)?;
                let checker = Checker { sql, opts };
                return a.namespace.as_ref().map_or(Ok(()), |n| checker.ddl_name(n));
            }
            Statement::CreateTableLike(t) => return Checker { sql, opts }.create_table_like(t),
            Statement::CreateView(v) => return query(&v.query, sql, opts),
            Statement::CreateFunction(f) => return Checker { sql, opts }.create_function(f),
            Statement::CreateTable(t) => return Checker { sql, opts }.create_table(t),
            Statement::CreatePipelineDataset(c) => {
                return Checker { sql, opts }.pipeline_dataset(c);
            }
            Statement::CreateFlow(f) => return Checker { sql, opts }.create_flow(f),
            Statement::InsertDirectory(d) => return Checker { sql, opts }.insert_directory(d),
            Statement::LoadData(l) => {
                let checker = Checker { sql, opts };
                checker.ddl_name(&l.table)?;
                checker.partition_values(l.partition.as_ref())?;
                return Ok(());
            }
            Statement::DeclareVariable(v) => {
                // Neither a type nor a default: Spark rejects the declaration
                // after parsing, with `INVALID_SQL_SYNTAX` at the statement.
                if v.data_type.is_none() && v.default.is_none() {
                    return Err(at(InvalidSqlSyntaxVariableTypeOrDefaultRequired {}, v.span));
                }
                if let Some(t) = &v.data_type {
                    data_type(t, opts)?;
                }
                if let Some(e) = &v.default {
                    Checker { sql, opts }.expr(e)?;
                }
                return Ok(());
            }
            Statement::Script(c) => {
                script::check(c, opts)?;
                return script(c, sql, opts);
            }
            Statement::ExecuteImmediate(e) => {
                let checker = Checker { sql, opts };
                checker.expr(&e.query)?;
                return e.using.iter().try_for_each(|a| checker.expr(&a.value));
            }
            Statement::SetVariable(v) => match &v.kind {
                SetVariableKind::Single { assignments } => {
                    let checker = Checker { sql, opts };
                    assignments
                        .iter()
                        .try_for_each(|a| checker.expr(&a.value))?;
                    return Ok(());
                }
                SetVariableKind::Row {
                    targets,
                    query: row,
                } => {
                    // No targets: Spark rejects the assignment after parsing,
                    // with `INVALID_SET_SYNTAX` at the statement.
                    if targets.is_empty() {
                        return Err(at(InvalidSetSyntax {}, v.span));
                    }
                    return query(row, sql, opts);
                }
            },
        }
    }
}

/// Checks a query statement; `sql` is its text.
pub(crate) fn query(q: &Query, sql: &str, opts: ParserOptions) -> R {
    Checker { sql, opts }.query(q)
}

/// Checks the column types of a table schema.
pub(crate) fn columns(columns: &[StructField], opts: ParserOptions) -> R {
    columns
        .iter()
        .try_for_each(|c| data_type(&c.data_type, opts))
}

/// Checks one named-expression string (`F.expr`, `selectExpr` once per
/// argument string, `filter`/`where` strings); `sql` is its text.
pub(crate) fn expression(e: &Expr, sql: &str, opts: ParserOptions) -> R {
    Checker { sql, opts }.expr(e)
}

/// Functions whose first argument is a `datetimeUnit`: a string there is
/// an error (`TIMESTAMPADD('DAY', ...)`).
const UNIT_FUNCTIONS: &[&str] = &[
    "TIMESTAMPADD",
    "DATEADD",
    "DATE_ADD",
    "TIMESTAMPDIFF",
    "DATEDIFF",
    "DATE_DIFF",
    "TIMEDIFF",
];

struct Checker<'a> {
    sql: &'a str,
    opts: ParserOptions,
}

impl Checker<'_> {
    /// `CREATE FUNCTION`, in the order Spark's builder visits it: the
    /// parameters (their types and defaults, then `GENERATED` and
    /// constraints, which a function does not take), the return type or
    /// columns, the characteristics (a repeated one is `DUPLICATE_CLAUSES`)
    /// and the body.
    fn create_function(&self, f: &CreateFunction) -> R {
        for p in &f.params {
            self.column_def(p, f.span)?;
            if p.generated.is_some() {
                return Err(at(
                    InvalidSqlSyntaxCreateFuncWithGeneratedColumnsAsParameters {},
                    f.span,
                ));
            }
            if !p.constraints.is_empty() {
                return Err(at(
                    InvalidSqlSyntaxCreateFuncWithColumnConstraints {},
                    f.span,
                ));
            }
        }
        match f.returns.as_ref().map(|r| &r.kind) {
            Some(FunctionReturnsKind::Type(t)) => data_type(t, self.opts)?,
            Some(FunctionReturnsKind::Table(Some(columns))) => {
                columns
                    .iter()
                    .try_for_each(|c| data_type(&c.data_type, self.opts))?;
            }
            _ => {}
        }
        if let Some(clause) = f.characteristics.duplicate {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                f.span,
            ));
        }
        match &f.body.kind {
            FunctionBodyKind::Expr(e) => self.expr(e),
            FunctionBodyKind::Query(q) => self.query(q),
        }
    }

    /// `CREATE TABLE`, in the order Spark's builder visits it: the name,
    /// the column definitions and table constraints, the clauses (their
    /// duplicates first, then `SKEWED BY`, then their contents, the bucket
    /// count among them), `USING` beside a serde clause, the CTAS query,
    /// and last the CTAS restrictions.
    fn create_table(&self, t: &CreateTable) -> R {
        self.ddl_name(&t.name)?;
        for element in &t.elements {
            match element {
                TableElement::Column(c) => self.column_def(c, t.span)?,
                TableElement::Constraint(c) => self.table_constraint(c)?,
            }
        }
        Self::one_primary_key(t)?;
        if let Some(clause) = t.duplicate_clause {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                t.span,
            ));
        }
        if t.skew.is_some() {
            return Err(at(
                InvalidStatementOrClause {
                    operation: "CREATE TABLE ... SKEWED BY".to_owned(),
                },
                t.span,
            ));
        }
        for field in &t.partitioned_by {
            match &field.kind {
                PartitionFieldKind::Column(c) => {
                    self.column_name(&c.name)?;
                    data_type(&c.data_type, self.opts)?;
                }
                PartitionFieldKind::Transform(f) => {
                    self.ddl_name(&f.name)?;
                    f.args.iter().try_for_each(|e| self.expr(e))?;
                }
            }
        }
        if let Some(b) = &t.bucket
            && (b.buckets == 0 || b.buckets > self.opts.max_buckets)
        {
            return Err(at(
                InvalidBucketCount {
                    bucketing_max_buckets: self.opts.max_buckets.to_string(),
                    num_buckets: b.buckets.to_string(),
                },
                b.span,
            ));
        }
        // `visitCreateTableClauses`: the properties, the options, the ROW FORMAT against the file
        // format, then the SerDe's properties.
        self.property_list(&t.tblproperties, true, t.span)?;
        self.expression_options(&t.options, t.span)?;
        self.option_values(&t.tblproperties)?;
        self.row_format_file_format(t.row_format.as_ref(), t.file_format.as_ref(), t.span)?;
        self.serde_properties(t.row_format.as_ref())?;
        self.using_with_serde(
            "CREATE TABLE ... USING ...",
            t.using.as_ref(),
            (t.row_format.as_ref(), t.file_format.as_ref()),
            t.span,
        )?;
        let Some(q) = &t.as_query else {
            return Ok(());
        };
        self.query(q)?;
        let ctas = |message: &str| {
            Err(at(
                LegacyErrorTemp0035 {
                    message: message.to_owned(),
                },
                t.span,
            ))
        };
        if !t.elements.is_empty() {
            return ctas(constraints::ctas_elements(&t.elements));
        }
        if t.partitioned_by
            .iter()
            .any(|f| matches!(f.kind, PartitionFieldKind::Column(_)))
        {
            return ctas(
                "Partition column types may not be specified in Create Table As Select (CTAS)",
            );
        }
        Ok(())
    }

    /// `CREATE TABLE ... LIKE`: a clause written twice, then `USING` beside
    /// a serde clause.
    fn create_table_like(&self, t: &CreateTableLike) -> R {
        if let Some(clause) = t.duplicate_clause {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                t.span,
            ));
        }
        // `visitCreateTableLike` checks the ROW FORMAT against the file format and reads the SerDe's
        // properties before it checks `USING` beside a serde clause, and the table's properties after.
        self.row_format_file_format(t.row_format.as_ref(), t.file_format.as_ref(), t.span)?;
        self.serde_properties(t.row_format.as_ref())?;
        self.using_with_serde(
            "CREATE TABLE LIKE ... USING ...",
            t.using.as_ref(),
            (t.row_format.as_ref(), t.file_format.as_ref()),
            t.span,
        )?;
        self.property_list(&t.tblproperties, true, t.span)
    }

    /// `CREATE DATABASE|SCHEMA|NAMESPACE`, in `visitCreateNamespace`'s order: a clause written
    /// twice, both `PROPERTIES` and `DBPROPERTIES`, the property list, then its reserved keys.
    fn create_namespace(&self, n: &CreateNamespace) -> R {
        if let Some(clause) = n.duplicate_clause {
            return Err(at(
                DuplicateClauses {
                    clause_name: clause.to_owned(),
                },
                n.span,
            ));
        }
        if n.properties_and_dbproperties {
            return Err(at(
                UnsupportedFeatureSetPropertiesAndDbproperties {},
                n.span,
            ));
        }
        self.property_list(&n.properties, true, n.span)?;
        // Spark 4.2 then refuses `DEFAULT COLLATION` unless `spark.sql.collation.schemaLevel.enabled`;
        // its golden suite runs with it on, and Krishiv accepts the clause (not checked here).
        reserved_namespace_properties(&n.properties, n.span)
    }

    /// Spark's `validateRowFormatFileFormat`, when both a `ROW FORMAT` and a `STORED AS|BY` are
    /// written: `ROW FORMAT SERDE` only with `STORED AS` `sequencefile`, `textfile` or `rcfile`,
    /// `ROW FORMAT DELIMITED` only with `textfile` (any case, unquoted; the name lower-cased in the
    /// message, unknown names included), and `STORED BY` with neither; else
    /// `_LEGACY_ERROR_TEMP_0035` at `statement`. `STORED AS INPUTFORMAT .. OUTPUTFORMAT ..`, which
    /// takes any row format, does not parse here.
    fn row_format_file_format(
        &self,
        row_format: Option<&RowFormat>,
        file_format: Option<&FileFormat>,
        statement: Span,
    ) -> R {
        let (Some(row_format), Some(file_format)) = (row_format, file_format) else {
            return Ok(());
        };
        let message = match (&row_format.kind, &file_format.kind) {
            (kind, FileFormatKind::StoredAs(name)) => {
                let format = name
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".")
                    .to_lowercase();
                match kind {
                    RowFormatKind::Serde(_)
                        if !matches!(&*format, "sequencefile" | "textfile" | "rcfile") =>
                    {
                        format!(
                            "ROW FORMAT SERDE is incompatible with format '{format}', which also \
                             specifies a serde"
                        )
                    }
                    RowFormatKind::Delimited(_) if format != "textfile" => format!(
                        "ROW FORMAT DELIMITED is only compatible with 'textfile', not '{format}'"
                    ),
                    _ => return Ok(()),
                }
            }
            // Spark's "should never happen" arm, reached by `STORED BY`.
            (_, FileFormatKind::StoredBy(_)) => format!(
                "Unexpected combination of {} and {}",
                context_children_text(self.sql, row_format.span, usize::MAX),
                context_children_text(self.sql, file_format.span, 2),
            ),
        };
        Err(at(LegacyErrorTemp0035 { message }, statement))
    }

    /// `ROW FORMAT SERDE '...' WITH SERDEPROPERTIES (...)`: a property list whose missing values
    /// Spark reports at the `ROW FORMAT` clause (`visitRowFormatSerde`).
    fn serde_properties(&self, row_format: Option<&RowFormat>) -> R {
        match row_format {
            Some(RowFormat {
                kind: RowFormatKind::Serde(serde),
                span,
            }) => self.property_list(&serde.properties, true, *span),
            _ => Ok(()),
        }
    }

    /// `USING provider` together with `STORED AS` or `ROW FORMAT` (Spark's
    /// `invalidStatement`, named `what` plus the clauses as Spark's
    /// `SerdeInfo.describe` writes them). With `STORED BY`, Spark's error is
    /// about that clause alone; it is only raised here beside `USING`.
    fn using_with_serde(
        &self,
        what: &str,
        using: Option<&ObjectName>,
        (row_format, file_format): (Option<&RowFormat>, Option<&FileFormat>),
        statement: Span,
    ) -> R {
        if using.is_none() || (row_format.is_none() && file_format.is_none()) {
            return Ok(());
        }
        let operation = match file_format.map(|f| &f.kind) {
            Some(FileFormatKind::StoredBy(_)) => "STORED BY".to_owned(),
            stored => {
                let serde = match row_format.map(|r| &r.kind) {
                    Some(RowFormatKind::Serde(s)) => format!("ROW FORMAT SERDE {}", s.class),
                    Some(RowFormatKind::Delimited(d))
                        if d.fields_terminated_by.is_some()
                            || d.escaped_by.is_some()
                            || d.collection_items_terminated_by.is_some()
                            || d.map_keys_terminated_by.is_some()
                            || d.lines_terminated_by.is_some() =>
                    {
                        "ROW FORMAT DELIMITED".to_owned()
                    }
                    _ => String::new(),
                };
                match stored {
                    Some(FileFormatKind::StoredAs(name)) => {
                        let name = self.sql.get(name.span.range()).unwrap_or_default();
                        format!("{what} STORED AS {name} {serde}")
                    }
                    _ => format!("{what} {serde}"),
                }
            }
        };
        Err(at(InvalidStatementOrClause { operation }, statement))
    }

    /// A `CREATE VIEW` beyond the legacy temporary views, in the order
    /// Spark's builder checks it. `createView` (`AS query`): `PARTITIONED
    /// ON`, a duplicate clause, `OR REPLACE` with `IF NOT EXISTS`, the
    /// properties, `TBLPROPERTIES` or `WITH SCHEMA` on a temporary view, the names,
    /// options and query, then `IF NOT EXISTS` on a temporary view and its
    /// qualifier. `createTempViewUsing`: the names, types and options,
    /// then the qualifier.
    fn create_permanent_view(&self, v: &CreatePermanentView) -> R {
        if v.query.is_some() {
            if v.partitioned_on {
                return Err(at(
                    InvalidStatementOrClause {
                        operation: "CREATE VIEW ... PARTITIONED ON".to_owned(),
                    },
                    v.span,
                ));
            }
            if let Some(clause) = v.duplicate_clause {
                return Err(at(
                    DuplicateClauses {
                        clause_name: clause.to_owned(),
                    },
                    v.span,
                ));
            }
            if v.if_not_exists && v.or_replace {
                return Err(error::create_view_with_if_not_exists_and_replace(
                    ddl_label(&v.name, self.sql),
                    v.span,
                ));
            }
            // Spark 4.2.0 reads the properties here: after `PARTITIONED ON`, a duplicate clause and
            // `OR REPLACE` with `IF NOT EXISTS`, before the temporary-view checks and the query.
            self.property_list(&v.tblproperties, true, v.span)?;
            if v.temporary && !v.tblproperties.is_empty() {
                return Err(at(
                    LegacyErrorTemp0035 {
                        message: "TBLPROPERTIES can't coexist with CREATE TEMPORARY VIEW"
                            .to_owned(),
                    },
                    v.span,
                ));
            }
            if v.temporary && v.schema_binding.is_some() {
                return Err(at(
                    UnsupportedFeatureTemporaryViewWithSchemaBindingMode {},
                    v.span,
                ));
            }
        }
        self.ddl_name(&v.name)?;
        for c in &v.columns {
            self.column_name(&c.name)?;
            if let Some(t) = &c.data_type {
                data_type(t, self.opts)?;
            }
        }
        if v.query.is_none() {
            self.property_list(&v.options, true, v.span)?;
        }
        v.options
            .iter()
            .chain(&v.tblproperties)
            .filter_map(|o| o.value.as_ref())
            .try_for_each(|e| self.expr(e))?;
        if let Some(q) = &v.query {
            self.query(q)?;
            if v.temporary && v.if_not_exists {
                return Err(error::temp_view_if_not_exists(v.span));
            }
        }
        if !v.temporary {
            // Spark reads the mode after the query (`visitSchemaBinding`).
            return v
                .schema_binding
                .as_ref()
                .map_or(Ok(()), |b| self.schema_binding(b));
        }
        let DdlName::Parts(name) = &v.name else {
            return Ok(());
        };
        let words: Vec<&str> = name.parts.iter().map(|p| p.value.as_str()).collect();
        if v.query.is_none() && (v.global || !self.opts.qualified_temp_functions) {
            // A global datasource view keeps its database, which Spark
            // rejects when it builds the command; before 4.2 so does a
            // session one.
            if words.len() > 1 {
                return Err(at(
                    LegacyErrorTemp1292 {
                        table_ident: words.iter().map(|w| quote(w)).collect::<Vec<_>>().join("."),
                    },
                    v.span,
                ));
            }
            return Ok(());
        }
        // Before Spark 4.2 a temporary view's name has one part.
        if !v.global && !self.opts.qualified_temp_functions && words.len() > 1 {
            let shown: Vec<String> = words.iter().map(|w| quote(w)).collect();
            return Err(if words.len() == 2 {
                error::temp_view_name_too_many_name_parts(shown.join("."), v.span)
            } else {
                error::identifier_too_many_name_parts(shown.join("."), 2, v.span)
            });
        }
        // `normalizeTempViewIdentifier`: `session.v` and
        // `system.session.v` are a temporary view's own qualifiers.
        let allowed = match words.as_slice() {
            [_] => true,
            [s, _] => s.eq_ignore_ascii_case("session"),
            [c, s, _] => c.eq_ignore_ascii_case("system") && s.eq_ignore_ascii_case("session"),
            _ => false,
        };
        if allowed {
            return Ok(());
        }
        let (last, init) = words.split_last().unwrap_or((&"", &[]));
        Err(error::invalid_temp_obj_qualifier(
            "VIEW",
            quote(last),
            init.iter().map(|w| quote(w)).collect::<Vec<_>>().join("."),
            v.span,
        ))
    }

    /// An `ALTER TABLE`: its name, then its action's expressions.
    fn alter_table(&self, a: &AlterTable) -> R {
        self.ddl_name(&a.table)?;
        match &a.action {
            AlterTableAction::AddColumns(columns, _) => columns.iter().try_for_each(|c| {
                // A repeated `FIRST`/`AFTER` is the only descriptor `ADD COLUMNS` can repeat; Spark reports it
                // at the column, with its own class.
                if let Some(option) = c.duplicate_descriptor {
                    self.column_name(&c.name)?;
                    return Err(at(
                        AlterTableColumnDescriptorDuplicate {
                            r#type: "ADD".to_owned(),
                            column_name: self.column_label(&c.name),
                            option_name: option.to_owned(),
                        },
                        c.span,
                    ));
                }
                self.column_def(c, a.span)
            }),
            AlterTableAction::DropColumns(columns, _) | AlterTableAction::ClusterBy(columns) => {
                columns.iter().try_for_each(|c| self.column_name(c))
            }
            AlterTableAction::RenameColumn { from, to, .. } => {
                self.column_name(from)?;
                self.column_name(to)
            }
            AlterTableAction::RenameTo { name, .. } => self.rename_target(name),
            AlterTableAction::ChangeColumn { name, action, .. } => {
                self.column_name(name)?;
                match action {
                    ChangeColumnAction::Type(t) => data_type(t, self.opts),
                    ChangeColumnAction::After(c) => self.column_name(c),
                    _ => Ok(()),
                }
            }
            AlterTableAction::AlterColumn { name, action, .. } => {
                self.column_name(name)?;
                match action {
                    AlterColumnAction::SetDefault(e) => self.expr(e),
                    _ => Ok(()),
                }
            }
            AlterTableAction::SetTblProperties(properties)
            | AlterTableAction::SetSerdeProperties(properties) => {
                self.property_list(properties, true, a.span)?;
                self.option_values(properties)
            }
            AlterTableAction::SetPartitionSerdeProperties {
                partition,
                properties,
                ..
            } => {
                // Spark 4.2.0 reads the properties before the partition spec.
                self.property_list(properties, true, a.span)?;
                self.partition_values(Some(partition))?;
                self.option_values(properties)
            }
            AlterTableAction::UnsetTblProperties { keys, .. } => {
                self.property_list(keys, false, a.span)?;
                self.option_values(keys)
            }
            AlterTableAction::AddPartition { parts, .. } => {
                parts
                    .iter()
                    .try_for_each(|p| self.partition_values(Some(&p.spec)))?;
                parts.iter().try_for_each(|p| non_optional(&p.spec))
            }
            AlterTableAction::DropPartition { specs, .. } => {
                specs
                    .iter()
                    .try_for_each(|s| self.partition_values(Some(s)))?;
                specs.iter().try_for_each(non_optional)
            }
            AlterTableAction::RenamePartition { from, to, .. } => {
                self.partition_values(Some(from))?;
                non_optional(from)?;
                self.partition_values(Some(to))?;
                non_optional(to)
            }
            AlterTableAction::SetPartitionLocation { partition, .. } => {
                self.partition_values(Some(partition))?;
                non_optional(partition)
            }
            AlterTableAction::CommentOnColumns { columns, .. } => {
                columns.iter().try_for_each(|(c, _)| self.column_name(c))
            }
            AlterTableAction::SetLocation(_)
            | AlterTableAction::SetComment(_)
            | AlterTableAction::RecoverPartitions
            | AlterTableAction::CreateRef(_)
            | AlterTableAction::DropRef { .. }
            | AlterTableAction::DropConstraint { .. }
            | AlterTableAction::CreateIndex(_)
            | AlterTableAction::DropIndex { .. }
            | AlterTableAction::OptimizeIndex { .. } => Ok(()),
            AlterTableAction::AddConstraint(c) => self.table_constraint(c),
        }
    }

    /// An `ALTER VIEW`: its name, then its action's query, if any.
    fn alter_view(&self, a: &AlterView) -> R {
        self.ddl_name(&a.name)?;
        match &a.action {
            AlterViewAction::SetQuery { query, .. } => self.query(query),
            AlterViewAction::SetTblProperties(properties) => {
                self.property_list(properties, true, a.span)?;
                self.option_values(properties)
            }
            AlterViewAction::UnsetTblProperties { keys, .. } => {
                self.property_list(keys, false, a.span)?;
                self.option_values(keys)
            }
            AlterViewAction::SetSchemaBinding(b) => self.schema_binding(b),
            AlterViewAction::RenameTo { .. } => Ok(()),
        }
    }

    /// A `WITH SCHEMA ...` clause: `FEATURE_NOT_ENABLED` unless
    /// `spark.sql.legacy.viewSchemaBindingMode` is on (`visitSchemaBinding`).
    fn schema_binding(&self, b: &SchemaBindingClause) -> R {
        if self.opts.view_schema_binding {
            return Ok(());
        }
        Err(at(
            FeatureNotEnabled {
                feature_name: "VIEW ... WITH SCHEMA ...".to_owned(),
                config_key: "spark.sql.legacy.viewSchemaBindingMode".to_owned(),
                config_value: "true".to_owned(),
            },
            b.span,
        ))
    }

    /// An `INSERT`: each clause's partition values, row filter and query.
    fn insert(&self, i: &Insert) -> R {
        for c in &i.clauses {
            self.insert_clause(c)?;
        }
        Ok(())
    }

    /// One `INSERT INTO|OVERWRITE` clause, in Spark's order: the query,
    /// then the head (`withInsertInto`): names, partition values, `IF NOT
    /// EXISTS` (rejected for `INTO`, and for `OVERWRITE` with a dynamic
    /// partition) and the `REPLACE` condition.
    fn insert_clause(&self, c: &InsertClause) -> R {
        self.query(&c.query)?;
        self.ddl_name(&c.name)?;
        for column in &c.columns {
            self.column_name(column)?;
        }
        self.partition_values(c.partition.as_ref())?;
        if c.if_not_exists && !c.overwrite {
            return Err(at(
                InvalidStatementOrClause {
                    operation: "INSERT INTO ... IF NOT EXISTS".to_owned(),
                },
                c.head_span,
            ));
        }
        if c.if_not_exists {
            let dynamic: Vec<&str> = c
                .partition
                .iter()
                .flat_map(|s| &s.parts)
                .filter(|p| p.value.is_none())
                .map(|p| p.key.value.as_str())
                .collect();
            if !dynamic.is_empty() {
                return Err(at(
                    LegacyErrorTemp0035 {
                        message: format!(
                            "IF NOT EXISTS with dynamic partitions: {}",
                            dynamic.join(", ")
                        ),
                    },
                    c.head_span,
                ));
            }
        }
        // Only `REPLACE WHERE` takes a column list; `REPLACE ON` shares its grammar rule.
        if c.replace_on.is_some() && !c.columns.is_empty() {
            return Err(at(
                InsertReplaceOnColumnListNotAllowed {},
                c.columns_span.unwrap_or(c.head_span),
            ));
        }
        let has_columns =
            |a: &Option<TableAlias>| a.as_ref().is_some_and(|a| !a.columns.is_empty());
        if c.replace_on.is_some() && (has_columns(&c.target_alias) || has_columns(&c.query_alias)) {
            return Err(at(
                ColumnAliasesNotAllowed {
                    op: "INSERT REPLACE ON".into(),
                },
                c.span,
            ));
        }
        // Spark rejects a `REPLACE WHERE` alias before it reads the options.
        if c.replace_where.is_some() && c.target_alias.is_some() {
            return Err(at(InsertReplaceWhereTableAliasNotAllowed {}, c.head_span));
        }
        // Spark spans a key without a value at the target name.
        self.property_list(&c.target_options, true, c.name.span())?;
        self.option_values(&c.target_options)?;
        if let Some(e) = &c.replace_where {
            self.expr(e)?;
        }
        if let Some(e) = &c.replace_on {
            self.expr(e)?;
        }
        Ok(())
    }

    /// A `DELETE`: its table and its filter.
    fn delete(&self, d: &Delete) -> R {
        self.ddl_name(&d.table)?;
        if let Some(e) = &d.where_clause {
            self.expr(e)?;
        }
        Ok(())
    }

    /// An `OPTIMIZE` or `REORG TABLE`: its table and its filter.
    fn layout(&self, table: &DdlName, filter: Option<&Expr>) -> R {
        self.ddl_name(table)?;
        filter.map_or(Ok(()), |e| self.expr(e))
    }

    /// An `UPDATE`: its table, assignments and filter.
    fn update(&self, u: &Update) -> R {
        self.ddl_name(&u.table)?;
        self.update_assignments(&u.assignments)?;
        if let Some(e) = &u.where_clause {
            self.expr(e)?;
        }
        Ok(())
    }

    /// The assignments of an `UPDATE` or `MERGE` action.
    fn update_assignments(&self, assignments: &[UpdateAssignment]) -> R {
        assignments.iter().try_for_each(|a| self.expr(&a.value))
    }

    /// A `MERGE`: its names, source, condition and clauses.
    fn merge(&self, m: &Merge) -> R {
        self.ddl_name(&m.target)?;
        match &m.source {
            MergeSource::Table { name, .. } => self.ddl_name(name)?,
            MergeSource::Query { query, .. } => self.query(query)?,
        }
        self.expr(&m.on)?;
        for c in &m.clauses {
            if let Some(e) = &c.condition {
                self.expr(e)?;
            }
            match &c.action {
                MergeAction::Update(assignments) => self.update_assignments(assignments)?,
                MergeAction::Insert(MergeInsert::Values { values, .. }) => {
                    values.iter().try_for_each(|e| self.expr(e))?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// A `TRUNCATE`: its table and partition values.
    fn truncate(&self, t: &Truncate) -> R {
        self.ddl_name(&t.table)?;
        self.partition_values(t.partition.as_ref())?;
        // `visitNonOptionalPartitionSpec`: every key of a TRUNCATE's spec carries a value.
        t.partition.as_ref().map_or(Ok(()), non_optional)?;
        Ok(())
    }

    /// A `DESCRIBE`: its names and query, with the checks Spark's builder
    /// makes on a table description (empty partition values, and `AS JSON`
    /// with no `EXTENDED`/`FORMATTED`, with a column, or with a column and
    /// a partition).
    fn describe(&self, d: &Describe) -> R {
        match &d.kind {
            DescribeKind::Table {
                mode,
                table,
                partition,
                column,
                as_json,
                ..
            } => {
                // `SparkSqlParser.visitDescribeRelation`: `AS JSON` without a mode, the name, then a
                // column (with a partition, or `AS JSON`), else the partition spec (its values and
                // repeated keys, then a key without a value).
                if *as_json && mode.is_none() {
                    return Err(at(
                        DescribeJsonNotExtended {
                            table_name: ddl_label(table, self.sql),
                        },
                        d.span,
                    ));
                }
                self.ddl_name(table)?;
                if !column.is_empty() {
                    if partition.is_some() {
                        return Err(at(UnsupportedFeatureDescTableColumnPartition {}, d.span));
                    }
                    if *as_json {
                        return Err(at(UnsupportedFeatureDescTableColumnJson {}, d.span));
                    }
                    return column.iter().try_for_each(|c| self.column_name(c));
                }
                self.partition_values(partition.as_ref())?;
                // The spec's map (`toMap`) is walked for a key without a value.
                let parts: Vec<_> = partition.iter().flat_map(|s| &s.parts).collect();
                let keys: Vec<&str> = parts.iter().map(|p| p.key.value.as_str()).collect();
                if let Some(key) = keys::to_map_order(&keys)
                    .into_iter()
                    .find(|k| parts.iter().any(|p| p.key.value == *k && p.value.is_none()))
                {
                    return Err(at(
                        InvalidSqlSyntaxEmptyPartitionValue {
                            part_key: quote(key),
                        },
                        d.span,
                    ));
                }
                Ok(())
            }
            DescribeKind::Function { name, .. } | DescribeKind::Namespace { name, .. } => {
                self.ddl_name(name)
            }
            DescribeKind::History { table, .. } => self.ddl_name(table),
            DescribeKind::Query { query, .. } => self.query(query),
        }
    }

    /// A `SHOW`: its names and partition values; for `SHOW FUNCTIONS`, a
    /// legacy (name) pattern beside a namespace is
    /// `INVALID_SQL_SYNTAX.SHOW_FUNCTIONS_INVALID_PATTERN` at the statement.
    fn show(&self, s: &Show) -> R {
        match &s.kind {
            ShowKind::Tables { namespace, .. } | ShowKind::Views { namespace, .. } => {
                namespace.iter().try_for_each(|n| self.ddl_name(n))
            }
            ShowKind::TableExtended {
                namespace,
                partition,
                ..
            } => {
                namespace.iter().try_for_each(|n| self.ddl_name(n))?;
                self.partition_values(partition.as_ref())
            }
            ShowKind::Columns {
                table, namespace, ..
            } => {
                self.ddl_name(table)?;
                namespace.iter().try_for_each(|n| self.ddl_name(n))
            }
            ShowKind::Functions {
                namespace,
                legacy_pattern,
                ..
            } => {
                if let (Some(_), Some(legacy)) = (namespace, legacy_pattern) {
                    let pattern = legacy
                        .parts
                        .iter()
                        .map(|p| quote(&p.value))
                        .collect::<Vec<_>>()
                        .join(".");
                    return Err(at(
                        InvalidSqlSyntaxShowFunctionsInvalidPattern { pattern },
                        s.span,
                    ));
                }
                namespace.iter().try_for_each(|n| self.ddl_name(n))
            }
            ShowKind::CreateTable { name, .. } | ShowKind::TblProperties { name, .. } => {
                self.ddl_name(name)
            }
            ShowKind::Partitions {
                name, partition, ..
            } => {
                self.ddl_name(name)?;
                self.partition_values(partition.as_ref())
            }
            _ => Ok(()),
        }
    }

    /// The values of a `PARTITION` specification's keys.
    /// Then a repeated key (lower case unless `spark.sql.caseSensitive`) is `DUPLICATE_KEY` at the spec, the key
    /// quoted by `toSQLId` (`INVALID_ATTRIBUTE_NAME_SYNTAX` when it is not an attribute name), as
    /// `AstBuilder.visitPartitionSpec` checks before the table is looked up.
    fn partition_values(&self, spec: Option<&PartitionSpec>) -> R {
        let Some(spec) = spec else {
            return Ok(());
        };
        spec.parts
            .iter()
            .filter_map(|p| p.value.as_ref())
            .try_for_each(|e| self.expr(e))?;
        let keys: Vec<String> = spec
            .parts
            .iter()
            .map(|p| {
                if self.opts.case_sensitive {
                    p.key.value.clone()
                } else {
                    p.key.value.to_lowercase()
                }
            })
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match keys::first_duplicate_key(&keys) {
            None => Ok(()),
            Some(key) => Err(at(duplicate_key(key), spec.span)),
        }
    }

    /// A key written twice in a property list (`TBLPROPERTIES`, `OPTIONS`, `DBPROPERTIES`,
    /// `SERDEPROPERTIES`, a `WITH (...)` options clause) is `DUPLICATE_KEY` at the list, the key
    /// compared as written (never lower-cased) and chosen as for a partition spec (see [`keys`]):
    /// Spark's `visitPropertyList`, before any value is looked at.
    fn property_keys(&self, properties: &[TableOption]) -> R {
        let keys: Vec<String> = properties.iter().map(|o| key_text(&o.key)).collect();
        let refs: Vec<&str> = keys.iter().map(String::as_str).collect();
        let Some(key) = keys::first_duplicate_key(&refs) else {
            return Ok(());
        };
        let (Some(first), Some(last)) = (properties.first(), properties.last()) else {
            return Ok(());
        };
        Err(at(
            duplicate_key(key),
            property_list_span(self.sql, first.span, last.span),
        ))
    }

    /// A property list as Spark's `visitPropertyKeyValues` (`set`) or `visitPropertyKeys` checks
    /// it: [`Self::property_keys`], then a `SET` list needs a value for every key and an `UNSET`
    /// list takes none: `_LEGACY_ERROR_TEMP_0035` naming the offending keys in the property map's
    /// order, at `statement` (the context around the list).
    fn property_list(&self, properties: &[TableOption], set: bool, statement: Span) -> R {
        self.property_keys(properties)?;
        let bad = misvalued_keys(properties, set);
        if bad.is_empty() {
            return Ok(());
        }
        let what = if set {
            "Values must be specified for key(s)"
        } else {
            "Values should not be specified for key(s)"
        };
        Err(at(
            LegacyErrorTemp0035 {
                message: format!("{what}: [{}]", bad.join(",")),
            },
            statement,
        ))
    }

    /// `CREATE TABLE ... OPTIONS (...)`, an expression list (Spark's `visitExpressionPropertyList`):
    /// a repeated key is allowed; in written order, an option without a value is
    /// `_LEGACY_ERROR_TEMP_0035` at `statement` (the key not echoed when written as a string, which
    /// may hold a secret), and a value is checked as an expression.
    fn expression_options(&self, options: &[TableOption], statement: Span) -> R {
        for o in options {
            let Some(e) = &o.value else {
                let error: KrishivError = LegacyErrorTemp0035 {
                    message: format!(
                        "A value must be specified for the key: {}.",
                        key_text(&o.key)
                    ),
                }
                .into();
                let error = if o.key.is_string {
                    error.redacted()
                } else {
                    error
                };
                return Err(at(error, statement));
            };
            self.expr(e)?;
        }
        Ok(())
    }

    /// The values of `OPTIONS`, `TBLPROPERTIES` and similar lists.
    fn option_values(&self, options: &[TableOption]) -> R {
        options
            .iter()
            .filter_map(|o| o.value.as_ref())
            .try_for_each(|e| self.expr(e))
    }

    /// A rename target: a plain name, or a computed name outside the legacy
    /// identifier mode (which the parser already rejected).
    fn rename_target(&self, name: &DdlName) -> R {
        self.ddl_name(name)
    }

    /// One `CREATE TABLE` column (`statement` is the statement's span, where
    /// Spark reports the errors): its name, its type, a repeated descriptor,
    /// its default, generation and constraint expressions.
    fn column_def(&self, c: &ColumnDef, statement: Span) -> R {
        self.column_name(&c.name)?;
        data_type(&c.data_type, self.opts)?;
        if let Some(option) = c.duplicate_descriptor {
            return Err(at(
                CreateTableColumnDescriptorDuplicate {
                    column_name: self.column_label(&c.name),
                    option_name: option.to_owned(),
                },
                statement,
            ));
        }
        if let Some(e) = &c.default {
            self.expr(e)?;
        }
        match c.generated.as_ref().map(|g| &g.kind) {
            Some(GeneratedKind::Expr(e)) => self.expr(e)?,
            Some(GeneratedKind::Identity(i)) => {
                if let Some(option) = i.duplicate_option {
                    return Err(at(
                        IdentityColumnsDuplicatedSequenceGeneratorOption {
                            sequence_generator_option: option.to_owned(),
                        },
                        statement,
                    ));
                }
                if i.step == Some(0) {
                    return Err(at(IdentityColumnsIllegalStep {}, statement));
                }
            }
            _ => {}
        }
        c.constraints
            .iter()
            .try_for_each(|k| self.column_constraint(k))
    }

    /// The expression of an `IDENTIFIER(...)` name.
    fn ddl_name(&self, name: &DdlName) -> R {
        match name {
            DdlName::Dynamic(d) => self.expr(&d.expr),
            _ => Ok(()),
        }
    }

    /// The expression of an `IDENTIFIER(...)` column name.
    fn column_name(&self, name: &ColumnName) -> R {
        match name {
            ColumnName::Dynamic(d) => self.expr(&d.expr),
            _ => Ok(()),
        }
    }

    /// A column's name as Spark's errors show it: the identifier, the
    /// string of `IDENTIFIER('name')`, or else the expression's text.
    fn column_label(&self, name: &ColumnName) -> String {
        match name {
            ColumnName::Dynamic(d) => match &d.expr.kind {
                ExprKind::Literal(Literal::String(s)) => s.clone(),
                _ => self
                    .sql
                    .get(d.expr.span.range())
                    .unwrap_or_default()
                    .to_owned(),
            },
            other => other.error_label(),
        }
    }

    fn query(&self, q: &Query) -> R {
        self.set_expr(&q.body)?;
        self.query_result_clauses(q)?;
        self.sort_items(&q.order_by)?;
        q.cluster_by.iter().try_for_each(|e| self.expr(e))?;
        q.distribute_by.iter().try_for_each(|e| self.expr(e))?;
        self.sort_items(&q.sort_by)?;
        self.windows(&q.windows)?;
        if let Some(e) = q.limit.as_ref().and_then(|l| l.value.as_ref()) {
            self.expr(e)?;
        }
        if let Some(e) = &q.offset {
            self.expr(e)?;
        }
        if let Some(with) = &q.with {
            self.with(with, q.span)?;
        }
        Ok(())
    }

    /// The CTEs of a query (`query` is its span), then their names.
    fn with(&self, with: &With, query: Span) -> R {
        for cte in &with.ctes {
            self.query(&cte.query)?;
            if cte.max_recursion_level.is_some() && !with.recursive {
                return Err(at(
                    LegacyErrorTemp0035 {
                        message: "Cannot specify MAX RECURSION LEVEL when the CTE is not marked \
                                  as RECURSIVE"
                            .to_owned(),
                    },
                    query,
                ));
            }
        }
        // Spark compares CTE names with the session's resolver.
        let key = |n: &str| {
            if self.opts.case_sensitive {
                n.to_owned()
            } else {
                n.to_lowercase()
            }
        };
        let mut seen = HashSet::new();
        let mut duplicates: Vec<&str> = vec![];
        for cte in &with.ctes {
            let name = key(&cte.name.value);
            if !seen.insert(name.clone()) && !duplicates.iter().any(|d| key(d) == name) {
                let first = with
                    .ctes
                    .iter()
                    .find(|c| key(&c.name.value) == name)
                    .map_or(cte.name.value.as_str(), |c| c.name.value.as_str());
                duplicates.push(first);
            }
        }
        if duplicates.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = duplicates.iter().map(|n| quote(n)).collect();
        Err(at(
            DuplicatedCteNames {
                duplicate_names: names.join(", "),
            },
            query,
        ))
    }

    fn set_expr(&self, s: &SetExpr) -> R {
        // A left-deep chain of set operations is walked as a loop.
        let mut rights = vec![];
        let mut left = s;
        while let SetExprKind::SetOp { left: l, right, .. } = &left.kind {
            rights.push(right.as_ref());
            left = l;
        }
        self.set_operand(left)?;
        rights
            .iter()
            .rev()
            .try_for_each(|right| self.set_expr(right))
    }

    fn set_operand(&self, s: &SetExpr) -> R {
        match &s.kind {
            SetExprKind::Select(select) => self.select(select),
            SetExprKind::FromStatement(f) => {
                self.from(&f.from)?;
                f.bodies.iter().try_for_each(|q| self.query(q))
            }
            SetExprKind::Query(q) => self.query(q),
            SetExprKind::Values(v) => self.inline_table(&v.rows, v.alias.as_ref(), v.span),
            SetExprKind::Pipe(p) => self.pipe(p),
            SetExprKind::DynamicTable(d) => self.expr(&d.expr),
            SetExprKind::Transform(t) => self.transform(t),
            _ => Ok(()),
        }
    }

    fn select(&self, s: &Select) -> R {
        if let Some(from) = &s.from {
            self.from(from)?;
        }
        self.select_items(&s.projection)?;
        for view in &s.lateral_views {
            // `withGenerate` visits the arguments before the name.
            view.args.iter().try_for_each(|e| self.expr(e))?;
            relation::lateral_view_name(view)?;
        }
        if let Some(e) = &s.selection {
            self.expr(e)?;
        }
        if let Some(g) = &s.group_by {
            self.group_by(g)?;
        }
        if let Some(e) = &s.having {
            self.expr(e)?;
        }
        self.windows(&s.windows)?;
        if let Some(e) = &s.qualify {
            self.expr(e)?;
        }
        for hint in &s.hints {
            hint.params.iter().try_for_each(|e| self.expr(e))?;
        }
        self.lookup_hints(s)
    }

    fn select_items(&self, items: &[SelectItem]) -> R {
        items.iter().try_for_each(|i| self.expr(&i.expr))
    }

    fn sort_items(&self, items: &[SortItem]) -> R {
        items.iter().try_for_each(|i| self.expr(&i.expr))
    }

    fn from(&self, f: &FromClause) -> R {
        f.relations.iter().try_for_each(|r| self.relation(r))?;
        for view in &f.lateral_views {
            // `withGenerate` visits the arguments before the name.
            view.args.iter().try_for_each(|e| self.expr(e))?;
            relation::lateral_view_name(view)?;
        }
        if let Some(p) = &f.pivot {
            self.select_items(&p.aggregates)?;
            self.select_items(&p.values)?;
        }
        Ok(())
    }

    fn relation(&self, r: &Relation) -> R {
        self.factor(&r.primary)?;
        for ext in &r.extensions {
            match ext {
                RelationExt::Join(j) => self.join(j)?,
                RelationExt::Pivot(p) => {
                    self.select_items(&p.aggregates)?;
                    self.select_items(&p.values)?;
                }
                RelationExt::Unpivot(_) => {}
            }
        }
        Ok(())
    }

    fn join(&self, j: &Join) -> R {
        if let JoinConstraint::AsOf(c) = &j.constraint {
            return self.asof_join(j, c);
        }
        if let JoinConstraint::NearestBy(n) = &j.constraint {
            self.nearest_by(j, n)?;
        }
        if j.lateral {
            if j.natural {
                return Err(at(
                    IncompatibleJoinTypes {
                        join_type1: "LATERAL".to_owned(),
                        join_type2: "NATURAL".to_owned(),
                    },
                    j.span,
                ));
            }
            if matches!(j.constraint, JoinConstraint::Using(_)) {
                return Err(at(UnsupportedFeatureLateralJoinUsing {}, j.span));
            }
        }
        self.join_right(j)?;
        match &j.constraint {
            JoinConstraint::On(e) => self.expr(e),
            _ => Ok(()),
        }
    }

    fn factor(&self, f: &TableFactor) -> R {
        self.factor_kind(f)?;
        f.sample.as_ref().map_or(Ok(()), |s| self.sample(s))
    }

    /// The time travel and options of a table reference named at `name`.
    fn table_reference(
        &self,
        name: Span,
        temporal: Option<&TemporalClause>,
        options: &[TableOption],
    ) -> R {
        if let Some(t) = temporal {
            self.temporal_clause(t)?;
        }
        self.property_keys(options)?;
        let missing = misvalued_keys(options, true);
        if !missing.is_empty() {
            let error: KrishivError = LegacyErrorTemp0035 {
                message: format!(
                    "Values must be specified for key(s): [{}]",
                    missing.join(",")
                ),
            }
            .into();
            // A key written as a string literal is never echoed (it
            // may hold a secret, like `'password' 'x'` read as one
            // key).
            let string_key = options.iter().any(|o| o.value.is_none() && o.key.is_string);
            let error = if string_key { error.redacted() } else { error };
            return Err(at(error, name));
        }
        options
            .iter()
            .filter_map(|o| o.value.as_ref())
            .try_for_each(|e| self.expr(e))
    }

    fn factor_kind(&self, f: &TableFactor) -> R {
        match &f.kind {
            TableFactorKind::Table {
                name,
                temporal,
                options,
            } => self.table_reference(name.span, temporal.as_ref(), options),
            TableFactorKind::DynamicTable {
                name,
                temporal,
                options,
            } => {
                self.expr(&name.expr)?;
                self.table_reference(name.span, temporal.as_ref(), options)
            }
            TableFactorKind::Subquery(q) => self.query(q),
            TableFactorKind::Nested(r) => self.relation(r),
            TableFactorKind::Values(rows) => self.inline_table(rows, f.alias.as_ref(), f.span),
            TableFactorKind::Unnest { args, .. } => args.iter().try_for_each(|a| self.expr(a)),
            TableFactorKind::TableFunction {
                name,
                dynamic_name,
                args,
                ..
            } => {
                // Before Spark 4.2 a table function's name has one part (`builtin.range`,
                // `db.f` included; Spark 3.5.7, 4.0.0 and 4.1.0 runs).
                if dynamic_name.is_none()
                    && name.parts.len() > 1
                    && !self.opts.qualified_temp_functions
                {
                    return Err(at(
                        InvalidSqlSyntaxInvalidTableValuedFuncName {
                            func_name: relation::quoted_name(name),
                        },
                        f.span,
                    ));
                }
                if let Some(d) = dynamic_name {
                    self.expr(&d.expr)?;
                }
                self.arguments(name, dynamic_name.as_ref(), args)
            }
            TableFactorKind::JsonTable(t) => {
                self.expr(&t.input)?;
                t.columns.iter().try_for_each(|c| match &c.kind {
                    crate::ast::JsonTableColumnKind::Ordinality => Ok(()),
                    crate::ast::JsonTableColumnKind::Value { data_type: ty, .. }
                    | crate::ast::JsonTableColumnKind::Exists { data_type: ty, .. } => {
                        data_type(ty, self.opts)
                    }
                })
            }
        }
    }

    /// `VALUES rows [AS alias(columns)]` at `span`: every row has as many
    /// columns as the alias names, or as the first row.
    fn inline_table(&self, rows: &[Expr], alias: Option<&TableAlias>, span: Span) -> R {
        rows.iter().try_for_each(|e| self.expr(e))?;
        let width = |e: &Expr| match &e.kind {
            ExprKind::Row(items) => items.len(),
            _ => 1,
        };
        let expected = alias
            .filter(|a| !a.columns.is_empty())
            .map_or_else(|| rows.first().map_or(0, width), |a| a.columns.len());
        match rows.iter().position(|r| width(r) != expected) {
            Some(row) => Err(at(
                InvalidInlineTableNumColumnsMismatch {
                    expected_num_cols: expected.to_string(),
                    actual_num_cols: width(&rows[row]).to_string(),
                    row_index: row.to_string(),
                },
                span,
            )),
            None => Ok(()),
        }
    }

    fn group_by(&self, g: &GroupBy) -> R {
        g.items
            .iter()
            .try_for_each(|i| self.group_item(i, g.span))?;
        if let Some(GroupWith::GroupingSets(sets)) = &g.with {
            sets.iter()
                .try_for_each(|s| s.exprs.iter().try_for_each(|e| self.expr(e)))?;
        }
        Ok(())
    }

    /// One item of a `GROUP BY` clause at `clause`.
    fn group_item(&self, item: &GroupItem, clause: Span) -> R {
        let sets = |sets: &[GroupingSet], element: &str| -> R {
            sets.iter()
                .try_for_each(|s| s.exprs.iter().try_for_each(|e| self.expr(e)))?;
            if sets.iter().any(|s| s.exprs.is_empty()) {
                return Err(at(
                    LegacyErrorTemp0051 {
                        element: element.to_owned(),
                    },
                    clause,
                ));
            }
            Ok(())
        };
        match &item.kind {
            GroupItemKind::Expr(e) => self.expr(e),
            GroupItemKind::Named(i) => self.expr(&i.expr),
            GroupItemKind::Rollup(s) => sets(s, "ROLLUP"),
            GroupItemKind::Cube(s) => sets(s, "CUBE"),
            GroupItemKind::GroupingSets(items) => {
                items.iter().try_for_each(|i| self.group_item(i, clause))
            }
            GroupItemKind::Set(s) => s.exprs.iter().try_for_each(|e| self.expr(e)),
        }
    }

    /// A `WINDOW` clause: its specifications, then its names.
    fn windows(&self, windows: &[NamedWindow]) -> R {
        for w in windows {
            if let WindowRef::Spec(spec) = &w.window {
                self.window_spec(spec)?;
            }
        }
        let mut seen = HashSet::new();
        for w in windows {
            if !seen.insert(w.name.value.as_str()) {
                let start = self.token_before(windows[0].span.start);
                let end = windows.last().map_or(w.span.end, |l| l.span.end);
                return Err(at(
                    InvalidSqlSyntaxRepetitiveWindowDefinition {
                        window_name: quote(&w.name.value),
                    },
                    Span::new(start, end),
                ));
            }
        }
        // A name defined as another name: that one must be a
        // specification (Spark's `AstBuilder.withWindowClause`).
        for w in windows {
            let WindowRef::Named(target) = &w.window else {
                continue;
            };
            let found = windows.iter().find(|d| d.name.value == target.value);
            let error: KrishivError = match found.map(|d| &d.window) {
                Some(WindowRef::Spec(_)) => continue,
                Some(_) => InvalidSqlSyntaxInvalidWindowReference {
                    window_name: quote(&target.value),
                }
                .into(),
                None => InvalidSqlSyntaxUnresolvedWindowReference {
                    window_name: quote(&target.value),
                }
                .into(),
            };
            let start = self.token_before(windows[0].span.start);
            let end = windows.last().map_or(w.span.end, |l| l.span.end);
            return Err(at(error, Span::new(start, end)));
        }
        Ok(())
    }

    fn window_spec(&self, w: &WindowSpec) -> R {
        w.partition_by.iter().try_for_each(|e| self.expr(e))?;
        self.sort_items(&w.order_by)?;
        let Some(frame) = &w.frame else {
            return Ok(());
        };
        for bound in std::iter::once(&frame.start).chain(&frame.end) {
            if let FrameBoundKind::Preceding(e) | FrameBoundKind::Following(e) = &bound.kind {
                self.expr(e)?;
                if !foldable(e) {
                    // Spark 4.3 gave the refusal its own class.
                    let error: KrishivError = if self.opts.spark_4_3 {
                        InvalidSqlSyntaxInvalidWindowFrameBound {}.into()
                    } else {
                        LegacyErrorTemp0064 {
                            msg: "Frame bound value must be a literal.".to_owned(),
                        }
                        .into()
                    };
                    return Err(at(error, bound.span));
                }
            }
        }
        Ok(())
    }

    fn function(&self, f: &Function) -> R {
        if let Some(d) = &f.dynamic_name {
            self.expr(&d.expr)?;
        }
        self.datetime_unit(f)?;
        self.arguments(&f.name, f.dynamic_name.as_ref(), &f.args)?;
        self.sort_items(&f.within_group)?;
        if let Some(e) = &f.filter {
            self.expr(e)?;
        }
        if let Some(WindowRef::Spec(spec)) = &f.over {
            self.window_spec(spec)?;
        }
        Ok(())
    }

    /// `TIMESTAMPADD('DAY', ...)`: the unit of these functions is a
    /// keyword, never a string.
    fn datetime_unit(&self, f: &Function) -> R {
        let [name] = f.name.parts.as_slice() else {
            return Ok(());
        };
        let unit_function = !name.quoted
            && UNIT_FUNCTIONS
                .iter()
                .any(|u| crate::keywords::is_kw(&name.value, u));
        if let [unit, _, _] = f.args.as_slice()
            && unit_function
            && unit.name.is_none()
            && matches!(unit.expr.kind, ExprKind::Literal(Literal::String(_)))
        {
            return Err(at(
                InvalidParameterValueDatetimeUnit {
                    parameter: "`unit`".to_owned(),
                    function_name: quote(&name.value),
                    invalid_value: unit.expr.span.text(self.sql).to_owned(),
                },
                f.span,
            ));
        }
        Ok(())
    }

    fn literal(&self, l: &Literal, span: Span) -> R {
        let legacy = self.opts.legacy_interval;
        match l {
            // Spark checks a plain integer or decimal's precision when it
            // analyzes the plan, not here.
            Literal::Number {
                kind: NumKind::Int | NumKind::Decimal,
                ..
            } => Ok(()),
            Literal::Number { text, kind } => literal::number(text, *kind)
                .map(drop)
                .map_err(|e| at(e, span)),
            Literal::Typed { type_name, value } => {
                let kind = literal::TypedKind::of(&type_name.value, type_name.quoted)
                    .map_err(|e| at(e, span))?;
                if kind == literal::TypedKind::Interval {
                    interval::typed(value, span, self.sql, legacy)
                } else {
                    literal::typed(kind, value, self.opts.timestamp_ntz).map_err(|e| at(e, span))
                }
            }
            Literal::Interval(iv) => interval::literal(iv, self.sql, legacy),
            _ => Ok(()),
        }
    }

    fn expr(&self, e: &Expr) -> R {
        // A left-deep chain of binary operators is walked as a loop.
        let mut rights = vec![];
        let mut left = e;
        while let ExprKind::Binary(l, _, r) = &left.kind {
            rights.push(r.as_ref());
            left = l;
        }
        self.expr_node(left)?;
        rights.iter().rev().try_for_each(|r| self.expr(r))
    }

    fn expr_node(&self, e: &Expr) -> R {
        match &e.kind {
            ExprKind::Literal(l) => self.literal(l, e.span),
            ExprKind::Field(inner, _)
            | ExprKind::Collate(inner, _)
            | ExprKind::VariantGet(inner, _)
            | ExprKind::Unary(_, inner)
            | ExprKind::Not(inner)
            | ExprKind::Nested(inner)
            | ExprKind::IsNull { expr: inner, .. }
            | ExprKind::IsTruth { expr: inner, .. } => self.expr(inner),
            ExprKind::Subscript(a, b) | ExprKind::Binary(a, _, b) => {
                self.expr(a)?;
                self.expr(b)
            }
            ExprKind::IsDistinctFrom { left, right, .. } => {
                self.expr(left)?;
                self.expr(right)
            }
            ExprKind::Between {
                expr, low, high, ..
            } => {
                self.expr(expr)?;
                self.expr(low)?;
                self.expr(high)
            }
            ExprKind::InList { expr, list, op, .. } => {
                self.expr(expr)?;
                if list.is_empty() {
                    return Err(at(InvalidSqlSyntaxEmptyInPredicate {}, *op));
                }
                list.iter().try_for_each(|e| self.expr(e))
            }
            ExprKind::InSubquery { expr, query, .. } => {
                self.expr(expr)?;
                self.query(query)
            }
            ExprKind::Like { expr, pattern, .. } | ExprKind::RLike { expr, pattern, .. } => {
                self.expr(expr)?;
                self.expr(pattern)
            }
            ExprKind::LikeQuantified { expr, patterns, .. } => {
                self.expr(expr)?;
                if patterns.is_empty() {
                    let start = self.token_after(expr.span.end);
                    let span = Span::new(start, e.span.end);
                    // Spark 4.3 gave the empty list its own class.
                    return Err(if self.opts.spark_4_3 {
                        at(InvalidSqlSyntaxEmptyQuantifiedPattern {}, span)
                    } else {
                        let msg = "Expected something between '(' and ')'.".to_owned();
                        at(LegacyErrorTemp0064 { msg }, span)
                    });
                }
                patterns.iter().try_for_each(|p| self.expr(p))
            }
            ExprKind::Exists(q) | ExprKind::Subquery(q) => self.query(q),
            ExprKind::Cast {
                expr, data_type: t, ..
            } => {
                data_type(t, self.opts)?;
                self.expr(expr)
            }
            ExprKind::Case {
                operand,
                branches,
                else_result,
            } => {
                if let Some(o) = operand {
                    self.expr(o)?;
                }
                for b in branches {
                    self.expr(&b.condition)?;
                    self.expr(&b.result)?;
                }
                else_result.as_ref().map_or(Ok(()), |e| self.expr(e))
            }
            ExprKind::Function(f) => self.function(f),
            ExprKind::TableArgument(t) => self.table_argument(t),
            ExprKind::Lambda { body, .. } => self.expr(body),
            ExprKind::Row(items) | ExprKind::Struct(items) => self.select_items(items),
            _ => Ok(()),
        }
    }

    /// The start of the last token before `pos`.
    fn token_before(&self, pos: usize) -> usize {
        tokenize(self.sql)
            .iter()
            .rev()
            .find(|t| !t.kind.is_trivia() && t.span.end <= pos)
            .map_or(pos, |t| t.span.start)
    }

    /// The start of the first token at or after `pos`.
    fn token_after(&self, pos: usize) -> usize {
        tokenize(self.sql)
            .iter()
            .find(|t| !t.kind.is_trivia() && t.span.start >= pos)
            .map_or(pos, |t| t.span.start)
    }
}

fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// The checks `AstBuilder` makes on a script, in source order: the refusals of `CONTINUE` handlers
/// and cursors, and the checks of every expression, query and statement inside.
fn script(c: &crate::ast::Compound, sql: &str, opts: ParserOptions) -> R {
    use crate::ast::{HandlerBody, ScriptStatement as S};
    fn list(items: &[S], sql: &str, opts: ParserOptions) -> R {
        items
            .iter()
            .try_for_each(|item| item_checks(item, sql, opts))
    }
    fn item_checks(item: &S, sql: &str, opts: ParserOptions) -> R {
        let checker = Checker { sql, opts };
        match item {
            S::Sql(s) => statement(s, sql, opts),
            S::Declare(d) => {
                // Neither a type nor a default: refused before anything runs, as for a session variable.
                if d.data_type.is_none() && d.default.is_none() {
                    return Err(at(InvalidSqlSyntaxVariableTypeOrDefaultRequired {}, d.span));
                }
                if let Some(t) = &d.data_type {
                    data_type(t, opts)?;
                }
                d.default.as_ref().map_or(Ok(()), |e| checker.expr(e))
            }
            S::Condition(_) | S::Leave(_) | S::Iterate(_) => Ok(()),
            S::Cursor(span) => Err(at(UnsupportedFeatureSqlCursor {}, *span)),
            S::Handler(h) => {
                if h.continue_handler {
                    return Err(at(UnsupportedFeatureContinueExceptionHandler {}, h.span));
                }
                match &h.body {
                    HandlerBody::Compound(c) => script(c, sql, opts),
                    HandlerBody::Sql(s) => statement(s, sql, opts),
                    HandlerBody::Assign(a) => {
                        statement(&Statement::SetVariable(a.clone()), sql, opts)
                    }
                }
            }
            S::Assign(a) => statement(&Statement::SetVariable(a.clone()), sql, opts),
            S::If(i) => {
                for b in &i.branches {
                    checker.expr(&b.condition)?;
                    list(&b.body, sql, opts)?;
                }
                i.else_body
                    .as_deref()
                    .map_or(Ok(()), |e| list(e, sql, opts))
            }
            S::Case(c) => {
                if let Some(subject) = &c.subject {
                    checker.expr(subject)?;
                }
                for b in &c.branches {
                    checker.expr(&b.condition)?;
                    list(&b.body, sql, opts)?;
                }
                c.else_body
                    .as_deref()
                    .map_or(Ok(()), |e| list(e, sql, opts))
            }
            S::While(w) => {
                checker.expr(&w.condition)?;
                list(&w.body, sql, opts)
            }
            S::Repeat(r) => {
                list(&r.body, sql, opts)?;
                checker.expr(&r.condition)
            }
            S::Loop(l) => list(&l.body, sql, opts),
            S::For(f) => {
                query(&f.query, sql, opts)?;
                list(&f.body, sql, opts)
            }
            S::Compound(c) => script(c, sql, opts),
        }
    }
    list(&c.body, sql, opts)
}
