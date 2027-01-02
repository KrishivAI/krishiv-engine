// SPDX-License-Identifier: Apache-2.0
//! The syntactic statement classifier (stage 1 of statement
//! classification): what kind of effect a parsed statement has.
//!
//! [`classify`] is an exhaustive `match` over [`Statement`] with no
//! wildcard arm, so a new statement variant does not compile until it is
//! classified. A statement the classifier cannot place is
//! [`StatementClass::Admin`], the most restricted class, never `Read`;
//! every `Admin` arm carries a `// cluster-scope: <reason>` comment
//! (`cargo xtask source-guard` rejects one without it), so `Admin` never
//! becomes a silent catch-all.
//!
//! The classifier decides no policy: consumers apply their own allow-list
//! over classes (a read-only surface allows [`StatementClass::Read`]), and
//! the session checks each privilege a statement needs on its securables.

use std::fmt;

use krishiv_common::access_control::Privilege;

use crate::ParserOptions;

use crate::ast::{
    AlterNamespaceAction, AlterTableAction, AlterViewAction, CacheKind, Compound, DdlName,
    DeltaCommand, DeltaTarget, DescribeKind, DroppedKind, ExecuteImmediate, ExplainMode, ExprKind,
    FlowBody, HandlerBody, Literal, MergeSource, ObjectName, Query, RefreshKind, ScriptStatement,
    SetVariableKind, ShowKind, Statement, VacuumInventory,
};

/// What kind of effect a statement has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StatementClass {
    /// Reads data or metadata and changes nothing (queries, `SHOW`,
    /// `DESCRIBE`, `EXPLAIN` of a statement it does not run).
    Read,
    /// Changes rows or files of existing objects (`INSERT`, `MERGE`,
    /// `DELETE`, `UPDATE`, `TRUNCATE`, `ANALYZE TABLE`).
    Write,
    /// Creates, alters or drops shared catalog objects (tables, views,
    /// namespaces).
    Ddl,
    /// Changes only the state of the session that runs it (`SET`,
    /// `RESET`, `USE`, session variables, temporary views and tables).
    Session,
    /// Acts beyond the session and its data (cluster-scope state, code
    /// loading), and anything the classifier cannot place.
    Admin,
}

impl StatementClass {
    /// The class name as `system.queries.statement_class` and the analyze
    /// API show it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Read => "READ",
            Self::Write => "WRITE",
            Self::Ddl => "DDL",
            Self::Session => "SESSION",
            Self::Admin => "ADMIN",
        }
    }
}

impl fmt::Display for StatementClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// How an `EXPLAIN` treats its statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExplainKind {
    /// Shows the plan without running the statement.
    Plan,
    /// `EXPLAIN ANALYZE`: runs the statement and shows its profile.
    Analyze,
}

/// The class of `statement` (see the module documentation).
///
/// ```
/// use krishiv_sql::{ParserOptions, StatementClass, classify, parse_statement};
///
/// let class = |sql: &str| classify(&parse_statement(sql, &ParserOptions::default()).unwrap());
/// assert_eq!(class("SELECT 1 /* ; DROP TABLE t */"), StatementClass::Read);
/// assert_eq!(class("INSERT INTO t SELECT 1"), StatementClass::Write);
/// assert_eq!(class("DROP TABLE t"), StatementClass::Ddl);
/// assert_eq!(class("SET spark.sql.ansi.enabled = false"), StatementClass::Session);
/// assert_eq!(class("ADD JAR '/tmp/a.jar'"), StatementClass::Admin);
/// ```
#[must_use]
pub fn classify(statement: &Statement) -> StatementClass {
    classify_with(statement, &ParserOptions::default())
}

/// [`classify`] with the session's parser options, which read the text of an `EXECUTE IMMEDIATE`:
/// literal text has the class of the statement it holds (with `INTO`, at least `SESSION`, since it
/// assigns variables); text from a variable or any other expression, or text that does not parse, is
/// `ADMIN` (the module's "cannot place" rule).
///
/// ```
/// use krishiv_sql::{ParserOptions, StatementClass, classify_with, parse_statement};
///
/// let options = ParserOptions::default();
/// let class = |sql: &str| classify_with(&parse_statement(sql, &options).unwrap(), &options);
/// assert_eq!(class("EXECUTE IMMEDIATE 'DROP TABLE t'"), StatementClass::Ddl);
/// assert_eq!(class("EXECUTE IMMEDIATE stmt"), StatementClass::Admin);
/// ```
#[must_use]
pub fn classify_with(statement: &Statement, options: &ParserOptions) -> StatementClass {
    class_of(statement, options, DynamicText::Reported)
}

/// Whether `statement` needs `Manage` on the cluster for its class (ADR 0046 §4: every `ADMIN`
/// statement does), read with `options`. That is [`classify_with`] giving `ADMIN`, except that
/// dynamic SQL (the text of an `EXECUTE IMMEDIATE` that cannot be placed before it runs) counts as
/// `SESSION` wherever it stands: at the top, in a script or under `EXPLAIN ANALYZE`. A run asks for no
/// `Manage` for it (the statement the text becomes is authorized under its own class when it runs), so
/// neither does the session's up-front check or the analysis (design `P3-T063-analyze-api.md` §4, N3
/// decisions). Literal text counts as the statement it holds: `EXECUTE IMMEDIATE 'CLEAR CACHE'` needs
/// `Manage`, as its run does.
///
/// ```
/// use krishiv_sql::{ParserOptions, needs_cluster_manage, parse_statement};
///
/// let options = ParserOptions::default();
/// let manage = |sql: &str| needs_cluster_manage(&parse_statement(sql, &options).unwrap(), &options);
/// assert!(!manage("EXECUTE IMMEDIATE stmt"));
/// assert!(!manage("BEGIN DECLARE s STRING DEFAULT 'SELECT 1'; EXECUTE IMMEDIATE s; END"));
/// assert!(manage("EXECUTE IMMEDIATE 'CLEAR CACHE'"));
/// assert!(manage("BEGIN EXECUTE IMMEDIATE stmt; CLEAR CACHE; END"));
/// ```
#[must_use]
pub fn needs_cluster_manage(statement: &Statement, options: &ParserOptions) -> bool {
    class_of(statement, options, DynamicText::Authorized) == StatementClass::Admin
}

/// What the class of dynamic SQL (an `EXECUTE IMMEDIATE` whose text cannot be placed) is for.
#[derive(Clone, Copy)]
enum DynamicText {
    /// The class reported ([`classify_with`]): `ADMIN`, the class of what cannot be placed.
    Reported,
    /// The class that decides `Manage` on the cluster ([`needs_cluster_manage`]): `SESSION`.
    Authorized,
}

/// [`classify_with`], with dynamic SQL classed for `dynamic`.
#[deny(clippy::wildcard_enum_match_arm)]
fn class_of(
    statement: &Statement,
    options: &ParserOptions,
    dynamic: DynamicText,
) -> StatementClass {
    match statement {
        Statement::Query(_)
        | Statement::Show(_)
        | Statement::Describe(_)
        | Statement::ListResource(_)
        | Statement::ShowDropped(_)
        | Statement::ShowExtensions(_) => StatementClass::Read,
        // `VACUUM` deletes files; `DESCRIBE HISTORY` / `DETAIL` read the log.
        Statement::DeltaCommand(c) => match c {
            DeltaCommand::Vacuum(_) => StatementClass::Write,
            DeltaCommand::DescribeHistory { .. } | DeltaCommand::DescribeDetail { .. } => {
                StatementClass::Read
            }
        },
        // `EXPLAIN ANALYZE` runs its statement: it takes that statement's
        // class; any other mode only shows a plan.
        Statement::Explain(e) => match e.mode {
            ExplainMode::Analyze => class_of(&e.statement, options, dynamic),
            ExplainMode::Simple
            | ExplainMode::Extended
            | ExplainMode::Formatted
            | ExplainMode::Codegen
            | ExplainMode::Cost
            | ExplainMode::Verbose
            | ExplainMode::Json
            | ExplainMode::Incremental => StatementClass::Read,
        },
        // A script has the class of the strongest statement anywhere in it.
        Statement::Script(c) => script_class(c, options, dynamic),
        Statement::ExecuteImmediate(e) => match immediate_class_statement(e, options) {
            Some(inner) => {
                let class = class_of(&inner, options, dynamic);
                if e.into.is_empty() {
                    class
                } else {
                    stronger(class, StatementClass::Session)
                }
            }
            None => match dynamic {
                // cluster-scope: text from a variable or an expression (or text that does not
                // parse) cannot be placed before it runs.
                DynamicText::Reported => StatementClass::Admin,
                // Dynamic SQL needs no `Manage`: what it runs is authorized when it runs.
                DynamicText::Authorized => StatementClass::Session,
            },
        },
        // The legacy view nodes have a one-part name: a temporary view, session-local and
        // re-analyzed under the session's principal. A bare `DROP VIEW` may also drop a stored
        // view of the current namespace; the session reclassifies that one as `DDL`
        // (`Session::statement_class`).
        Statement::Set(_)
        | Statement::Reset(_)
        | Statement::Use(_)
        | Statement::DeclareVariable(_)
        | Statement::SetVariable(_)
        | Statement::DropVariable(_)
        | Statement::CreateView(_)
        | Statement::DropView(_) => StatementClass::Session,
        Statement::CreateTable(t) => {
            if t.temporary {
                StatementClass::Session
            } else {
                StatementClass::Ddl
            }
        }
        // A global temporary view is visible to every session: shared state.
        Statement::CreatePermanentView(v) => {
            if v.temporary && !v.global {
                StatementClass::Session
            } else {
                StatementClass::Ddl
            }
        }
        // A temporary function is the session's own; a stored one is
        // shared catalog state.
        Statement::CreateFunction(f) => {
            if f.temporary {
                StatementClass::Session
            } else {
                StatementClass::Ddl
            }
        }
        Statement::DropFunction(f) => {
            if f.temporary {
                StatementClass::Session
            } else {
                StatementClass::Ddl
            }
        }
        Statement::CreateTableLike(_)
        | Statement::CreatePersistedFunction(_)
        | Statement::CreatePipelineDataset(_)
        | Statement::CreateFlow(_)
        | Statement::DropTable(_)
        | Statement::CreateNamespace(_)
        | Statement::DropNamespace(_)
        | Statement::DropPermanentView(_)
        | Statement::AlterTable(_)
        | Statement::AlterView(_)
        | Statement::AlterNamespace(_)
        | Statement::AlterPipeline(_)
        | Statement::Repair(_)
        | Statement::Undrop(_)
        | Statement::CreateMetricView(_) => StatementClass::Ddl,
        // `ANALYZE TABLE` and `ANALYZE TABLES` write table statistics.
        Statement::Insert(_)
        | Statement::Delete(_)
        | Statement::Update(_)
        | Statement::Merge(_)
        | Statement::Truncate(_)
        | Statement::Optimize(_)
        | Statement::Reorg(_)
        | Statement::LoadData(_)
        | Statement::InsertDirectory(_)
        | Statement::Analyze(_)
        | Statement::AnalyzeTables(_) => StatementClass::Write,
        Statement::Cache(c) => match &c.kind {
            CacheKind::Cache { .. } | CacheKind::Uncache { .. } => StatementClass::Session,
            // cluster-scope: CLEAR CACHE drops the cached data of every session.
            CacheKind::Clear => StatementClass::Admin,
        },
        // `SHOW GRANTS` lists the caller's own grants (another principal's need `Monitor`,
        // checked when it runs): it changes nothing.
        Statement::AccessControl(a) if a.command.is_read() => StatementClass::Read,
        // REFRESH invalidates metadata and file listings cached for every
        // session; ADD JAR/FILE/ARCHIVE loads code and files into the
        // process; INSTALL adds code to the store every session shares.
        // cluster-scope: shared caches, process-wide code loading, and the grants and roles
        // that decide every principal's access (P3-T062).
        Statement::Refresh(_)
        | Statement::AddResource(_)
        | Statement::Call(_)
        | Statement::InstallExtension(_)
        | Statement::LoadExtension(_)
        | Statement::AccessControl(_) => StatementClass::Admin,
    }
}

/// The literal text of `e`: its statement text when that is a string literal, else `None` (a
/// variable or an expression, known only when it runs).
#[must_use]
pub fn immediate_text(e: &ExecuteImmediate) -> Option<&str> {
    fn literal(e: &crate::ast::Expr) -> Option<&str> {
        match &e.kind {
            ExprKind::Literal(Literal::String(s)) => Some(s),
            ExprKind::Nested(inner) => literal(inner),
            _ => None,
        }
    }
    literal(&e.query)
}

/// The statement the literal text of `e` holds ([`immediate_text`]), parsed with `options`; `None`
/// when the text is not literal or does not parse. Parameter markers parse as markers: they stand for
/// literals, which change no class.
#[must_use]
pub fn immediate_statement(e: &ExecuteImmediate, options: &ParserOptions) -> Option<Statement> {
    crate::parse_statement(immediate_text(e)?, options).ok()
}

/// The statement whose class `EXECUTE IMMEDIATE` `e` takes: its literal text parsed, or, when that
/// fails, the text with each parameter marker replaced by a string literal (`IDENTIFIER(:t)` parses
/// only once bound). A marker is bound to a literal when the statement runs, so the replaced text is
/// one the statement can become, and a literal changes no class.
fn immediate_class_statement(e: &ExecuteImmediate, options: &ParserOptions) -> Option<Statement> {
    if let Some(statement) = immediate_statement(e, options) {
        return Some(statement);
    }
    let text = immediate_text(e)?;
    let markers = crate::parameter_markers(text, options.double_quoted_identifiers);
    if markers.is_empty() {
        return None;
    }
    let mut bound = String::with_capacity(text.len());
    let mut at = 0;
    for m in &markers {
        bound.push_str(text.get(at..m.start)?);
        bound.push_str("'x'");
        at = m.end;
    }
    bound.push_str(text.get(at..)?);
    crate::parse_statement(&bound, options).ok()
}

/// How `statement` explains, if it is an `EXPLAIN`.
#[must_use]
pub fn explain_kind(statement: &Statement) -> Option<ExplainKind> {
    match statement {
        Statement::Explain(e) if e.mode == ExplainMode::Analyze => Some(ExplainKind::Analyze),
        Statement::Explain(_) => Some(ExplainKind::Plan),
        _ => None,
    }
}

/// The queries `statement` reads from, each analyzable on its own: their
/// securables are the statement's reads. A multi-table `INSERT` with a
/// shared `FROM` has no standalone query and returns `None`, as does any
/// read through a `DEFAULT` or `SET VARIABLE` expression subquery, and a
/// subquery in a `MERGE` expression or an `INSERT ... REPLACE WHERE|ON`
/// (only whole queries are listed; fail closed). [`crate::statement_reads`]
/// also builds the queries of the shapes that are not whole queries.
#[must_use]
#[deny(clippy::wildcard_enum_match_arm)]
pub fn statement_queries(statement: &Statement) -> Option<Vec<&Query>> {
    Some(match statement {
        Statement::Query(q) => vec![&**q],
        Statement::Explain(e) => return statement_queries(&e.statement),
        Statement::CreateView(v) => vec![&*v.query],
        Statement::CreateTable(t) => t.as_query.iter().map(|q| &**q).collect(),
        // An Auto CDC flow has a source relation and expressions, no query: `statement_reads`
        // builds one.
        Statement::CreatePipelineDataset(c) if c.auto_cdc.is_some() => return None,
        Statement::CreatePipelineDataset(c) => c.table.as_query.iter().map(|q| &**q).collect(),
        Statement::CreateFlow(f) => match &f.body {
            FlowBody::Insert(i) => i.clauses.iter().map(|c| &*c.query).collect(),
            FlowBody::AutoCdc(_) => return None,
        },
        Statement::InsertDirectory(d) => vec![&*d.query],
        Statement::CreatePermanentView(v) => v.query.iter().map(|q| &**q).collect(),
        Statement::SetVariable(v) => match &v.kind {
            SetVariableKind::Row { query, .. } => vec![&**query],
            SetVariableKind::Single { assignments } => {
                if assignments.is_empty() {
                    Vec::new()
                } else {
                    return None;
                }
            }
        },
        Statement::DeclareVariable(v) => {
            if v.default.is_some() {
                return None;
            }
            Vec::new()
        }
        // A subquery in `REPLACE WHERE|ON` is not a whole query: fail closed, as `MERGE`.
        Statement::Insert(i) => {
            if i.source.is_some() || crate::reads::replace_reads_a_relation(i) {
                return None;
            }
            i.clauses.iter().map(|c| &*c.query).collect()
        }
        // A subquery in `ON`, a clause condition or a value is not a whole query: fail closed
        // (`crate::reads` module doc).
        Statement::Merge(m) => {
            if crate::reads::merge_reads_a_relation(m) {
                return None;
            }
            match &m.source {
                MergeSource::Query { query, .. } => vec![&**query],
                MergeSource::Table { .. } => Vec::new(),
            }
        }
        Statement::Cache(c) => match &c.kind {
            CacheKind::Cache { query, .. } => query.iter().map(|q| &**q).collect(),
            CacheKind::Uncache { .. } | CacheKind::Clear => Vec::new(),
        },
        Statement::Describe(d) => match &d.kind {
            DescribeKind::Query { query, .. } => vec![&**query],
            DescribeKind::Table { .. }
            | DescribeKind::Function { .. }
            | DescribeKind::Namespace { .. } => Vec::new(),
        },
        Statement::AlterView(a) => match &a.action {
            AlterViewAction::SetQuery { query, .. } => vec![&**query],
            AlterViewAction::SetSchemaBinding(_)
            | AlterViewAction::SetTblProperties(_)
            | AlterViewAction::UnsetTblProperties { .. }
            | AlterViewAction::RenameTo { .. } => Vec::new(),
        },
        // Reads without a query (`UPDATE`/`DELETE` predicates, `MERGE`
        // from a table) are expressions over the target: no
        // standalone query to analyze.
        Statement::Delete(d) => {
            if d.where_clause.is_some() {
                return None;
            }
            Vec::new()
        }
        // Their predicate reads the target's partitions, as a `DELETE`'s does.
        Statement::Optimize(o) => {
            if o.where_clause.is_some() {
                return None;
            }
            Vec::new()
        }
        Statement::Reorg(r) => {
            if r.where_clause.is_some() {
                return None;
            }
            Vec::new()
        }
        Statement::Update(_) | Statement::ExecuteImmediate(_) | Statement::Script(_) => {
            return None;
        }
        // An inventory query is text delta-spark parses when the command runs: fail closed.
        Statement::DeltaCommand(DeltaCommand::Vacuum(v))
            if matches!(v.inventory, Some(VacuumInventory::Query { .. })) =>
        {
            return None;
        }
        Statement::Set(_)
        | Statement::Reset(_)
        | Statement::DropView(_)
        | Statement::CreateFunction(_)
        | Statement::CreatePersistedFunction(_)
        | Statement::DropFunction(_)
        | Statement::CreateTableLike(_)
        | Statement::DropTable(_)
        | Statement::CreateNamespace(_)
        | Statement::DropNamespace(_)
        | Statement::Use(_)
        | Statement::DropVariable(_)
        | Statement::DropPermanentView(_)
        | Statement::AlterTable(_)
        | Statement::AlterNamespace(_)
        | Statement::Truncate(_)
        | Statement::Show(_)
        | Statement::Refresh(_)
        | Statement::Analyze(_)
        | Statement::AnalyzeTables(_)
        | Statement::Repair(_)
        | Statement::AddResource(_)
        | Statement::Call(_)
        | Statement::LoadData(_)
        | Statement::ListResource(_)
        | Statement::Undrop(_)
        | Statement::ShowDropped(_)
        | Statement::InstallExtension(_)
        | Statement::LoadExtension(_)
        | Statement::ShowExtensions(_)
        | Statement::DeltaCommand(_)
        | Statement::AccessControl(_)
        | Statement::AlterPipeline(_) => Vec::new(),
        // A metric view's source and expressions are YAML text, read only when the session creates
        // the view: its reads are not known here, so fail closed (`partial`), as `MERGE` does.
        Statement::CreateMetricView(_) => return None,
    })
}

/// An object a statement changes, or reads without a query, before it is
/// located: the session resolves names against its current catalog and
/// namespace and paths to their qualified form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TargetObject<'a> {
    /// The table the name names.
    Table(&'a DdlName),
    /// The table the name names inside the namespace `in` (`SHOW COLUMNS
    /// IN t IN db`).
    TableIn {
        /// The table name.
        table: &'a DdlName,
        /// The namespace.
        namespace: &'a DdlName,
    },
    /// The persistent view the name names.
    View(&'a DdlName),
    /// The global temporary view the name names (in `global_temp`).
    GlobalTempView(&'a DdlName),
    /// The namespace holding the table or view the name names.
    ParentOf(&'a DdlName),
    /// The namespace global temporary views live in.
    GlobalTempNamespace,
    /// The namespace the name names.
    Namespace(&'a DdlName),
    /// The catalog (or parent namespace) holding the namespace the name
    /// names.
    ParentOfNamespace(&'a DdlName),
    /// The function the name names (stored in a namespace of the catalog).
    Function(&'a ObjectName),
    /// The namespace holding the function the name names.
    ParentOfFunction(&'a ObjectName),
    /// The current namespace.
    CurrentNamespace,
    /// The current catalog.
    CurrentCatalog,
    /// The catalog a `SHOW NAMESPACES IN name` names, or the namespace of the current catalog when
    /// `name` is no catalog (resolved by the session).
    NamedCatalog(&'a DdlName),
    /// A path, as written.
    Path(&'a str),
    /// The cluster: what the `ADMIN` class acts on.
    Cluster,
}

/// One privilege a statement needs on one object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Target<'a> {
    /// The object.
    pub object: TargetObject<'a>,
    /// The privilege.
    pub privilege: Privilege,
}

/// What `statement` needs beyond the reads of its queries (which analysis
/// checks): `Modify` on what it writes, `Create` on the namespace a new
/// object goes in, `Drop` on what it drops or replaces (an `ALTER` replaces
/// the object's definition: `Drop` on it and `Create` in its namespace),
/// `Browse` on what a metadata command only names (`SHOW TABLES`, `SHOW COLUMNS`, plain
/// `DESCRIBE`; ADR 0046 §4), `Select` on what it reads without a query (statistics and
/// partition values, `LIKE` sources, `MERGE` from a table), and `Manage` on the cluster for
/// the `ADMIN` class (ADR 0046 §4). Session-class statements need nothing beyond the files
/// they name (a temporary table's `LOCATION`).
#[must_use]
#[deny(clippy::wildcard_enum_match_arm)]
#[expect(clippy::too_many_lines, reason = "one arm per statement kind")]
pub fn statement_targets(statement: &Statement) -> Vec<Target<'_>> {
    use Privilege::{Browse, Create, Drop, Manage, Modify, Select};
    use TargetObject as O;
    const fn t(object: TargetObject<'_>, privilege: Privilege) -> Target<'_> {
        Target { object, privilege }
    }
    fn location(l: &Option<String>) -> Vec<Target<'_>> {
        l.iter()
            .map(|p| t(TargetObject::Path(p), Privilege::Modify))
            .collect()
    }
    // An ALTER replaces the definition of `object` in `parent`.
    fn alter<'a>(object: TargetObject<'a>, parent: TargetObject<'a>) -> Vec<Target<'a>> {
        vec![t(object, Privilege::Drop), t(parent, Privilege::Create)]
    }
    fn listing(namespace: &Option<DdlName>) -> Vec<Target<'_>> {
        let object = namespace
            .as_ref()
            .map_or(TargetObject::CurrentNamespace, TargetObject::Namespace);
        vec![t(object, Privilege::Browse)]
    }
    if let Statement::Script(c) = statement {
        // What any statement of the script writes, creates or drops, asked up front.
        let mut out = Vec::new();
        script_leaves(c, &mut |leaf| out.extend(statement_targets(leaf)));
        return out;
    }
    match statement {
        Statement::Query(_)
        | Statement::Script(_)
        | Statement::Set(_)
        | Statement::Reset(_)
        | Statement::Use(_)
        | Statement::DeclareVariable(_)
        | Statement::SetVariable(_)
        | Statement::DropVariable(_)
        | Statement::ExecuteImmediate(_)
        | Statement::CreateView(_)
        | Statement::DropView(_)
        | Statement::ListResource(_)
        | Statement::ShowExtensions(_)
        // Checked by the grants themselves when they run (P3-T062).
        | Statement::AccessControl(_)
        // The session asks for the pipeline's owner or an admin when it runs.
        | Statement::AlterPipeline(_) => Vec::new(),
        // A temporary function is the session's own; a stored one is catalog
        // state: creating it needs `CREATE` on its namespace (replacing it
        // also `DROP` on it), dropping it `DROP` on it.
        Statement::CreateFunction(f) if f.temporary => Vec::new(),
        Statement::CreateFunction(f) => {
            let mut out = vec![t(O::ParentOfFunction(&f.name), Create)];
            if f.or_replace {
                out.push(t(O::Function(&f.name), Drop));
            }
            out
        }
        Statement::CreatePersistedFunction(f) => {
            let mut out = vec![t(O::ParentOfFunction(&f.name), Create)];
            if f.or_replace {
                out.push(t(O::Function(&f.name), Drop));
            }
            out
        }
        Statement::DropFunction(f) if f.temporary => Vec::new(),
        Statement::DropFunction(f) => vec![t(O::Function(&f.name), Drop)],
        Statement::Explain(e) => match e.mode {
            ExplainMode::Analyze => statement_targets(&e.statement),
            ExplainMode::Simple
            | ExplainMode::Extended
            | ExplainMode::Formatted
            | ExplainMode::Codegen
            | ExplainMode::Cost
            | ExplainMode::Verbose
            | ExplainMode::Json
            | ExplainMode::Incremental => Vec::new(),
        },
        Statement::CreateTable(c) => {
            if c.temporary {
                // Session-local, but its files are still read, and written
                // by `AS SELECT`.
                let mut out: Vec<Target<'_>> = c
                    .location
                    .iter()
                    .map(|p| t(TargetObject::Path(p), Select))
                    .collect();
                if c.as_query.is_some() {
                    out.extend(location(&c.location));
                }
                return out;
            }
            let mut out = vec![t(O::ParentOf(&c.name), Create)];
            if c.or_replace {
                out.push(t(O::Table(&c.name), Drop));
            }
            if c.as_query.is_some() {
                out.push(t(O::Table(&c.name), Modify));
            }
            out.extend(location(&c.location));
            out
        }
        Statement::CreatePipelineDataset(c) => {
            let mut out = vec![t(O::ParentOf(&c.table.name), Create)];
            if c.table.or_replace {
                out.push(t(O::Table(&c.table.name), Drop));
            }
            if c.table.as_query.is_some() || c.auto_cdc.is_some() {
                out.push(t(O::Table(&c.table.name), Modify));
            }
            out.extend(location(&c.table.location));
            out
        }
        Statement::CreateFlow(f) => {
            let mut out = vec![t(O::ParentOf(&f.name), Create)];
            match &f.body {
                FlowBody::Insert(i) => {
                    out.extend(i.clauses.iter().map(|c| t(O::Table(&c.name), Modify)));
                }
                FlowBody::AutoCdc(cdc) => out.push(t(O::Table(&cdc.target), Modify)),
            }
            out
        }
        Statement::LoadData(l) => {
            let mut out = vec![t(O::Table(&l.table), Modify)];
            // `LOCAL` reads a file of the client, not the cluster's storage: no read target.
            if !l.local {
                out.push(t(O::Path(&l.path), Select));
            }
            out
        }
        // The directory is a write target whether written outside `OPTIONS` or as its `path`.
        Statement::InsertDirectory(d) => {
            let mut out = location(&d.path);
            out.extend(d.option_path().map(|p| t(TargetObject::Path(p), Modify)));
            out
        }
        Statement::CreateTableLike(c) => {
            let mut out = vec![
                t(O::ParentOf(&c.name), Create),
                t(O::Table(&c.source), Select),
            ];
            out.extend(location(&c.location));
            out
        }
        Statement::DropTable(d) => vec![t(O::Table(&d.name), Drop)],
        // Bringing an object back creates it again: the privilege `CREATE` on what holds it; a
        // catalog is an administrator's act (`MANAGE` on the cluster). `WITH ID` alone names no
        // object: a table restores into the current namespace, a schema into the current catalog
        // (`CREATE` on the catalog, which the id may name any schema of).
        Statement::Undrop(u) => vec![match (u.kind, &u.name) {
            (DroppedKind::Catalog, _) => t(O::Cluster, Manage),
            (DroppedKind::Table, Some(name)) => t(O::ParentOf(name), Create),
            (DroppedKind::Schema, Some(name)) => t(O::ParentOfNamespace(name), Create),
            (DroppedKind::Table, None) => t(O::CurrentNamespace, Create),
            (DroppedKind::Schema, None) => t(O::CurrentCatalog, Create),
        }],
        // A browse of the scope: the namespace (tables; the current one without `IN`), the catalog
        // (schemas) or the current catalog.
        Statement::ShowDropped(s) => vec![match (s.kind, &s.scope) {
            (DroppedKind::Table, Some(scope)) => t(O::Namespace(scope), Browse),
            (DroppedKind::Table, None) => t(O::CurrentNamespace, Browse),
            (DroppedKind::Schema, Some(scope)) => t(O::NamedCatalog(scope), Browse),
            _ => t(O::CurrentCatalog, Browse),
        }],
        Statement::CreateNamespace(c) => {
            let mut out = vec![t(O::ParentOfNamespace(&c.name), Create)];
            out.extend(location(&c.location));
            out
        }
        Statement::DropNamespace(d) => vec![t(O::Namespace(&d.name), Drop)],
        // Spark's v1 command ignores `OR REPLACE` (`metricViewCommands.scala:80-85`): nothing is
        // dropped.
        Statement::CreateMetricView(v) => vec![t(O::ParentOf(&v.name), Create)],
        // `VACUUM` deletes files of the table (and reads an inventory table); the history and the
        // detail are data about the table, not its columns.
        Statement::DeltaCommand(c) => {
            let target = match c.target() {
                DeltaTarget::Table(name) => O::Table(name),
                DeltaTarget::Path { path, .. } => O::Path(path),
            };
            match c {
                DeltaCommand::Vacuum(v) => {
                    let mut out = vec![t(target, Modify)];
                    if let Some(VacuumInventory::Table(name)) = &v.inventory {
                        out.push(t(O::Table(name), Select));
                    }
                    out
                }
                DeltaCommand::DescribeHistory { .. } | DeltaCommand::DescribeDetail { .. } => {
                    vec![t(target, Select)]
                }
            }
        }
        Statement::CreatePermanentView(v) => {
            let (object, parent) = match (v.temporary, v.global) {
                (true, false) => return Vec::new(),
                (_, true) => (O::GlobalTempView(&v.name), O::GlobalTempNamespace),
                (false, false) => (O::View(&v.name), O::ParentOf(&v.name)),
            };
            let mut out = vec![t(parent, Create)];
            if v.or_replace {
                out.push(t(object, Drop));
            }
            out
        }
        Statement::DropPermanentView(d) => vec![t(O::View(&d.name), Drop)],
        Statement::AlterTable(a) => {
            let mut out = alter(O::Table(&a.table), O::ParentOf(&a.table));
            match &a.action {
                AlterTableAction::RenameTo { name, .. } => out.push(t(O::ParentOf(name), Create)),
                AlterTableAction::SetLocation(l) => out.push(t(O::Path(l), Modify)),
                AlterTableAction::SetPartitionLocation { location, .. } => {
                    out.push(t(O::Path(location), Modify));
                }
                AlterTableAction::AddPartition { parts, .. } => {
                    out.extend(parts.iter().flat_map(|p| location(&p.location)));
                }
                AlterTableAction::AddColumns(..)
                | AlterTableAction::DropColumns(..)
                | AlterTableAction::ClusterBy(_)
                | AlterTableAction::RenameColumn { .. }
                | AlterTableAction::ChangeColumn { .. }
                | AlterTableAction::AlterColumn { .. }
                | AlterTableAction::SetTblProperties(_)
                | AlterTableAction::SetComment(_)
                | AlterTableAction::CommentOnColumns { .. }
                | AlterTableAction::UnsetTblProperties { .. }
                | AlterTableAction::SetSerdeProperties(_)
                | AlterTableAction::SetPartitionSerdeProperties { .. }
                | AlterTableAction::DropPartition { .. }
                | AlterTableAction::RenamePartition { .. }
                | AlterTableAction::RecoverPartitions
                | AlterTableAction::CreateRef(_)
                | AlterTableAction::DropRef { .. }
                | AlterTableAction::ReplaceColumns(_)
                | AlterTableAction::AlterColumns(_)
                | AlterTableAction::PartitionField(_)
                | AlterTableAction::WriteOrder(_)
                | AlterTableAction::IdentifierFields(_)
                | AlterTableAction::AddConstraint(_)
                | AlterTableAction::DropConstraint { .. } => {}
            }
            out
        }
        Statement::AlterView(a) => {
            let mut out = alter(O::View(&a.name), O::ParentOf(&a.name));
            match &a.action {
                AlterViewAction::RenameTo { name, .. } => out.push(t(O::ParentOf(name), Create)),
                AlterViewAction::SetQuery { .. }
                | AlterViewAction::SetSchemaBinding(_)
                | AlterViewAction::SetTblProperties(_)
                | AlterViewAction::UnsetTblProperties { .. } => {}
            }
            out
        }
        Statement::AlterNamespace(a) => {
            let mut out = alter(O::Namespace(&a.name), O::ParentOfNamespace(&a.name));
            match &a.action {
                AlterNamespaceAction::SetLocation(l) => out.push(t(O::Path(l), Modify)),
                AlterNamespaceAction::SetProperties(_)
                | AlterNamespaceAction::SetComment(_)
                | AlterNamespaceAction::DefaultCollation(_) => {}
            }
            out
        }
        Statement::Repair(r) => alter(O::Table(&r.table), O::ParentOf(&r.table)),
        Statement::Insert(i) => i
            .clauses
            .iter()
            .map(|c| t(O::Table(&c.name), Modify))
            .collect(),
        Statement::Delete(d) => vec![t(O::Table(&d.table), Modify)],
        Statement::Update(u) => vec![t(O::Table(&u.table), Modify)],
        Statement::Truncate(u) => vec![t(O::Table(&u.table), Modify)],
        Statement::Optimize(o) => vec![t(O::Table(&o.table), Modify)],
        Statement::Reorg(r) => vec![t(O::Table(&r.table), Modify)],
        Statement::Merge(m) => {
            let mut out = vec![t(O::Table(&m.target), Modify)];
            match &m.source {
                MergeSource::Table { name, .. } => out.push(t(O::Table(name), Select)),
                MergeSource::Query { .. } => {}
            }
            out
        }
        // Statistics are written from the rows read.
        Statement::Analyze(a) => vec![t(O::Table(&a.table), Select), t(O::Table(&a.table), Modify)],
        // The same, of every table of the schema.
        Statement::AnalyzeTables(a) => {
            let object = a
                .namespace
                .as_ref()
                .map_or(O::CurrentNamespace, O::Namespace);
            vec![t(object, Select), t(object, Modify)]
        }
        Statement::Show(s) => match &s.kind {
            ShowKind::Tables { namespace, .. }
            | ShowKind::Views { namespace, .. }
            | ShowKind::Functions { namespace, .. } => listing(namespace),
            // Prints statistics and partition values, which are data (ADR 0046 §3).
            ShowKind::TableExtended { namespace, .. } => {
                let object = namespace.as_ref().map_or(O::CurrentNamespace, O::Namespace);
                vec![t(object, Select)]
            }
            ShowKind::Columns {
                table, namespace, ..
            } => vec![t(
                namespace
                    .as_ref()
                    .map_or(O::Table(table), |namespace| O::TableIn { table, namespace }),
                Browse,
            )],
            ShowKind::Namespaces { namespace, .. } => vec![t(
                namespace
                    .as_ref()
                    .map_or(O::CurrentCatalog, O::NamedCatalog),
                Browse,
            )],
            ShowKind::CreateTable { name, .. } | ShowKind::TblProperties { name, .. } => {
                vec![t(O::Table(name), Browse)]
            }
            // Partition values are data.
            ShowKind::Partitions { name, .. } => vec![t(O::Table(name), Select)],
            ShowKind::CurrentNamespace { .. } | ShowKind::Catalogs { .. } => Vec::new(),
        },
        Statement::Describe(d) => match &d.kind {
            // `EXTENDED`/`FORMATTED` print statistics (a column's min and max), and a partition
            // spec answers whether that partition exists: both are data.
            DescribeKind::Table {
                table,
                mode,
                partition,
                ..
            } => {
                let data = mode.is_some() || partition.is_some();
                vec![t(O::Table(table), if data { Select } else { Browse })]
            }
            DescribeKind::Namespace { name, .. } => vec![t(O::Namespace(name), Browse)],
            // Built-in functions are public; a query's reads are analyzed.
            DescribeKind::Function { .. } | DescribeKind::Query { .. } => Vec::new(),
        },
        Statement::Cache(c) => match &c.kind {
            // Caching a table reads it whole; a cached query is analyzed.
            CacheKind::Cache { name, query, .. } => {
                if query.is_some() {
                    Vec::new()
                } else {
                    vec![t(O::Table(name), Select)]
                }
            }
            // Whether the table exists is answered, so naming it needs the right to read it.
            CacheKind::Uncache { name, .. } => vec![t(O::Table(name), Select)],
            CacheKind::Clear => vec![t(O::Cluster, Manage)],
        },
        Statement::Refresh(r) => match &r.kind {
            RefreshKind::Table { name, .. } | RefreshKind::MaterializedView { name, .. } => {
                vec![t(O::Table(name), Select), t(O::Cluster, Manage)]
            }
            RefreshKind::Function { .. } | RefreshKind::Path { .. } => vec![t(O::Cluster, Manage)],
        },
        // A procedure changes tables the engine cannot name from the call (the table is an
        // argument the procedure resolves), so a call needs the cluster right.
        Statement::AddResource(_) | Statement::Call(_) => vec![t(O::Cluster, Manage)],
        // Until a grant on one extension exists (ADR 0064), loading needs the cluster right, as installing does.
        Statement::LoadExtension(l) => {
            let mut out = vec![t(O::Cluster, Manage)];
            if let crate::ast::LoadTarget::Path(path) = &l.target {
                out.push(t(O::Path(path), Select));
            }
            out
        }
        Statement::InstallExtension(i) => {
            let mut out = vec![t(O::Cluster, Manage)];
            if let Some(crate::ast::ExtensionSource::Location(path)) = &i.source {
                out.push(t(O::Path(path), Select));
            }
            out
        }
    }
}

/// Calls `f` on every SQL statement anywhere in `c`: in nested compounds, branches, loops and
/// handler bodies.
pub(crate) fn script_leaves<'a>(c: &'a Compound, f: &mut dyn FnMut(&'a Statement)) {
    fn list<'a>(items: &'a [ScriptStatement], f: &mut dyn FnMut(&'a Statement)) {
        for item in items {
            statement(item, f);
        }
    }
    fn statement<'a>(item: &'a ScriptStatement, f: &mut dyn FnMut(&'a Statement)) {
        match item {
            ScriptStatement::Sql(s) => f(s),
            ScriptStatement::Handler(h) => match &h.body {
                HandlerBody::Compound(c) => script_leaves(c, f),
                HandlerBody::Sql(s) => f(s),
                HandlerBody::Assign(_) => {}
            },
            ScriptStatement::If(i) => {
                for b in &i.branches {
                    list(&b.body, f);
                }
                if let Some(e) = &i.else_body {
                    list(e, f);
                }
            }
            ScriptStatement::Case(c) => {
                for b in &c.branches {
                    list(&b.body, f);
                }
                if let Some(e) = &c.else_body {
                    list(e, f);
                }
            }
            ScriptStatement::While(w) => list(&w.body, f),
            ScriptStatement::Repeat(r) => list(&r.body, f),
            ScriptStatement::Loop(l) => list(&l.body, f),
            ScriptStatement::For(l) => list(&l.body, f),
            ScriptStatement::Compound(c) => script_leaves(c, f),
            ScriptStatement::Declare(_)
            | ScriptStatement::Condition(_)
            | ScriptStatement::Assign(_)
            | ScriptStatement::Leave(_)
            | ScriptStatement::Iterate(_)
            | ScriptStatement::Cursor(_) => {}
        }
    }
    list(&c.body, f);
}

/// The class of a script: the strongest of its statements, by the order `Admin > Ddl > Write >
/// Session > Read`. That is not [`StatementClass`]'s derived order (`Read < Write < Ddl < Session <
/// Admin`): a script that declares a variable and runs an `INSERT` must read as a write, and a
/// surface that admits only `Read` and `Session` statements must not admit it.
fn script_class(c: &Compound, options: &ParserOptions, dynamic: DynamicText) -> StatementClass {
    let mut class = StatementClass::Read;
    script_leaves(c, &mut |leaf| {
        class = stronger(class, class_of(leaf, options, dynamic));
    });
    // Declarations and assignments are session state.
    if has_session_items(&c.body) {
        class = stronger(class, StatementClass::Session);
    }
    class
}

/// The stronger of `a` and `b` by the order `Admin > Ddl > Write > Session > Read` (see
/// [`script_class`]).
const fn stronger(a: StatementClass, b: StatementClass) -> StatementClass {
    const fn strength(class: StatementClass) -> u8 {
        match class {
            StatementClass::Read => 0,
            StatementClass::Session => 1,
            StatementClass::Write => 2,
            StatementClass::Ddl => 3,
            StatementClass::Admin => 4,
        }
    }
    if strength(b) > strength(a) { b } else { a }
}

/// Whether a declaration or an assignment stands anywhere in `items`.
fn has_session_items(items: &[ScriptStatement]) -> bool {
    items.iter().any(|item| match item {
        ScriptStatement::Declare(_)
        | ScriptStatement::Condition(_)
        | ScriptStatement::Handler(_)
        | ScriptStatement::Assign(_)
        | ScriptStatement::Cursor(_) => true,
        ScriptStatement::Compound(c) => has_session_items(&c.body),
        ScriptStatement::If(i) => {
            i.branches.iter().any(|b| has_session_items(&b.body))
                || i.else_body.as_deref().is_some_and(has_session_items)
        }
        ScriptStatement::Case(c) => {
            c.branches.iter().any(|b| has_session_items(&b.body))
                || c.else_body.as_deref().is_some_and(has_session_items)
        }
        ScriptStatement::While(w) => has_session_items(&w.body),
        ScriptStatement::Repeat(r) => has_session_items(&r.body),
        ScriptStatement::Loop(l) => has_session_items(&l.body),
        ScriptStatement::For(f) => has_session_items(&f.body),
        ScriptStatement::Sql(_) | ScriptStatement::Leave(_) | ScriptStatement::Iterate(_) => false,
    })
}
