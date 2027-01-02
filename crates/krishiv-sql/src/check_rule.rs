// SPDX-License-Identifier: Apache-2.0
//! What `CheckStatement` (ADR 0077) can say of each kind of statement: whether the objects an analysis finds
//! are every object a run asks the policy about. The one match below names every statement, so a new one does
//! not compile until it has a rule here; what is not known to be complete is [`IncompleteReason::Other`].

use crate::ast::{
    AlterTableAction, CreateTable, ExecuteImmediate, MergeSource, SetKind, ShowKind, Statement,
    TableOption,
};

/// Why the objects of a checked statement may not be all of them. The code is the wire name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum IncompleteReason {
    /// It reads files by path, which a check does not open.
    PathRead,
    /// Its analysis would run user code.
    UserCodeAtAnalysis,
    /// It runs a text that is not known before it runs.
    DynamicSql,
    /// It is a script or an expression over variables.
    Script,
    /// A write whose reads are in a subquery of an expression.
    SubqueryInWrite,
    /// It reads a view that runs as its owner, or a stored SQL function.
    ViewNotExpanded,
    /// It works on partition directories that are found when it runs.
    FilesNotListed,
    /// A catalog answers for the user, and a check does not ask it as anyone else.
    CatalogIdentity,
    /// Any other reason, and every kind of statement not known to be complete.
    Other,
}

impl IncompleteReason {
    /// The wire name.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::PathRead => "PATH_READ",
            Self::UserCodeAtAnalysis => "USER_CODE_AT_ANALYSIS",
            Self::DynamicSql => "DYNAMIC_SQL",
            Self::Script => "SCRIPT",
            Self::SubqueryInWrite => "SUBQUERY_IN_WRITE",
            Self::ViewNotExpanded => "VIEW_NOT_EXPANDED",
            Self::FilesNotListed => "FILES_NOT_LISTED",
            Self::CatalogIdentity => "CATALOG_IDENTITY",
            Self::Other => "OTHER",
        }
    }
}

/// The options a statement carries itself, which a run asks more about than its targets when one of them is a
/// store key, a secret or a path.
#[derive(Debug, Clone, Copy)]
pub struct OwnOptions<'a> {
    /// The options as written.
    pub options: &'a [TableOption],
    /// Whether an option `path` is already one of the statement's targets (`INSERT OVERWRITE DIRECTORY`).
    pub path_is_target: bool,
}

/// How a check answers for one statement.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum CheckRule<'a> {
    /// The analysis lists every object, unless one of these options adds a question.
    Analyze(Vec<OwnOptions<'a>>),
    /// `SET` or `RESET` of this key: complete when a user session may set it.
    Key(&'a str),
    /// The answer of the statement it holds (`EXPLAIN`).
    Inner(&'a Statement),
    /// `EXECUTE IMMEDIATE` without `USING`: the answer of its text when that is a literal.
    Immediate(&'a ExecuteImmediate),
    /// Not complete.
    Incomplete(IncompleteReason),
}

/// The rule of `statement`.
#[must_use]
#[deny(clippy::wildcard_enum_match_arm)]
pub fn check_rule(statement: &Statement) -> CheckRule<'_> {
    use CheckRule::{Analyze, Incomplete};
    use IncompleteReason as R;
    match statement {
        Statement::Query(_)
        | Statement::Use(_)
        | Statement::DropVariable(_)
        | Statement::CreateView(_)
        | Statement::DropView(_)
        | Statement::DropPermanentView(_)
        | Statement::AlterView(_)
        | Statement::ListResource(_)
        | Statement::DropFunction(_)
        | Statement::CreateTableLike(_)
        | Statement::DropTable(_)
        | Statement::ShowDropped(_)
        | Statement::CreateNamespace(_)
        | Statement::AlterNamespace(_)
        | Statement::Truncate(_)
        | Statement::Analyze(_)
        | Statement::Describe(_)
        | Statement::Cache(_) => Analyze(Vec::new()),
        Statement::Explain(e) => CheckRule::Inner(&e.statement),
        Statement::Set(s) => match &s.kind {
            SetKind::All
            | SetKind::Verbose
            | SetKind::Show { .. }
            | SetKind::TimeZone { .. }
            | SetKind::Path { .. } => Analyze(Vec::new()),
            SetKind::Assign { key, .. } => CheckRule::Key(key),
        },
        Statement::Reset(r) => match &r.key {
            Some(key) => CheckRule::Key(key),
            None => Analyze(Vec::new()),
        },
        Statement::ExecuteImmediate(e) if e.using.is_empty() => CheckRule::Immediate(e),
        Statement::ExecuteImmediate(_) => Incomplete(R::DynamicSql),
        Statement::Script(_) | Statement::DeclareVariable(_) | Statement::SetVariable(_) => {
            Incomplete(R::Script)
        }
        Statement::Insert(i) => Analyze(i.clauses.iter().map(|c| own(&c.target_options)).collect()),
        Statement::InsertDirectory(d) => match &d.format {
            crate::ast::DirectoryFormat::Provider { options, .. } => Analyze(vec![OwnOptions {
                options,
                path_is_target: true,
            }]),
            crate::ast::DirectoryFormat::Hive { .. } => Analyze(Vec::new()),
        },
        Statement::Delete(d) => Analyze(vec![own(&d.options)]),
        Statement::Update(u) => Analyze(vec![own(&u.options)]),
        Statement::Merge(m) => {
            let mut options = vec![own(&m.options)];
            match &m.source {
                MergeSource::Table { options: o, .. } => options.push(own(o)),
                MergeSource::Query { .. } => {}
            }
            Analyze(options)
        }
        Statement::CreateTable(t) => create_table(t),
        Statement::CreatePermanentView(v) if v.using.is_some() => Incomplete(R::PathRead),
        Statement::CreatePermanentView(v) => Analyze(vec![own(&v.options)]),
        Statement::DropNamespace(d) => match d.behavior {
            Some(crate::ast::DropBehavior::Cascade) => Incomplete(R::Other),
            Some(crate::ast::DropBehavior::Restrict) | None => Analyze(Vec::new()),
        },
        Statement::AlterTable(a) => alter_table(&a.action),
        Statement::Repair(_) => Incomplete(R::FilesNotListed),
        Statement::LoadData(_) | Statement::AddResource(_) => Incomplete(R::PathRead),
        Statement::Refresh(r) => match &r.kind {
            crate::ast::RefreshKind::Table { .. } | crate::ast::RefreshKind::Function { .. } => {
                Analyze(Vec::new())
            }
            crate::ast::RefreshKind::Path { .. } => Incomplete(R::PathRead),
            crate::ast::RefreshKind::MaterializedView { .. } => Incomplete(R::Other),
        },
        Statement::Show(s) => match &s.kind {
            ShowKind::Tables { .. }
            | ShowKind::TableExtended { .. }
            | ShowKind::Views { .. }
            | ShowKind::Columns { .. }
            | ShowKind::Functions { .. }
            | ShowKind::Namespaces { .. }
            | ShowKind::TblProperties { .. }
            | ShowKind::Partitions { .. }
            | ShowKind::Catalogs { .. }
            | ShowKind::CurrentNamespace { .. } => Analyze(Vec::new()),
            // It prints a view's text or a table's options, which a run may ask more for.
            ShowKind::CreateTable { .. } => Incomplete(R::Other),
        },
        Statement::AccessControl(_)
        | Statement::CreateFunction(_)
        | Statement::CreatePersistedFunction(_)
        | Statement::CreatePipelineDataset(_)
        | Statement::CreateFlow(_)
        | Statement::Undrop(_)
        | Statement::CreateMetricView(_)
        | Statement::AnalyzeTables(_)
        | Statement::AlterPipeline(_)
        | Statement::Optimize(_)
        | Statement::Reorg(_)
        | Statement::DeltaCommand(_)
        | Statement::ShowIndexes(_)
        | Statement::Call(_) => Incomplete(R::Other),
    }
}

const fn own(options: &[TableOption]) -> OwnOptions<'_> {
    OwnOptions {
        options,
        path_is_target: false,
    }
}

fn create_table(t: &CreateTable) -> CheckRule<'_> {
    if t.temporary && t.location.is_some() {
        return CheckRule::Incomplete(IncompleteReason::PathRead);
    }
    CheckRule::Analyze(vec![own(&t.options)])
}

#[deny(clippy::wildcard_enum_match_arm)]
fn alter_table(action: &AlterTableAction) -> CheckRule<'_> {
    use IncompleteReason as R;
    match action {
        AlterTableAction::RenameTo { .. }
        | AlterTableAction::SetLocation(_)
        | AlterTableAction::AddColumns(..)
        | AlterTableAction::DropColumns(..)
        | AlterTableAction::RenameColumn { .. }
        | AlterTableAction::ChangeColumn { .. }
        | AlterTableAction::AlterColumn { .. }
        | AlterTableAction::SetTblProperties(_)
        | AlterTableAction::SetComment(_)
        | AlterTableAction::CommentOnColumns { .. }
        | AlterTableAction::UnsetTblProperties { .. }
        | AlterTableAction::CreateRef(_)
        | AlterTableAction::DropRef { .. } => CheckRule::Analyze(Vec::new()),
        // The table's options: a store key in them is a question about the cluster.
        AlterTableAction::SetSerdeProperties(_)
        | AlterTableAction::SetPartitionSerdeProperties { .. }
        // What a run of these asks has not been worked out: say so rather than guess.
        | AlterTableAction::ClusterBy(_)
        | AlterTableAction::ReplaceColumns(_)
        | AlterTableAction::AlterColumns(_)
        | AlterTableAction::PartitionField(_)
        | AlterTableAction::WriteOrder(_)
        | AlterTableAction::IdentifierFields(_)
        | AlterTableAction::AddConstraint(_)
        | AlterTableAction::DropConstraint { .. }
        | AlterTableAction::CreateIndex(_)
        | AlterTableAction::DropIndex { .. }
        | AlterTableAction::OptimizeIndex { .. } => CheckRule::Incomplete(R::Other),
        AlterTableAction::SetPartitionLocation { .. }
        | AlterTableAction::AddPartition { .. }
        | AlterTableAction::DropPartition { .. }
        | AlterTableAction::RenamePartition { .. }
        | AlterTableAction::RecoverPartitions => CheckRule::Incomplete(R::FilesNotListed),
    }
}
