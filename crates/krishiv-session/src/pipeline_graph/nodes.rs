// SPDX-License-Identifier: Apache-2.0
//! The name Spark 4.2 gives the parsed plan of a statement no pipeline takes, which its refusal shows
//! (`Unsupported plan Project parsed from SQL query`).

use krishiv_sql::ast::{
    AlterTableAction, AlterViewAction, CacheKind, CreateTable, DescribeKind, Insert, PipeOpKind,
    Query, RefreshKind, Select, SetExpr, SetExprKind, SetOperator, SetQuantifier, ShowKind,
    Statement,
};

/// The plan name of `statement`; `Command` for the few statements whose name was not recorded from Spark.
pub(super) fn node_name(statement: &Statement) -> &'static str {
    match statement {
        Statement::Query(query) => query_node(query),
        Statement::CreateTable(table) => create_table(table),
        Statement::CreateTableLike(_) => "CreateTableLike",
        Statement::DropTable(_) => "DropTable",
        Statement::DropPermanentView(_) | Statement::DropView(_) => "DropView",
        Statement::AlterTable(alter) => match &alter.action {
            AlterTableAction::AddColumns(..) => "AddColumns",
            AlterTableAction::RenameTo { .. } => "RenameTable",
            AlterTableAction::SetTblProperties(_) => "SetTableProperties",
            AlterTableAction::SetComment(_) => "CommentOnTable",
            _ => "Command",
        },
        Statement::AlterView(alter) => match &alter.action {
            AlterViewAction::SetQuery { .. } => "AlterViewAs",
            _ => "Command",
        },
        Statement::Insert(insert) => insert_node(insert),
        Statement::InsertDirectory(_) => "InsertIntoDir",
        Statement::LoadData(_) => "LoadData",
        Statement::Delete(_) => "DeleteFromTable",
        Statement::Update(_) => "UpdateTable",
        Statement::Merge(_) => "MergeIntoTable",
        Statement::Truncate(_) => "TruncateTable",
        Statement::CreateNamespace(_) => "CreateNamespace",
        Statement::DropNamespace(_) => "DropNamespace",
        Statement::Use(_) => "SetCatalogAndNamespace",
        Statement::CreatePersistedFunction(_) => "CreateFunction",
        Statement::CreateFunction(_) => "CreateUserDefinedFunction",
        Statement::DropFunction(drop) if drop.temporary => "DropFunctionCommand",
        Statement::DropFunction(_) => "DropFunction",
        Statement::DeclareVariable(_) => "CreateVariable",
        Statement::SetVariable(_) => "SetVariable",
        Statement::DropVariable(_) => "DropVariable",
        Statement::ExecuteImmediate(_) => "UnresolvedExecuteImmediate",
        Statement::Script(_) => "CompoundBody",
        Statement::Explain(_) => "ExplainCommand",
        Statement::Reset(_) => "ResetCommand",
        Statement::Call(_) => "Call",
        Statement::Analyze(_) => "AnalyzeTable",
        Statement::Repair(_) => "RepairTable",
        Statement::Show(show) => show_node(&show.kind),
        Statement::Describe(describe) => match &describe.kind {
            DescribeKind::Table { column, .. } if column.is_empty() => "DescribeRelation",
            // Spark reads `DESCRIBE HISTORY t` as the column `t` of a table `HISTORY`.
            DescribeKind::Table { .. } | DescribeKind::History { .. } => "DescribeColumn",
            DescribeKind::Function { .. } => "DescribeFunction",
            DescribeKind::Namespace { .. } => "DescribeNamespace",
            DescribeKind::Query { .. } => "DescribeQueryCommand",
            _ => "Command",
        },
        Statement::Cache(cache) => match &cache.kind {
            CacheKind::Cache { query: Some(_), .. } => "CacheTableAsSelect",
            CacheKind::Cache { .. } => "CacheTable",
            CacheKind::Uncache { .. } => "UncacheTable",
            CacheKind::Clear => "ClearCacheCommand$",
            _ => "Command",
        },
        Statement::Refresh(refresh) => match &refresh.kind {
            RefreshKind::Table { .. } => "RefreshTable",
            RefreshKind::Function { .. } => "RefreshFunction",
            RefreshKind::Path { .. } => "RefreshResource",
            _ => "Command",
        },
        _ => "Command",
    }
}

fn create_table(table: &CreateTable) -> &'static str {
    match (
        table.or_replace || table.replace_only,
        table.as_query.is_some(),
    ) {
        (false, false) => "CreateTable",
        (false, true) => "CreateTableAsSelect",
        (true, false) => "ReplaceTable",
        (true, true) => "ReplaceTableAsSelect",
    }
}

fn insert_node(insert: &Insert) -> &'static str {
    match insert.clauses.as_slice() {
        [clause] if clause.replace_where.is_some() => "OverwriteByExpression",
        [_] => "InsertIntoStatement",
        // `FROM t INSERT INTO a … INSERT INTO b …` is a union of its inserts.
        _ => "Union",
    }
}

fn show_node(kind: &ShowKind) -> &'static str {
    match kind {
        ShowKind::Tables { .. } => "ShowTables",
        ShowKind::Views { .. } => "ShowViews",
        ShowKind::Columns { .. } => "ShowColumns",
        ShowKind::Functions { .. } => "ShowFunctions",
        ShowKind::Namespaces { .. } => "ShowNamespacesCommand",
        ShowKind::CreateTable { .. } => "ShowCreateTable",
        ShowKind::TblProperties { .. } => "ShowTableProperties",
        ShowKind::Partitions { .. } => "ShowPartitions",
        ShowKind::Catalogs { .. } => "ShowCatalogsCommand",
        ShowKind::CurrentNamespace { .. } => "ShowCurrentNamespaceCommand",
        _ => "Command",
    }
}

/// The topmost node of a query's unresolved plan.
fn query_node(query: &Query) -> &'static str {
    if query.with.is_some() {
        "UnresolvedWith"
    } else if let Some(limit) = &query.limit {
        if limit.value.is_some() {
            "GlobalLimit"
        } else {
            "LimitAll"
        }
    } else if query.offset.is_some() {
        "Offset"
    } else if !query.windows.is_empty() {
        "WithWindowDefinition"
    } else if !query.order_by.is_empty()
        || !query.sort_by.is_empty()
        || !query.cluster_by.is_empty()
    {
        "Sort"
    } else if !query.distribute_by.is_empty() {
        "RepartitionByExpression"
    } else {
        body_node(&query.body)
    }
}

fn body_node(body: &SetExpr) -> &'static str {
    match &body.kind {
        SetExprKind::Select(select) => select_node(select),
        SetExprKind::Query(inner) => query_node(inner),
        SetExprKind::SetOp { op, quantifier, .. } => match op {
            SetOperator::Union if *quantifier == Some(SetQuantifier::All) => "Union",
            SetOperator::Union => "Distinct",
            SetOperator::Intersect => "Intersect",
            SetOperator::Except => "Except",
            _ => "Command",
        },
        // Spark's parser evaluates rows of constants at once.
        SetExprKind::Values(_) => "LocalRelation",
        SetExprKind::Table(_) | SetExprKind::DynamicTable(_) => "UnresolvedRelation",
        SetExprKind::Pipe(pipe) => match pipe.ops.last().map(|op| &op.kind) {
            Some(PipeOpKind::Where(_)) => "Filter",
            _ => "Project",
        },
        _ => "Project",
    }
}

fn select_node(select: &Select) -> &'static str {
    if !select.hints.is_empty() {
        "UnresolvedHint"
    } else if !select.windows.is_empty() {
        "WithWindowDefinition"
    } else if select.quantifier == Some(SetQuantifier::Distinct) {
        "Distinct"
    } else if select.having.is_some() {
        "UnresolvedHaving"
    } else if select.group_by.is_some() {
        "Aggregate"
    } else {
        "Project"
    }
}
