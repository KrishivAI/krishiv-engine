// SPDX-License-Identifier: Apache-2.0
//! The tables an assistant may read, when it may not read all the user can (ADR 0071): metric views
//! and the tables the user named.
//!
//! The names are taken from the query as it was written, before views are expanded: a metric view, or
//! a view the user named, may read tables the assistant may not name itself. Everything the check
//! does not know is refused, so a kind of source added to the engine later is closed until it is
//! added here.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use krishiv_common::error::{ErrorClass, KrishivAssistantTableNotAllowed, KrishivError};
use krishiv_functions::registry::{Lookup, builtins};
use krishiv_plan::analyzer::{
    BuiltinTableFunctions, Privilege, Securable, TableFunctionLookup, TableFunctionRegistry,
};
use krishiv_plan::{
    Builtin, Expr, ExprNode, FunctionCall, LogicalPlan, PlanNode, ReadSource, SourceId,
    UNNEST_FUNCTION, UNNEST_ORDINALITY_FUNCTION,
};
use krishiv_session::spark_catalog::Table;
use krishiv_session::{Session, StatementClass};
use krishiv_sql::ast::Statement;

use crate::read_check::{parse_read, refused};
use crate::read_tools::{name_parts, quoted_name};

/// The table functions that read nothing but their arguments. Others may name a table in a text
/// argument (`table_changes`), read files, or run a body of their own.
const TABLE_FUNCTIONS: [&str; 13] = [
    "collations",
    "explode",
    "explode_outer",
    "inline",
    "inline_outer",
    "json_tuple",
    "posexplode",
    "posexplode_outer",
    "range",
    "sql_keywords",
    "stack",
    "variant_explode",
    "variant_explode_outer",
];

/// A table as the catalog names it. A temporary view has no catalog and no namespace, so one that
/// takes the name of an allowed table is another table.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Identity {
    catalog: Option<String>,
    namespace: Vec<String>,
    name: String,
}

impl Identity {
    fn of(table: &Table) -> Self {
        Self {
            catalog: table.catalog.clone(),
            namespace: table.namespace.clone().unwrap_or_default(),
            name: table.name.clone(),
        }
    }
}

/// Metric views and the named tables.
#[derive(Debug)]
pub(crate) struct TableScope {
    allowed: BTreeSet<Identity>,
}

impl TableScope {
    /// Metric views and `tables`, each named as in a query of `session`.
    ///
    /// # Errors
    /// One of `tables` does not exist or cannot be described.
    pub(crate) async fn new(session: &Session, tables: &[String]) -> Result<Self, KrishivError> {
        let mut allowed = BTreeSet::new();
        for table in tables {
            let found = session.catalog().get_table(table).await?;
            allowed.insert(Identity::of(&found));
        }
        Ok(Self { allowed })
    }

    /// Whether the assistant may read `table`.
    pub(crate) fn covers(&self, table: &Table) -> bool {
        table.table_type == "METRIC_VIEW" || self.allowed.contains(&Identity::of(table))
    }

    /// Refuses a table the assistant may not read, and one that does not exist with the same words.
    pub(crate) async fn check_table(
        &self,
        session: &Session,
        table: &str,
    ) -> Result<(), KrishivError> {
        let name = quoted_name(&name_parts(session, table)?);
        match self.lookup(session, &name).await? {
            Some(true) => Ok(()),
            Some(false) | None => Err(recorded(session, not_allowed(&name))),
        }
    }

    /// Whether the table is allowed, or `None` when there is none of that name.
    async fn lookup(&self, session: &Session, name: &str) -> Result<Option<bool>, KrishivError> {
        match session.catalog().get_table(name).await {
            Ok(table) => Ok(Some(self.covers(&table))),
            Err(error) if error.error_class().name() == "TABLE_OR_VIEW_NOT_FOUND" => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Refuses `sql` unless it is one query and every table it names is allowed. Nothing runs.
    pub(crate) async fn check_query(
        &self,
        session: &Session,
        sql: &str,
    ) -> Result<(), KrishivError> {
        self.query_in_scope(session, sql)
            .await
            .map_err(|e| recorded(session, e))
    }

    async fn query_in_scope(&self, session: &Session, sql: &str) -> Result<(), KrishivError> {
        let Statement::Query(query) = parse_read(session, sql)? else {
            return Err(refused(
                session,
                "READ, but this assistant runs only queries; use explain or describe_table",
            ));
        };
        // Before the analysis: its errors tell a missing table from one that is not allowed, and
        // list the columns of a table when one is misspelled.
        let written = krishiv_sql::lower(&query, SourceId(0)).map_err(|e| e.error)?;
        self.check_sources(session, written.root()).await?;
        // Again as the session reads it, with its variables put in.
        let query = session.sql(sql).await?;
        self.check_sources(session, query.plan()).await?;
        // What the query reaches once its views and functions are expanded.
        for used in session.analyze(sql).await?.info.securables {
            match used.securable {
                Securable::Table(_) | Securable::View(_) | Securable::Column { .. } => {}
                // An allowed table over a Python data source: the session's policy let its code run.
                Securable::System(name) if name == "udf" && used.privilege == Privilege::Usage => {}
                Securable::Function(name) => {
                    return Err(not_allowed(&format!("function {}", quoted_name(&name))));
                }
                _ => return Err(not_allowed("a source other than a table")),
            }
        }
        Ok(())
    }

    /// Refuses `plan` unless every table it names is allowed.
    async fn check_sources(
        &self,
        session: &Session,
        plan: &Arc<LogicalPlan>,
    ) -> Result<(), KrishivError> {
        let sources = sources(plan)?;
        for (name, kind) in &sources.functions {
            check_function(session, name, *kind).await?;
        }
        for parts in &sources.tables {
            let name = quoted_name(parts);
            // A real table wins over a common table expression of the same name, so a query cannot
            // hide a table it reads behind one.
            match self.lookup(session, &name).await? {
                Some(true) => {}
                None if !sources.outside_ctes.contains(parts) => {}
                Some(false) | None => return Err(not_allowed(&name)),
            }
        }
        Ok(())
    }
}

/// `error`, with an audit record when it is this module's own refusal; the session records its own.
fn recorded(session: &Session, error: KrishivError) -> KrishivError {
    if error.error_class() == ErrorClass::KrishivAssistantTableNotAllowed {
        // Only for its record: the caller answers with `error`.
        let _recorded = session.refuse_read_only(StatementClass::Read);
    }
    error
}

fn not_allowed(object: &str) -> KrishivError {
    KrishivAssistantTableNotAllowed {
        object: object.to_owned(),
    }
    .into()
}

/// What a query names.
#[derive(Debug, Default)]
struct Sources {
    tables: BTreeSet<Vec<String>>,
    /// The names of `tables` read somewhere no common table expression of that name is visible.
    outside_ctes: BTreeSet<Vec<String>>,
    /// Lower case, without the qualifier of the built-in functions.
    functions: BTreeSet<(String, FunctionKind)>,
}

/// How a query uses a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum FunctionKind {
    /// In an expression.
    Scalar,
    /// In place of a table.
    Table,
}

/// Names the lowering of a query gives to calls of its own. None is a function of Spark.
const ENGINE_FUNCTIONS: &[&str] = &[
    "qualify",
    "__json_table_exists",
    "__json_table_pos",
    "__json_table_row",
    "__json_table_rows",
    "__json_table_value",
    "__nearest_rank__",
    UNNEST_FUNCTION,
    UNNEST_ORDINALITY_FUNCTION,
];

/// Refuses `name` (lower case) unless a built-in function answers it: a function of the user can
/// read any table the user can. One that does not exist is refused with the same words.
async fn check_function(
    session: &Session,
    name: &str,
    kind: FunctionKind,
) -> Result<(), KrishivError> {
    let refusal = || not_allowed(&format!("function {}", quoted_name(&[name.to_owned()])));
    let profile = session.spark_profile();
    // One this version of Spark has but the engine does not yet run is not found here: a function
    // of the user would answer in its place.
    let found = matches!(builtins().lookup(name, profile), Lookup::Found(_));
    let engine = !found && (ENGINE_FUNCTIONS.contains(&name) || Builtin::from_name(name).is_some());
    // A built-in function wins over one of the user, except a table function the session dropped.
    let can_be_dropped = name == "json_tuple"
        || matches!(
            BuiltinTableFunctions::new().lookup(name, profile),
            TableFunctionLookup::Found(_)
        );
    if kind == FunctionKind::Scalar && !found && !engine && !can_be_dropped {
        return Err(refusal());
    }
    if !engine && !can_be_dropped {
        return Ok(());
    }
    // Without a pattern: `*` and `|` in one have a meaning of their own.
    let same_name = session.catalog().list_functions(None).await?;
    let same_name = same_name
        .iter()
        .filter(|f| f.name.eq_ignore_ascii_case(name) && (engine || f.catalog.is_none()))
        .count();
    let built_in = found && builtins().spark_function(name).is_some();
    if same_name > usize::from(built_in) {
        return Err(refusal());
    }
    Ok(())
}

/// Notes the function `call` names. A qualifier other than that of the built-in functions leads to
/// one of the user.
fn note_function(call: &FunctionCall, found: &mut Sources) -> Result<(), KrishivError> {
    let builtin = match &call.qualifier[..] {
        [] => true,
        [system, builtin] => {
            system.eq_ignore_ascii_case("system") && builtin.eq_ignore_ascii_case("builtin")
        }
        _ => false,
    };
    if !builtin {
        let mut name = call.qualifier.clone();
        name.push(call.name.clone());
        return Err(not_allowed(&format!("function {}", quoted_name(&name))));
    }
    // An operator is not a name the user could have given to a function.
    if call.sql_operator.is_none() {
        let name = call.name.to_lowercase();
        found.functions.insert((name, FunctionKind::Scalar));
    }
    Ok(())
}

/// The common table expressions visible at a node, lower case: an exact match is not needed,
/// because a name that is also a table is checked.
type Scope = Arc<BTreeSet<String>>;

/// Every table `plan` names, in subqueries too, or an error for a source that is not a named table.
fn sources(plan: &Arc<LogicalPlan>) -> Result<Sources, KrishivError> {
    let mut found = Sources::default();
    let root = Scope::default();
    // Every scope stays alive here, and the nodes through `plan`, so no address is used twice.
    let mut scopes = vec![Arc::clone(&root)];
    let mut plans = vec![(Arc::clone(plan), root)];
    let mut exprs: Vec<(Arc<Expr>, Scope)> = Vec::new();
    let mut seen = HashSet::new();
    let mut seen_exprs = HashSet::new();
    loop {
        if let Some((expr, scope)) = exprs.pop() {
            if !seen_exprs.insert((Arc::as_ptr(&expr), Arc::as_ptr(&scope))) {
                continue;
            }
            if let ExprNode::Subquery { plan, .. } = &expr.node {
                plans.push((Arc::clone(plan), Arc::clone(&scope)));
            }
            if let ExprNode::Function(call) = &expr.node {
                note_function(call, &mut found)?;
            }
            expr.for_each_child(&mut |child: &Arc<Expr>| {
                exprs.push((Arc::clone(child), Arc::clone(&scope)));
            });
            continue;
        }
        let Some((plan, scope)) = plans.pop() else {
            return Ok(found);
        };
        if !seen.insert((Arc::as_ptr(&plan), Arc::as_ptr(&scope))) {
            continue;
        }
        check_node(&plan.node, &scope, &mut found)?;
        if let PlanNode::WithCte { input, ctes } = &plan.node {
            // A definition sees the ones before it, not itself: the lowering gives the recursive
            // term of a recursive one a `WithCte` of its own.
            let mut visible = scope;
            for cte in ctes {
                plans.push((Arc::clone(&cte.plan), Arc::clone(&visible)));
                let mut wider = BTreeSet::clone(&visible);
                wider.insert(cte.name.to_lowercase());
                visible = Arc::new(wider);
                scopes.push(Arc::clone(&visible));
            }
            plans.push((Arc::clone(input), visible));
            continue;
        }
        plan.for_each_child(&mut |child: &Arc<LogicalPlan>| {
            plans.push((Arc::clone(child), Arc::clone(&scope)));
        });
        plan.for_each_expr(&mut |expr: &Arc<Expr>| {
            exprs.push((Arc::clone(expr), Arc::clone(&scope)));
        });
    }
}

/// Notes what `node` itself names. The kinds that only transform their input are listed, so that a
/// new kind of node is refused.
fn check_node(node: &PlanNode, scope: &Scope, found: &mut Sources) -> Result<(), KrishivError> {
    match node {
        PlanNode::Read(ReadSource::Table {
            name,
            options,
            time_travel,
        }) => {
            if !options.is_empty() {
                return Err(not_allowed("a table with read options"));
            }
            // A `TIMESTAMP AS OF` expression can read other tables.
            if time_travel.is_some() {
                return Err(not_allowed("a table at an earlier version"));
            }
            if !matches!(&name[..], [one] if scope.contains(&one.to_lowercase())) {
                found.outside_ctes.insert(name.clone());
            }
            found.tables.insert(name.clone());
            Ok(())
        }
        PlanNode::Read(ReadSource::Files { .. }) => Err(not_allowed("files by their path")),
        PlanNode::TableFunction { name, .. } => {
            let name = name.to_lowercase();
            if TABLE_FUNCTIONS.contains(&name.as_str()) {
                found.functions.insert((name, FunctionKind::Table));
                Ok(())
            } else {
                Err(not_allowed("the result of this table function"))
            }
        }
        PlanNode::WithCte { .. }
        | PlanNode::OneRowRelation
        | PlanNode::Project { .. }
        | PlanNode::WithColumns { .. }
        | PlanNode::Filter { .. }
        | PlanNode::Aggregate { .. }
        | PlanNode::PartialAggregate { .. }
        | PlanNode::Join { .. }
        | PlanNode::AsOfJoin { .. }
        | PlanNode::Sort { .. }
        | PlanNode::Limit { .. }
        | PlanNode::Offset { .. }
        | PlanNode::Tail { .. }
        | PlanNode::SubqueryAlias { .. }
        | PlanNode::CteRef { .. }
        | PlanNode::Shift { .. }
        | PlanNode::Hint { .. }
        | PlanNode::ColumnNames { .. }
        | PlanNode::PipeOperator { .. }
        | PlanNode::Repartition { .. }
        | PlanNode::Sample { .. }
        | PlanNode::JoinHint { .. }
        | PlanNode::Union { .. }
        | PlanNode::Distinct { .. }
        | PlanNode::SetOp { .. }
        | PlanNode::Zip { .. }
        | PlanNode::Window { .. }
        | PlanNode::ReplicateRows { .. }
        | PlanNode::Expand { .. }
        | PlanNode::Pivot { .. }
        | PlanNode::Unpivot { .. }
        | PlanNode::InlineTable { .. }
        | PlanNode::Generate { .. }
        | PlanNode::Range { .. }
        | PlanNode::UnionLoop { .. }
        | PlanNode::UnionLoopRef { .. } => Ok(()),
        _ => Err(not_allowed("a source other than a table")),
    }
}

#[cfg(test)]
mod tests;
