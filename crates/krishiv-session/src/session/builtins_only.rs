// SPDX-License-Identifier: Apache-2.0
//! Name resolution of a session that runs built-in functions only: every user function (native, Python, SDK,
//! SQL-bodied; scalar, aggregate or table) is refused while names resolve, before any of its code runs.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_plan::analyzer::{
    FunctionLookup, FunctionRegistry, SparkProfile, TableFunctionLookup, TableFunctionRegistry,
};
use krishiv_plan::{Expr, ExprNode, FunctionId, LogicalPlan, PlanNode};

/// The first user function one statement was refused.
#[derive(Debug, Default)]
pub(crate) struct RefusedFunction(Mutex<Option<String>>);

impl RefusedFunction {
    fn record(&self, name: impl FnOnce() -> String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(name);
    }

    /// The name of the refused function, as the reading plan spells it.
    pub(crate) fn name(&self) -> Option<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// The scalar and aggregate functions of a session, without the user's.
pub(crate) struct BuiltinFunctions {
    pub(crate) inner: Arc<dyn FunctionRegistry>,
    pub(crate) refused: Arc<RefusedFunction>,
}

impl FunctionRegistry for BuiltinFunctions {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        match self.inner.lookup(name, profile) {
            FunctionLookup::Found(entry) if matches!(entry.id, FunctionId::Registry { .. }) => {
                FunctionLookup::Found(entry)
            }
            FunctionLookup::Found(_) | FunctionLookup::Sql(..) => {
                self.refused.record(|| name.join("."));
                FunctionLookup::NotFound
            }
            other => other,
        }
    }

    fn spark_deterministic(&self, name: &str) -> Option<bool> {
        self.inner.spark_deterministic(name)
    }

    fn resolve_udf(
        &self,
        name: &str,
        _version: u32,
    ) -> Option<Arc<dyn krishiv_udf_sdk::ScalarUdf>> {
        self.refused.record(|| name.to_owned());
        None
    }

    fn rejects_distinct(&self, name: &str) -> bool {
        self.inner.rejects_distinct(name)
    }

    fn version(&self) -> u64 {
        self.inner.version()
    }
}

/// The table functions of a session, without the user's. `analyze_python_udtf` stays the trait's refusal, so the
/// `analyze` method of a Python table function never runs.
pub(crate) struct BuiltinTableFunctions {
    pub(crate) inner: Arc<dyn TableFunctionRegistry>,
    pub(crate) refused: Arc<RefusedFunction>,
}

impl TableFunctionRegistry for BuiltinTableFunctions {
    fn lookup(&self, name: &str, profile: SparkProfile) -> TableFunctionLookup {
        self.inner.lookup(name, profile)
    }

    fn version(&self) -> u64 {
        self.inner.version()
    }

    fn python_udtf(&self, name: &str) -> Option<krishiv_plan::udtf::ResolvedUdtf> {
        if self.inner.python_udtf(name).is_some() {
            self.refused.record(|| name.to_owned());
        }
        None
    }
}

/// `inner`, limited to built-in functions when `refused` is there to note the others.
pub(crate) fn functions(
    refused: Option<&Arc<RefusedFunction>>,
    inner: Arc<dyn FunctionRegistry>,
) -> Arc<dyn FunctionRegistry> {
    match refused {
        Some(refused) => Arc::new(BuiltinFunctions {
            inner,
            refused: Arc::clone(refused),
        }),
        None => inner,
    }
}

/// `inner`, limited to built-in table functions when `refused` is there to note the others.
pub(crate) fn table_functions(
    refused: Option<&Arc<RefusedFunction>>,
    inner: Arc<dyn TableFunctionRegistry>,
) -> Arc<dyn TableFunctionRegistry> {
    match refused {
        Some(refused) => Arc::new(BuiltinTableFunctions {
            inner,
            refused: Arc::clone(refused),
        }),
        None => inner,
    }
}

/// The last part of `refused` as the caller wrote it in `plan`, or `None` when the caller wrote no such call.
///
/// `plan` is the statement before views expand, so a name found here is one the caller already knows.
pub(crate) fn calls(plan: &Arc<LogicalPlan>, refused: &str) -> Option<String> {
    let wanted = refused.rsplit('.').next().unwrap_or(refused);
    let mut plans = vec![plan];
    let mut exprs: Vec<&Arc<Expr>> = Vec::new();
    while let Some(p) = plans.pop() {
        if let PlanNode::TableFunction { name, .. } = &p.node {
            let last = name
                .split(krishiv_plan::TABLE_FUNCTION_NAME_SEP)
                .next_back();
            if let Some(last) = last.filter(|last| last.eq_ignore_ascii_case(wanted)) {
                return Some(last.to_owned());
            }
        }
        p.for_each_expr(&mut |e| exprs.push(e));
        p.for_each_child(&mut |c| plans.push(c));
        while let Some(e) = exprs.pop() {
            match &e.node {
                ExprNode::Function(call) if call.name.eq_ignore_ascii_case(wanted) => {
                    return Some(call.name.clone());
                }
                ExprNode::Subquery { plan, .. } => plans.push(plan),
                _ => {}
            }
            e.for_each_child(&mut |c| exprs.push(c));
        }
    }
    None
}
