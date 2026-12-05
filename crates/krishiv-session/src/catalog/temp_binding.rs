// SPDX-License-Identifier: Apache-2.0
//! What `CREATE TEMPORARY VIEW` binds when it runs, as Spark does: a bare table name of its text
//! that was no temporary object then never becomes one, and names resolve in the catalog, database
//! and SQL path of the creation.

use super::*;
use krishiv_plan::{Expr, ExprNode};

/// The binding of a SQL temporary view ([`TempTable::View::binding`]).
#[derive(Debug)]
pub(crate) struct ViewBinding {
    /// The current catalog at creation.
    catalog: String,
    /// The current namespace at creation.
    pub(super) namespace: String,
    /// The SQL path `SET PATH` had stored at creation; `None` under the default path.
    pub(super) path: Option<Vec<Vec<String>>>,
    /// The bare names of the text that named a temporary table or view, in lower case. Such a name
    /// is looked up again at each read, and falls back to a table when the object is gone.
    temps: BTreeSet<String>,
    /// The temporary functions the text called, in lower case. Such a call is looked up by name
    /// at each read; no other call of the text reaches a temporary function.
    pub(super) functions: BTreeSet<String>,
}

impl ViewBinding {
    /// The binding of a view over the unresolved `plan`, created in the session of `catalog` now.
    pub(crate) fn capture(
        catalog: &SessionCatalog,
        plan: &Arc<LogicalPlan>,
        case_sensitive: bool,
        functions: BTreeSet<String>,
    ) -> Arc<Self> {
        let (current, namespace) = catalog.position_pair();
        let mut temps = BTreeSet::new();
        collect(catalog, plan, case_sensitive, &mut temps);
        Arc::new(Self {
            catalog: current,
            namespace,
            path: catalog.stored_path().map(|_| catalog.sql_path("")),
            temps,
            functions,
        })
    }

    /// Whether a read of the bare name `name` in the view's text still reads the temporary object.
    pub(super) fn reads_temp(
        &self,
        catalog: &SessionCatalog,
        name: &str,
        case_sensitive: bool,
    ) -> bool {
        self.temps.contains(&name.to_lowercase()) && catalog.exists(name, case_sensitive)
    }

    /// The declared catalog the view was created in, if it was neither `spark_catalog` nor `system`.
    pub(super) fn declared_catalog(&self) -> Option<&str> {
        (!self.catalog.eq_ignore_ascii_case(CATALOG) && !crate::system::is_system(&self.catalog))
            .then_some(self.catalog.as_str())
    }
}

/// Adds the bare names `plan` reads, in subquery expressions too, that name a temporary object.
fn collect(
    catalog: &SessionCatalog,
    plan: &Arc<LogicalPlan>,
    case_sensitive: bool,
    temps: &mut BTreeSet<String>,
) {
    if let PlanNode::Read(ReadSource::Table { name, .. }) = &plan.node
        && let [bare] = name.as_slice()
        && catalog.exists(bare, case_sensitive)
    {
        temps.insert(bare.to_lowercase());
    }
    plan.for_each_child(&mut |child| collect(catalog, child, case_sensitive, temps));
    plan.for_each_expr(&mut |expr| collect_expr(catalog, expr, case_sensitive, temps));
}

fn collect_expr(
    catalog: &SessionCatalog,
    expr: &Arc<Expr>,
    case_sensitive: bool,
    temps: &mut BTreeSet<String>,
) {
    expr.for_each_child(&mut |child| collect_expr(catalog, child, case_sensitive, temps));
    if let ExprNode::Subquery { plan, .. } = &expr.node {
        collect(catalog, plan, case_sensitive, temps);
    }
}
