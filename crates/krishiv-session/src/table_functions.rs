// SPDX-License-Identifier: Apache-2.0
//! [`Session::table_function`]: a table-valued function called with columns (PySpark's
//! `spark.tvf`), built as the SQL front end lowers `FROM f(..)`.

use std::sync::Arc;

use krishiv_common::error::WrongNumArgsWithoutSuggestion;
use krishiv_plan::{Expr, GeneratorKind, LogicalPlan, PlanNode};

use crate::column::Column;
use crate::dataframe::DataFrame;
use crate::session::Session;

impl Session {
    /// The rows of the table-valued function `name` called with `args`, as SQL's
    /// `SELECT * FROM name(args)` (PySpark's `spark.tvf`): the generators (`explode`, `inline`,
    /// `variant_explode`, `stack`, ...), `json_tuple`, `sql_keywords` and the other table
    /// functions of the session. The arguments see no table; in a lateral join they read the
    /// other side through `Column::outer`.
    ///
    /// A wrong call (an unknown function, a wrong number of arguments) fails at the first action.
    ///
    /// ```
    /// # use krishiv_session::functions::expr;
    /// # let session = krishiv_session::Session::new()?;
    /// let df = session.table_function("explode", [expr("array(1, 2)")?]);
    /// let rows = futures::executor::block_on(df.collect())?;
    /// assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    #[must_use]
    pub fn table_function(
        &self,
        name: &str,
        args: impl IntoIterator<Item = impl Into<Column>>,
    ) -> DataFrame {
        let mut args: Vec<Expr> = args.into_iter().map(|c| c.into().expr).collect();
        let lower = name.to_ascii_lowercase();
        let one_row = || Arc::new(LogicalPlan::new(PlanNode::OneRowRelation));
        let wrong_count = |expected: &str, actual: usize| {
            DataFrame::invalid(
                self.clone(),
                one_row(),
                WrongNumArgsWithoutSuggestion {
                    function_name: format!("`{name}`"),
                    expected_num: expected.to_owned(),
                    actual_num: actual.to_string(),
                    docroot: "https://spark.apache.org/docs/latest".to_owned(),
                }
                .into(),
            )
        };
        let (kind, outer, arg) = if lower == "stack" {
            if args.len() < 2 {
                return wrong_count("> 1", args.len());
            }
            // The analyzer turns the call into the array of structs `inline` reads.
            (GeneratorKind::Inline, false, Expr::function("stack", args))
        } else if let Some((kind, outer)) = GeneratorKind::of_name(&lower) {
            let count = args.len();
            match args.pop() {
                Some(arg) if count == 1 => (kind, outer, arg),
                _ => return wrong_count("1", count),
            }
        } else {
            let node = PlanNode::TableFunction {
                name: name.to_owned(),
                args: args.into_iter().map(Arc::new).collect(),
            };
            return DataFrame::new(self.clone(), Arc::new(LogicalPlan::new(node)));
        };
        let node = PlanNode::Generate {
            input: one_row(),
            kind,
            outer,
            arg: Arc::new(arg),
            output: Vec::new(),
            names: Vec::new(),
            qualifier: None,
        };
        DataFrame::new(self.clone(), Arc::new(LogicalPlan::new(node)))
    }
}
