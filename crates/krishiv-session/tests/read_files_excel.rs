// SPDX-License-Identifier: Apache-2.0
//! `read_files(path, format => 'excel')` reads what `spark.read.format("excel")` reads.

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;

fn run(s: &Session, text: &str) -> Result<i64, KrishivError> {
    let batches = block_on(async { s.sql(text).await?.collect().await })?;
    Ok(batches
        .first()
        .filter(|b| b.num_columns() > 0 && b.num_rows() > 0)
        .and_then(|b| b.column(0).as_primitive_opt::<Int64Type>())
        .map_or(0, |a| a.value(0)))
}

#[test]
fn read_files_reads_an_excel_workbook_in_queries_and_views() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("book");
    let out = out.to_str().unwrap();
    let s = Session::builder().build().unwrap();
    let df = block_on(s.sql("SELECT id FROM range(5)")).unwrap();
    block_on(
        df.write()
            .format("excel")
            .option("headerRows", "1")
            .save(out),
    )
    .unwrap();

    let call = format!("read_files('{out}', format => 'excel', headerRows => 1)");
    for name in [call.clone(), format!("system.builtin.{call}")] {
        assert_eq!(run(&s, &format!("SELECT count(*) FROM {name}")).unwrap(), 5);
    }
    let subquery = format!("SELECT (SELECT count(*) FROM {call})");
    assert_eq!(run(&s, &subquery).unwrap(), 5);
    let cte = format!("WITH t AS (SELECT * FROM {call}) SELECT count(*) FROM t");
    assert_eq!(run(&s, &cte).unwrap(), 5);
    // The SQL relation Spark Connect's `spark.sql(..)` sends back as a root relation.
    #[cfg(feature = "unstable-ir")]
    {
        use krishiv_plan::{LogicalPlan, Plan, PlanNode, SqlArgs};
        let plan = Plan::try_new(LogicalPlan::new(PlanNode::Sql {
            query: format!("SELECT * FROM {call}"),
            args: SqlArgs::None,
        }))
        .unwrap();
        let batches = block_on(s.from_plan(&plan).collect()).unwrap();
        let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, 5);
        let plan = Plan::try_new(LogicalPlan::new(PlanNode::Sql {
            query: format!("SELECT * FROM {call} WHERE id < ?"),
            args: SqlArgs::Positional(vec![std::sync::Arc::new(krishiv_plan::Expr::new(
                krishiv_plan::ExprNode::Literal(krishiv_plan::Literal::Integer(3)),
            ))]),
        }))
        .unwrap();
        let batches = block_on(s.from_plan(&plan).collect()).unwrap();
        let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, 3);
        let limit = std::sync::Arc::new(krishiv_plan::Expr::new(krishiv_plan::ExprNode::Literal(
            krishiv_plan::Literal::Integer(2),
        )));
        let plan = Plan::try_new(LogicalPlan::new(PlanNode::Sql {
            query: format!("SELECT * FROM {call} WHERE id < :limit_id"),
            args: SqlArgs::Named([("limit_id".to_owned(), limit)].into_iter().collect()),
        }))
        .unwrap();
        let batches = block_on(s.from_plan(&plan).collect()).unwrap();
        let rows: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(rows, 2);
    }
    for view in ["TEMPORARY VIEW tv", "VIEW pv"] {
        run(&s, &format!("CREATE {view} AS SELECT * FROM {call}")).unwrap();
        let name = view.rsplit(' ').next().unwrap();
        assert_eq!(run(&s, &format!("SELECT count(*) FROM {name}")).unwrap(), 5);
    }
}

#[test]
fn read_files_refuses_what_it_does_not_read() {
    let s = Session::builder().build().unwrap();
    let unsupported = ErrorClass::KrishivUnsupportedFeature;
    for (args, class) in [
        ("'x.xlsx'", unsupported),
        ("'x.csv', format => 'csv'", unsupported),
        ("format => 'excel'", unsupported),
        ("'x.xlsx', 'y.xlsx', format => 'excel'", unsupported),
        ("1, format => 'excel'", unsupported),
        (
            "'x.xlsx', format => 'excel', headerRows => 1 + 1",
            unsupported,
        ),
        (
            "'x.xlsx', format => 'excel', FORMAT => 'excel'",
            ErrorClass::DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference,
        ),
        (
            "format => 'excel', 'x.xlsx'",
            ErrorClass::UnexpectedPositionalArgument,
        ),
    ] {
        let e = run(&s, &format!("SELECT * FROM read_files({args})")).unwrap_err();
        assert_eq!(e.error_class(), class, "{args}: {e}");
    }
}
