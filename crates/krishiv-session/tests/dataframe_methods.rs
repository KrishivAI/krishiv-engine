// SPDX-License-Identifier: Apache-2.0
//! PySpark-named conveniences of the Rust DataFrame API (IE-4b): each is compared with the SQL
//! that says the same, values and column names.
#![cfg(test)]

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_session::functions::{col, lit, sum, when};
use krishiv_session::{DataFrame, Session, WindowSpec};

const ROWS: &str = "SELECT * FROM VALUES \
    (1, 'Alice', 2.0D, array(10, 20)), (2, 'bob', double('NaN'), array(30, 40)), \
    (2, 'bob', double('NaN'), array(30, 40)), (3, CAST(NULL AS STRING), 4.0D, array(50, 60)) \
    AS t(id, name, x, l)";

fn session() -> Session {
    let s = Session::new().unwrap();
    let df = block_on(s.sql(ROWS)).unwrap();
    block_on(df.create_or_replace_temp_view("t")).unwrap();
    s
}

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            let row: Vec<String> = b
                .schema()
                .fields()
                .iter()
                .zip(b.columns())
                .map(|(f, c)| {
                    let v = arrow_cast::display::array_value_to_string(c, i).unwrap();
                    let v = if c.is_null(i) { "NULL".to_owned() } else { v };
                    format!("{}={v}", f.name())
                })
                .collect();
            out.push(row.join(", "));
        }
    }
    out.sort();
    out
}

#[track_caller]
fn same(df: &DataFrame, sql: &str) {
    let expected = block_on(block_on(df.spark_session().sql(sql)).unwrap().collect()).unwrap();
    let actual = block_on(df.collect()).unwrap();
    assert_eq!(rows(&actual), rows(&expected), "{sql}");
}

#[test]
fn column_predicates_match_sql() {
    let t = session().table("t");
    let pick = |c: krishiv_session::Column| t.select([c.alias("r")]);
    same(
        &pick(col("name").contains(lit("o"))),
        "SELECT contains(name, 'o') AS r FROM t",
    );
    same(
        &pick(col("name").startswith(lit("A"))),
        "SELECT startswith(name, 'A') AS r FROM t",
    );
    same(
        &pick(col("name").endswith(lit("b"))),
        "SELECT endswith(name, 'b') AS r FROM t",
    );
    same(
        &pick(col("name").ilike("%ICE")),
        "SELECT name ILIKE '%ICE' AS r FROM t",
    );
    same(
        &pick(col("name").rlike("^b")),
        "SELECT name RLIKE '^b' AS r FROM t",
    );
    same(
        &pick(col("name").substr(lit(1), lit(2))),
        "SELECT substr(name, 1, 2) AS r FROM t",
    );
    same(&pick(col("x").is_nan()), "SELECT isnan(x) AS r FROM t");
    same(&pick(col("l").get_item(lit(1))), "SELECT l[1] AS r FROM t");
    same(
        &pick(col("id").astype(krishiv_types::DataType::Long)),
        "SELECT CAST(id AS BIGINT) AS r FROM t",
    );
    same(&t.select([col("id").name("k")]), "SELECT id AS k FROM t");
}

#[test]
fn bitwise_operators_do_what_sql_does() {
    let s = session();
    let t = s.table("t");
    for (column, op) in [
        (col("id").bitwise_and(lit(1)), "&"),
        (col("id").bitwise_or(lit(1)), "|"),
        (col("id").bitwise_xor(lit(1)), "^"),
    ] {
        let api = block_on(t.select([column.alias("r")]).collect());
        let sql = block_on(async {
            s.sql(&format!("SELECT id {op} 1 AS r FROM t"))
                .await?
                .collect()
                .await
        });
        let (api, sql) = (api.unwrap(), sql.unwrap());
        assert_eq!(rows(&api), rows(&sql), "{op}");
        assert!(!rows(&api).is_empty(), "{op}");
    }
}

#[test]
fn null_ordering_aliases() {
    assert_eq!(col("a").asc_nulls_first(), col("a").asc());
    assert_eq!(col("a").desc_nulls_last(), col("a").desc());
}

#[test]
fn drop_and_rename() {
    let t = session().table("t");
    same(&t.drop(["l", "x", "absent"]), "SELECT id, name FROM t");
    same(
        &t.with_column_renamed("id", "k").drop(["l", "x"]),
        "SELECT id AS k, name FROM t",
    );
    same(
        &t.with_columns_renamed([("id", "a"), ("name", "b"), ("absent", "c")])
            .drop(["l", "x"]),
        "SELECT id AS a, name AS b FROM t",
    );
    same(
        &t.with_columns([("a", col("id") + 1), ("b", col("id") + 2)])
            .drop(["l", "x"]),
        "SELECT id, name, id + 1 AS a, id + 2 AS b FROM t",
    );
}

#[test]
fn na_operations() {
    let t = session().table("t").drop(["l"]);
    let none: [&str; 0] = [];
    same(
        &t.dropna(none, None),
        "SELECT id, name, x FROM t WHERE name IS NOT NULL AND NOT isnan(x)",
    );
    same(
        &t.dropna(["name"], Some(1)),
        "SELECT id, name, x FROM t WHERE name IS NOT NULL",
    );
    same(
        &t.fillna(lit("?"), ["name"]),
        "SELECT id, coalesce(name, '?') AS name, x FROM t",
    );
    same(
        &t.replace([(lit("bob"), lit("Bob"))], ["name"]),
        "SELECT id, if(name = 'bob', 'Bob', name) AS name, x FROM t",
    );
}

#[test]
fn duplicates_and_unions() {
    let t = session().table("t").drop(["l", "x"]);
    let none: [&str; 0] = [];
    same(&t.drop_duplicates(none), "SELECT DISTINCT id, name FROM t");
    same(
        &t.drop_duplicates(["id"]),
        "SELECT DISTINCT id, name FROM t",
    );
    same(
        &t.union_all(&t),
        "SELECT id, name FROM t UNION ALL SELECT id, name FROM t",
    );
    same(
        &t.transform(|df| df.filter(col("id").gt(lit(2)))),
        "SELECT id, name FROM t WHERE id > 2",
    );
}

#[test]
fn melt_is_unpivot() {
    let t = session().table("t");
    same(
        &t.melt([col("name")], [("id".to_owned(), col("id"))], "k", "v"),
        "SELECT name, 'id' AS k, id AS v FROM t",
    );
}

#[test]
fn schema_actions() {
    let t = session().table("t").select([col("id"), col("name")]);
    assert_eq!(block_on(t.columns()).unwrap(), ["id", "name"]);
    let expected = [
        ("id".to_owned(), "int".to_owned()),
        ("name".to_owned(), "string".to_owned()),
    ];
    assert_eq!(block_on(t.dtypes()).unwrap(), expected);
    assert!(block_on(t.select([col("nope")]).columns()).is_err());
    assert!(block_on(t.select([col("nope")]).dtypes()).is_err());
}

#[test]
fn row_actions() {
    let t = session()
        .table("t")
        .select([col("id")])
        .order_by([col("id")]);
    let count = |b: &[RecordBatch]| b.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(count(&block_on(t.take(3)).unwrap()), 3);
    assert_eq!(rows(&block_on(t.head(1)).unwrap()), ["id=1"]);
    assert_eq!(rows(&[block_on(t.first()).unwrap().unwrap()]), ["id=1"]);
    assert_eq!(rows(&block_on(t.tail(1)).unwrap()), ["id=3"]);
    assert!(!block_on(t.is_empty()).unwrap());
    let none = t.filter(col("id").gt(lit(99)));
    assert!(block_on(none.first()).unwrap().is_none());
    assert!(block_on(none.is_empty()).unwrap());
}

#[test]
fn grouped_shortcuts() {
    let t = session().table("t").select([col("id"), col("name")]);
    let g = t.group_by(["name"]);
    same(
        &g.count(),
        "SELECT name, count(*) AS count FROM t GROUP BY name",
    );
    same(
        &block_on(g.sum(["id"])).unwrap(),
        "SELECT name, sum(id) FROM t GROUP BY name",
    );
    same(
        &block_on(g.avg(["id"])).unwrap(),
        "SELECT name, avg(id) FROM t GROUP BY name",
    );
    same(
        &block_on(g.mean(["id"])).unwrap(),
        "SELECT name, avg(id) FROM t GROUP BY name",
    );
    same(
        &block_on(g.min(["id"])).unwrap(),
        "SELECT name, min(id) FROM t GROUP BY name",
    );
    same(
        &block_on(g.max(["id"])).unwrap(),
        "SELECT name, max(id) FROM t GROUP BY name",
    );
}

#[test]
fn window_bounds() {
    let t = session().table("t").select([col("id")]);
    let w = WindowSpec::new()
        .order_by(["id"])
        .rows_between(WindowSpec::unbounded_preceding(), WindowSpec::current_row());
    same(
        &t.select([col("id"), sum(col("id")).over(w).alias("s")]),
        "SELECT id, sum(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM t",
    );
    assert_eq!(WindowSpec::unbounded_following(), i64::MAX);
}

#[test]
fn reader_shortcuts() {
    let dir = tempfile::tempdir().unwrap();
    let write = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_owned()
    };
    let s = session();
    let csv = s
        .read()
        .options([("header", "true"), ("sep", ";")])
        .csv([write("t.csv", "a;b\nx;y\n")]);
    same(&csv, "SELECT 'x' AS a, 'y' AS b");
    let json = s.read().json([write("t.json", "{\"a\":\"x\"}\n")]);
    same(&json, "SELECT 'x' AS a");
    let text = s.read().text([write("t.txt", "hello\n")]);
    same(&text, "SELECT 'hello' AS value");
    same(&s.read().table("t").select([col("id")]), "SELECT id FROM t");
}

#[test]
fn when_otherwise_is_case_when() {
    let s = session();
    let size = when(col("id").gt(lit(2)), lit("big"))
        .when(col("id").gt(lit(1)), lit("mid"))
        .unwrap()
        .otherwise(lit("small"))
        .unwrap();
    let open = when(col("id").gt(lit(2)), lit("big"));
    let df = s
        .table("t")
        .select([size.alias("size"), open.alias("open")]);
    let sql = block_on(s.sql(
        "SELECT CASE WHEN id > 2 THEN 'big' WHEN id > 1 THEN 'mid' ELSE 'small' END AS size, \
         CASE WHEN id > 2 THEN 'big' END AS open FROM t",
    ))
    .unwrap();
    assert_eq!(
        rows(&block_on(df.collect()).unwrap()),
        rows(&block_on(sql.collect()).unwrap())
    );
}

#[test]
fn when_and_otherwise_refuse_a_column_that_is_not_an_open_case() {
    let closed = when(lit(true), lit(1)).otherwise(lit(2)).unwrap();
    for refused in [
        col("id").when(lit(true), lit(1)),
        col("id").otherwise(lit(1)),
        closed.clone().when(lit(true), lit(3)),
        closed.otherwise(lit(3)),
    ] {
        let text = refused.unwrap_err().to_string();
        assert!(text.contains("INVALID_PARAMETER_VALUE"), "{text}");
    }
}

#[test]
fn schema_tree_string_is_print_schema() {
    let s = session();
    let df = block_on(s.sql(
        "SELECT named_struct('a', 1, 'b', array('x')) AS s, map('k', CAST(1.5 AS DECIMAL(4,1))) AS m, \
         CAST(NULL AS DATE) AS d",
    ))
    .unwrap();
    assert_eq!(
        block_on(df.schema_tree_string()).unwrap(),
        "root\n\
         \x20|-- s: struct (nullable = false)\n\
         \x20|    |-- a: integer (nullable = false)\n\
         \x20|    |-- b: array (nullable = false)\n\
         \x20|    |    |-- element: string (containsNull = false)\n\
         \x20|-- m: map (nullable = false)\n\
         \x20|    |-- key: string\n\
         \x20|    |-- value: decimal(4,1) (valueContainsNull = false)\n\
         \x20|-- d: date (nullable = true)\n"
    );
    block_on(df.print_schema()).unwrap();
    assert!(block_on(s.table("missing").schema_tree_string()).is_err());
}

#[test]
fn show_string_lays_out_rows_as_spark() {
    let s = krishiv_session::Session::new().unwrap();
    let show = |sql: &str, n: usize, truncate: usize, vertical: bool| {
        let df = futures::executor::block_on(s.sql(sql)).unwrap();
        futures::executor::block_on(df.show_string(n, truncate, vertical)).unwrap()
    };
    let two = "SELECT * FROM VALUES (1, 'abcdef'), (22, NULL) t(id, name)";
    assert_eq!(
        show(two, 20, 20, false),
        "+---+------+\n| id|  name|\n+---+------+\n|  1|abcdef|\n| 22|  NULL|\n+---+------+\n"
    );
    assert_eq!(
        show(two, 1, 4, false),
        "+---+----+\n| id|name|\n+---+----+\n|  1|a...|\n+---+----+\nonly showing top 1 row"
    );
    assert_eq!(
        show("SELECT 1 AS id, 'x' AS v", 20, 20, true),
        "-RECORD 0--\n id  | 1   \n v   | x   \n"
    );
    assert_eq!(
        show("SELECT array(1, NULL) AS a", 20, 0, false),
        "+---------+\n|a        |\n+---------+\n|[1, NULL]|\n+---------+\n"
    );
}

#[test]
fn cov_and_corr_read_null_as_zero() {
    let s = session();
    let df = block_on(s.sql(
        "SELECT * FROM VALUES (1, 2), (CAST(NULL AS INT), 3), (3, 7), (4, CAST(NULL AS INT)) t(a, b)",
    ))
    .unwrap();
    let cov = block_on(df.cov("a", "b")).unwrap();
    assert!((cov + 1.0 / 3.0).abs() < 1e-12, "{cov}");
    let corr = block_on(df.corr("a", "a")).unwrap();
    assert!((corr - 1.0).abs() < 1e-12, "{corr}");
    assert!(block_on(df.cov("a", "nope")).is_err());

    let one = block_on(s.sql("SELECT 1 AS a, 2 AS b")).unwrap();
    assert!(block_on(one.cov("a", "b")).unwrap().abs() < f64::EPSILON);
    assert!(block_on(one.corr("a", "b")).unwrap().is_nan());
}

#[test]
fn sample_by_keeps_the_listed_strata() {
    let t = session().table("t");
    let all = t.sample_by(&col("id"), [(lit(2), 1.0)], Some(7)).unwrap();
    same(&all, "SELECT * FROM t WHERE id = 2");
    let last = t
        .sample_by(
            &col("id"),
            [(lit(2), 1.0), (lit(1), 1.0), (lit(2), 0.0)],
            None,
        )
        .unwrap();
    same(&last, "SELECT * FROM t WHERE id = 1");
    let none = t.sample_by(&col("id"), Vec::new(), None).unwrap();
    same(&none, "SELECT * FROM t WHERE false");
    let e = t.sample_by(&col("id"), [(lit(2), 1.5)], None).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INVALID_SAMPLE_FRACTION");
}

#[test]
fn describe_and_summary_print_the_statistics_as_text() {
    let t = session().table("t");
    let d = block_on(t.describe(&["id", "name"])).unwrap();
    assert_eq!(
        rows(&block_on(d.collect()).unwrap()),
        [
            "summary=count, id=4, name=3",
            "summary=max, id=3, name=bob",
            "summary=mean, id=2.0, name=NULL",
            "summary=min, id=1, name=Alice",
            "summary=stddev, id=0.816496580927726, name=NULL",
        ]
    );
    let s = block_on(t.summary(&["count", "25%", "approx_count_distinct"])).unwrap();
    assert_eq!(
        rows(&block_on(s.collect()).unwrap()),
        [
            "summary=25%, id=1, name=NULL, x=2.0",
            "summary=approx_count_distinct, id=3, name=2, x=3",
            "summary=count, id=4, name=3, x=4",
        ]
    );
    assert!(block_on(t.summary(&["bogus"])).is_err());
    assert!(block_on(t.summary(&["150%"])).is_err());
    assert!(block_on(t.summary(&["count", "count"])).is_err());
    assert!(block_on(t.describe(&["nope"])).is_err());
}

#[test]
fn crosstab_counts_the_pairs_with_nulls_as_text() {
    let t = session().table("t");
    let c = block_on(t.crosstab("id", "name")).unwrap();
    assert_eq!(
        rows(&block_on(c.collect()).unwrap()),
        [
            "id_name=1, Alice=1, bob=0, null=0",
            "id_name=2, Alice=0, bob=2, null=0",
            "id_name=3, Alice=0, bob=0, null=1",
        ]
    );
    assert!(block_on(t.crosstab("nope", "name")).is_err());
}

#[test]
fn grouped_numeric_aggregates_refuse_what_is_not_numeric() {
    let t = session().table("t");
    let g = t.group_by(["id"]);
    let e = block_on(g.max(["name"])).unwrap_err();
    assert_eq!(e.error_class().name(), "_LEGACY_ERROR_TEMP_1323");
    assert!(block_on(g.sum(["x"])).is_ok());
    // No columns: every numeric one (the grouping key and `x`; not `name` or the array `l`).
    let all = block_on(block_on(g.sum(Vec::<&str>::new())).unwrap().schema()).unwrap();
    let names: Vec<&str> = all.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "sum(id)", "sum(x)"]);
    // A missing name is refused in order, before a later non-numeric one (Spark resolves in order).
    let e = block_on(g.sum(["nope", "name"])).unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    let e = block_on(g.sum(["nope"])).unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
}

#[test]
fn a_missing_grouped_aggregate_column_proposes_the_closest_five() {
    let s = session();
    let wide = block_on(
        s.sql("SELECT 1 AS keycol, 1 AS c1, 2 AS c2, 3 AS c3, 4 AS c4, 5 AS c5, 6 AS name"),
    )
    .unwrap();
    let e = block_on(wide.group_by(["keycol"]).sum(["nme"])).unwrap_err();
    assert_eq!(e.error_class().name(), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    let text = e.to_string();
    // More than five columns: the closest first (`name`), at most five, not the first five in schema order.
    assert!(text.contains("[`name`, "), "{text}");
    assert!(!text.contains("`c5`"), "{text}");
}

#[test]
fn a_watermark_over_a_table_changes_nothing() {
    use krishiv_common::error::ErrorClass;

    let t = session().table("t").drop(["l", "x"]);
    // Spark drops the node over a batch input before it looks at the column.
    for column in ["id", "`name`", "nope"] {
        same(
            &t.with_watermark(column, "10 minutes").unwrap(),
            "SELECT id, name FROM t",
        );
    }
    // The delay is read by the call itself, before the column.
    for (column, delay, class) in [
        ("`id", "soon", ErrorClass::CannotParseInterval),
        ("id", "-1 second", ErrorClass::KrishivWatermarkDelayNegative),
        ("`id", "1 second", ErrorClass::InvalidAttributeNameSyntax),
    ] {
        let error = t.with_watermark(column, delay).err().unwrap();
        assert_eq!(error.error_class(), class, "{column}, {delay}");
    }
}
