// SPDX-License-Identifier: Apache-2.0
//! The graph and its SQL definitions. Expected errors are Spark 4.2.0's, recorded in
//! `tests/spark-golden/pipelines/spark-4.2.0-wire.txt`.

use krishiv_sql::ParserOptions;

use super::*;

fn scope() -> NameScope {
    NameScope {
        catalog: "spark_catalog".to_owned(),
        database: "default".to_owned(),
    }
}

fn graph() -> PipelineGraphBuilder {
    PipelineGraphBuilder::new(scope(), BTreeMap::new())
}

/// Registers `text` with the Spark 4.3 grammar, the first with `AUTO CDC`.
fn register(text: &str) -> (PipelineGraphBuilder, Result<(), KrishivError>) {
    let mut builder = graph();
    let options = ParserOptions {
        spark_4_3_grammar: true,
        ..ParserOptions::default()
    };
    let result = register_sql(&mut builder, "f.sql", text, &options);
    (builder, result)
}

fn registered(text: &str) -> RegisteredGraph {
    let (builder, result) = register(text);
    result.unwrap();
    builder.finish().unwrap()
}

fn refusal(text: &str) -> KrishivError {
    register(text).1.unwrap_err()
}

fn sql(flow: &GraphFlow) -> &str {
    match &flow.query {
        FlowQuery::Sql(text) => text,
        FlowQuery::Connect { .. } | FlowQuery::AutoCdc(_) => panic!("not SQL"),
    }
}

#[test]
fn names_take_missing_parts_from_the_scope() {
    let name = |parts: &[&str]| {
        GraphName::qualified(parts.iter().map(|p| (*p).to_owned()).collect(), &scope())
    };
    assert_eq!(
        name(&["t"]).unwrap().parts(),
        ["spark_catalog", "default", "t"]
    );
    assert_eq!(
        name(&["d", "t"]).unwrap().parts(),
        ["spark_catalog", "d", "t"]
    );
    assert_eq!(name(&["c", "d", "t"]).unwrap().parts(), ["c", "d", "t"]);
    assert!(name(&["a", "c", "d", "t"]).is_err());
    assert!(name(&[]).is_err());
}

#[test]
fn a_clients_name_is_parsed_into_parts() {
    let parser = ParserOptions::default();
    assert_eq!(parse_name("`a b`.c", &parser).unwrap(), ["a b", "c"]);
    let empty = parse_name("", &parser).unwrap_err();
    assert_eq!(empty.error_class().name(), "PARSE_EMPTY_STATEMENT");
}

#[test]
fn a_schema_in_ddl_is_a_list_of_columns() {
    let parser = ParserOptions::default();
    let schema = parse_schema("id BIGINT NOT NULL, `a b` STRING", &parser).unwrap();
    let columns: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name(), f.data_type().simple_string(), f.nullable()))
        .collect();
    assert_eq!(
        columns,
        [
            ("id", "bigint".to_owned(), false),
            ("a b", "string".to_owned(), true)
        ]
    );
    let refused = parse_schema("id BIGINT,", &parser).unwrap_err();
    assert_eq!(refused.error_class().name(), "PARSE_SYNTAX_ERROR");
}

/// A graph with the temporary view `v`, the persisted view `p` and the sink `s`.
fn graph_with_outputs() -> PipelineGraphBuilder {
    let (mut builder, result) =
        register("CREATE TEMPORARY VIEW v AS SELECT 1; CREATE VIEW p AS SELECT 1");
    result.unwrap();
    builder.add_sink(GraphSink {
        name: GraphName::unqualified(vec!["s".to_owned()]),
        format: "memory".to_owned(),
        options: BTreeMap::new(),
        location: SourceLocation::default(),
    });
    builder
}

#[test]
fn a_flow_and_its_target_are_named_by_what_the_target_is() {
    let builder = graph_with_outputs();
    let names = |flow: &str, target: &str| {
        let (flow, target) = builder
            .flow_names(flow, target, &ParserOptions::default())
            .unwrap();
        (flow.parts().join("."), target.parts().join("."))
    };
    let pair = |flow: &str, target: &str| (flow.to_owned(), target.to_owned());
    // Datasets of the catalog: both names are completed from the scope.
    assert_eq!(
        names("t", "t"),
        pair("spark_catalog.default.t", "spark_catalog.default.t")
    );
    assert_eq!(
        names("f", "d.t"),
        pair("spark_catalog.default.f", "spark_catalog.d.t")
    );
    // The implicit flow of a dataset may be qualified, as the dataset is.
    assert_eq!(
        names("d.t", "d.t"),
        pair("spark_catalog.d.t", "spark_catalog.d.t")
    );
    assert_eq!(
        names("p", "p"),
        pair("spark_catalog.default.p", "spark_catalog.default.p")
    );
    // A temporary view's implicit flow and every flow into a sink stay as written.
    assert_eq!(names("v", "v"), pair("v", "v"));
    assert_eq!(names("s", "s"), pair("s", "s"));
    assert_eq!(names("f", "s"), pair("f", "s"));
    // Only the implicit flow of a temporary view does.
    assert_eq!(
        names("f", "v"),
        pair("spark_catalog.default.f", "spark_catalog.default.v")
    );
}

#[test]
fn a_flow_with_a_name_of_its_own_has_one_part() {
    let refused = |flow: &str, target: &str| {
        graph_with_outputs()
            .flow_names(flow, target, &ParserOptions::default())
            .unwrap_err()
            .error_class()
            .name()
            .to_owned()
    };
    assert_eq!(refused("d.f", "t"), "MULTIPART_FLOW_NAME_NOT_SUPPORTED");
    assert_eq!(refused("d.f", "s"), "MULTIPART_FLOW_NAME_NOT_SUPPORTED");
    assert_eq!(refused("", "t"), "PARSE_EMPTY_STATEMENT");
    assert_eq!(refused("f", ""), "PARSE_EMPTY_STATEMENT");
}

#[test]
fn an_empty_graph_does_not_run() {
    assert_eq!(
        graph().finish().unwrap_err().error_class().name(),
        "RUN_EMPTY_PIPELINE"
    );
    let (builder, result) = register(" -- nothing\n;/* here */;");
    result.unwrap();
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "RUN_EMPTY_PIPELINE"
    );
}

#[test]
fn duplicates_fail_at_the_start_not_at_definition() {
    let (builder, result) =
        register("CREATE MATERIALIZED VIEW a AS SELECT 1; CREATE MATERIALIZED VIEW a AS SELECT 2");
    result.unwrap();
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "PIPELINE_DUPLICATE_IDENTIFIERS.OUTPUT"
    );

    let (builder, result) = register(
        "CREATE STREAMING TABLE t; \
         CREATE FLOW f AS INSERT INTO t BY NAME SELECT * FROM STREAM a; \
         CREATE FLOW f AS INSERT INTO t BY NAME SELECT * FROM STREAM b",
    );
    result.unwrap();
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "PIPELINE_DUPLICATE_IDENTIFIERS.FLOW"
    );
}

#[test]
fn flows_that_resolution_gives_one_name_are_refused() {
    let (builder, result) = register(
        "CREATE STREAMING TABLE events AS SELECT * FROM STREAM a; \
         CREATE FLOW EVENTS AS INSERT INTO EVENTS BY NAME SELECT * FROM STREAM b",
    );
    result.unwrap();
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "PIPELINE_DUPLICATE_IDENTIFIERS.FLOW"
    );
}

#[test]
fn a_materialized_view_keeps_what_it_was_written_with() {
    let graph = registered(
        "CREATE MATERIALIZED VIEW mv (id BIGINT NOT NULL COMMENT 'key', d DATE) USING delta \
         PARTITIONED BY (d) COMMENT 'c' TBLPROPERTIES ('a.b' = 'x', n = 3) AS SELECT id, d FROM src",
    );
    let [table] = graph.tables.as_slice() else {
        panic!("one table")
    };
    assert_eq!(table.kind, GraphTableKind::MaterializedView);
    assert_eq!(table.name.parts(), ["spark_catalog", "default", "mv"]);
    let schema = table.schema.as_ref().unwrap();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|f| (f.name(), f.nullable()))
            .collect::<Vec<_>>(),
        [("id", false), ("d", true)]
    );
    assert_eq!(table.format.as_deref(), Some("delta"));
    assert_eq!(table.partition_cols, ["d"]);
    assert_eq!(table.comment.as_deref(), Some("c"));
    assert_eq!(
        table.properties,
        BTreeMap::from([
            ("a.b".to_owned(), "x".to_owned()),
            ("n".to_owned(), "3".to_owned())
        ])
    );
    let [flow] = graph.flows.as_slice() else {
        panic!("one flow")
    };
    assert_eq!((&flow.name, &flow.target), (&table.name, &table.name));
    assert_eq!(sql(flow), "SELECT id, d FROM src");
}

#[test]
fn a_streaming_table_and_its_flow() {
    let graph = registered(
        "CREATE STREAMING TABLE st CLUSTER BY (k);\n\
         CREATE FLOW f AS INSERT INTO st BY NAME SELECT * FROM STREAM src;",
    );
    assert_eq!(graph.tables[0].kind, GraphTableKind::StreamingTable);
    assert_eq!(graph.tables[0].clustering_columns, ["k"]);
    assert_eq!(graph.tables[0].schema, None);
    let [flow] = graph.flows.as_slice() else {
        panic!("one flow")
    };
    assert_eq!(flow.name.parts(), ["spark_catalog", "default", "f"]);
    assert_eq!(flow.target, graph.tables[0].name);
    assert_eq!(
        flow.location,
        SourceLocation {
            file: Some("f.sql".to_owned()),
            line: Some(2)
        }
    );
}

#[test]
fn a_temporary_view_keeps_its_single_name() {
    let graph = registered("CREATE TEMPORARY VIEW v AS SELECT 1; CREATE VIEW p AS SELECT * FROM v");
    let [temporary, persisted] = graph.views.as_slice() else {
        panic!("two views")
    };
    assert_eq!(
        (temporary.persisted, temporary.name.parts()),
        (false, ["v".to_owned()].as_slice())
    );
    assert!(persisted.persisted);
    assert_eq!(persisted.name.parts(), ["spark_catalog", "default", "p"]);
    assert_eq!(graph.flows[0].name, temporary.name);
}

#[test]
fn set_and_use_hold_for_the_rest_of_their_file_only() {
    let parser = ParserOptions::default();
    let mut builder = graph();
    let first = "CREATE MATERIALIZED VIEW a AS SELECT 1; SET k = v; USE DATABASE d2; CREATE MATERIALIZED VIEW b AS SELECT 1; \
                 USE DATABASE c3.d3; CREATE MATERIALIZED VIEW c AS SELECT 1";
    register_sql(&mut builder, "1.sql", first, &parser).unwrap();
    register_sql(
        &mut builder,
        "2.sql",
        "CREATE MATERIALIZED VIEW e AS SELECT 1",
        &parser,
    )
    .unwrap();
    let graph = builder.finish().unwrap();
    let names: Vec<String> = graph.tables.iter().map(|t| t.name.unquoted()).collect();
    assert_eq!(
        names,
        [
            "spark_catalog.default.a",
            "spark_catalog.d2.b",
            "c3.d3.c",
            "spark_catalog.default.e"
        ]
    );
    let set: Vec<bool> = graph
        .flows
        .iter()
        .map(|f| f.sql_conf.contains_key("k"))
        .collect();
    assert_eq!(set, [false, true, true, false]);
    assert_eq!(graph.flows[1].scope.database, "d2");
}

#[test]
fn a_statement_no_pipeline_takes_is_refused_in_sparks_words() {
    let error = refusal("SELECT 1");
    assert_eq!(
        error.error_class().name(),
        "PIPELINE_SQL_GRAPH_ELEMENT_REGISTRATION_ERROR"
    );
    assert_eq!(
        error.message(),
        "Unsupported plan Project parsed from SQL query\n\nOffending query:\nSELECT 1\n\nQuery defined at f.sql:1"
    );
    for (text, node) in [
        ("CREATE TABLE t (a INT)", "CreateTable"),
        ("USE d2", "SetCatalogAndNamespace"),
        ("INSERT INTO t SELECT 1", "InsertIntoStatement"),
        ("DROP TABLE t", "DropTable"),
    ] {
        let message = refusal(text).message().to_owned();
        assert!(
            message.contains(&format!("Unsupported plan {node} parsed")),
            "{text}: {message}"
        );
    }
}

#[test]
fn a_refused_statement_leaves_the_earlier_ones_and_a_syntax_error_leaves_none() {
    let (builder, result) = register("CREATE MATERIALIZED VIEW a AS SELECT 1; SELECT 1");
    assert!(result.is_err());
    assert_eq!(builder.finish().unwrap().tables.len(), 1);

    let (builder, result) = register("CREATE MATERIALIZED VIEW a AS SELECT 1; CREATE MATERIALIZED");
    assert_eq!(
        result.unwrap_err().error_class().name(),
        "PARSE_SYNTAX_ERROR"
    );
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "RUN_EMPTY_PIPELINE"
    );
}

#[test]
fn flows_take_only_an_insert_by_name_with_a_single_part_name() {
    assert_eq!(
        refusal("CREATE FLOW d.f AS INSERT INTO t BY NAME SELECT 1")
            .error_class()
            .name(),
        "MULTIPART_FLOW_NAME_NOT_SUPPORTED"
    );
    let message = refusal("CREATE FLOW f AS INSERT INTO t SELECT 1")
        .message()
        .to_owned();
    assert!(
        message.contains("Only INSERT INTO by name flows supported."),
        "{message}"
    );
}

#[test]
fn a_semicolon_in_a_string_or_comment_does_not_end_a_statement() {
    let graph = registered(
        "-- a; b\nCREATE MATERIALIZED VIEW a AS SELECT ';' AS s /* ; */;\n\nCREATE MATERIALIZED VIEW b AS SELECT 2",
    );
    assert_eq!(
        graph
            .tables
            .iter()
            .map(|t| t.location.line)
            .collect::<Vec<_>>(),
        [Some(2), Some(4)]
    );
    assert!(sql(&graph.flows[0]).starts_with("SELECT ';' AS s"));
}

#[test]
fn debug_and_errors_show_no_values() {
    let (builder, result) = register(
        "SET fs.s3a.secret.key = hunter2; \
         CREATE MATERIALIZED VIEW a TBLPROPERTIES ('password' = 'hunter2') AS SELECT 'hunter2'",
    );
    result.unwrap();
    let graph = builder.finish().unwrap();
    let shown = format!("{:?} {:?} {:?}", builder, graph.tables, graph.flows);
    assert!(!shown.contains("hunter2"), "{shown}");
    let error = refusal("INSERT INTO t OPTIONS ('password' = 'hunter2') SELECT 1");
    assert!(!error.message().contains("hunter2"), "{}", error.message());
}

/// Spark adds up its offset from the statements it keeps, so a statement of only comments moves the
/// reported line of the later ones up.
#[test]
fn a_left_out_statement_moves_the_reported_lines_up_as_in_spark() {
    let error = refusal("SET a = 1;\n-- c\n;\nSELECT 2;");
    assert!(
        error
            .message()
            .ends_with("\n\nOffending query:\nSELECT 2\n\nQuery defined at f.sql:2"),
        "{error}"
    );
    let error = refusal("SET a = 1;\n-- \u{e9}\u{1f600}\n;\nSELECT 2;");
    assert!(
        error.message().ends_with("Query defined at f.sql:2"),
        "{error}"
    );
}

#[test]
fn a_set_time_zone_is_the_time_zone_setting_of_its_file() {
    let graph = registered("SET TIME ZONE 'Asia/Tokyo'; CREATE MATERIALIZED VIEW a AS SELECT 1");
    assert_eq!(
        graph.flows[0]
            .sql_conf
            .get("spark.sql.session.timeZone")
            .map(String::as_str),
        Some("Asia/Tokyo")
    );
}

/// The plan names of Spark 4.2.0's own parser.
#[test]
fn a_refusal_names_the_plan_as_spark_does() {
    for (statement, plan) in [
        ("SELECT a FROM t WHERE a > 1", "Project"),
        ("(SELECT 1)", "Project"),
        ("SELECT DISTINCT a FROM t", "Distinct"),
        ("SELECT a FROM t GROUP BY a", "Aggregate"),
        (
            "SELECT a FROM t GROUP BY a HAVING a > 1",
            "UnresolvedHaving",
        ),
        ("SELECT a FROM t ORDER BY a", "Sort"),
        ("SELECT a FROM t SORT BY a", "Sort"),
        ("SELECT a FROM t CLUSTER BY a", "Sort"),
        ("SELECT a FROM t DISTRIBUTE BY a", "RepartitionByExpression"),
        ("SELECT a FROM t LIMIT 1", "GlobalLimit"),
        ("SELECT a FROM t LIMIT 1 OFFSET 2", "GlobalLimit"),
        ("SELECT a FROM t OFFSET 2", "Offset"),
        ("SELECT a FROM t LIMIT ALL", "LimitAll"),
        ("WITH c AS (SELECT 1) SELECT * FROM c", "UnresolvedWith"),
        ("SELECT 1 UNION SELECT 2", "Distinct"),
        ("SELECT 1 UNION ALL SELECT 2", "Union"),
        ("SELECT 1 INTERSECT SELECT 2", "Intersect"),
        ("SELECT 1 EXCEPT SELECT 2", "Except"),
        ("VALUES (1)", "LocalRelation"),
        ("TABLE t", "UnresolvedRelation"),
        ("SELECT /*+ BROADCAST(t) */ a FROM t", "UnresolvedHint"),
        (
            "SELECT sum(a) OVER w FROM t WINDOW w AS (ORDER BY a)",
            "WithWindowDefinition",
        ),
        ("FROM t |> WHERE a > 1", "Filter"),
        ("CREATE TABLE t (a INT)", "CreateTable"),
        ("CREATE TABLE t AS SELECT 1", "CreateTableAsSelect"),
        ("CREATE TABLE t LIKE u", "CreateTableLike"),
        (
            "CREATE OR REPLACE TABLE t AS SELECT 1",
            "ReplaceTableAsSelect",
        ),
        ("INSERT INTO t SELECT 1", "InsertIntoStatement"),
        ("INSERT OVERWRITE t SELECT 1", "InsertIntoStatement"),
        (
            "INSERT INTO t REPLACE WHERE a = 1 SELECT 1",
            "OverwriteByExpression",
        ),
        ("DELETE FROM t", "DeleteFromTable"),
        ("UPDATE t SET a = 1", "UpdateTable"),
        ("TRUNCATE TABLE t", "TruncateTable"),
        ("DROP TABLE t", "DropTable"),
        ("DROP VIEW v", "DropView"),
        ("CREATE DATABASE d", "CreateNamespace"),
        ("DROP DATABASE d", "DropNamespace"),
        ("ALTER TABLE t ADD COLUMN b INT", "AddColumns"),
        ("ALTER TABLE t RENAME TO u", "RenameTable"),
        (
            "ALTER TABLE t SET TBLPROPERTIES ('a' = 'b')",
            "SetTableProperties",
        ),
        ("ALTER VIEW v AS SELECT 1", "AlterViewAs"),
        (
            "CREATE FUNCTION f() RETURNS INT RETURN 1",
            "CreateUserDefinedFunction",
        ),
        ("DROP FUNCTION f", "DropFunction"),
        ("DROP TEMPORARY FUNCTION f", "DropFunctionCommand"),
        ("CACHE TABLE t", "CacheTable"),
        ("CACHE TABLE t AS SELECT 1", "CacheTableAsSelect"),
        ("UNCACHE TABLE t", "UncacheTable"),
        ("CLEAR CACHE", "ClearCacheCommand$"),
        ("REFRESH TABLE t", "RefreshTable"),
        ("SHOW TABLES", "ShowTables"),
        ("SHOW DATABASES", "ShowNamespacesCommand"),
        ("SHOW CREATE TABLE t", "ShowCreateTable"),
        ("DESCRIBE t", "DescribeRelation"),
        ("DESCRIBE t a", "DescribeColumn"),
        ("DESCRIBE DATABASE d", "DescribeNamespace"),
        ("DESCRIBE FUNCTION f", "DescribeFunction"),
        ("DESCRIBE QUERY SELECT 1", "DescribeQueryCommand"),
        ("EXPLAIN SELECT 1", "ExplainCommand"),
        ("RESET", "ResetCommand"),
        ("DECLARE v INT", "CreateVariable"),
        ("SET VAR v = 1", "SetVariable"),
        ("EXECUTE IMMEDIATE 'SELECT 1'", "UnresolvedExecuteImmediate"),
        ("ANALYZE TABLE t COMPUTE STATISTICS", "AnalyzeTable"),
        ("MSCK REPAIR TABLE t", "RepairTable"),
        ("COMMENT ON TABLE t IS 'c'", "CommentOnTable"),
        ("CREATE TEMPORARY VIEW v USING csv", "CreateTempViewUsing"),
    ] {
        let message = refusal(statement).message().to_owned();
        let expected = format!("Unsupported plan {plan} parsed from SQL query\n");
        assert!(message.starts_with(&expected), "{statement}: {message}");
    }
}

/// The message of a refused Auto CDC definition, up to the statement it quotes.
fn auto_cdc_refusal(text: &str) -> String {
    let message = refusal(text).message().to_owned();
    message
        .split_once("\n\nOffending query:")
        .map_or(message.clone(), |(first, _)| first.to_owned())
}

#[test]
fn auto_cdc_definitions_get_the_refusals_of_spark() {
    for (statement, expected) in [
        (
            "CREATE STREAMING TABLE t (id INT) FLOW AUTO CDC FROM STREAM s KEYS (id) SEQUENCE BY n",
            "Explicit column lists are not supported for AUTO CDC streaming tables; omit the column list and let schema be inferred from the flow.",
        ),
        (
            "CREATE FLOW f AS AUTO CDC INTO t FROM STREAM s KEYS (id) SEQUENCE BY n TRACK HISTORY ON (a)",
            "AUTO CDC TRACK HISTORY requires STORED AS SCD TYPE 2.",
        ),
        (
            "CREATE FLOW f AS AUTO CDC INTO t FROM STREAM s KEYS (id) SEQUENCE BY n STORED AS SCD TYPE 1 TRACK HISTORY ON * EXCEPT (a)",
            "AUTO CDC TRACK HISTORY requires STORED AS SCD TYPE 2.",
        ),
    ] {
        assert_eq!(auto_cdc_refusal(statement), expected, "{statement}");
    }
    assert_eq!(
        refusal("CREATE FLOW a.f AS AUTO CDC INTO t FROM STREAM s KEYS (id) SEQUENCE BY n")
            .error_class()
            .name(),
        "MULTIPART_FLOW_NAME_NOT_SUPPORTED"
    );
}

/// The refusal of a file whose statements all register.
fn finish_refusal(text: &str) -> KrishivError {
    let (builder, result) = register(text);
    result.unwrap();
    builder.finish().unwrap_err()
}

const TYPE_1: &str = "CREATE STREAMING TABLE t FLOW AUTO CDC FROM STREAM s KEYS (id) SEQUENCE BY n";

#[cfg(feature = "streaming")]
#[test]
fn auto_cdc_of_type_1_is_taken_and_of_type_2_refused() {
    let (builder, result) = register(TYPE_1);
    result.unwrap();
    builder.finish().unwrap();
    let error = finish_refusal(
        "CREATE STREAMING TABLE t; CREATE FLOW f AS AUTO CDC INTO t FROM STREAM s KEYS (id) SEQUENCE BY n STORED AS SCD TYPE 2 TRACK HISTORY ON (a)",
    );
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        error
            .message()
            .contains("AUTO CDC flows stored as SCD type 2"),
        "{}",
        error.message()
    );
}

#[cfg(not(feature = "streaming"))]
#[test]
fn auto_cdc_is_refused_in_a_build_that_runs_no_flow() {
    let error = finish_refusal(TYPE_1);
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(
        error.message().contains("The feature AUTO CDC flows is"),
        "{}",
        error.message()
    );
}

/// What the graph says of an Auto CDC flow with `keys` into a table whose primary key is `declared`, if it refuses it.
/// Spark refuses a key in the column list of a pipeline table, so the key is set on the graph.
fn key_refusal(keys: &str, declared: &[&str]) -> Option<String> {
    let (mut builder, result) = register(&format!(
        "CREATE STREAMING TABLE t; CREATE FLOW f AS AUTO CDC INTO t FROM STREAM s KEYS ({keys}) SEQUENCE BY n"
    ));
    result.unwrap();
    builder.tables[0].primary_key = declared.iter().map(|c| (*c).to_owned()).collect();
    let error = builder.finish().err()?;
    assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    Some(error.message().to_string())
}

#[test]
fn auto_cdc_keys_must_be_the_primary_key_of_the_target() {
    for (declared, shown) in [(&["id", "day"][..], "`id`, `day`"), (&["day"][..], "`day`")] {
        let message = key_refusal("id", declared).unwrap();
        assert!(
            message.contains("AUTO CDC with KEYS (`id`) into")
                && message.contains(&format!("PRIMARY KEY ({shown})")),
            "{message}"
        );
    }
    // The same key, in another order and another case, is not refused for it.
    let message = key_refusal("B, a", &["a", "b"]);
    if cfg!(feature = "streaming") {
        assert_eq!(message, None);
    } else {
        let message = message.unwrap();
        assert!(
            message.contains("The feature AUTO CDC flows is"),
            "{message}"
        );
    }
}

#[test]
fn an_auto_cdc_target_takes_one_flow_and_is_no_temporary_view() {
    let flow = "AUTO CDC INTO t FROM STREAM s KEYS (id) SEQUENCE BY n";
    for (text, class) in [
        (
            format!("CREATE STREAMING TABLE t; CREATE FLOW f AS {flow}; CREATE FLOW g AS {flow}"),
            "AUTOCDC_MULTIPLE_FLOWS_TO_TARGET",
        ),
        (
            format!(
                "CREATE STREAMING TABLE t; CREATE FLOW f AS {flow}; CREATE FLOW g AS INSERT INTO t BY NAME SELECT 1 AS id"
            ),
            "AUTOCDC_MULTIPLE_FLOWS_TO_TARGET",
        ),
    ] {
        assert_eq!(finish_refusal(&text).error_class().name(), class, "{text}");
    }

    // SQL qualifies the target of a flow, so only the API can name a temporary view.
    let (mut builder, result) = register(
        "CREATE STREAMING TABLE t FLOW AUTO CDC FROM STREAM s KEYS (id) SEQUENCE BY n; CREATE TEMPORARY VIEW v AS SELECT 1",
    );
    result.unwrap();
    let mut into_view = builder.flows[0].clone();
    into_view.name = GraphName::unqualified(vec!["f".to_owned()]);
    into_view.target = GraphName::unqualified(vec!["v".to_owned()]);
    builder.flows.remove(0);
    builder.flows.push(into_view);
    assert_eq!(
        builder.finish().unwrap_err().error_class().name(),
        "INVALID_FLOW_QUERY_TYPE.AUTOCDC_RELATION_FOR_TEMPORARY_VIEW"
    );
}

#[test]
fn an_auto_cdc_statement_becomes_its_spec() {
    let (builder, result) = register(
        "CREATE STREAMING TABLE t; CREATE FLOW f AS AUTO CDC INTO t FROM STREAM db.s KEYS (id, `a b`) APPLY AS DELETE WHEN op = 'D' SEQUENCE BY struct(n, m) COLUMNS * EXCEPT (op) STORED AS SCD TYPE 2 TRACK HISTORY ON (x)",
    );
    result.unwrap();
    let FlowQuery::AutoCdc(spec) = &builder.flows[0].query else {
        panic!("not an Auto CDC flow");
    };
    let list = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        **spec,
        AutoCdcSpec {
            source: "STREAM db.s".to_owned(),
            keys: list(&["id", "a b"]),
            sequence_by: CdcExpr::Sql("struct(n, m)".to_owned()),
            delete_when: Some(CdcExpr::Sql("op = 'D'".to_owned())),
            columns: Some(CdcColumns::Except(list(&["op"]))),
            scd_type: ScdType::Type2,
            track_history: Some(CdcColumns::Only(list(&["x"]))),
            case_sensitive: false,
        }
    );
    // No text of the definition is shown.
    let shown = format!("{spec:?}");
    assert!(!shown.contains("'D'") && !shown.contains("db.s"), "{shown}");
}

#[test]
fn a_views_declared_column_names_are_applied_to_its_query() {
    // A temporary view alone is an empty pipeline, so a table reads it.
    let graph = registered(
        "CREATE TEMPORARY VIEW v (renamed) AS SELECT 1 AS original;\n\
         CREATE MATERIALIZED VIEW m AS SELECT * FROM v",
    );
    let text = sql(&graph.flows[0]);
    assert!(text.contains("__krishiv_view(`renamed`)"), "{text}");
}

#[test]
fn a_primary_key_is_kept_and_other_maintenance_clauses_are_refused() {
    let graph =
        registered("CREATE MATERIALIZED VIEW mv PRIMARY KEY (a) REFRESH MANUAL AS SELECT 1 AS a;");
    assert_eq!(graph.tables[0].primary_key, ["a"]);
    for clause in [
        "REFRESH CONTINUOUS",
        "INCREMENTAL ALWAYS",
        "ON DEFINITION CHANGE ERROR",
    ] {
        let text = format!("CREATE OR REPLACE MATERIALIZED VIEW mv {clause} AS SELECT 1 AS a;");
        let error = refusal(&text).to_string();
        assert!(error.contains("not supported"), "{clause}: {error}");
    }
}

#[test]
fn a_primary_key_in_the_column_list_is_refused_as_in_spark() {
    for text in [
        "CREATE STREAMING TABLE t (id INT, day DATE, PRIMARY KEY (id, day))",
        "CREATE STREAMING TABLE t (id INT, day DATE PRIMARY KEY)",
        "CREATE MATERIALIZED VIEW mv (a INT, PRIMARY KEY (a)) PRIMARY KEY (a) AS SELECT 1 AS a",
    ] {
        let error = refusal(text).to_string();
        assert!(
            error.contains("Pipeline datasets do not currently support column constraints"),
            "{text}: {error}"
        );
    }
}

#[test]
fn a_dataset_with_a_location_or_options_is_refused() {
    for (clause, name) in [
        ("LOCATION '/tmp/t'", "LOCATION"),
        ("OPTIONS (path '/tmp/t')", "OPTIONS"),
    ] {
        for kind in ["MATERIALIZED VIEW", "STREAMING TABLE"] {
            let message = refusal(&format!("CREATE {kind} a {clause} AS SELECT 1"))
                .message()
                .to_owned();
            assert!(
                message.starts_with(&format!("{name} is not supported")),
                "{kind}: {message}"
            );
        }
    }
}
