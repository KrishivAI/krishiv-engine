// SPDX-License-Identifier: Apache-2.0
//! Tests of the configuration and credentials a pipeline may not store.

use krishiv_common::error::ErrorClass;

use super::*;

fn conf(key: &str) -> Result<(), KrishivError> {
    conf_value(key, "hunter2")
}

fn conf_value(key: &str, value: &str) -> Result<(), KrishivError> {
    check_conf(
        &BTreeMap::from([(key.to_owned(), value.to_owned())]),
        SparkProfile::default(),
    )
}

fn refuses(key: &str) {
    let error = conf(key).expect_err(key);
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivPipelineConfNotSettable,
        "{key}"
    );
    let text = format!("{error} {error:?}");
    assert!(text.contains(key), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
}

#[test]
fn deploy_refuses_credential_conf_key() {
    for key in [
        "fs.s3a.secret.key",
        "FS.S3A.access.key",
        "spark.hadoop.fs.azure.account.key.acct",
        "krishiv.access.external.token",
        "my.jdbc.password",
        "s3.region",
        "azure.sas",
    ] {
        refuses(key);
    }
}

#[test]
fn deploy_refuses_unknown_catalog_conf_key() {
    for key in [
        "spark.sql.catalog.prod",
        "Spark.Sql.Catalog.prod.uri",
        "spark.datasource.x.y",
    ] {
        refuses(key);
    }
}

#[test]
fn static_core_and_per_write_keys_are_refused() {
    for key in [
        "spark.sql.warehouse.dir",
        "spark.executor.memory",
        "krishiv.session.memoryLimit",
        "krishiv.write.idempotencyKey",
        "krishiv.stream.writerToken",
        "krishiv.stream.writerScope",
        "krishiv.pipelines.requestId",
    ] {
        refuses(key);
    }
}

#[test]
fn runtime_and_inert_keys_are_stored() {
    for (key, value) in [
        ("spark.sql.ansi.enabled", "false"),
        ("spark.sql.shuffle.partitions", "8"),
        ("my.pipeline.start", "2026-01-01"),
    ] {
        assert!(conf_value(key, value).is_ok(), "{key}");
    }
    assert!(conf_value("spark.sql.session.timeZone", "Nowhere/City").is_err());
}

fn check(plan: PlanNode) -> Result<(), KrishivError> {
    check_plan("c.s.t", &Arc::new(LogicalPlan::new(plan)), &|_, _| {
        Ok(Arc::new(LogicalPlan::new(read("password", "hunter2"))))
    })
}

fn read(key: &str, value: &str) -> PlanNode {
    PlanNode::Read(ReadSource::Table {
        name: vec!["t".to_owned()],
        options: BTreeMap::from([(key.to_owned(), OptionValue::from_user(key, value))]),
        time_travel: None,
    })
}

fn text(value: &str) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Literal(Literal::String(
        value.to_owned(),
    ))))
}

fn refuses_secret(plan: PlanNode, position: &str) {
    let error = check(plan).expect_err(position);
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivPipelineSecretLiteral,
        "{position}"
    );
    let text = format!("{error} {error:?}");
    assert!(text.contains("c.s.t") && text.contains(position), "{text}");
    assert!(!text.contains("hunter2"), "{text}");
}

#[test]
fn literal_secret_options_are_refused_and_references_kept() {
    for (key, value) in [
        ("kafka.sasl.jaas.config", "x password=\"hunter2\";"),
        ("password", "hunter2"),
        ("url", "jdbc:postgresql://h/db?user=u&password=hunter2"),
        ("path", "s3://user:hunter2@bucket/x"),
    ] {
        refuses_secret(read(key, value), &format!("option `{key}`"));
    }
    for (key, value) in [
        ("url", "jdbc:postgresql://h/db"),
        ("path", "abfss://exports@acct.dfs.core.windows.net/x"),
        (
            "checkpointLocation",
            "abfss://c@acct.dfs.core.windows.net/x",
        ),
        ("subscribe", "orders"),
    ] {
        assert!(check(read(key, value)).is_ok(), "{key}");
    }
    let reference = PlanNode::Read(ReadSource::Table {
        name: vec!["t".to_owned()],
        options: BTreeMap::from([("password".to_owned(), OptionValue::reference("s", "k"))]),
        time_travel: None,
    });
    assert!(check(reference).is_ok());
    let options = BTreeMap::from([("password".to_owned(), "hunter2".to_owned())]);
    let error = check_options("c.s.t", "sink option", &options).expect_err("a sink option");
    assert!(error.to_string().contains("sink option `password`"));
}

#[test]
fn secrets_are_found_in_paths_arguments_subqueries_and_sql_text() {
    refuses_secret(
        PlanNode::Read(ReadSource::Table {
            name: vec!["parquet".to_owned(), "s3://u:hunter2@b/x".to_owned()],
            options: BTreeMap::new(),
            time_travel: None,
        }),
        "a path",
    );
    refuses_secret(
        PlanNode::TableFunction {
            name: "read_files".to_owned(),
            args: vec![text("https://a/b?sig=hunter2")],
        },
        "argument 1 of read_files",
    );
    let subquery = Arc::new(Expr::new(ExprNode::Subquery {
        kind: krishiv_plan::SubqueryKind::Scalar,
        plan: Arc::new(LogicalPlan::new(read("password", "hunter2"))),
    }));
    refuses_secret(
        PlanNode::Filter {
            input: Arc::new(LogicalPlan::new(PlanNode::OneRowRelation)),
            predicate: subquery,
        },
        "option `password`",
    );
    refuses_secret(
        PlanNode::Sql {
            query: "SELECT 1".to_owned(),
            args: SqlArgs::None,
        },
        "option `password`",
    );
}
