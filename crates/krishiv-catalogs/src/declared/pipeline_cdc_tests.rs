// SPDX-License-Identifier: Apache-2.0
//! A pipeline's type 1 AUTO CDC flow into Iceberg tables: run, stopped, and started again in a
//! new session from its checkpoint. It needs a server that creates tables, so it runs only when
//! `KRISHIV_ICEBERG_REST_INTEROP_URL` names an Iceberg REST server with an empty namespace
//! `autocdc`, or none (`tests/scripts/iceberg_rest_ddl_interop.sh` starts one).

use futures::executor::block_on;
use krishiv_session::Session;
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::pipeline_graph::{AutoCdcSpec, CdcExpr, ScdType};
use krishiv_session::pipelines::{
    Definition, DeployRequest, FlowSpec, MemberKind, MemberSpec, PipelineGraph, PipelineKey,
    RunRequest, RunStatus, RunTrigger, Surface,
};

use super::read_tests::{pairs, rows, session_with};

/// Each key with its sequence and value.
const TARGET: &str = "SELECT CAST(k AS BIGINT), concat(CAST(seq AS STRING), ' ', v) \
     FROM lake.autocdc.customers ORDER BY k";

/// A session over the server at `uri` whose checkpoints are under `dir`.
fn session(uri: &str, dir: &std::path::Path) -> Session {
    let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
    let root = format!("file://{}", path("storage"));
    let warehouse = path("warehouse");
    session_with(
        DeclMode::Embedded,
        &[
            ("krishiv.catalog.lake.type", "iceberg-rest"),
            ("krishiv.catalog.lake.uri", uri),
            ("krishiv.catalog.lake.storage", "allowed-prefixes"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        &[
            ("spark.sql.warehouse.dir", warehouse.as_str()),
            ("krishiv.pipeline.managedStorageRoot", root.as_str()),
        ],
    )
}

/// The feed of changes and the flow's target, which a run does not make.
fn create_tables(s: &Session) {
    sql(s, "CREATE SCHEMA IF NOT EXISTS lake.autocdc");
    let metadata =
        "__spark_autocdc_metadata STRUCT<deleteSequence: BIGINT, upsertSequence: BIGINT>";
    for (table, more) in [
        ("changes", String::new()),
        ("customers", format!(", {metadata}")),
    ] {
        sql(
            s,
            &format!(
                "CREATE TABLE lake.autocdc.{table} (k INT, seq BIGINT, v STRING{more}) USING iceberg"
            ),
        );
    }
}

fn sql(s: &Session, text: &str) {
    block_on(async { s.sql(text).await?.collect().await })
        .unwrap_or_else(|e| panic!("{text}: {e}"));
}

/// Deploys the pipeline `p`, whose one flow applies `lake.autocdc.changes` to `lake.autocdc.customers`, and runs it.
fn deploy_and_run(s: &Session) {
    let name = ["lake", "autocdc", "customers"].map(str::to_owned).to_vec();
    let spec = AutoCdcSpec {
        source: "STREAM lake.autocdc.changes".to_owned(),
        keys: vec!["k".to_owned()],
        sequence_by: CdcExpr::Sql("seq".to_owned()),
        delete_when: Some(CdcExpr::Sql("v = 'gone'".to_owned())),
        columns: None,
        scd_type: ScdType::Type1,
        track_history: None,
        case_sensitive: false,
    };
    let mut member = MemberSpec::new(name.clone(), MemberKind::StreamingTable);
    member.flows = vec![FlowSpec::new(name, Definition::AutoCdc(Box::new(spec)))];
    let mut graph = PipelineGraph::default();
    graph.members.push(member);
    let key = || PipelineKey::Name("p".to_owned());
    let deploy = DeployRequest::new(key(), Surface::Api, graph);
    block_on(s.pipelines().deploy(deploy)).unwrap();
    let run = RunRequest::new(key(), RunTrigger::Manual);
    let status = block_on(s.pipelines().run(run, &mut |_| {}))
        .unwrap()
        .status;
    assert_eq!(status, RunStatus::Succeeded);
}

#[test]
#[ignore = "a pipeline cannot read a table as a stream yet"]
fn a_type_1_flow_into_iceberg_goes_on_from_its_checkpoint() {
    let Ok(uri) = std::env::var("KRISHIV_ICEBERG_REST_INTEROP_URL") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let first = session(&uri, dir.path());
    create_tables(&first);
    sql(
        &first,
        "INSERT INTO lake.autocdc.changes VALUES (1, 10, 'a'), (2, 10, 'b'), (3, 10, 'c')",
    );
    deploy_and_run(&first);
    sql(
        &first,
        "INSERT INTO lake.autocdc.changes VALUES (1, 20, 'a2'), (2, 20, 'gone')",
    );
    deploy_and_run(&first);
    assert_eq!(rows(&first, TARGET), pairs(&[(1, "20 a2"), (3, "10 c")]));
    drop(first);

    let second = session(&uri, dir.path());
    // Older than what the target and the auxiliary table hold, then newer.
    sql(
        &second,
        "INSERT INTO lake.autocdc.changes VALUES (1, 15, 'late'), (2, 15, 'late'), (3, 30, 'c3'), (4, 1, 'd')",
    );
    deploy_and_run(&second);
    assert_eq!(
        rows(&second, TARGET),
        pairs(&[(1, "20 a2"), (3, "30 c3"), (4, "1 d")])
    );
}
