// SPDX-License-Identifier: Apache-2.0
//! `system.pipelines` and `system.pipeline_runs`: the columns, the rows of a deploy and a run, and who
//! sees them.
#![cfg(test)]

use arrow_array::RecordBatch;
use krishiv_plan::analyzer::Privilege;

use crate::Session;
use crate::pipelines::deploy::tests::{Fixture, deploy, mv};
use crate::pipelines::{RunRequest, RunTrigger};

async fn batches(session: &Session, query: &str) -> Vec<RecordBatch> {
    session.sql(query).await.unwrap().collect().await.unwrap()
}

async fn rows(session: &Session, query: &str) -> usize {
    batches(session, query)
        .await
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

#[tokio::test]
async fn columns_are_stable() {
    let f = Fixture::new().await;
    for (table, columns) in [
        (
            "pipelines",
            "pipeline_id name storage owner state awaiting_owner deployment_version \
             graph_fingerprint member_count stale_members created_at updated_at last_run_id \
             last_run_status last_run_ended_at last_epoch",
        ),
        (
            "pipeline_runs",
            "run_id pipeline_id pipeline_name deployment_version trigger triggered_by run_as \
             refresh_selection full_refresh_selection full_refresh_all status started_at ended_at \
             error_class sqlstate epoch members",
        ),
    ] {
        let df = f
            .session
            .sql(&format!("SELECT * FROM system.{table}"))
            .await
            .unwrap();
        let schema = df.schema().await.unwrap();
        let names: Vec<&str> = schema.fields().iter().map(|c| c.name().as_str()).collect();
        assert_eq!(names, columns.split_whitespace().collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn a_deploy_and_a_run_are_listed_for_the_owner_and_cluster_manage_only() {
    let f = Fixture::new().await;
    let request = f.request("p", vec![mv("base", "SELECT k, v FROM src")]);
    let key = request.key.clone();
    deploy(&f.session, request).await;
    assert_eq!(rows(&f.session, "SELECT * FROM system.pipelines").await, 1);
    assert_eq!(
        rows(&f.session, "SELECT * FROM system.pipeline_runs").await,
        0
    );

    // The run fails or succeeds by what the refresher can do; either is one row with one member.
    let _ = f
        .session
        .pipelines()
        .run(RunRequest::new(key, RunTrigger::Manual), &mut |_| {})
        .await;
    let one = "SELECT * FROM system.pipeline_runs \
               WHERE pipeline_name = 'p' AND trigger = 'manual' AND size(members) = 1";
    assert_eq!(rows(&f.session, one).await, 1);
    let last = "SELECT * FROM system.pipelines WHERE last_run_id IS NOT NULL";
    assert_eq!(rows(&f.session, last).await, 1);

    let other = f.as_user("other", &[("cluster", Privilege::Manage)]);
    assert_eq!(rows(&other, "SELECT * FROM system.pipelines").await, 0);
    assert_eq!(rows(&other, "SELECT * FROM system.pipeline_runs").await, 0);
    let admin = f.as_user("admin", &[]);
    assert_eq!(rows(&admin, "SELECT * FROM system.pipelines").await, 1);
    assert_eq!(rows(&admin, "SELECT * FROM system.pipeline_runs").await, 1);
}
