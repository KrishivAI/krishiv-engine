// SPDX-License-Identifier: Apache-2.0
//! `system.pipelines` and `system.pipeline_runs`: the columns, the rows of a deploy and a run, and who
//! sees them.
#![cfg(test)]

use arrow_array::RecordBatch;
use krishiv_plan::analyzer::Privilege;

use crate::Session;
#[cfg(feature = "delta")]
use crate::mv::store::MvDefinition;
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
        (
            "materialized_views",
            "name pipeline state refresh_mode last_refresh_at last_refresh_kind \
             last_refresh_reason last_refresh_reason_text freshness_lag_ms sources row_count \
             size_bytes error_class error primary_key serving_index",
        ),
        (
            "mv_refreshes",
            "mv_name refresh_id started_at finished_at kind reason reason_text rows_inserted \
             rows_deleted duration_ms error_class error",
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

#[cfg(feature = "delta")]
#[tokio::test]
async fn a_materialized_view_and_its_refreshes_are_listed_for_the_owner_and_cluster_manage_only() {
    let f = Fixture::new().await;
    // A pipeline run cannot create the view yet, so the test creates it itself.
    let source = format!("delta.`{}`", f.dir.path().join("source").display());
    f.sql(&format!("CREATE TABLE {source} (a INT) USING delta"))
        .await;
    f.sql(&format!("INSERT INTO {source} VALUES (1)")).await;
    let (current_catalog, current_namespace) = f.session.state.catalog.position_parts();
    let definition = MvDefinition {
        query: format!("SELECT a FROM {source}"),
        current_catalog,
        current_namespace,
        primary_key: Vec::new(),
        every: None,
        incremental: "auto".to_owned(),
        settings: std::collections::BTreeMap::default(),
    };
    f.session
        .create_materialized_view(&["m".to_owned()], definition, &f.dir.path().join("mv"))
        .await
        .unwrap();

    let view = "SELECT * FROM system.materialized_views \
                WHERE refresh_mode = 'full' AND size(sources) = 1";
    let refresh = "SELECT * FROM system.mv_refreshes WHERE kind = 'full'";
    assert_eq!(rows(&f.session, view).await, 1);
    assert!(rows(&f.session, refresh).await >= 1);

    let other = f.as_user("other", &[("cluster", Privilege::Manage)]);
    assert_eq!(
        rows(&other, "SELECT * FROM system.materialized_views").await,
        0
    );
    assert_eq!(rows(&other, "SELECT * FROM system.mv_refreshes").await, 0);
    let admin = f.as_user("admin", &[]);
    assert_eq!(rows(&admin, view).await, 1);
    assert!(rows(&admin, refresh).await >= 1);
}

/// The `sources` of `session`'s view whose name ends with `view`.
#[cfg(feature = "delta")]
async fn sources_of(session: &Session, view: &str) -> String {
    let query = format!(
        "SELECT array_join(sources, '|') FROM system.materialized_views WHERE name LIKE '%`{view}`'"
    );
    let batches = batches(session, &query).await;
    let batch = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    arrow_cast::display::array_value_to_string(batch.column(0), 0).unwrap()
}

#[cfg(feature = "delta")]
#[tokio::test]
async fn a_source_that_is_a_view_the_caller_sees_has_that_views_name() {
    let f = Fixture::new().await;
    let source = format!("delta.`{}`", f.dir.path().join("source").display());
    f.sql(&format!("CREATE TABLE {source} (a INT) USING delta"))
        .await;
    f.sql(&format!("INSERT INTO {source} VALUES (1)")).await;
    let other = f.as_user("other", &[("cluster", Privilege::Manage)]);
    let over = |session: &Session, table: &str| {
        let (current_catalog, current_namespace) = session.state.catalog.position_parts();
        MvDefinition {
            query: format!("SELECT a FROM {table}"),
            current_catalog,
            current_namespace,
            primary_key: Vec::new(),
            every: None,
            incremental: "auto".to_owned(),
            settings: std::collections::BTreeMap::default(),
        }
    };
    let base = f.dir.path().join("base");
    let of_base = format!("delta.`{}`", base.display());
    f.session
        .create_materialized_view(&["base".to_owned()], over(&f.session, &source), &base)
        .await
        .unwrap();
    for (session, name) in [(&f.session, "top"), (&other, "theirs")] {
        let at = f.dir.path().join(name);
        session
            .create_materialized_view(&[name.to_owned()], over(session, &of_base), &at)
            .await
            .unwrap();
    }

    let names = batches(
        &f.session,
        "SELECT name FROM system.materialized_views WHERE name LIKE '%`base`'",
    )
    .await;
    let base_name = arrow_cast::display::array_value_to_string(names[0].column(0), 0).unwrap();
    let admin = f.as_user("admin", &[]);
    assert_eq!(sources_of(&f.session, "top").await, base_name);
    assert_eq!(sources_of(&admin, "top").await, base_name);
    assert_eq!(sources_of(&admin, "theirs").await, base_name);

    // Versions that cannot say whether the view changed are not kept, its lineage is.
    let mut clocked = over(&f.session, &of_base);
    clocked.query = format!("SELECT a, current_timestamp() AS seen FROM {of_base}");
    let at = f.dir.path().join("clocked");
    f.session
        .create_materialized_view(&["clocked".to_owned()], clocked, &at)
        .await
        .unwrap();
    assert_eq!(sources_of(&f.session, "clocked").await, base_name);

    // A table that is no view keeps its store and root, and so does a view the caller does not see.
    let plain = sources_of(&f.session, "base").await;
    assert!(plain.trim_end_matches('/').ends_with("/source"), "{plain}");
    let hidden = sources_of(&other, "theirs").await;
    assert!(
        hidden.trim_end_matches('/').ends_with("/base") && !hidden.contains(&base_name),
        "{hidden}"
    );
}
