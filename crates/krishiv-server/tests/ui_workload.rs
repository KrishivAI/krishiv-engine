// SPDX-License-Identifier: Apache-2.0
//! The server console's Sessions and Workload pages over a real runtime: `SessionSource` lists the sessions
//! of every client and the resource groups, and ends a session as an operator's kill.
#![cfg(feature = "session")]
#![recursion_limit = "256"]
#![expect(
    clippy::unwrap_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_server::guard::Caller;
use krishiv_server::internal::{Row, SystemTable, UiSource};
use krishiv_server::session_source::{SessionSource, UI_PRINCIPAL};
use krishiv_session::auth::{Authenticated, Method, Role};
use krishiv_session::{EngineRuntime, Session};
use serde_json::Value;

/// A cross join no machine finishes soon.
const ENDLESS: &str =
    "SELECT count(*) FROM range(0, 1000000000) a CROSS JOIN range(0, 1000000000) b";

fn session_as(rt: &Arc<EngineRuntime>, name: &str) -> Session {
    Session::builder()
        .runtime(Arc::clone(rt))
        .principal(Principal::new(name, PrincipalKind::User))
        .build()
        .unwrap()
}

async fn sessions(source: &SessionSource) -> Vec<Row> {
    source.rows(SystemTable::Sessions).await.unwrap()
}

fn row_of<'a>(rows: &'a [Row], id: &str) -> &'a Row {
    let row = rows.iter().find(|r| r["session_id"] == id);
    assert!(
        row.is_some(),
        "a session the test opened is not on the list"
    );
    row.unwrap()
}

/// The editor run `id` of `caller` once it has left `running`.
async fn ended(source: &SessionSource, id: &str, caller: Option<&Caller>) -> Value {
    let start = Instant::now();
    loop {
        let v = source.sql_status(id, caller).await.unwrap().unwrap();
        if v["state"] != "running" {
            return v;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "{v}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn the_sessions_of_every_client_are_listed_and_the_consoles_own_is_not() {
    let rt = EngineRuntime::builder().build().unwrap();
    let source = SessionSource::new(Arc::clone(&rt)).unwrap();
    let ann = session_as(&rt, "ann");
    let bob = session_as(&rt, "bob");
    ann.sql("SELECT 1").await.unwrap().collect().await.unwrap();

    let rows = sessions(&source).await;
    let of_ann = row_of(&rows, ann.id());
    assert_eq!(of_ann["principal"], "ann");
    assert_eq!(of_ann["state"], "active");
    assert_eq!(of_ann["queries_started"], 1, "{of_ann:?}");
    assert_eq!(row_of(&rows, bob.id())["queries_started"], 0);
    assert!(
        rows.iter().all(|r| r["principal"] != UI_PRINCIPAL),
        "the session the console reads through is not a client's: {rows:?}"
    );
    // Reading the list is not a client's query either.
    assert_eq!(
        row_of(&sessions(&source).await, ann.id())["queries_started"],
        1
    );
}

#[tokio::test]
async fn ending_a_session_kills_its_queries_and_refuses_its_next_statement() {
    let rt = EngineRuntime::builder().build().unwrap();
    let source = SessionSource::new(Arc::clone(&rt)).unwrap();
    let ann = session_as(&rt, "ann");
    let bob = session_as(&rt, "bob");
    let running = {
        let ann = ann.clone();
        tokio::spawn(async move { ann.sql(ENDLESS).await?.collect().await })
    };
    let start = Instant::now();
    while row_of(&sessions(&source).await, ann.id())["queries_running"] != 1 {
        assert!(start.elapsed() < Duration::from_secs(20), "never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(source.close_session(ann.id()).await.unwrap(), Some(1));
    let failed = tokio::time::timeout(Duration::from_secs(20), running)
        .await
        .expect("the query ends once its session does")
        .unwrap()
        .unwrap_err();
    assert_eq!(
        failed.error_class().name(),
        "KRISHIV_QUERY_KILLED",
        "{failed}"
    );
    let refused = ann.sql("SELECT 1").await.unwrap_err();
    assert_eq!(
        refused.error_class().name(),
        "INVALID_HANDLE.SESSION_CLOSED",
        "{refused}"
    );

    let rows = sessions(&source).await;
    let of_ann = row_of(&rows, ann.id());
    assert_eq!(of_ann["state"], "killed", "{of_ann:?}");
    assert_eq!(of_ann["close_reason"], "admin_kill", "{of_ann:?}");
    // Another client's session is untouched, and an ended or unknown session is not ended again.
    assert_eq!(row_of(&rows, bob.id())["state"], "active");
    bob.sql("SELECT 1").await.unwrap().collect().await.unwrap();
    assert_eq!(source.close_session(ann.id()).await.unwrap(), None);
    assert_eq!(source.close_session("no-such-session").await.unwrap(), None);
}

#[tokio::test]
async fn the_sessions_the_console_itself_runs_in_cannot_be_ended() {
    let rt = EngineRuntime::builder().build().unwrap();
    let source = SessionSource::new(Arc::clone(&rt)).unwrap();
    // The one client session listed before any client connects is the editor's shared one.
    let rows = sessions(&source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["endable"], false, "{rows:?}");
    let shared = rows[0]["session_id"].as_str().unwrap().to_owned();
    assert_eq!(source.close_session(&shared).await.unwrap(), None);
    let id = source.sql_start("SELECT 7", None).await.unwrap();
    assert_eq!(ended(&source, &id, None).await["state"], "finished");

    // The session the console reads through, found from another session of the runtime.
    let other = session_as(&rt, "ann");
    let sql = format!("SELECT session_id FROM system.sessions WHERE principal = '{UI_PRINCIPAL}'");
    let batches = other.sql(&sql).await.unwrap().collect().await.unwrap();
    let own = krishiv_server::session_source::batches_to_rows(&batches);
    assert_eq!(own.len(), 1, "{own:?}");
    let own = own[0]["session_id"].as_str().unwrap();
    assert_eq!(source.close_session(own).await.unwrap(), None);
    assert!(
        !sessions(&source).await.is_empty(),
        "the console still reads"
    );
}

#[tokio::test]
async fn an_editor_caller_whose_session_was_ended_gets_a_new_one() {
    let rt = EngineRuntime::builder().build().unwrap();
    let base = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let factory = move |who: &Authenticated| {
        Session::builder()
            .runtime(Arc::clone(base.runtime()))
            .principal(who.principal.clone())
            .build()
    };
    let source = SessionSource::new(Arc::clone(&rt))
        .unwrap()
        .with_caller_sessions(Arc::new(factory));
    let who = Authenticated::new(
        Principal::new("ann", PrincipalKind::User),
        Some(Role::Operator),
        Method::Token,
    );
    let ann = Caller {
        principal: "ann".to_owned(),
        role: Some("operator".to_owned()),
        method: "token".to_owned(),
        identity: Some(Arc::new(who)),
    };
    let id = source.sql_start("SELECT 1", Some(&ann)).await.unwrap();
    assert_eq!(ended(&source, &id, Some(&ann)).await["state"], "finished");
    let rows = sessions(&source).await;
    let first: Vec<&Row> = rows.iter().filter(|r| r["principal"] == "ann").collect();
    assert_eq!(first.len(), 1, "{rows:?}");
    let first = first[0]["session_id"].as_str().unwrap().to_owned();

    assert_eq!(source.close_session(&first).await.unwrap(), Some(0));
    let id = source.sql_start("SELECT 2", Some(&ann)).await.unwrap();
    let again = ended(&source, &id, Some(&ann)).await;
    assert_eq!(again["state"], "finished", "{again}");
    let rows = sessions(&source).await;
    let open: Vec<&Row> = rows
        .iter()
        .filter(|r| r["principal"] == "ann" && r["state"] == "active")
        .collect();
    assert_eq!(open.len(), 1, "{rows:?}");
    assert_ne!(open[0]["session_id"], first.as_str());
}

/// CON-RC-8: a server that identifies its callers listed three idle sessions of its own, one of them labelled as
/// the console's editor although every caller's statements run in a session of that caller.
#[tokio::test]
async fn a_server_with_identified_callers_lists_neither_its_templates_nor_an_unused_shared_editor()
{
    let rt = EngineRuntime::builder().build().unwrap();
    let connect_base = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let base = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let templates = vec![connect_base.id().to_owned(), base.id().to_owned()];
    let factory = move |who: &Authenticated| {
        Session::builder()
            .runtime(Arc::clone(base.runtime()))
            .principal(who.principal.clone())
            .build()
    };
    let source = SessionSource::new(Arc::clone(&rt))
        .unwrap()
        .with_caller_sessions(Arc::new(factory))
        .with_template_sessions(templates.clone());
    assert_eq!(sessions(&source).await, Vec::<Row>::new());

    let who = Authenticated::new(
        Principal::new("ann", PrincipalKind::User),
        Some(Role::Operator),
        Method::Token,
    );
    let ann = Caller {
        principal: "ann".to_owned(),
        role: Some("operator".to_owned()),
        method: "token".to_owned(),
        identity: Some(Arc::new(who)),
    };
    let id = source.sql_start("SELECT 1", Some(&ann)).await.unwrap();
    assert_eq!(ended(&source, &id, Some(&ann)).await["state"], "finished");
    // The caller's own session is the one row, and it can be ended (the editor opens another).
    let rows = sessions(&source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["principal"], "ann", "{rows:?}");
    assert!(rows[0].get("endable").is_none(), "{rows:?}");

    // The shared session appears, marked, once the start-up token's administrator has run a statement in it.
    let id = source.sql_start("SELECT 2", None).await.unwrap();
    assert_eq!(ended(&source, &id, None).await["state"], "finished");
    let rows = sessions(&source).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    let shared: Vec<&Row> = rows
        .iter()
        .filter(|r| r.get("endable") == Some(&Value::Bool(false)))
        .collect();
    assert_eq!(shared.len(), 1, "{rows:?}");
    assert_ne!(shared[0]["principal"], "ann", "{rows:?}");
    assert!(
        rows.iter()
            .all(|r| !templates.iter().any(|t| r["session_id"] == t.as_str())),
        "{rows:?}"
    );
}

#[tokio::test]
async fn the_resource_groups_are_listed_with_their_limits_and_none_without_a_group_file() {
    let rt = EngineRuntime::builder().build().unwrap();
    let source = SessionSource::new(rt).unwrap();
    assert!(
        source
            .rows(SystemTable::ResourceGroups)
            .await
            .unwrap()
            .is_empty()
    );

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("resource-groups.json");
    std::fs::write(
        &file,
        r#"{
  "rootGroups": [{"name": "root", "hardConcurrencyLimit": 3, "maxQueued": 5,
                  "subGroups": [{"name": "etl", "hardConcurrencyLimit": 1, "maxQueued": 2}]}],
  "defaultGroup": "root.etl"
}"#,
    )
    .unwrap();
    let rt = EngineRuntime::builder()
        .config(
            "krishiv.workload.resourceGroups.file",
            file.to_str().unwrap(),
        )
        .build()
        .unwrap();
    let source = SessionSource::new(rt).unwrap();
    let groups = source.rows(SystemTable::ResourceGroups).await.unwrap();
    let ids: Vec<&str> = groups
        .iter()
        .filter_map(|g| g["group_id"].as_str())
        .collect();
    assert_eq!(ids, ["root", "root.etl"], "{groups:?}");
    assert_eq!(groups[0]["hard_concurrency_limit"], 3);
    assert_eq!(groups[1]["parent_id"], "root");
    assert_eq!(groups[1]["max_queued"], 2);
    assert_eq!(groups[1]["state"], "active");
}

/// The views are read in the caller's own session, so `system.materialized_views` decides by the caller's rights;
/// the page's repeated read is not recorded, so it takes none of the caller's history.
#[tokio::test]
async fn materialized_views_are_read_as_the_caller_and_the_read_is_not_listed() {
    let rt = EngineRuntime::builder().build().unwrap();
    let base = Session::builder().runtime(Arc::clone(&rt)).build().unwrap();
    let factory = move |who: &Authenticated| {
        Session::builder()
            .runtime(Arc::clone(base.runtime()))
            .principal(who.principal.clone())
            .build()
    };
    let source = SessionSource::new(Arc::clone(&rt))
        .unwrap()
        .with_caller_sessions(Arc::new(factory));
    let who = Authenticated::new(
        Principal::new("ann", PrincipalKind::User),
        Some(Role::Operator),
        Method::Token,
    );
    let ann = Caller {
        principal: "ann".to_owned(),
        role: Some("operator".to_owned()),
        method: "token".to_owned(),
        identity: Some(Arc::new(who)),
    };
    let tables = [SystemTable::MaterializedViews, SystemTable::MvRefreshes];
    for table in tables {
        assert!(source.rows_for(table, Some(&ann)).await.unwrap().is_empty());
    }
    // A statement of the caller's own over the same table is listed.
    let own = "SELECT name FROM system.materialized_views";
    let id = source.sql_start(own, Some(&ann)).await.unwrap();
    assert_eq!(ended(&source, &id, Some(&ann)).await["state"], "finished");

    // A view the caller cached is still read as it is, and the read is still not recorded.
    let cache = "CACHE TABLE system.materialized_views";
    let id = source.sql_start(cache, Some(&ann)).await.unwrap();
    assert_eq!(ended(&source, &id, Some(&ann)).await["state"], "finished");
    source.rows_for(tables[0], Some(&ann)).await.unwrap();

    let reader = session_as(&rt, "reader");
    let sql = "SELECT count(*) AS n FROM system.queries \
               WHERE principal = 'ann' AND query_text LIKE 'SELECT * FROM system.m%'";
    let batches = reader.sql(sql).await.unwrap().collect().await.unwrap();
    let recorded = krishiv_server::session_source::batches_to_rows(&batches);
    assert_eq!(
        recorded[0]["n"], 0,
        "the page reads are not recorded: {recorded:?}"
    );
    let listed = source.rows(SystemTable::Queries).await.unwrap();
    let of_ann: Vec<&Value> = listed
        .iter()
        .filter(|r| r["principal"] == "ann")
        .map(|r| &r["query_text"])
        .collect();
    let reads = of_ann.iter().filter(|q| {
        q.as_str()
            .is_some_and(|q| q.starts_with("SELECT * FROM system.m"))
    });
    assert_eq!(reads.count(), 0, "{listed:?}");
    assert!(of_ann.iter().any(|q| **q == own), "{listed:?}");

    // A caller the source cannot identify holds no rights: refused, never answered as the console.
    let mut unknown = Caller::anonymous();
    for identity in [
        None,
        Some(Arc::new(7_u8) as Arc<dyn std::any::Any + Send + Sync>),
    ] {
        unknown.identity = identity;
        for table in tables {
            assert!(source.rows_for(table, Some(&unknown)).await.is_err());
        }
    }
    // No session can be made for an identified caller without a policy for it.
    let without = SessionSource::new(Arc::clone(&rt)).unwrap();
    assert!(without.rows_for(tables[0], Some(&ann)).await.is_err());
    let local = Caller::local_admin();
    assert!(without.rows_for(tables[0], Some(&local)).await.is_ok());
}
