// SPDX-License-Identifier: Apache-2.0
//! Tests of the calls of a planned scan, against a catalog in this process.

use std::collections::VecDeque;
use std::sync::Mutex;

use krishiv_common::error::InternalError;

use super::*;
use crate::plan::server_plan_tests::{data, snapshot};

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// Answers from a list; `tasks` answers are by the task's name.
#[derive(Default)]
struct Catalog {
    plan: Value,
    polls: Mutex<VecDeque<Option<Value>>>,
    tasks: Vec<(&'static str, Value)>,
    seen: Mutex<Vec<String>>,
}

impl Catalog {
    fn log(&self, what: String) {
        self.seen.lock().unwrap().push(what);
    }

    fn seen(&self) -> Vec<String> {
        self.seen.lock().unwrap().clone()
    }
}

#[async_trait]
impl RestPlanTransport for Catalog {
    fn refuse(&self, reason: String) -> KrishivError {
        internal(reason)
    }

    async fn plan(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError> {
        self.log(format!("plan {}", String::from_utf8(body).unwrap()));
        Ok(self.plan.to_string().into_bytes())
    }

    async fn plan_status(&self, plan_id: &str) -> Result<Option<Vec<u8>>, KrishivError> {
        self.log(format!("poll {plan_id}"));
        let next = self.polls.lock().unwrap().pop_front();
        match next {
            Some(answer) => Ok(answer.map(|a| a.to_string().into_bytes())),
            None => std::future::pending().await,
        }
    }

    async fn tasks(&self, body: Vec<u8>) -> Result<Vec<u8>, KrishivError> {
        let body: Value = serde_json::from_slice(&body).unwrap();
        let name = body["plan-task"].as_str().unwrap().to_owned();
        self.log(format!("tasks {name}"));
        let answer = self.tasks.iter().find(|(n, _)| *n == name);
        answer
            .map(|(_, a)| a.to_string().into_bytes())
            .ok_or_else(|| internal("no such task"))
    }

    fn cancel(&self, plan_id: &str) {
        self.log(format!("cancel {plan_id}"));
    }
}

fn limits() -> PlanLimits {
    PlanLimits {
        first_wait: Duration::from_millis(1),
        max_wait: Duration::from_millis(2),
        ..PlanLimits::new(1 << 20)
    }
}

fn files(paths: &[&str], more: &[&str]) -> Value {
    let tasks: Vec<_> = paths
        .iter()
        .map(|p| json!({ "data-file": data(p) }))
        .collect();
    json!({ "file-scan-tasks": tasks, "plan-tasks": more })
}

fn completed(paths: &[&str], more: &[&str]) -> Value {
    let mut answer = files(paths, more);
    answer["status"] = json!("completed");
    answer["plan-id"] = json!("p1");
    answer
}

async fn fetch(catalog: &Arc<Catalog>, limits: &PlanLimits) -> Result<ServerPlan, KrishivError> {
    let transport: Arc<dyn RestPlanTransport> = Arc::clone(catalog) as _;
    ServerPlan::fetch(transport, &snapshot(), PlanRequest::default(), limits).await
}

#[track_caller]
fn refused(result: Result<ServerPlan, KrishivError>, part: &str) {
    let text = result.unwrap_err().to_string();
    assert!(text.contains(part), "{text}");
}

#[tokio::test]
async fn a_completed_plan_is_one_request() {
    let mut answer = completed(&["b", "a"], &[]);
    answer["storage-credentials"] = json!([{ "prefix": "s3://b", "config": { "k": "secret" } }]);
    let catalog = Arc::new(Catalog {
        plan: answer,
        ..Catalog::default()
    });
    let mut plan = fetch(&catalog, &limits()).await.unwrap();
    assert_eq!(plan.locations().collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(plan.plan_id(), Some("p1"));
    assert!(!format!("{plan:?}").contains("secret"));
    assert_eq!(plan.take_credentials().len(), 1);
    assert!(plan.take_credentials().is_empty());
    let seen = catalog.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    let request: Value = serde_json::from_str(seen[0].strip_prefix("plan ").unwrap()).unwrap();
    assert_eq!(
        request,
        json!({ "snapshot-id": 7, "case-sensitive": true, "use-snapshot-schema": false })
    );
}

#[tokio::test]
async fn the_filter_and_the_columns_are_sent() {
    let catalog = Arc::new(Catalog {
        plan: completed(&["a"], &[]),
        ..Catalog::default()
    });
    let snapshot = snapshot();
    let column = snapshot.fields[0].path.clone();
    let name = column.0.join(".");
    let request =
        PlanRequest::with_names(SnapshotNames::unchanged(&snapshot.fields), &snapshot.fields)
            .with_filters(
                &snapshot,
                &[krishiv_io::PushdownExpr::IsNotNull(column.clone())],
            )
            .with_columns(&[column.clone(), column]);
    let filter = json!({ "type": "not-null", "term": name });
    assert_eq!(request.filter_text(), Some(filter.to_string()));
    let transport: Arc<dyn RestPlanTransport> = Arc::clone(&catalog) as _;
    ServerPlan::fetch(transport, &snapshot, request, &limits())
        .await
        .unwrap();
    let seen = catalog.seen();
    let sent: Value = serde_json::from_str(seen[0].strip_prefix("plan ").unwrap()).unwrap();
    assert_eq!(
        sent,
        json!({
            "snapshot-id": 7,
            "case-sensitive": true,
            "use-snapshot-schema": true,
            "filter": filter,
            "select": [name],
        })
    );
}

#[tokio::test]
async fn a_table_without_a_snapshot_asks_nothing() {
    let catalog = Arc::new(Catalog::default());
    let empty = TableSnapshot {
        snapshot_id: None,
        ..snapshot()
    };
    let transport: Arc<dyn RestPlanTransport> = Arc::clone(&catalog) as _;
    let plan = ServerPlan::fetch(transport, &empty, PlanRequest::default(), &limits())
        .await
        .unwrap();
    assert_eq!(plan.locations().count(), 0);
    assert!(catalog.seen().is_empty());
}

#[tokio::test]
async fn an_encrypted_snapshot_is_refused_and_nothing_is_asked() {
    let catalog = Arc::new(Catalog {
        plan: completed(&["a"], &[]),
        ..Catalog::default()
    });
    let transport: Arc<dyn RestPlanTransport> = Arc::clone(&catalog) as _;
    let mut encrypted = snapshot();
    encrypted.encrypted = true;
    let plan = ServerPlan::fetch(transport, &encrypted, PlanRequest::default(), &limits()).await;
    refused(plan, "the snapshot is encrypted");
    assert!(catalog.seen().is_empty());
}

#[tokio::test]
async fn a_submitted_plan_is_polled_and_tasks_give_tasks() {
    let catalog = Arc::new(Catalog {
        plan: json!({ "status": "submitted", "plan-id": "p1" }),
        polls: Mutex::new(
            [
                Some(json!({ "status": "submitted" })),
                Some(completed(&["a"], &["t1", "t2"])),
            ]
            .into(),
        ),
        tasks: vec![
            ("t1", files(&["b"], &["t3"])),
            ("t2", files(&[], &[])),
            ("t3", files(&["c"], &[])),
        ],
        ..Catalog::default()
    });
    let plan = fetch(&catalog, &limits()).await.unwrap();
    assert_eq!(plan.locations().collect::<Vec<_>>(), ["a", "b", "c"]);
    let mut seen = catalog.seen().split_off(1);
    seen.sort();
    assert_eq!(
        seen,
        ["poll p1", "poll p1", "tasks t1", "tasks t2", "tasks t3"]
    );
}

#[tokio::test]
async fn a_plan_that_ended_is_an_error_without_a_cancel() {
    let failed = json!({
        "status": "failed", "plan-id": "p1",
        "error": { "message": "secret text", "type": "X", "code": 500 },
    });
    for (poll, part) in [
        (Some(failed), "could not plan the scan"),
        (Some(json!({ "status": "cancelled" })), "cancelled the plan"),
        (None, "no longer knows"),
    ] {
        let catalog = Arc::new(Catalog {
            plan: json!({ "status": "submitted", "plan-id": "p1" }),
            polls: Mutex::new([poll].into()),
            ..Catalog::default()
        });
        let outcome = fetch(&catalog, &limits()).await;
        if let Err(e) = &outcome {
            assert!(!e.to_string().contains("secret text"), "{e}");
        }
        refused(outcome, part);
        assert_eq!(catalog.seen().len(), 2, "{:?}", catalog.seen());
    }
}

#[tokio::test]
async fn a_plan_left_unfinished_is_cancelled() {
    let small = PlanLimits {
        max_bytes: 10,
        ..limits()
    };
    let one = PlanLimits {
        max_requests: 1,
        ..limits()
    };
    for (plan, tasks, limits, part) in [
        // A loop, an unknown task, too many tasks.
        (
            completed(&[], &["t"]),
            files(&[], &["t"]),
            limits(),
            "same plan task twice",
        ),
        (
            completed(&[], &["x"]),
            files(&[], &[]),
            limits(),
            "no such task",
        ),
        (
            completed(&[], &["t", "x"]),
            files(&[], &[]),
            one,
            "more than 1 plan tasks",
        ),
        (
            completed(&[], &["t"]),
            json!({ "file-scan-tasks": 1 }),
            limits(),
            "is not what",
        ),
    ] {
        let catalog = Arc::new(Catalog {
            plan,
            tasks: vec![("t", tasks)],
            ..Catalog::default()
        });
        refused(fetch(&catalog, &limits).await, part);
        assert_eq!(catalog.seen().last().unwrap(), "cancel p1");
    }
    // Over the bytes before the plan's id is known: nothing to cancel.
    let catalog = Arc::new(Catalog {
        plan: completed(&["a"], &[]),
        ..Catalog::default()
    });
    refused(fetch(&catalog, &small).await, "over 10 bytes");
    assert_eq!(catalog.seen().len(), 1);
}

#[tokio::test]
async fn a_read_that_is_dropped_cancels_its_plan() {
    let catalog = Arc::new(Catalog {
        plan: json!({ "status": "submitted", "plan-id": "p1" }),
        ..Catalog::default()
    });
    let limits = limits();
    let wait = tokio::time::timeout(Duration::from_millis(200), fetch(&catalog, &limits));
    assert!(wait.await.is_err());
    assert_eq!(catalog.seen().last().unwrap(), "cancel p1");
}

#[tokio::test]
async fn wrong_statuses_are_refused() {
    for (plan, part) in [
        (json!({ "status": "submitted" }), "without a plan id"),
        (json!({ "status": "later" }), "unknown plan status"),
        (json!({ "file-scan-tasks": [] }), "is not what"),
    ] {
        let catalog = Arc::new(Catalog {
            plan,
            ..Catalog::default()
        });
        refused(fetch(&catalog, &limits()).await, part);
    }
}
