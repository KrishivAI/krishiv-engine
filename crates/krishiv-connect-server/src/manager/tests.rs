// SPDX-License-Identifier: Apache-2.0
//! Tests of the session manager and its limits.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_session::Session;
use krishiv_session::auth::{Authenticated, Method, Role};

use super::{SessionLimits, SessionManager};
use crate::artifacts::{ArtifactLimits, ArtifactStore};

const ID: &str = "8f0e4c55-5ad0-4d1e-9a3c-3a1b0b2c7d10";
const ID2: &str = "1d6a3c1e-77b2-4c55-8d0f-0a6c2e9b4f21";
const ID3: &str = "2b1c6e0a-0f3d-4f7e-9a51-7c6d5e4f3a21";
const ID4: &str = "4c2d7f1b-1a4e-4b8f-8b62-8d7e6f5a4b32";
const ID5: &str = "5d3e8a2c-2b5f-4c9a-9c73-9e8f7a6b5c43";
const ID6: &str = "6e4f9b3d-3c6a-4dab-8d84-af9a8b7c6d54";

fn user(name: &str) -> Authenticated {
    Authenticated::new(
        Principal::new(name, PrincipalKind::User),
        Some(Role::Operator),
        Method::Token,
    )
}

fn alice() -> Authenticated {
    user("alice")
}

fn bob() -> Authenticated {
    user("bob")
}

fn manager(limits: SessionLimits) -> SessionManager {
    let base = Session::new().expect("session");
    SessionManager::from_base(base, limits)
}

fn class(e: &krishiv_common::error::KrishivError) -> &'static str {
    e.error_class().name()
}

#[test]
fn get_or_create_then_lookup_returns_the_same_session() {
    let m = manager(SessionLimits::default());
    let a = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let b = m.get(&alice(), ID, None).expect("get");
    assert!(Arc::ptr_eq(&a, &b));
    assert_ne!(
        a.server_side_id(),
        ID,
        "server-side id differs from the client's"
    );
    assert_eq!(a.client_user_id(), "u");
    assert_eq!(m.counts().live, 1);
}

#[test]
fn a_malformed_id_is_format_on_create_and_not_found_on_lookup() {
    let m = manager(SessionLimits::default());
    let e = m
        .get_or_create(&alice(), "not-a-uuid", None, "u")
        .unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.FORMAT");
    let e = m.get(&alice(), "not-a-uuid", None).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
    assert_eq!(m.counts().live, 0);
}

#[test]
fn any_uuid_form_java_accepts_creates() {
    let m = manager(SessionLimits::default());
    // UUID.fromString accepts short groups; the key is the id as sent.
    m.get_or_create(&alice(), "1-2-3-4-5", None, "u")
        .expect("create");
    m.get(&alice(), "1-2-3-4-5", None).expect("same text");
}

#[test]
fn a_released_id_is_session_closed_until_its_tombstone_is_evicted() {
    let m = manager(SessionLimits {
        tombstones: 1,
        ..SessionLimits::default()
    });
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let released = m.release(&alice(), ID, false).expect("released");
    assert_eq!(released, entry.server_side_id());
    assert!(entry.session().is_closed());
    for e in [
        m.get(&alice(), ID, None).unwrap_err(),
        m.get_or_create(&alice(), ID, None, "u").unwrap_err(),
    ] {
        assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CLOSED");
    }
    // A second release evicts the first tombstone (capacity 1).
    m.get_or_create(&alice(), ID2, None, "u").expect("create");
    m.release(&alice(), ID2, false);
    assert_eq!(m.counts().tombstones, 1);
    m.get_or_create(&alice(), ID, None, "u")
        .expect("evicted tombstone: the id is new again");
}

#[test]
fn allow_reconnect_writes_no_tombstone() {
    let m = manager(SessionLimits::default());
    let first = m.get_or_create(&alice(), ID, None, "u").expect("create");
    m.release(&alice(), ID, true);
    assert_eq!(m.counts().tombstones, 0);
    let again = m.get_or_create(&alice(), ID, None, "u").expect("recreate");
    assert_ne!(first.server_side_id(), again.server_side_id());
}

#[test]
fn releasing_an_unknown_id_is_a_no_op() {
    let m = manager(SessionLimits::default());
    assert_eq!(m.release(&alice(), ID, false), None);
    assert_eq!(m.counts().tombstones, 0);
}

#[test]
fn a_changed_server_side_id_is_session_changed() {
    let m = manager(SessionLimits::default());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let seen = entry.server_side_id().to_owned();
    m.get(&alice(), ID, Some(&seen)).expect("same id");
    m.get_or_create(&alice(), ID, Some(&seen), "u")
        .expect("same id");
    let e = m.get(&alice(), ID, Some("other")).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CHANGED");
    // After a restart (a new manager), a client's old server-side id
    // creates a fresh session and is then refused as changed.
    let restarted = manager(SessionLimits::default());
    let e = restarted
        .get_or_create(&alice(), ID, Some(&seen), "u")
        .unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CHANGED");
}

#[test]
fn another_principals_session_id_is_not_found_and_not_shared() {
    let m = manager(SessionLimits::default());
    m.get_or_create(&alice(), ID, None, "u").expect("create");
    for e in [
        m.get(&bob(), ID, None).unwrap_err(),
        m.get_or_create(&bob(), ID, None, "alice").unwrap_err(),
    ] {
        assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
    }
    // Bob's release of Alice's id does nothing.
    assert_eq!(m.release(&bob(), ID, false), None);
    m.get(&alice(), ID, None).expect("still alice's");
    assert_eq!(m.counts().live, 1);
}

#[test]
fn session_caps_refuse_before_building() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let built = Arc::new(AtomicUsize::new(0));
    let base = Session::new().expect("session");
    let counter = Arc::clone(&built);
    let m = SessionManager::new(
        Box::new(move |_, _, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(base.new_session())
        }),
        SessionLimits {
            max_sessions: 2,
            max_sessions_per_principal: 1,
            ..SessionLimits::default()
        },
    );
    m.get_or_create(&alice(), ID, None, "u").expect("first");
    assert_eq!(built.load(Ordering::SeqCst), 1);
    let e = m.get_or_create(&alice(), ID2, None, "u").unwrap_err();
    assert_eq!(built.load(Ordering::SeqCst), 1, "refused before building");
    assert_eq!(class(&e), "KRISHIV_SESSION_LIMIT");
    assert!(
        e.to_string()
            .contains("krishiv.connect.maxSessionsPerPrincipal")
    );
    m.get_or_create(&bob(), ID2, None, "u")
        .expect("bob's first");
    let carol = user("carol");
    let e = m
        .get_or_create(&carol, "2b1c6e0a-0f3d-4f7e-9a51-7c6d5e4f3a21", None, "u")
        .unwrap_err();
    assert!(e.to_string().contains("krishiv.connect.maxSessions"));
    assert_eq!(built.load(Ordering::SeqCst), 2, "refused before building");
    // Releasing frees a slot.
    m.release(&alice(), ID, false);
    m.get_or_create(&alice(), "3c2d7f1b-1a4e-4a8f-8b62-8d7e6f5a4b32", None, "u")
        .expect("a slot is free again");
}

#[test]
fn sweep_releases_idle_sessions_and_tombstones_them() {
    let m = manager(SessionLimits {
        idle_timeout: Some(Duration::from_millis(1)),
        ..SessionLimits::default()
    });
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    // Idle past the 1 ms timeout, without sleeping a thread.
    let since = std::time::Instant::now();
    while since.elapsed() < Duration::from_millis(5) {
        std::hint::spin_loop();
    }
    assert_eq!(m.sweep(), 1);
    assert!(entry.session().is_closed());
    let e = m.get(&alice(), ID, None).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CLOSED");
}

#[test]
fn sweep_with_no_timeout_keeps_everything() {
    let m = manager(SessionLimits {
        idle_timeout: None,
        ..SessionLimits::default()
    });
    m.get_or_create(&alice(), ID, None, "u").expect("create");
    assert_eq!(m.sweep(), 0);
    assert_eq!(m.counts().live, 1);
}

#[test]
fn close_all_closes_every_session() {
    let m = manager(SessionLimits::default());
    let a = m.get_or_create(&alice(), ID, None, "u").expect("a");
    let b = m.get_or_create(&bob(), ID2, None, "u").expect("b");
    assert_eq!(m.close_all(), 2);
    assert!(a.session().is_closed() && b.session().is_closed());
    assert_eq!(m.counts().live, 0);
}

#[test]
fn a_failing_factory_creates_nothing() {
    let m = SessionManager::new(
        Box::new(|_, _, _| {
            Err(krishiv_common::error::InternalError {
                message: "no".to_owned(),
            }
            .into())
        }),
        SessionLimits::default(),
    );
    m.get_or_create(&alice(), ID, None, "u").unwrap_err();
    assert_eq!(m.counts().live, 0);
}

#[test]
fn limits_come_from_the_config() {
    let mut c = krishiv_common::config::Config::new();
    assert_eq!(SessionLimits::from_config(&c).max_sessions, 1000);
    c.set("krishiv.connect.maxSessions", "3").unwrap();
    c.set("krishiv.connect.session.idleTimeout", "0s").unwrap();
    c.set(
        "spark.connect.session.manager.closedSessionsTombstonesSize",
        "5",
    )
    .unwrap();
    let l = SessionLimits::from_config(&c);
    assert_eq!((l.max_sessions, l.idle_timeout, l.tombstones), (3, None, 5));
}

#[test]
fn no_session_is_created_after_close_all() {
    let m = manager(SessionLimits::default());
    m.close_all();
    let e = m.get_or_create(&alice(), ID, None, "u").unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CLOSED");
    assert_eq!(m.counts().live, 0);
}

#[test]
fn racing_creates_of_one_key_share_one_session_and_close_the_losers() {
    let m = Arc::new(manager(SessionLimits::default()));
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let (m, barrier) = (Arc::clone(&m), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                m.get_or_create(&alice(), ID, None, "u").expect("create")
            })
        })
        .collect();
    let entries: Vec<_> = handles
        .into_iter()
        .map(|h| h.join().expect("join"))
        .collect();
    for e in &entries {
        assert!(Arc::ptr_eq(e, &entries[0]), "every caller got the winner");
        assert!(!e.session().is_closed());
    }
    assert_eq!(m.counts().live, 1);
}

#[test]
fn get_if_present_finds_only_the_owners_live_session() {
    let m = manager(SessionLimits::default());
    assert!(m.get_if_present(&alice(), ID).is_none());
    let a = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let found = m.get_if_present(&alice(), ID).expect("present");
    assert!(Arc::ptr_eq(&a, &found));
    assert!(m.get_if_present(&bob(), ID).is_none());
    m.release(&alice(), ID, false);
    assert!(m.get_if_present(&alice(), ID).is_none());
}

#[test]
fn zero_tombstones_keeps_no_released_id() {
    let limits = SessionLimits {
        tombstones: 0,
        ..SessionLimits::default()
    };
    let m = manager(limits);
    assert_eq!(m.limits().tombstones, 0);
    m.get_or_create(&alice(), ID, None, "u").expect("create");
    m.release(&alice(), ID, false);
    assert_eq!(m.counts().tombstones, 0);
    // With no tombstone the id can be created again.
    m.get_or_create(&alice(), ID, None, "u").expect("recreate");
    let debug = format!("{m:?}");
    assert!(debug.starts_with("SessionManager"), "{debug}");
    assert!(debug.contains("live: 1"), "{debug}");
}

#[test]
fn release_and_close_all_cancel_the_operations() {
    use crate::operation::{Operation, plan_digest};
    let op = |id: &str| {
        Arc::new(Operation::new(
            krishiv_session::QueryId::parse(id).expect("id"),
            plan_digest(b"p"),
            Arc::from(Vec::new()),
            false,
        ))
    };
    let m = manager(SessionLimits::default());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let first = op(ID);
    entry.operations().register(&first, 10).expect("register");
    m.release(&alice(), ID, false).expect("released");
    assert!(first.is_cancelled());
    assert!(entry.operations().is_empty());

    let entry = m.get_or_create(&alice(), ID2, None, "u").expect("create");
    let second = op(ID2);
    entry.operations().register(&second, 10).expect("register");
    assert_eq!(m.close_all(), 1);
    assert!(second.is_cancelled());
}

#[test]
fn a_session_with_a_live_operation_is_busy_and_never_swept() {
    use crate::operation::{Operation, plan_digest};
    let m = manager(SessionLimits {
        idle_timeout: Some(Duration::ZERO),
        ..SessionLimits::default()
    });
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let op = Arc::new(Operation::new(
        krishiv_session::QueryId::parse(ID).expect("id"),
        plan_digest(b"p"),
        Arc::from(Vec::new()),
        true,
    ));
    entry.operations().register(&op, 10).expect("register");
    assert_eq!(m.busy(), 1, "a live operation keeps shutdown waiting");
    assert_eq!(m.sweep(), 0, "a session streaming responses is not idle");
    assert!(!op.is_cancelled());
    entry.operations().remove(&op);
    assert_eq!(m.busy(), 0);
    assert_eq!(m.sweep(), 1);
}

/// A query that waits for admission is held, so a drain waits for it; `busy` does not have it.
#[tokio::test(flavor = "multi_thread")]
#[expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime; the group file is written before any query runs"
)]
async fn a_queued_query_is_held_and_not_busy() {
    const ONE_SLOT: &str = r#"{
  "rootGroups": [{"name": "root", "hardConcurrencyLimit": 1, "maxQueued": 10}],
  "defaultGroup": "root"
}"#;
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("resource-groups.json");
    std::fs::write(&path, ONE_SLOT).expect("groups file");
    let runtime = krishiv_session::EngineRuntime::builder()
        .config(
            "krishiv.workload.resourceGroups.file",
            path.to_str().expect("path"),
        )
        .build()
        .expect("runtime");
    let base = Session::builder()
        .runtime(runtime)
        .build()
        .expect("session");
    let m = SessionManager::from_base(base.clone(), SessionLimits::default());
    // Outside the manager, so only the queued query is the manager's.
    let running = base
        .sql("SELECT id FROM range(100000000)")
        .await
        .expect("sql")
        .execute_stream()
        .await
        .expect("stream");
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    assert_eq!(m.held(), 0);
    let session = entry.session().clone();
    let waiting = tokio::spawn(async move { session.sql("SELECT 1").await?.collect().await });
    tokio::time::timeout(Duration::from_secs(20), async {
        while m.held() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the queued query is held");
    assert_eq!((m.held(), m.busy()), (1, 0));
    drop(running);
    waiting.await.expect("task").expect("admitted");
    tokio::time::timeout(Duration::from_secs(20), async {
        while m.held() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("nothing is held once the query is done");
}

fn with_groups(mut caller: Authenticated, groups: &[&str]) -> Authenticated {
    caller.principal.groups = groups.iter().map(|g| (*g).to_owned()).collect();
    caller
}

fn with_role(caller: &Authenticated, role: Option<Role>) -> Authenticated {
    Authenticated::new(caller.principal.clone(), role, caller.method)
}

#[test]
fn sessions_are_bound_without_groups() {
    // An OIDC user whose group claim changes between two tokens keeps its session (design
    // P3-T002 §7): groups are not part of the owner.
    let m = manager(SessionLimits::default());
    let first = with_groups(alice(), &["etl"]);
    let a = m.get_or_create(&first, ID, None, "u").expect("create");
    let b = m
        .get(
            &with_groups(alice(), &["etl", "bi"]),
            ID,
            Some(a.server_side_id()),
        )
        .expect("same owner, other groups");
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(m.counts().live, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime"
)]
async fn a_clone_counts_against_an_impersonated_principals_cap() {
    // The cap is per principal without the act-as groups, which are part of the owner: a
    // clone must count under the same key as a create, and its release give back that slot.
    let m = manager(SessionLimits {
        max_sessions_per_principal: 2,
        ..SessionLimits::default()
    });
    let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
    let mut front = with_groups(alice(), &["etl"]);
    front.principal.delegated_by = Some("gateway".to_owned());
    let source = m.get_or_create(&front, ID, None, "u").expect("create");
    m.clone_session(&store, &front, &source, ID2)
        .await
        .expect("the second slot");
    let e = m.get_or_create(&front, ID3, None, "u").unwrap_err();
    assert!(
        e.to_string()
            .contains("krishiv.connect.maxSessionsPerPrincipal"),
        "the clone fills the cap: {e}"
    );
    let e = m
        .clone_session(&store, &front, &source, ID3)
        .await
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_SESSION_LIMIT");
    // Releasing the clone frees exactly its own slot.
    m.release(&front, ID2, false);
    m.get_or_create(&front, ID3, None, "u")
        .expect("one slot free");
    let e = m
        .get_or_create(&front, "3c2d7f1b-1a4e-4a8f-8b62-8d7e6f5a4b32", None, "u")
        .unwrap_err();
    assert_eq!(class(&e), "KRISHIV_SESSION_LIMIT");
}

#[test]
fn the_method_separates_owners_with_the_same_name() {
    // A static token and an OIDC subject both named `alice` are two owners: neither reaches
    // the other's session.
    let m = manager(SessionLimits::default());
    let token = alice();
    let oidc = Authenticated::new(token.principal.clone(), token.role, Method::Oidc);
    m.get_or_create(&token, ID, None, "u").expect("create");
    let e = m.get(&oidc, ID, None).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
    let e = m.get_or_create(&oidc, ID, None, "u").unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
    assert_eq!(m.counts().live, 1);
}

#[test]
fn a_changed_role_replaces_the_session() {
    // The policy is fixed when a session is built: a caller whose role changed never gets the
    // old session. A create builds a new one; a client that saw the old one is told it changed.
    let m = manager(SessionLimits::default());
    let operator = alice();
    let old = m.get_or_create(&operator, ID, None, "u").expect("create");
    let viewer = with_role(&operator, Some(Role::Viewer));
    let e = m
        .get_or_create(&viewer, ID, Some(old.server_side_id()), "u")
        .unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CHANGED");
    assert!(old.session().is_closed(), "the old session is closed");
    let new = m.get(&viewer, ID, None).expect("the new session");
    assert_ne!(new.server_side_id(), old.server_side_id());
    assert_eq!(new.caller().role, Some(Role::Viewer));
    assert_eq!(m.counts().live, 1);
    assert_eq!(
        m.counts().tombstones,
        0,
        "a replaced session leaves no tombstone"
    );
}

#[test]
fn a_lookup_with_a_changed_role_finds_nothing() {
    let m = manager(SessionLimits::default());
    let old = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let e = m.get(&with_role(&alice(), None), ID, None).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
    assert!(old.session().is_closed());
    assert_eq!(m.counts().live, 0);
    assert!(m.get_if_present(&alice(), ID).is_none());
}

#[test]
fn release_ends_the_session_whatever_its_role() {
    let m = manager(SessionLimits::default());
    let s = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let released = m.release(&with_role(&alice(), Some(Role::Admin)), ID, false);
    assert_eq!(released.as_deref(), Some(s.server_side_id()));
    assert!(s.session().is_closed());
    assert_eq!(m.counts().live, 0);
}

#[test]
fn the_factory_gets_the_caller() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let base = Session::new().expect("session");
    let log = Arc::clone(&seen);
    let m = SessionManager::new(
        Box::new(move |caller: &Authenticated, _, _| {
            log.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push((caller.principal.name.clone(), caller.role));
            Ok(base.new_session())
        }),
        SessionLimits::default(),
    );
    let s = m.get_or_create(&bob(), ID, None, "u").expect("create");
    assert_eq!(s.caller(), &bob());
    assert_eq!(
        *seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![("bob".to_owned(), Some(Role::Operator))]
    );
}

#[test]
fn an_ended_detached_operation_does_not_keep_shutdown_waiting() {
    // Review M1 (PR-15a): a reattachable operation that finished and whose
    // client went away stays registered until released, but shutdown must
    // not wait `shutdownTimeout` for it.
    use crate::operation::{Operation, plan_digest};
    let m = manager(SessionLimits::default());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let op = Arc::new(Operation::new(
        krishiv_session::QueryId::parse(ID).expect("id"),
        plan_digest(b"p"),
        Arc::from(Vec::new()),
        true,
    ));
    entry.operations().register(&op, 10).expect("register");
    let generation = op.replay().attach(None);
    assert!(op.finish());
    assert_eq!(m.busy(), 1, "an attached client still reads its responses");
    op.replay().detach(generation);
    assert_eq!(m.busy(), 0, "ended and detached: nothing left to finish");
    assert_eq!(
        entry.operations().len(),
        1,
        "still registered until released"
    );
    // An interrupted one nobody reads does not count either.
    let other = Arc::new(Operation::new(
        krishiv_session::QueryId::parse("00112233-4455-6677-8899-aabbccddeeff").expect("id"),
        plan_digest(b"q"),
        Arc::from(Vec::new()),
        true,
    ));
    entry.operations().register(&other, 10).expect("register");
    assert_eq!(m.busy(), 1, "a running operation keeps shutdown waiting");
    assert!(other.cancel());
    assert_eq!(m.busy(), 0);
}

#[test]
fn a_released_operation_is_never_tombstoned_as_abandoned() {
    // Review L5 (PR-15a): maintenance took its snapshot, then a
    // `release_all` removed the operation before maintenance reached it. Spark's `removeExecuteHolder` returns before tombstoning a
    // holder no longer in `executions`: a reattach is OPERATION_NOT_FOUND.
    use crate::operation::{Operation, plan_digest};
    const OP: &str = "00112233-4455-6677-8899-aabbccddeeff";
    let m = manager(SessionLimits::default());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let op = Arc::new(Operation::new(
        krishiv_session::QueryId::parse(OP).expect("id"),
        plan_digest(b"p"),
        Arc::from(Vec::new()),
        true,
    ));
    entry.operations().register(&op, 10).expect("register");
    let generation = op.replay().attach(None);
    op.replay().detach(generation);
    let key = SessionManager::key(&alice(), ID);
    let snapshot = entry.operations().all();
    // `ReleaseExecute(release_all)` removed it and has not closed it yet:
    // it still looks detached past the timeout.
    assert!(entry.operations().remove(&op));
    for o in &snapshot {
        assert!(!m.abandon(&key, &entry, o, Duration::ZERO));
    }
    op.close();
    assert!(!m.is_abandoned(&alice(), ID, OP), "released, not abandoned");

    // Still registered and detached past the timeout: abandoned.
    let other = Arc::new(Operation::new(
        krishiv_session::QueryId::parse(ID2).expect("id"),
        plan_digest(b"q"),
        Arc::from(Vec::new()),
        true,
    ));
    entry.operations().register(&other, 10).expect("register");
    let generation = other.replay().attach(None);
    other.replay().detach(generation);
    assert!(m.abandon(&key, &entry, &other, Duration::ZERO));
    assert!(m.is_abandoned(&alice(), ID, ID2));
    assert!(entry.operations().is_empty());
    assert!(other.is_cancelled());
}

#[test]
fn a_finish_right_after_the_abandon_recorded_it_changes_nothing() {
    // PR-15c merge review L1, made deterministic (PR-15d review L2): the
    // query tries to finish right after maintenance removed and recorded
    // the operation. The interrupt before the record decided the state, so
    // the finish loses and the record agrees with the operation. With the
    // old order (record, then close) the finish won: SUCCEEDED on the
    // operation, CANCELLED in the record.
    use crate::execute::hooks::{self, Fault};
    use crate::operation::{Operation, OperationState, plan_digest};
    let m = manager(SessionLimits::default());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let key = SessionManager::key(&alice(), ID);
    let id = crate::operation::new_operation_id().expect("id");
    let op = Arc::new(Operation::new(
        id.clone(),
        plan_digest(b"p"),
        Arc::from(Vec::new()),
        true,
    ));
    hooks::inject(id.as_str(), Fault::FinishAfterAbandonRecord);
    entry.operations().register(&op, 10).expect("register");
    let generation = op.replay().attach(None);
    op.replay().detach(generation);
    assert!(m.abandon(&key, &entry, &op, Duration::ZERO));
    assert!(hooks::reached(id.as_str()));
    assert!(op.is_cancelled(), "the finish lost");
    assert_eq!(
        entry.operations().state_of(id.as_str()),
        Some(OperationState::Cancelled)
    );
    assert!(op.replay().is_closed(), "closed after the lock");
}

/// The `transport` column of `entry`'s own `system.sessions` row.
async fn transport_of(entry: &super::SessionEntry) -> String {
    use arrow_array::Array as _;
    let id = entry.server_side_id().to_owned();
    let batches = entry
        .session()
        .sql(&format!(
            "SELECT transport FROM system.sessions WHERE session_id = '{id}'"
        ))
        .await
        .expect("query")
        .collect()
        .await
        .expect("collect");
    let values: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let column = b
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .expect("text");
            (0..column.len())
                .map(|i| column.value(i).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(values.len(), 1, "{values:?}");
    values.into_iter().next().unwrap_or_default()
}

/// A factory that takes no notice of `data_only`: the manager still makes the session, and its
/// clone, data-only, over every transport.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime"
)]
async fn a_data_only_caller_gets_a_data_only_session_whatever_the_factory_does() {
    use krishiv_session::Transport;
    let base = Session::new().expect("session");
    let m = SessionManager::new(
        Box::new(move |_: &Authenticated, _, _| Ok(base.new_session())),
        SessionLimits::default(),
    );
    let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
    let mut front = alice();
    front.principal.delegated_by = Some("gateway".to_owned());
    front.data_only = true;
    for (id, clone, transport) in [
        (ID, ID3, Transport::Connect),
        (ID2, ID4, Transport::FlightSql),
    ] {
        let made = m
            .get_or_create_with(&front, id, None, "u", transport)
            .expect("create");
        assert!(made.session().is_data_only(), "{transport:?}");
        let cloned = m
            .clone_session(&store, &front, &made, clone)
            .await
            .expect("clone");
        assert!(cloned.session().is_data_only(), "clone, {transport:?}");
    }
    // A clone does not rest on its source being data-only.
    let bob_made = m.get_or_create(&bob(), ID5, None, "u").expect("create");
    assert!(!bob_made.session().is_data_only(), "not asked for");
    let mut limited = bob();
    limited.data_only = true;
    let cloned = m
        .clone_session(&store, &limited, &bob_made, ID6)
        .await
        .expect("clone");
    assert!(cloned.session().is_data_only());
}

/// P3-T101 §2 H3: the transport reaches the factory and `system.sessions`; `get_or_create`
/// stays `connect`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime"
)]
async fn the_transport_reaches_the_factory_and_system_sessions() {
    use krishiv_session::Transport;
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let base = Session::new().expect("session");
    let log = Arc::clone(&seen);
    let m = SessionManager::new(
        Box::new(move |_: &Authenticated, transport, _| {
            log.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(transport);
            Ok(base.new_session())
        }),
        SessionLimits::default(),
    );
    let flight = m
        .get_or_create_with(&alice(), ID, None, "u", Transport::FlightSql)
        .expect("create");
    let connect = m.get_or_create(&alice(), ID2, None, "u").expect("create");
    // An existing session is returned whatever transport asks, and builds nothing.
    let again = m
        .get_or_create_with(&alice(), ID2, None, "u", Transport::FlightSql)
        .expect("existing");
    assert!(Arc::ptr_eq(&connect, &again));
    assert_eq!(
        *seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![Transport::FlightSql, Transport::Connect]
    );
    assert_eq!(transport_of(&flight).await, "flight_sql");
    assert_eq!(transport_of(&connect).await, "connect");
    // `get_with` finds the session as `get` does.
    let found = m
        .get_with(&alice(), ID, krishiv_session::auth::Surface::FlightSql)
        .expect("found");
    assert!(Arc::ptr_eq(&flight, &found));
    let e = m
        .get_with(&bob(), ID, krishiv_session::auth::Surface::FlightSql)
        .unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_NOT_FOUND");
}

/// P3-T101 §2 H5: `is_live` is owner-keyed and is not an access, so polling it keeps no
/// session from the idle sweep.
#[test]
fn is_live_does_not_stamp_the_session() {
    use crate::auth::SessionOwner;
    // The manager has no injectable clock: the margins make a stamping `is_live` fail unless the
    // thread pauses for longer than the idle timeout between its last poll and the sweep.
    let m = manager(SessionLimits {
        idle_timeout: Some(Duration::from_millis(200)),
        ..SessionLimits::default()
    });
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let owner = SessionOwner::of(&alice());
    assert!(m.is_live(&owner, ID));
    assert!(!m.is_live(&SessionOwner::of(&bob()), ID), "another owner");
    assert!(!m.is_live(&owner, ID2), "unknown id");
    let since = std::time::Instant::now();
    while since.elapsed() < Duration::from_millis(300) {
        assert!(m.is_live(&owner, ID));
        std::hint::spin_loop();
    }
    assert_eq!(m.sweep(), 1, "polled with is_live, still idle");
    assert!(entry.session().is_closed());
    assert!(!m.is_live(&owner, ID));
}

/// P3-T101 §2 H5: `release_owned` releases by owner, tombstones only when asked, and
/// records abandoned tombstones only for reattachable operations.
#[test]
fn release_owned_tombstones_only_reattachable_operations() {
    use crate::auth::SessionOwner;
    use crate::operation::{Operation, plan_digest};
    let op = |id: &str, reattachable: bool| {
        Arc::new(Operation::new(
            krishiv_session::QueryId::parse(id).expect("id"),
            plan_digest(b"p"),
            Arc::from(Vec::new()),
            reattachable,
        ))
    };
    const OP1: &str = "5b1f7a2e-0c3d-4e8f-9a6b-2d4c6e8f0a1b";
    const OP2: &str = "6c2a8b3f-1d4e-4f90-8b7c-3e5d7f9a1b2c";
    let m = manager(SessionLimits::default());
    let owner = SessionOwner::of(&alice());
    let entry = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let (once, again) = (op(OP1, false), op(OP2, true));
    entry.operations().register(&once, 10).expect("register");
    entry.operations().register(&again, 10).expect("register");
    assert_eq!(m.release_owned(&SessionOwner::of(&bob()), ID, true), None);
    assert!(m.is_live(&owner, ID), "another owner releases nothing");
    let released = m.release_owned(&owner, ID, true).expect("released");
    assert_eq!(released, entry.server_side_id());
    assert!(entry.session().is_closed());
    assert!(once.is_cancelled() && again.is_cancelled());
    assert!(!m.is_abandoned(&alice(), ID, OP1), "never reattachable");
    assert!(m.is_abandoned(&alice(), ID, OP2));
    // `allow_reconnect`: no tombstone, the id can be created again.
    m.get_or_create(&alice(), ID, None, "u").expect("recreated");
    assert!(m.release_owned(&owner, ID, false).is_some());
    let e = m.get(&alice(), ID, None).unwrap_err();
    assert_eq!(class(&e), "INVALID_HANDLE.SESSION_CLOSED");
    assert_eq!(m.release_owned(&owner, ID, false), None, "already gone");
}

/// `krishiv.connect.sparkProfile` (ADR 0003 update 2026-11-27, S4M-3): under `auto` a new session
/// takes the release its client declares, an undeclaring client the base's, a pinned value wins,
/// and an existing session keeps the profile it was created with.
#[test]
fn a_new_session_takes_the_profile_the_choice_picks() {
    use krishiv_plan::analyzer::SparkProfile;

    use super::ProfileChoice;

    let ids = [
        "6f1f0f7e-3c1b-4b8e-9a43-0f8d2a1c5e01",
        "6f1f0f7e-3c1b-4b8e-9a43-0f8d2a1c5e02",
        "6f1f0f7e-3c1b-4b8e-9a43-0f8d2a1c5e03",
    ];
    let profile_of = |m: &SessionManager, id: &str, client_type: Option<&str>| {
        m.get_or_create_declared(&alice(), id, None, "u", client_type)
            .expect("create")
            .session()
            .spark_profile()
    };
    let auto = manager(SessionLimits::default()).with_profile_choice(ProfileChoice::Auto);
    let pyspark_35 = Some("_SPARK_CONNECT_PYTHON spark/3.5.10 os/linux python/3.11.9");
    assert_eq!(profile_of(&auto, ids[0], pyspark_35), SparkProfile::V3_5);
    let s = auto.get(&alice(), ids[0], None).expect("get");
    assert_eq!(
        s.session().conf().get("spark.sql.ansi.enabled").as_deref(),
        Some("false")
    );
    // The session keeps its profile whatever a later request declares.
    assert_eq!(
        profile_of(&auto, ids[0], Some("spark/4.2.1")),
        SparkProfile::V3_5
    );
    assert_eq!(
        profile_of(&auto, ids[1], Some("spark/4.1.0")),
        SparkProfile::V4_1
    );
    assert_eq!(profile_of(&auto, ids[2], None), SparkProfile::default());

    let pinned = manager(SessionLimits::default())
        .with_profile_choice(ProfileChoice::Pinned(SparkProfile::V4_0));
    assert_eq!(profile_of(&pinned, ids[0], pyspark_35), SparkProfile::V4_0);

    let base = manager(SessionLimits::default());
    assert_eq!(
        profile_of(&base, ids[0], pyspark_35),
        SparkProfile::default()
    );
}

#[test]
fn the_profile_choice_parses_auto_and_release_lines() {
    use krishiv_plan::analyzer::SparkProfile;

    use super::ProfileChoice;

    assert_eq!(ProfileChoice::parse("auto"), Some(ProfileChoice::Auto));
    assert_eq!(ProfileChoice::parse("AUTO"), Some(ProfileChoice::Auto));
    assert_eq!(
        ProfileChoice::parse("3.5"),
        Some(ProfileChoice::Pinned(SparkProfile::V3_5))
    );
    assert_eq!(ProfileChoice::parse("3.4"), None);
    assert_eq!(ProfileChoice::Auto.for_client(Some("no version")), None);
}

/// A statement holds the aliases of its DataFrame arguments: another naming one of them waits, one
/// naming other aliases does not, an alias named twice in one statement is not waited for by itself,
/// a wait that is cancelled takes nothing, and the aliases are compared as the catalog does.
#[tokio::test]
#[expect(
    clippy::disallowed_methods,
    reason = "#[tokio::test] blocks on its own runtime"
)]
async fn statements_wait_only_for_the_aliases_they_share() {
    let m = manager(SessionLimits::default());
    let e = m.get_or_create(&alice(), ID, None, "u").expect("create");
    let soon = Duration::from_millis(100);
    let held = e.argument_views(&["f"]).await;
    // Another alias: no wait.
    let other = tokio::time::timeout(soon, e.argument_views(&["g"]))
        .await
        .expect("a different alias does not wait");
    // The same alias, in another case, together with a free one: waits, and takes nothing meanwhile.
    assert!(
        tokio::time::timeout(soon, e.argument_views(&["G2", "F"]))
            .await
            .is_err()
    );
    let third = tokio::time::timeout(soon, e.argument_views(&["g2"]))
        .await
        .expect("the cancelled wait took no alias");
    drop(third);
    // A waiter that is started wakes when the alias is freed.
    let waiter = tokio::spawn({
        let e = Arc::clone(&e);
        async move {
            let _g = e.argument_views(&["f", "f", "F"]).await;
        }
    });
    tokio::time::sleep(soon).await;
    assert!(!waiter.is_finished());
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .expect("freed")
        .expect("joined");
    drop(other);
    // Everything is free again.
    drop(
        tokio::time::timeout(soon, e.argument_views(&["f", "g"]))
            .await
            .expect("all freed"),
    );
}

#[test]
fn a_graph_starts_again_only_for_the_writer_that_started_it() {
    use krishiv_session::pipeline_graph::{NameScope, PipelineGraphBuilder};
    use krishiv_session::pipelines::RunWriter;

    let graph = || {
        let scope = NameScope {
            catalog: "spark_catalog".to_owned(),
            database: "default".to_owned(),
        };
        super::HeldGraph::new(PipelineGraphBuilder::new(scope, BTreeMap::new()))
    };
    let writer = |token, request: &str| {
        RunWriter::from_parts(Some(token), Some("p".to_owned()), Some(request.to_owned()))
            .unwrap()
            .unwrap()
    };
    let held = graph();
    let first = writer(1, "q1");
    assert!(held.start(Some(&first)));
    assert!(held.start(Some(&first)), "the same start sent again");
    assert!(!held.start(Some(&writer(1, "q2"))));
    assert!(!held.start(Some(&writer(2, "q1"))));
    assert!(!held.start(None));
    assert!(held.start(Some(&first)), "a refused start changes nothing");

    // A start without a writer, or a dry run, is never repeated.
    let held = graph();
    assert!(held.start(None));
    assert!(!held.start(None));
    assert!(!held.start(Some(&first)));
}

/// MCP-E3: the manager asks its session-open gate once per new session, never for an existing one,
/// and refuses a create that skipped it.
mod open_gate {
    #![expect(
        clippy::disallowed_methods,
        reason = "`#[tokio::test]` blocks on a runtime of its own per test, outside any query"
    )]

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use futures::future::BoxFuture;
    use krishiv_common::error::ErrorClass;
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::Transport;
    use krishiv_session::auth::{Authenticated, ConfirmedProgram, Method, Role};

    use super::{ID, ID2, ID3, SessionLimits, alice, bob, manager};
    use crate::artifacts::{ArtifactLimits, ArtifactStore};
    use crate::auth::session_open::{
        AccessCheckAnswer, AccessCheckRequest, AnsweredPrincipal, DenyReason, PlatformAway,
        SessionOpenCheck, SessionOpenGate,
    };

    #[derive(Debug, Default)]
    struct Counting {
        calls: AtomicUsize,
        deny: AtomicBool,
    }

    impl SessionOpenCheck for Counting {
        fn check<'a>(
            &'a self,
            _: &'a AccessCheckRequest,
        ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let answer = if self.deny.load(Ordering::SeqCst) {
                AccessCheckAnswer::Denied(DenyReason::NoRun)
            } else {
                AccessCheckAnswer::Allowed {
                    principal: None,
                    actor: None,
                    delegated_by: None,
                    acting_app: None,
                    grant: None,
                }
            };
            Box::pin(async move { Ok(answer) })
        }
    }

    fn gated(check: &Arc<Counting>) -> super::SessionManager {
        // Capacity 0: every new session reaches the stub (the cache has tests of its own).
        let gate = SessionOpenGate::new(Arc::clone(check) as Arc<dyn SessionOpenCheck>, "cmp-1")
            .with_cache_capacity(0);
        manager(SessionLimits::default()).with_open_gate(Arc::new(gate))
    }

    #[tokio::test]
    async fn a_new_session_is_checked_once_and_an_existing_one_never() {
        let check = Arc::new(Counting::default());
        let m = gated(&check);
        let first = m
            .open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("open");
        let again = m
            .open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("reopen");
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(check.calls.load(Ordering::SeqCst), 1);
        // The synchronous lookups of a live session need no check either.
        m.get_or_create(&alice(), ID, None, "u").expect("live");
        m.open_with(&bob(), ID2, None, "u", Transport::FlightSql)
            .await
            .expect("flight open");
        assert_eq!(check.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_denied_open_builds_no_session() {
        let check = Arc::new(Counting::default());
        check.deny.store(true, Ordering::SeqCst);
        let m = gated(&check);
        let e = m
            .open_declared(&alice(), ID, None, "u", None)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
        assert_eq!(m.counts().live, 0);
        // A malformed id is refused as before, without a call.
        let e = m
            .open_declared(&alice(), "not-a-uuid", None, "u", None)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InvalidHandleFormat);
        assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_create_that_skipped_the_check_is_refused() {
        let check = Arc::new(Counting::default());
        let m = gated(&check);
        let e = m.get_or_create(&alice(), ID, None, "u").unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivComputeAccessCheckUnavailable
        );
        assert_eq!(check.calls.load(Ordering::SeqCst), 0);
        assert_eq!(m.counts().live, 0);
    }

    #[tokio::test]
    async fn a_released_id_is_not_checked() {
        let check = Arc::new(Counting::default());
        let m = gated(&check);
        m.open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("open");
        m.release(&alice(), ID, false).expect("release");
        let e = m
            .open_declared(&alice(), ID, None, "u", None)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::InvalidHandleSessionClosed);
        assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_caller_at_its_cap_asks_the_platform_nothing() {
        let check = Arc::new(Counting::default());
        let gate = SessionOpenGate::new(Arc::clone(&check) as Arc<dyn SessionOpenCheck>, "cmp-1")
            .with_cache_capacity(0);
        let m = manager(SessionLimits {
            max_sessions_per_principal: 1,
            ..SessionLimits::default()
        })
        .with_open_gate(Arc::new(gate));
        m.open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("open");
        for _ in 0..3 {
            let e = m
                .open_declared(&alice(), ID2, None, "u", None)
                .await
                .unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::KrishivSessionLimit);
        }
        assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_clone_is_checked_and_a_denied_clone_builds_nothing() {
        let check = Arc::new(Counting::default());
        let m = gated(&check);
        let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
        let source = m
            .open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("open");
        m.clone_session(&store, &alice(), &source, ID2)
            .await
            .expect("clone");
        assert_eq!(check.calls.load(Ordering::SeqCst), 2);
        check.deny.store(true, Ordering::SeqCst);
        let e = m
            .clone_session(&store, &alice(), &source, ID3)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
        assert_eq!(check.calls.load(Ordering::SeqCst), 3);
        assert_eq!(m.counts().live, 2);
    }

    #[tokio::test]
    async fn without_a_gate_open_is_get_or_create() {
        let m = manager(SessionLimits::default());
        m.open_declared(&alice(), ID, None, "u", None)
            .await
            .expect("open");
        m.get_or_create(&bob(), ID2, None, "u")
            .expect("sync create");
    }

    /// The platform's answers for program opens: the request's own person and actor, in `groups`.
    #[derive(Debug)]
    struct Platform {
        calls: AtomicUsize,
        groups: Mutex<Vec<String>>,
    }

    impl SessionOpenCheck for Platform {
        fn check<'a>(
            &'a self,
            request: &'a AccessCheckRequest,
        ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let groups = self.groups.lock().unwrap().clone();
            Box::pin(async move {
                Ok(AccessCheckAnswer::Allowed {
                    principal: Some(AnsweredPrincipal {
                        name: request.subject.name.clone(),
                        tenant: Some("acme".to_owned()),
                        groups,
                        role: "user".to_owned(),
                    }),
                    actor: request.actor.clone(),
                    delegated_by: None,
                    acting_app: None,
                    grant: None,
                })
            })
        }
    }

    fn platform() -> (Arc<Platform>, super::SessionManager) {
        let check = Arc::new(Platform {
            calls: AtomicUsize::new(0),
            groups: Mutex::new(vec!["a".to_owned(), "b".to_owned()]),
        });
        let gate = SessionOpenGate::new(Arc::clone(&check) as Arc<dyn SessionOpenCheck>, "cmp-1");
        let m = manager(SessionLimits::default()).with_open_gate(Arc::new(gate));
        (check, m)
    }

    fn program(actor: &str, token_id: &str) -> Authenticated {
        const NAME: &str = "spiffe://acme-install/krishiv-dataplane/platform-mcp";
        let mut p = Principal::new("alice", PrincipalKind::User).with_actor(actor);
        p.delegated_by = Some(NAME.to_owned());
        Authenticated::new(p, None, Method::Mtls)
            .with_program(ConfirmedProgram::new(NAME, b"leaf"))
            .with_token_id(Some(token_id.to_owned()))
    }

    #[tokio::test]
    async fn a_programs_session_has_the_answered_identity_and_is_found_again() {
        let (check, m) = platform();
        let caller = program("agent", "jti-1");
        let open = m
            .open_declared(&caller, ID, None, "u", None)
            .await
            .expect("open");
        assert_eq!(open.caller().role, Some(Role::Viewer));
        assert_eq!(open.caller().principal.tenant.as_deref(), Some("acme"));
        assert_eq!(open.caller().principal.groups, ["a", "b"]);
        assert_eq!(open.caller().principal.actor.as_deref(), Some("agent"));
        // The next RPC carries the asked identity again: the same session, no second call.
        let again = m
            .open_declared(&caller, ID, None, "u", None)
            .await
            .expect("again");
        assert!(Arc::ptr_eq(&open, &again));
        assert_eq!(check.calls.load(Ordering::SeqCst), 1);
    }

    /// The factory builds the session, so it must see the platform's answer and not only the entry's caller.
    #[tokio::test]
    async fn a_programs_session_is_built_from_the_answered_identity() {
        let check = Arc::new(Platform {
            calls: AtomicUsize::new(0),
            groups: Mutex::new(vec!["a".to_owned(), "b".to_owned()]),
        });
        let gate = SessionOpenGate::new(check as Arc<dyn SessionOpenCheck>, "cmp-1");
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let base = super::Session::new().expect("session");
        let m = super::SessionManager::new(
            Box::new(move |caller: &Authenticated, _, _| {
                log.lock().unwrap().push(caller.clone());
                Ok(base.new_session())
            }),
            SessionLimits::default(),
        )
        .with_open_gate(Arc::new(gate));
        m.open_declared(&program("agent", "jti-1"), ID, None, "u", None)
            .await
            .expect("open");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        let built_for = &seen[0];
        assert_eq!(built_for.role, Some(Role::Viewer));
        assert_eq!(built_for.principal.name, "alice");
        assert_eq!(built_for.principal.tenant.as_deref(), Some("acme"));
        assert_eq!(built_for.principal.groups, ["a", "b"]);
        assert_eq!(built_for.principal.actor.as_deref(), Some("agent"));
    }

    #[tokio::test]
    async fn another_token_or_actor_never_gets_the_session_and_has_its_own_check() {
        let (check, m) = platform();
        let first = m
            .open_declared(&program("agent", "jti-1"), ID, None, "u", None)
            .await
            .expect("open");
        for (caller, own_id) in [
            (program("agent", "jti-2"), ID2),
            (program("other", "jti-1"), ID3),
        ] {
            let before = check.calls.load(Ordering::SeqCst);
            // The first session's id is another owner's: unknown, and the platform is not asked.
            let e = m
                .open_declared(&caller, ID, None, "u", None)
                .await
                .unwrap_err();
            assert_eq!(e.error_class(), ErrorClass::InvalidHandleSessionNotFound);
            assert_eq!(check.calls.load(Ordering::SeqCst), before);
            // An id of its own is a new session, with a check of its own.
            let own = m
                .open_declared(&caller, own_id, None, "u", None)
                .await
                .expect("open");
            assert!(!Arc::ptr_eq(&first, &own));
            assert_eq!(check.calls.load(Ordering::SeqCst), before + 1);
        }
        assert_eq!(m.counts().live, 3);
    }

    #[tokio::test]
    async fn a_program_gets_no_session_without_a_check() {
        let m = manager(SessionLimits::default());
        let e = m
            .open_declared(&program("agent", "jti-1"), ID, None, "u", None)
            .await
            .unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivComputeAccessCheckUnavailable
        );
        assert_eq!(m.counts().live, 0);
    }

    #[tokio::test]
    async fn a_programs_clone_needs_the_answer_its_source_was_built_from() {
        let (check, m) = platform();
        let store = Arc::new(ArtifactStore::new(ArtifactLimits::default()));
        let caller = program("agent", "jti-1");
        let source = m
            .open_declared(&caller, ID, None, "u", None)
            .await
            .expect("open");
        // The order of the groups says nothing.
        *check.groups.lock().unwrap() = vec!["b".to_owned(), "a".to_owned()];
        let clone = m
            .clone_session(&store, &caller, &source, ID2)
            .await
            .expect("clone");
        assert_eq!(clone.caller().role, Some(Role::Viewer));
        // Alice left group a: a copy would keep its policy.
        *check.groups.lock().unwrap() = vec!["b".to_owned()];
        let e = m
            .clone_session(&store, &caller, &source, ID3)
            .await
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivComputeRunRequired);
        assert_eq!(check.calls.load(Ordering::SeqCst), 3);
        assert_eq!(m.counts().live, 2);
    }
}

/// A manager whose sessions act for their caller, app included, as a server's with authentication.
fn manager_as(limits: SessionLimits) -> SessionManager {
    let base = Session::new().expect("session");
    SessionManager::new(
        Box::new(move |caller: &Authenticated, _, _| {
            Ok(base.new_session_as(
                caller.principal.clone(),
                Arc::new(krishiv_session::AllowAll),
            ))
        }),
        limits,
    )
}

/// `alice`'s session opened by `app`.
fn alice_in(app: &str) -> Authenticated {
    let mut a = alice();
    a.principal = a.principal.with_acting_app(app);
    a
}

fn session_id(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}

#[test]
fn an_app_has_a_share_of_its_persons_sessions() {
    let m = manager_as(SessionLimits {
        max_sessions_per_principal: 8,
        ..SessionLimits::default()
    });
    let mut next = 0;
    let mut open = |who: &Authenticated| {
        next += 1;
        m.get_or_create(who, &session_id(next), None, "u").map(drop)
    };
    // One app: a quarter of 8.
    for _ in 0..2 {
        open(&alice_in("a")).expect("within the app's share");
    }
    let e = open(&alice_in("a")).unwrap_err();
    assert_eq!(class(&e), "KRISHIV_SESSION_LIMIT");
    // All apps: three quarters.
    for app in ["b", "c"] {
        for _ in 0..2 {
            open(&alice_in(app)).expect("within the apps' share");
        }
    }
    assert_eq!(
        class(&open(&alice_in("d")).unwrap_err()),
        "KRISHIV_SESSION_LIMIT"
    );
    // The rest is the person's.
    for _ in 0..2 {
        open(&alice()).expect("the person's own");
    }
    assert_eq!(class(&open(&alice()).unwrap_err()), "KRISHIV_SESSION_LIMIT");
    // An app's released session is its own to open again (the first two are app:a's).
    m.release(&alice_in("a"), &session_id(1), false);
    open(&alice_in("a")).expect("the slot came back");
}

#[test]
fn an_app_never_reaches_its_persons_session() {
    let m = manager_as(SessionLimits::default());
    m.get_or_create(&alice(), ID, None, "u").expect("alice's");
    m.get_or_create(&alice_in("a"), ID2, None, "u")
        .expect("the app's");
    for (who, id) in [(alice_in("a"), ID), (alice(), ID2), (alice_in("b"), ID2)] {
        assert!(m.get_or_create(&who, id, None, "u").is_err());
    }
}
