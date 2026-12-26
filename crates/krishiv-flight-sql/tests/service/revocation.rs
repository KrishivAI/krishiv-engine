// SPDX-License-Identifier: Apache-2.0
//! A revoked principal on Flight SQL: refused with a ticket it already holds, while a fetch that is
//! running ends only when its session is ended.

use krishiv_session::CancelReason;
use krishiv_session::auth::Revoke;

use super::*;

/// Enough rows that an unread fetch is still running, few enough to read to the end.
const ROWS: &str = "SELECT id, id * 2 AS d FROM range(0, 5000000)";

#[tokio::test(flavor = "multi_thread")]
async fn a_ticket_taken_before_the_revocation_is_refused_after_it() {
    let mut h = start(FlightSqlConfig::default()).await;
    let (held, cookie) = info(&mut h, OPS, None, "SELECT 1 AS x")
        .await
        .expect("info before the revocation");
    h.auth
        .revoke(&[Revoke::Principal("ops")], None)
        .expect("revoke");
    let refused = h
        .client
        .do_get(authed(ticket(&held), OPS, cookie.as_deref()))
        .await
        .expect_err("a held ticket");
    assert_eq!(refused.code(), Code::Unauthenticated, "{refused:?}");
    assert!(!refused.message().contains("revoked"), "{refused:?}");
    let refused = info(&mut h, OPS, cookie.as_deref(), "SELECT 2")
        .await
        .expect_err("a new statement");
    assert_eq!(refused.code(), Code::Unauthenticated, "{refused:?}");
    info(&mut h, OTHER, None, "SELECT 3")
        .await
        .expect("another principal");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_fetch_ends_with_its_session_and_not_with_the_revocation() {
    for end_session in [false, true] {
        let mut h = start(FlightSqlConfig::default()).await;
        let (i, cookie) = info(&mut h, OPS, None, ROWS).await.expect("info");
        let mut stream = open_fetch(&mut h, cookie.as_deref(), ticket(&i)).await;
        wait_busy(&h, 2).await;
        h.auth
            .revoke(&[Revoke::Principal("ops")], None)
            .expect("revoke");
        if end_session {
            let open = h.runtime.session_infos();
            let theirs = open
                .iter()
                .find(|s| s.principal == "ops" && s.state == "active")
                .expect("the fetch's session");
            assert_eq!(
                h.runtime
                    .kill_session(&theirs.session_id, CancelReason::Admin),
                Some(1)
            );
        }
        let ended = timeout(Duration::from_secs(60), async {
            while stream.message().await?.is_some() {}
            Ok::<(), Status>(())
        })
        .await
        .expect("the fetch ends");
        assert_eq!(ended.is_err(), end_session, "{ended:?}");
        wait_busy(&h, 0).await;
    }
}
