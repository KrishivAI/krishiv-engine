// SPDX-License-Identifier: Apache-2.0
//! The platform's session-open check on Flight SQL (MCP-E3 PR 1, SES-E1a): the session a call
//! creates is checked first; a denial is `PERMISSION_DENIED` (`KRISHIV_COMPUTE_RUN_REQUIRED`) and
//! `platformd` away `UNAVAILABLE` (`KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE`), neither leaving a
//! session; a cookie's existing session is not asked again.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::future::BoxFuture;
use krishiv_connect_server::auth::session_open::{
    AccessCheckAnswer, AccessCheckRequest, DenyReason, PlatformAway,
};
use krishiv_connect_server::auth::{SessionOpenCheck, SessionOpenGate};
use tonic::Code;

use super::{FlightSqlConfig, Harness, OPS, OTHER, Setup, info, start_with};

/// Denies `other`; away while `away` is set.
#[derive(Debug, Default)]
struct Platform {
    away: AtomicBool,
    calls: AtomicUsize,
}

impl SessionOpenCheck for Platform {
    fn check<'a>(
        &'a self,
        request: &'a AccessCheckRequest,
    ) -> BoxFuture<'a, Result<AccessCheckAnswer, PlatformAway>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let answer = if self.away.load(Ordering::SeqCst) {
            Err(PlatformAway::new("stub away"))
        } else if request.subject.name == "other" {
            Ok(AccessCheckAnswer::Denied(DenyReason::NoRun))
        } else {
            Ok(AccessCheckAnswer::Allowed {
                principal: None,
                actor: None,
                delegated_by: None,
                acting_app: None,
                grant: None,
            })
        };
        Box::pin(async move { answer })
    }
}

async fn gated() -> (Harness, Arc<Platform>) {
    let platform = Arc::new(Platform::default());
    let gate = SessionOpenGate::new(Arc::clone(&platform) as Arc<dyn SessionOpenCheck>, "cmp-1")
        .with_cache_capacity(0);
    let h = start_with(
        FlightSqlConfig::default(),
        Setup {
            gate: Some(Arc::new(gate)),
            ..Setup::default()
        },
    )
    .await;
    (h, platform)
}

fn class(status: &tonic::Status) -> String {
    status
        .metadata()
        .get("x-krishiv-error-class")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_allowed_caller_opens_and_its_cookie_session_is_not_asked_again() {
    let (mut h, platform) = gated().await;
    let (_, cookie) = info(&mut h, OPS, None, "SELECT 1").await.expect("open");
    let cookie = cookie.expect("cookie");
    info(&mut h, OPS, Some(&cookie), "SELECT 2")
        .await
        .expect("same session");
    assert_eq!(platform.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_denied_caller_gets_permission_denied_and_no_session() {
    let (mut h, platform) = gated().await;
    let e = info(&mut h, OTHER, None, "SELECT 1")
        .await
        .expect_err("denied");
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    assert_eq!(class(&e), "KRISHIV_COMPUTE_RUN_REQUIRED");
    assert_eq!(h.flight.session_count(), 0);
    assert_eq!(h.manager.counts().live, 0);
    assert_eq!(platform.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn platformd_away_is_unavailable() {
    let (mut h, platform) = gated().await;
    platform.away.store(true, Ordering::SeqCst);
    let e = info(&mut h, OPS, None, "SELECT 1").await.expect_err("away");
    assert_eq!(e.code(), Code::Unavailable, "{e:?}");
    assert_eq!(class(&e), "KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE");
    assert_eq!(h.manager.counts().live, 0);
}
