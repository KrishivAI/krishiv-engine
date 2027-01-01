// SPDX-License-Identifier: Apache-2.0
//! The `external` provider against an in-process `krishiv.access.v1` service.

use std::sync::Mutex;

use krishiv_common::config::Config;
use krishiv_common::secret::OptionValue;
use krishiv_session::PrincipalKind;

use super::*;

/// What the fake service received: each request with its `authorization` header.
type Seen = Arc<Mutex<Vec<(pb::CheckRequest, Option<String>)>>>;

/// How the fake service answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Allow every table whose name does not start with `secret`, deny the rest.
    Rule,
    /// Answer one decision too few.
    Short,
    /// Answer an enum value no build knows.
    Unknown,
    /// Answer after the client's deadline.
    Slow,
    /// Fail the call.
    Fail,
    /// Fail the first call, answer by the rule after it.
    FailOnce,
    /// Answer by the rule, each call under a policy version one higher than the last.
    Moving,
    /// The first call answers by the rule under the version; every later call denies everything
    /// under the next version (a revocation between the stage's prefetch and its checks).
    Revoke,
    /// Answer by the rule; a call that asks about a table named `old` reports the version, every
    /// other call the next one.
    OldTable,
    /// `ALLOW_WITH` for tables named `rows*` (filter `a > 1`, mask of `b`), with a policy that is
    /// missing (`nopolicy*`), given twice (`twice*`) or does not parse (`broken*`), and a
    /// plain `ALLOW` that carries a policy for tables named `plainallow*`.
    Filtered,
}

struct Fake {
    mode: Mode,
    version: u64,
    requests: Seen,
    calls: std::sync::atomic::AtomicU64,
}

fn allows(item: &pb::Item) -> bool {
    match item.securable.as_ref().and_then(|s| s.kind.as_ref()) {
        Some(pb::securable::Kind::Table(t)) => !t.name.starts_with("secret"),
        Some(pb::securable::Kind::Column(c)) => c.column != "ssn",
        Some(pb::securable::Kind::Path(p)) => p.starts_with("s3://lake/"),
        Some(_) => true,
        None => false,
    }
}

#[tonic::async_trait]
impl AccessPolicyService for Fake {
    async fn check(
        &self,
        request: tonic::Request<pb::CheckRequest>,
    ) -> Result<tonic::Response<pb::CheckResponse>, tonic::Status> {
        let auth = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let message = request.into_inner();
        self.requests.lock().unwrap().push((message.clone(), auth));
        let mut decisions: Vec<i32> = message
            .items
            .iter()
            .map(|i| {
                if allows(i) {
                    pb::Decision::Allow.into()
                } else {
                    pb::Decision::Deny.into()
                }
            })
            .collect();
        let mut policies = Vec::new();
        if matches!(self.mode, Mode::Filtered) {
            for (i, item) in message.items.iter().enumerate() {
                let Some(pb::securable::Kind::Table(t)) =
                    item.securable.as_ref().and_then(|s| s.kind.as_ref())
                else {
                    continue;
                };
                let policy = |filter: &str| pb::RowColumnPolicy {
                    item: u32::try_from(i).unwrap(),
                    row_filter: filter.to_owned(),
                    column_masks: [("b".to_owned(), "0".to_owned())].into_iter().collect(),
                };
                let n = ["rows", "nopolicy", "twice", "broken", "blank"]
                    .iter()
                    .position(|p| t.name.starts_with(p));
                if n.is_some() {
                    decisions[i] = pb::Decision::AllowWith.into();
                }
                match n {
                    Some(0) => policies.push(policy("a > 1")),
                    Some(2) => {
                        policies.push(policy("a > 1"));
                        policies.push(policy("a > 2"));
                    }
                    Some(3) => policies.push(policy("a >")),
                    Some(4) => policies.push(policy("  ")),
                    _ if t.name.starts_with("plainallow") => policies.push(policy("a > 1")),
                    _ if t.name.starts_with("stray") => policies.push(pb::RowColumnPolicy {
                        item: u32::try_from(message.items.len()).unwrap(),
                        ..policy("a > 1")
                    }),
                    _ => {}
                }
            }
        }
        match self.mode {
            Mode::Rule | Mode::Moving | Mode::OldTable | Mode::Filtered => {}
            Mode::Revoke => {
                if self.calls.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                    decisions.fill(pb::Decision::Deny.into());
                }
            }
            Mode::Short => {
                decisions.pop();
            }
            Mode::Unknown => decisions.iter_mut().for_each(|d| *d = 99),
            Mode::Slow => tokio::time::sleep(Duration::from_secs(2)).await,
            Mode::Fail => return Err(tonic::Status::unavailable("down")),
            Mode::FailOnce => {
                if self.requests.lock().unwrap().len() <= 1 {
                    return Err(tonic::Status::unavailable("down"));
                }
            }
        }
        let call = self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let policy_version = match self.mode {
            Mode::Moving => self.version + call,
            Mode::Revoke if call > 0 => self.version + 1,
            Mode::OldTable
                if message.items.iter().any(|i| {
                    matches!(
                        i.securable.as_ref().and_then(|s| s.kind.as_ref()),
                        Some(pb::securable::Kind::Table(t)) if t.name == "old"
                    )
                }) =>
            {
                self.version
            }
            Mode::OldTable => self.version + 1,
            _ => self.version,
        };
        Ok(tonic::Response::new(pb::CheckResponse {
            decisions,
            policy_version,
            policies,
        }))
    }

    async fn version(
        &self,
        _: tonic::Request<pb::VersionRequest>,
    ) -> Result<tonic::Response<pb::VersionResponse>, tonic::Status> {
        Ok(tonic::Response::new(pb::VersionResponse {
            policy_version: self.version + 1,
        }))
    }
}

struct Service {
    access: Arc<ExternalAccess>,
    requests: Seen,
    _server: tokio::task::JoinHandle<()>,
}

impl Service {
    fn requests(&self) -> Vec<(pb::CheckRequest, Option<String>)> {
        self.requests.lock().unwrap().clone()
    }
}

async fn serve(mode: Mode, token: Option<&str>) -> Service {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Fake {
        mode,
        version: 41,
        requests: Arc::clone(&requests),
        calls: std::sync::atomic::AtomicU64::new(0),
    };
    let incoming =
        tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(AccessPolicyServer::new(fake))
            .serve_with_incoming(incoming)
            .await;
    });
    let channel = Endpoint::parse(&format!("http://{addr}"))
        .unwrap()
        .channel()
        .unwrap();
    let token = token.map(|t| format!("Bearer {t}").try_into().unwrap());
    // Only `Slow` tests the deadline (its reply waits 2 s). Every other mode answers at once, so
    // its deadline is far above any scheduling delay: on a loaded host (the pre-push hook runs the
    // workspace in parallel) a 500 ms deadline failed the first call closed and the test saw one
    // call fewer, or an untrusted version.
    let deadline = match mode {
        Mode::Slow => Duration::from_millis(500),
        _ => Duration::from_secs(30),
    };
    Service {
        access: ExternalAccess::over(AccessPolicyClient::new(channel), deadline, token, false),
        requests,
        _server: server,
    }
}

fn ident(name: &str) -> krishiv_plan::analyzer::TableIdent {
    krishiv_plan::analyzer::TableIdent {
        catalog: "spark_catalog".to_owned(),
        namespace: vec!["default".to_owned()],
        name: name.to_owned(),
    }
}

fn table(name: &str) -> Securable {
    Securable::Table(ident(name))
}

fn ana() -> Principal {
    let mut p = Principal::new("ana", PrincipalKind::User);
    p.groups = vec!["eng".to_owned()];
    p.tenant = Some("acme".to_owned());
    p.delegated_by = Some("etl".to_owned());
    p
}

fn allowed(d: &AccessDecision) -> bool {
    matches!(d, AccessDecision::Allow)
}

#[tokio::test]
async fn the_service_decides_each_pair() {
    let s = serve(Mode::Rule, Some("t0ken")).await;
    let policy = s.access.policy();
    let p = ana();
    assert!(allowed(
        &policy
            .check(&p, &table("t"), Privilege::Select)
            .await
            .unwrap()
    ));
    assert!(!allowed(
        &policy
            .check(&p, &table("secret_t"), Privilege::Select)
            .await
            .unwrap()
    ));
    let requests = s.requests();
    assert_eq!(requests.len(), 2);
    let (first, auth) = &requests[0];
    assert_eq!(auth.as_deref(), Some("Bearer t0ken"));
    let who = first.principal.as_ref().unwrap();
    assert_eq!(who.name, "ana");
    assert_eq!(who.groups, vec!["eng".to_owned()]);
    assert_eq!(who.tenant, "acme");
    assert_eq!(who.delegated_by, "etl");
    assert_eq!(who.kind, i32::from(pb::PrincipalKind::User));
    assert_eq!(first.items[0].privilege, i32::from(pb::Privilege::Select));
    // The version a response carried is the policy's.
    assert_eq!(policy.version(), PolicyVersion(41));
    assert_eq!(policy.refusal_label(), Some("external"));
}

/// E14: an `ALLOW_WITH` with exactly one policy that parses is the analyzer's `AllowWith`, from a
/// check and from a prefetch alike; anything else about it is a denial.
#[tokio::test]
async fn a_row_filter_and_masks_reach_the_analyzer() {
    let s = serve(Mode::Filtered, None).await;
    let policy = s.access.policy();
    let p = ana();
    let expect_policy = |d: AccessDecision| match d {
        AccessDecision::AllowWith(rc) => {
            assert!(rc.row_filter.is_some());
            assert_eq!(rc.column_masks.keys().collect::<Vec<_>>(), ["b"]);
        }
        other => panic!("{other:?}"),
    };
    expect_policy(
        policy
            .check(&p, &table("rows"), Privilege::Select)
            .await
            .unwrap(),
    );
    for name in ["nopolicy", "twice", "broken", "blank", "plainallow"] {
        let d = policy
            .check(&p, &table(name), Privilege::Select)
            .await
            .unwrap();
        assert!(matches!(d, AccessDecision::Deny { .. }), "{name}: {d:?}");
    }
    // Only a table's `Select` may be filtered.
    let d = policy
        .check(&p, &table("rows"), Privilege::Modify)
        .await
        .unwrap();
    assert!(matches!(d, AccessDecision::Deny { .. }), "{d:?}");
    // A prefetched answer keeps its policy.
    let items = [(table("rows2"), Privilege::Select)];
    policy.prefetch(&p, &items).await;
    let calls = s.requests().len();
    expect_policy(
        policy
            .check(&p, &table("rows2"), Privilege::Select)
            .await
            .unwrap(),
    );
    assert_eq!(s.requests().len(), calls, "answered from the prefetch");
}

#[tokio::test]
async fn a_prefetch_overtaken_by_a_later_one_stores_nothing() {
    use futures::FutureExt as _;
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let p = ana();
    let first = [(table("a"), Privilege::Select)];
    let second = [(table("b"), Privilege::Select)];
    // The first prefetch starts its call and waits for the service ...
    let mut early = policy.prefetch(&p, &first);
    assert!(
        (&mut early).now_or_never().is_none(),
        "the call is in flight"
    );
    // ... a later stage's prefetch starts and finishes meanwhile ...
    policy.prefetch(&p, &second).await;
    // ... and the first one's answers, arriving last, are dropped.
    early.await;
    assert_eq!(s.access.calls(), 2);
    let b = policy
        .check(&p, &table("b"), Privilege::Select)
        .await
        .unwrap();
    assert!(matches!(b, AccessDecision::Allow), "{b:?}");
    assert_eq!(s.access.calls(), 2, "the later stage's answer is kept");
    let a = policy
        .check(&p, &table("a"), Privilege::Select)
        .await
        .unwrap();
    assert!(matches!(a, AccessDecision::Allow), "{a:?}");
    assert_eq!(s.access.calls(), 3, "the overtaken answer was not stored");
}

#[tokio::test]
async fn a_prefetch_is_one_call_and_answers_each_pair_once() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let p = ana();
    let items = vec![
        (table("a"), Privilege::Select),
        (table("secret_b"), Privilege::Select),
        (Securable::System("cluster".to_owned()), Privilege::Manage),
    ];
    policy.prefetch(&p, &items).await;
    assert_eq!(s.access.calls(), 1);
    // `System(..)` is not the service's by default: never sent.
    assert_eq!(s.requests()[0].0.items.len(), 2);
    assert!(allowed(
        &policy
            .check(&p, &table("a"), Privilege::Select)
            .await
            .unwrap()
    ));
    assert!(!allowed(
        &policy
            .check(&p, &table("secret_b"), Privilege::Select)
            .await
            .unwrap()
    ));
    assert_eq!(s.access.calls(), 1, "both answered from the prefetch");
    // Each prefetched answer serves one check: the next asks again.
    policy
        .check(&p, &table("a"), Privilege::Select)
        .await
        .unwrap();
    assert_eq!(s.access.calls(), 2);
    // Another principal never reads ana's answers.
    policy.prefetch(&p, &items[..1]).await;
    let bob = Principal::new("bob", PrincipalKind::User);
    policy
        .check(&bob, &table("a"), Privilege::Select)
        .await
        .unwrap();
    assert_eq!(s.access.calls(), 4);
    // A securable it does not decide is refused locally.
    let d = policy
        .check(
            &p,
            &Securable::System("cluster".to_owned()),
            Privilege::Manage,
        )
        .await
        .unwrap();
    assert!(!allowed(&d));
    assert_eq!(s.access.calls(), 4);
}

#[tokio::test]
async fn a_large_prefetch_is_split_into_calls_of_the_cap() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let items: Vec<_> = (0..MAX_ITEMS_PER_CHECK + 3)
        .map(|i| (table(&format!("t{i}")), Privilege::Select))
        .collect();
    policy.prefetch(&ana(), &items).await;
    let sizes: Vec<usize> = s.requests().iter().map(|(r, _)| r.items.len()).collect();
    assert_eq!(sizes, vec![MAX_ITEMS_PER_CHECK, 3]);
}

#[tokio::test]
async fn a_prefetch_asks_no_more_pairs_than_the_memo_keeps() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let items: Vec<_> = (0..MEMO_LIMIT + 5)
        .map(|i| (table(&format!("t{i}")), Privilege::Select))
        .collect();
    policy.prefetch(&ana(), &items).await;
    let asked: usize = s.requests().iter().map(|(r, _)| r.items.len()).sum();
    assert_eq!(asked, MEMO_LIMIT);
    // A pair past the bound is asked alone.
    let before = s.access.calls();
    let (last, privilege) = items.last().cloned().unwrap();
    policy.check(&ana(), &last, privilege).await.unwrap();
    assert_eq!(s.access.calls(), before + 1);
}

#[tokio::test]
async fn every_failure_is_a_denial() {
    for mode in [Mode::Short, Mode::Unknown, Mode::Slow, Mode::Fail] {
        let s = serve(mode, None).await;
        let policy = s.access.policy();
        let p = ana();
        let d = policy
            .check(&p, &table("t"), Privilege::Select)
            .await
            .unwrap();
        assert!(matches!(d, AccessDecision::Deny { .. }), "{mode:?}: {d:?}");
        policy
            .prefetch(
                &p,
                &[
                    (table("t"), Privilege::Select),
                    (table("u"), Privilege::Select),
                ],
            )
            .await;
        for name in ["t", "u"] {
            let d = policy
                .check(&p, &table(name), Privilege::Select)
                .await
                .unwrap();
            assert!(
                matches!(d, AccessDecision::Deny { .. }),
                "{mode:?} prefetched {name}: {d:?}"
            );
        }
    }
}

/// A response with the wrong number of decisions is a failed call: the version it names is not
/// trusted, so no analysis made under it is reused.
#[tokio::test]
async fn a_wrong_length_answer_leaves_the_version_untrusted() {
    let s = serve(Mode::Short, None).await;
    let d = s
        .access
        .policy()
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(matches!(d, AccessDecision::Deny { .. }), "{d:?}");
    let v = s.access.current_version();
    assert_ne!(v.0, 41);
    assert_ne!(v.0 & (1 << 63), 0, "{v:?}");
}

/// E14: a policy for an item that was not asked about denies the whole answer: the `ALLOW` it was
/// meant for would otherwise read every row. The answer is a failed call, so its version is not
/// trusted either.
#[tokio::test]
async fn a_policy_for_an_unknown_item_denies_the_whole_answer() {
    let s = serve(Mode::Filtered, None).await;
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    s.access
        .report_to(move |state| sink.lock().unwrap().push(state));
    let policy = s.access.policy();
    let items = [
        (table("plain"), Privilege::Select),
        (table("rows"), Privilege::Select),
        (table("stray"), Privilege::Select),
    ];
    policy.prefetch(&ana(), &items).await;
    assert_eq!(s.requests().len(), 1);
    assert_eq!(
        *told.lock().unwrap(),
        [ServiceState::Failing(CallFailure::PolicyItem)]
    );
    let v = s.access.current_version();
    assert_ne!(v.0 & (1 << 63), 0, "{v:?}");
    let d = policy
        .check(&ana(), &table("stray"), Privilege::Select)
        .await
        .unwrap();
    assert!(matches!(d, AccessDecision::Deny { .. }), "{d:?}");
    // The other items of a malformed answer are denied with it.
    let (answers, version, _) = s.access.decide_versioned(&ana(), &items).await;
    assert!(
        answers
            .iter()
            .all(|d| matches!(d, AccessDecision::Deny { .. })),
        "{answers:?}"
    );
    assert_eq!(version, None);
}

/// A prefetch whose calls report two policy versions keeps none of their answers: each check
/// asks the service again.
#[tokio::test]
async fn a_prefetch_across_a_version_change_keeps_nothing() {
    let s = serve(Mode::Moving, None).await;
    let policy = s.access.policy();
    let items: Vec<_> = (0..MAX_ITEMS_PER_CHECK + 1)
        .map(|i| (table(&format!("t{i}")), Privilege::Select))
        .collect();
    policy.prefetch(&ana(), &items).await;
    assert_eq!(s.requests().len(), 2);
    let d = policy
        .check(&ana(), &table("t0"), Privilege::Select)
        .await
        .unwrap();
    assert!(allowed(&d), "{d:?}");
    assert_eq!(s.requests().len(), 3, "the check asked the service itself");
}

/// A check that learns of a newer policy version than the stage's prefetch drops the prefetched
/// answers left (a revoked allow is not served from them), and the analysis that took allows
/// from both versions gets an untrusted version: no cached analysis carries mixed allows.
#[tokio::test]
async fn a_version_change_after_the_prefetch_drops_its_answers() {
    let s = serve(Mode::Revoke, None).await;
    let policy = s.access.policy();
    let items: Vec<_> = ["t0", "t1"]
        .iter()
        .map(|t| (table(t), Privilege::Select))
        .collect();
    AnalysisStage::scope(async {
        policy.prefetch(&ana(), &items).await;
        assert_eq!(s.requests().len(), 1);
        let check = |t: &'static str| {
            let policy = &policy;
            async move { policy.check(&ana(), &table(t), Privilege::Select).await }
        };
        // Answered by the prefetch (version 41).
        assert!(allowed(&check("t0").await.unwrap()));
        assert_eq!(s.requests().len(), 1);
        assert_eq!(policy.version().0, 41);
        // A pair the prefetch did not ask: the service answers under version 42.
        assert!(!allowed(&check("t2").await.unwrap()));
        assert_eq!(s.requests().len(), 2);
        // t1's prefetched allow (version 41) is gone: the service is asked and revokes it.
        let d = check("t1").await.unwrap();
        assert!(!allowed(&d), "{d:?}");
        assert_eq!(s.requests().len(), 3, "the check asked the service itself");
        let v = policy.version();
        assert_ne!(v.0 & (1 << 63), 0, "mixed stage: {v:?}");
        assert_ne!(policy.version(), v, "a fresh value each time");
    })
    .await;
    // The next analysis starts clean: one version again.
    AnalysisStage::scope(async {
        policy.prefetch(&ana(), &items[..1]).await;
        assert_eq!(policy.version().0, 42);
    })
    .await;
    // Outside any analysis the version is the service's.
    assert_eq!(policy.version().0, 42);
}

/// Outside any analysis too, a check that learns of a newer policy version drops the prefetched
/// answers left: a revoked allow is not served from them (review nit on #1154).
#[tokio::test]
async fn a_version_change_drops_the_outside_prefetch() {
    let s = serve(Mode::Revoke, None).await;
    let policy = s.access.policy();
    let items: Vec<_> = ["t0", "t1"]
        .iter()
        .map(|t| (table(t), Privilege::Select))
        .collect();
    policy.prefetch(&ana(), &items).await;
    assert_eq!(s.requests().len(), 1);
    let check = |t: &'static str| {
        let policy = &policy;
        async move { policy.check(&ana(), &table(t), Privilege::Select).await }
    };
    // Answered by the prefetch (version 41).
    assert!(allowed(&check("t0").await.unwrap()));
    assert_eq!(s.requests().len(), 1);
    // A pair the prefetch did not ask: the service answers under version 42.
    assert!(!allowed(&check("t2").await.unwrap()));
    assert_eq!(s.requests().len(), 2);
    // t1's prefetched allow (version 41) is gone: the service is asked and revokes it.
    let d = check("t1").await.unwrap();
    assert!(!allowed(&d), "{d:?}");
    assert_eq!(s.requests().len(), 3, "the check asked the service itself");
    assert_eq!(policy.version().0, 42);
}

/// Review 8976a61d1 (a): a `check` that finishes while a prefetch waits for the service records
/// its version first; the prefetch's answer, under another version, then merges with it: the
/// stage is mixed and the prefetched answers are not kept (they are never overwritten as one
/// version).
#[tokio::test]
async fn a_check_during_a_prefetch_under_another_version_mixes_the_stage() {
    use futures::FutureExt as _;
    let s = serve(Mode::Moving, None).await;
    let policy = s.access.policy();
    let p = ana();
    let items = [(table("a"), Privilege::Select)];
    // The untrusted version is per analysis (outside one it is the service's).
    AnalysisStage::scope(async {
        let mut prefetch = policy.prefetch(&p, &items);
        assert!(
            (&mut prefetch).now_or_never().is_none(),
            "the call is in flight"
        );
        // Each call answers under the next version, so the check's and the prefetch's differ.
        let b = policy
            .check(&p, &table("b"), Privilege::Select)
            .await
            .unwrap();
        assert!(allowed(&b), "{b:?}");
        prefetch.await;
        assert_eq!(s.access.calls(), 2);
        let v = policy.version();
        assert_ne!(
            v.0 & (1 << 63),
            0,
            "a stage with two versions is untrusted: {v:?}"
        );
        // The prefetched answer was not kept: the check asks the service.
        policy
            .check(&p, &table("a"), Privilege::Select)
            .await
            .unwrap();
        assert_eq!(s.access.calls(), 3, "the prefetch's answers were dropped");
    })
    .await;
}

/// A prefetch that answers under the stage's latest version keeps no allow once the stage is
/// already mixed: two checks during the prefetch saw two versions, and a later check of a
/// prefetched pair asks the service rather than take the prefetch's answer.
#[tokio::test]
async fn a_prefetch_into_a_mixed_stage_keeps_no_answer() {
    use futures::FutureExt as _;
    let s = serve(Mode::OldTable, None).await;
    let policy = s.access.policy();
    let p = ana();
    let items = [(table("a"), Privilege::Select)];
    // The untrusted version is per analysis (outside one it is the service's).
    AnalysisStage::scope(async {
        let mut prefetch = policy.prefetch(&p, &items);
        assert!(
            (&mut prefetch).now_or_never().is_none(),
            "the call is in flight"
        );
        // `old` reports the version, `b` the next one: the stage is mixed under the next version.
        policy
            .check(&p, &table("old"), Privilege::Select)
            .await
            .unwrap();
        policy
            .check(&p, &table("b"), Privilege::Select)
            .await
            .unwrap();
        // The prefetch reports the next version too, the one the stage saw last.
        prefetch.await;
        assert_eq!(s.access.calls(), 3);
        assert_ne!(policy.version().0 & (1 << 63), 0, "the stage is mixed");
        policy
            .check(&p, &table("a"), Privilege::Select)
            .await
            .unwrap();
        assert_eq!(s.access.calls(), 4, "the prefetch's answers were dropped");
    })
    .await;
}

/// Checks that all report one version keep the version trusted.
#[tokio::test]
async fn checks_under_one_version_keep_it_trusted() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    for t in ["t0", "t1", "secret"] {
        policy
            .check(&ana(), &table(t), Privilege::Select)
            .await
            .unwrap();
    }
    assert_eq!(policy.version().0, 41);
}

#[tokio::test]
async fn a_service_that_is_down_denies() {
    // Nothing listens on a port just freed.
    let addr = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let channel = Endpoint::parse(&format!("http://{addr}"))
        .unwrap()
        .channel()
        .unwrap();
    let access = ExternalAccess::over(
        AccessPolicyClient::new(channel),
        Duration::from_millis(200),
        None,
        false,
    );
    let d = access
        .policy()
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(!allowed(&d));
}

#[tokio::test]
async fn system_securables_are_sent_only_when_configured() {
    let s = serve(Mode::Rule, None).await;
    let system = ExternalAccess::over(
        s.access.client.clone(),
        Duration::from_millis(500),
        None,
        true,
    );
    let d = system
        .policy()
        .check(
            &ana(),
            &Securable::System("cluster".to_owned()),
            Privilege::Manage,
        )
        .await
        .unwrap();
    assert!(allowed(&d));
    assert_eq!(system.calls(), 1);
}

#[tokio::test]
async fn paths_go_without_credentials() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    for (path, sent) in [
        // User info leaves every URL.
        ("s3://key:Canary-7f3a9c@lake/data", "s3://lake/data"),
        // An http(s) URL's query and fragment are the request's (a signature), not the object's.
        (
            "https://u:Canary-7f3a9c@store.example.com/lake/x?sig=Canary-2b1d#frag",
            "https://store.example.com/lake/x",
        ),
    ] {
        let path = Securable::Path(OptionValue::from_user("path", path));
        policy
            .check(&ana(), &path, Privilege::Select)
            .await
            .unwrap();
        let last = format!("{:?}", s.requests().last().unwrap().0);
        assert!(!last.contains("Canary"), "{last}");
        assert!(last.contains(sent), "{last}");
    }
    // A local path or an object key keeps `?` and `#`: they are part of the name read.
    for name in ["/data/reports/q3#board.csv", "s3://lake/pub/x?draft"] {
        let path = Securable::Path(OptionValue::from_user("path", name));
        policy
            .check(&ana(), &path, Privilege::Select)
            .await
            .unwrap();
        let last = format!("{:?}", s.requests().last().unwrap().0);
        assert!(last.contains(name), "{last}");
    }
}

#[tokio::test]
async fn an_untrusted_version_never_repeats() {
    // Nothing reported yet: every call is a new value, so no analysis keyed by it is reused.
    let s = serve(Mode::Fail, None).await;
    let policy = s.access.policy();
    let a = policy.version();
    let b = policy.version();
    assert_ne!(a, b);
    assert!(a.0 >= 1 << 63 && b.0 >= 1 << 63);
    // A trusted version holds until a call fails; a lower one replaces it (a restarted service).
    s.access.note_version(5);
    s.access.note_version(7);
    assert_eq!(s.access.current_version(), PolicyVersion(7));
    s.access.note_version(5);
    assert_eq!(s.access.current_version(), PolicyVersion(5));
    s.access.note_version(7);
    policy
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert_ne!(
        s.access.current_version(),
        PolicyVersion(7),
        "the failed check"
    );
    s.access.note_version(0);
    assert_ne!(s.access.current_version(), s.access.current_version());
    s.access.note_version(1 << 63);
    assert!(s.access.current_version().0 >= 1 << 63);
    assert_ne!(s.access.current_version(), s.access.current_version());
}

#[tokio::test]
async fn an_answer_older_than_the_last_recorded_call_is_ignored() {
    // Review D3: a slow answer of an earlier call never replaces a later call's version.
    let s = serve(Mode::Fail, None).await;
    let early = s.access.begin_call();
    let late = s.access.begin_call();
    s.access.note(late, Ok(9), true);
    s.access.note(early, Ok(4), true);
    assert_eq!(s.access.current_version(), PolicyVersion(9));
    s.access.note(early, Err(CallFailure::Timeout), true);
    assert_eq!(
        s.access.current_version(),
        PolicyVersion(9),
        "an earlier failure"
    );
}

/// Without the order of `Check`s, the older failure here would be reported: nothing was reported
/// before it that could suppress it.
#[tokio::test]
async fn an_earlier_checks_late_failure_starts_no_outage() {
    let s = serve(Mode::Fail, None).await;
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    s.access
        .report_to(move |state| sink.lock().unwrap().push(state));
    let early = s.access.begin_call();
    let late = s.access.begin_call();
    s.access.note(late, Ok(9), true);
    s.access.note(early, Err(CallFailure::DecisionCount), true);
    assert_eq!(*told.lock().unwrap(), []);
}

/// A `Version` call that finished first never hides what an earlier `Check` has to tell the host;
/// among `Check` calls, an earlier one's late outcome is still ignored.
#[tokio::test]
async fn a_later_version_call_never_drops_a_checks_report() {
    let s = serve(Mode::Fail, None).await;
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    s.access
        .report_to(move |state| sink.lock().unwrap().push(state));
    let check = s.access.begin_call();
    let version = s.access.begin_call();
    s.access.note(version, Ok(9), false);
    s.access.note(check, Err(CallFailure::Timeout), true);
    assert_eq!(
        s.access.current_version(),
        PolicyVersion(9),
        "the earlier failure leaves the later version"
    );
    // The end of the outage too.
    let check = s.access.begin_call();
    let version = s.access.begin_call();
    s.access.note(version, Err(CallFailure::Timeout), false);
    s.access.note(check, Ok(4), true);
    assert_eq!(
        *told.lock().unwrap(),
        [
            ServiceState::Failing(CallFailure::Timeout),
            ServiceState::Answering
        ]
    );
}

#[tokio::test]
async fn a_stale_version_is_not_trusted() {
    // Review D4: after an idle spell the first statement gets no reusable version.
    let s = serve(Mode::Fail, None).await;
    s.access.note_version(7);
    s.access
        .noted
        .lock()
        .unwrap()
        .at
        .replace(Instant::now() - VERSION_STALE - Duration::from_millis(1));
    let v = s.access.current_version();
    assert!(v.0 >= 1 << 63, "{v:?}");
}

#[tokio::test]
async fn a_prefetched_answer_is_for_the_principal_it_was_asked_for() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let via_etl = ana();
    let mut via_adhoc = ana();
    via_adhoc.delegated_by = Some("adhoc".to_owned());
    policy
        .prefetch(&via_etl, &[(table("t"), Privilege::Select)])
        .await;
    policy
        .check(&via_adhoc, &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert_eq!(s.access.calls(), 2, "another delegate asks again");
    // The next prefetch drops what the last one left.
    policy
        .prefetch(&via_etl, &[(table("u"), Privilege::Select)])
        .await;
    policy
        .check(&via_etl, &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert_eq!(s.access.calls(), 4);
}

#[tokio::test]
async fn the_version_is_refreshed_in_the_background() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let done = s.access.version_done.notified();
    tokio::pin!(done);
    done.as_mut().enable();
    // The first read starts the background call and has no answer yet.
    assert_ne!(policy.version(), PolicyVersion(42));
    // Woken when the call has recorded its answer; the bound only stops a hung test.
    tokio::time::timeout(Duration::from_secs(30), done)
        .await
        .expect("the background call finished");
    assert_eq!(policy.version(), PolicyVersion(42));
}

#[test]
fn denials_are_counted() {
    let channel = Endpoint::parse("http://127.0.0.1:1").unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let _guard = rt.enter();
    let access = ExternalAccess::over(
        AccessPolicyClient::new(channel.channel().unwrap()),
        Duration::from_millis(100),
        None,
        false,
    );
    access
        .policy()
        .denied(&ana(), &table("t"), Privilege::Select);
    assert_eq!(access.denials(), 1);
}

#[test]
fn endpoints_are_checked() {
    for ok in [
        "https://policy.example.com",
        "https://policy.example.com:8443/",
        "http://127.0.0.1:9000",
        "http://[::1]:9000",
    ] {
        Endpoint::parse(ok).unwrap_or_else(|e| panic!("{ok}: {e}"));
    }
    #[cfg(unix)]
    Endpoint::parse("unix:/run/krishiv/policy.sock").unwrap();
    for bad in [
        "http://policy.example.com",
        "http://10.0.0.1:9000",
        // A name is resolved when the channel connects: not provably loopback.
        "http://localhost:9000",
        // No host, a token in the query: the error still echoes nothing.
        "https://?token=Canary-7f3a9c",
        "https:///Canary-7f3a9c",
        "https://u:Canary-7f3a9c@policy.example.com",
        "https://policy.example.com/?token=Canary-7f3a9c",
        "ftp://policy.example.com",
        "unix:relative.sock",
        "policy.example.com",
        "https://",
        "svc:Canary-7f3a9c@policy.example.com:443",
    ] {
        let e = Endpoint::parse(bad).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{bad}"
        );
        assert!(!e.to_string().contains("Canary"), "{bad}: {e}");
    }
}

#[test]
fn the_config_is_read_and_refused_as_documented() {
    let config = |pairs: &[(&str, &str)]| {
        let mut c = Config::new();
        for (k, v) in pairs {
            c.set(k, v).unwrap();
        }
        c
    };
    let c = ExternalConfig::from_config(&config(&[
        ("krishiv.access.external.endpoint", "http://127.0.0.1:9"),
        ("krishiv.access.external.securables", " Data "),
        ("krishiv.access.external.timeout", "1s"),
    ]))
    .unwrap();
    assert!(!c.system);
    assert_eq!(c.timeout, Duration::from_secs(1));
    assert!(c.token.is_none());
    let c = ExternalConfig::from_config(&config(&[(
        "krishiv.access.external.endpoint",
        "http://127.0.0.1:9",
    )]))
    .unwrap();
    assert!(!c.system);
    assert_eq!(c.timeout, Duration::from_millis(200));
    for pairs in [
        &[][..],
        &[
            ("krishiv.access.external.endpoint", "http://127.0.0.1:9"),
            ("krishiv.access.external.token", "Canary-7f3a9c-literal"),
        ][..],
        &[
            ("krishiv.access.external.endpoint", "http://127.0.0.1:9"),
            ("krishiv.access.external.securables", "data,everything"),
        ][..],
        // Until the admin API and UI guards ask the service too (review M3).
        &[
            ("krishiv.access.external.endpoint", "http://127.0.0.1:9"),
            ("krishiv.access.external.securables", "data,system"),
        ][..],
    ] {
        let e = ExternalConfig::from_config(&config(pairs)).unwrap_err();
        assert!(!e.to_string().contains("Canary"), "{e}");
    }
}

#[test]
fn every_securable_and_privilege_has_a_wire_form() {
    let securables = [
        table("t"),
        Securable::View(ident("v")),
        Securable::Column {
            table: ident("t"),
            column: "a".to_owned(),
        },
        Securable::Function(vec!["f".to_owned()]),
        Securable::Path(OptionValue::from_user("path", "/data")),
        Securable::Namespace(vec!["db".to_owned()]),
        Securable::System("cluster".to_owned()),
        Securable::Secret {
            scope: "s".to_owned(),
        },
        Securable::Connection("c".to_owned()),
    ];
    let privileges = [
        Privilege::Select,
        Privilege::Modify,
        Privilege::Create,
        Privilege::Drop,
        Privilege::Monitor,
        Privilege::Usage,
        Privilege::Browse,
        Privilege::Operate,
        Privilege::Manage,
        Privilege::Impersonate,
    ];
    for s in &securables {
        for p in privileges {
            assert!(convert::known(s, p), "{s} {p:?}");
        }
    }
    // Each privilege goes out as its own number in `access.proto` (`PRIVILEGE_SELECT = 1` ...).
    let wire: Vec<i32> = privileges
        .iter()
        .map(|p| i32::from(convert::privilege(*p)))
        .collect();
    assert_eq!(wire, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], "{privileges:?}");
}

#[test]
fn only_a_url_loses_its_user_info() {
    // Review D5: text before `://` that is no scheme is a local path, sent as written.
    assert_eq!(
        convert::credential_free("s3a://key:secret@bucket/t"),
        "s3a://bucket/t"
    );
    assert_eq!(
        convert::credential_free("https://u@h/p?sig=1"),
        "https://h/p"
    );
    assert_eq!(
        convert::credential_free("/data/x://u@pub/f"),
        "/data/x://u@pub/f"
    );
    assert_eq!(convert::credential_free("1a://u@h/f"), "1a://u@h/f");
}

#[test]
fn a_zero_timeout_is_refused() {
    let mut c = Config::new();
    c.set("krishiv.access.external.endpoint", "http://127.0.0.1:9")
        .unwrap();
    c.set("krishiv.access.external.timeout", "0s").unwrap();
    let e = ExternalConfig::from_config(&c).unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
}

/// The token is read from its reference when the header is made, trimmed, and marked sensitive;
/// a token that is not header text is refused without echoing it.
#[cfg(unix)]
#[test]
fn the_bearer_header_comes_from_the_token_reference() {
    let dir = tempfile::tempdir().unwrap();
    let config = |token: Option<&str>| {
        let mut c = Config::new();
        c.set("krishiv.access.external.endpoint", "http://127.0.0.1:9")
            .unwrap();
        if let Some(t) = token {
            c.set("krishiv.access.external.token", t).unwrap();
        }
        ExternalConfig::from_config(&c).unwrap()
    };
    assert!(config(None).bearer().unwrap().is_none());

    let good = dir.path().join("token");
    std::fs::write(&good, "Canary-7f3a9c\n").unwrap();
    std::fs::set_permissions(&good, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let header = config(Some(&format!("file:{}", good.display())))
        .bearer()
        .unwrap()
        .unwrap();
    assert!(header.is_sensitive());
    assert_eq!(header.to_str().unwrap(), "Bearer Canary-7f3a9c");

    let bad = dir.path().join("bad");
    std::fs::write(&bad, "Canary\n7f3a9c").unwrap();
    std::fs::set_permissions(&bad, std::os::unix::fs::PermissionsExt::from_mode(0o600)).unwrap();
    let e = config(Some(&format!("file:{}", bad.display())))
        .bearer()
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    assert!(!e.to_string().contains("Canary"), "{e}");
}

/// An `https://` endpoint makes a TLS channel without connecting.
#[tokio::test]
async fn an_https_endpoint_makes_a_lazy_channel() {
    Endpoint::parse("https://policy.example.com:8443")
        .unwrap()
        .channel()
        .unwrap();
}

/// A `unix:` endpoint dials the socket: a service that closes the connection is a denial, and so
/// is a socket nobody listens on.
#[cfg(unix)]
#[tokio::test]
async fn a_unix_endpoint_dials_the_socket() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("policy.sock");
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let accepted = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen = Arc::clone(&accepted);
    let _server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            drop(stream);
        }
    });
    for socket in [path.clone(), dir.path().join("absent.sock")] {
        let channel = Endpoint::parse(&format!("unix:{}", socket.display()))
            .unwrap()
            .channel()
            .unwrap();
        let access = ExternalAccess::over(
            AccessPolicyClient::new(channel),
            Duration::from_millis(500),
            None,
            false,
        );
        let d = access
            .policy()
            .check(&ana(), &table("t"), Privilege::Select)
            .await
            .unwrap();
        assert!(!allowed(&d), "{}: {d:?}", socket.display());
    }
    assert!(accepted.load(std::sync::atomic::Ordering::Relaxed) >= 1);
}

/// A fake answering by the rule, as `serve` builds it.
fn rule_fake() -> (Fake, Seen) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fake = Fake {
        mode: Mode::Rule,
        version: 41,
        requests: Arc::clone(&requests),
        calls: std::sync::atomic::AtomicU64::new(0),
    };
    (fake, requests)
}

/// Review m9: the `unix:` endpoint's connector reaches a service on a Unix socket.
#[cfg(unix)]
#[tokio::test]
async fn a_unix_socket_endpoint_reaches_the_service() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("policy.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let incoming = futures::stream::unfold(listener, |l| async move {
        let accepted = l.accept().await.map(|(stream, _)| stream);
        Some((accepted, l))
    });
    let (fake, requests) = rule_fake();
    let _server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(AccessPolicyServer::new(fake))
            .serve_with_incoming(incoming)
            .await;
    });
    let endpoint = Endpoint::parse(&format!("unix:{}", socket.display())).unwrap();
    let access = ExternalAccess::over(
        AccessPolicyClient::new(endpoint.channel().unwrap()),
        Duration::from_secs(5),
        None,
        false,
    );
    let policy = access.policy();
    assert!(allowed(
        &policy
            .check(&ana(), &table("t"), Privilege::Select)
            .await
            .unwrap()
    ));
    assert!(!allowed(
        &policy
            .check(&ana(), &table("secret"), Privilege::Select)
            .await
            .unwrap()
    ));
    assert_eq!(requests.lock().unwrap().len(), 2);
}

/// Review m9: an `https://` endpoint to a service that speaks no TLS is a denial, not an error.
#[tokio::test]
async fn an_https_endpoint_to_a_service_without_tls_denies() {
    let (fake, requests) = rule_fake();
    let incoming =
        tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let _server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(AccessPolicyServer::new(fake))
            .serve_with_incoming(incoming)
            .await;
    });
    let endpoint = Endpoint::parse(&format!("https://{addr}")).unwrap();
    let access = ExternalAccess::over(
        AccessPolicyClient::new(endpoint.channel().unwrap()),
        Duration::from_secs(2),
        None,
        false,
    );
    let d = access
        .policy()
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(!allowed(&d));
    assert!(requests.lock().unwrap().is_empty());
}

/// The private test CA's files (`krishiv-session/tests/fixtures/tls`, see its README).
fn tls_fixture(name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../krishiv-session/tests/fixtures/tls")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// Review m9 (and of 7f535d472, finding 1): a service over TLS whose certificate the platform
/// roots do not trust (one of a private CA) is a denial, and no request reaches it. A client that
/// trusts that CA reaches the same service, so the refusal is the certificate's alone.
#[tokio::test]
async fn an_https_service_with_an_untrusted_certificate_denies() {
    use tonic::transport::{
        Certificate, ClientTlsConfig, Identity, ServerTlsConfig, server::TcpIncoming,
    };
    // tonic's server takes the process's default provider, and rustls has none to pick when a
    // workspace build also turns on `ring` (reqwest 0.12). An error means one is already set.
    let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
    let (fake, requests) = rule_fake();
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let identity = Identity::from_pem(tls_fixture("server.pem"), tls_fixture("server.key"));
    let _server = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .tls_config(ServerTlsConfig::new().identity(identity))
            .unwrap()
            .add_service(AccessPolicyServer::new(fake))
            .serve_with_incoming(incoming)
            .await;
    });
    // The certificate names 127.0.0.1, so only the trust in its CA differs below.
    let uri = format!("https://127.0.0.1:{}", addr.port());

    let trusting = tonic::transport::Endpoint::from_shared(uri.clone())
        .unwrap()
        .tls_config(
            ClientTlsConfig::new().ca_certificate(Certificate::from_pem(tls_fixture("ca.pem"))),
        )
        .unwrap()
        .connect_lazy();
    let control = ExternalAccess::over(
        AccessPolicyClient::new(trusting),
        Duration::from_secs(5),
        None,
        false,
    );
    let d = control
        .policy()
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(allowed(&d), "a client trusting the test CA is answered");
    assert_eq!(requests.lock().unwrap().len(), 1);

    let endpoint = Endpoint::parse(&uri).unwrap();
    let access = ExternalAccess::over(
        AccessPolicyClient::new(endpoint.channel().unwrap()),
        Duration::from_secs(5),
        None,
        false,
    );
    let d = access
        .policy()
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(!allowed(&d));
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "the untrusted handshake reached no handler"
    );
}

/// Review m9: the provider's `Debug` form never shows its bearer token.
#[tokio::test]
async fn the_debug_form_hides_the_token() {
    let s = serve(Mode::Rule, Some("Canary-token-91c2")).await;
    let shown = format!("{:?} {:?}", s.access, s.access.policy());
    assert!(!shown.contains("Canary-token-91c2"), "{shown}");
}

/// Two analyses running at once in one session keep their own stage (CodeRabbit on #1113): the
/// second one's prefetch neither clears the first's mixed versions, so the first is still
/// fingerprinted untrusted, nor takes the first's prefetched answers.
#[tokio::test]
async fn a_second_analysis_never_resets_the_first() {
    let s = serve(Mode::Revoke, None).await;
    let policy = Arc::new(s.access.policy());
    let items: Vec<_> = ["t0", "t1"]
        .iter()
        .map(|t| (table(t), Privilege::Select))
        .collect();
    let (to_b, b_waits) = tokio::sync::oneshot::channel::<()>();
    let (to_a, a_waits) = tokio::sync::oneshot::channel::<()>();
    let a = {
        let policy = Arc::clone(&policy);
        let items = items.clone();
        AnalysisStage::scope(async move {
            policy.prefetch(&ana(), &items).await;
            // Version 41 from the prefetch, then 42 from a pair it did not ask: mixed.
            assert!(allowed(
                &policy
                    .check(&ana(), &table("t0"), Privilege::Select)
                    .await
                    .unwrap()
            ));
            assert!(!allowed(
                &policy
                    .check(&ana(), &table("t2"), Privilege::Select)
                    .await
                    .unwrap()
            ));
            let _ = to_b.send(());
            let _ = a_waits.await;
            // B prefetched meanwhile; A's own stage is still mixed.
            policy.version()
        })
    };
    let b = {
        let policy = Arc::clone(&policy);
        AnalysisStage::scope(async move {
            let _ = b_waits.await;
            policy.prefetch(&ana(), &items[..1]).await;
            let v = policy.version();
            let _ = to_a.send(());
            v
        })
    };
    let (va, vb) = tokio::join!(a, b);
    assert_ne!(va.0 & (1 << 63), 0, "A took allows of two versions: {va:?}");
    assert_eq!(vb.0, 42, "B's stage is one version");
    // Outside any analysis the version is the service's: a frame keeps an analysis under the
    // version its own stage gave, never this one alone (review of #1154, finding 1).
    assert_eq!(policy.version().0, 42);
}

/// A second prefetch of one analysis (the column pass after Bind's) answered under another
/// version leaves the analysis untrusted: it took allows from both.
#[tokio::test]
async fn a_later_prefetch_keeps_the_analysis_mixed() {
    let s = serve(Mode::Revoke, None).await;
    let policy = s.access.policy();
    let v = AnalysisStage::scope(async {
        policy
            .prefetch(&ana(), &[(table("t0"), Privilege::Select)])
            .await;
        assert_eq!(policy.version().0, 41);
        policy
            .prefetch(&ana(), &[(table("t1"), Privilege::Select)])
            .await;
        policy.version()
    })
    .await;
    assert_ne!(v.0 & (1 << 63), 0, "allows of 41 and 42: {v:?}");
}

/// The answers of an analysis nested in another (a definer view's query) decide the outer one
/// too: a nested answer of another version leaves the outer analysis untrusted.
#[tokio::test]
async fn a_nested_analysis_answers_for_the_one_around_it() {
    let s = serve(Mode::Revoke, None).await;
    let policy = s.access.policy();
    let (inner, outer) = AnalysisStage::scope(async {
        policy
            .prefetch(&ana(), &[(table("t0"), Privilege::Select)])
            .await;
        let inner = AnalysisStage::scope(async {
            policy
                .check(&ana(), &table("t2"), Privilege::Select)
                .await
                .unwrap();
            policy.version()
        })
        .await;
        (inner, policy.version())
    })
    .await;
    assert_eq!(inner.0, 42, "the nested analysis saw one version");
    assert_ne!(
        outer.0 & (1 << 63),
        0,
        "the outer took 41 and 42: {outer:?}"
    );
}

/// An analysis answered under one version while the service now reports another is keyed by
/// neither: a frame reading the new version later must not reuse it.
#[tokio::test]
async fn an_analysis_answered_under_an_older_version_is_untrusted() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let v = AnalysisStage::scope(async {
        policy
            .prefetch(&ana(), &[(table("t0"), Privilege::Select)])
            .await;
        assert_eq!(policy.version().0, 41);
        // Another analysis or a background refresh learned of version 7.
        s.access.note_version(7);
        policy.version()
    })
    .await;
    assert_ne!(v.0 & (1 << 63), 0, "answered at 41, current 7: {v:?}");
    assert_eq!(policy.version().0, 7, "outside: the service's version");
}

/// A prefetch of one analysis does not serve another's checks, and an ended analysis' stage is
/// forgotten once another one starts.
#[tokio::test]
async fn a_prefetch_answers_only_its_own_analysis() {
    let s = serve(Mode::Rule, None).await;
    let policy = s.access.policy();
    let items = [(table("t0"), Privilege::Select)];
    AnalysisStage::scope(async {
        policy.prefetch(&ana(), &items).await;
        assert_eq!(s.requests().len(), 1);
        AnalysisStage::scope(async {
            let d = policy
                .check(&ana(), &table("t0"), Privilege::Select)
                .await
                .unwrap();
            assert!(allowed(&d));
            assert_eq!(
                s.requests().len(),
                2,
                "another analysis asks the service itself"
            );
        })
        .await;
        let d = policy
            .check(&ana(), &table("t0"), Privilege::Select)
            .await
            .unwrap();
        assert!(allowed(&d));
        assert_eq!(
            s.requests().len(),
            2,
            "its own analysis takes the prefetched answer"
        );
    })
    .await;
    AnalysisStage::scope(async { policy.version() }).await;
    assert_eq!(
        policy.stages().analyses.len(),
        1,
        "only the analysis that started last is kept"
    );
}

/// R1-AD-4: the host is told when the service stops answering and when it answers again, once
/// for each change and without a word of the service's.
#[tokio::test]
async fn the_host_is_told_of_an_outage_and_of_its_end() {
    for (mode, cause, line) in [
        (
            Mode::Fail,
            CallFailure::Status(tonic::Code::Unavailable),
            "(gRPC status Unavailable)",
        ),
        (Mode::Slow, CallFailure::Timeout, "(no answer in time)"),
        (
            Mode::Short,
            CallFailure::DecisionCount,
            "(wrong number of decisions)",
        ),
    ] {
        let s = serve(mode, None).await;
        let told = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&told);
        s.access
            .report_to(move |state| sink.lock().unwrap().push(state));
        // A second registration is dropped.
        s.access.report_to(|_| panic!("only the first one counts"));
        let policy = s.access.policy();
        for _ in 0..2 {
            let d = policy
                .check(&ana(), &table("t"), Privilege::Select)
                .await
                .unwrap();
            assert!(!allowed(&d), "{mode:?}");
        }
        let told = told.lock().unwrap();
        assert_eq!(told.len(), 1, "{mode:?}: {told:?}");
        assert_eq!(told[0], ServiceState::Failing(cause), "{mode:?}");
        assert!(told[0].to_string().contains(line), "{mode:?}: {}", told[0]);
    }
}

/// R1-AD-4: the end of an outage is told when a `Check` is answered again, in order after the
/// failure.
#[tokio::test]
async fn the_host_is_told_when_the_service_answers_again() {
    let s = serve(Mode::FailOnce, None).await;
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    s.access
        .report_to(move |state| sink.lock().unwrap().push(state));
    let policy = s.access.policy();
    let d = policy
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(!allowed(&d));
    let d = policy
        .check(&ana(), &table("t2"), Privilege::Select)
        .await
        .unwrap();
    assert!(allowed(&d));
    let told = told.lock().unwrap();
    assert!(
        matches!(
            told.as_slice(),
            [ServiceState::Failing(_), ServiceState::Answering]
        ),
        "{told:?}"
    );
}

/// R1-AD-4: a `Version` answer does not end an outage `Check` is in, and a failing `Version`
/// does not start one: only `Check` outcomes are told.
#[tokio::test]
async fn a_version_answer_does_not_end_a_check_outage() {
    let s = serve(Mode::Fail, None).await;
    let told = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&told);
    s.access
        .report_to(move |state| sink.lock().unwrap().push(state));
    let policy = s.access.policy();
    let d = policy
        .check(&ana(), &table("t"), Privilege::Select)
        .await
        .unwrap();
    assert!(!allowed(&d));
    let done = s.access.version_done.notified();
    tokio::pin!(done);
    done.as_mut().enable();
    // Starts the background `Version` call, which the fake answers.
    let _ = policy.version();
    done.await;
    let told = told.lock().unwrap();
    assert!(
        matches!(told.as_slice(), [ServiceState::Failing(_)]),
        "no `Answering` while `Check` still fails: {told:?}"
    );
}

#[test]
fn failures_are_reported_once_an_interval_and_answers_only_after_one() {
    let failure = Some(CallFailure::Timeout);
    let failing = Some(ServiceState::Failing(CallFailure::Timeout));
    let mut noted = Noted::default();
    let t0 = Instant::now();
    assert_eq!(
        noted.report(None, t0),
        None,
        "an answer with no failure before"
    );
    assert_eq!(noted.report(failure, t0), failing);
    assert_eq!(
        noted.report(failure, t0 + REPORT_INTERVAL),
        None,
        "it still stands"
    );
    assert_eq!(noted.report(None, t0), Some(ServiceState::Answering));
    assert_eq!(noted.report(None, t0), None);
    let soon = t0 + REPORT_INTERVAL / 2;
    assert_eq!(noted.report(failure, soon), None, "within the interval");
    assert_eq!(noted.report(None, soon), None, "nothing was reported");
    assert_eq!(noted.report(failure, t0 + REPORT_INTERVAL), failing);
    assert_eq!(
        ServiceState::Answering.to_string(),
        "the access policy service answers again"
    );
}

#[test]
fn a_status_at_the_deadline_is_a_timeout() {
    use tonic::Code;
    let limit = Duration::from_millis(500);
    let early = limit / 2;
    for code in [Code::Cancelled, Code::DeadlineExceeded] {
        assert_eq!(
            CallFailure::of_status(code, limit, limit),
            CallFailure::Timeout,
            "{code:?}"
        );
        assert_eq!(
            CallFailure::of_status(code, early, limit),
            CallFailure::Status(code),
            "{code:?} before the deadline is the service's or the connection's"
        );
    }
    assert_eq!(
        CallFailure::of_status(Code::Unavailable, limit, limit),
        CallFailure::Status(Code::Unavailable)
    );
}
