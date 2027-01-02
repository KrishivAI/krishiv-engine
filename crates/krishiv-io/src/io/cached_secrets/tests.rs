// SPDX-License-Identifier: Apache-2.0
//! `CachedSecrets` with a refresh interval, on a paused clock.

use std::collections::VecDeque;

use futures::FutureExt;
use krishiv_common::PrincipalKind;
use krishiv_common::error::{KrishivSecretNotFound, KrishivSecretUnavailable};
use tokio::sync::oneshot;

use super::*;

/// Answers with the scripted results in turn.
#[derive(Debug, Default)]
struct Scripted(Mutex<VecDeque<Result<&'static str>>>);

impl SecretResolver for Scripted {
    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        _scope: &'a str,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>> {
        let next = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("one more request than scripted");
        Box::pin(async move {
            tokio::task::yield_now().await;
            next.map(|v| SecretString::new(v.to_owned()))
        })
    }
}

fn unavailable() -> KrishivError {
    KrishivSecretUnavailable {
        scope: "s".to_owned(),
        provider: "file".to_owned(),
    }
    .into()
}

fn not_found() -> KrishivError {
    KrishivSecretNotFound {
        scope: "s".to_owned(),
        key: "k".to_owned(),
    }
    .into()
}

fn denied() -> KrishivError {
    KrishivInsufficientPermissions {
        principal: "u".to_owned(),
        privilege: "USAGE".to_owned(),
        securable: "SECRET s".to_owned(),
    }
    .into()
}

const INTERVAL: Duration = Duration::from_secs(10);

fn cached(max_stale: u32, script: Vec<Result<&'static str>>) -> (CachedSecrets, Arc<Scripted>) {
    let inner = Arc::new(Scripted(Mutex::new(script.into())));
    let refresh = SecretRefresh {
        interval: INTERVAL,
        max_stale,
    };
    let secrets = CachedSecrets::new(Arc::clone(&inner) as Arc<dyn SecretResolver>, Some(refresh));
    (secrets, inner)
}

async fn ask(secrets: &CachedSecrets) -> Result<String> {
    let user = Principal::new("u", PrincipalKind::User);
    let value = secrets.resolve(&user, "s", "k").await?;
    Ok(value.expose_secret().to_owned())
}

#[tokio::test(start_paused = true)]
async fn a_rotated_value_is_seen_after_the_interval_and_not_before() {
    let (secrets, inner) = cached(3, vec![Ok("one"), Ok("two")]);
    assert_eq!(ask(&secrets).await.unwrap(), "one");
    tokio::time::advance(INTERVAL - Duration::from_millis(1)).await;
    assert_eq!(ask(&secrets).await.unwrap(), "one");
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(ask(&secrets).await.unwrap(), "two");
    assert!(inner.0.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_unavailable_provider_keeps_the_value_for_max_stale_refreshes() {
    let down = || Err(unavailable());
    let (secrets, _) = cached(2, vec![Ok("one"), down(), down(), down(), Ok("two")]);
    ask(&secrets).await.unwrap();
    for _ in 0..2 {
        tokio::time::advance(INTERVAL).await;
        assert_eq!(ask(&secrets).await.unwrap(), "one");
        // The failure is not asked about again before the next interval.
        assert_eq!(ask(&secrets).await.unwrap(), "one");
    }
    tokio::time::advance(INTERVAL).await;
    let e = ask(&secrets).await.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivSecretUnavailable);
    // The value is gone: the next request asks at once.
    assert_eq!(ask(&secrets).await.unwrap(), "two");
}

#[tokio::test(start_paused = true)]
async fn a_success_resets_the_failures() {
    let down = || Err(unavailable());
    let (secrets, _) = cached(1, vec![Ok("one"), down(), Ok("two"), down()]);
    for expected in ["one", "one", "two", "two"] {
        assert_eq!(ask(&secrets).await.unwrap(), expected);
        tokio::time::advance(INTERVAL).await;
    }
}

#[tokio::test(start_paused = true)]
async fn zero_stale_intervals_keep_nothing() {
    let (secrets, _) = cached(0, vec![Ok("one"), Err(unavailable())]);
    ask(&secrets).await.unwrap();
    tokio::time::advance(INTERVAL).await;
    ask(&secrets).await.unwrap_err();
}

#[tokio::test(start_paused = true)]
async fn a_missing_key_or_a_revoked_usage_drops_the_value_at_once() {
    for error in [not_found(), denied()] {
        let class = error.error_class();
        // The provider going down right after does not bring the old value back.
        let (secrets, _) = cached(3, vec![Ok("one"), Err(error), Err(unavailable())]);
        ask(&secrets).await.unwrap();
        tokio::time::advance(INTERVAL).await;
        assert_eq!(ask(&secrets).await.unwrap_err().error_class(), class);
        ask(&secrets).await.unwrap_err();
    }
}

#[tokio::test(start_paused = true)]
async fn requests_failing_side_by_side_count_once() {
    let down = || Err(unavailable());
    let (secrets, _) = cached(1, vec![Ok("one"), down(), down(), down()]);
    ask(&secrets).await.unwrap();
    tokio::time::advance(INTERVAL).await;
    let (a, b, c) = tokio::join!(ask(&secrets), ask(&secrets), ask(&secrets));
    for answer in [a, b, c] {
        assert_eq!(answer.unwrap(), "one");
    }
}

/// Each request waits for the answer the test gives it, in the order the requests began.
#[derive(Debug, Default)]
struct Controlled(Mutex<VecDeque<oneshot::Receiver<Result<&'static str>>>>);

impl SecretResolver for Controlled {
    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        _scope: &'a str,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>> {
        let next = self
            .0
            .lock()
            .unwrap()
            .pop_front()
            .expect("one more request than prepared");
        Box::pin(async move {
            next.await
                .expect("an answer")
                .map(|v| SecretString::new(v.to_owned()))
        })
    }
}

/// Holds the value `one`, one interval old, then runs two requests side by side: the later one ends
/// first with `later`, the older one ends last with `older`. Returns the cache, the two answers
/// (older, later). `again` answers a request after those.
async fn older_answer_last(
    older: Result<&'static str>,
    later: Result<&'static str>,
    again: Result<&'static str>,
) -> (CachedSecrets, Result<String>, Result<String>) {
    let (mut senders, mut receivers) = (Vec::new(), VecDeque::new());
    for _ in 0..4 {
        let (tx, rx) = oneshot::channel();
        senders.push(tx);
        receivers.push_back(rx);
    }
    let refresh = SecretRefresh {
        interval: INTERVAL,
        max_stale: 3,
    };
    let inner = Arc::new(Controlled(Mutex::new(receivers)));
    let secrets = CachedSecrets::new(inner, Some(refresh));
    let mut senders = senders.into_iter();
    senders.next().unwrap().send(Ok("one")).unwrap();
    assert_eq!(ask(&secrets).await.unwrap(), "one");
    tokio::time::advance(INTERVAL).await;
    let (first, second) = {
        let mut a = Box::pin(ask(&secrets));
        assert!((&mut a).now_or_never().is_none());
        let mut b = Box::pin(ask(&secrets));
        assert!((&mut b).now_or_never().is_none());
        let older_sender = senders.next().unwrap();
        senders.next().unwrap().send(later).unwrap();
        let second = b.await;
        senders.next().unwrap().send(again).unwrap();
        older_sender.send(older).unwrap();
        (a.await, second)
    };
    (secrets, first, second)
}

#[tokio::test(start_paused = true)]
async fn an_older_answer_does_not_replace_a_newer_value() {
    for older in [Ok("old"), Err(unavailable())] {
        let (secrets, first, second) = older_answer_last(older, Ok("two"), Ok("unused")).await;
        assert_eq!(
            (first.unwrap(), second.unwrap()),
            ("two".into(), "two".into())
        );
        assert_eq!(ask(&secrets).await.unwrap(), "two");
    }
}

/// The order of the requests does not say which one the provider served last, so a refusal counts
/// although a later request got a value.
#[tokio::test(start_paused = true)]
async fn an_older_refusal_drops_a_newer_value() {
    for refusal in [not_found, denied] {
        let class = refusal().error_class();
        let (secrets, first, second) =
            older_answer_last(Err(refusal()), Ok("two"), Err(refusal())).await;
        assert_eq!(second.unwrap(), "two");
        assert_eq!(first.unwrap_err().error_class(), class);
        // Nothing is held: the next request asks the provider, which still refuses.
        assert_eq!(ask(&secrets).await.unwrap_err().error_class(), class);
    }
}

/// The later request was under way when the older one was refused: its value may be from before the
/// refusal, so it asks again.
#[tokio::test(start_paused = true)]
async fn a_value_asked_for_before_a_refusal_is_asked_for_again() {
    for (again, kept) in [(Ok("new"), Some("new")), (Err(denied()), None)] {
        let (mut senders, mut receivers) = (Vec::new(), VecDeque::new());
        for _ in 0..3 {
            let (tx, rx) = oneshot::channel();
            senders.push(tx);
            receivers.push_back(rx);
        }
        let secrets = CachedSecrets::new(Arc::new(Controlled(Mutex::new(receivers))), None);
        let mut senders = senders.into_iter();
        let mut older = Box::pin(ask(&secrets));
        assert!((&mut older).now_or_never().is_none());
        let mut later = Box::pin(ask(&secrets));
        assert!((&mut later).now_or_never().is_none());
        senders.next().unwrap().send(Err(denied())).unwrap();
        older.await.unwrap_err();
        senders.next().unwrap().send(Ok("doubtful")).unwrap();
        senders.next().unwrap().send(again).unwrap();
        assert_eq!(later.await.ok().as_deref(), kept);
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_answer_does_not_bring_back_a_removed_value() {
    // The older request asks again, and hears what the later one heard.
    let (_, first, second) = older_answer_last(Ok("old"), Err(not_found()), Err(not_found())).await;
    for answer in [first, second] {
        let class = answer.unwrap_err().error_class();
        assert_eq!(class, ErrorClass::KrishivSecretNotFound);
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_answer_counts_when_the_later_request_heard_nothing() {
    let (secrets, first, second) =
        older_answer_last(Ok("two"), Err(unavailable()), Ok("unused")).await;
    assert_eq!(
        (first.unwrap(), second.unwrap()),
        ("two".into(), "one".into())
    );
    assert_eq!(ask(&secrets).await.unwrap(), "two");
}
