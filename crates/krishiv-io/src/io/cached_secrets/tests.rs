// SPDX-License-Identifier: Apache-2.0
//! `CachedSecrets` with a refresh interval, on a paused clock.

use std::collections::VecDeque;

use krishiv_common::PrincipalKind;
use krishiv_common::error::{KrishivSecretNotFound, KrishivSecretUnavailable};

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
    let denied: KrishivError = KrishivInsufficientPermissions {
        principal: "u".to_owned(),
        privilege: "USAGE".to_owned(),
        securable: "SECRET s".to_owned(),
    }
    .into();
    for error in [not_found(), denied] {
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
