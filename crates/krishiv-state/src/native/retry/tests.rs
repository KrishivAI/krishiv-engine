// SPDX-License-Identifier: Apache-2.0
#![expect(clippy::unwrap_used, reason = "test code")]

use std::cell::Cell;

use krishiv_common::error::KrishivUnsupportedFeature;

use super::*;
use crate::backend::load_err;

/// Runs `work` in paused time and says how long it took there.
fn timed<T>(work: impl Future<Output = T>) -> (T, Duration) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    runtime.block_on(async {
        let start = Instant::now();
        (work.await, start.elapsed())
    })
}

fn down() -> StoreError {
    StoreError::Store(load_err("x", &"down"))
}

#[test]
fn a_request_is_repeated_a_limited_number_of_times() {
    let tries = Cell::new(0);
    let after = |good: usize| {
        tries.set(0);
        timed(repeated(|| {
            tries.set(tries.get() + 1);
            std::future::ready(if tries.get() >= good {
                Ok(())
            } else {
                Err(down())
            })
        }))
    };
    let (done, took) = after(1);
    done.unwrap();
    assert_eq!((tries.get(), took), (1, Duration::ZERO));
    after(PAUSES.len() + 1).0.unwrap();
    assert_eq!(tries.get(), PAUSES.len() + 1);
    let (done, took) = after(usize::MAX);
    assert!(matches!(done, Err(StoreError::Store(_))));
    assert_eq!(tries.get(), PAUSES.len() + 1);
    assert!(
        took >= PAUSES.iter().sum::<Duration>() && took < Duration::from_secs(9),
        "{took:?}"
    );
}

#[test]
fn slow_failures_end_the_tries_early() {
    let tries = Cell::new(0);
    let (done, _) = timed(repeated(|| {
        tries.set(tries.get() + 1);
        async {
            tokio::time::sleep(Duration::from_secs(40)).await;
            Err::<(), _>(down())
        }
    }));
    assert!(done.is_err());
    assert_eq!(tries.get(), 2);
}

#[test]
fn what_cannot_change_is_not_asked_again() {
    let file: Arc<str> = Arc::from("x");
    let feature = String::from("x");
    let unsupported = load_err("x", &"y").with_cause(KrishivUnsupportedFeature { feature }.into());
    for e in [
        StoreError::Missing {
            file: Arc::clone(&file),
        },
        StoreError::Exists {
            file: Arc::clone(&file),
        },
        StoreError::Damaged {
            file: Arc::clone(&file),
            cause: String::new(),
        },
        StoreError::Version {
            file,
            version: 9,
            features: 0,
        },
        StoreError::Store(unsupported),
    ] {
        let tries = Cell::new(0);
        let (done, _) = timed(repeated(|| {
            tries.set(tries.get() + 1);
            std::future::ready(Err::<(), _>(e.clone()))
        }));
        assert!(done.is_err());
        assert_eq!(tries.get(), 1, "{e}");
    }
}
