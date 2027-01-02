// SPDX-License-Identifier: Apache-2.0
//! Cadence tests: defaults, set values, refusals, barrier kinds per profile and commit groups.

use std::collections::BTreeMap;
use std::time::Duration;

use super::*;

const fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}

fn conf(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn refused(pairs: &[(&str, &str)], profile: Profile, why: &str) {
    match Cadence::from_conf(&conf(pairs), profile) {
        Ok(c) => panic!("{pairs:?} accepted: {c:?}"),
        Err(e) => {
            let e = e.to_string();
            assert!(
                e.contains("KRISHIV_INVALID_CONFIG_VALUE") && e.contains(why),
                "{pairs:?}: {e}"
            );
        }
    }
}

#[test]
fn continuous_defaults() {
    let c = Cadence::from_conf(&conf(&[]), Profile::Continuous).unwrap();
    assert_eq!(
        c,
        Cadence {
            profile: Profile::Continuous,
            epoch_interval: ms(1000),
            epoch_ceiling: ms(10_000),
            checkpoint_interval: ms(10_000),
            commit_every: 1,
            max_in_flight_checkpoints: 1,
            max_epoch_attempts: 4,
            cancel_grace_period: ms(30_000),
            close_timeout: ms(10_000),
            commit_retry: ms(60_000),
        }
    );
}

#[test]
fn continuous_set_values() {
    let c = Cadence::from_conf(
        &conf(&[
            ("krishiv.stream.epochInterval", "200ms"),
            ("krishiv.checkpointInterval", "1s"),
            ("krishiv.stream.maxEpochInterval", "800ms"),
            ("krishiv.stream.commitEveryCheckpoints", "3"),
            ("krishiv.stream.maxInFlightCheckpoints", "2"),
            ("krishiv.stream.maxEpochAttempts", "1"),
            ("krishiv.stream.cancelGracePeriod", "0s"),
            ("krishiv.stream.recovery.closeTimeout", "1500ms"),
            ("krishiv.stream.sinkCommitRetryTimeout", "0s"),
        ]),
        Profile::Continuous,
    )
    .unwrap();
    assert_eq!(
        (c.epoch_interval, c.epoch_ceiling, c.checkpoint_interval),
        (ms(200), ms(800), ms(1000))
    );
    assert_eq!(
        (
            c.commit_every,
            c.max_in_flight_checkpoints,
            c.max_epoch_attempts
        ),
        (3, 2, 1)
    );
    assert_eq!(c.cancel_grace_period, Duration::ZERO);
    assert_eq!(c.close_timeout, ms(1500));
    assert_eq!(c.commit_retry, Duration::ZERO);
    // The default ceiling is lowered to a shorter checkpoint interval.
    let c = Cadence::from_conf(
        &conf(&[("krishiv.checkpointInterval", "3s")]),
        Profile::Continuous,
    )
    .unwrap();
    assert_eq!(c.epoch_ceiling, ms(3000));
}

#[test]
fn refusals() {
    let cont = Profile::Continuous;
    refused(
        &[("krishiv.stream.epochInterval", "0s")],
        cont,
        "above zero",
    );
    refused(&[("krishiv.checkpointInterval", "0ms")], cont, "above zero");
    refused(
        &[("krishiv.stream.epochInterval", "soon")],
        cont,
        "epochInterval",
    );
    refused(
        &[("krishiv.stream.cancelGracePeriod", "x")],
        cont,
        "cancelGracePeriod",
    );
    for key in [
        "krishiv.stream.commitEveryCheckpoints",
        "krishiv.stream.maxInFlightCheckpoints",
        "krishiv.stream.maxEpochAttempts",
    ] {
        refused(&[(key, "0")], cont, key);
        refused(&[(key, "two")], cont, key);
    }
    refused(
        &[("krishiv.stream.maxEpochInterval", "20s")],
        cont,
        "at most `krishiv.checkpointInterval`",
    );
    // An epoch-batched run reads the checkpoint interval too, so a bad one is refused there.
    let batched = Profile::EpochBatched { trigger: ms(500) };
    refused(
        &[("krishiv.checkpointInterval", "0s")],
        batched,
        "above zero",
    );
    refused(
        &[("krishiv.experimental.stream.adaptEpochs", "maybe")],
        batched,
        "adaptEpochs",
    );
}

#[test]
fn epoch_batched_uses_its_trigger() {
    let batched = Profile::EpochBatched { trigger: ms(500) };
    // The continuous epoch interval is not read there.
    let c = Cadence::from_conf(&conf(&[("krishiv.stream.epochInterval", "0s")]), batched).unwrap();
    assert_eq!((c.epoch_interval, c.epoch_ceiling), (ms(500), ms(500)));
    // Adapting: the ceiling is maxEpochInterval, not bounded by the checkpoint interval.
    let c = Cadence::from_conf(
        &conf(&[
            ("krishiv.experimental.stream.adaptEpochs", "true"),
            ("krishiv.checkpointInterval", "1s"),
        ]),
        batched,
    )
    .unwrap();
    assert_eq!(c.epoch_ceiling, ms(10_000));
    let c = Cadence::from_conf(
        &conf(&[
            ("krishiv.experimental.stream.adaptEpochs", "true"),
            ("krishiv.stream.maxEpochInterval", "30s"),
        ]),
        batched,
    )
    .unwrap();
    assert_eq!(c.epoch_ceiling, ms(30_000));
}

#[test]
fn barrier_kinds_per_profile() {
    let batched = Cadence::from_conf(&conf(&[]), Profile::EpochBatched { trigger: ms(0) }).unwrap();
    let mut kinds = batched.barriers();
    for at in [0, 1, 2, 50_000] {
        assert_eq!(kinds.kind(ms(at)), BarrierKind::Checkpoint, "{at}");
    }
    let cont = Cadence::from_conf(
        &conf(&[("krishiv.checkpointInterval", "3s")]),
        Profile::Continuous,
    )
    .unwrap();
    let mut kinds = cont.barriers();
    let got: Vec<_> = [1000, 2000, 3000, 4000, 5500, 6000, 9000]
        .into_iter()
        .map(|at| kinds.kind(ms(at)))
        .collect();
    use BarrierKind::{Checkpoint as C, EpochOnly as E};
    assert_eq!(got, [E, E, C, E, E, C, C]);
}

#[test]
fn commit_groups() {
    let c = Cadence::from_conf(
        &conf(&[("krishiv.stream.commitEveryCheckpoints", "3")]),
        Profile::Continuous,
    )
    .unwrap();
    let mut g = c.commit_groups();
    assert!(!g.close());
    let got: Vec<bool> = (0..7).map(|_| g.durable()).collect();
    assert_eq!(got, [false, false, true, false, false, true, false]);
    assert_eq!(g.open(), 1);
    assert!(g.close());
    assert_eq!(g.open(), 0);
    let mut every = Cadence::from_conf(&conf(&[]), Profile::Continuous)
        .unwrap()
        .commit_groups();
    assert!(every.durable() && every.durable());
}
