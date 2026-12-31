// SPDX-License-Identifier: Apache-2.0
//! Tests of the failure table, the limits and the stall watch.

use std::collections::BTreeSet;
use std::path::Path;

use krishiv_common::error::ErrorClass;

use super::failure::LISTED;
use super::*;

const SECOND: Millis = 1_000;

fn task(partition: u32) -> Task {
    Task {
        stage: 1,
        partition,
    }
}

fn worker(node: &str) -> WorkerId {
    WorkerId {
        node: node.to_owned(),
        incarnation: 1,
    }
}

fn error(class: &str, retryable: bool) -> TaskError {
    TaskError {
        class: class.to_owned(),
        message: format!("{class} happened"),
        retryable,
    }
}

/// The attempts that the orders start, with their times and nodes to avoid.
fn runs(orders: &[Order]) -> Vec<(Attempt, Millis, BTreeSet<String>)> {
    orders
        .iter()
        .filter_map(|order| match order {
            Order::Run {
                attempt,
                not_before,
                avoid,
            } => Some((*attempt, *not_before, avoid.clone())),
            _ => None,
        })
        .collect()
}

fn only_run(orders: &[Order]) -> (Attempt, Millis, BTreeSet<String>) {
    let mut runs = runs(orders);
    assert_eq!(runs.len(), 1, "{orders:?}");
    runs.remove(0)
}

fn end(orders: &[Order]) -> &GiveUp {
    match orders.last() {
        Some(Order::End(why)) => why,
        _ => panic!("the query goes on: {orders:?}"),
    }
}

/// A query with these tasks, each sent to the worker beside it at time 0.
fn started(limits: Limits, on: &[(u32, &str)]) -> (Recovery, Vec<Attempt>) {
    let mut recovery = Recovery::new(limits, 0);
    let ready = Event::Ready(on.iter().map(|(p, _)| task(*p)).collect());
    let attempts: Vec<_> = runs(&recovery.on_event(ready, 0))
        .into_iter()
        .map(|(attempt, ..)| attempt)
        .collect();
    for (attempt, (_, node)) in attempts.iter().zip(on) {
        send(&mut recovery, *attempt, node, 0);
    }
    (recovery, attempts)
}

fn send(recovery: &mut Recovery, attempt: Attempt, node: &str, now: Millis) {
    let sent = Event::Sent {
        attempt,
        worker: worker(node),
    };
    assert_eq!(recovery.on_event(sent, now), []);
}

fn fail(recovery: &mut Recovery, attempt: Attempt, error: TaskError, now: Millis) -> Vec<Order> {
    recovery.on_event(Event::Failed { attempt, error }, now)
}

/// Classes that worker code raises and that follow the worker's own opinion.
/// A new class goes here or into `LISTED`.
const AS_THE_WORKER_SAYS: &[&str] = &[
    "KRISHIV_COMMITTED_FILE_MISSING",
    "KRISHIV_COMMIT_LOG_CORRUPT",
    "KRISHIV_COMPRESSED_CHUNK_TOO_LARGE",
    "KRISHIV_CONCURRENT_COMMIT",
    "KRISHIV_CONNECTOR_INVALID_OPTION",
    "KRISHIV_CONNECTOR_IO",
    "KRISHIV_CONNECTOR_NOT_FOUND",
    "KRISHIV_DECIMAL_REMAINDER_IMPOSSIBLE",
    "KRISHIV_EXPERIMENTAL_FEATURE_DISABLED",
    "KRISHIV_FILE_CHANGED_DURING_READ",
    "KRISHIV_FILE_NOT_DECODED",
    "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN",
    "KRISHIV_ICEBERG_PROCEDURE_ARGUMENT",
    "KRISHIV_INSUFFICIENT_PERMISSIONS",
    "KRISHIV_INVALID_BASE64_INPUT",
    "KRISHIV_INVALID_CONFIG_VALUE",
    "KRISHIV_INVALID_FORMAT_OPTION_VALUE",
    "KRISHIV_INVALID_FORMAT_STRING",
    "KRISHIV_INVALID_PROFILE_DOCUMENT",
    "KRISHIV_IVM_LATE_RETRACTION",
    "KRISHIV_IVM_STATE_CORRUPT",
    "KRISHIV_IVM_STATE_KEY_TOO_LARGE",
    "KRISHIV_IVM_WEIGHT_OVERFLOW",
    "KRISHIV_JOIN_PARTITION_TOO_LARGE",
    "KRISHIV_JSON_NUMBER_NOT_DECIMAL",
    "KRISHIV_MALFORMED_JSON",
    "KRISHIV_MV_TABLE_METADATA_UNSUPPORTED",
    "KRISHIV_MV_TABLE_STATE_MISMATCH",
    "KRISHIV_OBJECT_STORE_ACCESS_DENIED",
    "KRISHIV_OBJECT_STORE_CREATE_NOT_EXCLUSIVE",
    "KRISHIV_OBJECT_STORE_REQUEST_FAILED",
    "KRISHIV_PYTHON_UDF_RESULT_MISMATCH",
    "KRISHIV_PYTHON_WORKER_LIMIT",
    "KRISHIV_QUERY_KILLED",
    "KRISHIV_QUERY_RESULT_LIMIT",
    "KRISHIV_QUERY_SCAN_LIMIT",
    "KRISHIV_QUERY_TIMEOUT",
    "KRISHIV_REGEXP_BACKTRACK_LIMIT_EXCEEDED",
    "KRISHIV_ROW_TOO_LARGE_TO_READ",
    "KRISHIV_SCHEMA_ONLY_CORRUPT_RECORD",
    "KRISHIV_SINK_WRITER_CONFLICT",
    "KRISHIV_STATE_INSTANCE_LIMIT",
    "KRISHIV_STATE_KEY_TOO_LARGE",
    "KRISHIV_STREAM_COMMIT_MARK_LOST",
    "KRISHIV_UDF_NOT_AVAILABLE",
    "KRISHIV_UNKNOWN_FIELD_IN_RECORD",
    "KRISHIV_UNKNOWN_FORMAT_OPTION",
    "KRISHIV_UNSUPPORTED_FEATURE",
    "KRISHIV_XPATH_FAILED",
];

fn sources(dir: &Path, text: &mut String) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, text);
        } else if path.extension().is_some_and(|e| e == "rs") {
            text.push_str(&std::fs::read_to_string(&path).unwrap());
        }
    }
}

/// `KRISHIV_A_B` as the generated enum writes it.
fn variant(class: &str) -> String {
    class
        .split('_')
        .map(|word| {
            let (first, rest) = word.split_at(1);
            first.to_owned() + &rest.to_lowercase()
        })
        .collect()
}

#[test]
fn every_class_of_a_worker_has_a_decision() {
    let mut text = String::new();
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    for name in [
        "exec",
        "shuffle",
        "memory",
        "io",
        "kernels",
        "functions",
        "state",
    ] {
        sources(&crates.join(format!("krishiv-{name}/src")), &mut text);
    }
    let words: BTreeSet<&str> = text
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|word| word.starts_with("KRISHIV_") || word.starts_with("Krishiv"))
        .collect();
    let mut seen = 0;
    let mut undecided = Vec::new();
    for class in ErrorClass::ALL {
        let name = class.name();
        if !name.starts_with("KRISHIV_")
            || !(words.contains(name) || words.contains(variant(name).as_str()))
        {
            continue;
        }
        seen += 1;
        if !AS_THE_WORKER_SAYS.contains(&name) && !LISTED.iter().any(|(n, _)| *n == name) {
            undecided.push(name);
        }
    }
    assert!(seen > 30, "only {seen} classes found");
    assert_eq!(undecided, [""; 0], "decide in `LISTED` or here");
}

#[test]
fn the_table() {
    let of = |class: &str, retryable| Failure::of(&error(class, retryable)).verdict();
    let again = |elsewhere, counts, blame, first| Verdict::Again {
        elsewhere,
        counts,
        blame,
        first,
    };
    let ends = |blame| Verdict::End { blame };
    // What the worker thinks does not matter for a listed class.
    for retryable in [false, true] {
        for (class, verdict) in [
            ("PYTHON_EXCEPTION", ends(Blame::Nobody)),
            ("KRISHIV_EXCHANGE_CORRUPT", ends(Blame::Writer)),
            (
                "KRISHIV_WORKER_DRAINING",
                again(false, false, Blame::Nobody, First::Nothing),
            ),
            (
                "OPERATION_CANCELED",
                again(false, false, Blame::Nobody, First::Nothing),
            ),
            (
                "KRISHIV_EXCHANGE_OUTPUT_LOST",
                again(false, false, Blame::Nobody, First::MakeInput),
            ),
            (
                "KRISHIV_STAGE_UNKNOWN",
                again(false, false, Blame::Nobody, First::SendStage),
            ),
            (
                "KRISHIV_EXCHANGE_STORE_FAILED",
                again(true, true, Blame::Runner, First::Nothing),
            ),
            (
                "KRISHIV_SPILL_IO_ERROR",
                again(true, true, Blame::Runner, First::Nothing),
            ),
            (
                "KRISHIV_PYTHON_WORKER_EXITED",
                again(true, true, Blame::Runner, First::Nothing),
            ),
            (
                "KRISHIV_TASK_STALLED",
                again(true, true, Blame::Runner, First::Nothing),
            ),
            (
                "UNABLE_TO_ACQUIRE_MEMORY",
                again(true, true, Blame::Nobody, First::Nothing),
            ),
        ] {
            assert_eq!(of(class, retryable), verdict, "{class}");
        }
    }
    // The rest follows the worker.
    assert_eq!(of("DIVIDE_BY_ZERO", false), ends(Blame::Nobody));
    assert_eq!(
        of("KRISHIV_OBJECT_STORE_REQUEST_FAILED", true),
        again(false, true, Blame::Nobody, First::Nothing)
    );
    // A subclass goes with its class.
    assert_eq!(of("PYTHON_EXCEPTION.SOME_PART", true), ends(Blame::Nobody));
}

#[test]
fn a_user_error_ends_the_query_at_once() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "a"), (1, "b")]);
    let wrong = error("DIVIDE_BY_ZERO", false);
    let orders = fail(&mut recovery, attempts[0], wrong.clone(), 5);
    assert_eq!(
        orders,
        [
            Order::Cancel(attempts[1]),
            Order::End(GiveUp::Task {
                task: task(0),
                error: wrong,
                workers: vec![worker("a")],
            }),
        ]
    );
    assert!(recovery.has_ended());
    // Nothing starts after the end.
    let other = error("KRISHIV_SPILL_IO_ERROR", true);
    assert_eq!(fail(&mut recovery, attempts[1], other, 6), []);
    assert_eq!(recovery.on_event(Event::Ready(vec![task(9)]), 7), []);
}

#[test]
fn a_task_may_fail_four_times_and_waits_longer_each_time() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "n0")]);
    let mut attempt = attempts[0];
    let mut avoided = BTreeSet::new();
    for (n, wait) in [(1_u32, 1), (2, 2), (3, 4)] {
        let node = format!("n{}", n - 1);
        let now = u64::from(n) * 100 * SECOND;
        let orders = fail(
            &mut recovery,
            attempt,
            error("KRISHIV_EXCHANGE_STORE_FAILED", true),
            now,
        );
        avoided.insert(node);
        let (next, not_before, avoid) = only_run(&orders);
        assert_eq!(next.number, n);
        assert_eq!(not_before, now + wait * SECOND);
        assert_eq!(avoid, avoided);
        attempt = next;
        send(&mut recovery, attempt, &format!("n{n}"), not_before);
    }
    let last = error("UNABLE_TO_ACQUIRE_MEMORY", true);
    let orders = fail(&mut recovery, attempt, last.clone(), 1_000 * SECOND);
    let GiveUp::Task { error, workers, .. } = end(&orders) else {
        panic!("{orders:?}");
    };
    assert_eq!(*error, last, "the last error, unchanged");
    assert_eq!(*workers, ["n0", "n1", "n2", "n3"].map(worker));
}

#[test]
fn leaving_does_not_count_but_attempt_numbers_end() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "a")]);
    let mut attempt = attempts[0];
    let draining = || error("KRISHIV_WORKER_DRAINING", true);
    for n in 1..NUMBERS {
        let (next, not_before, avoid) = only_run(&fail(&mut recovery, attempt, draining(), SECOND));
        assert_eq!((next.number, not_before), (n, SECOND));
        assert!(avoid.is_empty());
        attempt = next;
        send(&mut recovery, attempt, "a", SECOND);
    }
    let orders = fail(&mut recovery, attempt, draining(), SECOND);
    assert!(matches!(end(&orders), GiveUp::Task { error, .. } if *error == draining()));
}

#[test]
fn a_new_leader_uses_new_numbers() {
    let mut recovery = Recovery::new(Limits::default(), 3);
    let orders = recovery.on_event(Event::Ready(vec![task(0)]), 0);
    let (attempt, not_before, _) = only_run(&orders);
    assert_eq!((attempt.number, not_before), (3 * 1_024, 0));
    // An attempt of the leader before it is not known.
    let old = Attempt {
        task: task(0),
        number: 2_048,
    };
    assert!(!recovery.is_outstanding(old));
    assert_eq!(recovery.on_event(Event::Finished(old), 1), []);
    assert!(recovery.is_outstanding(attempt));
}

#[test]
fn late_and_repeated_reports_do_nothing() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "a")]);
    let failure = || error("KRISHIV_SPILL_IO_ERROR", true);
    let (second, ..) = only_run(&fail(&mut recovery, attempts[0], failure(), 1));
    assert_eq!(fail(&mut recovery, attempts[0], failure(), 2), []);
    assert_eq!(recovery.on_event(Event::Finished(attempts[0]), 2), []);
    send(&mut recovery, second, "b", 3);
    assert_eq!(recovery.on_event(Event::Finished(second), 4), []);
    assert!(!recovery.is_outstanding(second));
    // A finished task is not started again.
    assert_eq!(recovery.on_event(Event::Ready(vec![task(0)]), 5), []);
    assert_eq!(recovery.on_event(Event::WorkerLost(worker("b")), 6), []);
}

#[test]
fn an_unknown_stage_is_sent_again_and_counts_the_second_time() {
    let limits = Limits {
        max_failures: 1,
        ..Limits::default()
    };
    let (mut recovery, attempts) = started(limits, &[(0, "a")]);
    let unknown = || error("KRISHIV_STAGE_UNKNOWN", true);
    let orders = fail(&mut recovery, attempts[0], unknown(), 1);
    assert_eq!(
        orders[0],
        Order::SendStage {
            stage: 1,
            worker: worker("a"),
        }
    );
    let (second, ..) = only_run(&orders);
    send(&mut recovery, second, "a", 2);
    let orders = fail(&mut recovery, second, unknown(), 3);
    assert!(matches!(end(&orders), GiveUp::Task { .. }));
}

#[test]
fn a_lost_input_names_itself() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "a")]);
    let lost = error("KRISHIV_EXCHANGE_OUTPUT_LOST", true);
    let orders = fail(&mut recovery, attempts[0], lost.clone(), 1);
    assert_eq!(
        *end(&orders),
        GiveUp::OutputLost {
            task: task(0),
            error: lost,
        }
    );
}

#[test]
fn two_proven_deaths_accuse_the_task() {
    let (mut recovery, _) = started(Limits::default(), &[(0, "a"), (1, "a"), (2, "b")]);
    // Both tasks of the worker move, the third stays.
    let orders = recovery.on_event(Event::WorkerDead(worker("a")), 1);
    let moved = runs(&orders);
    assert_eq!(moved.len(), 2);
    for (attempt, not_before, avoid) in &moved {
        assert_eq!(*not_before, 1, "a loss does not make it wait");
        assert_eq!(*avoid, BTreeSet::from(["a".to_owned()]));
        send(&mut recovery, *attempt, "c", 2);
    }
    // The same proof twice is one death.
    assert_eq!(recovery.on_event(Event::WorkerDead(worker("a")), 3), []);
    // First lost, then proven: the second death all the same.
    let orders = recovery.on_event(Event::WorkerLost(worker("c")), 4);
    assert_eq!(runs(&orders).len(), 2);
    let orders = recovery.on_event(Event::WorkerDead(worker("c")), 5);
    assert_eq!(
        *end(&orders),
        GiveUp::KilledWorkers {
            task: task(0),
            workers: vec![worker("a"), worker("c")],
        }
    );
}

#[test]
fn workers_that_vanish_in_turn_do_not_rerun_a_task_for_ever() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "n0")]);
    let mut attempt = attempts[0];
    for n in 1..8 {
        // The second kind of loss: the worker is back and has forgotten it.
        let event = if n % 2 == 0 {
            Event::Forgotten(attempt)
        } else {
            Event::WorkerLost(worker(&format!("n{}", n - 1)))
        };
        let (next, ..) = only_run(&recovery.on_event(event, n * 11 * SECOND));
        attempt = next;
        send(&mut recovery, attempt, &format!("n{n}"), n * 11 * SECOND);
    }
    let orders = recovery.on_event(Event::WorkerLost(worker("n7")), 100 * SECOND);
    let GiveUp::WorkersLost { workers, .. } = end(&orders) else {
        panic!("{orders:?}");
    };
    assert_eq!(workers.len(), 8);
}

#[test]
fn a_full_disk_on_one_worker_fails_no_query() {
    // Whoever places the tasks follows `avoid`, so each task fails there once.
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "full"), (1, "full")]);
    for attempt in attempts {
        let full = error("KRISHIV_SPILL_IO_ERROR", true);
        let (next, _, avoid) = only_run(&fail(&mut recovery, attempt, full, 1));
        assert!(avoid.contains("full"));
        send(&mut recovery, next, "good", 2);
        assert_eq!(recovery.on_event(Event::Finished(next), 3), []);
    }
    assert!(!recovery.has_ended());
}

#[test]
fn a_blocked_executor_loses_its_tasks() {
    let (mut recovery, attempts) = started(Limits::default(), &[(0, "a"), (1, "b")]);
    let orders = recovery.on_event(Event::WorkerStuck(worker("a")), 1);
    assert_eq!(orders[0], Order::Cancel(attempts[0]));
    let (next, _, avoid) = only_run(&orders);
    assert_eq!(next.task, task(0));
    assert!(avoid.contains("a"));
    assert!(recovery.is_outstanding(attempts[1]));
}

#[test]
fn a_blocked_executor_that_ends_the_query_still_stops_its_tasks() {
    let limits = Limits {
        max_failures: 1,
        ..Limits::default()
    };
    let (mut recovery, attempts) = started(limits, &[(0, "b"), (1, "a"), (2, "c")]);
    let (next, ..) = only_run(&recovery.on_event(Event::WorkerStuck(worker("a")), 1));
    send(&mut recovery, next, "b", 1);
    // The second loss of task 1 is its last. Task 0 was already taken off b.
    let orders = recovery.on_event(Event::WorkerStuck(worker("b")), 2);
    let lost = GiveUp::WorkersLost {
        task: task(1),
        workers: vec![worker("a"), worker("b")],
    };
    assert_eq!(
        orders,
        [
            Order::Cancel(attempts[0]),
            Order::Cancel(next),
            Order::Cancel(attempts[2]),
            Order::End(lost),
        ]
    );
}

#[test]
fn a_query_in_which_all_wait_ends() {
    let limits = Limits {
        stall_timeout: 10,
        ..Limits::default()
    };
    let (mut recovery, attempts) = started(limits, &[(0, "a"), (1, "b")]);
    assert_eq!(recovery.on_event(Event::Tick, 19), []);
    // One that moves is enough.
    assert_eq!(recovery.on_event(Event::Progress(attempts[1]), 19), []);
    assert_eq!(recovery.on_event(Event::Tick, 38), []);
    let orders = recovery.on_event(Event::Tick, 39);
    assert_eq!(
        *end(&orders),
        GiveUp::Stalled {
            attempts: attempts.clone(),
        }
    );
    assert_eq!(
        orders[..2],
        [Order::Cancel(attempts[0]), Order::Cancel(attempts[1])]
    );
    // Tasks without a slot are not stalled, however long it takes.
    let mut waiting = Recovery::new(limits, 0);
    let orders = waiting.on_event(Event::Ready(vec![task(0)]), 0);
    assert_eq!(waiting.on_event(Event::Tick, 1_000), []);
    send(&mut waiting, only_run(&orders).0, "a", 1_000);
    assert_eq!(waiting.on_event(Event::Tick, 1_019), []);
    assert!(!waiting.on_event(Event::Tick, 1_020).is_empty());
}

#[test]
fn the_stall_watch_counts_work_without_steps_only() {
    let attempt = Attempt {
        task: task(0),
        number: 0,
    };
    let mut watch = StallWatch::new(10);
    // A sort that merges for three times the limit and gives no row.
    for now in 0..30 {
        assert!(!watch.look(attempt, now / 5, Doing::Work, now));
    }
    // Waiting and slow UDFs are no stall.
    assert!(!watch.look(attempt, 5, Doing::Wait, 31));
    assert!(!watch.look(attempt, 5, Doing::Wait, 500));
    assert!(!watch.look(attempt, 5, Doing::Udf, 501));
    assert!(!watch.look(attempt, 5, Doing::Udf, 900));
    // Work without a step is one.
    watch.ended(attempt);
    assert!(!watch.look(attempt, 5, Doing::Work, 1_000));
    assert!(!watch.look(attempt, 5, Doing::Work, 1_009));
    assert!(watch.look(attempt, 5, Doing::Work, 1_010));
    // A step sets it back.
    assert!(!watch.look(attempt, 6, Doing::Work, 1_011));
}
