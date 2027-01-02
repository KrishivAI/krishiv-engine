// SPDX-License-Identifier: Apache-2.0
//! Groups of pipelined stages in the scheduler.

use super::*;
use crate::sched::{Event, Lost};

const T0: Duration = Duration::ZERO;
/// After every wait between tries, before any worker counts as silent.
const LATER: Duration = Duration::from_secs(2);

fn sched(workers: u64, slots: u32) -> Sched {
    let mut s = Sched::default();
    for worker in 1..=workers {
        s.handle(T0, Event::WorkerUp { worker, slots });
    }
    s
}

fn spec(tasks: u32, inputs: &[u32], piped: &[u32]) -> StageSpec {
    StageSpec {
        tasks,
        inputs: inputs.to_vec(),
        piped: piped.to_vec(),
    }
}

/// Submits a query whose last stage is the only one the root reads.
fn submit(s: &mut Sched, query: u64, stages: Vec<StageSpec>) -> Vec<Action> {
    let root_inputs = vec![number(stages.len() - 1)];
    s.handle(
        T0,
        Event::Submit {
            query,
            stages,
            root_inputs,
        },
    )
}

/// Two stages with a stream between them.
fn pair(tasks: u32) -> Vec<StageSpec> {
    vec![spec(tasks, &[], &[]), spec(tasks, &[0], &[0])]
}

fn orders(actions: &[Action]) -> Vec<(u64, TaskKey)> {
    let mut out = Vec::new();
    for a in actions {
        if let Action::RunTasks { worker, tasks } = a {
            out.extend(tasks.iter().map(|&t| (*worker, t)));
        }
    }
    out
}

/// The orders for tasks of `stage`.
fn of(orders: &[(u64, TaskKey)], stage: u32) -> Vec<(u64, TaskKey)> {
    let mine = orders.iter().filter(|(_, k)| k.stage == stage);
    mine.copied().collect()
}

/// The pipes that came with the orders to run a stage, in order.
fn pipes(actions: &[Action]) -> Vec<(u32, Option<Pipes>)> {
    let mut out = Vec::new();
    for a in actions {
        if let Action::RunStage { stage, pipes, .. } = a {
            out.push((*stage, pipes.clone()));
        }
    }
    out
}

fn report(
    s: &mut Sched,
    now: Duration,
    (worker, key): (u64, TaskKey),
    outcome: Result<u32, Failure>,
) -> Vec<Action> {
    let reports = vec![(key, outcome)];
    s.handle(now, Event::Reports { worker, reports })
}

fn ok(s: &mut Sched, tasks: &[(u64, TaskKey)]) -> Vec<Action> {
    let mut out = Vec::new();
    for &t in tasks {
        out.extend(report(s, T0, t, Ok(t.1.attempt)));
    }
    out
}

/// The restarts among `actions`: stages, generation and reason.
fn regroups(actions: &[Action]) -> Vec<(Vec<u32>, u32, String)> {
    let mut out = Vec::new();
    for a in actions {
        if let Action::Record(Record::Regroup {
            stages,
            generation,
            error,
            ..
        }) = a
        {
            out.push((stages.clone(), *generation, error.clone()));
        }
    }
    out
}

fn failed(actions: &[Action]) -> Option<&str> {
    actions.iter().find_map(|a| match a {
        Action::Failed { error, .. } => Some(error.as_str()),
        _ => None,
    })
}

fn members(stages: &[StageSpec], root_inputs: &[u32]) -> Vec<Vec<usize>> {
    let gangs = groups(stages, root_inputs);
    gangs.into_values().map(|g| g.members).collect()
}

#[test]
fn piped_inputs_make_groups() {
    let chain = [
        spec(1, &[], &[]),
        spec(1, &[0], &[0]),
        spec(1, &[1], &[1]),
        spec(1, &[2], &[]),
    ];
    assert_eq!(members(&chain, &[3]), [vec![0, 1, 2]]);
    let tree = [
        spec(1, &[], &[]),
        spec(1, &[], &[]),
        spec(1, &[0, 1], &[0, 1]),
    ];
    assert_eq!(members(&tree, &[2]), [vec![0, 1, 2]]);
    let two = [
        spec(1, &[], &[]),
        spec(1, &[0], &[0]),
        spec(1, &[1], &[]),
        spec(1, &[2], &[2]),
    ];
    assert_eq!(members(&two, &[3]), [vec![0, 1], vec![2, 3]]);
}

#[test]
fn an_input_that_cannot_stream_makes_no_group() {
    let none: Vec<Vec<usize>> = Vec::new();
    // A second reader, a root that reads it too, and sides without tasks.
    let second = [
        spec(1, &[], &[]),
        spec(1, &[0], &[0]),
        spec(1, &[0, 1], &[]),
    ];
    assert_eq!(members(&second, &[2]), none);
    assert_eq!(members(&pair(1), &[0, 1]), none);
    assert_eq!(members(&pair(0), &[1]), none);
    // Not an input at all.
    let stray = [spec(1, &[], &[]), spec(1, &[], &[0])];
    assert_eq!(members(&stray, &[1]), none);
}

#[test]
fn a_group_starts_at_once_readers_first() {
    let mut s = sched(2, 2);
    let out = submit(&mut s, 1, pair(2));
    let run = orders(&out);
    assert_eq!(run.len(), 4);
    assert!(out.contains(&Action::Record(Record::Group {
        query: 1,
        stages: vec![0, 1],
        generation: 0,
        pipelined: true,
    })));
    let readers: Vec<u64> = of(&run, 1).iter().map(|t| t.0).collect();
    let sink = Pipes {
        generation: 0,
        inputs: vec![0],
        targets: Vec::new(),
    };
    let source = Pipes {
        generation: 0,
        inputs: Vec::new(),
        targets: readers,
    };
    assert_eq!(
        pipes(&out),
        [
            (1, Some(sink.clone())),
            (1, Some(sink)),
            (0, Some(source.clone())),
            (0, Some(source)),
        ]
    );
}

#[test]
fn only_the_output_of_the_sink_is_recorded() {
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(2)));
    let first = ok(&mut s, &of(&run, 0));
    assert_eq!(first, []);
    let last = ok(&mut s, &of(&run, 1));
    let recorded: Vec<u32> = (last.iter())
        .filter_map(|a| match a {
            Action::Record(Record::TaskDone { key, .. }) => Some(key.stage),
            _ => None,
        })
        .collect();
    assert_eq!(recorded, [1, 1]);
    assert!(last.contains(&Action::RootReady { query: 1 }));
}

#[test]
fn a_group_waits_for_the_outputs_it_reads() {
    let mut s = sched(2, 2);
    let stages = vec![spec(1, &[], &[]), spec(1, &[0], &[]), spec(1, &[1], &[1])];
    let run = orders(&submit(&mut s, 1, stages));
    assert_eq!(run.len(), 1);
    let next = orders(&ok(&mut s, &run));
    assert_eq!((of(&next, 1).len(), of(&next, 2).len()), (1, 1));
}

#[test]
fn a_group_larger_than_the_cluster_runs_stage_by_stage() {
    let mut s = sched(1, 3);
    let out = submit(&mut s, 1, pair(2));
    assert!(out.contains(&Action::Record(Record::Group {
        query: 1,
        stages: vec![0, 1],
        generation: 0,
        pipelined: false,
    })));
    let run = orders(&out);
    assert_eq!((run.len(), of(&run, 0).len()), (2, 2));
    assert_eq!(pipes(&out), [(0, None)]);
    let next = orders(&ok(&mut s, &run));
    assert_eq!((next.len(), of(&next, 1).len()), (2, 2));
}

#[test]
fn a_waiting_group_keeps_younger_queries_back() {
    let mut s = sched(1, 4);
    let first = orders(&submit(&mut s, 1, vec![spec(1, &[], &[])]));
    assert_eq!(orders(&submit(&mut s, 2, pair(2))), []);
    assert_eq!(orders(&submit(&mut s, 3, vec![spec(1, &[], &[])])), []);
    let next = orders(&ok(&mut s, &first));
    assert_eq!(next.len(), 4);
    assert!(next.iter().all(|(_, k)| k.query == 2));
}

#[test]
fn a_failed_task_starts_the_whole_group_again() {
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(2)));
    let sources = of(&run, 0);
    ok(&mut s, &sources[..1]);
    let out = report(&mut s, T0, sources[1], Err(Failure::Task("boom".into())));
    assert_eq!(regroups(&out), [(vec![0, 1], 1, "boom".into())]);
    for worker in [1, 2] {
        assert!(out.contains(&Action::Cancel { worker, query: 1 }));
    }
    // Not before the wait is over.
    assert_eq!(orders(&out), []);
    let out = s.handle(LATER, Event::Tick);
    let again = orders(&out);
    assert_eq!(again.len(), 4);
    assert!(again.iter().all(|(_, k)| k.stage_attempt == 1));
    let generations: Vec<Option<u32>> = (pipes(&out).into_iter())
        .map(|(_, p)| p.map(|p| p.generation))
        .collect();
    // The failed task goes to the other worker, so each stage is on one worker and gets one order.
    let (failed_on, partition) = (sources[1].0, sources[1].1.partition);
    let moved = of(&again, 0)
        .into_iter()
        .find(|t| t.1.partition == partition);
    assert_ne!(moved.unwrap().0, failed_on);
    assert_eq!(generations, [Some(1); 2]);
    // Reports of the first start change nothing.
    let old = ok(&mut s, &run);
    assert_eq!((orders(&old), regroups(&old)), (vec![], vec![]));
    assert!(!old.contains(&Action::RootReady { query: 1 }));
    assert!(ok(&mut s, &again).contains(&Action::RootReady { query: 1 }));
}

#[test]
fn a_task_that_keeps_failing_ends_the_query() {
    let mut s = sched(2, 2);
    let mut run = orders(&submit(&mut s, 1, pair(1)));
    let mut now = T0;
    for _ in 1..MAX_ATTEMPTS {
        let t = of(&run, 0)[0];
        let out = report(&mut s, now, t, Err(Failure::Task("boom".into())));
        assert_eq!(failed(&out), None);
        now += LATER;
        // Any event after the wait starts the group, a heartbeat too.
        run.clear();
        for worker in [1, 2] {
            run.extend(orders(&s.handle(now, Event::Heartbeat { worker })));
        }
        assert_eq!(run.len(), 2);
    }
    let out = report(
        &mut s,
        now,
        of(&run, 0)[0],
        Err(Failure::Task("boom".into())),
    );
    assert!(failed(&out).is_some_and(|e| e.contains(TASK_RETRIES) && e.contains("boom")));
}

#[test]
fn a_final_error_ends_the_query_at_once() {
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(1)));
    let out = report(
        &mut s,
        T0,
        of(&run, 1)[0],
        Err(Failure::Final("cast".into())),
    );
    assert_eq!(failed(&out), Some("cast"));
    assert_eq!(regroups(&out), []);
}

#[test]
fn a_broken_stream_waits_for_the_reason() {
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(1)));
    let pipe = || Err(Failure::Pipe("stream closed".into()));
    let out = report(&mut s, T0, of(&run, 1)[0], pipe());
    assert_eq!(regroups(&out), []);
    let out = report(
        &mut s,
        T0,
        of(&run, 0)[0],
        Err(Failure::Task("boom".into())),
    );
    assert_eq!(regroups(&out), [(vec![0, 1], 1, "boom".into())]);

    // Nobody tells more: the group starts again when the time is up.
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(1)));
    report(&mut s, T0, of(&run, 1)[0], pipe());
    let out = s.handle(PIPE_GRACE / 2, Event::Tick);
    assert_eq!(regroups(&out), []);
    let out = s.handle(PIPE_GRACE, Event::Tick);
    assert_eq!(regroups(&out), [(vec![0, 1], 1, "stream closed".into())]);
    assert_eq!(orders(&s.handle(LATER, Event::Tick)).len(), 2);
}

#[test]
fn a_broken_stream_with_no_task_left_needs_no_wait() {
    let mut s = sched(2, 2);
    let run = orders(&submit(&mut s, 1, pair(1)));
    ok(&mut s, &of(&run, 0));
    let broken = Err(Failure::Pipe("stream closed".into()));
    let out = report(&mut s, T0, of(&run, 1)[0], broken);
    assert_eq!(regroups(&out), [(vec![0, 1], 1, "stream closed".into())]);
}

#[test]
fn a_lost_worker_matters_only_while_it_runs_tasks_of_the_group() {
    // Two slots each, so the tasks go to different workers.
    let start = || {
        let mut s = sched(2, 2);
        let run = orders(&submit(&mut s, 1, pair(1)));
        let (source, sink) = (of(&run, 0)[0], of(&run, 1)[0]);
        assert_ne!(source.0, sink.0);
        ok(&mut s, &[source]);
        (s, source, sink)
    };
    let (mut s, source, sink) = start();
    let out = s.handle(T0, Event::WorkerLost { worker: source.0 });
    assert_eq!((regroups(&out), orders(&out)), (vec![], vec![]));
    assert!(ok(&mut s, &[sink]).contains(&Action::RootReady { query: 1 }));

    let (mut s, source, sink) = start();
    let mut out = s.handle(T0, Event::WorkerLost { worker: sink.0 });
    assert_eq!(regroups(&out).len(), 1);
    out.extend(s.handle(LATER, Event::Tick));
    let again = orders(&out);
    assert_eq!(again.len(), 2);
    assert!(again.iter().all(|t| t.0 == source.0));
}

#[test]
fn a_lost_output_of_the_sink_runs_the_group_again() {
    let mut s = sched(2, 2);
    let mut stages = pair(1);
    stages.push(spec(1, &[1], &[]));
    let run = orders(&submit(&mut s, 1, stages));
    let sink = of(&run, 1)[0];
    let reader = orders(&ok(&mut s, &run));
    assert_eq!((reader.len(), of(&reader, 2).len()), (1, 1));
    let lost = Lost {
        stage: 1,
        worker: sink.0,
        stage_attempt: 0,
        partition: None,
    };
    let mut out = report(&mut s, T0, reader[0], Err(Failure::Lost(lost)));
    let hit: Vec<Vec<u32>> = regroups(&out).into_iter().map(|r| r.0).collect();
    assert_eq!(hit, [vec![0, 1]]);
    out.extend(s.handle(LATER, Event::Tick));
    let again = orders(&out);
    assert_eq!((of(&again, 0).len(), of(&again, 1).len()), (1, 1));
    let out = ok(&mut s, &again);
    assert_eq!(of(&orders(&out), 2).len(), 1);
}
