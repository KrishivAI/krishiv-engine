// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use super::super::{Event, StageSpec, TaskKey};
use super::*;

const T0: Duration = Duration::ZERO;

fn up(s: &mut Sched, worker: u64, version: u32, slots: u32) -> Vec<Action> {
    let mut out = s.handle(T0, Event::Speaks { worker, version });
    out.extend(s.handle(T0, Event::WorkerUp { worker, slots }));
    out
}

fn submit(s: &mut Sched, query: u64, tasks: u32) -> Vec<Action> {
    s.handle(
        T0,
        Event::Submit {
            query,
            stages: vec![StageSpec {
                tasks,
                ..StageSpec::default()
            }],
            root_inputs: vec![0],
        },
    )
}

fn sent(actions: &[Action]) -> Vec<(u64, TaskKey)> {
    let mut all = Vec::new();
    for action in actions {
        if let Action::RunTasks { worker, tasks, .. } = action {
            all.extend(tasks.iter().map(|&t| (*worker, t)));
        }
    }
    all
}

fn pinned(actions: &[Action]) -> Vec<(u64, u32)> {
    let pins = actions.iter().filter_map(|a| match a {
        Action::Record(Record::Pinned { query, version }) => Some((*query, *version)),
        _ => None,
    });
    pins.collect()
}

#[test]
fn a_query_runs_on_the_version_with_the_most_slots() {
    let mut s = Sched::default();
    up(&mut s, 1, 1, 2);
    up(&mut s, 2, 1, 2);
    up(&mut s, 3, 2, 3);
    assert_eq!(s.slots(), 4);
    let out = submit(&mut s, 1, 8);
    assert_eq!(pinned(&out), [(1, 1)]);
    let sent = sent(&out);
    assert_eq!(sent.len(), 4);
    assert!(sent.iter().all(|(w, _)| *w != 3), "{sent:?}");
}

#[test]
fn a_running_query_keeps_its_version_while_a_worker_of_it_is_left() {
    let mut s = Sched::default();
    up(&mut s, 1, 1, 1);
    up(&mut s, 2, 1, 1);
    let first = submit(&mut s, 1, 4);
    assert_eq!(sent(&first).len(), 2);
    // More slots of the new version change nothing for the old query; a new one takes them.
    assert_eq!(sent(&up(&mut s, 3, 2, 4)), []);
    let second = submit(&mut s, 2, 2);
    assert_eq!(pinned(&second), [(2, 2)]);
    assert!(sent(&second).iter().all(|(w, _)| *w == 3));
    assert_eq!(pinned(&s.handle(T0, Event::WorkerLost { worker: 1 })), []);
    // The last old worker goes: all of the query runs again on the new version.
    let out = s.handle(T0, Event::WorkerLost { worker: 2 });
    assert_eq!(pinned(&out), [(1, 2)]);
    assert!(!sent(&out).is_empty());
    assert!(sent(&out).iter().all(|(w, _)| *w == 3));
}
