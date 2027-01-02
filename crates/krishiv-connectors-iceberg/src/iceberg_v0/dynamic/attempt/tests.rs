// SPDX-License-Identifier: Apache-2.0
//! Tests of one table's commit against a table in memory.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use futures::FutureExt;

use super::*;

#[derive(Debug, Clone)]
struct Snapshot {
    parent: Option<i64>,
    mark: Option<u64>,
    epochs: Vec<u64>,
}

#[derive(Debug, Clone, Default)]
struct Branch {
    head: Option<i64>,
    snapshots: BTreeMap<i64, Snapshot>,
}

impl Branch {
    fn add(&mut self, mark: Option<u64>, epochs: Vec<u64>) {
        // Ids are never used again, also after a rollback.
        let id = self.snapshots.keys().last().map_or(1, |id| id + 1);
        let parent = self.head;
        self.snapshots.insert(
            id,
            Snapshot {
                parent,
                mark,
                epochs,
            },
        );
        self.head = Some(id);
    }

    /// The epochs in the table, oldest first.
    fn epochs(&self) -> Vec<u64> {
        let mut all = Vec::new();
        let mut at = self.head;
        while let Some(s) = at.and_then(|id| self.snapshots.get(&id)) {
            all.extend(s.epochs.iter().rev());
            at = s.parent;
        }
        all.reverse();
        all
    }
}

impl History for Branch {
    fn head(&self) -> Option<i64> {
        self.head
    }

    fn node(&self, id: i64) -> Option<Node> {
        self.snapshots.get(&id).map(|s| Node {
            parent: s.parent,
            mark: s.mark,
        })
    }
}

/// What happens to a request. Without a step it lands.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// Another writer commits first.
    Foreign,
    /// It lands, and the answer is lost.
    LandsUnknown,
    /// It does not land, and the answer is lost.
    Unknown,
    /// It lands together with the next request, before that one.
    LandsLate,
    /// It lands, and the coordinator dies.
    LandsThenDies,
    /// The coordinator dies, and it never lands.
    Dies,
    /// It lands twice at the network, so the answer is a conflict.
    LandsConflict,
    /// Access is denied.
    Denied,
}

#[derive(Debug, Default)]
struct World {
    branch: Branch,
    steps: VecDeque<Step>,
    late: Option<(Option<i64>, u64, Vec<u64>)>,
    intents: Vec<(IntentId, TableIntent)>,
    closed: BTreeSet<u64>,
    missing: bool,
    checked: Vec<u64>,
    loads: usize,
    requests: usize,
}

struct Fake {
    world: Mutex<World>,
    attempts: u32,
}

impl Fake {
    fn new(steps: impl IntoIterator<Item = Step>) -> Self {
        let world = World {
            steps: steps.into_iter().collect(),
            ..World::default()
        };
        Self {
            world: Mutex::new(world),
            attempts: 10,
        }
    }

    fn world(&self) -> MutexGuard<'_, World> {
        self.world.lock().unwrap()
    }

    /// The state after a restart.
    fn restarted(&self) -> TableState<Branch> {
        TableState {
            intent: self
                .world()
                .intents
                .iter()
                .max_by_key(|(id, _)| *id)
                .cloned(),
            current: None,
        }
    }
}

impl Table for Fake {
    type File = ();
    type Loaded = Branch;
    type Error = String;

    async fn load(&self) -> Result<Branch, Failure<String>> {
        let mut world = self.world();
        world.loads += 1;
        Ok(world.branch.clone())
    }

    async fn closed(&self, group: u64) -> Result<bool, Failure<String>> {
        Ok(self.world().closed.contains(&group))
    }

    async fn check_files(&self, sections: &[&Files<()>]) -> Result<(), Failure<String>> {
        let mut world = self.world();
        world.checked.extend(sections.iter().map(|s| s.epoch));
        if world.missing {
            return Err(Failure::Undecided("missing".into()));
        }
        Ok(())
    }

    async fn write_intent(
        &self,
        group: u64,
        intent: TableIntent,
    ) -> Result<IntentId, Failure<String>> {
        let mut world = self.world();
        let id = IntentId {
            group,
            generation: 1,
            n: world.intents.len() as u64,
        };
        world.intents.push((id, intent));
        Ok(id)
    }

    async fn append(
        &self,
        on: &Branch,
        mark: u64,
        sections: &[Files<()>],
    ) -> Result<Branch, Refused<String>> {
        let epochs: Vec<_> = sections.iter().map(|s| s.epoch).collect();
        let dies = {
            let mut world = self.world();
            world.requests += 1;
            if let Some((head, mark, epochs)) = world.late.take()
                && world.branch.head == head
            {
                world.branch.add(Some(mark), epochs);
            }
            let step = world.steps.pop_front();
            if matches!(step, Some(Step::Foreign)) {
                world.branch.add(None, Vec::new());
            }
            if world.branch.head != on.head {
                return Err(Refused::Conflict("moved".into()));
            }
            match step {
                Some(Step::Unknown) => return Err(Refused::Unknown("no answer".into())),
                Some(Step::LandsLate) => {
                    world.late = Some((on.head, mark, epochs));
                    return Err(Refused::Unknown("no answer".into()));
                }
                Some(Step::Denied) => {
                    return Err(Refused::Failed(Failure::Passing {
                        denied: true,
                        error: "denied".into(),
                    }));
                }
                Some(Step::Dies) => true,
                _ => {
                    world.branch.add(Some(mark), epochs);
                    match step {
                        Some(Step::LandsUnknown) => {
                            return Err(Refused::Unknown("no answer".into()));
                        }
                        Some(Step::LandsConflict) => {
                            return Err(Refused::Conflict("moved".into()));
                        }
                        Some(Step::LandsThenDies) => true,
                        _ => false,
                    }
                }
            }
        };
        if dies {
            std::future::pending::<()>().await;
        }
        Ok(self.world().branch.clone())
    }

    async fn wait(&self, _: &Branch, attempts: u32) -> bool {
        attempts < self.attempts
    }

    fn lost_mark(&self, epochs: &BTreeSet<u64>) -> String {
        format!("lost {epochs:?}")
    }
}

fn files(epoch: u64) -> Files<()> {
    Files {
        epoch,
        schema_id: 0,
        spec_id: 0,
        rows: 1,
        files: vec![()],
    }
}

fn group(number: u64, epochs: &[u64]) -> Option<(u64, Vec<Files<()>>)> {
    Some((number, epochs.iter().map(|e| files(*e)).collect()))
}

fn deferred(groups: &[u64]) -> BTreeMap<u64, Deferred<()>> {
    let record = |g: &u64| Deferred {
        table: "t".into(),
        branch: "main".into(),
        at_ms: 0,
        denied: false,
        error: String::new(),
        sections: vec![files(*g)],
    };
    groups.iter().map(|g| (*g, record(g))).collect()
}

const FRESH: Order<'static> = Order {
    uuid: "u",
    branch: "main",
    floor: Some(Floor::Group(0)),
    fresh: true,
    on_lost: OnLost::Fail,
};
const RECOVERED: Order<'static> = Order {
    fresh: false,
    ..FRESH
};

type Ended = Result<Vec<u64>, Failure<String>>;

/// `None`: the coordinator died.
fn run(
    table: &Fake,
    state: &mut TableState<Branch>,
    order: Order<'_>,
    waiting: &[u64],
    group: Option<(u64, Vec<Files<()>>)>,
) -> Option<Ended> {
    commit_table(table, state, order, deferred(waiting), group).now_or_never()
}

#[test]
fn a_second_commit_needs_no_load() {
    let table = Fake::new([]);
    let mut state = TableState::default();
    for g in 1..=3 {
        run(&table, &mut state, FRESH, &[], group(g, &[g]))
            .unwrap()
            .unwrap();
    }
    let world = table.world();
    assert_eq!(world.branch.epochs(), [1, 2, 3]);
    assert_eq!((world.loads, world.requests), (1, 3));
    assert_eq!(world.checked, [0_u64; 0]);
    let last = &world.intents[2].1;
    assert_eq!(last.landed_through, Landed::Epoch(2));
    assert_eq!((last.base, last.first), (Some(2), 3));
}

#[test]
fn an_unclear_answer_is_settled_by_the_walk() {
    for (steps, requests) in [
        (vec![Step::Foreign], 2),
        (vec![Step::Unknown], 2),
        (vec![Step::LandsUnknown], 1),
        (vec![Step::LandsConflict], 1),
        // The late one wins, and the second is refused.
        (vec![Step::LandsLate], 2),
        (vec![Step::Unknown, Step::Foreign, Step::LandsUnknown], 3),
    ] {
        let table = Fake::new(steps.clone());
        let mut state = TableState::default();
        run(&table, &mut state, FRESH, &[], group(4, &[3, 4]))
            .unwrap()
            .unwrap();
        let world = table.world();
        assert_eq!(world.branch.epochs(), [3, 4], "{steps:?}");
        assert_eq!(world.requests, requests, "{steps:?}");
    }
}

#[test]
fn a_restart_finds_what_landed() {
    for (step, requests) in [(Step::LandsThenDies, 1), (Step::Dies, 2)] {
        let table = Fake::new([step]);
        let mut state = TableState::default();
        assert!(run(&table, &mut state, FRESH, &[], group(1, &[1])).is_none());
        assert!(state.current.is_none());
        let mut state = table.restarted();
        run(&table, &mut state, RECOVERED, &[], group(1, &[1]))
            .unwrap()
            .unwrap();
        let world = table.world();
        assert_eq!(world.branch.epochs(), [1]);
        assert_eq!(world.requests, requests);
    }
}

#[test]
fn the_attempts_end() {
    let mut table = Fake::new([Step::Foreign; 3]);
    table.attempts = 2;
    let mut state = TableState::default();
    let ended = run(&table, &mut state, FRESH, &[], group(1, &[1])).unwrap();
    assert!(matches!(ended, Err(Failure::Passing { denied: false, .. })));
    assert_eq!(table.world().requests, 2);
}

#[test]
fn deferred_sections_go_in_with_the_group() {
    let table = Fake::new([Step::Denied]);
    let mut state = TableState::default();
    let ended = run(&table, &mut state, FRESH, &[], group(1, &[1])).unwrap();
    assert!(matches!(ended, Err(Failure::Passing { denied: true, .. })));

    let taken = run(&table, &mut state, FRESH, &[1], group(2, &[2]))
        .unwrap()
        .unwrap();
    assert_eq!(taken, [1]);
    assert_eq!(table.world().branch.epochs(), [1, 2]);
    // Only the files that waited are looked for.
    assert_eq!(table.world().checked, [1]);
    // A leftover record is dropped without a request.
    let taken = run(&table, &mut state, FRESH, &[1], None).unwrap().unwrap();
    assert_eq!((taken, table.world().requests), (vec![1], 2));
}

#[test]
fn a_missing_file_stops_before_the_intent() {
    let table = Fake::new([]);
    table.world().missing = true;
    let mut state = TableState::default();
    let ended = run(&table, &mut state, RECOVERED, &[], group(1, &[1])).unwrap();
    assert!(matches!(ended, Err(Failure::Undecided(e)) if e == "missing"));
    assert!(table.world().intents.is_empty());
}

/// A table whose history was expired up to a foreign commit, and an intent before that.
fn expired() -> Fake {
    let table = Fake::new([]);
    let mut state = TableState::default();
    run(&table, &mut state, FRESH, &[], group(1, &[1]))
        .unwrap()
        .unwrap();
    let mut world = table.world();
    world.branch.add(None, Vec::new());
    world.branch.snapshots.remove(&1);
    drop(world);
    table
}

#[test]
fn a_lost_mark_follows_the_option() {
    for (on_lost, epochs, requests) in [
        (OnLost::Fail, vec![], 1),
        (OnLost::Commit, vec![1], 2),
        (OnLost::Skip, vec![], 2),
    ] {
        let table = expired();
        let order = Order {
            on_lost,
            ..RECOVERED
        };
        let mut state = table.restarted();
        let ended = run(&table, &mut state, order, &[], group(1, &[1])).unwrap();
        match on_lost {
            OnLost::Fail => assert!(matches!(ended, Err(Failure::Undecided(e)) if e == "lost {1}")),
            _ => assert!(ended.is_ok()),
        }
        assert_eq!(table.world().branch.epochs(), epochs, "{on_lost:?}");
        assert_eq!(table.world().requests, requests, "{on_lost:?}");
        // The marker of either answer settles the group.
        if on_lost != OnLost::Fail {
            let mut state = table.restarted();
            run(&table, &mut state, RECOVERED, &[], group(1, &[1]))
                .unwrap()
                .unwrap();
            assert_eq!(table.world().requests, requests, "{on_lost:?}");
        }
    }
}

#[test]
fn skipped_sections_stay_out_after_a_conflict() {
    for step in [Step::Foreign, Step::LandsUnknown, Step::LandsLate] {
        let table = expired();
        table.world().steps.push_back(step);
        let order = Order {
            on_lost: OnLost::Skip,
            ..RECOVERED
        };
        let mut state = table.restarted();
        run(&table, &mut state, order, &[], group(2, &[1, 2]))
            .unwrap()
            .unwrap();
        // Epoch 2 is above every intent, so it was never tried.
        assert_eq!(table.world().branch.epochs(), [2], "{step:?}");
    }
}

#[test]
fn a_group_that_the_owner_rolled_back_stays_out() {
    let table = Fake::new([]);
    let mut state = TableState::default();
    for g in 1..=2 {
        run(&table, &mut state, FRESH, &[], group(g, &[g]))
            .unwrap()
            .unwrap();
        table.world().closed.insert(g);
    }
    table.world().branch.head = Some(1);

    // A replay asks.
    let ended = run(
        &table,
        &mut table.restarted(),
        RECOVERED,
        &[],
        group(2, &[2]),
    )
    .unwrap();
    assert!(matches!(ended, Err(Failure::Undecided(e)) if e == "lost {2}"));
    // A new group goes in, also when it is refused first, and settles the older one.
    table.world().steps.push_back(Step::Foreign);
    run(&table, &mut table.restarted(), FRESH, &[], group(3, &[3]))
        .unwrap()
        .unwrap();
    assert_eq!(table.world().branch.epochs(), [1, 3]);
    run(
        &table,
        &mut table.restarted(),
        RECOVERED,
        &[],
        group(3, &[2, 3]),
    )
    .unwrap()
    .unwrap();
    assert_eq!(table.world().branch.epochs(), [1, 3]);
}

#[test]
fn another_deferred_group_does_not_hide_a_rollback() {
    let table = Fake::new([]);
    let mut state = TableState::default();
    for g in 1..=2 {
        run(&table, &mut state, FRESH, &[], group(g, &[g]))
            .unwrap()
            .unwrap();
        table.world().closed.insert(g);
    }
    table.world().branch.head = Some(1);

    // Group 3 waits without an intent.
    let ended = run(
        &table,
        &mut table.restarted(),
        RECOVERED,
        &[3],
        group(2, &[2]),
    )
    .unwrap();
    assert!(matches!(ended, Err(Failure::Undecided(e)) if e == "lost {2}"));
}

/// After a fall-back the marker of the group can exist while the group is committed again.
#[test]
fn an_old_marker_does_not_close_the_groups_own_attempt() {
    let table = Fake::new([Step::Foreign]);
    table.world().closed.insert(1);
    let mut state = TableState::default();
    run(&table, &mut state, RECOVERED, &[], group(1, &[1]))
        .unwrap()
        .unwrap();
    assert_eq!(table.world().branch.epochs(), [1]);
}

/// Any order of refusals, lost answers, late requests, deaths and deferrals: every epoch is in the
/// table once, and in order.
#[test]
fn every_epoch_goes_in_once() {
    const STEPS: [Step; 8] = [
        Step::Foreign,
        Step::LandsUnknown,
        Step::Unknown,
        Step::LandsLate,
        Step::LandsThenDies,
        Step::Dies,
        Step::LandsConflict,
        Step::Denied,
    ];
    for seed in 0..3_000_u64 {
        let mut random = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut next = |below: u64| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random % below
        };
        let mut table = Fake::new([]);
        table.attempts = 3;
        let mut state = TableState::default();
        let mut waiting = Vec::new();
        for g in 1..=6 {
            for _ in 0..next(5) {
                let step = STEPS[usize::try_from(next(8)).unwrap()];
                table.world().steps.push_back(step);
            }
            let mut order = FRESH;
            loop {
                match run(&table, &mut state, order, &waiting, group(g, &[g])) {
                    None => {
                        state = table.restarted();
                        order = RECOVERED;
                    }
                    Some(Ok(taken)) => {
                        waiting.retain(|w| !taken.contains(w));
                        break;
                    }
                    Some(Err(Failure::Passing { .. })) => {
                        waiting.push(g);
                        break;
                    }
                    Some(Err(other)) => panic!("seed {seed}: {other:?}"),
                }
            }
            table.world().closed.insert(g);
        }
        table.world().steps.clear();
        run(&table, &mut state, FRESH, &waiting, group(7, &[7]))
            .unwrap()
            .unwrap();
        let world = table.world();
        assert_eq!(world.branch.epochs(), [1, 2, 3, 4, 5, 6, 7], "seed {seed}");
    }
}
