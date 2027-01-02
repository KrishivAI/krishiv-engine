// SPDX-License-Identifier: Apache-2.0
//! A stateful query with an exactly-once file sink, killed with `SIGKILL` at every step of the commit protocol and
//! started again on the same directory. The sink's files must equal output computed without the engine: nothing lost,
//! nothing twice.
//!
//! The test binary runs itself as the killed process ([`child_process`]). The process stops at its kill point, says so
//! and waits, so where it dies does not depend on timing. What a kill does not show: a power loss (the files survive
//! in the page cache; `stream_kill/syncs.rs` has the failed syncs), a full disk, store errors and a second machine
//! taking over.
//!
//! `STREAM_KILL_SEED` and `STREAM_KILL_COUNT` set the first seed and the number of seeds of the random sweep.

#![cfg(unix)]
#![expect(clippy::unwrap_used, clippy::panic, reason = "test code")]

#[path = "stream_kill/child.rs"]
mod child;
#[path = "stream_kill/kill.rs"]
mod kill;
#[path = "stream_kill/query.rs"]
mod query;
#[path = "stream_kill/sink.rs"]
mod sink;
#[path = "stream_kill/store.rs"]
mod store;
#[path = "stream_kill/syncs.rs"]
mod syncs;

use std::collections::BTreeMap;
use std::io::{BufRead as _, BufReader};
use std::os::unix::process::ExitStatusExt as _;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use child::Job;
use kill::{FINISHED, Kill, PARKED, Point, Trap};
use krishiv_stream::WriterId;
use krishiv_stream::generation::GenerationRestore;
use krishiv_stream::log_entry::{EntryKind, decode_entry, entry_path, entry_slot};
use query::{Kind, expected_sink};
use sink::{Mode, names, staged_prefix};

/// How long one process may take to reach its kill point or its end.
const PATIENCE: Duration = Duration::from_secs(120);

const DIR: &str = "KRISHIV_KILL_DIR";
const JOB: &str = "KRISHIV_KILL_JOB";
const AT: &str = "KRISHIV_KILL_AT";

/// The killed process, not a test of its own: without a job in its environment it does nothing.
#[test]
fn child_process() {
    let Ok(dir) = std::env::var(DIR) else {
        return;
    };
    let job = std::env::var(JOB).unwrap();
    let [kind, mode, process, until] = job.split(',').collect::<Vec<_>>()[..] else {
        panic!("bad job {job}");
    };
    let job = Job {
        kind: match kind {
            "Count" => Kind::Count,
            "Join" => Kind::Join,
            other => panic!("bad kind {other}"),
        },
        mode: match mode {
            "Correct" => Mode::Correct,
            "NaiveAppend" => Mode::NaiveAppend,
            "SkipsRecovered" => Mode::SkipsRecovered,
            other => panic!("bad mode {other}"),
        },
        trap: Trap(std::env::var(AT).ok().map(|at| Kill::decode(&at))),
        sync: std::env::var(syncs::SYNC)
            .ok()
            .map(|nth| nth.parse().unwrap()),
        process: process.parse().unwrap(),
        until: until.parse().unwrap(),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(child::run(Path::new(&dir), job));
}

/// Runs one process of the query, to its end or to `kill`, where it gets `SIGKILL`.
fn process(dir: &Path, (kind, mode): (Kind, Mode), number: usize, until: u64, kill: Option<Kill>) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "child_process", "--nocapture"])
        .env(DIR, dir)
        .env(JOB, format!("{kind:?},{mode:?},{number},{until}"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped());
    if let Some(kill) = kill {
        command.env(AT, kill.encode());
    }
    let mut child = command.spawn().unwrap();
    let stdout = BufReader::new(child.stdout.take().unwrap());
    let (send, lines) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            if (line.contains(PARKED) || line.contains(FINISHED)) && send.send(line).is_err() {
                break;
            }
        }
    });
    // `Err` is a process that died or hung; the kill ends it in either case.
    let said = lines.recv_timeout(PATIENCE);
    let parked = said.as_ref().is_ok_and(|line| line.contains(PARKED));
    if parked || said.is_err() {
        child.kill().unwrap();
    }
    let status = child.wait().unwrap();
    reader.join().unwrap();
    let what = format!("process {number} of {kind:?} with kill {kill:?}: {said:?}, {status}");
    if kill.is_some() {
        assert!(parked, "missed its kill point: {what}");
        assert_eq!(status.signal(), Some(9), "{what}");
    } else {
        assert!(said.is_ok() && status.success(), "{what}");
    }
}

/// A directory with an empty checkpoint and an empty sink.
fn new_query() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for sub in ["q", "sink/out", "sink/staged"] {
        std::fs::create_dir_all(dir.path().join(sub)).unwrap();
    }
    std::fs::write(dir.path().join("q/metadata"), "{}").unwrap();
    dir
}

/// Runs the query with one process per kill and a last one that ends after epoch `until`.
fn run_query(dir: &Path, query: (Kind, Mode), kills: &[Kill], until: u64) {
    let kills = kills.iter().copied().map(Some).chain([None]);
    for (n, kill) in kills.enumerate() {
        process(dir, query, n + 1, until, kill);
    }
}

/// The committed lines of each epoch, sorted.
fn output(dir: &Path) -> BTreeMap<u64, Vec<String>> {
    let out = dir.join("sink/out");
    let mut epochs = BTreeMap::<u64, Vec<String>>::new();
    for name in names(&out) {
        let epoch = name.strip_prefix('e').unwrap().split('-').next().unwrap();
        let text = std::fs::read_to_string(out.join(&name)).unwrap();
        let lines = epochs.entry(epoch.parse().unwrap()).or_default();
        lines.extend(text.lines().map(str::to_owned));
    }
    for lines in epochs.values_mut() {
        lines.sort();
    }
    epochs
}

/// Runs the query through `kills` and checks what it committed.
fn check(kind: Kind, kills: &[Kill], until: u64) {
    let dir = new_query();
    run_query(dir.path(), (kind, Mode::Correct), kills, until);
    let what = format!("{kind:?} until {until} with kills {kills:?}");
    assert_eq!(output(dir.path()), expected_sink(kind, until), "{what}");
    let staged = names(&dir.path().join("sink/staged"));
    assert!(staged.is_empty(), "{what} left {staged:?}");
}

fn at(point: Point, epoch: u64) -> Kill {
    let epoch = if point.once() { 0 } else { epoch };
    Kill { point, epoch }
}

/// The first epoch a process runs after it was killed at `kill`, whose epoch was the first it could be killed in.
fn next_live(kill: Kill, live: u64) -> u64 {
    match kill.point {
        Point::AfterStart | Point::BeforeFirstStatePut | Point::AfterFirstStatePut => live,
        // `recover` runs in the first live commit, whose manifest is durable.
        Point::BeforeRecover | Point::AfterRecover => live + 1,
        Point::MidEpoch
        | Point::BeforeStatePut1
        | Point::BeforeStatePut2
        | Point::AfterStatePut1
        | Point::AfterStatePut2
        | Point::BeforeManifest => kill.epoch,
        _ => kill.epoch + 1,
    }
}

#[test]
fn a_query_that_is_not_killed_commits_the_expected_output() {
    check(Kind::Count, &[], 3);
    check(Kind::Join, &[], 3);
}

fn every_kill_point(kind: Kind) {
    for point in Point::ALL {
        check(kind, &[at(point, 2)], 4);
    }
}

#[test]
fn a_count_survives_a_kill_at_every_point() {
    every_kill_point(Kind::Count);
}

#[test]
fn a_join_survives_a_kill_at_every_point() {
    every_kill_point(Kind::Join);
}

/// The second kill hits the restart: while it repeats the first process's commit, or right after.
#[test]
fn a_query_survives_a_kill_during_its_restart() {
    for first in [
        Point::AfterManifest,
        Point::BetweenRenames,
        Point::AfterMark,
    ] {
        // After the mark the repeated commit is a no-op that stops at no point of the sink.
        let again: &[Point] = if first == Point::AfterMark {
            &[Point::BeforeMarker, Point::AfterMarker]
        } else {
            &[Point::BeforeRename, Point::BetweenRenames, Point::AfterMark]
        };
        for &second in again {
            check(Kind::Count, &[at(first, 1), at(second, 1)], 3);
        }
        for second in [Point::AfterStart, Point::BeforeRecover, Point::AfterRecover] {
            check(Kind::Count, &[at(first, 1), at(second, 1)], 3);
        }
    }
}

/// The second process dies while it restores the first one's state.
#[test]
fn a_query_survives_a_kill_while_it_restores_its_state() {
    for kind in [Kind::Count, Kind::Join] {
        for second in [Point::BeforeFirstStatePut, Point::AfterFirstStatePut] {
            check(kind, &[at(Point::AfterMarker, 2), at(second, 0)], 4);
        }
    }
}

/// Nine restarts in a row, each of them after a kill at another step, and each from the state the one before left.
#[test]
fn a_query_survives_nine_kills_in_a_row() {
    let kills = [
        at(Point::AfterMarker, 1),
        at(Point::MidEpoch, 2),
        at(Point::AfterStatePut1, 3),
        at(Point::AfterManifest, 4),
        at(Point::AfterFirstStatePut, 0),
        at(Point::BetweenRenames, 5),
        at(Point::BeforeStatePut2, 7),
        at(Point::BeforeRename, 8),
        at(Point::AfterMark, 9),
    ];
    check(Kind::Count, &kills, 11);
    check(Kind::Join, &kills, 11);
}

/// The epoch of the newest checkpoint in the query's log.
fn newest_checkpoint(dir: &Path) -> u64 {
    let root = dir.join("q");
    let epochs = names(&root.join("log")).into_iter().filter_map(|name| {
        let path = entry_path(entry_slot(&name)?);
        let entry = decode_entry(&std::fs::read(root.join(path)).unwrap()).unwrap();
        (entry.kind == EntryKind::Checkpoint).then(|| entry.header.epoch.unwrap())
    });
    epochs.max().unwrap()
}

/// A compaction starts when the store finds enough files, so the epoch of the kill is not fixed: the query runs on
/// until the compaction reaches the point, and the next process goes two epochs past the newest checkpoint.
fn kill_during_a_compaction(kind: Kind) {
    let query = (kind, Mode::Correct);
    for point in Point::COMPACTION {
        let dir = new_query();
        process(dir.path(), query, 1, u64::MAX, Some(at(point, 0)));
        let until = newest_checkpoint(dir.path()) + 2;
        process(dir.path(), query, 2, until, None);
        let what = format!("{kind:?} killed at {point:?}, until {until}");
        assert_eq!(output(dir.path()), expected_sink(kind, until), "{what}");
        let staged = names(&dir.path().join("sink/staged"));
        assert!(staged.is_empty(), "{what} left {staged:?}");
    }
}

#[test]
fn a_count_survives_a_kill_during_a_compaction() {
    kill_during_a_compaction(Kind::Count);
}

#[test]
fn a_join_survives_a_kill_during_a_compaction() {
    kill_during_a_compaction(Kind::Join);
}

/// Files that a dead generation staged for epochs nothing committed go; output is not touched.
#[test]
fn staged_files_of_a_dead_generation_are_removed() {
    let dir = new_query();
    let query = (Kind::Count, Mode::Correct);
    process(dir.path(), query, 1, 4, Some(at(Point::MidEpoch, 1)));
    let staged = dir.path().join("sink/staged");
    // The last one is of a run on another checkpoint root over the same directory: it stays.
    let stray = |epoch, writer| staged_prefix(0, epoch, WriterId([writer; 16])) + "p0";
    for name in [stray(2, 1), stray(9, 1), stray(9, 77)] {
        std::fs::write(staged.join(name), "stray").unwrap();
    }
    process(dir.path(), query, 2, 4, None);
    assert_eq!(names(&staged), [stray(9, 77)]);
    assert_eq!(output(dir.path()), expected_sink(Kind::Count, 4));
}

/// Damages the body of the newest checkpoint in the query's log and returns its epoch. The header stays readable: a log
/// whose head has no header needs an operator, not a fall-back.
fn damage_newest_checkpoint(dir: &Path) -> u64 {
    let root = dir.join("q");
    let slots = names(&root.join("log"));
    let newest = slots
        .iter()
        .filter_map(|name| entry_slot(name))
        .filter_map(|slot| {
            let bytes = std::fs::read(root.join(entry_path(slot))).unwrap();
            let entry = decode_entry(&bytes).unwrap();
            (entry.kind == EntryKind::Checkpoint).then(|| (slot, entry.header.epoch.unwrap()))
        })
        .max();
    let (slot, epoch) = newest.unwrap();
    let path = root.join(entry_path(slot));
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() - 3;
    bytes[at] ^= 1;
    assert!(decode_entry(&bytes).unwrap().body.is_err());
    std::fs::write(path, bytes).unwrap();
    epoch
}

/// The fall-backs of the query's starts, oldest first: the epoch restored and the highest epoch skipped.
fn fall_backs(dir: &Path) -> Vec<(Option<u64>, u64)> {
    let generations = dir.join("q/generations");
    let restores = names(&generations)
        .into_iter()
        .filter(|name| name.ends_with(".restore"));
    restores
        .filter_map(|name| {
            let bytes = std::fs::read(generations.join(name)).unwrap();
            let restore = GenerationRestore::decode(&bytes).unwrap();
            restore.fall_back.map(|f| (restore.restored_from, f.b_max))
        })
        .collect()
}

/// The path of the unreadable checkpoint still in the query's log, if any: only one that a start fell back past.
fn skipped_entry(dir: &Path) -> Option<String> {
    let root = dir.join("q");
    let slots = names(&root.join("log"));
    let mut damaged = slots
        .iter()
        .filter_map(|name| entry_slot(name))
        .filter_map(|slot| {
            let path = entry_path(slot);
            let entry = decode_entry(&std::fs::read(root.join(&path)).unwrap()).unwrap();
            (entry.body.is_err()).then(|| (path, entry.header.epoch.unwrap()))
        });
    let (path, epoch) = damaged.next()?;
    assert!(damaged.next().is_none(), "more than one damaged entry");
    let skipped = fall_backs(dir).iter().any(|(_, b_max)| *b_max == epoch);
    assert!(
        skipped,
        "epoch {epoch}'s entry is damaged, but no start fell back past it"
    );
    Some(path)
}

/// Kills the query at `first` in epoch 2, damages that epoch's checkpoint, and runs it through `then` and to its end.
/// Every start that finds no newer checkpoint restores epoch 1 and runs epoch 2 again: `expected` of them.
fn check_fall_back(kind: Kind, first: Point, then: &[Kill], expected: usize) {
    let dir = new_query();
    let query = (kind, Mode::Correct);
    process(dir.path(), query, 1, 4, Some(at(first, 2)));
    let what = format!("{kind:?} damaged after {first:?}, then kills {then:?}");
    assert_eq!(damage_newest_checkpoint(dir.path()), 2, "{what}");
    for (n, kill) in then.iter().copied().map(Some).chain([None]).enumerate() {
        process(dir.path(), query, n + 2, 4, kill);
    }
    assert_eq!(
        fall_backs(dir.path()),
        vec![(Some(1), 2); expected],
        "{what}"
    );
    assert_eq!(output(dir.path()), expected_sink(kind, 4), "{what}");
    // Staged files of the epochs that ran twice may stay: the damaged checkpoint could have named them.
    let dead = |name: &String| (0..=2).any(|e| name.contains(&format!("-e{e}-")));
    let staged = names(&dir.path().join("sink/staged"));
    assert!(staged.iter().all(dead), "{what} left {staged:?}");
}

/// The damaged checkpoint's output may be unpublished, half published, published or marked.
#[test]
fn a_query_falls_back_past_a_damaged_checkpoint() {
    for kind in [Kind::Count, Kind::Join] {
        for first in [
            Point::AfterManifest,
            Point::BetweenRenames,
            Point::AfterRenames,
            Point::AfterMark,
            Point::AfterMarker,
        ] {
            check_fall_back(kind, first, &[], 1);
        }
    }
}

/// The second kill hits the fall-back: before a checkpoint is durable past the damaged one it is done again.
#[test]
fn a_query_survives_a_kill_during_its_fall_back() {
    for first in [Point::BetweenRenames, Point::AfterMarker] {
        for (second, epoch, expected) in [
            (Point::MidEpoch, 2, 2),
            (Point::MidEpoch, 3, 2),
            (Point::BeforeManifest, 3, 2),
            (Point::AfterManifest, 3, 1),
            (Point::BeforeRecover, 3, 1),
            (Point::AfterRecover, 3, 1),
            (Point::BetweenRenames, 3, 1),
            (Point::AfterMark, 3, 1),
            (Point::AfterMarker, 3, 1),
        ] {
            check_fall_back(Kind::Count, first, &[at(second, epoch)], expected);
        }
    }
}

/// The comparison sees a duplicate: a sink that ignores what it already committed writes an epoch twice.
#[test]
fn a_sink_that_appends_blindly_is_caught() {
    let dir = new_query();
    let query = (Kind::Count, Mode::NaiveAppend);
    run_query(dir.path(), query, &[at(Point::BeforeMarker, 1)], 3);
    let (got, mut want) = (output(dir.path()), expected_sink(Kind::Count, 3));
    let twice = want.get_mut(&1).unwrap();
    twice.extend(twice.clone());
    twice.sort();
    assert_eq!(got, want);
}

/// The comparison sees a loss: a sink that skips the restored commit never writes that epoch.
#[test]
fn a_sink_that_skips_the_restored_commit_is_caught() {
    let dir = new_query();
    let query = (Kind::Count, Mode::SkipsRecovered);
    run_query(dir.path(), query, &[at(Point::BeforeRename, 1)], 3);
    let mut want = expected_sink(Kind::Count, 3);
    want.remove(&1);
    assert_eq!(output(dir.path()), want);
}

/// A small generator of repeatable choices (SplitMix64).
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| {
        text.parse()
            .unwrap_or_else(|e| panic!("bad {name} {text}: {e}"))
    })
}

#[test]
fn random_kills_lose_and_repeat_nothing() {
    let first = number("STREAM_KILL_SEED", 1);
    for seed in first..first + number("STREAM_KILL_COUNT", 3) {
        let mut random = Random(seed);
        let kind = [Kind::Count, Kind::Join][usize::from(random.below(2) == 1)];
        let mut live = 0;
        let mut kills = Vec::new();
        for _ in 0..=random.below(3) {
            let choice = usize::try_from(random.below(Point::ALL.len() as u64)).unwrap();
            let kill = at(Point::ALL[choice], live + random.below(3));
            live = next_live(kill, live);
            kills.push(kill);
        }
        eprintln!("STREAM_KILL_SEED={seed} STREAM_KILL_COUNT=1: {kind:?}, {kills:?}");
        check(kind, &kills, live + random.below(2));
    }
}
