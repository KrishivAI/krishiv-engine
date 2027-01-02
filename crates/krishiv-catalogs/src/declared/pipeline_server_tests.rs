// SPDX-License-Identifier: Apache-2.0
//! Two servers on one pipeline catalog, each refreshing the Iceberg table of `pipeline_tests.rs`: whatever a replaced
//! server still commits, the rows of the valid one stay. Unix only, as a durable catalog in a local folder is.

use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use futures::channel::oneshot;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::pipelines::{Definition, MemberKind, MemberSpec, RunStatus};
use krishiv_session::{AccessDecision, AccessPolicy, Principal, Privilege, Securable, Session};

use super::pipeline_tests::{
    TARGET, deploy, deploy_as, optional_table, run, run_of, session_of, snapshots, sql, view_of,
};
use super::read_tests::{pairs, rows};
use super::tests::path;
use super::write_tests::catalog;
use crate::iceberg_rest::test_server::Server;

/// What one server asks the policy for while it refreshes the table `t`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// The right to modify `t`, asked before the table is loaded.
    Target,
    /// The right to read `src`, last asked when the query runs: after the epoch of the refresh was read, and before its
    /// commit.
    Source,
}

/// Everything is allowed. The run can be held at the last question of a [`Step`]: a run asks the same questions each
/// time, so an earlier run tells their number.
#[derive(Default)]
struct Hold(Mutex<HoldState>);

#[derive(Default)]
struct HoldState {
    targets: usize,
    sources: usize,
    /// The step and the number of its question to stop at; who waits for that, and what ends it.
    at: Option<(Step, usize, mpsc::Sender<()>, oneshot::Receiver<()>)>,
}

impl Hold {
    /// The questions since the last call.
    fn asked(&self) -> [usize; 2] {
        let mut state = self.0.lock().unwrap();
        [
            std::mem::take(&mut state.targets),
            std::mem::take(&mut state.sources),
        ]
    }

    /// Stops the next run at its last question of `step`. `asked` is of a whole run.
    fn arm(&self, step: Step, asked: [usize; 2]) -> Held {
        self.asked();
        let count = asked[usize::from(step == Step::Source)];
        assert!(count > 0, "a run asks for {step:?}");
        let (reached, wait) = mpsc::channel();
        let (go, held) = oneshot::channel();
        self.0.lock().unwrap().at = Some((step, count, reached, held));
        Held { wait, go }
    }
}

/// A run that stops, or stopped, at its step.
struct Held {
    wait: mpsc::Receiver<()>,
    go: oneshot::Sender<()>,
}

impl Held {
    fn reached(&self) {
        self.wait
            .recv_timeout(Duration::from_secs(60))
            .expect("the run gets to the step");
    }

    fn release(self) {
        self.go.send(()).unwrap();
    }
}

impl AccessPolicy for Hold {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let step = match securable {
            Securable::Table(t) if t.name == "t" && privilege == Privilege::Modify => {
                Some(Step::Target)
            }
            Securable::Table(t) if t.name == "src" && privilege == Privilege::Select => {
                Some(Step::Source)
            }
            _ => None,
        };
        let held = step.and_then(|step| {
            let mut state = self.0.lock().unwrap();
            let count = match step {
                Step::Target => &mut state.targets,
                Step::Source => &mut state.sources,
            };
            *count += 1;
            let count = *count;
            let (_, _, reached, held) = state
                .at
                .take_if(|(at, number, ..)| *at == step && *number == count)?;
            reached.send(()).unwrap();
            Some(held)
        });
        Box::pin(async move {
            if let Some(held) = held {
                held.await.unwrap();
            }
            Ok(AccessDecision::Allow)
        })
    }
}

/// A server on the pipeline catalog at `place`, whose own `src` has the one row `id`.
struct Peer {
    session: Session,
    hold: Arc<Hold>,
    _warehouse: tempfile::TempDir,
}

impl Peer {
    fn new(server: &Server, place: &std::path::Path, id: i64) -> Self {
        let warehouse = tempfile::tempdir().unwrap();
        let hold = Arc::new(Hold::default());
        let place = format!("file://{}", place.canonicalize().unwrap().display());
        let session = session_of(
            Some(Arc::<Hold>::clone(&hold)),
            server,
            warehouse.path(),
            "true",
            &[("krishiv.pipeline.catalogLocation", &place)],
        );
        sql(
            &session,
            "CREATE TABLE src (id BIGINT, name STRING) USING parquet",
        );
        sql(&session, &format!("INSERT INTO src VALUES ({id}, 'x')"));
        hold.asked();
        Self {
            session,
            hold,
            _warehouse: warehouse,
        }
    }

    fn deploy(&self) {
        deploy(&self.session, "SELECT id, name FROM src").unwrap();
        self.hold.asked();
    }

    /// A run that succeeds, and what it asked.
    fn run(&self) -> [usize; 2] {
        assert_eq!(run(&self.session).unwrap(), RunStatus::Succeeded);
        self.hold.asked()
    }

    /// Takes `t` out of `pipeline`, which keeps a view without a table.
    fn take_out_of(&self, pipeline: &str) {
        let mut view = MemberSpec::new(vec!["v".to_owned()], MemberKind::TemporaryView);
        view.source = Some(Definition::Sql("SELECT 1 AS one".to_owned()));
        deploy_as(&self.session, pipeline, view).unwrap();
    }

    /// Gives `t` to the new pipeline `q`.
    fn move_to_q(&self) {
        self.take_out_of("p");
        deploy_as(
            &self.session,
            "q",
            view_of("SELECT id + 10 AS id, name FROM src"),
        )
        .unwrap();
        self.hold.asked();
    }

    /// Runs in a thread of its own.
    fn spawn(&self) -> std::thread::JoinHandle<Result<RunStatus, KrishivError>> {
        self.spawn_of("p")
    }

    fn spawn_of(
        &self,
        pipeline: &'static str,
    ) -> std::thread::JoinHandle<Result<RunStatus, KrishivError>> {
        let session = self.session.clone();
        std::thread::spawn(move || run_of(&session, pipeline))
    }
}

fn replaced(run: std::thread::JoinHandle<Result<RunStatus, KrishivError>>) {
    let error = run.join().unwrap().unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PIPELINE_CATALOG_REPLACED",
        "{error}"
    );
}

fn loads(server: &Server) -> usize {
    let seen = server.seen();
    let of_table = |s: &&_| path(s) == "/v1/namespaces/db/tables/t";
    seen.iter()
        .filter(of_table)
        .filter(|s| s.method == "GET")
        .count()
}

/// A refresh of a server that was replaced never lands over the refresh of the new one, wherever it was held.
#[test]
fn a_replaced_server_does_not_write_over_the_rows_of_the_new_one() {
    for step in [Step::Target, Step::Source] {
        let dir = tempfile::tempdir().unwrap();
        let place = tempfile::tempdir().unwrap();
        let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
        let old = Peer::new(&server, place.path(), 1);
        old.deploy();
        let asked = old.run();
        assert_eq!(old.run(), asked, "each run asks the same");

        let before = loads(&server);
        let held = old.hold.arm(step, asked);
        let running = old.spawn();
        held.reached();
        let loaded = loads(&server) > before;
        assert_eq!(loaded, step == Step::Source, "{step:?}");

        let new = Peer::new(&server, place.path(), 2);
        new.run();
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]));
        let committed = snapshots(&server);
        held.release();
        replaced(running);
        assert_eq!(snapshots(&server), committed, "{step:?}");
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]), "{step:?}");
        new.run();
        assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]), "{step:?}");
    }
}

/// The replaced server commits while the new one computes: the new refresh still lands.
#[test]
fn the_new_server_refreshes_over_a_late_commit_of_the_replaced_one() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let old = Peer::new(&server, place.path(), 1);
    old.deploy();
    let asked = old.run();
    let old_held = old.hold.arm(Step::Source, asked);
    let old_running = old.spawn();
    old_held.reached();

    let new = Peer::new(&server, place.path(), 2);
    let new_held = new.hold.arm(Step::Source, asked);
    let new_running = new.spawn();
    new_held.reached();
    let committed = snapshots(&server);
    old_held.release();
    replaced(old_running);
    assert!(snapshots(&server) > committed, "the old one committed");

    new_held.release();
    assert_eq!(new_running.join().unwrap().unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(2, "x")]));
}

/// A catalog restored from an older copy can be at a lower number than the epochs its tables hold.
#[test]
fn a_restored_catalog_still_refreshes_its_tables() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let first = Peer::new(&server, place.path(), 1);
    first.deploy();
    copy_folder(place.path(), copy.path());
    first.run();
    // Each server begins above the one before it.
    for id in 2..=4 {
        let next = Peer::new(&server, place.path(), id);
        next.run();
        assert_eq!(rows(&next.session, TARGET), pairs(&[(id, "x")]));
    }

    let restored = Peer::new(&server, copy.path(), 9);
    for _ in 0..2 {
        let committed = snapshots(&server);
        restored.run();
        assert!(snapshots(&server) > committed);
        assert_eq!(rows(&restored.session, TARGET), pairs(&[(9, "x")]));
    }
}

/// Two servers on a restored catalog, both below the epochs of the table, choose the same epoch. The valid one commits
/// with a later one.
#[test]
fn two_servers_of_a_restored_catalog_do_not_share_an_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let copy = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let first = Peer::new(&server, place.path(), 1);
    first.deploy();
    copy_folder(place.path(), copy.path());
    for id in 2..=5 {
        Peer::new(&server, place.path(), id).run();
    }

    let old = Peer::new(&server, copy.path(), 8);
    let asked = old.run();
    let old_held = old.hold.arm(Step::Source, asked);
    let old_running = old.spawn();
    old_held.reached();
    let new = Peer::new(&server, copy.path(), 9);
    let new_held = new.hold.arm(Step::Source, asked);
    let new_running = new.spawn();
    new_held.reached();

    let committed = snapshots(&server);
    old_held.release();
    replaced(old_running);
    assert_eq!(snapshots(&server), committed + 1, "the old one committed");
    new_held.release();
    assert_eq!(new_running.join().unwrap().unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(9, "x")]));
}

/// The new server gave the table to another pipeline: the epochs of the two say nothing about each other, and the
/// late commit of the replaced server is refused all the same.
#[test]
fn a_replaced_server_does_not_write_over_a_table_that_moved_to_another_pipeline() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let old = Peer::new(&server, place.path(), 1);
    old.deploy();
    let asked = old.run();
    let held = old.hold.arm(Step::Source, asked);
    let running = old.spawn();
    held.reached();

    let new = Peer::new(&server, place.path(), 2);
    new.move_to_q();
    assert_eq!(run_of(&new.session, "q").unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(12, "x")]));
    held.release();
    replaced(running);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(12, "x")]));
}

/// The late commit of the replaced server comes first: the refresh of the table's new pipeline still lands.
#[test]
fn a_moved_table_is_refreshed_over_a_late_commit_of_the_replaced_server() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let old = Peer::new(&server, place.path(), 1);
    old.deploy();
    let asked = old.run();
    let old_held = old.hold.arm(Step::Source, asked);
    let old_running = old.spawn();
    old_held.reached();

    let new = Peer::new(&server, place.path(), 2);
    new.move_to_q();
    let new_held = new.hold.arm(Step::Source, asked);
    let new_running = new.spawn_of("q");
    new_held.reached();
    let committed = snapshots(&server);
    old_held.release();
    replaced(old_running);
    assert_eq!(snapshots(&server), committed + 1, "the old one committed");
    new_held.release();
    assert_eq!(new_running.join().unwrap().unwrap(), RunStatus::Succeeded);
    assert_eq!(rows(&new.session, TARGET), pairs(&[(12, "x")]));
}

/// One server: a run at work while its table goes to another pipeline does not write over the rows of that one.
#[test]
fn a_run_does_not_write_over_a_table_that_moved_on_the_same_server() {
    let dir = tempfile::tempdir().unwrap();
    let place = tempfile::tempdir().unwrap();
    let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
    let peer = Peer::new(&server, place.path(), 1);
    peer.deploy();
    let asked = peer.run();
    let held = peer.hold.arm(Step::Source, asked);
    let running = peer.spawn();
    held.reached();

    peer.move_to_q();
    assert_eq!(run_of(&peer.session, "q").unwrap(), RunStatus::Succeeded);
    held.release();
    let error = running.join().unwrap().unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivPipelineDatasetOwned,
        "{error}"
    );
    assert_eq!(rows(&peer.session, TARGET), pairs(&[(11, "x")]));
}

/// The other pipeline refreshed the table and gave it up again: no one's now, or back in the first pipeline.
#[test]
fn a_run_does_not_write_over_a_table_that_another_pipeline_had_meanwhile() {
    for back in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let place = tempfile::tempdir().unwrap();
        let (server, _lake) = catalog(&optional_table(dir.path()), &[]);
        let peer = Peer::new(&server, place.path(), 1);
        peer.deploy();
        let asked = peer.run();
        let held = peer.hold.arm(Step::Source, asked);
        let running = peer.spawn();
        held.reached();

        peer.move_to_q();
        assert_eq!(run_of(&peer.session, "q").unwrap(), RunStatus::Succeeded);
        peer.take_out_of("q");
        if back {
            peer.deploy();
        }
        let committed = snapshots(&server);
        held.release();
        let error = running.join().unwrap().unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivPipelineSelectionInvalid,
            "{error}"
        );
        assert_eq!(snapshots(&server), committed, "back: {back}");
        assert_eq!(rows(&peer.session, TARGET), pairs(&[(11, "x")]));
    }
}

fn copy_folder(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&target).unwrap();
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}
