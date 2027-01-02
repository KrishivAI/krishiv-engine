// SPDX-License-Identifier: Apache-2.0
//! A pipeline's materialized views on Iceberg, refreshed from the changes of their Iceberg sources: after every run
//! each view holds what its query gives, and the run says whether it read changes or computed the view again, and why.

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;
use krishiv_session::pipelines::{
    Definition, DeployRequest, MemberKind, MemberSpec, PipelineGraph, PipelineKey, RefreshKind,
    RunRequest, RunTrigger, Surface,
};
use tempfile::TempDir;

use super::pipeline_tests::{optional_table, session_with, sql};
use super::read_tests::{pairs, rows};
use super::write_tests::{Fault, Lake, catalog_of};
use crate::iceberg_rest::test_server::Server;

/// The query of the view `lake.db.t`.
const QUERY: &str = "SELECT id, upper(name) AS name FROM lake.db.src WHERE id <> 2";

/// A catalog with the source `src` and the tables `t` and `u` of two views, and a session over it.
struct World {
    session: Session,
    server: Server,
    src: Arc<Mutex<Lake>>,
    t: Arc<Mutex<Lake>>,
    u: Arc<Mutex<Lake>>,
    warehouse: TempDir,
    _tables: [TempDir; 3],
}

/// How one view was refreshed, and why.
type Refresh = (RefreshKind, Vec<String>);

impl World {
    /// The pipeline of `views`, each a table name and a query, deployed.
    fn new(views: &[(&str, &str)]) -> Self {
        Self::with(views, &[])
    }

    /// [`World::new`] with more runtime settings.
    fn with(views: &[(&str, &str)], more: &[(&str, &str)]) -> Self {
        let tables = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let [src, t, u] = [0, 1, 2].map(|i| {
            let mut table = optional_table(tables[i].path());
            table.metadata["table-uuid"] = format!("00000000-0000-4000-8000-00000000000{i}").into();
            // A commit whose outcome stays unknown is given up at once.
            for wait in ["min-wait-ms", "max-wait-ms"] {
                table.metadata["properties"][format!("commit.status-check.{wait}")] = "1".into();
            }
            table
        });
        let (server, lakes) = catalog_of(&[("src", &src), ("t", &t), ("u", &u)]);
        let warehouse = tempfile::tempdir().unwrap();
        // The tables are so small that the cost rule would compute every change again.
        let mut config = vec![
            ("krishiv.ivm.recomputeThreshold.mixedPercent", "100000"),
            ("krishiv.ivm.recomputeThreshold.dimensionPercent", "100000"),
        ];
        config.extend_from_slice(more);
        let session = session_with(&server, warehouse.path(), "true", &config);
        let world = Self {
            session,
            server,
            src: Arc::clone(&lakes[0]),
            t: Arc::clone(&lakes[1]),
            u: Arc::clone(&lakes[2]),
            warehouse,
            _tables: tables,
        };
        world.deploy(views);
        world
    }

    /// The pipeline is known by its storage folder, where the state of its views lives.
    fn key(&self) -> PipelineKey {
        let folder = self.warehouse.path().join("pipeline");
        PipelineKey::Storage(format!("file://{}", folder.display()))
    }

    fn deploy(&self, views: &[(&str, &str)]) {
        let mut graph = PipelineGraph::default();
        for (table, query) in views {
            let mut member = MemberSpec::new(name(table), MemberKind::MaterializedView);
            member.source = Some(Definition::Sql((*query).to_owned()));
            graph.members.push(member);
        }
        let request = DeployRequest::new(self.key(), Surface::Api, graph);
        block_on(self.session.pipelines().deploy(request)).unwrap();
    }

    fn sql(&self, text: &str) {
        sql(&self.session, text);
    }

    /// Runs the pipeline and returns how the view of `table` was refreshed.
    fn run(&self, table: &str) -> Refresh {
        self.try_run(table, false).unwrap()
    }

    fn try_run(&self, table: &str, full: bool) -> Result<Refresh, KrishivError> {
        let mut request = RunRequest::new(self.key(), RunTrigger::Manual);
        request.full_refresh_all = full;
        let member = name(table);
        let mut last = None;
        block_on(self.session.pipelines().run(request, &mut |event| {
            if let (Some(of), Some(kind)) = (event.member, event.refresh_kind)
                && of == member
            {
                last = Some((kind, event.refresh_reasons));
            }
        }))?;
        Ok(last.expect("the run refreshed the view"))
    }

    /// The rows of `table` are those of `query` now.
    fn check(&self, table: &str, query: &str) {
        let held = rows(
            &self.session,
            &format!("SELECT id, name FROM lake.db.{table}"),
        );
        assert_eq!(held, rows(&self.session, query), "lake.db.{table}");
    }

    fn held(&self) -> Vec<(i64, String)> {
        rows(&self.session, "SELECT id, name FROM lake.db.t")
    }
}

/// The name of `table`, which can also be given whole.
fn name(table: &str) -> Vec<String> {
    match table.split_once('.') {
        Some(_) => table.split('.').map(str::to_owned).collect(),
        None => ["lake", "db", table].map(str::to_owned).to_vec(),
    }
}

fn incremental() -> Refresh {
    (RefreshKind::Incremental, Vec::new())
}

fn full(reason: &str) -> Refresh {
    (RefreshKind::Full, vec![reason.to_owned()])
}

fn head(lake: &Mutex<Lake>) -> i64 {
    lake.lock().unwrap().metadata["current-snapshot-id"]
        .as_i64()
        .unwrap()
}

/// The versions of its sources that the newest commit to a view's table says it read.
fn read_by(lake: &Mutex<Lake>) -> String {
    let current = head(lake);
    let lake = lake.lock().unwrap();
    let snapshots = lake.metadata["snapshots"].as_array().unwrap();
    let newest = snapshots.iter().find(|s| s["snapshot-id"] == current);
    newest.unwrap()["summary"]["krishiv.mv.source-versions"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn a_view_follows_every_change_of_its_source_and_equals_its_query() {
    let w = World::new(&[("t", QUERY)]);
    assert_eq!(w.run("t").0, RefreshKind::Initial);
    w.check("t", QUERY);
    for change in [
        "INSERT INTO lake.db.src VALUES (4, 'd'), (5, 'e')",
        "UPDATE lake.db.src SET name = 'x' WHERE id = 1",
        "DELETE FROM lake.db.src WHERE id = 4",
        // A row the view does not have.
        "DELETE FROM lake.db.src WHERE id = 2",
    ] {
        w.sql(change);
        assert_eq!(w.run("t"), incremental(), "{change}");
        w.check("t", QUERY);
    }
    assert_eq!(w.held(), pairs(&[(1, "X"), (3, "C"), (5, "E")]));
}

#[test]
fn an_aggregate_keeps_its_state_between_runs() {
    let query =
        "SELECT id % 2 AS id, CAST(count(*) AS STRING) AS name FROM lake.db.src GROUP BY id % 2";
    let w = World::new(&[("t", query)]);
    w.run("t");
    assert_eq!(w.held(), pairs(&[(0, "1"), (1, "2")]));
    w.sql("INSERT INTO lake.db.src VALUES (5, 'e')");
    assert_eq!(w.run("t"), incremental());
    assert_eq!(w.held(), pairs(&[(0, "1"), (1, "3")]));
    w.sql("DELETE FROM lake.db.src WHERE id = 2");
    assert_eq!(w.run("t"), incremental());
    assert_eq!(w.held(), pairs(&[(1, "3")]));
}

#[test]
fn a_run_without_a_change_commits_nothing() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    let before = head(&w.t);
    let nothing = vec!["no_source_change".to_owned()];
    assert_eq!(w.run("t"), (RefreshKind::Incremental, nothing));
    assert_eq!(head(&w.t), before);
}

/// Snapshot ids are random: a newer one is as often smaller as it is larger. The runs go on until both the source
/// and the view's table had a newer snapshot with a smaller id.
#[test]
fn a_newer_snapshot_with_a_smaller_id_is_the_newer_one() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    let (mut source_fell, mut view_fell) = (false, false);
    for id in 10..74 {
        let (source, view) = (head(&w.src), head(&w.t));
        w.sql(&format!("INSERT INTO lake.db.src VALUES ({id}, 'n')"));
        assert_eq!(w.run("t"), incremental(), "row {id}");
        source_fell |= head(&w.src) < source;
        view_fell |= head(&w.t) < view;
        if source_fell && view_fell {
            break;
        }
    }
    assert!(source_fell && view_fell, "64 ids in a row were larger");
    // One more, on the state the smaller ids left.
    w.sql("DELETE FROM lake.db.src WHERE id = 1");
    assert_eq!(w.run("t"), incremental());
    w.check("t", QUERY);
}

#[test]
fn a_source_rolled_back_behind_what_was_read_is_read_again() {
    let w = World::new(&[("t", QUERY)]);
    let first = head(&w.src);
    w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
    w.run("t");
    w.sql(&format!(
        "CALL lake.system.rollback_to_snapshot('db.src', {first})"
    ));
    assert_eq!(w.run("t"), full("expired_source_snapshot"));
    assert_eq!(w.held(), pairs(&[(1, "A"), (3, "C")]));
    // The new state is good for the next changes.
    w.sql("INSERT INTO lake.db.src VALUES (6, 'f')");
    assert_eq!(w.run("t"), incremental());
    w.check("t", QUERY);
}

#[test]
fn a_source_whose_read_snapshot_expired_is_read_again() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
    w.sql("DELETE FROM lake.db.src WHERE id = 1");
    w.sql(
        "CALL lake.system.expire_snapshots(table => 'db.src', \
         older_than => TIMESTAMP '9999-01-01 00:00:00', retain_last => 1)",
    );
    assert_eq!(w.run("t"), full("expired_source_snapshot"));
    assert_eq!(w.held(), pairs(&[(3, "C"), (4, "D")]));
}

#[test]
fn a_source_dropped_and_made_again_is_read_again() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    w.sql("DELETE FROM lake.db.src WHERE id = 1");
    w.src.lock().unwrap().metadata["table-uuid"] = "00000000-0000-4000-8000-0000000000ff".into();
    assert_eq!(w.run("t"), full("expired_source_snapshot"));
    assert_eq!(w.held(), pairs(&[(3, "C")]));
}

#[test]
fn a_second_view_reads_what_the_first_committed_in_the_same_run() {
    let second = "SELECT id, concat(name, '!') AS name FROM lake.db.t WHERE id > 1";
    let w = World::new(&[("t", QUERY), ("u", second)]);
    w.run("u");
    w.check("u", second);
    for change in [
        "INSERT INTO lake.db.src VALUES (4, 'd')",
        "UPDATE lake.db.src SET name = 'x' WHERE id = 3",
    ] {
        w.sql(change);
        assert_eq!(w.run("u"), incremental(), "{change}");
        w.check("t", QUERY);
        w.check("u", second);
    }
    let held = rows(&w.session, "SELECT id, name FROM lake.db.u");
    assert_eq!(held, pairs(&[(3, "X!"), (4, "D!")]));
}

/// The table has the commit, the refresher does not know: as after a crash between the two.
#[test]
fn a_commit_the_refresher_never_learned_of_is_not_made_twice() {
    for first in [true, false] {
        let w = World::new(&[("t", QUERY)]);
        if !first {
            w.run("t");
            w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
        }
        w.t.lock().unwrap().then(&[Fault::UnknownAfterApply]);
        w.try_run("t", false).unwrap_err();
        w.t.lock().unwrap().unreadable = false;
        w.check("t", QUERY);

        // The commit is found; only what came after it is read.
        w.sql("INSERT INTO lake.db.src VALUES (5, 'e')");
        let (kind, reasons) = w.run("t");
        w.check("t", QUERY);
        if !first {
            assert_eq!((kind, reasons), incremental());
        }
        w.sql("DELETE FROM lake.db.src WHERE id = 5");
        assert_eq!(w.run("t"), incremental());
        w.check("t", QUERY);
    }
}

#[test]
fn a_full_refresh_between_two_runs_leaves_state_the_next_goes_on_from() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
    assert_eq!(
        w.try_run("t", true).unwrap(),
        full("full_refresh_requested")
    );
    w.check("t", QUERY);
    w.sql("UPDATE lake.db.src SET name = 'x' WHERE id = 4");
    assert_eq!(w.run("t"), incremental());
    w.check("t", QUERY);
}

/// Somebody else wrote into the view's table: its rows are no longer those of the saved state.
#[test]
fn a_view_whose_table_was_changed_is_computed_again() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    w.sql("DELETE FROM lake.db.t WHERE id = 1");
    w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
    let (kind, reasons) = w.run("t");
    assert_eq!(kind, RefreshKind::Full, "{reasons:?}");
    assert!(!reasons.is_empty());
    w.check("t", QUERY);
}

/// A pipeline's view is refreshed by its pipeline only, under its run lock.
#[test]
fn the_statement_for_a_view_of_the_session_does_not_know_a_pipelines_view() {
    let w = World::new(&[("t", QUERY)]);
    w.run("t");
    let commits = || {
        let seen = w.server.seen();
        seen.iter().filter(|r| r.method == "POST").count()
    };
    let before = (head(&w.t), commits());
    let asked = "REFRESH MATERIALIZED VIEW lake.db.t";
    block_on(async { w.session.sql(asked).await?.collect().await }).unwrap_err();
    assert_eq!((head(&w.t), commits()), before);
}

/// Another writer commits to `t` after this run did and before `u` reads it. What `u` reads and the version that the
/// next refresh goes on from have to be one snapshot: a view with state reads `t` as the run committed it, and its
/// commit says so; one without state can only read `t` as it is, so the run fails and the next one reads it.
#[test]
fn a_write_between_two_views_of_a_run_is_not_read_as_the_runs_own() {
    let maintained = "SELECT id, concat(name, '!') AS name FROM lake.db.t WHERE id > 1";
    let recomputed = "SELECT id, name FROM lake.db.t ORDER BY id DESC LIMIT 2";
    for (second, first_run) in [(maintained, true), (maintained, false), (recomputed, true)] {
        let w = World::new(&[("t", QUERY), ("u", second)]);
        if !first_run {
            w.run("u");
            w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
        }
        let before = head(&w.u);
        w.t.lock().unwrap().then(&[Fault::FollowedByAnother]);
        let ran = w.try_run("u", false);
        if second == recomputed {
            let refused = ran.unwrap_err().to_string();
            assert!(refused.contains("run the pipeline again"), "{refused}");
            assert_eq!(head(&w.u), before, "nothing was committed to u");
        } else {
            let (kind, added) = if first_run {
                ((RefreshKind::Initial, Vec::new()), &[][..])
            } else {
                (incremental(), &[(4, "D!")][..])
            };
            assert_eq!(ran.unwrap(), kind);
            let held = rows(&w.session, "SELECT id, name FROM lake.db.u");
            assert_eq!(held, pairs(&[&[(3, "C!")], added].concat()));
            // The other writer's snapshot is the head now; the run's own is the one before it.
            let own = head(&w.t) ^ 1;
            assert!(
                read_by(&w.u).contains(&format!("@{own}\"")),
                "{}",
                read_by(&w.u)
            );
        }
        w.sql("INSERT INTO lake.db.src VALUES (5, 'e')");
        w.run("u");
        w.check("t", QUERY);
        w.check("u", second);
    }
}

/// `t` is back at the snapshot that `u` read last time when `u` is refreshed: that is not what this run committed, so
/// `u` may not be skipped as if nothing had changed.
#[test]
fn a_rollback_between_two_views_of_a_run_is_no_reason_to_skip() {
    let maintained = "SELECT id, concat(name, '!') AS name FROM lake.db.t WHERE id > 1";
    let recomputed = "SELECT id, name FROM lake.db.t ORDER BY id DESC LIMIT 2";
    for second in [maintained, recomputed] {
        let w = World::new(&[("t", QUERY), ("u", second)]);
        w.run("u");
        let (read, before) = (head(&w.t), head(&w.u));
        w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
        w.t.lock().unwrap().then(&[Fault::FollowedByRollback]);
        let ran = w.try_run("u", false);
        assert_eq!(head(&w.t), read, "the table was not rolled back");
        if second == maintained {
            assert_eq!(ran.unwrap(), incremental());
            let held = rows(&w.session, "SELECT id, name FROM lake.db.u");
            assert_eq!(held, pairs(&[(3, "C!"), (4, "D!")]));
            assert!(!read_by(&w.u).contains(&format!("@{read}\"")));
        } else {
            let refused = ran.unwrap_err().to_string();
            assert!(refused.contains("run the pipeline again"), "{refused}");
            assert_eq!(head(&w.u), before, "nothing was committed to u");
        }
        w.run("u");
        w.check("t", QUERY);
        w.check("u", second);
    }
}

/// `t` is another table when `u` is refreshed: its id has no pin, but its name is that of a table this run committed.
#[test]
fn a_table_made_again_between_two_views_of_a_run_is_refused() {
    let maintained = "SELECT id, concat(name, '!') AS name FROM lake.db.t WHERE id > 1";
    let recomputed = "SELECT id, name FROM lake.db.t ORDER BY id DESC LIMIT 2";
    for (second, first_run) in [
        (maintained, true),
        (maintained, false),
        (recomputed, true),
        (recomputed, false),
    ] {
        let w = World::new(&[("t", QUERY), ("u", second)]);
        if !first_run {
            w.run("u");
            w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
        }
        let before = head(&w.u);
        w.t.lock().unwrap().then(&[Fault::FollowedByRecreation]);
        let refused = w.try_run("u", false).unwrap_err().to_string();
        assert!(refused.contains("run the pipeline again"), "{refused}");
        assert_eq!(head(&w.u), before, "nothing was committed to u");
        w.run("u");
        w.check("t", QUERY);
        w.check("u", second);
    }
}

/// A catalog's own name is found in any case, also in a session that tells names apart by it.
#[test]
fn a_table_made_again_is_refused_under_a_name_in_other_case() {
    let second = "SELECT id, concat(name, '!') AS name FROM lake.db.t WHERE id > 1";
    for first_run in [true, false] {
        let w = World::with(
            &[("LAKE.db.t", QUERY), ("u", second)],
            &[("spark.sql.caseSensitive", "true")],
        );
        if !first_run {
            w.run("u");
            w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
            assert_eq!(w.run("u"), incremental());
            w.sql("INSERT INTO lake.db.src VALUES (5, 'e')");
        }
        let before = head(&w.u);
        w.t.lock().unwrap().then(&[Fault::FollowedByRecreation]);
        let refused = w.try_run("u", false).unwrap_err().to_string();
        assert!(refused.contains("run the pipeline again"), "{refused}");
        assert_eq!(head(&w.u), before, "nothing was committed to u");
        w.run("u");
        w.check("t", QUERY);
        w.check("u", second);
    }
}

/// Each table keeps its id and its versions, but the query means the other one by each name.
#[test]
fn a_view_over_two_tables_that_changed_names_is_computed_again() {
    for new_row in [false, true] {
        for join in ["JOIN", "LEFT JOIN"] {
            let query = format!(
                "SELECT a.id, coalesce(b.name, '-') AS name FROM lake.db.src a {join} lake.db.t b ON a.id = b.id"
            );
            let w = World::new(&[("u", &query)]);
            w.sql("DELETE FROM lake.db.src WHERE id = 1");
            w.sql("UPDATE lake.db.t SET name = 'other' WHERE id = 2");
            w.run("u");
            w.check("u", &query);
            std::mem::swap(&mut *w.src.lock().unwrap(), &mut *w.t.lock().unwrap());
            // Another client did this: the session may keep what it loaded for a while.
            w.sql("REFRESH TABLE lake.db.src");
            w.sql("REFRESH TABLE lake.db.t");
            if new_row {
                w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
            }
            let (kind, reasons) = w.run("u");
            assert_eq!(kind, RefreshKind::Full, "{join} {reasons:?}");
            w.check("u", &query);
        }
    }
}

/// The first refresh committed, was not recorded, and the table was then made again: what it saved is of no use, but
/// its folder is not forgotten.
#[test]
fn the_state_files_of_a_refresh_into_a_dropped_table_are_found_again() {
    let second = "SELECT id, name FROM lake.db.src WHERE id > 1";
    let w = World::new(&[("t", QUERY), ("u", second)]);
    w.t.lock().unwrap().then(&[Fault::UnknownAfterApply]);
    w.try_run("t", false).unwrap_err();
    {
        let mut t = w.t.lock().unwrap();
        t.unreadable = false;
        t.metadata["table-uuid"] = "00000000-0000-4000-8000-0000000000ff".into();
    }
    w.run("t");
    w.check("t", QUERY);
    let folders = || {
        let states = w.warehouse.path().join("pipeline/_krishiv_state");
        let views = std::fs::read_dir(states).unwrap();
        let of_view = |view: std::io::Result<std::fs::DirEntry>| {
            std::fs::read_dir(view.unwrap().path()).unwrap().count()
        };
        views.map(of_view).sum::<usize>()
    };
    assert_eq!(folders(), 3, "one of u, and two of t");
    w.deploy(&[("u", second)]);
    w.run("u");
    assert_eq!(folders(), 1);
}

/// A view removed from the pipeline leaves no state files behind once the pipeline ran again.
#[test]
fn the_state_files_of_a_removed_view_are_deleted_by_the_next_run() {
    let second = "SELECT id, name FROM lake.db.src WHERE id > 1";
    let w = World::new(&[("t", QUERY), ("u", second)]);
    w.run("t");
    let folders = || {
        let states = w.warehouse.path().join("pipeline/_krishiv_state");
        std::fs::read_dir(states).unwrap().count()
    };
    assert_eq!(folders(), 2);
    w.deploy(&[("u", second)]);
    w.sql("INSERT INTO lake.db.src VALUES (4, 'd')");
    assert_eq!(w.run("u"), incremental());
    assert_eq!(folders(), 1);
    w.check("u", second);
}
