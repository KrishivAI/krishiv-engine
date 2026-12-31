// SPDX-License-Identifier: Apache-2.0
//! `VACUUM` through a session (feature `delta`; design `0.4-delta-D1.md` §3): what it deletes and
//! keeps, its rows, its settings, what it asks the access policy, and its refusals. The rules of the
//! run itself are tested in `krishiv-connectors-delta`.
#![cfg(test)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, Principal, PrincipalKind, Privilege, Securable, Session,
};

const HOUR: Duration = Duration::from_secs(3600);

fn session() -> Session {
    Session::builder().build().unwrap()
}

/// The `path` column of `text`, in the order returned.
fn paths(s: &Session, text: &str) -> Result<Vec<String>, KrishivError> {
    block_on(async {
        let batches = s.sql(text).await?.collect().await?;
        let mut out = Vec::new();
        for b in &batches {
            assert_eq!(b.schema().field(0).name(), "path");
            assert!(b.schema().field(0).is_nullable());
            let text = texts(b.column(0));
            out.extend(text);
        }
        Ok(out)
    })
}

fn texts(column: &arrow_array::ArrayRef) -> Vec<String> {
    match column.as_string_view_opt() {
        Some(v) => v.iter().flatten().map(str::to_owned).collect(),
        None => column
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect(),
    }
}

fn run(s: &Session, text: &str) {
    block_on(async { s.sql(text).await.unwrap().collect().await.unwrap() });
}

fn class(r: Result<Vec<String>, KrishivError>) -> String {
    r.unwrap_err().error_class().name().to_owned()
}

/// The data files of the table at `dir`.
fn files(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.ends_with(".parquet"))
        .collect()
}

/// The operations of the log's commits, oldest first.
fn operations(dir: &Path) -> Vec<String> {
    let mut commits: Vec<_> = std::fs::read_dir(dir.join("_delta_log"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    commits.sort();
    commits
        .iter()
        .map(|p| {
            let text = std::fs::read_to_string(p).unwrap();
            text.lines()
                .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
                .find_map(|a| a["commitInfo"]["operation"].as_str().map(str::to_owned))
                .unwrap_or_default()
        })
        .collect()
}

/// A catalog table `t` at `dir` with one live file and one that `DELETE` removed from the log.
fn one_dead_file(s: &Session, dir: &Path) -> String {
    run(
        s,
        &format!(
            "CREATE TABLE t (id INT) USING delta LOCATION '{}'",
            dir.display()
        ),
    );
    run(s, "INSERT INTO t VALUES (1)");
    let dead = files(dir);
    run(s, "INSERT INTO t VALUES (2)");
    run(s, "DELETE FROM t WHERE id = 1");
    assert_eq!(dead.len(), 1);
    let dead = dead.into_iter().next().unwrap();
    age(dir, &dead);
    dead
}

/// Date the dead file and its tombstone one hour back: before the cut of `RETAIN 0 HOURS`
/// whatever the clock's resolution, and well within the default retention.
fn age(dir: &Path, dead: &str) {
    std::fs::File::options()
        .write(true)
        .open(dir.join(dead))
        .unwrap()
        .set_modified(SystemTime::now() - HOUR)
        .unwrap();
    // The fourth commit is the `DELETE`.
    let commit = dir.join("_delta_log/00000000000000000003.json");
    let since_epoch = (SystemTime::now() - HOUR)
        .duration_since(UNIX_EPOCH)
        .unwrap();
    let stamp = u64::try_from(since_epoch.as_millis()).unwrap();
    let mut tombstones = 0;
    let text: String = std::fs::read_to_string(&commit)
        .unwrap()
        .lines()
        .map(|line| {
            let mut action: serde_json::Value = serde_json::from_str(line).unwrap();
            if let Some(remove) = action.get_mut("remove") {
                remove["deletionTimestamp"] = stamp.into();
                tombstones += 1;
            }
            format!("{action}\n")
        })
        .collect();
    assert_eq!(tombstones, 1);
    std::fs::write(commit, text).unwrap();
}

fn no_retention_check(s: &Session) {
    run(
        s,
        "SET spark.databricks.delta.retentionDurationCheck.enabled = false",
    );
}

#[test]
fn vacuum_deletes_what_the_log_dropped_and_keeps_the_rest() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap().join("t");
    let s = session();
    let dead = one_dead_file(&s, &dir);
    let before = files(&dir);
    assert!(before.contains(&dead));

    // Within the table's retention nothing goes.
    let root = paths(&s, "VACUUM t").unwrap();
    assert_eq!(root.len(), 1, "{root:?}");
    assert_eq!(root[0], format!("file:{}", dir.display()));
    assert_eq!(files(&dir), before);

    no_retention_check(&s);
    let commits = operations(&dir).len();
    let dry = paths(&s, "VACUUM t RETAIN 0 HOURS DRY RUN").unwrap();
    assert_eq!(dry, [format!("{}/{dead}", root[0])]);
    assert_eq!(files(&dir), before, "DRY RUN deleted a file");
    assert_eq!(operations(&dir).len(), commits, "DRY RUN committed");

    assert_eq!(paths(&s, "VACUUM t RETAIN 0 HOURS").unwrap(), root);
    let mut kept = before;
    kept.remove(&dead);
    assert_eq!(files(&dir), kept);
    assert_eq!(operations(&dir)[commits..], ["VACUUM START", "VACUUM END"]);

    let rows =
        block_on(async { s.sql("SELECT id FROM t").await.unwrap().collect().await }).unwrap();
    let ids: Vec<i32> = rows
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec())
        .collect();
    assert_eq!(ids, [2]);
}

#[test]
fn the_three_ways_to_name_a_table_reach_the_same_one() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap().join("t");
    let s = session();
    one_dead_file(&s, &dir);
    no_retention_check(&s);
    let by_name = paths(&s, "VACUUM t RETAIN 0 HOURS DRY RUN").unwrap();
    assert_eq!(by_name.len(), 1);
    for target in [
        format!("'{}'", dir.display()),
        format!("delta.`{}`", dir.display()),
    ] {
        let got = paths(&s, &format!("VACUUM {target} RETAIN 0 HOURS DRY RUN")).unwrap();
        assert_eq!(got, by_name, "{target}");
    }
}

#[test]
fn a_short_retention_is_refused_before_anything_is_deleted() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap().join("t");
    let s = session();
    one_dead_file(&s, &dir);
    let before = files(&dir);
    assert_eq!(
        class(paths(&s, "VACUUM t RETAIN 0 HOURS")),
        "DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT"
    );
    run(
        &s,
        "SET spark.databricks.delta.vacuum.retentionWindowIgnore.enabled = false",
    );
    assert_eq!(
        class(paths(&s, "VACUUM t RETAIN -1 HOURS")),
        "DELTA_VACUUM_RETENTION_PERIOD_NEGATIVE"
    );
    assert_eq!(files(&dir), before);
}

#[test]
fn what_is_not_a_delta_table_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let plain = root.join("plain");
    std::fs::create_dir(&plain).unwrap();
    std::fs::write(plain.join("x.parquet"), b"x").unwrap();
    let s = session();
    run(&s, "CREATE TABLE p (id INT)");
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT 1 AS id");
    let only = "DELTA_TABLE_ONLY_OPERATION";
    assert_eq!(class(paths(&s, "VACUUM p")), only);
    for path in [&plain, &root.join("missing")] {
        assert_eq!(
            class(paths(&s, &format!("VACUUM '{}'", path.display()))),
            only
        );
        assert_eq!(
            class(paths(&s, &format!("VACUUM delta.`{}`", path.display()))),
            only
        );
    }
    assert_eq!(class(paths(&s, "VACUUM nope")), "TABLE_OR_VIEW_NOT_FOUND");
    assert!(class(paths(&s, "VACUUM v")).starts_with("EXPECT_TABLE_NOT_VIEW"));
    assert!(plain.join("x.parquet").exists());
}

/// Allows everything but `Modify` on a path that contains the text.
#[derive(Debug)]
struct ReadOnlyPath(String);

impl AccessPolicy for ReadOnlyPath {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = privilege == Privilege::Modify
            && matches!(securable, Securable::Path(p)
                if p.as_plain().is_some_and(|t| t.contains(&self.0)));
        let decision = if denied {
            AccessDecision::Deny {
                reason: "read only".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// A link to the table is the table: the policy is asked about the place the files are deleted from.
#[cfg(unix)]
#[test]
fn a_path_needs_modify_where_it_leads() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let dir = root.join("guarded");
    one_dead_file(&session(), &dir);
    let before = files(&dir);
    let link = root.join("link");
    std::os::unix::fs::symlink(&dir, &link).unwrap();

    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(Arc::new(ReadOnlyPath(dir.display().to_string())))
        .config(
            "spark.databricks.delta.retentionDurationCheck.enabled",
            "false",
        )
        .build()
        .unwrap();
    for path in [&dir, &link] {
        for target in [
            format!("'{}'", path.display()),
            format!("delta.`{}`", path.display()),
        ] {
            assert_eq!(
                class(paths(&s, &format!("VACUUM {target} RETAIN 0 HOURS"))),
                "KRISHIV_INSUFFICIENT_PERMISSIONS",
                "{target}"
            );
        }
    }
    assert_eq!(files(&dir), before);
}

/// The run is a row of `system.queries` under its own text, finished or failed as it ended.
#[test]
fn a_vacuum_is_listed_with_its_outcome() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().canonicalize().unwrap().join("t");
    let s = session();
    one_dead_file(&s, &dir);
    paths(&s, "VACUUM t").unwrap();
    paths(&s, "VACUUM t RETAIN 0 HOURS").unwrap_err();
    let states = |text: &str| {
        let q =
            format!("SELECT CAST(state AS STRING) FROM system.queries WHERE query_text = '{text}'");
        let batches = block_on(async { s.sql(&q).await.unwrap().collect().await.unwrap() });
        batches
            .iter()
            .flat_map(|b| texts(b.column(0)))
            .collect::<Vec<_>>()
    };
    assert_eq!(states("VACUUM t"), ["finished"]);
    assert_eq!(states("VACUUM t RETAIN 0 HOURS"), ["failed"]);
}
