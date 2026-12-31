// SPDX-License-Identifier: Apache-2.0
//! `krishiv.coordinator.dir` with the real binary: the cluster record over
//! restarts and kills, one server per folder, the refused folders, and no
//! file without the key.
#![cfg(feature = "server")]
#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::io::{BufRead as _, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};

const KEY: &str = "krishiv.coordinator.dir";

fn server(spill: &Path, conf: &[String]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_krishiv"));
    command
        .env_remove("KRISHIV_LOG")
        // `--allow-root`: CI containers may run as root.
        .args(["server", "--allow-root", "--port", "0"])
        .args(["--connect-port", "0", "--conf"])
        .arg(format!("krishiv.spill.dir={}", spill.display()))
        .args(conf.iter().flat_map(|c| ["--conf", c.as_str()]));
    command
}

/// A server that listens; killed (`SIGKILL` on Unix) when dropped.
struct Running {
    child: Child,
    /// What it printed up to its last address.
    printed: Vec<String>,
    /// Held open: the server prints after its addresses, and a closed pipe would end it.
    _stdout: std::io::Lines<BufReader<std::process::ChildStdout>>,
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Running {
    fn start(spill: &Path, conf: &[String]) -> Self {
        let mut child = server(spill, conf)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn krishiv server");
        let out = child.stdout.take().expect("stdout");
        // From here on a failed assertion ends the server too.
        let mut run = Self {
            child,
            printed: Vec::new(),
            _stdout: BufReader::new(out).lines(),
        };
        let mut addresses = 0;
        while let Some(line) = run._stdout.next() {
            let line = line.expect("utf-8");
            if line.contains(" on http://") || line.contains(" on sc://") {
                addresses += 1;
            }
            run.printed.push(line);
            if addresses == 2 {
                return run;
            }
        }
        panic!("the server did not start: {:?}", run.printed);
    }

    /// The cluster id and the term of the start line.
    fn cluster(&self) -> (String, u64) {
        let line = self
            .printed
            .iter()
            .find_map(|l| l.strip_prefix("krishiv server: cluster "))
            .expect("the start line names the cluster");
        let id = line.split(' ').next().expect("an id").to_owned();
        let term = line
            .split_once("term ")
            .and_then(|(_, rest)| rest.split(',').next())
            .and_then(|t| t.parse().ok())
            .expect("a term");
        (id, term)
    }
}

/// The standard error of a server that must not start.
fn refused(spill: &Path, conf: &[String]) -> String {
    let out = server(spill, conf).output().expect("run krishiv server");
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(1), "{err}");
    assert!(
        err.contains("KRISHIV_COORDINATOR_START_REFUSED"),
        "no error class: {err}"
    );
    err
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .expect("read the folder")
        .map(|e| {
            e.expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

/// Kills a server at `starts` starts: the cluster stays the same and each
/// start leads in a later term.
fn killed_and_started_again(starts: u64) {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("coordinator");
    let conf = [format!("{KEY}={}", dir.display())];
    let mut cluster = None;
    let mut last_term = 0;
    for n in 1..=starts {
        let run = Running::start(&tmp.path().join("spill"), &conf);
        let (id, term) = run.cluster();
        assert!(term > last_term, "start {n}: term {term} after {last_term}");
        assert_eq!(*cluster.get_or_insert_with(|| id.clone()), id, "start {n}");
        last_term = term;
    }
    let view = krishiv_metadata::read(&dir)
        .expect("the log checks")
        .expect("there is a log");
    assert_eq!(view.vote_term, last_term);
}

#[test]
fn a_killed_server_starts_again_as_the_same_cluster() {
    killed_and_started_again(3);
}

/// Kills the process at a random moment of its start, too: no log that a kill
/// leaves behind is refused.
#[test]
#[ignore = "200 server starts; the nightly run has them"]
fn two_hundred_kills_never_leave_a_log_that_is_refused() {
    killed_and_started_again(20);
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("coordinator");
    let spill = tmp.path().join("spill");
    let conf = [format!("{KEY}={}", dir.display())];
    // The time that a whole start takes sets the range of the kills.
    let began = std::time::Instant::now();
    let (id, mut last_term) = Running::start(&spill, &conf).cluster();
    let whole = began.elapsed();
    for n in 0..180_u32 {
        let mut child = server(&spill, &conf)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn krishiv server");
        std::thread::sleep(whole * (n % 60) / 60);
        let _ = child.kill();
        child.wait().expect("wait");
        if n % 10 == 9 {
            let (again, term) = Running::start(&spill, &conf).cluster();
            assert_eq!(again, id, "kill {n}");
            assert!(term > last_term, "kill {n}: term {term} after {last_term}");
            last_term = term;
        }
    }
}

#[test]
fn a_second_server_on_the_folder_is_refused_and_changes_nothing() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("coordinator");
    let conf = [format!("{KEY}={}", dir.display())];
    let first = Running::start(&tmp.path().join("spill"), &conf);
    let before = krishiv_metadata::read(&dir).expect("the log checks");
    let err = refused(&tmp.path().join("spill-2"), &conf);
    assert!(err.contains("is in use by another server"), "{err}");
    assert_eq!(
        krishiv_metadata::read(&dir).expect("the log checks"),
        before
    );
    // The lock ends with the process that holds it.
    let (id, term) = first.cluster();
    drop(first);
    let (again, later) = Running::start(&tmp.path().join("spill"), &conf).cluster();
    assert_eq!(again, id);
    assert!(later > term);
}

#[test]
fn a_folder_that_queries_can_reach_is_refused_before_a_file_is_written() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    std::fs::create_dir(&data).expect("create the root");
    let spill = tmp.path().join("spill");
    let root = format!("krishiv.io.local.allowedRoots={}", data.display());
    let mut folders = vec![data.join("coordinator"), tmp.path().to_path_buf()];
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&data, tmp.path().join("link")).expect("link");
        folders.push(tmp.path().join("link/coordinator"));
    }
    let before = names(tmp.path());
    for dir in folders {
        let err = refused(&spill, &[root.clone(), format!("{KEY}={}", dir.display())]);
        assert!(err.contains("krishiv.io.local.allowedRoots"), "{err}");
    }
    assert!(names(&data).is_empty());
    assert_eq!(names(tmp.path()), before);
}

/// The server keeps the declarations of catalogs out of its configuration; the check reads them.
#[test]
fn a_folder_inside_the_warehouse_of_a_declared_catalog_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let lake = tmp.path().join("lake");
    let err = refused(
        &tmp.path().join("spill"),
        &[
            format!("krishiv.catalog.lake.warehouse={}", lake.display()),
            format!("{KEY}={}", lake.join("coordinator").display()),
        ],
    );
    assert!(err.contains("krishiv.catalog.lake.warehouse"), "{err}");
    assert!(!lake.exists(), "a refused start writes nothing");
}

#[test]
fn a_folder_with_other_files_is_refused() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("coordinator");
    std::fs::create_dir(&dir).expect("create the folder");
    std::fs::write(dir.join("notes.txt"), "mine").expect("write");
    let err = refused(
        &tmp.path().join("spill"),
        &[format!("{KEY}={}", dir.display())],
    );
    assert!(err.contains("notes.txt"), "{err}");
}

#[test]
fn without_the_key_no_file_is_written_and_the_start_says_so() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let home = tmp.path().join("home");
    std::fs::create_dir(&home).expect("create the folder");
    let spill = tmp.path().join("spill");
    let mut child = server(&spill, &[])
        .current_dir(&home)
        .env("HOME", &home)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn krishiv server");
    let out = BufReader::new(child.stdout.take().expect("stdout"));
    let said = out
        .lines()
        .map_while(Result::ok)
        .take_while(|l| !l.contains(" on sc://"))
        .any(|l| l.contains("no cluster record"));
    let left = names(&home);
    let _ = child.kill();
    child.wait().expect("wait");
    assert!(said, "the start line says that there is no record");
    assert!(left.is_empty(), "{left:?}");
}
