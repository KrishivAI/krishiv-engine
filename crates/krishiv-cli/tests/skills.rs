// SPDX-License-Identifier: Apache-2.0
//! `krishiv skills install` against a local skills repository, with a
//! temporary home and project folder.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn git(repository: &Path, args: &[&str]) {
    let status = Command::new("git")
        .args(["-c", "user.name=t", "-c", "user.email=t@example.invalid"])
        .args(["-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false"])
        .args(args)
        .current_dir(repository)
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?}");
}

/// Commits a skill whose text is `body` and tags it for engine `engine`.
fn release(repository: &Path, tag: &str, engine: &str, body: &str) {
    fs::create_dir_all(repository.join("skills/demo/references")).unwrap();
    fs::write(repository.join("skills/demo/SKILL.md"), body).unwrap();
    fs::write(repository.join("skills/demo/references/a.md"), "a").unwrap();
    fs::write(
        repository.join("versions.toml"),
        format!("[engine]\nversion = \"{engine}\"\n\n[platform]\nversion = \"9.9.9\"\n"),
    )
    .unwrap();
    git(repository, &["add", "-A"]);
    git(repository, &["commit", "--quiet", "-m", tag]);
    git(repository, &["tag", "-a", tag, "-m", tag]);
}

fn install(source: &Path, work: &Path, home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .args(["skills", "install", "--source"])
        .arg(source)
        .args(args)
        .current_dir(work)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .output()
        .unwrap()
}

#[test]
fn installs_the_newest_matching_tag_and_never_overwrites() {
    let (source, work, home) = (
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
        tempfile::tempdir().unwrap(),
    );
    git(source.path(), &["init", "--quiet"]);
    release(source.path(), "v0.1.0", VERSION, "old");
    release(source.path(), "v0.2.0", VERSION, "match");
    release(source.path(), "v0.10.0", "99.0.0", "other engine");
    let run = |args: &[&str]| install(source.path(), work.path(), home.path(), args);
    let skill = work.path().join(".agents/skills/demo/SKILL.md");

    let first = run(&[]);
    assert!(first.status.success(), "{first:?}");
    assert_eq!(fs::read_to_string(&skill).unwrap(), "match");
    assert!(skill.with_file_name("references").join("a.md").is_file());
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    assert_eq!(
        fs::read_dir(work.path().join(".agents/skills"))
            .unwrap()
            .count(),
        1
    );

    assert!(run(&["--project"]).status.success());

    fs::write(&skill, "my edit").unwrap();
    let changed = run(&[]);
    assert_eq!(changed.status.code(), Some(1));
    assert_eq!(fs::read_to_string(&skill).unwrap(), "my edit");

    let user = run(&["--client", "claude"]);
    assert!(user.status.success(), "{user:?}");
    assert!(home.path().join(".claude/skills/demo/SKILL.md").is_file());

    assert_eq!(
        run(&["--client", "claude", "--project"]).status.code(),
        Some(2)
    );
}

#[test]
fn without_a_matching_tag_nothing_is_installed() {
    let (source, work) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    git(source.path(), &["init", "--quiet"]);
    release(source.path(), "v0.1.0", "99.0.0", "other engine");

    let output = install(source.path(), work.path(), work.path(), &[]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("no skills tag matches Krishiv {VERSION}"))
            && stderr.contains("v0.1.0"),
        "{stderr}"
    );
    assert!(!work.path().join(".agents").exists());
}
