// SPDX-License-Identifier: Apache-2.0
//! The platform commands (`login`, `whoami`, `logout`; feature `platform`, the krishiv-client crate) are part of
//! the binary when the feature is on and absent when it is off.

use std::process::Command;

fn krishiv() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_krishiv"));
    // No token from the caller's environment or home reaches the test.
    for name in [
        "KRISHIV_TOKEN",
        "KRISHIV_HOST",
        "KRISHIV_PROFILE",
        "KRISHIV_TOKEN_STORAGE",
    ] {
        cmd.env_remove(name);
    }
    cmd
}

#[expect(
    clippy::expect_used,
    reason = "a test helper: a failure here fails the test that called it"
)]
fn help() -> String {
    let out = krishiv()
        .arg("--help")
        .output()
        .expect("run krishiv --help");
    assert!(out.status.success());
    String::from_utf8(out.stdout).expect("utf-8 help")
}

fn lists(help: &str, command: &str) -> bool {
    help.lines()
        .any(|l| l.split_whitespace().next() == Some(command))
}

#[cfg(feature = "platform")]
#[test]
fn help_lists_the_platform_commands() {
    let help = help();
    for command in ["login", "whoami", "logout"] {
        assert!(lists(&help, command), "{command} missing from: {help}");
    }
}

#[cfg(not(feature = "platform"))]
#[test]
fn a_build_without_the_feature_has_no_platform_commands() {
    let help = help();
    for command in ["login", "whoami", "logout"] {
        assert!(!lists(&help, command), "{command} listed in: {help}");
    }
    let out = krishiv()
        .arg("whoami")
        .output()
        .expect("run krishiv whoami");
    assert_eq!(
        out.status.code(),
        Some(2),
        "an unknown command is a usage error"
    );
}

/// `whoami` with no stored token and none in the environment: exit 4, nothing on stdout, and no credentials
/// file is created by asking.
#[cfg(feature = "platform")]
#[test]
fn whoami_signed_out_exits_4() {
    let dir = tempfile::tempdir().expect("temp dir");
    let credentials = dir.path().join("credentials.json");
    let out = krishiv()
        .arg("whoami")
        .env("KRISHIV_CREDENTIALS", &credentials)
        .output()
        .expect("run krishiv whoami");
    assert_eq!(
        out.status.code(),
        Some(4),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty());
    assert!(!out.stderr.is_empty(), "the refusal is explained on stderr");
    assert!(!credentials.exists());
}

/// `logout` with nothing stored succeeds without contacting any host and leaves no file behind (no credentials
/// file, no lock file).
#[cfg(feature = "platform")]
#[test]
fn logout_signed_out_is_not_an_error() {
    let dir = tempfile::tempdir().expect("temp dir");
    let out = krishiv()
        .arg("logout")
        .env("KRISHIV_CREDENTIALS", dir.path().join("credentials.json"))
        .output()
        .expect("run krishiv logout");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let left = std::fs::read_dir(dir.path())
        .expect("list the temp dir")
        .count();
    assert_eq!(left, 0, "logout with nothing stored writes nothing");
}

/// `KRISHIV_TOKEN` without `KRISHIV_HOST` is refused before any request.
#[cfg(feature = "platform")]
#[test]
fn a_token_without_a_host_is_a_usage_error() {
    let dir = tempfile::tempdir().expect("temp dir");
    let out = krishiv()
        .arg("whoami")
        .env("KRISHIV_CREDENTIALS", dir.path().join("credentials.json"))
        .env("KRISHIV_TOKEN", "not-a-real-token")
        .output()
        .expect("run krishiv whoami");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "stderr: {err}");
    assert!(err.contains("KRISHIV_HOST"), "stderr: {err}");
    assert!(
        !err.contains("not-a-real-token"),
        "the token is never printed"
    );
}

/// `login` with no host (no flag, no `KRISHIV_HOST`, no stored profile) is refused before any request: nothing
/// on stdout, the reason on stderr, and no credentials file.
#[cfg(feature = "platform")]
#[test]
fn login_without_a_host_is_refused() {
    let dir = tempfile::tempdir().expect("temp dir");
    let credentials = dir.path().join("credentials.json");
    let out = krishiv()
        .arg("login")
        .arg("--token-stdin")
        .env("KRISHIV_CREDENTIALS", &credentials)
        .stdin(std::process::Stdio::null())
        .output()
        .expect("run krishiv login");
    assert_ne!(out.status.code(), Some(0));
    assert!(out.stdout.is_empty());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("host"), "stderr: {err}");
    assert!(!credentials.exists());
}
