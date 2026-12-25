// SPDX-License-Identifier: Apache-2.0
//! `krishiv --version` reports the allocator and the commit the binary was built with.

use std::process::Command;

#[test]
fn long_version_reports_allocator() {
    let out = Command::new(env!("CARGO_BIN_EXE_krishiv"))
        .arg("--version")
        .output()
        .expect("run krishiv --version");
    assert!(out.status.success());
    let text = String::from_utf8(out.stdout).expect("utf-8 output");
    let expected = if cfg!(all(
        feature = "mimalloc",
        target_os = "linux",
        target_env = "gnu"
    )) {
        "allocator=mimalloc+remap-8MiB"
    } else if cfg!(feature = "mimalloc") {
        "allocator=mimalloc"
    } else {
        "allocator=system"
    };
    assert!(text.lines().any(|l| l == expected), "got: {text}");
    assert!(text.starts_with("krishiv "), "got: {text}");
    let commit = match option_env!("KRISHIV_GIT_SHA") {
        Some(sha) if !sha.is_empty() => format!("commit={sha}"),
        _ => "commit=unknown".to_owned(),
    };
    assert!(text.lines().any(|l| l == commit), "got: {text}");
}
