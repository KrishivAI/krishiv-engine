// SPDX-License-Identifier: Apache-2.0
//! Grep-style tests that keep agent and review policy files honest
//! (P2-T111, P2-T122) and run the git hook shell test (P2-T134).
#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers sit outside #[test] fns"
)]

use std::path::{Path, PathBuf};
use std::process::Command;

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn read(rel: &str) -> String {
    std::fs::read_to_string(root().join(rel)).unwrap_or_else(|e| panic!("cannot read {rel}: {e}"))
}

const PERF_ITEMS: [&str; 5] = [
    "allocations per row",
    "copies",
    "dyn dispatch in hot loops",
    "locks across `.await`",
    "blocking in async",
];

#[test]
fn reviewer_agent_has_the_perf_checklist_and_perf_output_section() {
    let reviewer = read(".claude/agents/reviewer.md").to_lowercase();
    for item in PERF_ITEMS {
        assert!(
            reviewer.contains(item),
            "reviewer.md lacks perf item {item:?}"
        );
    }
    let output = reviewer
        .split("## output")
        .nth(1)
        .expect("reviewer.md has an Output section");
    assert!(
        output.contains("**perf** section"),
        "reviewer output format lacks a perf section"
    );
}

#[test]
fn pr_template_has_the_checklists() {
    let t = read(".github/pull_request_template.md").to_lowercase();
    for item in PERF_ITEMS {
        assert!(t.contains(item), "PR template lacks perf item {item:?}");
    }
    for needle in [
        "new dependency checklist (adr 0028)",
        "rust api guidelines",
        "tests run",
        "signed off",
        "spdx-license-identifier",
    ] {
        assert!(t.contains(needle), "PR template lacks {needle:?}");
    }
}

#[test]
fn spark_semantics_agent_requires_executed_expectations() {
    let a = read(".claude/agents/spark-semantics.md");
    assert!(a.contains("produced by executing Spark in the `krishiv-bench` container"));
    assert!(a.contains("T106a"));
    assert!(a.contains("Never transcribe"));
    assert!(a.contains("only for error classes"));
    assert!(a.contains("cite the\nSpark test file"));
}

#[test]
fn notice_skeleton_exists() {
    let n = read("NOTICE");
    assert!(n.contains("Apache License, Version 2.0"));
    assert!(n.contains("Apache Spark"));
}

/// Runs a hook test script as if it came from `git -c remote.origin.pushurl=... push`: git hands that setting to
/// the hook and everything it starts. The script's pushes must stay in its own temporary remote, not the decoy.
#[cfg(unix)]
fn run_hook_script_with_inherited_push_url(name: &str) {
    let decoy = std::env::temp_dir().join(format!("krishiv-decoy-{}-{name}", std::process::id()));
    let init = Command::new("git")
        .args(["init", "-q", "--bare"])
        .arg(&decoy)
        .status()
        .unwrap();
    assert!(init.success());
    let out = Command::new("sh")
        .arg(root().join(".githooks").join(name))
        .env(
            "GIT_CONFIG_PARAMETERS",
            format!("'remote.origin.pushurl={}'", decoy.display()),
        )
        // Even a script that leaks the setting can only reach local repositories here.
        .env("GIT_ALLOW_PROTOCOL", "file")
        .output()
        .unwrap();
    let refs = Command::new("git")
        .arg("--git-dir")
        .arg(&decoy)
        .arg("for-each-ref")
        .output()
        .unwrap();
    std::fs::remove_dir_all(&decoy).unwrap();
    assert!(
        refs.stdout.is_empty(),
        "{name} pushed to an inherited remote:\n{}",
        String::from_utf8_lossy(&refs.stdout)
    );
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn pre_push_hook_refuses_main_and_force_pushes() {
    run_hook_script_with_inherited_push_url("test-pre-push.sh");
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn scope_helper_maps_changed_files_to_packages_and_the_push_skips_work_it_may() {
    run_hook_script_with_inherited_push_url("test-scope.sh");
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn the_release_gate_script_refuses_red_dispatched_and_stale_nightly_runs() {
    let script = root().join(".github/scripts/test-require-green-nightly.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn the_daily_gates_select_release_branches_from_the_cut_to_the_tag() {
    let script = root().join(".github/scripts/test-open-release-branches.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn the_code_scanning_gate_refuses_high_alerts_and_undocumented_mediums() {
    let script = root().join(".github/scripts/test-code-scanning-gate.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn commit_msg_hook_adds_the_sign_off_and_still_refuses_ai_attribution() {
    let script = root().join(".githooks/test-commit-msg.sh");
    let out = Command::new("sh").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn the_identity_check_refuses_emails_off_the_allowlist() {
    let script = root().join(".githooks/test-identity.sh");
    let out = Command::new("sh").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn stop_hook_warns_only_when_code_is_over_two_hours_newer() {
    let script = root().join(".githooks/test-stop-hook.sh");
    let out = Command::new("sh").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn deny_toml_guards_object_store_coupling() {
    let deny = read("deny.toml");
    assert!(deny.contains("[[bans.features]]"));
    assert!(deny.contains("crate = \"parquet\""));
    assert!(deny.contains("deny = [\"object_store\"]"));
    assert!(deny.contains("{ crate = \"object_store\", deny-multiple-versions = true }"));
    let cargo = read("Cargo.toml");
    assert!(cargo.contains("object_store = { version = \"=0.14.2\""));
}

/// The text of the top-level job `name` of a workflow: from its key to the
/// next job's key (or the end).
fn job<'a>(workflow: &'a str, name: &str) -> &'a str {
    let key = format!("\n  {name}:\n");
    let start = workflow
        .find(&key)
        .unwrap_or_else(|| panic!("no job {name:?}"))
        + 1;
    let rest = &workflow[start..];
    let end = rest
        .match_indices('\n')
        .map(|(i, _)| i + 1)
        .find(|&i| {
            let line = rest[i..].lines().next().unwrap_or_default();
            line.starts_with("  ") && !line.starts_with("   ") && !line.starts_with("  #")
        })
        .unwrap_or(rest.len());
    &rest[..end]
}

/// The entries of the first `build-args: |` block of a job: the lines indented
/// deeper than its key, trimmed; empty when the job has none.
fn build_args_list(job: &str) -> Vec<&str> {
    let mut lines = job.lines();
    let Some(key) = lines.find(|l| l.trim() == "build-args: |") else {
        return Vec::new();
    };
    let indent = key.len() - key.trim_start().len();
    lines
        .take_while(|l| l.len() - l.trim_start().len() > indent && !l.trim().is_empty())
        .map(str::trim)
        .collect()
}

#[test]
fn build_args_list_reads_only_its_block() {
    let job = "      - uses: x\n        with:\n          build-args: |\n            A=1\n            B=2\n          push: true\n      - run: |\n          C=3\n";
    assert_eq!(build_args_list(job), ["A=1", "B=2"]);
    assert!(build_args_list("      - run: |\n          A=1\n").is_empty());
}

/// Runs `.github/scripts/stage-args.py` for `stage` over a two-member workspace: `cli` (a binary and a
/// test that needs feature `f`) and `core` (a library and a test).
#[cfg(unix)]
fn stage_args(stage: &str, scope: &str, tree: &str) -> String {
    let meta = r#"{"workspace_members": ["cli", "core"], "packages": [
        {"id": "cli", "name": "krishiv-cli", "manifest_path": "/w/cli/Cargo.toml", "targets": [
            {"name": "krishiv", "kind": ["bin"]},
            {"name": "cli_flight", "kind": ["test"], "required-features": ["f"]},
            {"name": "cli_smoke", "kind": ["test"]}]},
        {"id": "core", "name": "krishiv-core", "manifest_path": "/w/core/Cargo.toml", "targets": [
            {"name": "krishiv_core", "kind": ["lib"]},
            {"name": "core_tests", "kind": ["test"]}]},
        {"id": "dep", "name": "dep", "manifest_path": "/r/dep/Cargo.toml", "targets": [
            {"name": "dep", "kind": ["lib"]}, {"name": "dep_tests", "kind": ["test"]}]}],
        "resolve": {"nodes": [{"id": "cli", "features": ["f"]}, {"id": "core", "features": []},
            {"id": "dep", "features": []}]}}"#;
    let out = run_stage_args(meta, stage, scope, tree);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

/// Runs `.github/scripts/stage-args.py` for `stage` over the workspace `meta` and the `cargo tree` lines `tree`.
#[cfg(unix)]
fn run_stage_args(meta: &str, stage: &str, scope: &str, tree: &str) -> std::process::Output {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("meta.json"), meta).unwrap();
    std::fs::write(dir.path().join("tree.txt"), tree).unwrap();
    Command::new("python3")
        .arg("-I")
        .arg(root().join(".github/scripts/stage-args.py"))
        .args([stage, "meta.json", "tree.txt", scope])
        .current_dir(dir.path())
        .output()
        .unwrap()
}

#[test]
#[cfg(unix)] // runs python3 the way the CI step does
fn the_staged_test_run_reads_proc_macro_members_and_refuses_a_split_test_name() {
    // `macros` is a proc-macro with a test that needs `g`; `cli` and `core` both have a test `server`, and
    // only cli's needs feature `f`.
    let meta = r#"{"workspace_members": ["cli", "core", "pm"], "packages": [
        {"id": "cli", "name": "krishiv-cli", "manifest_path": "/w/cli/Cargo.toml", "targets": [
            {"name": "krishiv", "kind": ["bin"]},
            {"name": "server", "kind": ["test"], "required-features": ["f"]}]},
        {"id": "core", "name": "krishiv-core", "manifest_path": "/w/core/Cargo.toml", "targets": [
            {"name": "krishiv_core", "kind": ["lib"]}, {"name": "server", "kind": ["test"]}]},
        {"id": "pm", "name": "krishiv-macros", "manifest_path": "/w/pm/Cargo.toml", "targets": [
            {"name": "krishiv_macros", "kind": ["proc-macro"]},
            {"name": "macro_tests", "kind": ["test"], "required-features": ["g"]}]}],
        "resolve": {"nodes": [{"id": "cli", "features": ["f"]}, {"id": "core", "features": []},
            {"id": "pm", "features": ["g"]}]}}"#;
    let stdout = |stage: &str, scope: &str, tree: &str| {
        let out = run_stage_args(meta, stage, scope, tree);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    };
    // cargo prints a proc-macro as `name vX (proc-macro) (/path)`: its features are read, so its test runs.
    let pm = "krishiv-macros v0.3.1 (proc-macro) (/w/pm)|g\n";
    assert_eq!(stdout("m-r", "-p krishiv-macros", pm), "--test macro_tests");
    assert_eq!(stdout("units", "-p krishiv-macros", pm), "--lib");
    // Both `server` targets on: named once (cargo runs it in both members).
    let on = "krishiv-cli v0.3.1 (/w/cli)|f\nkrishiv-core v0.3.1 (/w/core)|\n";
    assert_eq!(
        stdout("s", "-p krishiv-cli -p krishiv-core", on),
        "--test server"
    );
    assert_eq!(stdout("s", "", ""), "--test server");
    // One on, one off: cargo would refuse `--test server`, so the helper fails and names both members.
    let off = "krishiv-cli v0.3.1 (/w/cli)|\nkrishiv-core v0.3.1 (/w/core)|\n";
    let out = run_stage_args(meta, "s", "-p krishiv-cli -p krishiv-core", off);
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success()
            && err.contains("`server` is in krishiv-cli (off), krishiv-core (on)"),
        "{err}"
    );
    // Only cli in scope with `f` off: its `server` is simply not named.
    assert_eq!(
        stdout("s", "-p krishiv-cli", "krishiv-cli v0.3.1 (/w/cli)|\n"),
        ""
    );
}

#[test]
#[cfg(unix)] // runs python3 the way the CI step does
fn the_staged_test_run_names_only_targets_its_selection_has() {
    // The workspace: both unit kinds, and every member's test whose features the resolve has on.
    assert_eq!(stage_args("units", "", ""), "--lib --bins");
    assert_eq!(
        stage_args("a-c", "", ""),
        "--test cli_flight --test cli_smoke --test core_tests"
    );
    // A krishiv-cli-only scope has no library: `--lib` would make cargo refuse the whole stage.
    let cli = "krishiv-cli v0.3.1 (/w/cli)|\n";
    assert_eq!(stage_args("units", "-p krishiv-cli", cli), "--bins");
    // Feature `f` is off in that selection, so its test is not named; a range with nothing prints nothing.
    assert_eq!(stage_args("a-c", "-p krishiv-cli", cli), "--test cli_smoke");
    assert_eq!(stage_args("d-l", "-p krishiv-cli", cli), "");
    let both = "krishiv-cli v0.3.1 (/w/cli)|f\nkrishiv-core v0.3.1 (/w/core)|\n";
    assert_eq!(
        stage_args("units", "-p krishiv-cli -p krishiv-core", both),
        "--lib --bins"
    );
    assert_eq!(
        stage_args("a-c", "-p krishiv-cli -p krishiv-core", both),
        "--test cli_flight --test cli_smoke --test core_tests"
    );
    assert_eq!(
        stage_args(
            "units",
            "-p krishiv-core",
            "krishiv-core v0.3.1 (/w/core)|\n"
        ),
        "--lib"
    );
}

#[test]
fn ci_policy_wiring() {
    let ci = read(".github/workflows/ci.yml");
    for needle in ["cargo xtask changes", "cargo hack check --each-feature"] {
        assert!(ci.contains(needle), "ci.yml lacks {needle:?}");
    }
    // Three CI tiers (owner 2026-12-05). Tier 1, a pull request: its crates and their dependents only
    // (`coverage-scope`), with the shard count and the wheel legs that scope needs.
    let changes = job(&ci, "changes");
    for needle in [
        // `--tests`: a workspace-wide path beside a crate's change tests the workspace.
        "env -u GITHUB_OUTPUT cargo xtask coverage-scope --tests --base \"$BASE_SHA\" --head \"$HEAD_SHA\"",
        "      packages: ${{ steps.scope.outputs.packages }}\n",
        "      shards: ${{ steps.scope.outputs.shards }}\n",
        "      wheel-legs: ${{ steps.wheel-legs.outputs.legs }}\n",
        "            shards='[1, 2, 3, 4, 5, 6]'\n",
    ] {
        assert!(changes.contains(needle), "changes lacks {needle:?}");
    }
    let shard = job(&ci, "test-shard");
    for needle in [
        "        shard: ${{ fromJSON(needs.changes.outputs.shards) }}\n",
        "          PACKAGES: ${{ needs.changes.outputs.packages }}\n",
        "--partition \"hash:$SHARD/$TOTAL\"",
        // The scoped run is staged as the workspace one (one krishiv-session change selects ~480 test
        // executables): the selection is on every stage and no stage runs the scope whole.
        "            select=$PACKAGES\n",
        "            select=--workspace\n",
        // The helper decides each stage's targets, the unit stage included: `--lib` is an error for a
        // scope without a library (a krishiv-cli-only change).
        "          for range in units a-c d-l m-r s t-z; do\n",
        "python3 -I .github/scripts/stage-args.py \"$range\"",
        "            stage $select $args\n",
        "cargo tree --locked $PACKAGES -e normal,build,dev",
    ] {
        assert!(shard.contains(needle), "test-shard lacks {needle:?}");
    }
    assert!(
        !shard.contains("            stage $PACKAGES\n")
            && !shard.contains("exit 0")
            && !shard.contains("stage $select --lib"),
        "the scoped run builds its whole selection in one stage"
    );
    // The `hack` cache is saved on main only, by one shard (the job no longer runs on a pull request).
    assert!(
        job(&ci, "hack-shard").contains(
            "          save-if: ${{ github.ref == 'refs/heads/main' && matrix.shard == 1 }}\n"
        ),
        "hack-shard never saves its cache"
    );
    assert!(
        job(&ci, "wheels")
            .contains("      matrix: ${{ fromJSON(needs.changes.outputs.wheel-legs) }}\n"),
        "the wheel legs come from `changes`"
    );
    // Tier 3: nightly, release branches and pushes to main only (a skipped required check passes).
    for name in ["hack-shard", "msrv", "release-dry-run"] {
        let condition = "    if: needs.changes.outputs.rust == 'true' && github.event_name != 'pull_request' && github.event_name != 'merge_group'";
        assert!(
            job(&ci, name).lines().any(|line| line == condition),
            "{name} runs on neither a pull request nor the merge queue"
        );
    }
    // The fuzz build also runs on a pull request that changes unsafe or SIMD paths and fuzz/ or a crate it links;
    // the `docs-rust` check follows its own path filter.
    assert!(
        job(&ci, "fuzz-build").lines().any(|line| line
            == "    if: needs.changes.outputs.rust == 'true' && ((github.event_name == 'pull_request' && needs.changes.outputs.miri == 'true' && needs.changes.outputs.fuzz == 'true') || (github.event_name != 'pull_request' && github.event_name != 'merge_group'))"),
        "fuzz-build runs nightly, or on a pull request when its paths change"
    );
    assert!(
        job(&ci, "docs-rust").lines().any(|line| line
            == "    if: needs.changes.outputs.docsref == 'true' && (github.event_name == 'pull_request' || github.event_name == 'merge_group')"),
        "docs-rust runs on a pull request or in the merge queue, when its paths change"
    );
    assert!(
        job(&ci, "docs-rust").contains("cargo xtask docs-rust --check"),
        "docs-rust checks the generated pages"
    );
    // The fuzz path filter lists every `krishiv-*` crate the fuzz workspace resolves, and every crate a target
    // includes by `#[path]` (review of #1256).
    let filter = ci
        .lines()
        .find(|line| line.contains("grep -qE '^(fuzz/|crates/krishiv-("))
        .expect("the fuzz path filter");
    let fuzz_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../fuzz");
    let lock = std::fs::read_to_string(fuzz_root.join("Cargo.lock")).expect("fuzz/Cargo.lock");
    for name in lock
        .lines()
        .filter_map(|l| l.strip_prefix("name = \"krishiv-")?.strip_suffix('"'))
        .filter(|n| *n != "fuzz")
    {
        let listed = filter.contains(&format!("|{name}|"))
            || filter.contains(&format!("({name}|"))
            || filter.contains(&format!("|{name})"));
        assert!(
            listed,
            "the fuzz filter lacks krishiv-{name} (fuzz/Cargo.lock links it)"
        );
    }
    for entry in std::fs::read_dir(fuzz_root.join("fuzz_targets")).expect("fuzz targets") {
        let text = std::fs::read_to_string(entry.expect("entry").path()).expect("target source");
        for line in text
            .lines()
            .filter(|l| l.contains("#[path = \"../../crates/"))
        {
            let path = line
                .split("../../")
                .nth(1)
                .and_then(|r| r.split('"').next())
                .expect("path");
            let krate = path
                .split('/')
                .nth(1)
                .expect("crate")
                .trim_start_matches("krishiv-");
            let listed = filter.contains(&format!("|{krate}|"))
                || filter.contains(&format!("({krate}|"))
                || filter.contains(&format!("|{krate})"))
                || filter.contains(&path.replace('.', "\\."));
            assert!(listed, "the fuzz filter lacks the included file {path}");
        }
    }
    // The required `hack` check passes a skipped partition only on a pull request or in the merge queue.
    let hack = job(&ci, "hack");
    for needle in [
        "    needs: [changes, hack-shard, fuzz-build, docs-rust, vortex]\n",
        // A docs-only change under docs/reference/rust/ has rust=false but runs docs-rust, so `hack` must run too.
        "    if: always() && (needs.changes.outputs.rust == 'true' || needs.changes.outputs.docsref == 'true')\n",
        "FUZZ: ${{ needs.fuzz-build.result }}",
        "DOCS: ${{ needs.docs-rust.result }}",
        "VORTEX: ${{ needs.vortex.result }}",
        "[ \"$RESULT\" = success ] || { [ \"$RESULT\" = skipped ] && { [ \"$EVENT\" = pull_request ] || [ \"$EVENT\" = merge_group ]; }; }",
    ] {
        assert!(hack.contains(needle), "hack lacks {needle:?}");
    }
    // The rejecting loop itself, run for each result: success and skipped pass; failure and cancelled fail.
    let reject = "for r in \"$FUZZ\" \"$DOCS\" \"$VORTEX\"; do [ \"$r\" != failure ] && [ \"$r\" != cancelled ] || exit 1; done";
    assert!(
        hack.contains(reject),
        "hack lacks the loop rejecting failed fuzz-build, docs-rust and vortex results"
    );
    for (result, passes) in [
        ("success", true),
        ("skipped", true),
        ("failure", false),
        ("cancelled", false),
    ] {
        for (fuzz, docs, vortex) in [
            (result, "success", "success"),
            ("success", result, "success"),
            ("success", "success", result),
        ] {
            let status = std::process::Command::new("bash")
                .args(["-c", reject])
                .env("FUZZ", fuzz)
                .env("DOCS", docs)
                .env("VORTEX", vortex)
                .status()
                .expect("bash runs");
            assert_eq!(
                status.success(),
                passes,
                "FUZZ={fuzz} DOCS={docs} VORTEX={vortex}"
            );
        }
    }
    // The fuzz targets are built by their own job.
    let fuzz_build = job(&ci, "fuzz-build");
    for needle in [
        "    needs: changes\n",
        "        run: cargo \"+$NIGHTLY\" fuzz build $PROFILE_FLAG --target x86_64-unknown-linux-gnu\n",
        // A pull request's build is cold, so it skips optimisation; other runs build optimised with debug assertions.
        "          PROFILE_FLAG: ${{ github.event_name == 'pull_request' && '--dev' || '' }}\n",
    ] {
        // Whole lines: a deeper-indented step-level `if:` or `run:` must not match.
        assert!(
            fuzz_build.lines().any(|line| line == needle.trim_end()),
            "fuzz-build lacks {needle:?}"
        );
    }
    // Each gate runs once (owner 2026-11-08): ci.yml has no push or schedule trigger; the nightly run is
    // nightly.yml, which calls ci.yml; a push to main only measures (main-measure.yml after approved growth, codspeed.yml).
    let on_block: Vec<&str> = ci
        .lines()
        .skip_while(|l| *l != "on:")
        .skip(1)
        .take_while(|l| !l.is_empty())
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    assert!(
        !on_block.iter().any(|l| l.trim_start().starts_with("schedule:") || l.trim_start().starts_with("push:")),
        "ci.yml has no push or schedule trigger: {on_block:?}"
    );
    assert!(
        on_block.contains(&"  workflow_call:"),
        "nightly.yml calls ci.yml"
    );
    let nightly = read(".github/workflows/nightly.yml");
    assert!(
        nightly.contains("  ci:\n") && nightly.contains("    uses: $/.github/workflows/ci.yml"),
        "nightly.yml runs the jobs of ci.yml on main"
    );
    // Tier 2, the merge queue: the workspace tests, the two main wheels, clippy, docs and layering. The fast
    // pull-request gates, miri and the tier-3 jobs do not run there.
    for name in [
        "text-lint",
        "python-quality",
        "fmt",
        "deny",
        "machete",
        "connect-protos",
        "plan-protos",
        "msrv",
        "wheels-targets",
        "miri-kernels",
        "miri-kernels-tests",
        "miri-bridges",
        "udf-sandbox-docker",
        "hack-shard",
        "fuzz-build",
    ] {
        assert!(
            without_runner(job(&ci, name)).contains("github.event_name != 'merge_group'")
                || without_runner(job(&ci, name)).contains("github.event_name == 'pull_request'"),
            "{name} must not run in the merge queue"
        );
    }
    // `hack` (its check runs there too, and passes the tier-3 partitions it skipped) is checked above.
    for name in [
        "test",
        "test-shard",
        "test-extra",
        "clippy",
        "docs",
        "layering",
    ] {
        assert!(
            !without_runner(job(&ci, name)).contains("merge_group"),
            "{name} must run in the merge queue"
        );
    }
    // Shorter queue runs (owner 2026-12-27): the image and npm builds do not decide a merge, so they run on
    // night instead, and `test` no longer waits for them.
    assert!(
        job(&ci, "test").contains("    needs: [changes, test-shard, test-extra]\n"),
        "test waits for the shards only"
    );
    let nightly = read(".github/workflows/nightly.yml");
    for name in ["docker", "js-packages"] {
        assert!(
            !ci.contains(&format!("\n  {name}:\n")),
            "{name} does not run in ci.yml"
        );
        assert!(
            nightly.contains(&format!("\n  {name}:\n")),
            "{name} runs every night"
        );
    }
    // GitHub refuses to start a run whose called workflow asks for more than the caller job grants.
    assert!(
        job(&nightly, "js-packages").contains("      id-token: write\n"),
        "js-packages grants what the npm release job asks for"
    );
    let wheels_if = job(&ci, "wheels")
        .lines()
        .find(|l| l.starts_with("    if: "))
        .unwrap_or_default()
        .to_owned();
    // CI split (owner 2026-12-10), tier B: the wheels run on a pull request and in the merge queue only when
    // the wheels can change; `changes.python` is computed for both events (nightly sets it).
    assert!(
        !wheels_if.contains("merge_group")
            && wheels_if.contains("needs.changes.outputs.python == 'true'"),
        "the wheels run when the wheels can change: {wheels_if}"
    );
    // The Python diff coverage gate needs a wheel on the pull request: `run-full-ci` plus python/krishiv.
    for needle in [
        "      pycov: ${{ steps.full.outputs.pycov }}\n",
        "git diff --name-only \"$BASE_SHA...$HEAD_SHA\" -- python/krishiv",
    ] {
        assert!(changes.contains(needle), "changes lacks {needle:?}");
    }
    assert!(
        wheels_if.contains("needs.changes.outputs.pycov == 'true' ||"),
        "the Python diff coverage gate is reachable on a pull request: {wheels_if}"
    );
    assert!(
        job(&ci, "wheels-ok").contains("[ \"$PYCOV\" != true ] || exit 1"),
        "a skipped wheel fails when the diff gate was asked for"
    );
    assert!(
        changes.contains("if { [ \"$EVENT\" = \"pull_request\" ] || [ \"$EVENT\" = \"merge_group\" ]; } && ! git diff"),
        "changes.python is path-scoped in the merge queue too"
    );
    // Tier B: the UI and proto checks follow their paths.
    for (name, output) in [
        ("ui", "ui"),
        ("connect-protos", "protos"),
        ("plan-protos", "protos"),
        ("admin-protos", "protos"),
    ] {
        let condition = format!("needs.changes.outputs.{output} == 'true'");
        assert!(
            job(&ci, name)
                .lines()
                .any(|l| l.starts_with("    if: ") && l.contains(&condition)),
            "{name} is path-scoped on {output}"
        );
    }
    // Tier C: test-extra, budgets-measure and the budgets gate run in the merge queue and with the
    // `run-full-ci` label; on any other pull request each reports its check at once (every step after the
    // pass-through is guarded by `changes.full`).
    assert!(
        changes.contains(
            "full=$(gh api \"repos/$REPO/issues/$PR/labels\" --jq 'any(.[]; .name == \"run-full-ci\")')"
        ) && changes.contains("      full: ${{ steps.full.outputs.full }}\n"),
        "changes lacks the `full` output"
    );
    for name in ["test-extra", "budgets-measure", "budgets"] {
        let body = job(&ci, name);
        let steps: Vec<&str> = body.split("\n      - ").skip(1).collect();
        assert!(
            steps.len() > 2
                && steps[1].contains(
                    "name: CI split pass-through\n        if: needs.changes.outputs.full != 'true'"
                ),
            "{name}: the step after the runner hardening is the pass-through"
        );
        for step in &steps[2..] {
            assert!(
                step.contains("needs.changes.outputs.full == 'true'"),
                "{name}: a step is not guarded by `changes.full`: {step}"
            );
        }
    }
    // A queue entry whose base script ignores EVENT is not judged (bootstrap of the CI split).
    assert!(
        job(&ci, "budgets").contains(
            "if [ \"$EVENT\" = merge_group ] && ! grep -qF 'EVENT:-pull_request' .github/scripts/budgets-measurement.sh; then"
        ) && read(".github/scripts/budgets-measurement.sh").contains("event=${EVENT:-pull_request}"),
        "the budgets gate passes a queue entry whose base cannot find a merge_group measurement"
    );
    // Nothing is measured or judged in the merge queue; `gates-ready` still runs there.
    for (name, queued) in [
        ("budgets-measure", false),
        ("budgets", false),
        ("gates-ready", true),
    ] {
        assert_eq!(
            job(&ci, name)
                .lines()
                .any(|l| l.starts_with("    if: ") && l.contains("merge_group")),
            queued,
            "{name} in the merge queue"
        );
    }
    let coverage_job = read(".github/workflows/coverage.yml");
    let diff_steps: Vec<&str> = coverage_job.split("\n      - ").skip(1).collect();
    assert!(
        diff_steps.len() > 2
            && diff_steps[1].contains("id: split")
            && diff_steps[1].contains(".name == \"run-full-ci\""),
        "diff-coverage decides the CI split first"
    );
    for step in &diff_steps[2..] {
        assert!(
            step.contains("if: steps.split.outputs.full == 'true'")
                || step.contains("if: steps.changes.")
                || step.contains("if: steps.scope.")
                || step.contains("&& steps.scope."),
            "diff-coverage: a step runs without the CI split decision: {step}"
        );
    }
    // Tier D: CodeQL on each push to main and nightly; the wheel matrix and the publish dry run nightly and by hand.
    let codeql = read(".github/workflows/codeql.yml");
    assert!(
        codeql.contains("  push:\n    branches: [main]\n  schedule:")
            && !codeql.contains("pull_request"),
        "codeql.yml runs on main and nightly, never on a pull request"
    );
    let main_push = read(".github/workflows/main-push.yml");
    assert!(
        !main_push.contains("  push:\n")
            && main_push.contains("  workflow_dispatch:\n")
            && main_push.contains("    uses: $/.github/workflows/wheels.yml\n")
            && main_push.contains("      - run: .github/scripts/publish-dry-run.sh\n")
            && !main_push.contains("pull_request")
            && !main_push.contains("merge_group"),
        "main-push.yml builds the wheel matrix and runs the publish dry run by hand only"
    );
    // Runs of different events must not cancel each other, and a nightly failure is reported.
    assert!(
        ci.contains("group: ci-${{ github.workflow }}-${{ github.event_name }}-"),
        "the concurrency group must include the event"
    );
    assert!(
        job(&ci, "nightly-failure-notice").contains(
            "if: always() && github.event_name == 'schedule' && contains(needs.*.result, 'failure')"
        ),
        "the failure notice must run after a failed dependency, on the schedule only"
    );
    assert!(job(&ci, "nightly-failure-notice").contains("issues: write"));
    // A published binary needs the latest nightly run green on its commit.
    assert!(
        read(".github/workflows/binaries.yml").contains(".github/scripts/require-green-nightly.sh"),
        "binaries.yml must require a green nightly run"
    );
    // Diff coverage tests only the packages the PR touches and their dependents.
    let coverage = read(".github/workflows/coverage.yml");
    for needle in [
        "cargo xtask coverage-scope",
        "steps.scope.outputs.packages",
        "cargo xtask coverage --no-branch $PACKAGES",
    ] {
        assert!(coverage.contains(needle), "coverage.yml lacks {needle:?}");
    }
    // Label-dependent policy lives in its own workflow so label changes never
    // restart (and cancel) the full CI run; the job name is a required check.
    let types_line = ci
        .lines()
        .find(|l| l.trim_start().starts_with("types:"))
        .expect("ci.yml pull_request types");
    assert!(
        !types_line.contains("labeled"),
        "ci.yml must not trigger on label changes"
    );
    assert!(!ci.contains("  policy:\n"));
    let policy = read(".github/workflows/pr-policy.yml");
    for needle in [
        "  policy:\n",
        "cargo xtask dco",
        "cargo xtask workflow-lint",
        "cargo xtask spdx",
        "cargo xtask source-guard",
        "labeled, unlabeled",
        "group: pr-policy-",
    ] {
        assert!(policy.contains(needle), "pr-policy.yml lacks {needle:?}");
    }
    // Budgets: ci.yml only measures (no label reads); the label-aware gate in
    // pr-policy.yml compares that measurement, so a label re-runs only the gate.
    for needle in [
        "  budgets-measure:\n",
        "cargo xtask budgets --build-time --measure-only",
        "name: budgets-current",
        // The commit the measurement was built on, for the baseline selection.
        "git rev-parse HEAD^1 > target/measured-base-sha",
        // HEAD^1 needs the parent: the default depth-1 checkout has none.
        "fetch-depth: 2",
    ] {
        assert!(ci.contains(needle), "ci.yml lacks {needle:?}");
    }
    assert!(
        ci.contains(
            "if: github.event_name == 'pull_request' && needs.changes.outputs.rust == 'true'"
        ),
        "budgets-measure is for pull requests (CI split, tier C)"
    );
    // Main measurement: nightly and after approved growth, never cancelled, 90 days.
    let main_measure = read(".github/workflows/main-measure.yml");
    for needle in [
        "cron: \"0 23 * * *\"",
        "push:\n    branches: [main]",
        "measure=$(.github/scripts/main-measure-needed.sh)",
        "if: needs.needed.outputs.measure == 'true'",
        "group: main-measure-${{ github.sha }}",
        "cancel-in-progress: false",
        "cargo xtask budgets --build-time --measure-only",
        "name: budgets-main",
        "retention-days: 90",
        "uses: $/.github/workflows/wheels.yml",
        "actions: read",
        // The drift report never fails the run.
        "continue-on-error: true",
    ] {
        assert!(
            main_measure.contains(needle),
            "main-measure.yml lacks {needle:?}"
        );
    }
    assert!(!main_measure.contains("pull_request"));
    // Labels do not start ci.yml; only the gates read them, live from the API
    // (a re-run from pr-policy.yml `regate` must not see a stale payload).
    assert!(
        !ci.contains("pull_request.labels"),
        "ci.yml reads labels live"
    );
    let policy_only = policy;
    let policy = ci.clone();
    for needle in [
        "  budgets:\n",
        ".github/scripts/budgets-measurement.sh",
        ".github/scripts/main-baseline.sh",
        "ARTIFACT: budgets-main",
        "approval-label.sh budget-approved",
        "approval-label.sh unsafe-reviewed",
        "cargo xtask budgets --compare \"$MEASURED\" --baseline \"$BASELINE\"",
    ] {
        assert!(policy.contains(needle), "ci.yml lacks {needle:?}");
    }
    // No gate may hold a runner polling for a measurement: pr-policy.yml has none
    // of them, and the ones in ci.yml start after the job they judge and look once.
    assert!(
        !policy_only.contains("budgets-measurement.sh") && !policy_only.contains("WAIT_SECS"),
        "pr-policy.yml must not wait for measurements"
    );
    assert!(
        !policy.contains("WAIT_SECS: 4200") && !policy.contains("WAIT_SECS: 6000"),
        "the gates must not wait for CI"
    );
    assert_eq!(policy.matches("NO_WAIT: \"1\"").count(), 2);
    for needle in [
        "needs: [changes, budgets-measure, wheels-targets, wheels-ok]",
        "  gates-ready:\n",
        "  regate:\n",
    ] {
        assert!(
            policy.contains(needle) || policy_only.contains(needle),
            "lacks {needle:?}"
        );
    }
    // The baseline is main's measurement: the gates never take it from the PR's
    // checkout (a PR must not raise its own baseline), and the selection reads
    // the base commit's file only as the fallback.
    assert!(
        !policy.contains("git show FETCH_HEAD")
            && policy.contains(
                "if [ \"$MODE\" = main ]; then\n            cargo xtask budgets --compare"
            ),
        "the budgets gate must compare with an explicit baseline (legacy base aside)"
    );
    let select = read(".github/scripts/main-baseline.sh");
    for needle in [
        "TARGET_SHA_FILE",
        "git show \"$BASE_SHA:$fallback_path\"",
        "--branch \"$branch\"",
    ] {
        assert!(select.contains(needle), "main-baseline.sh lacks {needle:?}");
    }
    // The selection runs on a full history and with the least privilege that
    // can list and download artifacts (`actions: read`).
    let at = |job: &str| policy.find(job).unwrap();
    let (budgets_at, wheels_at) = (at("  budgets:\n"), at("  wheel-sizes:\n"));
    let wheels_end = at("  nightly-failure-notice:\n");
    for (job, body) in [
        ("budgets", &policy[budgets_at..wheels_at]),
        ("wheel-sizes", &policy[wheels_at..wheels_end]),
    ] {
        assert!(body.contains("fetch-depth: 0"), "{job} needs full history");
        // The gate runs the base commit's scripts and xtask, never the PR's:
        // the only checkout is of the base sha, before anything is executed.
        assert_eq!(
            body.matches("actions/checkout@").count(),
            1,
            "{job} has one checkout"
        );
        let checkout = body.find("actions/checkout@").unwrap();
        // Before the checkout only shell that runs no repository file: the CI split pass-through and, in
        // `budgets`, the step naming the pull request judged (its base is the event's base or the queue's).
        let before = &body[..checkout];
        assert!(
            !before.contains("cargo ")
                && !before.contains(".github/scripts")
                && !before.contains("./"),
            "{job} runs repository code before its checkout"
        );
        let first_run = checkout + body[checkout..].find("run:").unwrap();
        let base_ref = if job == "budgets" {
            assert!(
                before.contains("QUEUE_BASE: ${{ github.event.merge_group.base_sha }}")
                    && before.contains("PR_BASE: ${{ github.event.pull_request.base.sha }}")
                    && before.contains("echo \"base=$QUEUE_BASE\"")
                    && before.contains("echo \"base=$PR_BASE\""),
                "budgets judges against the event's base commit"
            );
            "ref: ${{ steps.ctx.outputs.base }}"
        } else {
            "ref: ${{ github.event.pull_request.base.sha }}"
        };
        assert!(
            body[checkout..first_run].contains(base_ref),
            "{job} must check out the base commit, not the pull request"
        );
        assert!(
            !body.contains("head.ref") && !body.contains("refs/pull/"),
            "{job} must not check out or run pull request code"
        );
        assert!(
            body.contains("TARGET_SHA_FILE"),
            "{job} selects by the measured base"
        );
        assert!(body.contains("actions: read"), "{job} needs actions: read");
        // Bootstrap: a base without the selection script or `--baseline` is
        // judged by its own old gate (committed budgets.json), and the
        // selection is skipped. No rust-cache, so a PR cannot seed the build.
        assert!(
            body.contains("id: gate")
                && body.contains("[ -f .github/scripts/main-baseline.sh ]")
                && body.contains("grep -qF '\"--baseline\"' xtask/src/budgets.rs")
                && body.contains("mode=legacy")
                && body.contains("steps.gate.outputs.mode == 'main'"),
            "{job} must fall back to the base's own gate when it lacks --baseline"
        );
        assert!(!body.contains("rust-cache"), "{job} must not use a cache");
        assert!(!body.contains("actions: write") && !body.contains("contents: write"));
    }
    // The gate finds the measurement by job and artifact name.
    let fetch = read(".github/scripts/budgets-measurement.sh");
    for needle in [
        "actions/workflows/ci.yml/runs",
        "job_name=\"${JOB:-budgets-measure}\"",
        "artifact=\"${ARTIFACT:-budgets-current}\"",
        "--name \"$artifact\"",
    ] {
        assert!(
            fetch.contains(needle),
            "budgets-measurement.sh lacks {needle:?}"
        );
    }
    // Wheel sizes: wheels.yml only measures on a pull request (and reads no
    // label); the label-aware gate in pr-policy.yml compares the measurement.
    let ci = read(".github/workflows/ci.yml");
    assert!(
        job(&ci, "wheels-targets")
            .contains("github.event_name != 'pull_request' && github.event_name != 'merge_group'"),
        "wheels-targets runs in the nightly run only (tier 3)"
    );
    let wheels = read(".github/workflows/wheels.yml");
    for needle in [
        "cargo xtask wheel-sizes dist --measure-only",
        "'wheel-sizes-main' || 'wheel-sizes'",
        "retention-days: ${{ (github.event_name == 'push' || inputs.main_measure) && 90 || 14 }}",
        "git rev-parse HEAD^1 > \"$RUNNER_TEMP/wheel-sizes/measured-base-sha\"",
        "fetch-depth: ${{ github.event_name == 'pull_request' && 2 || 0 }}",
        // Nightly and manual runs are gated on main's measurement; a push
        // only reports the drift.
        "WORKFLOW: main-measure.yml",
        "git merge-base HEAD origin/main",
        "continue-on-error: ${{ (github.event_name == 'push' || inputs.main_measure) }}",
        "actions: read",
    ] {
        assert!(wheels.contains(needle), "wheels.yml lacks {needle:?}");
    }
    assert!(
        !wheels.contains("approval-label.sh") && !wheels.contains("HAS_LABEL"),
        "wheels.yml must not resolve labels from its (stale) event payload"
    );
    for needle in [
        "  wheel-sizes:\n",
        "JOB: wheels-targets / sizes",
        "SKIP_JOB: wheels-targets",
        "approval-label.sh budget-approved",
        "cargo xtask wheel-sizes --compare",
        "ARTIFACT: wheel-sizes-main",
        "flag=--baseline; else flag=--budgets",
    ] {
        assert!(policy.contains(needle), "pr-policy.yml lacks {needle:?}");
    }
    assert!(ci.contains("  wheels-targets:\n") && ci.contains("  wheels-ok:\n"));
    // Python diff coverage is gated in the required wheels job (python/krishiv)
    // and in the diff-coverage job (bench/src), each at 90% on its own.
    for needle in [
        "--cov-report=lcov:python-coverage.lcov",
        "--lcov python-coverage.lcov --fail-under 90",
        "fetch-depth: ${{ github.event_name == 'pull_request' && 2 || 1 }}",
    ] {
        assert!(ci.contains(needle), "ci.yml lacks {needle:?}");
    }
    let coverage = read(".github/workflows/coverage.yml");
    for needle in [
        "--cov-report=\"lcov:$RUNNER_TEMP/bench.lcov\"",
        "--lcov \"$RUNNER_TEMP/bench.lcov:bench\" --fail-under 90",
        "cargo xtask diff-coverage --base \"$BASE_SHA\" --head \"$HEAD_SHA\" --fail-under 90",
    ] {
        assert!(coverage.contains(needle), "coverage.yml lacks {needle:?}");
    }
    assert!(
        !ci.contains("--all-features --locked --no-tests"),
        "PR nextest must use default features"
    );
    let nightly = read(".github/workflows/nightly.yml");
    assert!(nightly.contains("runs-on: ubuntu-latest"));
    assert!(!nightly.contains("self-hosted"));
    assert!(!nightly.contains("krishiv-heavy"));
    assert!(nightly.contains("--all-features"));
    assert!(nightly.contains("sccache"));
    assert!(!nightly.contains("/home/"));
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn budgets_measurement_script_waits_and_fetches() {
    let script = root().join(".github/scripts/test-budgets-measurement.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn main_baseline_script_selects_the_merge_base_measurement() {
    let script = root().join(".github/scripts/test-main-baseline.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn a_push_to_main_is_measured_only_after_approved_growth() {
    let script = root().join(".github/scripts/test-main-measure-needed.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    // Every measuring job waits for the decision.
    let main_measure = read(".github/workflows/main-measure.yml");
    assert_eq!(
        main_measure
            .matches("if: needs.needed.outputs.measure == 'true'")
            .count(),
        3
    );
}

/// An approval label stays valid across pushes while the measured value stays within the margin
/// recorded when it was applied; the shell test covers the rule, this the wiring.
#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn approval_labels_survive_pushes_within_the_recorded_margin() {
    let script = root().join(".github/scripts/test-approval-label.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let policy = read(".github/workflows/pr-policy.yml") + &read(".github/workflows/ci.yml");
    for needle in [
        ".github/scripts/approval-values.sh budgets",
        ".github/scripts/approval-values.sh wheels",
        "VALUES_FILE: ${{ runner.temp }}/budgets.values",
        "VALUES_FILE: ${{ runner.temp }}/wheels.values",
        "METRIC_FILTER: '^unsafe:'",
        "APPROVAL_SCOPE: budgets",
        "APPROVAL_SCOPE: unsafe",
        "APPROVAL_SCOPE: wheels",
        "pull-requests: write",
    ] {
        assert!(policy.contains(needle), "pr-policy.yml lacks {needle:?}");
    }
    // New unsafe stays strict: any growth ends the approval.
    let unsafe_step = policy
        .split("- name: Resolve unsafe-reviewed label")
        .nth(1)
        .and_then(|rest| rest.split("- name:").next())
        .unwrap();
    assert!(
        unsafe_step.contains("STRICT: \"true\""),
        "unsafe-reviewed must be strict"
    );
    // The size gate is gone for good.
    assert!(!policy.contains("pr-size") && !policy.contains("size-approved"));
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn large_file_guard_rejects_new_large_files() {
    let script = root().join(".github/scripts/test-check-large-files.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let policy = read(".github/workflows/pr-policy.yml");
    assert!(policy.contains(".github/scripts/check-large-files.sh"));
    assert!(read(".githooks/pre-commit").contains("check-large-files.sh"));
}

#[test]
#[cfg(unix)] // runs a shell script: on Windows `bash` is WSL's, `sh` absent
fn ai_attribution_guard_passes_its_tests_and_is_wired() {
    let script = root().join(".github/scripts/test-check-ai-attribution.sh");
    let out = Command::new("bash").arg(&script).output().unwrap();
    assert!(
        out.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let policy = read(".github/workflows/pr-policy.yml");
    assert!(
        policy.contains("run: .github/scripts/check-ai-attribution.sh \"$BASE_SHA\" \"$HEAD_SHA\""),
        "pr-policy.yml must run the attribution gate (a mention of the script is not enough)"
    );
    assert!(policy.contains("PR_BODY: ${{ github.event.pull_request.body }}"));
    assert!(read(".githooks/commit-msg").contains("check-ai-attribution.sh"));
}

/// Every job that runs steps starts with Harden-Runner (audit mode), and
/// every checkout drops its credentials (zizmor `artipacked`). Jobs that
/// call a reusable workflow have no steps of their own.
#[test]
fn every_job_hardens_its_runner_first() {
    let dir = root().join(".github/workflows");
    let mut jobs = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            if line.trim_end() == "    steps:" {
                jobs += 1;
                let first: String = lines[i + 1..(i + 3).min(lines.len())].join("\n");
                assert!(
                    first.contains("uses: step-security/harden-runner@")
                        && lines[i + 1..(i + 5).min(lines.len())]
                            .iter()
                            .any(|l| l.trim() == "egress-policy: audit"),
                    "{name}:{}: the job's first step is not Harden-Runner in audit mode",
                    i + 1
                );
            }
            if line
                .trim_start()
                .trim_start_matches("- ")
                .starts_with("uses: actions/checkout@")
            {
                let block: Vec<&str> = lines[i + 1..]
                    .iter()
                    .take_while(|l| !l.trim_start().starts_with("- ") && !l.trim().is_empty())
                    .copied()
                    .collect();
                assert!(
                    block
                        .iter()
                        .any(|l| l.trim() == "persist-credentials: false"),
                    "{name}:{}: checkout keeps its credentials",
                    i + 1
                );
            }
        }
    }
    assert!(jobs > 20, "found only {jobs} jobs");
}

#[test]
fn security_workflows_are_wired() {
    let sec = read(".github/workflows/security.yml");
    for needle in [
        "actions/dependency-review-action@",
        "fail-on-severity: high",
        "zizmorcore/zizmor-action@",
        "fail-on-scopes: runtime, development, unknown",
        "advanced-security: false",
        "advanced-security: true",
    ] {
        assert!(sec.contains(needle), "security.yml lacks {needle:?}");
    }
    // The dependency-review allow list is deny.toml's plus exactly one deliberate extra:
    // CC0-1.0, allowed for Python dependencies only (numpy's compound license), never for
    // Rust crates (no patent grant in the engine binary). Any other difference fails.
    let deny = read("deny.toml");
    let allow = deny
        .split("[licenses]")
        .nth(1)
        .and_then(|s| s.split("allow = [").nth(1))
        .and_then(|s| s.split(']').next())
        .unwrap();
    let licenses: Vec<&str> = allow.lines().filter_map(|l| l.split('"').nth(1)).collect();
    assert!(licenses.len() > 5);
    let listed = sec
        .split("allow-licenses: >-")
        .nth(1)
        .unwrap()
        .lines()
        .take_while(|l| !l.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join(" ");
    let listed: Vec<&str> = listed.split(',').map(str::trim).collect();
    let mut expected = licenses.clone();
    expected.push("CC0-1.0");
    assert_eq!(
        listed, expected,
        "dependency-review allow-licenses must be deny.toml's list + CC0-1.0 (Python-only)"
    );
    assert!(
        !licenses.contains(&"CC0-1.0"),
        "CC0-1.0 must stay out of deny.toml's global allow list"
    );
    // Per-package exceptions, in deliberate categories only: Rust crates, which must be
    // exactly deny.toml's `[licenses] exceptions`; GitHub Actions used only in CI
    // (tooling on the build runner, never distributed or linked), which must really be used
    // by a workflow and never be a dependency of the workspace; and the two named lists below.
    let listed = sec
        .split("allow-dependencies-licenses: >-")
        .nth(1)
        .unwrap()
        .lines()
        .skip(1)
        .take_while(|l| !l.trim().is_empty() && !l.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join(" ");
    let purls: Vec<&str> = listed.split(',').map(str::trim).collect();
    // The exceptions array, on one line or one entry per line.
    let exceptions = deny.split("\nexceptions = [").nth(1).unwrap();
    let exceptions = &exceptions[..exceptions
        .find("\n]")
        .or_else(|| exceptions.find("}]"))
        .unwrap()];
    let exception_crates: Vec<&str> = exceptions
        .split("crate = \"")
        .skip(1)
        .filter_map(|l| l.split('"').next())
        .collect();
    // A third, named category: crates whose license field uses a legacy string GitHub
    // cannot parse ("A/B") although every license in it is on deny.toml's allow list,
    // so cargo-deny needs no exception for them. Each must really be in Cargo.lock.
    const UNPARSABLE_LICENSE_STRING: &[&str] = &["brotli-decompressor"];
    let lock = read("Cargo.lock");
    for name in UNPARSABLE_LICENSE_STRING {
        assert!(
            lock.contains(&format!("name = \"{name}\"\n")),
            "{name} is listed as a license-string exception but is not in Cargo.lock"
        );
    }
    let cargo: Vec<&str> = purls
        .iter()
        .filter_map(|p| p.strip_prefix("pkg:cargo/"))
        .filter(|c| !UNPARSABLE_LICENSE_STRING.contains(c))
        .collect();
    assert_eq!(
        cargo, exception_crates,
        "pkg:cargo purls must be deny.toml's exceptions (plus the license-string list)"
    );
    // A fourth, named category: PyPI packages of the Jupyter example image (never shipped in
    // a Krishiv artifact) whose permissive compound license identifiers GitHub cannot match.
    // The list is exact, and each package must really be pinned in that requirements file.
    const EXAMPLE_PYPI: [&str; 6] = [
        "cffi",
        "defusedxml",
        "parso",
        "protobuf",
        "typing-extensions",
        "wcwidth",
    ];
    // A fifth: what every dbt adapter installs (the owner allowed these two by name, 2026-12-13).
    // Also exact, and each must be in the adapter's lock file.
    const DBT_PYPI: [&str; 2] = ["sqlparse", "text-unidecode"];
    // A sixth: test-only packages of the PyIceberg interop suite, which ship in no artifact
    // (the owner allowed mmh3 by name, 2026-12-14). Exact, and each must be in the suite's lock.
    const INTEROP_PYPI: [&str; 1] = ["mmh3"];
    // A seventh: what the Airflow, Dagster and Prefect lock files pull in (the owner allowed
    // these nine per package, 2026-12-22).
    const INTEGRATIONS_PYPI: [&str; 9] = [
        "email-validator",
        "exceptiongroup",
        "greenlet",
        "libcst",
        "pathlib-abc",
        "pywin32",
        "regex",
        "watchdog",
        "wirerope",
    ];
    const INTEGRATION_LOCKS: [&str; 3] = [
        "integrations/airflow-provider-krishiv/uv.lock",
        "integrations/dagster-krishiv/uv.lock",
        "integrations/prefect-krishiv/uv.lock",
    ];
    // An eighth: transitive packages of llama-index-core (owner-approved 2026-12-25 for the two
    // LlamaIndex lock files only). The action excepts a package everywhere, so the scope is
    // held here: no other Python lock or requirements file may pin one.
    const LLAMA_PYPI: [&str; 5] = [
        "aiohappyeyeballs",
        "dirtyjson",
        "greenlet",
        "pillow",
        "regex",
    ];
    const LLAMA_LOCKS: [&str; 2] = [
        "integrations/llama-index-readers-krishiv/uv.lock",
        "integrations/llama-index-tools-krishiv/uv.lock",
    ];
    let mut pypi: Vec<&str> = purls
        .iter()
        .filter_map(|p| p.strip_prefix("pkg:pypi/"))
        .collect();
    pypi.sort_unstable();
    let mut allowed = [
        &EXAMPLE_PYPI[..],
        &DBT_PYPI[..],
        &INTEROP_PYPI[..],
        &INTEGRATIONS_PYPI[..],
        &LLAMA_PYPI[..],
    ]
    .concat();
    allowed.sort_unstable();
    allowed.dedup();
    assert_eq!(
        pypi, allowed,
        "pkg:pypi purls must be the Jupyter example's, dbt's, the Iceberg interop suite's and \
         LlamaIndex's and the integrations'"
    );
    // Once all three lock files exist, each of the nine must still be locked by one of them.
    let integration_locks: Vec<&str> = INTEGRATION_LOCKS
        .into_iter()
        .filter(|path| root().join(path).exists())
        .collect();
    if integration_locks.len() == 3 {
        let locked: String = integration_locks.iter().copied().map(read).collect();
        for name in INTEGRATIONS_PYPI {
            assert!(
                locked.contains(&format!("\nname = \"{name}\"\n")),
                "{name} is a license exception but no integration locks it"
            );
        }
    }
    let tracked = std::process::Command::new("git")
        .args(["ls-files", "*uv.lock", "*requirements*.txt"])
        .current_dir(root())
        .output()
        .unwrap();
    assert!(tracked.status.success(), "git ls-files failed");
    let tracked = String::from_utf8(tracked.stdout).unwrap();
    for name in LLAMA_PYPI {
        let mut locked: Vec<&str> = tracked
            .lines()
            .filter(|path| {
                let text = read(path);
                text.contains(&format!("\nname = \"{name}\"\n"))
                    || text.contains(&format!("\n{name}=="))
            })
            .collect();
        // greenlet and regex are also excepted for the integrations' lock files above.
        if INTEGRATIONS_PYPI.contains(&name) {
            locked.retain(|path| !INTEGRATION_LOCKS.contains(path));
        }
        locked.sort_unstable();
        assert_eq!(
            locked, LLAMA_LOCKS,
            "{name} is excepted for the two LlamaIndex lock files only"
        );
    }
    let interop_lock = read("tests/iceberg-interop/uv.lock");
    for name in INTEROP_PYPI {
        assert!(
            interop_lock.contains(&format!("\nname = \"{name}\"\n")),
            "{name} is a license exception but tests/iceberg-interop does not lock it"
        );
    }
    let dbt_lock = read("integrations/dbt-krishiv/uv.lock");
    for name in DBT_PYPI {
        assert!(
            dbt_lock.contains(&format!("\nname = \"{name}\"\n")),
            "{name} is a license exception but dbt-krishiv does not lock it"
        );
    }
    let requirements = read("examples/docker-compose/jupyter/requirements.txt");
    for name in EXAMPLE_PYPI {
        assert!(
            requirements.contains(&format!("\n{name}==")),
            "{name} is a license exception but the Jupyter example does not pin it"
        );
    }
    // Go modules of the Connect test client only.
    const GO_MODULES: [&str; 3] = ["golang.org/x/exp", "golang.org/x/net", "golang.org/x/sys"];
    let mut golang: Vec<&str> = purls
        .iter()
        .filter_map(|p| p.strip_prefix("pkg:golang/"))
        .collect();
    golang.sort_unstable();
    assert_eq!(
        golang, GO_MODULES,
        "pkg:golang purls must be the Go Connect client's"
    );
    let go_mod = read("tests/connect-clients/go/go.mod");
    for name in GO_MODULES {
        assert!(
            go_mod.contains(&format!("\t{name} v")),
            "{name} is a license exception but the Go Connect client does not require it"
        );
    }
    let workflows: String = std::fs::read_dir(root().join(".github/workflows"))
        .unwrap()
        .map(|e| std::fs::read_to_string(e.unwrap().path()).unwrap())
        .collect();
    for purl in &purls {
        if let Some(action) = purl.strip_prefix("pkg:githubactions/") {
            assert!(
                workflows.contains(&format!("uses: {action}@")),
                "{purl} is a CI-only exception but no workflow uses {action}"
            );
        } else {
            assert!(
                ["pkg:cargo/", "pkg:pypi/", "pkg:golang/"]
                    .iter()
                    .any(|category| purl.starts_with(category)),
                "unknown exception category: {purl}"
            );
        }
    }
    assert!(
        purls.contains(&"pkg:githubactions/Swatinem/rust-cache"),
        "the CI-only rust-cache exception is missing"
    );
    let osv = read(".github/workflows/osv-scanner.yml");
    // The scan walks the tree instead of listing lock files, so a lock
    // file a pull request adds does not fail the base scan.
    let blocks: Vec<&str> = osv.split("scan-args: |-").skip(1).collect();
    assert_eq!(
        blocks.len(),
        2,
        "osv-scanner.yml must have a scan-pr and a scan job"
    );
    for block in &blocks {
        for needle in ["--recursive", "--experimental-exclude=ui", "./"] {
            assert!(
                block.contains(needle),
                "osv scan job lacks {needle:?}: {block}"
            );
        }
    }
    assert!(
        !osv.contains("--lockfile="),
        "osv-scanner.yml must not list lock files"
    );
    assert!(osv.contains("osv-scanner-reusable-pr.yml@"));
    assert!(osv.contains("osv-scanner-reusable.yml@"));
    assert!(osv.contains("schedule:"));
}

/// Commands and actions that publish or release something.
const PUBLISH_MARKERS: [&str; 11] = [
    "docker/login-action",
    "gh-action-pypi-publish",
    "twine",
    "maturin publish",
    "maturin upload",
    "uv publish",
    "release-plz release",
    "action-gh-release",
    "gh release",
    "npm publish",
    "pnpm publish",
];

/// Publishing (owner 2026-11-11, the 0.2 release): three workflows may publish, each on manual
/// dispatch only and each behind its own GitHub environment: TestPyPI and PyPI by trusted
/// publishing (no token), crates.io with the `crates-io` environment's token. Nothing publishes on
/// push, merge, tag or schedule; release-plz stays a dry run; exactly the crates listed in
/// `.github/scripts/publish-crates.txt` are publishable.
/// npm (owner 2026-12-07, RR-12) is the one path a `v*` tag may start: `npm-release.sh`, sent only by the npm
/// workflow's `release` job, which waits for the owner's approval in the `npm` environment (trusted publishing).
/// Local ruff, ty and Python runs leave these beside the scripts; they are untracked and hold no code.
fn is_tool_cache(path: &std::path::Path) -> bool {
    path.components().any(|c| {
        let c = c.as_os_str().to_string_lossy();
        c == "__pycache__" || c == ".ruff_cache" || c == ".mypy_cache" || c == ".pytest_cache"
    })
}

/// Every file under `dir`, recursively, except the tool caches.
fn github_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if is_tool_cache(&path) {
            continue;
        }
        if path.is_dir() {
            github_files(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[test]
fn the_publishing_guard_skips_only_tool_caches() {
    use std::path::Path;
    assert!(is_tool_cache(Path::new(
        ".github/scripts/__pycache__/x.pyc"
    )));
    assert!(is_tool_cache(Path::new(".github/scripts/.ruff_cache")));
    assert!(!is_tool_cache(Path::new(".github/scripts/release/push.sh")));
    assert!(!is_tool_cache(Path::new(".github/scripts/.hidden.sh")));
}

#[test]
fn release_publishing_is_manual_and_gated() {
    let dir = root().join(".github");
    let mut files = Vec::new();
    for sub in ["workflows", "scripts"] {
        github_files(&dir.join(sub), &mut files);
    }
    let mut publishers = Vec::new();
    for path in &files {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        let text = std::fs::read_to_string(path).unwrap();
        // Comments may talk about publishing; code may not.
        let code: Vec<&str> = text
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .collect();
        for line in &code {
            if line.contains("cargo publish") {
                let dry = line.contains("--dry-run") && name == "publish-dry-run.sh";
                let real = name == "publish-crates.yml";
                assert!(
                    dry || real,
                    "{name}: `cargo publish` outside publish-crates.yml or the dry-run script: {line}"
                );
                if real {
                    publishers.push(name.clone());
                }
            }
            if PUBLISH_MARKERS.iter().any(|m| line.contains(m)) {
                publishers.push(name.clone());
            }
        }
    }
    publishers.sort();
    publishers.dedup();
    assert_eq!(
        publishers,
        [
            "npm-release.sh",
            "publish-crates.yml",
            "publish-docker.yml",
            "publish-operator.yml",
            "publish-pypi.yml",
            "publish-release-assets.yml",
            "publish-testpypi.yml"
        ],
        "only the six gated publishing workflows and the npm release script may publish"
    );

    let npm = read(".github/workflows/publish-js.yml");
    let release = job(&npm, "release");
    assert_eq!(
        npm.matches("npm-release.sh npm-in send").count(),
        1,
        "one step sends to npm"
    );
    for needed in [
        "npm-release.sh npm-in send",
        "    environment: npm\n",
        "github.event_name != 'pull_request' && !inputs.dry_run",
        "contains(github.workflow_ref, '.github/workflows/publish-js.yml@')",
        "    needs: [plan, smoke-linux-x64-gnu, smoke-linux-x64-musl, smoke-linux-arm64-gnu, smoke-darwin-arm64]\n",
    ] {
        assert!(
            release.contains(needed),
            "the npm release job has `{needed}`"
        );
    }
    assert!(
        !npm.contains("secrets."),
        "npm: trusted publishing, no token"
    );

    for (file, env) in [
        ("publish-testpypi.yml", "testpypi"),
        ("publish-pypi.yml", "pypi"),
        ("publish-crates.yml", "crates-io"),
    ] {
        let wf = read(&format!(".github/workflows/{file}"));
        let triggers: Vec<&str> = wf
            .lines()
            .skip_while(|l| *l != "on:")
            .skip(1)
            .take_while(|l| l.starts_with(' '))
            .map(str::trim)
            .collect();
        assert_eq!(
            triggers,
            ["workflow_dispatch:"],
            "{file} must run on manual dispatch only"
        );
        let publish = wf
            .find("\n  publish:\n")
            .map(|i| &wf[i..])
            .unwrap_or_else(|| panic!("{file} has a `publish` job"));
        let env_at = publish
            .find(&format!("environment:\n      name: {env}\n"))
            .unwrap_or_else(|| {
                panic!("{file}: the publish job must declare the {env} environment")
            });
        let upload_at = publish
            .find("uses: pypa/gh-action-pypi-publish@")
            .or_else(|| publish.find("cargo publish -p"))
            .unwrap_or_else(|| panic!("{file}: the publish job has no upload step"));
        assert!(
            env_at < upload_at,
            "{file}: the environment must be declared before the upload"
        );
        assert!(
            wf.contains("github.ref == 'refs/heads/main'") && wf.contains("refs/tags/v"),
            "{file}: only main or a v* tag may publish"
        );
        // Publishing needs every gate of ci.yml green on the exact ref being published: a `ci` job calls the
        // reusable workflow (as nightly.yml does) and the publish job needs it; no earlier nightly is trusted.
        assert!(
            job(&wf, "ci").contains("    uses: $/.github/workflows/ci.yml\n"),
            "{file}: the `ci` job must call ci.yml on this ref"
        );
        assert!(
            publish.contains("    needs: ci\n"),
            "{file}: the publish job must need the `ci` job"
        );
        assert!(
            !wf.contains("require-green-nightly.sh"),
            "{file}: a scheduled run is not evidence about this ref"
        );
        // Each upload goes where its file says, and only the crates.io job holds a token.
        match file {
            "publish-testpypi.yml" => {
                assert!(publish.contains("repository-url: https://test.pypi.org/legacy/"));
                assert!(
                    !publish.contains("upload.pypi.org"),
                    "{file} must target TestPyPI"
                );
                assert!(
                    !wf.contains("secrets."),
                    "{file}: trusted publishing, no token"
                );
            }
            "publish-pypi.yml" => {
                assert!(
                    !publish.contains("test.pypi.org"),
                    "{file} must target production PyPI"
                );
                assert!(
                    !publish.contains("repository-url:"),
                    "{file} uploads to the default PyPI"
                );
                assert!(
                    !wf.contains("secrets."),
                    "{file}: trusted publishing, no token"
                );
            }
            _ => {
                let before_publish = &wf[..wf.find("\n  publish:\n").unwrap()];
                assert!(
                    !before_publish.contains("secrets."),
                    "{file}: only the publish job may read a secret"
                );
                assert!(
                    publish.contains("secrets.CARGO_REGISTRY_TOKEN")
                        && publish.matches("secrets.").count() == 1,
                    "{file}: the publish job reads exactly CARGO_REGISTRY_TOKEN (the fallback)"
                );
                assert!(
                    publish.contains("id-token: write")
                        && publish.contains("rust-lang/crates-io-auth-action@")
                        && publish.contains("OIDC_TOKEN: ${{ steps.auth.outputs.token }}")
                        && publish.contains(r#"200) token="$oidc""#),
                    "{file}: crates.io trusted publishing (auth action, its token for a crate that exists)"
                );
                assert!(
                    publish.contains(r#"404) token="$first_upload""#)
                        && publish.contains(r#"CARGO_REGISTRY_TOKEN="$token" cargo"#)
                        && !publish.contains("steps.auth.outputs.token ||")
                        && !publish.contains("continue-on-error"),
                    "{file}: the secret is only for a crate name crates.io does not know, and a failed exchange stops the job"
                );
                assert!(
                    publish.contains("--locked --no-verify >")
                        && publish.contains("unset OIDC_TOKEN FIRST_UPLOAD_TOKEN")
                        && publish.contains(
                            "env -u ACTIONS_ID_TOKEN_REQUEST_URL -u ACTIONS_ID_TOKEN_REQUEST_TOKEN .github/scripts/publish-dry-run.sh --package-only"
                        ),
                    "{file}: no dependency build code runs where an upload token or the OIDC request variables exist"
                );
                assert!(
                    publish.contains("publish-crates.txt"),
                    "{file} publishes the listed crates"
                );
            }
        }
    }

    // The image (owner 2026-11-23): manual dispatch, a `v*` tag only, the `ghcr` environment, after ci.yml.
    let docker = read(".github/workflows/publish-docker.yml");
    let triggers: Vec<&str> = docker
        .lines()
        .skip_while(|l| *l != "on:")
        .skip(1)
        .take_while(|l| l.starts_with(' '))
        .map(str::trim)
        .collect();
    assert_eq!(
        triggers,
        ["workflow_dispatch:"],
        "publish-docker.yml must run on manual dispatch only"
    );
    assert!(
        docker.contains("startsWith(github.ref, 'refs/tags/v')")
            && !docker.contains("refs/heads/main"),
        "publish-docker.yml: only a v* tag may publish"
    );
    assert!(
        job(&docker, "ci").contains("    uses: $/.github/workflows/ci.yml\n"),
        "publish-docker.yml: the `ci` job must call ci.yml on this ref"
    );
    for build in ["build-amd64", "build-arm64"] {
        let body = job(&docker, build);
        assert!(
            body.contains("    needs: ci\n"),
            "publish-docker.yml: {build} must need the `ci` job"
        );
        // The digest is kept under the runner's temp dir and uploaded from the same place.
        assert!(
            body.contains("mkdir -p \"$RUNNER_TEMP/digests\"")
                && body.contains("touch \"$RUNNER_TEMP/digests/${DIGEST#sha256:}\"")
                && body.contains("path: ${{ runner.temp }}/digests/*"),
            "publish-docker.yml: {build} must keep and upload its digest under RUNNER_TEMP/digests"
        );
        // The image reports the release commit, and the arm64 fat-LTO link needs swap (docker.yml's image-arm64).
        assert!(
            // One line, or one entry of a `build-args: |` list (build-amd64 adds KRISHIV_PGO_CHECK).
            body.contains("build-args: KRISHIV_GIT_SHA=${{ github.sha }}\n")
                || build_args_list(body).contains(&"KRISHIV_GIT_SHA=${{ github.sha }}"),
            "publish-docker.yml: {build} passes KRISHIV_GIT_SHA"
        );
        assert!(
            build != "build-arm64" || body.contains("sudo swapon /swap-link"),
            "publish-docker.yml: build-arm64 provisions swap before the link"
        );
        // Attestation permissions belong to the publish job only.
        assert!(
            !body.contains("id-token:") && !body.contains("attestations:"),
            "publish-docker.yml: {build} needs no attestation permissions"
        );
    }
    assert!(
        docker.matches("environment:\n      name: ghcr\n").count() == 3
            && !docker.contains("secrets."),
        "publish-docker.yml: every pushing job declares the ghcr environment; the run token is the only credential"
    );

    // The operator's image and charts: the same gates as the server's image.
    let operator = read(".github/workflows/publish-operator.yml");
    let triggers: Vec<&str> = operator
        .lines()
        .skip_while(|l| *l != "on:")
        .skip(1)
        .take_while(|l| l.starts_with(' '))
        .map(str::trim)
        .collect();
    assert_eq!(
        triggers,
        ["workflow_dispatch:"],
        "publish-operator.yml must run on manual dispatch only"
    );
    assert!(
        job(&operator, "ci").contains("startsWith(github.ref, 'refs/tags/v')")
            && !operator.contains("refs/heads/main"),
        "publish-operator.yml: only a v* tag may publish"
    );
    assert!(
        job(&operator, "ci").contains("    uses: $/.github/workflows/ci.yml\n"),
        "publish-operator.yml: the `ci` job must call ci.yml on this ref"
    );
    for (name, needs) in [
        ("build-amd64", "ci"),
        ("build-arm64", "ci"),
        ("publish", "[build-amd64, build-arm64]"),
    ] {
        let body = job(&operator, name);
        assert!(
            body.contains(&format!("    needs: {needs}\n"))
                && body.contains("    environment:\n      name: ghcr\n")
                && body.contains("      packages: write\n"),
            "publish-operator.yml: {name} needs `{needs}`, declares the ghcr environment and may push"
        );
    }
    assert!(
        operator
            .lines()
            .filter(|l| l.trim() == "packages: write")
            .count()
            == 3
            && !operator.contains("secrets."),
        "publish-operator.yml: only the two builds and `publish` may push; the run token is the only credential"
    );

    // The CLI binaries on the GitHub Release (owner 2026-11-23): manual dispatch, a `v*` tag only, the `release`
    // environment, after ci.yml, no secret.
    let assets = read(".github/workflows/publish-release-assets.yml");
    // Trigger names only (two-space indent): the dispatch has an `inputs:` block (the T-3 rehearsal flag).
    let triggers: Vec<&str> = assets
        .lines()
        .skip_while(|l| *l != "on:")
        .skip(1)
        .take_while(|l| l.starts_with(' '))
        .filter(|l| l.starts_with("  ") && !l.starts_with("   "))
        .map(str::trim)
        .collect();
    assert_eq!(
        triggers,
        ["workflow_dispatch:"],
        "publish-release-assets.yml must run on manual dispatch only"
    );
    assert!(
        assets.contains("startsWith(github.ref, 'refs/tags/v')")
            && !assets.contains("refs/heads/main"),
        "publish-release-assets.yml: only a v* tag may publish"
    );
    // The T-3 rehearsal mode (RR checklist item 1): off by default, draft only, never creates a tag, skips only the install test.
    assert!(
        assets.contains("      rehearsal:\n")
            && assets.contains("        default: false\n")
            && assets.contains("a rehearsal only uploads to a draft")
            && assets.matches("gh release create").count() == 1
            && assets.contains("gh release create \"$TAG\" --verify-tag --draft"),
        "publish-release-assets.yml: the rehearsal input defaults to false, refuses a public release and only creates a verified-tag draft"
    );
    assert_eq!(
        assets.matches("if: ${{ !inputs.rehearsal }}").count(),
        1,
        "publish-release-assets.yml: only verify-install may be skipped by the rehearsal"
    );
    // The signer the workflow verifies is the one the installer demands: install.sh must carry a line the workflow reads.
    let installer = read("scripts/install.sh");
    assert!(
        installer
            .lines()
            .any(|l| l.starts_with("SIGNER_ID=") || l.starts_with("SIGNER=")),
        "scripts/install.sh must define SIGNER_ID= or SIGNER=, which publish-release-assets.yml reads"
    );
    assert!(
        (assets.contains("--cert-identity-regex \"$SIGNER_ID\"")
            && installer.contains("--cert-identity-regex \"$SIGNER_ID\""))
            || !installer.lines().any(|l| l.starts_with("SIGNER_ID=")),
        "a SIGNER_ID installer and the workflow must verify with the same --cert-identity-regex flag"
    );
    assert!(
        (assets.contains("--signer-workflow \"$SIGNER\"")
            && installer.contains("--signer-workflow \"$SIGNER\""))
            || !installer.lines().any(|l| l.starts_with("SIGNER=")),
        "a SIGNER installer and the workflow must verify with the same --signer-workflow flag"
    );
    assert!(
        assets.contains("    uses: $/.github/workflows/ci.yml\n")
            && assets.contains("    needs: ci\n")
    );
    assert!(
        assets.contains("environment:\n      name: release\n") && !assets.contains("secrets."),
        "publish-release-assets.yml: the publish job declares the release environment and holds no secret"
    );

    // release-plz stays a dry run until the owner changes it.
    let plz = read("release-plz.toml");
    let code: Vec<&str> = plz
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    for off in [
        "release = false",
        "publish = false",
        "git_release_enable = false",
        "git_tag_enable = false",
    ] {
        assert!(
            code.iter()
                .any(|l| l.split('#').next().unwrap().trim() == off),
            "release-plz.toml must keep `{off}`"
        );
    }
    for on in [
        "release = true",
        "publish = true",
        "git_release_enable = true",
        "git_tag_enable = true",
        "release_always = true",
    ] {
        assert!(
            !code.iter().any(|l| l.trim().starts_with(on)),
            "release-plz.toml turns on `{on}`"
        );
    }

    // Exactly the crates in publish-crates.txt are publishable; every other manifest keeps
    // `publish = false`.
    let listed: Vec<String> = read(".github/scripts/publish-crates.txt")
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(String::from)
        .collect();
    // 0.2 published 22; P3-T014 adds krishiv-udf-sandbox and krishiv-udf-pool; P3-T067 adds
    // krishiv-catalogs (the binary's declared catalogs); the Delta connector is published
    // because krishiv-session depends on it (owner 2026-11-17); P3-T101 adds krishiv-flight-sql
    // (krishiv-cli depends on it); P3-T067 PR-58b adds krishiv-connectors-iceberg and
    // krishiv-arrow-bridge (krishiv-catalogs' declared-table reads depend on them); R1 (G5/G6)
    // adds krishiv-access-proto (krishiv-server's external access provider depends on it); ADR 0050
    // adds krishiv-jose (krishiv-session's token verifier depends on it); the connector SDK goes out
    // as experimental, 0.0.x with no semver promise (owner 2026-12-21). krishiv-state and
    // krishiv-stream are listed because krishiv-connectors-iceberg depends on krishiv-stream (#1555),
    // which depends on krishiv-state. krishiv-metadata is listed because krishiv-cli depends on it
    // (release 0.4, `raft-log-one`). krishiv-connectors-jdbc and krishiv-format-vortex are listed
    // because krishiv-session depends on them (#1630, V5). krishiv-connectors-kafka is listed because the
    // krishiv crate depends on it (owner 2026-12-30). I13 adds krishiv-ai-sdk (krishiv-exec's AI
    // operator depends on it) and krishiv-ai (krishiv-session's AI functions depend on it).
    // krishiv-ext-wasm, krishiv-ext-js and the guest library krishiv-ext-guest are the optional,
    // experimental WebAssembly functions (owner 2026-12-29).
    assert_eq!(listed.len(), 43, "the release publishes 43 crates");
    let mut manifests = vec![root().join("xtask/Cargo.toml")];
    for entry in std::fs::read_dir(root().join("crates")).unwrap() {
        manifests.push(entry.unwrap().path().join("Cargo.toml"));
    }
    let mut publishable = Vec::new();
    for m in manifests.iter().filter(|m| m.exists()) {
        let text = std::fs::read_to_string(m).unwrap();
        let name = text
            .lines()
            .find_map(|l| l.trim().strip_prefix("name = "))
            .map(|v| v.trim_matches('"').to_string())
            .unwrap_or_default();
        let on = text.lines().any(|l| l.trim() == "publish = true");
        let off = text.lines().any(|l| l.trim() == "publish = false");
        assert!(
            on != off,
            "{} must say exactly one of publish = true / false",
            m.display()
        );
        if on {
            publishable.push(name);
        }
    }
    publishable.sort();
    let mut want = listed;
    want.sort();
    assert_eq!(
        publishable, want,
        "publishable crates must match publish-crates.txt"
    );

    // The dry run and the quickstart are wired into CI.
    let ci = read(".github/workflows/ci.yml");
    for needle in [
        "publish-dry-run.sh",
        "quickstart-test.sh",
        "  release-dry-run:\n",
    ] {
        assert!(ci.contains(needle), "ci.yml lacks {needle:?}");
    }
    // The README fixture uses `tempfile.mkdtemp()`; the script must point it
    // inside the scratch directory so the exit trap removes it.
    assert!(
        read(".github/scripts/quickstart-test.sh").contains("TMPDIR=\"$work\""),
        "quickstart-test.sh must run Python with TMPDIR=\"$work\""
    );
}

/// The `cargo test` commands of a loom job that do not select exactly the
/// `loom_model` modules (`--lib`, filter `loom_model::`). The `run:` value
/// is YAML-quoted (a trailing `::` is not a valid plain scalar), so
/// surrounding quotes are stripped before matching.
fn loom_steps_off_the_models(loom_job: &str) -> Vec<String> {
    loom_job
        .lines()
        .map(|l| l.trim().trim_start_matches("- "))
        .filter_map(|l| l.strip_prefix("run: "))
        .map(|cmd| {
            cmd.trim()
                .trim_matches(|c| c == '"' || c == '\'')
                .trim()
                .to_owned()
        })
        .filter(|cmd| cmd.starts_with("cargo test"))
        .filter(|cmd| {
            let words: Vec<&str> = cmd.split_whitespace().collect();
            let last = words
                .last()
                .map(|w| w.trim_matches(|c| c == '"' || c == '\''));
            !(words.contains(&"--lib") && last == Some("loom_model::"))
        })
        .collect()
}

/// The crates whose sources build a `loom::model`, each checked to keep its
/// models in a module named `loom_model`.
fn crates_with_loom_models() -> Vec<String> {
    fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, files);
            } else if path.extension().is_some_and(|e| e == "rs") {
                files.push(path);
            }
        }
    }
    let mut crates = Vec::new();
    for entry in std::fs::read_dir(root().join("crates")).unwrap() {
        let krate = entry.unwrap().path();
        let src = krate.join("src");
        if !src.is_dir() {
            continue;
        }
        let mut files = Vec::new();
        walk(&src, &mut files);
        for file in files {
            let text = std::fs::read_to_string(&file).unwrap();
            if !text.contains("loom::model") {
                continue;
            }
            assert!(
                file.file_stem().is_some_and(|s| s == "loom_model")
                    || text.contains("mod loom_model {"),
                "{} builds a loom model outside a `loom_model` module",
                file.display()
            );
            let name = krate.file_name().unwrap().to_string_lossy().into_owned();
            if !crates.contains(&name) {
                crates.push(name);
            }
        }
    }
    crates.sort();
    crates
}

/// A loom primitive used outside `loom::model` panics, so the nightly loom
/// steps select only the `loom_model` modules, and every crate with loom
/// models has a step.
#[test]
fn loom_steps_select_only_loom_models() {
    let nightly = read(".github/workflows/nightly.yml");
    let loom = job(&nightly, "loom");
    assert_eq!(loom_steps_off_the_models(loom), Vec::<String>::new());
    let crates = crates_with_loom_models();
    assert!(!crates.is_empty(), "no loom models found");
    for krate in crates {
        let step = format!("run: \"cargo test -p {krate} --lib --release --locked loom_model::\"");
        assert!(loom.contains(&step), "the nightly loom job lacks {step:?}");
    }
}

#[test]
fn loom_step_check_rejects_name_filters_and_whole_crates() {
    let job = "    steps:\n      - run: rustup show\n      \
               - run: cargo test -p a --lib --release --locked runtime_filter\n      \
               - run: cargo test -p b --lib --release --locked\n      \
               - run: cargo test -p c --release --locked loom_model::\n      \
               - run: cargo test -p d --lib --release --locked loom_model::\n      \
               - run: \"cargo test -p e --lib --release --locked loom_model::\"\n      \
               - run: 'cargo test -p f --lib --release --locked loom_model::'\n      \
               - run: cargo test -p g --lib --release --locked \"loom_model::\"\n";
    assert_eq!(
        loom_steps_off_the_models(job),
        [
            "cargo test -p a --lib --release --locked runtime_filter",
            "cargo test -p b --lib --release --locked",
            "cargo test -p c --release --locked loom_model::",
        ]
    );
}

/// A plain scalar ending in a colon makes the whole workflow file invalid (YAML reads a nested
/// mapping): GitHub then runs nothing, the required checks included.
#[test]
fn workflow_lint_rejects_a_plain_value_ending_in_a_colon() {
    let bad = "name: x\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo\n        env:\n          FILTER: ^unsafe:\n";
    let found = xtask::lint::workflow_violations("w.yml", bad);
    assert!(
        found.iter().any(|v| v.contains("ends in a colon")),
        "{found:?}"
    );
    let quoted = bad.replace("^unsafe:", "'^unsafe:'");
    let found = xtask::lint::workflow_violations("w.yml", &quoted);
    assert!(
        !found.iter().any(|v| v.contains("ends in a colon")),
        "{found:?}"
    );
    // The checked-in workflows are clean (the lint also runs on them in CI).
    let dir = root().join(".github/workflows");
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        let found = xtask::lint::workflow_violations(&path.display().to_string(), &text);
        assert!(
            !found.iter().any(|v| v.contains("ends in a colon")),
            "{found:?}"
        );
    }
}

/// macOS runners queue for hours (owner 2026-12-03): a pull request builds on them only with the `ci:macos`
/// label; every other event always does.
#[test]
fn macos_jobs_need_the_label_on_pull_requests_only() {
    const COND: &str = "github.event_name != 'pull_request' || contains(github.event.pull_request.labels.*.name, 'ci:macos')";
    let mut found = 0;
    for entry in std::fs::read_dir(root().join(".github/workflows")).unwrap() {
        let path = entry.unwrap().path();
        let text = std::fs::read_to_string(&path).unwrap();
        let Some((_, jobs)) = text.split_once("\njobs:\n") else {
            continue;
        };
        let jobs = format!("\n{jobs}");
        let names = jobs.lines().filter_map(|l| {
            let name = l.strip_prefix("  ")?.strip_suffix(':')?;
            (!name.starts_with([' ', '#'])).then_some(name)
        });
        for name in names {
            let body = job(&jobs, name);
            if !body.contains("runs-on: macos-") {
                continue;
            }
            found += 1;
            assert!(
                body.contains(COND) || body.contains("needs: [main, addon-darwin-arm64]"),
                "{}: job {name} runs on macOS in pull requests without the `ci:macos` label",
                path.display()
            );
        }
    }
    assert!(found >= 4, "found {found} macOS jobs");
    let sizes = std::fs::read_to_string(root().join(".github/workflows/wheels.yml")).unwrap();
    let sizes = job(&sizes, "sizes");
    for needle in [
        "!cancelled()",
        "needs.macos-arm64.result == 'success'",
        "needs.macos-arm64.result == 'skipped' && github.event_name == 'pull_request'",
    ] {
        assert!(sizes.contains(needle), "wheels.yml sizes lacks {needle:?}");
    }
}

/// The `@claude` review reads a diff an outsider may have written: it runs only on main's tree
/// (`issue_comment`), the model gets no shell or web tool, secrets are scrubbed from its
/// subprocesses and a review that contains a secret is not posted.
#[test]
fn claude_review_runs_on_main_with_a_confined_session() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let wf = std::fs::read_to_string(root.join("../.github/workflows/claude-review.yml")).unwrap();
    let code: Vec<_> = wf
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    let code = code.join("\n");
    for need in [
        "--permission-mode dontAsk",
        "CLAUDE_CODE_SUBPROCESS_ENV_SCRUB: \"1\"",
        "--disallowedTools \"Bash,WebFetch,WebSearch,Read(./.git/**),Read(//proc/**),Read(//home/runner/work/_temp/**)\"",
        "--allowedTools \"Read(./**),Grep(./**),Glob(./**),Edit(./.review/review.md),Write(./.review/review.md)\"",
        "grep -qF -- \"$KEY\"",
        "grep -qF -- \"$GH_TOKEN\"",
    ] {
        assert!(code.contains(need), "claude-review.yml lost {need}");
    }
    assert!(!code.contains("pull_request_review_comment"));
    assert!(!code.contains("issues: write"));
}

/// A job's text without its `runs-on` line: which runner a job gets names events too (the Celesto guard), and says
/// nothing about whether the job runs on them.
fn without_runner(job: impl AsRef<str>) -> String {
    job.as_ref()
        .lines()
        .filter(|l| !l.trim_start().starts_with("runs-on:"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The workflow lint accepts the Celesto `runs-on` on any job of ci.yml, so the jobs are pinned here. A job that goes
/// on this list runs on a third party's VM: it must hold no secret and no write token, and no other job may trust its
/// outputs.
#[test]
fn only_the_agreed_jobs_run_on_celesto() {
    let ci = read(".github/workflows/ci.yml");
    let jobs = ci.split_once("\njobs:\n").map_or("", |(_, rest)| rest);
    let names = jobs.lines().filter_map(|l| {
        let name = l.strip_prefix("  ")?.strip_suffix(':')?;
        (!name.is_empty() && !name.starts_with([' ', '#'])).then_some(name)
    });
    let mut on_celesto = Vec::new();
    for name in names {
        let text: String = job(&ci, name)
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .collect::<Vec<_>>()
            .join("\n");
        if !text.to_ascii_lowercase().contains("celesto") {
            continue;
        }
        for banned in [
            ": write",
            "write-all",
            "id-token",
            "secrets.",
            "secrets:",
            "outputs:",
        ] {
            assert!(
                !text.contains(banned),
                "{name} runs on Celesto and has `{banned}`"
            );
        }
        on_celesto.push(name);
    }
    on_celesto.sort_unstable();
    assert_eq!(
        on_celesto,
        [
            "deny",
            "fmt",
            "gates-ready",
            "hack",
            "layering",
            "machete",
            "test",
            "text-lint",
            "wheels-ok"
        ]
    );
}

/// Builds of main that publish nothing warn on a stale PGO profile; release callers pass neither input.
/// Kept out of `xtask/src/pgo.rs`, whose changes make a pull request's profile check strict.
#[test]
fn only_unpublished_builds_opt_out_of_the_strict_pgo_check() {
    let mode = read(".github/scripts/pgo-check-mode.sh");
    assert!(mode.contains("\"${PGO_UNPUBLISHED:-}\" = true"), "{mode}");
    assert!(
        read(".github/workflows/binaries.yml")
            .contains("PGO_UNPUBLISHED: ${{ inputs.skip_nightly_gate }}")
    );
    assert!(
        read(".github/workflows/docker.yml").contains("PGO_UNPUBLISHED: ${{ inputs.unpublished }}")
    );
    for caller in ["release.yml", "publish-release-assets.yml"] {
        let text = read(&format!(".github/workflows/{caller}"));
        assert!(!text.contains("skip_nightly_gate: true"), "{caller}");
        assert!(!text.contains("unpublished: true"), "{caller}");
    }
}
