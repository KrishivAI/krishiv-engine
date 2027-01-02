// SPDX-License-Identifier: Apache-2.0
//! Tests for the workflow, SPDX and banned-identifier lints.

use xtask::lint::{
    banned_idents_in, banned_vortex_in, confined_idents_in, global_tz_lookups_in, has_spdx_header,
    is_zone_probe, plan_handles_in, unjustified_admin_arms, unsafe_allowed_in, unsafe_lines,
    unsafe_sites_per_crate, workflow_violations,
};

#[test]
fn pull_request_target_fails_the_lint() {
    let wf = "name: x\non:\n  pull_request_target:\n    types: [opened]\njobs: {}\n";
    let v = workflow_violations("bad.yml", wf);
    assert_eq!(v.len(), 1);
    assert!(v[0].contains("pull_request_target"));
}

#[test]
fn commented_mentions_are_ignored() {
    let wf = "# never use pull_request_target\non:\n  pull_request:\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert!(workflow_violations("ok.yml", wf).is_empty());
}

#[test]
fn any_self_hosted_label_fails() {
    for runs_on in [
        "[self-hosted, krishiv-heavy]",
        "[self-hosted]",
        "krishiv-heavy",
        "self-hosted",
    ] {
        for trig in ["pull_request", "schedule", "workflow_dispatch"] {
            let wf = format!("on:\n  {trig}:\njobs:\n  a:\n    runs-on: {runs_on}\n");
            let v = workflow_violations("bad.yml", &wf);
            assert_eq!(v.len(), 1, "{trig} {runs_on}: {v:?}");
            assert!(v[0].contains("self-hosted"));
        }
    }
    let multiline = "on:\n  schedule:\n    - cron: '0 2 * * *'\njobs:\n  a:\n    runs-on:\n      - self-hosted\n      - linux\n";
    assert_eq!(workflow_violations("bad.yml", multiline).len(), 1);
}

#[test]
fn hosted_workflows_may_use_pull_request() {
    let wf = "on:\n  pull_request:\n  push:\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert!(workflow_violations("ok.yml", wf).is_empty());
}

#[test]
fn privileged_outsider_triggers_are_banned() {
    for trig in ["workflow_run", "issue_comment", "pull_request_target"] {
        let wf = format!("on:\n  {trig}:\njobs:\n  a:\n    runs-on: ubuntu-latest\n");
        let v = workflow_violations("bad.yml", &wf);
        assert_eq!(v.len(), 1, "{trig}: {v:?}");
        assert!(v[0].contains(trig));
    }
    let inline = "on: [push, workflow_run]\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert_eq!(workflow_violations("bad.yml", inline).len(), 1);
}

#[test]
fn only_the_claude_review_workflow_may_use_issue_comment_and_only_for_trusted_authors() {
    let gated = "on:\n  issue_comment:\njobs:\n  a:\n    runs-on: ubuntu-latest\n    if: contains(fromJSON('[\"OWNER\",\"MEMBER\",\"COLLABORATOR\"]'), github.event.comment.author_association)\n";
    assert!(workflow_violations("claude-review.yml", gated).is_empty());
    assert!(workflow_violations(".github/workflows/claude-review.yml", gated).is_empty());
    // Another file name, a missing association check or an untrusted association stays banned.
    assert_eq!(workflow_violations("other.yml", gated).len(), 1);
    let ungated = "on:\n  issue_comment:\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert_eq!(workflow_violations("claude-review.yml", ungated).len(), 1);
    let wide = gated.replace("\"COLLABORATOR\"", "\"COLLABORATOR\",\"CONTRIBUTOR\"");
    assert_eq!(workflow_violations("claude-review.yml", &wide).len(), 1);
    // A check that exists only in a comment is no check.
    let commented = format!("{ungated}# author_association OWNER MEMBER COLLABORATOR\n");
    assert_eq!(
        workflow_violations("claude-review.yml", &commented).len(),
        1
    );
    // `pull_request_target` and `workflow_run` have no exception.
    let target = gated.replace("issue_comment", "pull_request_target");
    assert_eq!(workflow_violations("claude-review.yml", &target).len(), 1);
}

#[test]
fn only_github_hosted_runner_labels_pass() {
    for ok in [
        "ubuntu-latest",
        "ubuntu-24.04-arm",
        "macos-15",
        "windows-latest",
    ] {
        let wf = format!("on:\n  push:\njobs:\n  a:\n    runs-on: {ok}\n");
        assert!(workflow_violations("ok.yml", &wf).is_empty(), "{ok}");
    }
    for bad in [
        "my-gpu-box",
        "[linux, x64]",
        "${{ matrix.runner }}",
        "\"custom\"",
    ] {
        let wf = format!("on:\n  push:\njobs:\n  a:\n    runs-on: {bad}\n");
        assert_eq!(workflow_violations("bad.yml", &wf).len(), 1, "{bad}");
    }
}

/// The only `runs-on` that may name a Celesto runner, spelled out here so a change to the lint's constant is a change
/// to this test too.
const CELESTO: &str = "${{ vars.KRISHIV_CELESTO != 'off' && (github.event_name == 'merge_group' || github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository) && 'celesto-memory' || 'ubuntu-latest' }}";

fn celesto_job(trigger: &str, runs_on: &str) -> String {
    format!("on:\n  {trigger}:\njobs:\n  a:\n    runs-on: {runs_on}\n")
}

#[test]
fn the_guarded_celesto_runner_passes_in_ci_yml() {
    let wf = celesto_job("pull_request", CELESTO);
    for name in ["ci.yml", ".github/workflows/ci.yml"] {
        assert_eq!(workflow_violations(name, &wf), Vec::<String>::new());
    }
}

#[test]
fn the_guarded_celesto_runner_fails_in_any_other_workflow() {
    for name in [
        "release.yml",
        "nightly.yml",
        "publish-crates.yml",
        "not-ci.yml",
    ] {
        let v = workflow_violations(name, &celesto_job("pull_request", CELESTO));
        assert!(!v.is_empty(), "{name}");
    }
}

#[test]
fn a_literal_celesto_label_fails() {
    for runs_on in [
        "celesto-memory",
        "\"celesto-memory\"",
        "Celesto-Memory",
        "[celesto-memory]",
        "\n      - celesto-memory",
        "\n      labels: celesto-memory",
    ] {
        let v = workflow_violations("ci.yml", &celesto_job("pull_request", runs_on));
        assert!(v.iter().any(|e| e.contains("Celesto")), "{runs_on}: {v:?}");
    }
    let matrix = "on:\n  push:\njobs:\n  a:\n    strategy:\n      matrix:\n        runner: [celesto-memory]\n    runs-on: ubuntu-latest\n";
    assert_eq!(workflow_violations("ci.yml", matrix).len(), 1);
}

#[test]
fn a_celesto_expression_of_any_other_shape_fails() {
    let no_fork_guard = CELESTO.replace(
        " && github.event.pull_request.head.repo.full_name == github.repository",
        "",
    );
    // The merge-queue half dropped: back to pull requests only, which is no longer the accepted value.
    let pull_request_only = CELESTO.replace("(github.event_name == 'merge_group' || ", "(");
    let inverted = CELESTO.replace("== github.repository", "!= github.repository");
    // ci.yml is called by the publish workflows and the nightly, with their event.
    let push_too = CELESTO.replace(
        "github.event_name == 'merge_group' ||",
        "github.event_name == 'merge_group' || github.event_name == 'push' ||",
    );
    let schedule_too = CELESTO.replace(
        "github.event_name == 'merge_group' ||",
        "github.event_name == 'merge_group' || github.event_name == 'schedule' ||",
    );
    let unparenthesized = CELESTO.replace(
        "(github.event_name == 'merge_group' ||",
        "github.event_name == 'merge_group' ||",
    );
    let no_switch = CELESTO.replace("vars.KRISHIV_CELESTO != 'off' && ", "");
    let other_size = CELESTO.replace("celesto-memory", "celesto-large");
    for bad in [
        no_fork_guard,
        inverted,
        push_too,
        pull_request_only,
        schedule_too,
        unparenthesized,
        no_switch,
        other_size,
    ] {
        assert_ne!(bad, CELESTO);
        let v = workflow_violations("ci.yml", &celesto_job("pull_request", &bad));
        assert!(v.iter().any(|e| e.contains("Celesto")), "{bad}: {v:?}");
    }
}

#[test]
fn a_comment_naming_celesto_is_no_runner() {
    let wf = "# not celesto-memory\non:\n  push:\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert!(workflow_violations("ok.yml", wf).is_empty());
}

#[test]
fn actions_must_be_pinned_to_a_commit_sha() {
    let job = |uses: &str| {
        format!(
            "on:\n  push:\njobs:\n  a:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: {uses}\n"
        )
    };
    for ok in [
        "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1",
        "github/codeql-action/upload-sarif@6f2ac81f5cd81fe351a197ba0b00d91d03cd2aee",
        "./.github/actions/local",
        "$/.github/workflows/reusable.yml",
        "docker://alpine@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    ] {
        assert!(workflow_violations("ok.yml", &job(ok)).is_empty(), "{ok}");
    }
    for bad in [
        "actions/checkout@v4",
        "dtolnay/rust-toolchain@stable",
        "actions/checkout@3d3c42e",
        "docker://alpine:3.20",
        "$.github/workflows/reusable.yml",
    ] {
        let v = workflow_violations("bad.yml", &job(bad));
        assert_eq!(v.len(), 1, "{bad}: {v:?}");
        assert!(v[0].contains("not pinned"));
    }
}

#[test]
fn hosted_nightly_is_fine() {
    let wf = "on:\n  schedule:\n    - cron: '0 2 * * *'\n  workflow_dispatch:\njobs:\n  a:\n    runs-on: ubuntu-latest\n";
    assert!(workflow_violations("nightly.yml", wf).is_empty());
}

#[test]
fn spdx_header_must_be_near_the_top() {
    assert!(has_spdx_header(
        "// SPDX-License-Identifier: Apache-2.0\n//! doc\n"
    ));
    assert!(has_spdx_header(
        "# SPDX-License-Identifier: Apache-2.0\nimport os\n"
    ));
    // The tag inside a string literal or a non-comment line is not a header.
    assert!(!has_spdx_header(
        "//! doc\npub const SPDX_TAG: &str = \"SPDX-License-Identifier: Apache-2.0\";\n"
    ));
    assert!(!has_spdx_header(
        "let tag = \"# SPDX-License-Identifier: Apache-2.0\";\n"
    ));
    assert!(!has_spdx_header("//! doc\nfn main() {}\n"));
    assert!(!has_spdx_header(
        "a\nb\nc\nd\ne\n// SPDX-License-Identifier: Apache-2.0\n"
    ));
}

#[test]
fn a_zone_probe_is_one_lookup_in_one_file() {
    let file = "crates/krishiv-connectors-paimon/src/zoned.rs";
    assert!(is_zone_probe(file, "TimeZone::try_system("));
    assert!(!is_zone_probe(file, "TimeZone::system("));
    let other = "crates/krishiv-connectors-paimon/src/sink.rs";
    assert!(!is_zone_probe(other, "TimeZone::try_system("));
}

#[test]
fn global_zone_lookups_are_found() {
    let src = "let z = TimeZone::get(name);\nuse jiff::tz::TimeZone as Zone;\nlet y = Zone::get(n);\nlet all = jiff::tz::db().available();\nlet ok = bundled_db().get(n);\n";
    assert_eq!(
        global_tz_lookups_in(src),
        [(1, "Zone::get("), (3, "Zone::get("), (4, "tz::db()")]
    );
    let src = "let a = ts.in_tz(\"Asia/Kolkata\")?;\nlet b = s.parse::<ZonedDateTime>()?;\nlet c = p.parse_zoned_datetime(s)?;\nlet d = tm.to_zoned_datetime()?;\nlet e = ts.to_zoned_datetime(TimeZone::UTC);\nlet f = ZonedDateTime::now();\nlet g = TimeZone::system();\n";
    assert_eq!(
        global_tz_lookups_in(src),
        [
            (1, ".in_tz("),
            (2, "parse::<ZonedDateTime>"),
            (3, "parse_zoned_datetime("),
            (4, "to_zoned_datetime()"),
            (6, "ZonedDateTime::now("),
            (7, "TimeZone::system("),
        ]
    );
}

#[test]
fn parquet_object_adapters_are_found() {
    let src = "use parquet::arrow::async_reader::ParquetObjectReader;\nfn ok() {}\nlet w: ParquetObjectWriter;\n";
    assert_eq!(
        banned_idents_in(src),
        [(1, "ParquetObjectReader"), (3, "ParquetObjectWriter")]
    );
    assert!(banned_idents_in("fn fine() {}").is_empty());
}

#[test]
fn unsafe_keyword_lines_only() {
    let src = "#![forbid(unsafe_code)]\n#![deny(unsafe_op_in_unsafe_fn)]\n// unsafe in a comment\nlet s = \"unsafe\";\nunsafe { f() }\nfn g() {} // unsafe\npub unsafe fn h() {}\n";
    assert_eq!(unsafe_lines(src), vec![5, 7]);
    assert_eq!(
        unsafe_lines("let s = \"a\\\" unsafe\";"),
        Vec::<usize>::new()
    );
    // A '"' char literal does not hide a later unsafe.
    assert_eq!(unsafe_lines("let q = '\"'; unsafe { f() }"), vec![1]);
    assert_eq!(unsafe_lines("let q = b'\"'; unsafe { f() }"), vec![1]);
    assert_eq!(unsafe_lines("let q = '\\''; unsafe { f() }"), vec![1]);
    // A lifetime is not a char literal.
    assert_eq!(
        unsafe_lines("fn f<'a>(x: &'a str) { unsafe { g() } }"),
        vec![1]
    );
    assert_eq!(unsafe_lines("x('\"abc\" unsafe"), vec![1]);
    // An escaped backslash closes the string (review finding).
    assert_eq!(unsafe_lines("let p = \"\\\\\"; unsafe { f() }"), vec![1]);
    // Raw strings have no escapes; hashes delimit them.
    assert_eq!(unsafe_lines("let p = r\"C:\\\"; unsafe { f() }"), vec![1]);
    assert_eq!(
        unsafe_lines("let p = r#\"a \" unsafe\"#; f()"),
        Vec::<usize>::new()
    );
    assert_eq!(unsafe_lines("let p = br#\"unsafe\"#;\nunsafe {}"), vec![2]);
    // Strings and nested block comments span lines.
    assert_eq!(unsafe_lines("let s = \"a\nunsafe\";\nunsafe {}"), vec![3]);
    assert_eq!(unsafe_lines("/* a /* b */\nunsafe */ unsafe {}"), vec![2]);
    // C strings and raw C strings (review finding: exact example).
    assert_eq!(unsafe_lines("let p = cr\"C:\\\"; unsafe { f() }"), vec![1]);
    assert_eq!(
        unsafe_lines("let p = cr#\"a \" unsafe\"#; unsafe {}"),
        vec![1]
    );
    assert_eq!(
        unsafe_lines("let p = c\"unsafe\"; f()"),
        Vec::<usize>::new()
    );
    assert_eq!(
        unsafe_lines("let p = br##\"\"# unsafe\"##;\nunsafe {}"),
        vec![2]
    );
    // A line continuation inside a string still counts its newline.
    assert_eq!(
        unsafe_lines("let s = \"abc\\\n  def\";\nunsafe {}"),
        vec![3]
    );
    // An unterminated raw string is scanned as code (over-count, never hide).
    assert_eq!(unsafe_lines("r\"x unsafe"), vec![1]);
    assert_eq!(unsafe_lines("unsafe"), vec![1]);
}

#[test]
fn kernel_unsafe_only_in_unsafe_modules() {
    assert!(unsafe_allowed_in(
        "crates/krishiv-kernels/src/unsafe_dispatch.rs"
    ));
    assert!(!unsafe_allowed_in("crates/krishiv-kernels/src/chunk.rs"));
    assert!(!unsafe_allowed_in("crates/krishiv-kernels/src/unsafe/x.rs"));
    assert!(unsafe_allowed_in("crates/krishiv-memory/src/arena.rs"));
}

#[test]
fn unsafe_sites_are_counted_per_crate() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().to_path_buf();
    let src = root.join("crates/k/src/inner");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::create_dir_all(root.join("crates/clean/src")).unwrap();
    std::fs::create_dir_all(root.join("crates/no-src")).unwrap();
    std::fs::write(src.join("a.rs"), "unsafe { f() }\nunsafe fn g() {}\n").unwrap();
    std::fs::write(
        root.join("crates/k/src/b.rs"),
        "unsafe impl Send for X {}\n",
    )
    .unwrap();
    std::fs::write(root.join("crates/k/src/c.txt"), "unsafe\n").unwrap();
    std::fs::write(root.join("crates/clean/src/lib.rs"), "fn f() {}\n").unwrap();
    // Symlinks are not followed: no loop, no double count.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&src, src.join("loop")).unwrap();
        std::os::unix::fs::symlink(src.join("a.rs"), root.join("crates/k/src/d.rs")).unwrap();
    }
    let sites = unsafe_sites_per_crate(&root).unwrap();
    assert_eq!(sites.into_iter().collect::<Vec<_>>(), [("k".to_owned(), 3)]);
    // Unreadable input is an error, not a lower count (fails closed).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bad = root.join("crates/k/src/bad.rs");
        std::fs::write(&bad, "unsafe {}\n").unwrap();
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o000)).unwrap();
        // Root can read anything; only check when the permission bites.
        if std::fs::read_to_string(&bad).is_err() {
            assert!(
                unsafe_sites_per_crate(&root)
                    .unwrap_err()
                    .contains("bad.rs")
            );
        }
        std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    assert!(unsafe_sites_per_crate(&root.join("missing")).is_err());
}

/// Fuzz-style: an `unsafe` placed after arbitrary literals and comments is
/// always found, on the right line.
#[test]
fn unsafe_after_random_literals_is_always_found() {
    const PIECES: &[&str] = &[
        "\"plain\"",
        "\"esc \\\" q\"",
        "\"bs \\\\\"",
        "\"cont \\\n x\"",
        "\"multi\nline\"",
        "b\"bytes\"",
        "c\"cstr\"",
        "r\"C:\\\"",
        "r#\"a \" b\"#",
        "r##\"x \"# y\"##",
        "br\"raw\\\"",
        "cr\"C:\\\"",
        "cr#\"q\"#",
        "'\"'",
        "'\\''",
        "'\\\\'",
        "b'\"'",
        "'\\u{1F600}'",
        "<'a>",
        "&'static str",
        "// line comment\n",
        "/* block */",
        "/* nested /* c */ \n */",
        "x",
        "1",
        ";",
        "(",
        ")",
        " ",
        "\n",
    ];
    let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = |n: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        usize::try_from(seed % u64::try_from(n).unwrap()).unwrap()
    };
    for _ in 0..5000 {
        let mut src = String::new();
        for _ in 0..next(12) {
            src.push_str(PIECES[next(PIECES.len())]);
            src.push(' ');
        }
        let line = src.matches('\n').count() + 1;
        src.push_str("unsafe { f() }");
        assert!(unsafe_lines(&src).contains(&line), "{src:?} -> line {line}");
    }
}

#[test]
fn redacted_sql_is_built_only_by_the_token_redactor() {
    let call = "let r = RedactedSql::from_marks_unchecked(sql, marks);";
    assert!(confined_idents_in("crates/krishiv-sql/src/redact.rs", call).is_empty());
    assert!(confined_idents_in("crates\\krishiv-sql\\src\\redact.rs", call).is_empty());
    assert_eq!(
        confined_idents_in("crates/krishiv-plan/src/x.rs", call),
        vec![(1, "from_marks_unchecked")]
    );
}

#[test]
fn physical_plan_types_hold_no_live_handles() {
    let node = "pub struct N {\n    a: Arc<dyn Operator>,\n    b: Mutex<u64>,\n}\n";
    assert_eq!(
        plan_handles_in("crates/krishiv-exec/src/physical/mod.rs", node),
        [(2, "Arc<dyn"), (3, "Mutex")]
    );
    assert_eq!(
        plan_handles_in("crates\\krishiv-exec\\src\\physical\\data.rs", node),
        [(2, "Arc<dyn"), (3, "Mutex")]
    );
    // Comments may name them; instantiation and other files may use them.
    assert!(plan_handles_in("crates/krishiv-exec/src/physical/mod.rs", "// a Mutex\n").is_empty());
    assert!(plan_handles_in("crates/krishiv-exec/src/physical/instantiate.rs", node).is_empty());
    assert!(
        plan_handles_in(
            "crates/krishiv-exec/src/physical/instantiate/distributed.rs",
            node
        )
        .is_empty()
    );
    assert!(plan_handles_in("crates/krishiv-exec/src/runner.rs", node).is_empty());
}

#[test]
fn admin_arms_need_a_cluster_scope_reason() {
    let text = "use x::StatementClass;
fn classify(s: &S) -> StatementClass {
    match s {
        S::Read => StatementClass::Read,
        // cluster-scope: loads code into the process.
        S::AddJar(_) => StatementClass::Admin,
        S::Clear => StatementClass::Admin, // cluster-scope: drops every cache.
        S::A
        // cluster-scope: shared caches.
        | S::B => StatementClass::Admin,
        S::Refresh(_) => StatementClass::Admin,
        // cluster-scope:
        S::Bare => Admin,
        // a reason that is not a cluster-scope one
        S::Other => StatementClass::Admin,
        S::Wide => StatementClass::AdminLike,
    }
}
";
    assert_eq!(unjustified_admin_arms(text), [11, 13, 15]);
    // `=> Admin` counts only where the file names the class.
    assert!(unjustified_admin_arms("match a { X => Admin }").is_empty());
}

#[test]
fn vortex_calls_with_a_runtime_or_store_of_their_own_are_banned() {
    for (call, line) in [
        ("with_tokio", "let s = vortex_io::session().with_tokio();"),
        (
            "vortex_io::object_store",
            "use vortex_io::object_store::ObjectStoreReadAt;",
        ),
        (
            "disable_editions",
            "vortex_file::register(&s).disable_editions();",
        ),
        ("allow_unknown", "vortex_session().allow_unknown();"),
    ] {
        let text = format!("fn f() {{\n    {line}\n}}\n");
        assert_eq!(banned_vortex_in(&text), vec![(2, call)]);
    }
    assert!(banned_vortex_in("runtime.with_tokio();\n").is_empty());
}
