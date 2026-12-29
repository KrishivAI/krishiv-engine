// SPDX-License-Identifier: Apache-2.0
use super::*;

type TestResult = Result<(), PathGlobError>;

fn check(cases: &[(&str, &str, bool)]) -> TestResult {
    for (pattern, path, want) in cases {
        let glob = PathGlob::parse(pattern)?;
        assert_eq!(glob.matches(path), *want, "{pattern} against {path}");
        if *want {
            assert!(path.starts_with(glob.base()), "{pattern}: {}", glob.base());
        }
    }
    Ok(())
}

/// Rows of the documented table, "Default globber" column (checked 2026-12-24 through search
/// results): docs.databricks.com, Auto Loader, "Common data loading patterns".
#[test]
fn documented_rows() -> TestResult {
    check(&[
        ("/a/b", "/a/b_dir/c/file.txt", false),
        ("/a/b", "/a/b.txt", false),
        ("/a/*/c/", "/a/b/x/y/c/file.txt", true),
        ("/a/*/c", "/a/b/c_file.txt", true),
        ("/a/*/c/", "/a/b/c_file.txt", true),
        ("/a/*/c/", "/a/*/cookie/file.txt", true),
        ("/a/b*", "/a/b.txt", true),
        ("/a/*/{0.txt,1.txt}", "/a/0.txt", false),
        ("/a/b/[cde-h]/i/", "/a/b/c/i/file.txt", true),
    ])
}

/// What the documentation does not show (module doc).
#[test]
fn rules_chosen_here() -> TestResult {
    check(&[
        ("/a/b", "/a/b/c/file.txt", true),
        ("/a/b/", "/a/b/c/file.txt", true),
        ("/a/?/c", "/a/b/c/f", true),
        ("/a/?c", "/a//c", false),
        ("/a/[!b]/c", "/a/b/c/f", false),
        ("/a/[^b]/c", "/a/d/c/f", true),
        ("/a/[^b]c", "/a//c", false),
        ("/a/[b-]/c", "/a/-/c/f", true),
        ("/a/b/[cde-h]/i/", "/a/b/g/i/f", true),
        ("/a/b/[cde-h]/i/", "/a/b/i/i/f", false),
        ("/a/{b,c{d,e}}/f", "/a/ce/f", true),
        ("/a/{b,c{d,e}}/f", "/a/c/f", false),
        ("/a/{b,}c", "/a/c", true),
        ("/a,b/*", "/a,b/f", true),
        (r"/a/\*/c", "/a/*/c/f", true),
        (r"/a/\*/c", "/a/b/c/f", false),
        ("/*", "/é/f", true),
    ])
}

#[test]
fn a_listing_starts_at_the_deepest_fixed_directory() -> TestResult {
    for (pattern, base, wildcards) in [
        ("s3://bucket/a/b*/c", "s3://bucket/a/", true),
        ("/a/b/{c,d}", "/a/b/", true),
        ("/a/b", "/a/b/", false),
        (r"/a/\*b/c", "/a/*b/c/", false),
        ("*/a", "", true),
        ("/", "/", false),
    ] {
        let glob = PathGlob::parse(pattern)?;
        assert_eq!(glob.base(), base, "{pattern}");
        assert_eq!(glob.has_wildcards(), wildcards, "{pattern}");
    }
    Ok(())
}

#[test]
fn a_pattern_that_cannot_be_read_is_refused() {
    for pattern in [
        "/a/[b", "/a/[", "/a/[]", "/a/[c-a]", "/a/{b", "/a/b}", "/a\\",
    ] {
        assert!(PathGlob::parse(pattern).is_err(), "{pattern}");
    }
}

/// A backtracking matcher needs exponential time here.
#[test]
fn many_wildcards_stay_cheap() -> TestResult {
    let glob = PathGlob::parse(&format!("/{}b", "{*,*a}".repeat(200)))?;
    assert!(!glob.matches(&format!("/{}", "a".repeat(2_000))));
    Ok(())
}
