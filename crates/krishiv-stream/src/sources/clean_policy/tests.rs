// SPDX-License-Identifier: Apache-2.0
use super::*;

const SOURCE: &str = "s3://b/in/";

fn delete(retention: Option<&str>) -> Result<Option<CleanPolicy>, CleanPolicyError> {
    CleanPolicy::parse(SOURCE, Some("DELETE"), retention, None)
}

/// The option that `result` blames; empty when it passed.
fn blamed(result: Result<Option<CleanPolicy>, CleanPolicyError>) -> &'static str {
    result.err().map_or("", |e| e.option)
}

#[test]
fn off_cleans_nothing() {
    for mode in [None, Some("OFF"), Some("off")] {
        assert_eq!(CleanPolicy::parse(SOURCE, mode, None, Some("x")), Ok(None));
    }
    let archive = CleanPolicy::parse(SOURCE, Some("archive"), None, None);
    assert_eq!(blamed(archive), CLEAN_SOURCE);
}

#[test]
fn delete_needs_more_than_seven_days() {
    let days = |n: i64| {
        Ok(Some(CleanPolicy {
            action: CleanAction::Delete,
            retention_ms: n * DAY_MS,
        }))
    };
    assert_eq!(delete(None), days(30));
    assert_eq!(delete(Some("8 days")), days(8));
    assert_eq!(delete(Some("interval 2 weeks")), days(14));
    assert_eq!(delete(Some("1 month")), days(31));
    for bad in [
        "7 days",
        "0 days",
        "168 hours",
        "-30 days",
        "30",
        "soon",
        "",
    ] {
        assert_eq!(blamed(delete(Some(bad))), RETENTION, "{bad}");
    }
    let mixed = CleanPolicy::parse(SOURCE, Some("DELETE"), None, Some("s3://b/old"));
    assert_eq!(blamed(mixed), MOVE_DESTINATION);
}

#[test]
fn move_has_no_minimum_retention() -> Result<(), CleanPolicyError> {
    let policy = CleanPolicy::parse(SOURCE, Some("move"), Some("0 seconds"), Some("s3://b/old"))?;
    assert_eq!(policy.map(|p| p.retention_ms), Some(0));
    Ok(())
}

#[test]
fn a_destination_is_outside_the_source_in_its_bucket() {
    let check = |source, to| MoveTarget::new(source, to).is_ok();
    for (source, to, ok) in [
        (SOURCE, "s3://b/old", true),
        (SOURCE, "s3a://b/old/", true),
        // Not below `in`, only a longer name.
        (SOURCE, "s3://b/in_old", true),
        (SOURCE, "s3://b/in", false),
        (SOURCE, "s3://b/in/old", false),
        (SOURCE, "s3://b//in/./old", false),
        (SOURCE, "s3://b", false),
        (SOURCE, "s3://b/old/../in", false),
        (SOURCE, "s3://other/old", false),
        (SOURCE, "/old", false),
        (SOURCE, " ", false),
        ("/in", "file:///old", true),
        ("file:/in", "/in/old", false),
        ("dbfs:/in", "/old", false),
        ("s3://b", "s3://b/old", false),
    ] {
        assert_eq!(check(source, to), ok, "{source} to {to}");
    }
}

#[test]
fn a_moved_file_keeps_its_path_below_the_source() -> Result<(), CleanPolicyError> {
    let target = MoveTarget::new(SOURCE, "s3://b/old/")?;
    for (path, to) in [
        ("s3://b/in/d=1/f.json", Some("s3://b/old/d=1/f.json")),
        ("s3a://b/in/f.json", Some("s3://b/old/f.json")),
        ("in/f.json", Some("s3://b/old/f.json")),
        ("/in/f.json", Some("s3://b/old/f.json")),
        // Another object than `in/a/f.json`.
        ("in/a//f.json", Some("s3://b/old/a//f.json")),
        ("s3://other/in/f.json", None),
        ("in_old/f.json", None),
        ("in/", None),
        ("in/../f.json", None),
    ] {
        assert_eq!(target.of(path).as_deref(), to, "{path}");
    }
    let local = MoveTarget::new("/data/in", "/data/old")?;
    assert_eq!(local.of("/data/in/x/f"), Some("/data/old/x/f".to_owned()));
    Ok(())
}
