// SPDX-License-Identifier: Apache-2.0
//! Tests of the revocation list ([`super::revocations`]).

use std::path::{Path, PathBuf};

use super::Role;
use super::mcp::{McpCaller, McpIssuer};
use super::revocations::{Presented, Revocations, Revoke, RevokeError, RevokedKind};

const T: u64 = 1_800_000_000;
const SKEW: u64 = 60;
/// Fifteen minutes, twice the skew, and the second of the revocation.
const KEPT: u64 = 900 + 2 * SKEW + 1;

fn caller(principal: &str, token_id: &str, issued_at: f64) -> McpCaller {
    McpCaller {
        principal: principal.to_owned(),
        role: Role::Viewer,
        groups: Vec::new(),
        token_id: token_id.to_owned(),
        issued_at,
        expires_at: T + 900,
        issuer: McpIssuer::Local,
    }
}

fn file(dir: &tempfile::TempDir) -> PathBuf {
    dir.path().join("revoked.json")
}

/// The key the tests open the file with.
const KEY: &str = "krishiv.auth.revocation.file";

fn open(path: &Path, now: u64) -> Revocations {
    let list = Revocations::new(SKEW, 900);
    list.open_file(KEY, path, now).unwrap();
    list
}

/// A static token or a client certificate: neither has an issue time.
fn timeless(principal: &str) -> Presented<'_> {
    Presented {
        principal,
        token_id: None,
        issued_at: None,
    }
}

fn refusal(path: &Path) -> String {
    Revocations::new(SKEW, 900)
        .open_file(KEY, path, T)
        .unwrap_err()
        .to_string()
}

#[test]
fn a_revoked_token_is_refused_at_once_and_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    let (one, two) = (caller("a", "one", T as f64), caller("a", "two", T as f64));
    assert!(!list.is_revoked(&one));
    list.revoke(Revoke::Token("one"), T).unwrap();
    assert!(list.is_revoked(&one));
    assert!(!list.is_revoked(&two));
    drop(list);
    let list = open(&file(&dir), T + 1);
    assert!(list.is_revoked(&one));
    assert!(!list.is_revoked(&two));
}

#[test]
fn a_revoked_principal_loses_every_token_issued_up_to_the_skew() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    list.revoke(Revoke::Principal("a"), T).unwrap();
    let edge = (T + SKEW) as f64;
    for (iat, revoked) in [
        (edge - 500.0, true),
        (edge, true),
        (edge + 0.9, true),
        (edge + 1.0, false),
    ] {
        assert_eq!(list.is_revoked(&caller("a", "x", iat)), revoked, "{iat}");
    }
    assert!(!list.is_revoked(&caller("b", "x", T as f64)));
}

/// The entry `mcp-revoke` makes ends, so it holds back a static token or a certificate only that long; one made
/// without an end holds until it is lifted.
#[test]
fn an_mcp_revocation_of_a_principal_ends_for_its_static_token() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    assert!(!list.refuses(timeless("a"), T));
    list.revoke(Revoke::Principal("a"), T).unwrap();
    assert!(list.refuses(timeless("a"), T));
    assert!(list.refuses(timeless("a"), T + KEPT - 1));
    assert!(!list.refuses(timeless("a"), T + KEPT));
    list.revoke_all(&[Revoke::Principal("b")], None, T).unwrap();
    assert!(list.refuses(timeless("b"), T + 100 * KEPT));
}

#[test]
fn a_new_token_waits_until_the_revocation_no_longer_covers_it() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    assert_eq!(list.principal_wait("ann", T), None);
    list.revoke(Revoke::Principal("ann"), T).unwrap();
    assert_eq!(list.principal_wait("bob", T), None);
    assert_eq!(list.principal_wait("ann", T), Some(SKEW + 1));
    // The last second that waits, and the first that does not, agree with `is_revoked`.
    assert_eq!(list.principal_wait("ann", T + SKEW), Some(1));
    assert!(list.is_revoked(&caller("ann", "t", (T + SKEW) as f64)));
    assert_eq!(list.principal_wait("ann", T + SKEW + 1), None);
    assert!(!list.is_revoked(&caller("ann", "t", (T + SKEW + 1) as f64)));
}

#[test]
fn entries_leave_once_no_token_can_match() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    list.revoke(Revoke::Token("one"), T).unwrap();
    list.revoke(Revoke::Principal("a"), T).unwrap();
    let (token, principal) = (caller("z", "one", T as f64), caller("a", "x", T as f64));
    drop(list);
    let list = open(&file(&dir), T + KEPT);
    assert!(list.is_revoked(&token) && list.is_revoked(&principal));
    drop(list);
    let list = open(&file(&dir), T + KEPT + 1);
    assert!(!list.is_revoked(&token) && !list.is_revoked(&principal));
}

#[test]
fn a_second_revocation_extends_and_a_clock_step_back_does_not_shorten() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    let later = caller("a", "x", (T + 500) as f64);
    list.revoke(Revoke::Principal("a"), T).unwrap();
    assert!(!list.is_revoked(&later));
    list.revoke(Revoke::Principal("a"), T + 500).unwrap();
    assert!(list.is_revoked(&later));
    list.revoke(Revoke::Principal("a"), T).unwrap();
    assert!(list.is_revoked(&later));
}

#[test]
fn a_failed_write_still_revokes_and_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("gone");
    std::fs::create_dir(&home).unwrap();
    let list = open(&home.join("revoked.json"), T);
    std::fs::remove_dir_all(&home).unwrap();
    let error = list.revoke(Revoke::Token("one"), T).unwrap_err();
    assert!(matches!(error, RevokeError::NotSaved(_)));
    assert!(
        error
            .to_string()
            .contains("could not be confirmed as saved")
    );
    assert!(list.is_revoked(&caller("a", "one", T as f64)));
}

#[test]
fn a_name_no_token_can_carry_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    let before = std::fs::read(file(&dir)).unwrap();
    for name in ["", "a\nb", "a\u{200b}"] {
        for what in [Revoke::Token(name), Revoke::Principal(name)] {
            assert!(matches!(list.revoke(what, T), Err(RevokeError::Name(_))));
        }
    }
    assert_eq!(std::fs::read(file(&dir)).unwrap(), before);
}

#[test]
fn a_missing_file_is_created_and_has_one_writer() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(&dir);
    let list = open(&path, T);
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        r#"{"format":"krishiv-mcp-revocations","principals":{},"tokens":{},"version":2}"#
    );
    assert!(refusal(&path).contains("in use by another server"));
    drop(list);
    open(&path, T);
}

#[test]
fn a_file_that_cannot_be_trusted_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(&dir);
    for (text, reason) in [
        ("", "not a krishiv revocation list"),
        ("[]", "not a krishiv revocation list"),
        (
            r#"{"format":"other","version":1,"tokens":{},"principals":{}}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":3}"#,
            "newer krishiv version",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":0,"tokens":{},"principals":{}}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":1,"tokens":{}}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":1,"tokens":{"a":"x"},"principals":{}}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":1,"tokens":{},"principals":{},"more":1}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":2,"tokens":{},"principals":{"a":1}}"#,
            "not a krishiv",
        ),
        (
            r#"{"format":"krishiv-mcp-revocations","version":2,"tokens":{},"principals":{"a":{"at":1}}}"#,
            "not a krishiv",
        ),
    ] {
        std::fs::write(&path, text).unwrap();
        #[cfg(unix)]
        set_mode(&path, 0o600);
        let refused = refusal(&path);
        assert!(refused.contains(reason), "{text}: {refused}");
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            text,
            "left as it was"
        );
    }
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

#[cfg(unix)]
#[test]
fn a_file_others_can_write_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(&dir);
    drop(open(&path, T));
    for mode in [0o620, 0o602] {
        set_mode(&path, mode);
        assert!(refusal(&path).contains("writable by group or others"));
    }
    set_mode(&path, 0o644);
    open(&path, T);
}

#[test]
fn a_path_that_is_no_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(&dir);
    std::fs::create_dir(&path).unwrap();
    assert!(refusal(&path).contains("not a regular file"));
    let missing = dir.path().join("none").join("revoked.json");
    assert!(refusal(&missing).contains("lock file cannot be opened"));
}

#[test]
fn a_credential_without_an_issue_time_is_refused_until_the_end_or_the_lift() {
    let list = Revocations::new(SKEW, 900);
    let both = [Revoke::Principal("ends"), Revoke::Principal("stays")];
    list.revoke_all(&both[..1], Some(T + 100), T).unwrap();
    list.revoke_all(&both[1..], None, T).unwrap();
    assert!(list.refuses(timeless("ends"), T + 99));
    assert!(!list.refuses(timeless("ends"), T + 100));
    assert!(list.refuses(timeless("stays"), T + 10 * KEPT));
    assert!(!list.refuses(timeless("other"), T));
    // The end does not shorten what a token issued before the revocation gets.
    assert!(list.is_revoked(&caller("ends", "x", T as f64)));
    // An entry without an end outlives the clean-up that the next command does.
    list.revoke_all(&[Revoke::Token("t")], None, T + 10 * KEPT)
        .unwrap();
    assert!(list.refuses(timeless("stays"), T + 10 * KEPT));
    assert_eq!(list.lift(&both, T + 10 * KEPT).unwrap(), 1);
    assert!(!list.refuses(timeless("stays"), T + 10 * KEPT));
}

#[test]
fn an_entry_without_an_end_is_never_shortened_by_one_with_an_end() {
    let list = Revocations::new(SKEW, 900);
    list.revoke_all(&[Revoke::Principal("a")], None, T).unwrap();
    list.revoke_all(&[Revoke::Principal("a")], Some(T + 1), T)
        .unwrap();
    assert!(list.refuses(timeless("a"), T + 10 * KEPT));
}

#[test]
fn a_command_with_one_bad_name_changes_nothing() {
    let list = Revocations::new(SKEW, 900);
    let what = [Revoke::Principal("a"), Revoke::Token("")];
    assert!(matches!(
        list.revoke_all(&what, None, T),
        Err(RevokeError::Name("token id"))
    ));
    assert!(!list.refuses(timeless("a"), T));
    list.revoke_all(&what[..1], None, T).unwrap();
    assert!(matches!(list.lift(&what, T), Err(RevokeError::Name(_))));
    assert!(list.refuses(timeless("a"), T));
}

#[test]
fn a_full_list_refuses_the_command_and_drops_no_entry() {
    let list = Revocations::new(SKEW, 900);
    let names: Vec<String> = (0..70_000).map(|i| format!("{i:0>240}")).collect();
    let what: Vec<_> = names.iter().map(|name| Revoke::Token(name)).collect();
    list.revoke_all(&[Revoke::Principal("first")], None, T)
        .unwrap();
    assert!(matches!(
        list.revoke_all(&what, None, T),
        Err(RevokeError::Full)
    ));
    assert!(list.refuses(timeless("first"), T));
    assert_eq!(list.list(None, usize::MAX, T).len(), 1);
}

#[test]
fn a_lift_and_an_entry_without_an_end_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    let what = [Revoke::Principal("a"), Revoke::Principal("b")];
    list.revoke_all(&what, None, T).unwrap();
    assert_eq!(list.lift(&what[..1], T).unwrap(), 1);
    drop(list);
    let list = open(&file(&dir), T + 10 * KEPT);
    assert!(!list.refuses(timeless("a"), T + 10 * KEPT));
    assert!(list.refuses(timeless("b"), T + 10 * KEPT));
}

#[test]
fn a_lift_that_cannot_be_saved_lifts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path().join("gone");
    std::fs::create_dir(&home).unwrap();
    let list = open(&home.join("revoked.json"), T);
    list.revoke_all(&[Revoke::Principal("a")], None, T).unwrap();
    std::fs::remove_dir_all(&home).unwrap();
    assert!(matches!(
        list.lift(&[Revoke::Principal("a")], T),
        Err(RevokeError::NotLifted(_))
    ));
    assert!(list.refuses(timeless("a"), T));
}

#[test]
fn a_version_1_file_is_read_and_its_principals_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(&dir);
    let text = format!(
        r#"{{"format":"krishiv-mcp-revocations","version":1,"tokens":{{"t":{T}}},"principals":{{"a":{T}}}}}"#
    );
    std::fs::write(&path, text).unwrap();
    #[cfg(unix)]
    set_mode(&path, 0o600);
    let list = open(&path, T);
    assert!(list.is_revoked(&caller("z", "t", T as f64)));
    assert!(list.refuses(timeless("a"), T + KEPT - 1));
    assert!(!list.refuses(timeless("a"), T + KEPT));
}

#[test]
fn both_keys_must_name_the_same_file() {
    let dir = tempfile::tempdir().unwrap();
    let list = open(&file(&dir), T);
    list.open_file("krishiv.mcp.revocation.file", &file(&dir), T)
        .unwrap();
    let other = dir.path().join("other.json");
    let error = list
        .open_file("krishiv.mcp.revocation.file", &other, T)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("krishiv.mcp.revocation.file") && error.contains(KEY),
        "{error}"
    );
    assert!(!other.exists());
}

#[test]
fn the_list_comes_in_pages_without_ended_entries() {
    let list = Revocations::new(SKEW, 900);
    let what = ["x", "y"].map(Revoke::Token);
    list.revoke_all(&what, None, T).unwrap();
    list.revoke_all(&["a", "b"].map(Revoke::Principal), None, T)
        .unwrap();
    let mut names = Vec::new();
    let mut after = None;
    loop {
        let from = after
            .as_ref()
            .map(|(kind, name): &(_, String)| (*kind, name.as_str()));
        let page = list.list(from, 1, T);
        let Some(entry) = page.into_iter().next() else {
            break;
        };
        names.push((entry.kind, entry.name.clone(), entry.until));
        after = Some((entry.kind, entry.name));
    }
    let (token, principal) = (RevokedKind::Token, RevokedKind::Principal);
    assert_eq!(
        names,
        [
            (token, "x".to_owned(), Some(T + KEPT)),
            (token, "y".to_owned(), Some(T + KEPT)),
            (principal, "a".to_owned(), None),
            (principal, "b".to_owned(), None),
        ]
    );
    assert_eq!(list.list(None, 10, T + KEPT + 1).len(), 2);
}
