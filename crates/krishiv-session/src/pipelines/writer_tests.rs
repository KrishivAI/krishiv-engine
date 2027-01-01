// SPDX-License-Identifier: Apache-2.0
//! Which three parts make a writer, and which session settings name one.

use super::*;

fn parts(
    token: Option<u64>,
    scope: Option<&str>,
    request: Option<&str>,
) -> Result<Option<RunWriter>, KrishivError> {
    RunWriter::from_parts(
        token,
        scope.map(ToOwned::to_owned),
        request.map(ToOwned::to_owned),
    )
}

#[test]
fn all_three_parts_or_none() {
    assert_eq!(parts(None, None, None).unwrap(), None);
    let writer = parts(Some(2), Some("p"), Some("r")).unwrap().unwrap();
    assert_eq!(
        (writer.token, &*writer.scope, &*writer.request_id),
        (2, "p", "r")
    );
}

#[test]
fn some_of_the_parts_are_refused_and_the_missing_ones_named() {
    let (token, scope, request) = (
        STREAM_WRITER_TOKEN.key,
        STREAM_WRITER_SCOPE.key,
        PIPELINES_REQUEST_ID.key,
    );
    for (given, missing) in [
        (parts(Some(1), None, None), vec![scope, request]),
        (parts(None, Some("p"), None), vec![token, request]),
        (parts(None, None, Some("r")), vec![token, scope]),
        (parts(None, Some("p"), Some("r")), vec![token]),
        (parts(Some(0), Some("p"), Some("r")), vec![token]),
        (parts(Some(1), Some(" "), Some("r")), vec![scope]),
        (parts(Some(1), Some("p"), Some("")), vec![request]),
    ] {
        let error = given.unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_PIPELINE_WRITER_INVALID.INCOMPLETE"
        );
        let missing: Vec<String> = missing.iter().map(|key| format!("`{key}`")).collect();
        let list = format!("Missing or empty: {}. Set ", missing.join(", "));
        assert!(error.to_string().contains(&list), "{list}: {error}");
    }
}

#[test]
fn a_token_that_no_signed_number_holds_is_refused() {
    let highest = i64::MAX.unsigned_abs();
    let writer = parts(Some(highest), Some("p"), Some("r")).unwrap();
    assert_eq!(writer.unwrap().token, highest);
    let error = parts(Some(highest + 1), Some("p"), Some("r")).unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PIPELINE_WRITER_INVALID.TOKEN_TOO_LARGE"
    );
}

#[test]
fn a_stored_writer_is_checked_like_a_given_one() {
    let read = |text: &str| serde_json::from_str::<RunWriter>(text);
    let writer = parts(Some(2), Some("p"), Some("r")).unwrap().unwrap();
    let text = serde_json::to_string(&writer).unwrap();
    assert_eq!(read(&text).unwrap(), writer);
    for text in [
        r#"{"token":0,"scope":"p","request_id":"r"}"#,
        r#"{"token":1,"scope":" ","request_id":"r"}"#,
        r#"{"token":1,"scope":"p","request_id":""}"#,
        r#"{"token":1,"scope":"p"}"#,
        r#"{"token":9223372036854775808,"scope":"p","request_id":"r"}"#,
    ] {
        assert!(read(text).is_err(), "{text}");
    }
}

#[test]
fn a_writer_emptied_after_it_was_made_is_refused() {
    let mut writer = parts(Some(2), Some("p"), Some("r")).unwrap().unwrap();
    writer.check_scope("p", "p").unwrap();
    writer.request_id.clear();
    let error = writer.check_scope("p", "p").unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PIPELINE_WRITER_INVALID.INCOMPLETE"
    );
}

#[test]
fn a_session_names_a_writer_in_its_settings() {
    let session = Session::new().unwrap();
    assert_eq!(RunWriter::of_session(&session).unwrap(), None);
    let conf = session.conf();
    conf.set(STREAM_WRITER_TOKEN.key, "7").unwrap();
    assert!(RunWriter::of_session(&session).is_err());
    conf.set(STREAM_WRITER_SCOPE.key, "p").unwrap();
    conf.set(PIPELINES_REQUEST_ID.key, "r").unwrap();
    assert_eq!(
        RunWriter::of_session(&session).unwrap(),
        parts(Some(7), Some("p"), Some("r")).unwrap()
    );
}

#[test]
fn the_parts_come_from_one_state_of_the_settings() {
    const LAST: u64 = 3_000;
    let session = Session::new().unwrap();
    let conf = session.conf();
    conf.set(STREAM_WRITER_SCOPE.key, "p").unwrap();
    conf.set(STREAM_WRITER_TOKEN.key, "1").unwrap();
    conf.set(PIPELINES_REQUEST_ID.key, "1").unwrap();
    std::thread::scope(|threads| {
        // The token always changes first, so no state has a request id above its token.
        threads.spawn(|| {
            for n in 2..=LAST {
                conf.set(STREAM_WRITER_TOKEN.key, &n.to_string()).unwrap();
                conf.set(PIPELINES_REQUEST_ID.key, &n.to_string()).unwrap();
            }
        });
        loop {
            let writer = RunWriter::of_session(&session).unwrap().unwrap();
            let request: u64 = writer.request_id.parse().unwrap();
            assert!(request <= writer.token, "{writer:?}");
            if request == LAST {
                break;
            }
        }
    });
}

#[test]
fn the_scope_is_the_pipelines_id() {
    let writer = parts(Some(1), Some("p"), Some("r")).unwrap().unwrap();
    writer.check_scope("p", "shown").unwrap();
    let error = writer.check_scope("q", "shown").unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_MISMATCH"
    );
    assert!(error.to_string().contains("shown"), "{error}");
    assert!(!error.to_string().contains("`q`"), "{error}");
}

#[test]
fn a_new_pipeline_takes_a_free_uuid_in_lower_case_only() {
    const ID: &str = "0b9f1c52-7d3e-4a86-9c11-5e2f60718293";
    let of = |scope: &str| parts(Some(1), Some(scope), Some("r")).unwrap().unwrap();
    assert_eq!(of(ID).new_id(false, "p").unwrap(), ID);
    let upper = ID.to_uppercase();
    let plain = ID.replace('-', "");
    let braces = format!("{{{ID}}}");
    let moved = "0b9f1c5-27d3e-4a86-9c11-5e2f60718293";
    let not_hex = ID.replace('f', "g");
    let scopes = ["p", &upper, &plain, &braces, moved, &not_hex];
    let refused = scopes.iter().map(|scope| of(scope).new_id(false, "p"));
    for refused in refused.chain([of(ID).new_id(true, "p")]) {
        assert_eq!(
            refused.unwrap_err().error_class().name(),
            "KRISHIV_PIPELINE_WRITER_INVALID.SCOPE_NOT_USABLE"
        );
    }
}
