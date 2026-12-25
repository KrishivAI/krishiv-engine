// SPDX-License-Identifier: Apache-2.0
//! `CREATE TEMPORARY FUNCTION ... LANGUAGE` with a language this build cannot run. The functions
//! themselves are tested in `wasm_functions.rs` (feature `extensions-wasm`).
#![expect(clippy::unwrap_used, reason = "tests")]

use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;

/// The message of the refusal of a function in `language`.
#[track_caller]
fn refused(language: &str) -> String {
    let s = Session::new().unwrap();
    let text = format!(
        "CREATE TEMPORARY FUNCTION f(x INT) RETURNS INT LANGUAGE {language} AS $$AGFzbQ==$$"
    );
    let e = block_on(async { s.sql(&text).await }).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    e.to_string()
}

#[test]
fn an_unknown_language_is_refused_by_name() {
    assert!(refused("COBOL").contains("LANGUAGE COBOL"));
}

#[cfg(not(feature = "extensions-wasm"))]
#[test]
fn a_build_without_the_feature_names_it() {
    assert!(refused("WASM").contains("extensions-wasm"));
}

#[cfg(not(feature = "extensions-js"))]
#[test]
fn a_build_without_javascript_names_its_feature() {
    for language in ["JAVASCRIPT", "typescript"] {
        let e = refused(language);
        assert!(e.contains("extensions-js"), "{e}");
    }
}
