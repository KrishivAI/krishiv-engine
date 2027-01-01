// SPDX-License-Identifier: Apache-2.0
//! Tests of the parts of the `PostgreSQL` stream sink that need no server.

use super::*;

fn id(n: u8) -> WriterId {
    WriterId([n; 16])
}

fn text(n: u8, generation: u32) -> String {
    writer_text(id(n), generation).unwrap()
}

fn plain(options: &[(&str, &str)]) -> BTreeMap<String, OptionValue> {
    options
        .iter()
        .map(|(name, value)| ((*name).to_owned(), OptionValue::Plain((*value).to_owned())))
        .collect()
}

#[test]
fn a_run_follows_itself_and_the_runs_before_it() {
    let runs = Runs::new(id(3), 2, &BTreeSet::from([id(1), id(2)]));
    assert!(runs.follows(&text(1, 0)));
    assert!(runs.follows(&text(2, 1)));
    assert!(runs.follows(&text(3, 2)));
}

#[test]
fn a_replaced_run_does_not_follow_the_newer_one() {
    let runs = Runs::new(id(1), 0, &BTreeSet::new());
    assert!(!runs.follows(&text(2, 1)));
}

/// The folder was copied after generation 0; the original ran on as writer 2, the copy starts as writer 3.
#[test]
fn a_copied_folder_does_not_follow_the_originals_later_runs() {
    let copy = Runs::new(id(3), 1, &BTreeSet::from([id(1)]));
    assert!(copy.follows(&text(1, 0)));
    assert!(!copy.follows(&text(2, 1)));
}

#[test]
fn a_generation_above_the_runs_own_is_not_followed() {
    let runs = Runs::new(id(3), 2, &BTreeSet::from([id(1)]));
    assert!(!runs.follows(&text(3, 3)));
    assert!(!runs.follows(&text(1, 2)));
}

#[test]
fn a_text_that_is_no_writer_is_not_followed() {
    let runs = Runs::new(id(1), 1, &BTreeSet::new());
    let own = text(1, 1);
    for other in [
        "",
        "v1:",
        "v2:x/0/0",
        own.trim_start_matches("v1:"),
        &format!("{own}/0"),
    ] {
        assert!(!runs.follows(other), "{other}");
    }
    let elsewhere = SinkWriter::new(Some(&id(1).hex()), 7, 1).unwrap().to_text();
    assert!(!runs.follows(&elsewhere));
}

#[test]
fn the_querys_own_delivery_option_is_not_the_sinks() {
    let options = plain(&[
        ("url", "jdbc:postgresql://db/app"),
        ("dbtable", "t"),
        ("Krishiv.Delivery", "exactly_once"),
    ]);
    parse(&options).unwrap();
}

#[test]
fn a_refused_option_does_not_show_the_password() {
    let options = plain(&[
        ("url", "jdbc:postgresql://db/app?password=hunter2"),
        ("dbtable", "t"),
        ("password", "hunter2"),
        ("noSuchOption", "hunter2"),
    ]);
    let error = parse(&options).unwrap_err();
    let told = format!("{error} {error:?}");
    assert!(!told.contains("hunter2"), "{told}");
    assert!(told.contains("noSuchOption"), "{told}");
}
