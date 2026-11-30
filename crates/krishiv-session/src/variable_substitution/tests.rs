// SPDX-License-Identifier: Apache-2.0
//! The matcher against the Spark 3.5.7 to 4.3.0 runs (`SELECT '<text>'` after `spark.conf.set` of the keys below).

use super::*;

/// The configuration of the Spark runs: unset keys read as the empty string.
fn conf(k: &str) -> Option<String> {
    let v = match k {
        "x" => "v",
        "n" => "${x}w",
        "loop" => "${loop}",
        "ca" => "${cb}",
        "cb" => "${ca}",
        "pre:z" => "pz",
        "hivevar:hv" => "hvval",
        _ => "",
    };
    Some(v.to_owned())
}

fn default(k: &str) -> Option<String> {
    (k == "spark.sql.shuffle.partitions").then(|| "200".to_owned())
}

fn run(text: &str) -> Result<String, KrishivError> {
    substitute(
        text,
        &Sources {
            conf: &conf,
            default: &default,
            environment: true,
        },
    )
    .map(Cow::into_owned)
}

fn ok(text: &str) -> String {
    match run(text) {
        Ok(s) => s,
        Err(e) => format!("error: {}", e.message()),
    }
}

#[test]
fn set_names_give_their_value_and_unset_ones_the_empty_string() {
    assert_eq!(
        ok("SELECT '${x}', '${nope}', '${n}'"),
        "SELECT 'v', '', 'vw'"
    );
    assert_eq!(
        ok("${hivevar:x}|${hiveconf:x}|${spark:x}|${sparkconf:x}"),
        "v|v|v|v"
    );
    // A prefix reads the bare name only: `hivevar:hv` is never looked up by either form.
    assert_eq!(ok("${hv}|${hivevar:hv}"), "|");
    assert_eq!(ok("${X}"), "");
    assert_eq!(ok("no references"), "no references");
}

#[test]
fn an_unknown_prefix_stays_as_written() {
    assert_eq!(
        ok("${pre:z}|${foo:x}|${a:b:c}"),
        "${pre:z}|${foo:x}|${a:b:c}"
    );
    assert_eq!(ok("${ENV:x}"), "${ENV:x}");
}

#[test]
fn names_are_the_shortest_non_whitespace_run_before_a_brace() {
    assert_eq!(ok("${}|${ x}|${x y}|$${x}|${x}}"), "${}|${ x}|${x y}|$v|v}");
    assert_eq!(ok("${x$y}"), "");
    assert_eq!(ok("${${x}}"), "}");
    // Separated by a space, as in the Spark run: without one, `}|${:x` would be the first one's name.
    assert_eq!(ok("${hivevar:} ${:x}"), " ");
    assert_eq!(ok("${hivevar:}|${:x}"), "");
    assert_eq!(ok("${x.y-z/w}"), "");
    assert_eq!(ok("${x"), "${x");
    assert_eq!(ok("${é}|${\u{3000}}"), "|");
    assert_eq!(ok("${x\t}|${\nx}"), "${x\t}|${\nx}");
}

#[test]
fn a_reference_met_again_inside_its_value_is_circular() {
    assert_eq!(
        ok("SELECT '${loop}'"),
        "error: requirement failed: Circular reference in ${loop}: loop"
    );
    assert_eq!(
        ok("${ca}"),
        "error: requirement failed: Circular reference in ${ca}: ca"
    );
    // The same reference twice side by side is no cycle.
    assert_eq!(ok("${n}${n}"), "vwvw");
}

#[test]
fn a_missing_environment_variable_takes_the_registered_default_or_stays() {
    assert_eq!(
        ok("${env:spark.sql.shuffle.partitions}|${system:spark.sql.shuffle.partitions}"),
        "200|200"
    );
    assert_eq!(ok("${env:NOPE_KRISHIV_X}"), "${env:NOPE_KRISHIV_X}");
    assert_eq!(ok("${env:x}"), "${env:x}");
}

#[test]
fn without_the_environment_env_and_system_stay_as_written() {
    // `PATH` is set in every test environment; the configuration still substitutes.
    let conf = |k: &str| Some(if k == "a" { "${env:PATH}" } else { "" }.to_owned());
    let sources = |environment| Sources {
        conf: &conf,
        default: &default,
        environment,
    };
    let text = "${env:PATH} ${system:PATH} ${a} ${env:spark.sql.shuffle.partitions}";
    assert_eq!(
        substitute(text, &sources(false)).ok().as_deref(),
        Some("${env:PATH} ${system:PATH} ${env:PATH} ${env:spark.sql.shuffle.partitions}")
    );
    let read = substitute(text, &sources(true)).unwrap_or_default();
    assert!(!read.contains("${env:PATH}"), "{read}");
}

#[test]
fn a_hidden_setting_stays_as_written() {
    let conf = |k: &str| (k != "secret").then(String::new);
    let sources = Sources {
        conf: &conf,
        default: &default,
        environment: true,
    };
    assert_eq!(
        substitute("${secret}|${hivevar:secret}|${other}", &sources)
            .ok()
            .as_deref(),
        Some("${secret}|${hivevar:secret}|")
    );
}
