// SPDX-License-Identifier: Apache-2.0
//! The simulation runner finds lost and doubled rows, and right clusters
//! pass it. `cargo xtask sim` runs many more seeds.

use krishiv_sim::messages::{Effect, Kind, MessageRule};
use krishiv_sim::runner::{Case, Faults, Outcome, Query, is_repeatable, run};

/// A grouped query that reads partitions between two workers.
fn case(broken: Option<Effect>, messages: Vec<MessageRule>) -> Case {
    Case {
        scenario: "tpch".to_owned(),
        seed: 3,
        workers: 2,
        partitions: 4,
        slots: 2,
        split_bytes: 256 << 10,
        conf: vec![("spark.sql.ansi.enabled".to_owned(), "true".to_owned())],
        queries: vec![Query {
            name: "groups".to_owned(),
            sql: "SELECT l_orderkey, count(*) AS n, sum(l_quantity) AS q FROM lineitem \
                  GROUP BY l_orderkey"
                .to_owned(),
            ..Query::default()
        }],
        jobs: 1,
        faults: Some(Faults {
            messages,
            until_ms: 60_000,
            ..Faults::default()
        }),
        broken,
    }
}

fn check_of(outcome: &Outcome) -> Option<(&str, &str)> {
    let failure = outcome.report.failure.as_ref()?;
    Some((&failure.check, &failure.message))
}

#[test]
fn a_partition_batch_lost_or_doubled_on_the_way_is_found() {
    for broken in [Effect::SkipFrame, Effect::RepeatFrame] {
        let outcome = run(case(Some(broken), Vec::new())).unwrap();
        let (check, message) = check_of(&outcome).unwrap();
        assert_eq!(check, "rows", "{broken:?}: {message}");
        let named = |name: &str| outcome.files.iter().any(|(n, _)| n == name);
        for file in [
            "case.json",
            "expected.txt",
            "actual.txt",
            "faults-messages.txt",
        ] {
            assert!(named(file), "{broken:?}: no {file}");
        }
        // The failure comes back from its case file.
        let (_, json) = outcome
            .files
            .iter()
            .find(|(n, _)| n == "case.json")
            .unwrap();
        let again = run(serde_json::from_str(json).unwrap()).unwrap();
        assert_eq!(check_of(&again).unwrap().0, "rows");
        if is_repeatable() {
            assert_eq!(again.report.digest, outcome.report.digest);
        }
    }
}

#[test]
fn repeated_and_late_messages_change_no_row_and_a_lost_one_is_an_allowed_error() {
    let rule = |kind, from, effect| MessageRule {
        kind,
        from,
        to: from + 2,
        effect,
    };
    let harmless = vec![
        rule(Kind::Run, 0, Effect::Twice(5)),
        rule(Kind::Fetch, 1, Effect::Twice(0)),
        rule(Kind::Fetch, 3, Effect::HoldAnswer(500)),
    ];
    let report = run(case(None, harmless)).unwrap().report;
    assert!(report.ok, "{report:?}");
    assert_eq!(report.errors, 0, "{report:?}");
    assert!(report.applied > 0, "{report:?}");

    let lost = vec![rule(Kind::Run, 0, Effect::LoseAnswer)];
    let report = run(case(None, lost)).unwrap().report;
    assert!(report.ok && report.errors > 0, "{report:?}");
}

#[test]
fn drawn_seeds_pass() {
    for (scenario, seed) in [("tpch", 1), ("generated", 1), ("generated", 2)] {
        let outcome = run(Case::draw(scenario, seed).unwrap()).unwrap();
        assert!(outcome.report.ok, "{:?}", outcome.report);
        assert!(!outcome.report.faults.is_empty());
    }
}

/// The tasks of a stage must not give two rows one id or one random value.
#[test]
#[ignore = "the engine numbers each task's partitions from 0, so tasks repeat ids and random values"]
fn ids_and_random_values_differ_between_tasks() {
    let wrong: Vec<String> = ["monotonically_increasing_id()", "uuid()", "rand(7)"]
        .into_iter()
        .filter_map(|value| {
            let mut case = case(None, Vec::new());
            case.faults = None;
            case.queries[0].sql = format!(
                "SELECT count(*) AS n, count(DISTINCT u) AS d FROM (SELECT {value} AS u FROM \
                 (SELECT l_orderkey FROM lineitem DISTRIBUTE BY l_orderkey) a) b"
            );
            let outcome = run(case).unwrap();
            check_of(&outcome).map(|(_, message)| format!("{value}: {message}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{wrong:#?}");
}
