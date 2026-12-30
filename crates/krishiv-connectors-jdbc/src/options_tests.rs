// SPDX-License-Identifier: Apache-2.0
//! [`Options::parse`] against what Spark's `JDBCOptions` gave (`testdata/options_recorded.tsv`).

use std::collections::BTreeMap;

use super::*;

fn unescape(text: &str) -> String {
    text.replace("\\n", "\n").replace("\\t", "\t")
}

/// The outcome in the fixture's words.
fn outcome(given: &[(String, String)], release: Release) -> String {
    let pairs = given.iter().map(|(k, v)| (k.as_str(), v.as_str()));
    let o = match Options::parse(pairs, release) {
        // Krishiv's refusal comes after every check of Spark's.
        Err(OptionError::Unsupported("refreshKrb5Config")) => return "table:t".to_owned(),
        Err(error) => return format!("!{error}"),
        Ok(o) => o,
    };
    let mut fields = vec![match &o.source {
        Source::Table(t) => format!("table:{t}"),
        Source::Query(q) => format!("query:{q}"),
    }];
    fields.extend(o.num_partitions.map(|n| format!("numPartitions={n}")));
    for (name, value) in [
        ("queryTimeout", o.query_timeout),
        ("fetchSize", o.fetch_size),
    ] {
        fields.extend((value != 0).then(|| format!("{name}={value}")));
    }
    fields.extend((!o.push_down_predicate).then(|| "pushDownPredicate=false".to_owned()));
    fields.extend(
        o.prefer_timestamp_ntz
            .then(|| "preferTimestampNTZ=true".to_owned()),
    );
    fields.extend(
        o.prefer_timestamp_nanos
            .then(|| "preferTimestampNanos=true".to_owned()),
    );
    for (name, value) in [("prepareQuery", &o.prepare_query), ("hint", &o.hint)] {
        fields.extend((!value.is_empty()).then(|| format!("{name}={value}")));
    }
    fields.extend(
        o.partition_column
            .map(|p| format!("by={},{},{}", p.name, p.lower, p.upper)),
    );
    fields.join("¦")
}

#[test]
fn matches_spark_on_every_recorded_case() {
    let mut cases: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
    for line in include_str!("testdata/options_recorded.tsv")
        .lines()
        .filter(|l| !l.starts_with('#'))
    {
        let mut parts = line.split('\t');
        let (version, options, expected) = (parts.next(), parts.next(), parts.next());
        cases
            .entry(options.expect("options"))
            .or_default()
            .insert(version.expect("version"), expected.expect("outcome"));
    }
    let releases = [
        ("4.0", Release::V4_0),
        ("4.1", Release::V4_1),
        ("4.2", Release::V4_2),
        ("4.3", Release::V4_3),
    ];
    let mut wrong = Vec::new();
    for (options, expected) in &cases {
        let given: Vec<(String, String)> = options
            .split('¦')
            .map(|option| option.split_once('=').expect("name=value"))
            .map(|(k, v)| (k.to_owned(), unescape(v)))
            .collect();
        for (version, release) in releases {
            let expected = unescape(expected.get(version).unwrap_or_else(|| &expected["4.2"]));
            let got = outcome(&given, release);
            if got != expected {
                wrong.push(format!("{version} {options}: {got:?}, Spark {expected:?}"));
            }
        }
    }
    assert!(cases.len() > 300, "{} cases", cases.len());
    assert!(
        wrong.is_empty(),
        "{} differ:\n{}",
        wrong.len(),
        wrong
            .iter()
            .take(25)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

fn refused(extra: &[(&str, &str)]) -> Option<OptionError> {
    let base = [("url", "jdbc:postgresql://h/d"), ("dbtable", "t")];
    Options::parse(base.iter().chain(extra).copied(), Release::V4_2).err()
}

#[test]
fn refuses_kerberos_and_providers_after_sparks_checks() {
    for name in ["keytab", "principal", "connectionProvider", "customSchema"] {
        assert_eq!(
            refused(&[(name, "x")]),
            Some(OptionError::Unsupported(name))
        );
    }
    assert_eq!(
        refused(&[("refreshKrb5Config", "true")]),
        Some(OptionError::Unsupported("refreshKrb5Config"))
    );
    assert_eq!(refused(&[("refreshKrb5Config", "false")]), None);
    assert_eq!(
        refused(&[("keytab", "x"), ("fetchsize", "y")]),
        Some(OptionError::Input("y".to_owned()))
    );
}

#[test]
fn the_last_of_two_spellings_wins() {
    let o = Options::parse(
        [
            ("url", "jdbc:postgresql://h/d"),
            ("dbtable", "t"),
            ("DBTABLE", "u"),
        ],
        Release::V4_2,
    );
    assert!(matches!(o.map(|o| o.source), Ok(Source::Table(t)) if t == "u"));
}

/// Every named driver takes its own database's URL and refuses another's, as `DriverManager` would.
#[test]
fn a_named_driver_takes_only_its_own_urls() {
    let parse = |url: &str, driver: &str| {
        Options::parse(
            [("url", url), ("dbtable", "t"), ("driver", driver)],
            Release::V4_2,
        )
        .err()
    };
    let urls = [
        ("jdbc:postgresql://h/d", Database::PostgreSql),
        ("jdbc:mysql://h/d", Database::MySql),
        ("jdbc:sqlserver://h", Database::SqlServer),
        ("jdbc:oracle:thin:@//h/d", Database::Oracle),
    ];
    for (class, database) in DRIVERS {
        for (url, served) in urls {
            let wanted = (served != database).then_some(url::UrlError::NotAccepted.into());
            assert_eq!(parse(url, class), wanted, "{class} {url}");
        }
    }
    assert_eq!(
        parse("jdbc:mysql://h/d", "org.h2.Driver"),
        Some(OptionError::Driver("org.h2.Driver".to_owned()))
    );
}
