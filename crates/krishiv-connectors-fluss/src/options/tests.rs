// SPDX-License-Identifier: Apache-2.0
//! The options of reads and writes, and the errors for those that are not valid.

use super::*;

fn all(more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let base = [("bootstrapServers", "a:9123, b:9124"), ("table", "db.t")];
    let all = base
        .iter()
        .chain(more)
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()));
    // An empty value takes the option away.
    let mut all: BTreeMap<_, _> = all.collect();
    all.retain(|_, v| !v.is_empty());
    all
}

fn stream(more: &[(&str, &str)]) -> Result<FlussOptions> {
    FlussOptions::parse(&all(more))
}

#[test]
fn defaults() {
    let options = stream(&[]).unwrap();
    assert_eq!(options.connection.servers.len(), 2);
    assert!(
        options.connection.tls.is_some(),
        "TLS is on unless it is turned off"
    );
    assert!(matches!(options.connection.login, Login::Nobody));
    assert_eq!(options.connection.timeout.as_secs(), 30);
    assert_eq!(options.table.database_name, "db");
    assert_eq!(options.table.table_name, "t");
    assert_eq!(options.starting, Starting::All(Start::Latest));
    assert!(options.fail_on_data_loss);
    assert_eq!(options.max_offsets_per_trigger, None);

    let (options, ending) = FlussOptions::parse_batch(&all(&[])).unwrap();
    assert_eq!(options.starting, Starting::All(Start::Earliest));
    assert_eq!(ending, Starting::All(Start::Latest));
}

#[test]
fn starts() {
    let splits = |list: &[(&str, Start)]| {
        Starting::Splits(
            list.iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
        )
    };
    for (key, value, expected) in [
        (
            "startingOffsets",
            "earliest",
            Starting::All(Start::Earliest),
        ),
        ("startingoffsets", "latest", Starting::All(Start::Latest)),
        ("startingTimestamp", "17", Starting::All(Start::Time(17))),
        (
            "startingOffsets",
            r#"{"0":"5","p$q/1":"latest"}"#,
            splits(&[("0", Start::At(5)), ("p$q/1", Start::Latest)]),
        ),
    ] {
        assert_eq!(
            stream(&[(key, value)]).unwrap().starting,
            expected,
            "{value}"
        );
    }
}

#[test]
fn options_that_are_not_valid_are_refused() {
    let object = "or a JSON object of buckets, each with";
    for (options, part) in [
        (vec![("bootstrapServers", "")], "it is required"),
        (vec![("table", "")], "it is required"),
        (vec![("bootstrapServers", "a")], "it must be `host:port`"),
        (
            vec![("endingOffsets", "latest")],
            "it is for a batch read only",
        ),
        (vec![("topic", "x")], "there is no such option for reading"),
        (vec![("TABLE", "db.u")], "option names ignore case"),
        (
            vec![("tls", "false"), ("tlsCaCertificate", "x")],
            "`tls` is `false`",
        ),
        (vec![("tlsClientKey", "x")], "`tlsClientKey` needs it"),
        (
            vec![("tlsClientCertificate", "x")],
            "`tlsClientCertificate` needs it",
        ),
        (vec![("username", "u")], "`username` needs it"),
        (vec![("password", "p")], "`password` needs it"),
        (
            vec![("startingOffsets", "latest"), ("startingTimestamp", "1")],
            "`startingOffsets` is set too; set one of them",
        ),
        (
            vec![("startingTimestamp", "now")],
            "it must be milliseconds since 1970",
        ),
        (vec![("startingOffsets", "newest")], object),
        (vec![("startingOffsets", "{}")], object),
        (vec![("startingOffsets", r#"{"0":5}"#)], object),
        (vec![("startingOffsets", r#"{"0":"-1"}"#)], object),
        (
            vec![("failOnDataLoss", "maybe")],
            "it must be `true` or `false`",
        ),
        (
            vec![("maxOffsetsPerTrigger", "0")],
            "it must be a whole number above 0",
        ),
        (
            vec![("requestTimeoutMs", "86400001")],
            "it must be at most 86400000 (one day)",
        ),
    ] {
        let error = stream(&options).unwrap_err().to_string();
        assert!(error.contains(part), "{options:?}: {error}");
    }
    let error = FlussOptions::parse_batch(&all(&[("maxOffsetsPerTrigger", "1")])).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("it is for a streaming read only"),
        "{error}"
    );
}

#[test]
fn a_sink_takes_only_the_table() {
    let options = SinkOptions::parse(&all(&[("tls", "false")])).unwrap();
    assert_eq!(options.table.table_name, "t");
    let error = SinkOptions::parse(&all(&[("startingOffsets", "latest")])).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("there is no such option for writing"),
        "{error}"
    );
}

#[test]
fn secrets_are_not_shown() {
    let login = [("username", "u"), ("password", "hunter2")];
    let shown = format!("{:?}", stream(&login).unwrap());
    assert!(!shown.contains("hunter2"), "{shown}");
    // Nor is the value of an option that does not exist: it can be a misspelled secret.
    let error = stream(&[("passphrase", "hunter2")])
        .unwrap_err()
        .to_string();
    assert!(!error.contains("hunter2"), "{error}");
}
