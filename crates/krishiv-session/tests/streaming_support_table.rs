// SPDX-License-Identifier: Apache-2.0
//! `docs/reference/streaming/support.md` against the Spark defaults table, the vendored error
//! conditions, the config registry and the crate sources.
#![allow(
    missing_docs,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use krishiv_common::config::Config;

const PAGE: &str = include_str!("../../../docs/reference/streaming/support.md");
const DEFAULTS: &str = include_str!("../../krishiv-common/src/config/spark_defaults_table.rs");
const VENDORED: [&str; 2] = [
    include_str!("../../krishiv-common/vendored/spark-error-conditions.json"),
    include_str!("../../krishiv-common/vendored/spark-error-conditions-4.2.1.json"),
];

/// The table rows under `heading`: first cell (without backticks) and the other cells.
fn rows(heading: &str) -> BTreeMap<String, Vec<String>> {
    let section = PAGE.split(&format!("\n## {heading}\n")).nth(1).unwrap();
    let section = section.split("\n## ").next().unwrap();
    let mut out = BTreeMap::new();
    for line in section.lines().filter(|l| l.starts_with("| `")) {
        let mut cells = line.trim_matches('|').split('|').map(str::trim);
        let name = cells.next().unwrap().trim_matches('`').to_owned();
        let rest = cells.map(str::to_owned).collect();
        assert!(
            out.insert(name.clone(), rest).is_none(),
            "{name} is listed twice"
        );
    }
    out
}

#[test]
fn every_streaming_setting_is_listed_and_behaves_as_listed() {
    let settings = rows("Settings");
    let in_spark: BTreeSet<&str> = DEFAULTS
        .split('"')
        .filter(|s| s.starts_with("spark.sql.streaming."))
        .collect();
    for key in in_spark {
        assert!(settings.contains_key(key), "{key} is not listed");
    }
    let session = krishiv_session::Session::builder().build().unwrap();
    for (key, cells) in &settings {
        let value = "1";
        match cells.last().unwrap().as_str() {
            "honoured" => {
                let warning = Config::new().set(key, value);
                assert!(!matches!(warning, Ok(Some(_))), "{key} warns: {warning:?}");
            }
            "no effect" => {
                let warning = Config::new().set(key, value);
                assert!(matches!(warning, Ok(Some(_))), "{key}: {warning:?}");
            }
            // What a start does with `true` is in `streaming_refusals.rs`.
            "`true` refused" => {
                let warning = Config::new().set(key, "true");
                assert!(matches!(warning, Ok(Some(_))), "{key}: {warning:?}");
                assert!(
                    key.contains(".queryEvolution."),
                    "{key} is not refused at a start"
                );
            }
            "refused" => {
                let error = session.conf().set(key, value).expect_err(key);
                assert!(
                    error.to_string().contains("CANNOT_MODIFY_STATIC_CONFIG"),
                    "{key}: {error}"
                );
            }
            other => panic!("{key}: unknown result {other}"),
        }
    }
}

/// Spark's streaming conditions, each with its subclasses left in the name (`A.B`).
fn vendored_conditions() -> (BTreeSet<String>, BTreeMap<String, BTreeSet<String>>) {
    let mut names = BTreeSet::new();
    let mut classes: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for file in VENDORED {
        let json: serde_json::Value = serde_json::from_str(file).unwrap();
        for (class, body) in json.as_object().unwrap() {
            let subs = classes.entry(class.clone()).or_default();
            match body.get("subClass").and_then(|s| s.as_object()) {
                Some(map) => {
                    for sub in map.keys() {
                        subs.insert(sub.clone());
                        names.insert(format!("{class}.{sub}"));
                    }
                }
                None => {
                    names.insert(class.clone());
                }
            }
        }
    }
    (names, classes)
}

fn is_streaming(name: &str) -> bool {
    let words = [
        "STREAM",
        "STATE_STORE",
        "STDS",
        "STATEFUL",
        "TRANSFORM_WITH_STATE",
        "WATERMARK",
        "CHECKPOINT",
    ];
    !name.starts_with("CHECKPOINT_RDD") && words.iter().any(|w| name.contains(w))
}

fn camel(name: &str) -> String {
    name.split(['_', '.'])
        .map(|word| {
            let lower = word.to_ascii_lowercase();
            let mut chars = lower.chars();
            chars
                .next()
                .map(|c| c.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// Every identifier in the non-test, non-generated sources of the crates, comments left out.
fn source_words(dir: &Path, in_src: bool, words: &mut BTreeSet<String>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path: PathBuf = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if name.contains("test") || name.contains("generated") || name == "target" {
            continue;
        }
        if path.is_dir() {
            source_words(&path, in_src || name == "src", words);
        } else if in_src && name.ends_with(".rs") {
            let text = std::fs::read_to_string(&path).unwrap();
            words.extend(
                text.lines()
                    .filter(|line| !line.trim_start().starts_with("//"))
                    .flat_map(|line| line.split(|c: char| !c.is_ascii_alphanumeric() && c != '_'))
                    .filter(|w| w.starts_with(|c: char| c.is_ascii_uppercase()))
                    .map(str::to_owned),
            );
        }
    }
}

#[test]
fn every_streaming_condition_is_listed_and_raised_ones_are_in_the_sources() {
    let conditions = rows("Error conditions");
    let (vendored, classes) = vendored_conditions();
    for name in vendored.iter().filter(|n| is_streaming(n)) {
        assert!(conditions.contains_key(name), "{name} is not listed");
    }
    let mut words = BTreeSet::new();
    source_words(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join(".."),
        false,
        &mut words,
    );
    for (name, cells) in &conditions {
        assert!(vendored.contains(name), "{name} is not a Spark condition");
        let mut wanted = vec![camel(name)];
        if !name.contains('.') {
            wanted.push(name.clone());
            wanted.extend(
                classes[name]
                    .iter()
                    .map(|sub| camel(&format!("{name}_{sub}"))),
            );
        }
        let found = wanted.iter().any(|w| words.contains(w));
        let listed = cells[1].as_str();
        assert!(
            ["raised", "never raised", "not applicable"].contains(&listed),
            "{name}: {listed}"
        );
        assert_eq!(found, listed == "raised", "{name} is listed as {listed}");
        assert_eq!(
            listed == "not applicable",
            !cells[2].is_empty(),
            "{name}: reason"
        );
    }
}
