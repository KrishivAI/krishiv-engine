// SPDX-License-Identifier: Apache-2.0
//! `replace` and `translate` against Spark 4.2.1 (`tests/scripts/gen_icu_search_goldens.py`).

use arrow_array::StringArray;

use super::*;

/// The rows of the golden file.
const GOLDENS: &str = include_str!("../../../../../tests/fixtures/spark-4.2.1/icu-search.jsonl");

fn run(function: &str, collation: &str, args: [&str; 3]) -> String {
    let id = Collation::parse(collation).expect("a collation").id();
    let id = i32::try_from(id).expect("an id");
    let [s, a, b] = args.map(|v| StringArray::from(vec![v]));
    let (s, a, b) = (
        StrOperand::Array(&s),
        StrOperand::Array(&a),
        StrOperand::Array(&b),
    );
    let out = match function {
        "replace" => replace_icu(Operand::Scalar(Some(id)), s, a, b),
        _ => translate_icu(Operand::Scalar(Some(id)), s, a, b),
    };
    out.expect("a value").value(0).to_owned()
}

/// The rows of the full file that differ from Spark, all in accent-insensitive collations.
fn known_miss(collation: &str, s: &str) -> bool {
    match collation {
        // ICU4X does not know these languages' own letters; the analyzer refuses them.
        "kl_CI_AI" | "lkt_CI_AI" | "ln_CI_AI" | "se_CI_AI" | "smn_CI_AI" | "yi_CI_AI" => true,
        // `aa` with two accents before U+00AD.
        "da_CI_AI" => s.contains("A\u{1ea9}\u{ad}"),
        // To ICU4J a horned `o` with a separate circumflex is the letter `ô`, to ICU4X it is `ơ`.
        "vi_CI_AI" => ["\u{1a0}\u{302}", "\u{1a1}\u{302}", "\u{1ee3}\u{302}"]
            .iter()
            .any(|o| s.contains(o)),
        _ => false,
    }
}

#[test]
fn every_spark_answer_is_the_same() {
    let mut wrong = Vec::new();
    let mut rows = 0_usize;
    // Every row of the generator, when a file of them is named (`--all`).
    let all = std::env::var("KRISHIV_ICU_SEARCH_GOLDENS")
        .ok()
        .map(|path| std::fs::read_to_string(path).expect("the named goldens"));
    for line in all.as_deref().unwrap_or(GOLDENS).lines() {
        let [function, collation, s, a, b, want]: [String; 6] =
            serde_json::from_str(line).expect("a golden row");
        if known_miss(&collation, &s) {
            continue;
        }
        rows = rows.saturating_add(1);
        let got = run(&function, &collation, [&s, &a, &b]);
        if got != want {
            wrong.push(format!("{line}: got {}", got.escape_unicode()));
        }
    }
    assert!(rows > 4_000, "{rows}");
    assert!(
        wrong.is_empty(),
        "{} of {rows}:\n{}",
        wrong.len(),
        wrong
            .iter()
            .take(40)
            .cloned()
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn ascii_text_takes_the_short_way_unless_the_locale_joins_letters() {
    for (collation, short) in [("UNICODE_CI", true), ("tr_CI", true), ("cs_CI", false)] {
        let id = Collation::parse(collation).expect("a collation").id();
        let s = searcher(i32::try_from(id).expect("an id")).expect("a searcher");
        assert_eq!(s.classes("a b").is_some(), short, "{collation}");
        assert!(s.classes("a\u{7f}").is_none(), "{collation}");
    }
    assert_eq!(
        run("translate", "UNICODE_CI", ["AaBbCc", "abc", "12"]),
        "1122"
    );
    // Of two equal characters Java's hash map order decides.
    assert_eq!(run("translate", "UNICODE_CI_AI", ["ä", "äA", "xy"]), "y");
    assert_eq!(run("translate", "UNICODE_CI", ["aAbB", "aA", "12"]), "11bB");
    assert_eq!(run("translate", "tr_CI", ["iI", "i", "x"]), "xI");
    assert_eq!(run("replace", "cs_CI", ["ahch", "h", "x"]), "axch");
}
