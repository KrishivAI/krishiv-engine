// SPDX-License-Identifier: Apache-2.0
//! Tests for error classes: SQLSTATE and name lookup, sub-classes, message templates and parameters, and the generated docs.
use std::collections::BTreeSet;

use super::template;
use super::*;

#[test]
fn sqlstate_and_name_lookup() {
    assert_eq!(ErrorClass::DivideByZero.name(), "DIVIDE_BY_ZERO");
    assert_eq!(ErrorClass::DivideByZero.sql_state(), Some("22012"));
    assert_eq!(ErrorClass::ArithmeticOverflow.sql_state(), Some("22003"));
    assert_eq!(ErrorClass::CastInvalidInput.sql_state(), Some("22018"));
    assert_eq!(ErrorClass::TableOrViewNotFound.sql_state(), Some("42P01"));
    assert_eq!(ErrorClass::ParseSyntaxError.sql_state(), Some("42601"));
    assert_eq!(ErrorClass::InternalError.sql_state(), Some("XX000"));
    assert_eq!(
        ErrorClass::from_name("DIVIDE_BY_ZERO"),
        Some(ErrorClass::DivideByZero)
    );
    assert_eq!(ErrorClass::from_name("NO_SUCH_CLASS"), None);
}

#[test]
fn sub_classes_inherit_sqlstate_and_use_dotted_names() {
    let c = ErrorClass::UnresolvedColumnWithSuggestion;
    assert_eq!(c.name(), "UNRESOLVED_COLUMN.WITH_SUGGESTION");
    assert_eq!(c.sql_state(), Some("42703"));
    assert_eq!(
        ErrorClass::from_name("UNRESOLVED_COLUMN.WITHOUT_SUGGESTION"),
        Some(ErrorClass::UnresolvedColumnWithoutSuggestion)
    );
    // A class with sub-classes is only usable through a sub-class (as in Spark).
    assert_eq!(ErrorClass::from_name("UNRESOLVED_COLUMN"), None);
}

#[test]
fn renders_message_and_spark_display_format() {
    let e = KrishivError::from(DivideByZero {
        config: "\"spark.sql.ansi.enabled\"".to_owned(),
    });
    assert_eq!(e.error_class(), ErrorClass::DivideByZero);
    assert_eq!(e.sql_state(), Some("22012"));
    assert_eq!(
        e.message(),
        "Division by zero. Use `try_divide` to tolerate divisor being 0 and return NULL \
         instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error."
    );
    assert_eq!(
        e.to_string(),
        format!("[DIVIDE_BY_ZERO] {} SQLSTATE: 22012", e.message())
    );
}

#[test]
fn sub_class_template_is_main_plus_space_plus_sub() {
    let e = KrishivError::from(UnresolvedColumnWithSuggestion {
        object_name: "`x`".to_owned(),
        proposal: "`a`, `b`".to_owned(),
    });
    assert_eq!(
        e.message(),
        "A column, variable, or function parameter with name `x` cannot be resolved. \
         Did you mean one of the following? [`a`, `b`]."
    );
    let e = KrishivError::from(UnresolvedColumnWithoutSuggestion {
        object_name: "`x`".to_owned(),
    });
    // Spark joins with a space even when the sub-class message is empty.
    assert!(e.message().ends_with("cannot be resolved. "));
}

#[test]
fn multi_line_messages_join_with_newline() {
    let t = ErrorClass::TableOrViewNotFound.message_template();
    assert_eq!(t.lines().count(), 4);
    assert!(t.starts_with("The table or view <relationName> cannot be found."));
}

#[test]
fn extra_parameters_are_passed_but_not_rendered() {
    let e = KrishivError::from(CastOverflow {
        value: "128".to_owned(),
        source_type: "\"INT\"".to_owned(),
        target_type: "\"TINYINT\"".to_owned(),
    });
    let ansi = e
        .message_parameters()
        .iter()
        .find(|(k, _)| *k == "ansiConfig")
        .map(|(_, v)| v.as_str());
    assert_eq!(ansi, Some("\"spark.sql.ansi.enabled\""));
    assert!(!e.message().contains("spark.sql.ansi.enabled"));
    // A class without extra parameters passes only its template's.
    let e = KrishivError::from(DivideByZero {
        config: "\"spark.sql.ansi.enabled\"".to_owned(),
    });
    assert_eq!(e.message_parameters().len(), 1);
}

#[test]
fn message_parameters_use_spark_names_in_template_order() {
    let e = KrishivError::from(CastInvalidInput {
        expression: "'abc'".to_owned(),
        source_type: "\"STRING\"".to_owned(),
        target_type: "\"INT\"".to_owned(),
    });
    let names: Vec<&str> = e.message_parameters().iter().map(|(k, _)| *k).collect();
    // Spark passes `ansiConfig` too (QueryExecutionErrors), after the template's parameters.
    assert_eq!(
        names,
        ["expression", "sourceType", "targetType", "ansiConfig"]
    );
    assert_eq!(
        ErrorClass::CastInvalidInput.parameters(),
        ["expression", "sourceType", "targetType"]
    );
}

#[test]
fn parameter_values_are_not_resubstituted() {
    let e = KrishivError::from(ParseSyntaxError {
        error: "'<hint>'".to_owned(),
        hint: "".to_owned(),
    });
    assert_eq!(e.message(), "Syntax error at or near '<hint>'.");
}

#[test]
fn krishiv_specific_classes_are_prefixed() {
    let e = KrishivError::from(KrishivUnsupportedFeature {
        feature: "RDD API".to_owned(),
    });
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert_eq!(e.sql_state(), Some("0A000"));
}

/// Test-time guard on the registry: declared parameters are exactly the
/// placeholders of each template, and every class renders completely.
#[test]
fn registry_is_consistent() {
    let mut names = BTreeSet::new();
    for &c in ErrorClass::ALL {
        assert!(names.insert(c.name()), "duplicate class {}", c.name());
        assert_eq!(ErrorClass::from_name(c.name()), Some(c));
        if let Some(s) = c.sql_state() {
            assert!(
                s.len() == 5
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()),
                "bad SQLSTATE {s} for {}",
                c.name()
            );
        } else {
            assert!(
                !c.name().starts_with("KRISHIV_"),
                "Krishiv class {} needs a SQLSTATE",
                c.name()
            );
        }
        assert_eq!(
            c.parameters(),
            template::placeholders(c.message_template()).as_slice(),
            "parameters out of sync for {}",
            c.name()
        );
        let params = c
            .parameters()
            .iter()
            .map(|p| (*p, format!("v_{p}")))
            .collect();
        let e = KrishivError::from_parts(c, params);
        assert!(
            template::placeholders(e.message()).is_empty(),
            "unrendered placeholder in {}",
            c.name()
        );
    }
    assert!(names.len() >= 10);
}

#[test]
fn placeholder_scanner_matches_spark_pattern() {
    assert_eq!(
        template::placeholders("a <x> b <y-z_1> <x> <> < bad> <=3 <ok>"),
        ["x", "y-z_1", "ok"]
    );
}

#[test]
fn render_leaves_unknown_placeholders_and_is_single_pass() {
    let out = template::render("<a>-<b>-<a>", &[("a", "<b>".to_owned())]);
    assert_eq!(out, "<b>-<b>-<b>");
}

#[test]
fn docs_markdown_lists_every_class_with_escaped_templates() {
    let md = docs_markdown();
    assert!(md.starts_with("# Krishiv error classes\n"));
    for &c in ErrorClass::ALL {
        assert!(md.contains(&format!(
            "| `{}` | `{}` |",
            c.name(),
            c.sql_state().unwrap_or("-")
        )));
    }
    // `<param>` must not be read as an HTML tag.
    assert!(md.contains("&lt;config&gt;"));
    assert!(!md.contains("<config>"));
    assert_eq!(md, docs_markdown());
}

const SPARK_4_3_JSON: &str = include_str!("../../vendored/spark-error-conditions.json");
const SPARK_4_2_JSON: &str = include_str!("../../vendored/spark-error-conditions-4.2.1.json");
const RENDER_FIXTURE: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/spark-4.2.0/error-classes/render.json"
));

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(text).expect("valid JSON")
}

const DELTA_JSON: &str = include_str!("../../vendored/delta-error-classes.json");

/// Whether `name` is a delta-spark class (`build.rs` `is_delta`).
fn is_delta(name: &str) -> bool {
    name.starts_with("DELTA_") || name.starts_with("WRONG_COLUMN_DEFAULTS_FOR_DELTA_")
}

/// P3-T021: the registry holds exactly the classes of the vendored Delta subset
/// (delta-spark 4.4.1), each with that file's SQLSTATE and template (a sub-class
/// joins its parent's text with a space, as for Spark's classes; a parent with
/// sub-classes is a class too, as delta-spark raises it bare).
#[test]
fn delta_classes_equal_the_vendored_subset() {
    let doc = json(DELTA_JSON);
    let doc = doc.as_object().expect("object");
    let mut want = Vec::new();
    for (name, info) in doc {
        let lines = |v: &serde_json::Value| -> String {
            v["message"]
                .as_array()
                .expect("message lines")
                .iter()
                .map(|l| l.as_str().expect("line"))
                .collect::<Vec<_>>()
                .join("\n")
        };
        let main = lines(info);
        let state = info["sqlState"]
            .as_str()
            .expect("Delta classes have a SQLSTATE");
        match info.get("subClass").and_then(|s| s.as_object()) {
            None => want.push((name.clone(), state, main)),
            Some(subs) => {
                // The parent is raised bare as well (`DELTA_METADATA_MISMATCH`).
                want.push((name.clone(), state, main.clone()));
                for (sub, sub_info) in subs {
                    want.push((
                        format!("{name}.{sub}"),
                        state,
                        format!("{main} {}", lines(sub_info)),
                    ));
                }
            }
        }
    }
    let got: Vec<&ErrorClass> = ErrorClass::ALL
        .iter()
        .filter(|c| is_delta(c.name()))
        .collect();
    assert_eq!(got.len(), want.len());
    for (name, state, template) in &want {
        let c = ErrorClass::from_name(name).expect("registered");
        assert_eq!(c.sql_state(), Some(*state), "{name}");
        assert_eq!(c.message_template(), template, "{name}");
    }
    // The classes the Delta connector names (design note P3-T021 sections 2.2, 3.4, 3.7).
    for (name, state) in [
        ("DELTA_INVALID_PROTOCOL_VERSION", "KD004"),
        ("DELTA_UNSUPPORTED_FEATURES_FOR_READ", "56038"),
        ("DELTA_VERSION_NOT_FOUND", "22003"),
        ("DELTA_TIMESTAMP_GREATER_THAN_COMMIT", "42816"),
        ("DELTA_CONCURRENT_APPEND.WITH_PARTITION_HINT", "2D521"),
        ("DELTA_MAX_COMMIT_RETRIES_EXCEEDED", "40000"),
    ] {
        assert_eq!(
            ErrorClass::from_name(name).and_then(ErrorClass::sql_state),
            Some(state),
            "{name}"
        );
    }
    let e: KrishivError = DeltaVersionNotFound {
        user_version: "7".to_owned(),
        earliest: "0".to_owned(),
        latest: "3".to_owned(),
    }
    .into();
    assert_eq!(
        e.to_string(),
        "[DELTA_VERSION_NOT_FOUND] Cannot time travel Delta table to version 7. Available versions: [0, 3]. SQLSTATE: 22003"
    );
}

const KAFKA_JSON: &str = include_str!("../../vendored/kafka-error-conditions.json");

/// P4-T020: every class of the vendored Kafka subset (Spark 4.2.1's Kafka
/// connector, the same in 4.3.0) is registered with that file's SQLSTATE and
/// template in both releases; a sub-class joins its parent's text with a space,
/// and a parent with sub-classes is not a class of its own, as in Spark.
#[test]
fn kafka_classes_equal_the_vendored_subset() {
    let doc = json(KAFKA_JSON);
    let lines = |v: &serde_json::Value| -> String {
        v["message"]
            .as_array()
            .expect("message lines")
            .iter()
            .map(|l| l.as_str().expect("line"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let mut want = Vec::new();
    for (name, info) in doc.as_object().expect("object") {
        let state = info["sqlState"]
            .as_str()
            .expect("Kafka classes have a SQLSTATE");
        match info.get("subClass").and_then(|s| s.as_object()) {
            None => want.push((name.clone(), state, lines(info))),
            Some(subs) => {
                assert!(ErrorClass::from_name(name).is_none(), "{name}");
                for (sub, sub_info) in subs {
                    let template = format!("{} {}", lines(info), lines(sub_info));
                    want.push((format!("{name}.{sub}"), state, template));
                }
            }
        }
    }
    assert_eq!(want.len(), 8);
    for (name, state, template) in &want {
        let c = ErrorClass::from_name(name).expect("registered");
        assert_eq!(c.sql_state(), Some(*state), "{name}");
        assert_eq!(c.message_template(), template, "{name}");
        for release in [SparkRelease::V4_2, SparkRelease::V4_3] {
            assert_eq!(
                c.message_template_for(release),
                Some(template.as_str()),
                "{name}"
            );
        }
    }
    let e: KrishivError = KafkaDataLossCouldNotReadOffsetRange {
        start_offset: "3".to_owned(),
        end_offset: "9".to_owned(),
        topic_partition: "t-0".to_owned(),
        group_id: "g".to_owned(),
    }
    .into();
    assert_eq!(
        e.error_class().name(),
        "KAFKA_DATA_LOSS.COULD_NOT_READ_OFFSET_RANGE"
    );
    assert_eq!(e.sql_state(), Some("22000"));
}

/// P3-T021: the catalog parse-limit class names the limit, its value and the fix.
#[test]
fn catalog_limit_exceeded_names_the_limit() {
    let e: KrishivError = KrishivCatalogLimitExceeded {
        source: "Delta log file t/_delta_log/0.json".to_owned(),
        limit: "the size limit".to_owned(),
        value: "268435456 bytes".to_owned(),
        config: "krishiv.catalog.maxMetadataBytes".to_owned(),
    }
    .into();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    assert_eq!(e.error_class().sql_state(), Some("54000"));
    assert!(
        e.to_string().contains("krishiv.catalog.maxMetadataBytes"),
        "{e}"
    );
}

/// P3-T067 §3.3: a delegated catalog without a usable user token is 42501 and names the catalog.
#[test]
fn catalog_delegation_unavailable_is_42501_and_names_the_catalog() {
    let e: KrishivError = KrishivCatalogDelegationUnavailable {
        catalog: "`lake`".to_owned(),
        reason: "this session authenticated with `token`".to_owned(),
    }
    .into();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivCatalogDelegationUnavailable
    );
    assert_eq!(e.error_class().sql_state(), Some("42501"));
    let text = e.to_string();
    assert!(
        text.contains("`lake`") && text.contains("authenticated with `token`"),
        "{text}"
    );
}

/// One release's leaf classes: name -> (SQLSTATE, template), as Spark joins a
/// main message and its sub-class message.
fn release_leaves(
    doc: &serde_json::Value,
) -> std::collections::BTreeMap<String, (Option<String>, String)> {
    let join = |v: &serde_json::Value| -> String {
        v["message"]
            .as_array()
            .expect("message array")
            .iter()
            .map(|l| l.as_str().expect("line"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let mut out = std::collections::BTreeMap::new();
    for (name, info) in doc.as_object().expect("object") {
        let state = info
            .get("sqlState")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        match info.get("subClass").and_then(|s| s.as_object()) {
            None => {
                out.insert(name.clone(), (state, join(info)));
            }
            Some(subs) => {
                for (sub, sub_info) in subs {
                    out.insert(
                        format!("{name}.{sub}"),
                        (state.clone(), format!("{} {}", join(info), join(sub_info))),
                    );
                }
            }
        }
    }
    out
}

/// The classes from Spark's main `error-conditions.json`: not Krishiv's, Delta's
/// or the Kafka connector's (whose classes share Spark's `KAFKA_` prefix).
fn spark_main_classes() -> impl Iterator<Item = &'static ErrorClass> {
    let kafka = json(KAFKA_JSON);
    let kafka: BTreeSet<String> = kafka.as_object().expect("object").keys().cloned().collect();
    ErrorClass::ALL.iter().filter(move |c| {
        let top = c.name().split('.').next().unwrap_or_default();
        !top.starts_with("KRISHIV_") && !is_delta(top) && !kafka.contains(top)
    })
}

/// PR-64: the Spark classes are exactly the union of 4.2.1's and 4.3.0's, each with the SQLSTATE the JSON
/// declares, and the generator's 4.2.0 count (from the live container) plus 4.2.1's two added classes is
/// 4.2.1's count (`PARQUET_FIELD_REQUESTED_MORE_THAN_ONCE`, `WINDOW_FUNCTION_PARTITION_SIZE_EXCEEDS_LIMIT`).
#[test]
fn registry_is_the_union_of_spark_4_2_1_and_4_3_0() {
    let v42 = release_leaves(&json(SPARK_4_2_JSON));
    let v43 = release_leaves(&json(SPARK_4_3_JSON));
    let union: BTreeSet<&String> = v42.keys().chain(v43.keys()).collect();
    let spark: BTreeSet<String> = spark_main_classes().map(|c| c.name().to_owned()).collect();
    assert_eq!(spark.iter().collect::<BTreeSet<_>>(), union);
    assert_eq!(v42.len(), 1931);
    assert_eq!(v43.len(), 2001);
    let fixture = json(RENDER_FIXTURE);
    assert_eq!(fixture["leaf_classes"].as_u64(), Some(v42.len() as u64 - 2));
    for name in &spark {
        let c = ErrorClass::from_name(name).expect("registered");
        let want = v42
            .get(name)
            .or_else(|| v43.get(name))
            .map(|(s, _)| s.as_deref());
        assert_eq!(Some(c.sql_state()), want, "{name}");
    }
}

/// PR-64: each release's own text and parameters, `None` where the class is not in that release, and the
/// default view (`message_template`) is 4.3's, or 4.2's for a class only 4.2.1 has.
#[test]
fn per_release_templates_match_the_vendored_registries() {
    let v42 = release_leaves(&json(SPARK_4_2_JSON));
    let v43 = release_leaves(&json(SPARK_4_3_JSON));
    for c in spark_main_classes() {
        let name = c.name().to_owned();
        let t42 = v42.get(&name).map(|(_, t)| t.as_str());
        let t43 = v43.get(&name).map(|(_, t)| t.as_str());
        assert_eq!(c.message_template_for(SparkRelease::V4_2), t42, "{name}");
        assert_eq!(c.message_template_for(SparkRelease::V4_3), t43, "{name}");
        assert_eq!(
            c.message_template(),
            t43.or(t42).expect("in a release"),
            "{name}"
        );
        for (release, t) in [(SparkRelease::V4_2, t42), (SparkRelease::V4_3, t43)] {
            let want = t.map(template::placeholders);
            assert_eq!(
                c.parameters_for(release),
                want.as_deref(),
                "{name} {release:?}"
            );
        }
    }
    // Krishiv's own classes exist in every release, with one text.
    let k = ErrorClass::KrishivSpillCapExceeded;
    assert_eq!(
        k.message_template_for(SparkRelease::V4_2),
        Some(k.message_template())
    );
    assert_eq!(
        k.message_template_for(SparkRelease::V4_3),
        Some(k.message_template())
    );
}

/// PR-64: the differences the 4.3.0 migration brings, by name: a replaced message, a class added in 4.3.0, a
/// class only the 4.2 goldens raise, and a new parameter the default view does not have.
#[test]
fn spark_4_3_0_differences_are_keyed_by_release() {
    let p = ErrorClass::UnsupportedTimePrecision;
    assert!(
        p.message_template_for(SparkRelease::V4_2)
            .is_some_and(|t| t.contains("[0, 6]"))
    );
    assert!(
        p.message_template_for(SparkRelease::V4_3)
            .is_some_and(|t| t.contains("[0, 9]"))
    );
    let added = ErrorClass::from_name("INVALID_SQL_SYNTAX.INVALID_WINDOW_FRAME_BOUND")
        .expect("added in 4.3.0");
    assert_eq!(added.message_template_for(SparkRelease::V4_2), None);
    assert!(added.message_template_for(SparkRelease::V4_3).is_some());
    let dropped =
        ErrorClass::from_name("DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION").expect("4.2 only");
    assert!(dropped.message_template_for(SparkRelease::V4_2).is_some());
    assert_eq!(dropped.message_template_for(SparkRelease::V4_3), None);
    // 4.3.0 names the operator, and the default view does; the 4.2 view (the 4.2 goldens' `messageParameters`) does not.
    let op = ErrorClass::UnsupportedExprForOperator;
    assert_eq!(op.parameters(), &["operator", "invalidExprSqls"]);
    assert_eq!(
        op.parameters_for(SparkRelease::V4_2),
        Some(&["invalidExprSqls"][..])
    );
    assert_eq!(
        op.parameters_for(SparkRelease::V4_3),
        Some(&["operator", "invalidExprSqls"][..])
    );
    // An error worded as 4.2 drops the parameter its message does not have, and keeps the rest.
    let old = KrishivError::from(UnsupportedExprForOperator {
        operator: "Sort".to_owned(),
        invalid_expr_sqls: "\"sum(b)\"".to_owned(),
    });
    assert!(old.to_string().contains("The query operator Sort contains"));
    let old = old.in_release(SparkRelease::V4_2);
    assert_eq!(
        old.message_parameters(),
        &[("invalidExprSqls", "\"sum(b)\"".to_owned())]
    );
    assert!(old.to_string().contains("A query operator contains"));
}

/// P2-T003: 20 classes raised in a real Spark 4.2.0 render byte-identically.
#[test]
fn messages_are_byte_identical_to_spark_4_2_0() {
    let fixture = json(RENDER_FIXTURE);
    let cases = fixture["cases"].as_array().expect("cases");
    assert_eq!(cases.len(), 20);
    assert!(
        cases
            .iter()
            .any(|c| c["class"].as_str().is_some_and(|n| n.contains('.')))
    );
    assert!(
        cases
            .iter()
            .any(|c| c["parameters"].as_object().is_some_and(|p| p.len() >= 3))
    );
    for case in cases {
        let name = case["class"].as_str().expect("class");
        let class = ErrorClass::from_name(name).expect("registered class");
        let values = case["parameters"].as_object().expect("parameters");
        assert_eq!(class.parameters().len(), values.len(), "{name}");
        let params = class
            .parameters()
            .iter()
            .map(|p| (*p, values[*p].as_str().expect("string").to_owned()))
            .collect();
        let e = KrishivError::from_parts(class, params);
        assert_eq!(
            e.to_string(),
            case["message"].as_str().expect("message"),
            "{name}"
        );
        assert_eq!(e.sql_state(), case["sql_state"].as_str(), "{name}");
    }
}

#[test]
fn class_without_sqlstate_has_no_suffix() {
    let e = KrishivError::from(LegacyErrorTemp3092 {});
    assert_eq!(e.sql_state(), None);
    assert!(!e.to_string().contains("SQLSTATE"));
}

#[test]
fn every_legacy_class_omits_the_class_prefix() {
    // Spark 4.2.0: `new SparkException("_LEGACY_ERROR_USER_RAISED_EXCEPTION",
    // Map("errorClass" -> "X", "errorMessage" -> "boom"), null).getMessage`.
    let e = KrishivError::from(LegacyErrorUserRaisedException {
        error_message: "boom".to_owned(),
    });
    assert_eq!(e.to_string(), "boom SQLSTATE: P0001");
}

#[test]
fn cause_chain_like_spark() {
    use std::error::Error as _;
    let dup = KrishivError::from(LegacyErrorTemp2093 {
        required_field_name: "a".to_owned(),
        matched_orc_fields: "[a, A]".to_owned(),
    });
    let read = KrishivError::from(FailedReadFileNoHint {
        path: "file:/t/p.parquet".to_owned(),
    });
    assert_eq!(read.cause(), None);
    assert!(read.source().is_none());
    let e = read.clone().with_cause(dup.clone());
    assert_eq!(e.cause(), Some(&dup));
    assert_eq!(e.causes().collect::<Vec<_>>(), [&dup]);
    // Display is Spark's getMessage: the cause is not part of it.
    assert_eq!(e.to_string(), read.to_string());
    assert_ne!(e, read);
    let source = e.source().expect("source");
    assert_eq!(source.to_string(), dup.to_string());
    // Two levels; with_cause replaces the direct cause.
    let top = KrishivError::from(OperationCanceled {}).with_cause(e.clone());
    let chain: Vec<ErrorClass> = top.causes().map(KrishivError::error_class).collect();
    assert_eq!(
        chain,
        [
            ErrorClass::FailedReadFileNoHint,
            ErrorClass::LegacyErrorTemp2093
        ]
    );
    assert_eq!(top.clone().with_cause(dup).causes().count(), 1);
    // Redaction covers the causes.
    let r = top.redacted();
    assert!(r.causes().all(|c| {
        c.message_parameters()
            .iter()
            .all(|(_, v)| v == crate::secret::REDACTED)
    }));
    assert_eq!(r.causes().count(), 2);
}

#[test]
fn audience_comes_from_the_json_files() {
    assert_eq!(ErrorClass::DivideByZero.audience(), Audience::User);
    assert_eq!(ErrorClass::KrishivUnknownConfig.audience(), Audience::User);
    // Krishiv class marked in krishiv-error-classes.json.
    assert_eq!(
        ErrorClass::KrishivSpillIoError.audience(),
        Audience::Operator
    );
    assert_eq!(
        ErrorClass::KrishivObjectStoreRequestFailed.audience(),
        Audience::Operator
    );
    // Spark class named in error-audience.json, and its sub-classes.
    assert_eq!(ErrorClass::InternalError.audience(), Audience::Operator);
    assert!(
        ErrorClass::ALL
            .iter()
            .filter(|c| c.name().starts_with("FAILED_READ_FILE."))
            .all(|c| c.audience() == Audience::Operator)
    );
}

#[test]
fn for_client_keeps_user_classes_and_cuts_the_cause() {
    let cause = KrishivError::from(KrishivSpillIoError {
        operation: "write".into(),
        path: "/var/spill/x".into(),
        reason: "disk full".into(),
    });
    let e = KrishivError::from(DivideByZero {
        config: "\"spark.sql.ansi.enabled\"".into(),
    })
    .with_cause(cause);
    let c = e.for_client();
    assert_eq!(c.error().error_class(), ErrorClass::DivideByZero);
    assert_eq!(c.error().message(), e.message());
    assert!(c.error().cause().is_none());
    assert!(std::error::Error::source(c.error()).is_none());
    assert!(std::error::Error::source(&c).is_none());
    assert!(!c.error_id().is_empty());
    assert_eq!(c.to_string(), c.error().to_string());
    // The original is untouched.
    assert!(e.cause().is_some());
}

#[test]
fn for_client_redacts_operator_classes() {
    let e = KrishivError::from(KrishivSpillIoError {
        operation: "write".into(),
        path: "/var/spill/tenant-7/x".into(),
        reason: "disk full on host-12".into(),
    });
    let c = e.for_client();
    assert_eq!(c.error().error_class(), e.error_class());
    assert_eq!(c.error().sql_state(), e.sql_state());
    let shown = c.to_string();
    for secret in ["/var/spill", "tenant-7", "host-12", "disk full"] {
        assert!(!shown.contains(secret), "{shown}");
        assert!(!format!("{c:?}").contains(secret));
    }
    assert!(
        c.error()
            .message_parameters()
            .iter()
            .all(|(_, v)| v == crate::secret::REDACTED)
    );
    // The full form still has the detail.
    assert!(e.to_string().contains("/var/spill/tenant-7/x"));
}

#[test]
fn a_reproduced_spark_internal_error_is_marked_and_shown_to_its_user() {
    let plain = KrishivError::from(InternalError {
        message: "key not found: ExprId(7,metric-view)".into(),
    });
    assert!(!plain.is_spark_internal_reproduced());
    assert_eq!(plain.audience(), Audience::Operator);
    assert!(!plain.for_client().to_string().contains("key not found"));

    let marked = plain.clone().reproducing_spark_internal();
    assert!(marked.is_spark_internal_reproduced());
    assert_eq!(marked.error_class(), ErrorClass::InternalError);
    assert_eq!(marked.sql_state(), Some("XX000"));
    assert_eq!(marked.to_string(), plain.to_string());
    assert_eq!(marked.audience(), Audience::User);
    // Clients get Spark's text, and the mark stays on every form a server or the session makes.
    let client = marked.for_client();
    assert_eq!(client.error().to_string(), plain.to_string());
    assert!(client.error().is_spark_internal_reproduced());
    let context = ErrorQueryContext {
        context_type: ErrorContextType::Sql,
        fragment: String::new(),
        start: 0,
        stop: 0,
        object_type: String::new(),
        object_name: String::new(),
        call_site: String::new(),
        summary: String::new(),
    };
    for kept in [
        marked.redacted(),
        marked.clone().with_redacted_parameters(),
        marked
            .clone()
            .with_query_context(context)
            .without_query_contexts(),
        marked.clone().with_cause(plain.clone()),
        marked.clone().in_release(SparkRelease::V4_3),
    ] {
        assert!(kept.is_spark_internal_reproduced(), "{kept:?}");
    }
    assert_ne!(marked, plain);
}

#[test]
fn error_id_joins_the_full_and_client_forms() {
    let e = KrishivError::from(KrishivSpillIoError {
        operation: "read".into(),
        path: "p".into(),
        reason: "r".into(),
    });
    let id = new_error_id();
    assert_eq!(e.for_client_with_id(id.clone()).error_id(), id);
    // Fresh ids differ.
    let a = KrishivError::from(DivideByZero { config: "c".into() });
    assert_ne!(a.for_client().error_id(), a.for_client().error_id());
    assert_ne!(new_error_id(), new_error_id());
}

#[test]
fn for_client_keeps_query_contexts() {
    let e = KrishivError::from(DivideByZero { config: "c".into() })
        .with_query_context(ErrorQueryContext::sql("1/0", 0, 2));
    assert_eq!(e.for_client().error().query_contexts(), e.query_contexts());
}

#[test]
fn every_internal_error_class_is_operator_only() {
    let internal: Vec<_> = ErrorClass::ALL
        .iter()
        .filter(|c| c.name().starts_with("INTERNAL_ERROR"))
        .collect();
    assert!(internal.len() > 1);
    assert!(internal.iter().all(|c| c.audience() == Audience::Operator));
    for c in [
        ErrorClass::PathNotFound,
        ErrorClass::KrishivConcurrentCommit,
        ErrorClass::KrishivCommittedFileMissing,
    ] {
        assert_eq!(c.audience(), Audience::Operator, "{}", c.name());
    }
}

#[test]
fn python_exception_renders_message_and_traceback() {
    // Spark 4.2.0 `PYTHON_EXCEPTION`: `<msg>: <traceback>`, SQLSTATE 38000.
    assert_eq!(ErrorClass::PythonException.name(), "PYTHON_EXCEPTION");
    let e = KrishivError::from(PythonException {
        msg: "An exception was thrown from the Python worker".to_owned(),
        traceback: "ValueError: boom".to_owned(),
    });
    assert_eq!(e.sql_state(), Some("38000"));
    assert!(
        e.to_string()
            .contains("An exception was thrown from the Python worker: ValueError: boom"),
        "{e}"
    );
}

#[test]
fn python_data_source_error_renders_action_type_and_message() {
    // Spark 4.2.0 `PYTHON_DATA_SOURCE_ERROR`: `Failed to <action> Python data
    // source <type>: <msg>`, SQLSTATE 38000.
    assert_eq!(
        ErrorClass::PythonDataSourceError.name(),
        "PYTHON_DATA_SOURCE_ERROR"
    );
    let e = KrishivError::from(PythonDataSourceError {
        action: "plan".to_owned(),
        r#type: "reader".to_owned(),
        msg: "no such path".to_owned(),
    });
    assert_eq!(e.sql_state(), Some("38000"));
    assert!(
        e.to_string()
            .contains("Failed to plan Python data source reader: no such path"),
        "{e}"
    );
}

/// The three Iceberg commit classes (design note P3-T026-T027 §7.2.1, §7.3),
/// one per Java exception: `ValidationException` (conflict, 40001),
/// `CommitFailedException` (a lost race, 40001) and
/// `CommitStateUnknownException` (40003, "statement completion unknown", so no
/// generic client retries it), whose text the unknown class carries
/// (apache-iceberg 1.12.0 `CommitStateUnknownException.COMMON_INFO`).
#[test]
fn iceberg_commit_classes_match_java_exceptions() {
    let conflict = KrishivError::from(KrishivIcebergCommitConflict {
        table: "db.t".to_owned(),
        snapshot_id: "7".to_owned(),
        conflicting_snapshot_id: "5".to_owned(),
        check: "format version".to_owned(),
        message: "the table's format version changed from 1 to 2.".to_owned(),
        files: "the written files were removed where possible".to_owned(),
    });
    assert_eq!(conflict.sql_state(), Some("40001"));
    assert_eq!(conflict.audience(), Audience::User);
    assert!(conflict.message().contains("snapshot 7"), "{conflict}");

    let failed = KrishivError::from(KrishivIcebergCommitFailed {
        table: "db.t".to_owned(),
        snapshot_id: "7".to_owned(),
        write_id: "w".to_owned(),
        attempts: "5".to_owned(),
        reason: "409".to_owned(),
        files: "the written files were removed where possible".to_owned(),
    });
    assert_eq!(failed.sql_state(), Some("40001"));
    assert!(
        failed.message().contains("commit.retry.num-retries"),
        "{failed}"
    );

    // A catalog's classed refusal is final: 40000, not the retryable 40001.
    let refused = KrishivError::from(KrishivIcebergCommitRefused {
        table: "db.t".to_owned(),
        catalog_class: "quota_exceeded".to_owned(),
        status: "403".to_owned(),
    });
    assert_eq!(refused.sql_state(), Some("40000"));
    for part in ["db.t", "quota_exceeded", "HTTP 403"] {
        assert!(refused.message().contains(part), "{refused}");
    }

    let unknown = KrishivError::from(KrishivIcebergCommitStateUnknown {
        table: "db.t".to_owned(),
        snapshot_id: "7".to_owned(),
        write_id: "w".to_owned(),
        reason: "504".to_owned(),
    });
    assert_eq!(unknown.sql_state(), Some("40003"));
    assert_eq!(
        unknown.error_class().name(),
        "KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN"
    );
    for java in [
        "Cannot determine whether the commit was successful or not",
        "At this time no files will be deleted including possibly unused manifest lists.",
    ] {
        assert!(unknown.message().contains(java), "{unknown}");
    }
}

#[test]
fn a_redacted_value_leaves_every_parameter_and_the_message() {
    let e: KrishivError = InvalidConfValueTimeZone {
        conf_name: "spark.sql.session.timeZone".to_owned(),
        conf_value: "pw-1/pw-1".to_owned(),
    }
    .into();
    let hidden = e
        .clone()
        .with_value_redacted("pw-1", "spark.sql.session.timeZone");
    assert_eq!(hidden.error_class(), ErrorClass::InvalidConfValueTimeZone);
    assert!(!hidden.to_string().contains("pw-1"), "{hidden}");
    assert!(
        hidden
            .to_string()
            .contains("*********(redacted)/*********(redacted)"),
        "{hidden}"
    );
    assert!(hidden.to_string().contains("spark.sql.session.timeZone"));
    // An empty value changes nothing (replacing "" would mark every character).
    assert_eq!(
        e.clone().with_value_redacted("", "k").to_string(),
        e.to_string()
    );
}

#[test]
fn several_values_are_hidden_together_and_in_the_cause() {
    let with = |text: &str| -> KrishivError {
        InvalidConfValueTimeZone {
            conf_name: "k".to_owned(),
            conf_value: text.to_owned(),
        }
        .into()
    };
    // "abcd" and "cdef" overlap: hiding one after the other would leave "ef".
    let hidden = with("x abcdef y")
        .with_cause(with("cdef!"))
        .with_values_redacted(&["abcd", "", "cdef"]);
    assert_eq!(
        hidden.message_parameters()[0],
        ("confValue", "x *********(redacted) y".to_owned())
    );
    let mut source = std::error::Error::source(&hidden);
    let mut causes = 0;
    while let Some(cause) = source {
        causes += 1;
        assert!(!cause.to_string().contains("cdef"), "{cause}");
        source = cause.source();
    }
    assert_eq!(causes, 1);
}

#[test]
fn a_redacted_value_inside_the_key_keeps_the_key() {
    // `SET krishiv.foo.token = o`: the value is part of the key, which stays readable.
    let key = "krishiv.foo.token";
    let e: KrishivError = InvalidConfValueTimeZone {
        conf_name: key.to_owned(),
        conf_value: "o".to_owned(),
    }
    .into();
    let hidden = e.with_value_redacted("o", key);
    assert_eq!(
        hidden.message_parameters(),
        [
            ("confValue", "*********(redacted)".to_owned()),
            ("confName", key.to_owned())
        ]
    );
}

#[test]
fn a_value_that_holds_or_straddles_the_key_is_hidden_everywhere() {
    for (key, value, text) in [
        // The value contains the key.
        ("k.a", "x-k.a-y", "x-k.a-y"),
        // The value starts inside the key and runs past it: keeping the key would show it.
        ("k.ab", "abX", "k.abX"),
        // Overlapping occurrences, non-ASCII text.
        ("k", "éé", "kéééx"),
    ] {
        let e: KrishivError = InvalidConfValueTimeZone {
            conf_name: key.to_owned(),
            conf_value: text.to_owned(),
        }
        .into();
        let hidden = e.with_value_redacted(value, key);
        for (_, shown) in hidden.message_parameters() {
            assert!(!shown.contains(value), "{key} {value}: {shown}");
        }
        assert!(!hidden.to_string().contains(value), "{hidden}");
    }
}

#[test]
fn a_value_equal_to_the_key_stays() {
    // `SET k.a = k.a`: the value is the key's own text, which the error names anyway.
    let key = "k.a";
    let e: KrishivError = InvalidConfValueTimeZone {
        conf_name: key.to_owned(),
        conf_value: "x".to_owned(),
    }
    .into();
    let hidden = e.with_value_redacted(key, key);
    assert_eq!(
        hidden.message_parameters(),
        [("confValue", "x".to_owned()), ("confName", key.to_owned())]
    );
}

#[test]
fn a_class_name_with_its_parameters_builds_the_same_error() {
    let typed: KrishivError = InvalidConfValueTimeZone {
        conf_name: "k.a".to_owned(),
        conf_value: "x".to_owned(),
    }
    .into();
    let given = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|&(n, v)| (n.to_owned(), v.to_owned()))
            .collect()
    };
    let name = typed.error_class().name();
    // In either order.
    for pairs in [
        [("confName", "k.a"), ("confValue", "x")],
        [("confValue", "x"), ("confName", "k.a")],
    ] {
        let built = KrishivError::from_exact_class_name(name, &given(&pairs)).expect("registered");
        assert_eq!(built.to_string(), typed.to_string());
        assert_eq!(built.message_parameters(), typed.message_parameters());
    }
    // A missing, an unknown, a doubled or an extra parameter, and an unknown class.
    for pairs in [
        &[("confName", "k.a")][..],
        &[("confName", "k.a"), ("value", "x")],
        &[("confName", "k.a"), ("confName", "x")],
        &[("confName", "k.a"), ("confValue", "x"), ("more", "y")],
    ] {
        assert!(
            KrishivError::from_exact_class_name(name, &given(pairs)).is_none(),
            "{pairs:?}"
        );
    }
    assert!(KrishivError::from_exact_class_name("NO_SUCH_CLASS", &[]).is_none());
}

#[test]
fn an_ordinal_parameter_index_becomes_a_number() {
    let e: KrishivError = DatatypeMismatchUnexpectedInputType {
        sql_expr: "\"f(a, b)\"".to_owned(),
        param_index: "second".to_owned(),
        required_type: "\"INT\"".to_owned(),
        input_sql: "\"b\"".to_owned(),
        input_type: "\"STRING\"".to_owned(),
    }
    .into();
    assert!(
        e.to_string().contains("The second parameter requires"),
        "{e}"
    );
    let e = e.with_numeric_param_index();
    assert!(e.to_string().contains("The 2 parameter requires"), "{e}");
    assert!(
        e.message_parameters()
            .contains(&("paramIndex", "2".to_owned())),
        "{:?}",
        e.message_parameters()
    );
}

#[test]
fn an_error_without_a_parameter_index_is_unchanged() {
    let error = || -> KrishivError {
        InvalidConfValueTimeZone {
            conf_name: "second".to_owned(),
            conf_value: "x".to_owned(),
        }
        .into()
    };
    let (before, after) = (error(), error().with_numeric_param_index());
    assert_eq!(after.to_string(), before.to_string());
    assert_eq!(after.message_parameters(), before.message_parameters());
}

#[test]
fn a_missing_table_names_no_search_path_before_spark_4_2() {
    let e = KrishivError::from(TableOrViewNotFound {
        relation_name: "`t`".to_owned(),
        search_path: "[`spark_catalog`.`default`]".to_owned(),
    });
    assert!(e.to_string().contains("Search path: [`spark_catalog`"));
    let old = e.without_search_path();
    assert_eq!(
        old.message_parameters(),
        &[("relationName", "`t`".to_owned())]
    );
    let text = old.to_string();
    assert!(text.contains("`t` cannot be found"), "{text}");
    assert!(!text.contains("earch path"), "{text}");
    assert!(text.ends_with("SQLSTATE: 42P01"), "{text}");
    // Another class keeps its parameters.
    let other = KrishivError::from(UnsupportedExprForOperator {
        operator: "Sort".to_owned(),
        invalid_expr_sqls: "x".to_owned(),
    });
    assert_eq!(
        other.clone().without_search_path().to_string(),
        other.to_string()
    );
}

#[test]
fn a_text_for_the_client_only_is_replaced_for_others() {
    let error: KrishivError = InvalidConfValueTimeZone {
        conf_name: "k".to_owned(),
        conf_value: "boom".to_owned(),
    }
    .into();
    assert_eq!(error.text_for_others(), None);
    let marked = error.clone().for_its_client_only("mine");
    assert!(marked.to_string().contains("boom"));
    assert_eq!(marked.to_string(), error.to_string());
    let text = "[INVALID_CONF_VALUE.TIME_ZONE] data source `mine`: the message is shown to the client only";
    for e in [
        &marked,
        &marked.redacted(),
        marked.for_client().error(),
        &error.with_cause(marked.clone()),
    ] {
        assert_eq!(e.text_for_others().as_deref(), Some(text));
    }
}
