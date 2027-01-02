// SPDX-License-Identifier: Apache-2.0
//! The `krishiv.ai.*` entries.

use super::*;

#[test]
fn ai_entries_parse_and_default() {
    use super::registry::{
        AI_BATCH_MAX_INPUTS, AI_CACHE, AI_MAX_IN_FLIGHT_PER_SESSION, AI_MAX_IN_FLIGHT_PER_TASK,
        AI_MAX_RETRIES,
    };
    let mut c = Config::new();
    let limits = |c: &Config| {
        [
            &AI_BATCH_MAX_INPUTS,
            &AI_MAX_IN_FLIGHT_PER_TASK,
            &AI_MAX_IN_FLIGHT_PER_SESSION,
            &AI_MAX_RETRIES,
        ]
        .map(|e| c.get(e).and_then(ConfigValue::as_int))
    };
    assert_eq!(limits(&c), [Some(64), Some(8), Some(64), Some(4)]);
    assert_eq!(
        c.get(&AI_CACHE).and_then(ConfigValue::as_str),
        Some("session")
    );
    // No retries is a choice; no request at all is not.
    c.set("krishiv.ai.maxRetries", "0").unwrap();
    assert_eq!(limits(&c), [Some(64), Some(8), Some(64), Some(0)]);
    for key in [
        "krishiv.ai.batch.maxInputs",
        "krishiv.ai.maxInFlightPerTask",
        "krishiv.ai.maxInFlightPerSession",
    ] {
        assert!(c.set(key, "0").is_err(), "{key}");
    }
    assert!(c.set("krishiv.ai.maxRetries", "-1").is_err());
    // No budget unless one is set, and an amount keeps its digits.
    use super::registry::{AI_QUERY_MAX_COST, AI_QUERY_MAX_TOKENS};
    assert!(c.get(&AI_QUERY_MAX_TOKENS).is_none() && c.get(&AI_QUERY_MAX_COST).is_none());
    c.set("krishiv.ai.query.maxTokens", "5000").unwrap();
    c.set("krishiv.ai.query.maxCost", " 2.50 ").unwrap();
    assert_eq!(
        c.get(&AI_QUERY_MAX_TOKENS).and_then(ConfigValue::as_int),
        Some(5000)
    );
    assert_eq!(
        c.get(&AI_QUERY_MAX_COST).and_then(ConfigValue::as_str),
        Some("2.50")
    );
    assert!(c.set("krishiv.ai.query.maxTokens", "0").is_err());
    for bad in ["0", "0.000", "-1", "1e3", "$5", "0.0000001", ""] {
        assert!(c.set("krishiv.ai.query.maxCost", bad).is_err(), "{bad}");
    }
    c.set("krishiv.ai.cache", "query").unwrap();
    assert!(c.set("krishiv.ai.cache", "persistent").is_err());
}

#[test]
fn ai_declarations_keep_the_names_their_user_chose() {
    let mut c = Config::new();
    for key in [
        "krishiv.ai.model.default",
        "krishiv.ai.models.gpt-4.1.provider",
        "krishiv.ai.provider.local.url",
    ] {
        assert!(c.set(key, "x").unwrap().is_none(), "{key}");
        assert!(c.explicit_unregistered().contains(&(key, "x")), "{key}");
    }
    // Any other unknown `krishiv.ai.*` key is still a mistake.
    assert!(c.set("krishiv.ai.model", "x").is_err());
    assert!(c.set("krishiv.ai.batch.maxInput", "1").is_err());
}
