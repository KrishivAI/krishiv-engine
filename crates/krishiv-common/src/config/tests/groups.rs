// SPDX-License-Identifier: Apache-2.0
//! The group of every key, and which keys a pipeline may store.
use super::*;

/// Keys that hold a credential word without having to do with credentials, each with its reason. A false match
/// is listed here; the words below are never narrowed.
const NOT_A_CREDENTIAL: &[(&str, &str)] = &[
    (
        "krishiv.mcp.limits.perToken",
        "a call rate limit per token; it holds no token and says nothing about one",
    ),
    (
        "krishiv.ai.query.maxTokens",
        "the most model tokens one query may use; a count, not a credential",
    ),
];

fn holds_credential_word(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["secret", "password", "token", "credential"]
        .iter()
        .any(|word| key.contains(word))
        || (key.starts_with("fs.") && key.contains("key"))
}

#[test]
fn registry_security_keys_not_pipeline_settable() {
    for entry in registry::REGISTRY {
        if entry.group != ConfigGroup::General {
            assert!(!entry.pipeline_settable(), "{}", entry.key);
        }
        for key in std::iter::once(entry.key).chain(entry.spark_alias) {
            let exempt = NOT_A_CREDENTIAL.iter().any(|(k, _)| *k == key);
            if (holds_credential_word(key) && !exempt) || prefix_group(key).is_some() {
                assert_ne!(
                    entry.group,
                    ConfigGroup::General,
                    "{key} looks like a credential or sits under a protected prefix"
                );
            }
        }
    }
}

#[test]
fn only_runtime_keys_any_user_may_set_are_pipeline_settable() {
    assert!(ANSI_ENABLED.pipeline_settable());
    for entry in registry::REGISTRY {
        if entry.scope != Scope::Session || entry.settable_by != SettableBy::User {
            assert!(!entry.pipeline_settable(), "{}", entry.key);
        }
    }
}

#[test]
fn prefix_groups_ignore_letter_case() {
    for key in [
        "fs.s3a.secret.key",
        "FS.azure.account.key.acct",
        "spark.hadoop.fs.s3a.access.key",
        "Spark.SQL.Catalog.prod.token",
        "spark.datasource.x",
        "krishiv.security.x",
        "krishiv.ai.provider.acme.apiKey",
        "Krishiv.AI.Provider.acme.baseUrl",
    ] {
        assert!(prefix_group(key).is_some(), "{key}");
    }
    for key in [
        "spark.sql.catalogImplementation",
        "fs",
        "é",
        "my.pipeline.x",
    ] {
        assert_eq!(prefix_group(key), None, "{key}");
    }
}
