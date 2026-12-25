// SPDX-License-Identifier: Apache-2.0
//! The config entries of the AI functions: how their requests are batched, limited and retried, and how long
//! an answer is kept.
//!
//! The keys that declare models and providers (`krishiv.ai.models.*`, `krishiv.ai.provider.*`) hold a name of
//! the user's choice, so they are no entries; `krishiv-ai` parses them.

use std::borrow::Cow;

use crate::config::{ConfigEntry, ConfigValue, Scope, SettableBy, ValueType};

/// How long an answer of a model is kept for equal calls.
pub static AI_CACHE: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.cache",
    value_type: ValueType::Enum(&["query", "session"]),
    default: Some(ConfigValue::String(Cow::Borrowed("session"))),
    doc: "How long the answer of an AI function is kept. An equal call (same function, model, options and \
          input) gets the kept answer and sends no request. `query` keeps answers until the query ends, so a \
          task that runs again does not pay twice; `session` keeps them until the session ends. An answer is \
          never given to another session.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most inputs of one embedding or token-count request.
pub static AI_BATCH_MAX_INPUTS: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.batch.maxInputs",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(64)),
    doc: "The most inputs `ai_embed` and `ai_count_tokens` send in one request. Lower it for a model server \
          that refuses large batches. `ai_complete` and the task functions, such as \
          `ai_classify`, always send one prompt per request.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most bytes of a group's text one request of an AI aggregate carries.
pub static AI_AGG_MAX_INPUT_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.agg.maxInputBytes",
    value_type: ValueType::Int32 { min: 1000 },
    default: Some(ConfigValue::Int(100_000)),
    doc: "The most bytes of text `ai_agg` and `ai_summarize_agg` send in one request. A group with more text is \
          answered in parts, and the same instruction then merges the answers of the parts. Lower it for a \
          model with a small context window.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most requests one task has in flight.
pub static AI_MAX_IN_FLIGHT_PER_TASK: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.maxInFlightPerTask",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(8)),
    doc: "The most requests to a model one task waits for at the same time. Each one reserves query memory for \
          its response. `krishiv.ai.maxInFlightPerSession` limits all tasks together.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most requests all queries of a session have in flight.
pub static AI_MAX_IN_FLIGHT_PER_SESSION: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.maxInFlightPerSession",
    value_type: ValueType::Int32 { min: 1 },
    default: Some(ConfigValue::Int(64)),
    doc: "The most requests to models all queries of a session wait for at the same time. A task over the limit \
          waits for a request of another task to end.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    version_added: "0.4.0",
    spark_alias: None,
};

/// How often a failed request is sent again.
pub static AI_MAX_RETRIES: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.maxRetries",
    value_type: ValueType::Int32 { min: 0 },
    default: Some(ConfigValue::Int(4)),
    doc: "How often a request to a model is sent again after a failure that can pass: a rate limit, a server \
          error or a lost connection. Retries wait longer each time, or as long as the server asks, and end at \
          the query's deadline. A refused request is not sent again.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most tokens one query's AI functions may use.
pub static AI_QUERY_MAX_TOKENS: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.query.maxTokens",
    value_type: ValueType::PositiveInt,
    default: None,
    doc: "The most tokens the AI functions of one query may use, input and output together. Before each request, \
          also one sent again, its input tokens and the most output tokens it may return are set aside; when that \
          would pass the limit, the request is not sent and the query fails with `KRISHIV_AI_BUDGET_EXCEEDED`. An \
          answer from the cache uses none. While a limit is set, a completion without the option `max_tokens` is \
          sent with 4096. Not set: no limit.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The most money one query's AI functions may cost.
pub static AI_QUERY_MAX_COST: ConfigEntry = ConfigEntry {
    key: "krishiv.ai.query.maxCost",
    value_type: ValueType::Amount,
    default: None,
    doc: "The most the AI functions of one query may cost, in the currency of the declared prices \
          (`krishiv.ai.models.<name>.price.input` and `price.output`, per million tokens). It is checked before \
          each request as `krishiv.ai.query.maxTokens` is. A query that calls a model without a declared price \
          fails while this is set, as its cost is not known. Not set: no limit.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};
