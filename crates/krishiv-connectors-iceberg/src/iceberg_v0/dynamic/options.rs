// SPDX-License-Identifier: Apache-2.0
//! The options of the dynamic streaming sink, read and checked before the query starts.
//!
//! Only this sink's options are read here. Everything else that the user set stays with the
//! caller. An option whose name starts with `dynamic` and that is not one of them is refused, or
//! reported when the session is not strict, so that a misspelt limit is never lost in silence.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_common::error::{
    KrishivError, KrishivInvalidFormatOptionValue, KrishivUnknownFormatOption,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::FieldTransform;

use super::attempt::OnLost;
use super::defer::AGE_CAP;
use super::group;
use super::partition_by;
use super::route::{Router, Target, name_parts};

/// The start of `dynamicTableProperty.<key>`, in lower case.
const TABLE_PROPERTY: &str = "dynamictableproperty.";

/// The properties that the sink writes itself start with this.
const OWN_PROPERTIES: &str = "krishiv.";

/// The most that a limit can be. It keeps a typing error from asking for billions of anything.
const MAX_LIMIT: usize = 1_000_000;

/// The two columns of row shape B.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Payload {
    /// `dynamicPayloadColumn`: the row, as a JSON string or a VARIANT.
    pub(crate) payload: String,
    /// `dynamicSchemaColumn`: the row's schema, as a DDL string.
    pub(crate) schema: String,
}

/// The options of one dynamic sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DynamicOptions {
    /// `dynamicTableColumn`.
    pub(crate) table_column: String,
    /// The first part of `dynamicNamespace`.
    pub(crate) catalog: String,
    /// The other parts of `dynamicNamespace`; at least one.
    pub(crate) namespace: Vec<String>,
    /// Row shape B; `None` is shape A, where every other column is written.
    pub(crate) payload: Option<Payload>,
    /// `dynamicCreateTables`.
    pub(crate) create_tables: bool,
    /// `dynamicPartitionBy`; empty: new tables are not partitioned.
    pub(crate) partition_by: Vec<FieldTransform>,
    /// The properties of tables that the sink creates, the required one included.
    pub(crate) table_properties: BTreeMap<String, String>,
    /// `dynamicRequireTableProperty`: the key and the value.
    pub(crate) require_property: Option<(String, String)>,
    /// `dynamicEvolve`: whether the sink may add and widen columns.
    pub(crate) evolve: bool,
    /// `dynamicDeadLetterTable`, a table of the same catalog.
    pub(crate) dead_letter: Option<Target>,
    /// `onTableError = defer`.
    pub(crate) defer: bool,
    /// `onIncompatibleGroup = skip`.
    pub(crate) skip: bool,
    /// `onLostCommitMark`.
    pub(crate) on_lost: OnLost,
    /// `branch`; `None` is the main branch.
    pub(crate) branch: Option<String>,
    /// `dynamicMaxDeferAge`.
    pub(crate) max_defer_age: Duration,
    /// `dynamicTableRefresh`.
    pub(crate) table_refresh: Duration,
    /// `dynamicCommitTimeout`.
    pub(crate) commit_timeout: Duration,
    /// `dynamicCommitParallelism`.
    pub(crate) commit_parallelism: usize,
    /// `dynamicCatalogMaxInFlight`.
    pub(crate) catalog_max_in_flight: usize,
    /// `dynamicMaxOpenFiles`.
    pub(crate) max_open_files: usize,
    /// `dynamicMaxTableCreatesPerMinute`.
    pub(crate) max_creates_per_minute: usize,
    /// `dynamicMaxTables`.
    pub(crate) max_tables: usize,
    /// `dynamicMaxColumnsPerTable`.
    pub(crate) max_columns: usize,
    /// `dynamicMaxNamespaceDepth`; zero allows no namespace below `dynamicNamespace`.
    pub(crate) max_namespace_depth: usize,
}

/// What [`DynamicOptions::parse`] read.
#[derive(Debug)]
pub(crate) struct Parsed {
    /// The options.
    pub(crate) options: DynamicOptions,
    /// The unknown `dynamic…` options that a session without strict options ignores; the caller
    /// warns about them.
    pub(crate) ignored: Vec<String>,
}

impl DynamicOptions {
    /// Whether the user asks for the dynamic sink.
    pub(crate) fn wanted(options: &BTreeMap<String, OptionValue>) -> bool {
        options
            .keys()
            .any(|k| k.eq_ignore_ascii_case("dynamicTableColumn"))
    }

    /// Reads and checks the options. `strict` is `krishiv.io.strictOptions`.
    pub(crate) fn parse(
        options: &BTreeMap<String, OptionValue>,
        strict: bool,
    ) -> Result<Parsed, KrishivError> {
        let mut given = Given::new(options)?;
        let parsed = Self::read(&mut given)?;
        let ignored = given.unknown();
        match ignored.first() {
            Some(key) if strict => Err(KrishivUnknownFormatOption {
                option: format!("\"{key}\""),
                format: "\"iceberg\"".to_owned(),
                suggestion: String::new(),
            }
            .into()),
            _ => Ok(Parsed {
                options: parsed,
                ignored,
            }),
        }
    }

    fn read(given: &mut Given<'_>) -> Result<Self, KrishivError> {
        let table_column = given.required("dynamicTableColumn")?;
        let (catalog, namespace) = namespace(given)?;
        let payload = payload(given, &table_column)?;
        let require_property = require_property(given)?;
        let table_properties = table_properties(given, require_property.as_ref())?;
        let dead_letter = dead_letter(given, &catalog)?;
        Ok(Self {
            table_column,
            payload,
            create_tables: given
                .choice("dynamicCreateTables", &[("true", true), ("false", false)])?,
            partition_by: partition_by(given)?,
            table_properties,
            require_property,
            evolve: given.choice("dynamicEvolve", &[("add-widen", true), ("none", false)])?,
            dead_letter,
            defer: given.choice("onTableError", &[("defer", true), ("fail", false)])?,
            skip: given.choice("onIncompatibleGroup", &[("fail", false), ("skip", true)])?,
            on_lost: given.choice(
                "onLostCommitMark",
                &[
                    ("fail", OnLost::Fail),
                    ("commit", OnLost::Commit),
                    ("skip", OnLost::Skip),
                ],
            )?,
            branch: given.text("branch")?,
            max_defer_age: given.duration("dynamicMaxDeferAge", 3_600, 1, AGE_CAP)?,
            table_refresh: given.duration("dynamicTableRefresh", 60, 0, AGE_CAP)?,
            commit_timeout: given.duration("dynamicCommitTimeout", 30, 1, AGE_CAP)?,
            commit_parallelism: given.count("dynamicCommitParallelism", 64, 1)?,
            catalog_max_in_flight: given.count("dynamicCatalogMaxInFlight", 32, 1)?,
            max_open_files: given.count("dynamicMaxOpenFiles", 64, 1)?,
            max_creates_per_minute: given.count("dynamicMaxTableCreatesPerMinute", 300, 1)?,
            max_tables: given.count("dynamicMaxTables", 10_000, 1)?,
            max_columns: given.count("dynamicMaxColumnsPerTable", 1_000, 1)?,
            max_namespace_depth: given.count("dynamicMaxNamespaceDepth", 4, 0)?,
            catalog,
            namespace,
        })
    }

    /// The router of the rows' table names.
    pub(crate) fn router(&self) -> Router {
        Router::new(
            self.namespace.clone(),
            self.max_namespace_depth,
            self.dead_letter.clone(),
        )
    }

    /// The rules for committing a group.
    pub(crate) fn commit_rules(&self) -> group::Rules {
        group::Rules {
            parallel: self.commit_parallelism,
            timeout: self.commit_timeout,
            defer: self.defer,
            skip: self.skip,
        }
    }
}

/// The user's options, by lower-case name. What was read is taken out.
struct Given<'a> {
    left: BTreeMap<String, (&'a str, &'a OptionValue)>,
}

impl<'a> Given<'a> {
    fn new(options: &'a BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let mut left = BTreeMap::new();
        for (key, value) in options {
            // The keys of table properties keep their case, and two may differ only in it.
            let name = match property_key(key) {
                Some(property) => format!("{TABLE_PROPERTY}{property}"),
                None => key.to_ascii_lowercase(),
            };
            if left.insert(name, (key.as_str(), value)).is_some() {
                return Err(invalid(key, value, "the option is set twice"));
            }
        }
        Ok(Self { left })
    }

    fn take(&mut self, name: &str) -> Option<(&'a str, &'a OptionValue)> {
        self.left.remove(&name.to_ascii_lowercase())
    }

    /// The option's text, without the spaces around it; never empty.
    fn text(&mut self, name: &str) -> Result<Option<String>, KrishivError> {
        let Some((_, value)) = self.take(name) else {
            return Ok(None);
        };
        let text = plain(name, value)?.trim();
        if text.is_empty() {
            return Err(invalid(name, value, "it is empty"));
        }
        Ok(Some(text.to_owned()))
    }

    fn required(&mut self, name: &str) -> Result<String, KrishivError> {
        self.text(name)?
            .ok_or_else(|| wrong(name, "", "the dynamic sink needs this option"))
    }

    /// One of `choices`, in any case; the first is the default.
    fn choice<T: Copy>(&mut self, name: &str, choices: &[(&str, T)]) -> Result<T, KrishivError> {
        let names = || {
            let quoted: Vec<_> = choices.iter().map(|(n, _)| format!("`{n}`")).collect();
            format!("expected {}", quoted.join(" or "))
        };
        let text = self.text(name)?;
        let found = match &text {
            None => choices.first(),
            Some(t) => choices.iter().find(|(n, _)| n.eq_ignore_ascii_case(t)),
        };
        found
            .map(|(_, value)| *value)
            .ok_or_else(|| wrong(name, text.as_deref().unwrap_or_default(), &names()))
    }

    fn count(&mut self, name: &str, default: usize, min: usize) -> Result<usize, KrishivError> {
        let Some(text) = self.text(name)? else {
            return Ok(default);
        };
        match text.parse() {
            Ok(n) if (min..=MAX_LIMIT).contains(&n) => Ok(n),
            _ => {
                let reason = format!("expected a whole number from {min} to {MAX_LIMIT}");
                Err(wrong(name, &text, &reason))
            }
        }
    }

    /// A duration; `default` is in seconds, `min` in milliseconds.
    fn duration(
        &mut self,
        name: &str,
        default: u64,
        min: u64,
        max: Duration,
    ) -> Result<Duration, KrishivError> {
        let Some(text) = self.text(name)? else {
            return Ok(Duration::from_secs(default));
        };
        let Some(found) = parse_duration(&text) else {
            return Err(wrong(
                name,
                &text,
                "expected a duration such as `30s` or `5m`",
            ));
        };
        if found < Duration::from_millis(min) {
            return Err(wrong(name, &text, "it has to be at least one millisecond"));
        }
        if found > max {
            let hours = max.as_secs() / 3_600;
            return Err(wrong(name, &text, &format!("it can be at most {hours}h")));
        }
        Ok(found)
    }

    /// The `dynamic…` options that nothing has read, as the user wrote them.
    fn unknown(&self) -> Vec<String> {
        let ours = self.left.iter().filter(|(k, _)| k.starts_with("dynamic"));
        ours.map(|(_, (key, _))| (*key).to_owned()).collect()
    }
}

/// The `<key>` of `dynamicTableProperty.<key>`.
fn property_key(option: &str) -> Option<&str> {
    let (start, key) = option.split_at_checked(TABLE_PROPERTY.len())?;
    start.eq_ignore_ascii_case(TABLE_PROPERTY).then_some(key)
}

fn namespace(given: &mut Given<'_>) -> Result<(String, Vec<String>), KrishivError> {
    const NAME: &str = "dynamicNamespace";
    let text = given.required(NAME)?;
    let mut parts = name_parts(&text)
        .map_err(|e| wrong(NAME, &text, &e.to_string()))?
        .into_iter();
    match parts.next() {
        Some(catalog) if parts.len() > 0 => Ok((catalog, parts.collect())),
        // Every namespace of the catalog would be open to the source's writers.
        _ => Err(wrong(
            NAME,
            &text,
            "expected a catalog and a namespace, as in `lake.events`",
        )),
    }
}

fn payload(given: &mut Given<'_>, table_column: &str) -> Result<Option<Payload>, KrishivError> {
    const PAYLOAD: &str = "dynamicPayloadColumn";
    const SCHEMA: &str = "dynamicSchemaColumn";
    let (payload, schema) = match (given.text(PAYLOAD)?, given.text(SCHEMA)?) {
        (None, None) => return Ok(None),
        (Some(payload), Some(schema)) => (payload, schema),
        (Some(set), None) => return Err(wrong(PAYLOAD, &set, "it needs `dynamicSchemaColumn`")),
        (None, Some(set)) => return Err(wrong(SCHEMA, &set, "it needs `dynamicPayloadColumn`")),
    };
    // Two names that differ only in case can be two columns in a case-sensitive session.
    if payload == table_column {
        return Err(wrong(
            PAYLOAD,
            &payload,
            "`dynamicTableColumn` names the same column",
        ));
    }
    if schema == table_column || schema == payload {
        return Err(wrong(
            SCHEMA,
            &schema,
            "another option names the same column",
        ));
    }
    Ok(Some(Payload { payload, schema }))
}

fn partition_by(given: &mut Given<'_>) -> Result<Vec<FieldTransform>, KrishivError> {
    const NAME: &str = "dynamicPartitionBy";
    given.text(NAME)?.map_or_else(
        || Ok(Vec::new()),
        |text| partition_by::parse(&text).map_err(|reason| wrong(NAME, &text, &reason)),
    )
}

fn require_property(given: &mut Given<'_>) -> Result<Option<(String, String)>, KrishivError> {
    const NAME: &str = "dynamicRequireTableProperty";
    let Some(text) = given.text(NAME)? else {
        return Ok(None);
    };
    let (key, value) = text.split_once('=').unwrap_or((&text, ""));
    let (key, value) = (key.trim(), value.trim());
    if key.is_empty() || value.is_empty() {
        return Err(wrong(NAME, &text, "expected `key=value`"));
    }
    if key.starts_with(OWN_PROPERTIES) {
        return Err(wrong(
            NAME,
            &text,
            "properties that start with `krishiv.` are the sink's own",
        ));
    }
    Ok(Some((key.to_owned(), value.to_owned())))
}

/// `dynamicTableProperty.<key>` and the required property, which created tables get as well.
fn table_properties(
    given: &mut Given<'_>,
    required: Option<&(String, String)>,
) -> Result<BTreeMap<String, String>, KrishivError> {
    let mut found = BTreeMap::new();
    let set = |name: &String| name.starts_with(TABLE_PROPERTY);
    let names: Vec<_> = given.left.keys().filter(|n| set(n)).cloned().collect();
    for name in names {
        let Some((option, value)) = given.left.remove(&name) else {
            continue;
        };
        let key = property_key(option).unwrap_or_default().trim();
        let text = plain(option, value)?;
        if key.is_empty() {
            return Err(wrong(option, text, "the name of the property is missing"));
        }
        if key.starts_with(OWN_PROPERTIES) {
            return Err(wrong(
                option,
                text,
                "properties that start with `krishiv.` are the sink's own",
            ));
        }
        if required.is_some_and(|(k, v)| k == key && v != text) {
            return Err(wrong(
                option,
                text,
                "`dynamicRequireTableProperty` asks for another value",
            ));
        }
        found.insert(key.to_owned(), text.to_owned());
    }
    found.extend(required.cloned());
    Ok(found)
}

fn dead_letter(given: &mut Given<'_>, catalog: &str) -> Result<Option<Target>, KrishivError> {
    const NAME: &str = "dynamicDeadLetterTable";
    let Some(text) = given.text(NAME)? else {
        return Ok(None);
    };
    let mut parts = name_parts(&text).map_err(|e| wrong(NAME, &text, &e.to_string()))?;
    let table = parts.pop().unwrap_or_default();
    if parts.len() < 2 {
        let reason = "expected a catalog, a namespace and a table, as in `lake.events.refused`";
        return Err(wrong(NAME, &text, reason));
    }
    let first = parts.remove(0);
    if first != catalog {
        return Err(wrong(
            NAME,
            &text,
            "it has to be in the catalog of `dynamicNamespace`",
        ));
    }
    Ok(Some(Target {
        namespace: parts,
        table,
    }))
}

/// Spark's `JavaUtils.timeStringAsMs`: a number with an optional unit, milliseconds by default.
fn parse_duration(text: &str) -> Option<Duration> {
    let text = text.to_ascii_lowercase();
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (digits, unit) = text.split_at(split);
    let n: u64 = digits.parse().ok()?;
    let ms = match unit {
        "" | "ms" => n,
        "us" => n / 1_000,
        "s" => n.checked_mul(1_000)?,
        "m" | "min" => n.checked_mul(60_000)?,
        "h" => n.checked_mul(3_600_000)?,
        "d" => n.checked_mul(86_400_000)?,
        _ => return None,
    };
    Some(Duration::from_millis(ms))
}

fn plain<'a>(name: &str, value: &'a OptionValue) -> Result<&'a str, KrishivError> {
    value
        .as_plain()
        .ok_or_else(|| invalid(name, value, "a secret is not allowed here"))
}

/// The error for `value`, which it shows only when that is not a secret.
fn invalid(name: &str, value: &OptionValue, reason: &str) -> KrishivError {
    wrong(name, value.as_plain().unwrap_or("<secret>"), reason)
}

/// The refusal of `value` for the option `name`.
pub(crate) fn wrong(name: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{name}\""),
        format: "\"iceberg\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
