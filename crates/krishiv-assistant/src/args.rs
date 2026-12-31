// SPDX-License-Identifier: Apache-2.0
//! Reading the arguments a model sends with a tool call. A model invents names and types, so every
//! mistake is answered with a text it can correct itself from.

use serde_json::{Map, Value, json};

/// The JSON error of a bad argument, in the shape of an engine error.
fn invalid(message: &str) -> String {
    format!(
        "{}\n",
        json!({"error_class": "INVALID_PARAMETER_VALUE", "message": message})
    )
}

/// The arguments of one call, after a check that the tool knows all of them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Args<'a>(&'a Map<String, Value>);

impl<'a> Args<'a> {
    pub(crate) fn new(args: &'a Map<String, Value>, known: &[&str]) -> Result<Self, String> {
        match args.keys().find(|key| !known.contains(&key.as_str())) {
            Some(key) => Err(invalid(&format!("unknown argument `{key}`"))),
            None => Ok(Self(args)),
        }
    }

    /// The value of `key`; a JSON `null` counts as left out.
    fn value(&self, key: &str) -> Option<&'a Value> {
        self.0.get(key).filter(|value| !value.is_null())
    }

    pub(crate) fn text(&self, key: &str) -> Result<Option<&'a str>, String> {
        self.value(key)
            .map(|value| {
                value
                    .as_str()
                    .ok_or_else(|| invalid(&format!("`{key}` must be a string")))
            })
            .transpose()
    }

    pub(crate) fn required_text(&self, key: &str) -> Result<&'a str, String> {
        self.text(key)?
            .ok_or_else(|| invalid(&format!("`{key}` is required")))
    }

    pub(crate) fn count(&self, key: &str) -> Result<Option<usize>, String> {
        self.value(key)
            .map(|value| {
                value
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| invalid(&format!("`{key}` must be a non-negative integer")))
            })
            .transpose()
    }

    pub(crate) fn seconds(&self, key: &str) -> Result<Option<f64>, String> {
        self.value(key)
            .map(|value| {
                value
                    .as_f64()
                    .filter(|s| s.is_finite() && *s > 0.0)
                    .ok_or_else(|| invalid(&format!("`{key}` must be a positive number")))
            })
            .transpose()
    }
}

/// The JSON schema of a tool's arguments: `(name, type, description)` each.
pub(crate) fn schema(props: &[(&str, &str, &str)], required: &[&str]) -> Map<String, Value> {
    let properties: Map<String, Value> = props
        .iter()
        .map(|(name, kind, description)| {
            (
                (*name).to_owned(),
                json!({"type": kind, "description": description}),
            )
        })
        .collect();
    let mut map = Map::new();
    map.insert("type".to_owned(), json!("object"));
    map.insert("properties".to_owned(), Value::Object(properties));
    map.insert("required".to_owned(), json!(required));
    map.insert("additionalProperties".to_owned(), json!(false));
    map
}
