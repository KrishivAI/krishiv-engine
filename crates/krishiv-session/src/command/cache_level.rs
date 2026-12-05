// SPDX-License-Identifier: Apache-2.0
//! What `CACHE TABLE` reads from its statement: the storage level of its options and the name of
//! the relation it caches.

use krishiv_common::error::{KrishivError, KrishivInvalidStorageLevel, KrishivUnsupportedFeature};
use krishiv_sql::ast::{ExprKind, Literal, NumKind, TableOption};

use crate::StorageLevel;
use crate::session::Session;

/// `parts` as a multi-part table name, every part quoted.
pub(super) fn quoted_name(parts: &[String]) -> String {
    parts
        .iter()
        .map(|p| format!("`{}`", p.replace('`', "``")))
        .collect::<Vec<_>>()
        .join(".")
}

impl Session {
    /// The level of a `CACHE TABLE`: its `storageLevel` option (the key in any case, the value's
    /// text upper-cased, as Spark's `CacheTableExec`), else the session's default. Spark logs and
    /// ignores other options.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_STORAGE_LEVEL` for a value that names no level;
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a value that is no string, number or boolean.
    pub(super) fn cache_level_of(
        &self,
        options: &[TableOption],
    ) -> Result<StorageLevel, KrishivError> {
        let named = options.iter().rev().find(|o| {
            let key: Vec<&str> = o.key.parts.iter().map(|p| p.value.as_str()).collect();
            key.join(".").eq_ignore_ascii_case("storageLevel")
        });
        let Some(value) = named.and_then(|o| o.value.as_ref()) else {
            return Ok(StorageLevel::default_of(&self.state.conf.snapshot()));
        };
        let text = match &value.kind {
            ExprKind::Literal(
                Literal::String(text)
                | Literal::Number {
                    text,
                    kind: NumKind::Int | NumKind::Decimal,
                },
            ) => text.to_uppercase(),
            ExprKind::Literal(Literal::Boolean(value)) => value.to_string().to_uppercase(),
            _ => {
                return Err(KrishivUnsupportedFeature {
                    feature: "a storageLevel option that is not a string, number or boolean"
                        .to_owned(),
                }
                .into());
            }
        };
        // `from_name` trims, Spark's `StorageLevel.fromString` does not.
        StorageLevel::from_name(&text)
            .filter(|_| text.trim() == text)
            .ok_or_else(|| KrishivInvalidStorageLevel { level: text }.into())
    }
}
