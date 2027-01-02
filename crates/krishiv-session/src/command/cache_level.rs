// SPDX-License-Identifier: Apache-2.0
//! What `CACHE TABLE` reads from its statement: the storage level of its options and the name of
//! the relation it caches.

use krishiv_common::error::{KrishivError, KrishivInvalidStorageLevel, KrishivUnsupportedFeature};
use krishiv_sql::ast::{ExprKind, Literal, NumKind, TableOption};

use crate::StorageLevel;
use crate::session::Session;
use crate::store::CatalogStore;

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

impl Session {
    /// The name the cache knows the table `parts` by: a temporary view or table by its name, a
    /// permanent table as `namespace.name`. `None` when there is no such relation.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a permanent table's name while a declared catalog is
    /// current ([`Session::refuse_declared_current`]); [`Session::refuse_nested_name`]'s.
    pub(super) fn cache_key(&self, parts: &[String]) -> Result<Option<String>, KrishivError> {
        let env = self.query_env();
        let case_sensitive = env.analysis.conf.case_sensitive;
        let fold = |s: &str| {
            if case_sensitive {
                s.to_owned()
            } else {
                krishiv_types::fold_name(s)
            }
        };
        let store = &self.state.catalog.store;
        if let Some(view) = self.session_view(parts) {
            return Ok(Some(view.clone()));
        }
        self.refuse_nested_name(parts)?;
        match parts {
            [only] => {
                if self.state.catalog.exists(only, case_sensitive) {
                    return Ok(Some(only.clone()));
                }
                self.refuse_declared_current()?;
                let Ok(namespace) = self.stored_namespace() else {
                    return Ok(None);
                };
                Ok(store
                    .table(&namespace, &fold(only))
                    .map(|_| format!("{namespace}.{}", fold(only))))
            }
            [namespace, name]
                if namespace.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE)
                    && self
                        .state
                        .catalog
                        .exists(&crate::catalog::global_key(name), case_sensitive) =>
            {
                // The cache records a view by the last part of the name it was read by.
                Ok(Some(name.clone()))
            }
            [namespace, name] => {
                if !namespace.eq_ignore_ascii_case(crate::catalog::GLOBAL_NAMESPACE) {
                    self.refuse_declared_current()?;
                }
                if self.stored_namespace().is_err() {
                    return Ok(None);
                }
                Ok(store
                    .table(&fold(namespace), &fold(name))
                    .map(|_| format!("{}.{}", fold(namespace), fold(name))))
            }
            // `spark_catalog.ns.t`: the embedded table, whatever catalog is current.
            [catalog, namespace, name] if catalog.eq_ignore_ascii_case(crate::catalog::CATALOG) => {
                Ok(store
                    .table(&fold(namespace), &fold(name))
                    .map(|_| format!("{}.{}", fold(namespace), fold(name))))
            }
            _ => Ok(None),
        }
    }
}
