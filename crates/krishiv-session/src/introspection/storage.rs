// SPDX-License-Identifier: Apache-2.0
//! The storage rows of DESCRIBE and SHOW TABLE EXTENDED, and the redaction of option values.

use crate::store::CatalogTable;

/// What stands for a value that is not printed.
pub(super) const REDACTED: &str = "*********(redacted)";

/// Spark's `spark.redaction.regex` default, `(?i)secret|password|token|access[.]key`, applied to the key.
pub(super) fn redact<'a>(key: &str, value: &'a str) -> &'a str {
    let k = key.to_lowercase();
    if ["secret", "password", "token", "access.key"]
        .iter()
        .any(|w| k.contains(w))
    {
        REDACTED
    } else {
        value
    }
}

/// `Num Buckets`, `Bucket Columns` and `Sort Columns` of a bucketed table (`BucketSpec.toLinkedHashMap`).
pub(super) fn bucket_rows(t: &CatalogTable) -> Vec<(String, String)> {
    let Some(b) = &t.layout.bucket else {
        return Vec::new();
    };
    let list = |names: &[String]| {
        format!(
            "[{}]",
            names
                .iter()
                .map(|n| format!("`{}`", n.replace('`', "``")))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    vec![
        ("Num Buckets".to_owned(), b.num_buckets.to_string()),
        ("Bucket Columns".to_owned(), list(&b.columns)),
        ("Sort Columns".to_owned(), list(&b.sort_columns)),
    ]
}

/// `Location` and `Storage Properties` (`CatalogStorageFormat.toLinkedHashMap`) at `location`.
pub(super) fn storage_rows(t: &CatalogTable, location: &std::path::Path) -> Vec<(String, String)> {
    // A connector's table has no location, and all its option values are sensitive (ADR 0065).
    let connector = crate::table_commands::connector_tables::is_connector_table(t);
    let mut rows = Vec::new();
    if !connector {
        rows.push((
            "Location".to_owned(),
            krishiv_exec::files::file_display(location),
        ));
    }
    let options = &t.options;
    if !options.is_empty() {
        rows.push((
            "Storage Properties".to_owned(),
            format!(
                "[{}]",
                options
                    .iter()
                    .map(|(k, v)| {
                        let shown = if connector { REDACTED } else { redact(k, v) };
                        format!("{k}={shown}")
                    })
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    rows
}
