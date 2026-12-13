// SPDX-License-Identifier: Apache-2.0
//! The `sqlite:` URI of a SQL catalog, read the way SQLAlchemy reads it, so PyIceberg's `SqlCatalog` given the same
//! `uri` opens the same file.

use std::path::PathBuf;

/// The file a SQLAlchemy SQLite URI names: what follows `sqlite:///`, so `sqlite:///catalog.db` is `catalog.db`
/// (relative to the working directory) and `sqlite:////var/lib/catalog.db` is `/var/lib/catalog.db`.
///
/// # Errors
/// The reason, as a sentence fragment, when `uri` is not a SQLite URI naming one file: another scheme or driver, a
/// database in memory (`sqlite://`, `sqlite:///:memory:`), or query parameters, a fragment or percent escapes, which
/// SQLAlchemy and this catalog might read differently.
pub fn sqlite_path(uri: &str) -> Result<PathBuf, &'static str> {
    let Some(rest) = uri.strip_prefix("sqlite:///") else {
        if uri.starts_with("sqlite+") {
            return Err("a SQLite URI takes no driver; write sqlite:///path/to/catalog.db");
        }
        if uri.starts_with("sqlite://") {
            return Err(
                "an in-memory SQLite database is not shared; give a file as sqlite:///path/to/catalog.db",
            );
        }
        return Err("it is not a SQLite URI; write sqlite:///path/to/catalog.db");
    };
    if rest.is_empty() || rest == ":memory:" {
        return Err(
            "an in-memory SQLite database is not shared; give a file as sqlite:///path/to/catalog.db",
        );
    }
    if rest.contains(['?', '#', '%']) {
        return Err(
            "the URI has query parameters, a fragment or percent escapes, which this catalog does not read",
        );
    }
    Ok(PathBuf::from(rest))
}
