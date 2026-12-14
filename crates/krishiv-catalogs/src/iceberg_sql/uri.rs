// SPDX-License-Identifier: Apache-2.0
//! The `uri` of a SQL catalog: SQLAlchemy's `sqlite:///path`, read the way SQLAlchemy reads it, so PyIceberg's
//! `SqlCatalog` given the same `uri` opens the same file, or the `jdbc:sqlite:path` that Iceberg Java's `JdbcCatalog`
//! (and Spark through it) is given.

use std::path::PathBuf;

/// The file a SQLite URI names. For SQLAlchemy's form, it is: what follows `sqlite:///`, so `sqlite:///catalog.db` is `catalog.db`
/// (relative to the working directory) and `sqlite:////var/lib/catalog.db` is `/var/lib/catalog.db`; for the JDBC
/// form, what follows `jdbc:sqlite:` (`jdbc:sqlite:/var/lib/catalog.db`).
///
/// # Errors
/// The reason, as a sentence fragment, when `uri` is not a SQLite URI naming one file: another scheme or driver, a
/// database in memory (`sqlite://`, `sqlite:///:memory:`), a path SQLite would read as its own `file:` URI, or query parameters, a fragment or percent escapes, which
/// SQLAlchemy and this catalog might read differently.
pub fn sqlite_path(uri: &str) -> Result<PathBuf, &'static str> {
    if let Some(rest) = uri.strip_prefix("jdbc:sqlite:") {
        return jdbc_path(rest);
    }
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
    if rest.starts_with("file:") {
        // SQLite would read `file:...` as its own URI (an in-memory database for `file::memory:`), not as a file name.
        return Err(
            "the path is a SQLite file: URI, which this catalog does not read; write sqlite:///path/to/catalog.db",
        );
    }
    if rest.contains(['?', '#', '%']) {
        return Err(
            "the URI has query parameters, a fragment or percent escapes, which this catalog does not read",
        );
    }
    Ok(PathBuf::from(rest))
}

/// The file of a `jdbc:sqlite:` URL (the sqlite-jdbc driver's form).
fn jdbc_path(rest: &str) -> Result<PathBuf, &'static str> {
    if rest.is_empty() || rest == ":memory:" || rest.starts_with(":resource:") {
        return Err(
            "an in-memory SQLite database is not shared; give a file as jdbc:sqlite:/path/to/catalog.db",
        );
    }
    if rest.starts_with("file:") || rest.contains(['?', '#', '%']) {
        return Err(
            "the URL is a file: URI or has parameters, which this catalog does not read; write jdbc:sqlite:/path/to/catalog.db",
        );
    }
    Ok(PathBuf::from(rest))
}
