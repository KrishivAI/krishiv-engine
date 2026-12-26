// SPDX-License-Identifier: Apache-2.0
//! Tables named by their path in SQL: `` delta.`/path` `` and `` hudi.`/path` `` (no catalog entry).

/// Whether the second part of `` delta.`<part>` `` or `` hudi.`<part>` `` names a table by path: delta-spark's
/// `DeltaTableUtils.isValidPath`, Hadoop's `Path.isAbsolute` (the path after an optional
/// `scheme:` and `//authority` starts with `/`). Anything else is a table name
/// (`INSERT-PATH.json` `refused`: `no_slash`, `relative_path` are `TABLE_OR_VIEW_NOT_FOUND`).
pub(super) fn is_table_path(part: &str) -> bool {
    is_table_path_on(part, cfg!(windows))
}

/// [`is_table_path`] with the platform named. On Windows a drive path (`C:\Users\t`, `C:/Users/t`) is
/// absolute as Hadoop reads it there, where elsewhere `C:` would be a one-letter scheme.
fn is_table_path_on(part: &str, windows: bool) -> bool {
    if windows && matches!(part.as_bytes(), [d, b':', b'\\' | b'/', ..] if d.is_ascii_alphabetic())
    {
        return true;
    }
    let rest = match part.split_once(':') {
        Some((scheme, rest))
            if scheme.starts_with(|c: char| c.is_ascii_alphabetic())
                && scheme
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) =>
        {
            rest
        }
        _ => part,
    };
    let path = match rest.strip_prefix("//") {
        Some(authority_and_path) => authority_and_path
            .find('/')
            .map_or("", |i| &authority_and_path[i..]),
        None => rest,
    };
    path.starts_with('/')
}

#[cfg(test)]
mod tests {
    use super::{is_table_path, is_table_path_on};

    #[test]
    fn a_table_path_is_absolute_as_hadoop_reads_it() {
        for path in [
            "/p",
            "/p/",
            "file:/p",
            "file:///p",
            "s3://bucket/k",
            "abfss://c@a.host/k",
        ] {
            assert!(is_table_path(path), "{path}");
        }
        for name in [
            "t",
            "a/b",
            "rel/dir",
            "file:rel/x",
            "s3://bucket",
            "1x:/p",
            ":/p",
        ] {
            assert!(!is_table_path(name), "{name}");
        }
    }

    #[test]
    fn a_windows_drive_path_is_a_table_path_only_on_windows() {
        for path in ["C:\\Users\\t\\d", "C:/Users/t/d", "d:\\x"] {
            assert!(is_table_path_on(path, true), "{path}");
        }
        assert!(!is_table_path_on("C:\\Users\\t", false));
        assert!(!is_table_path_on("C:rel", true));
        assert!(!is_table_path_on("ab:\\x", true));
    }
}
