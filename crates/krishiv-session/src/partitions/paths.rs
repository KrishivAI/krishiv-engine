// SPDX-License-Identifier: Apache-2.0
//! Partition directories: Spark's path escaping, the directory and name of a partition, and the partition a
//! directory stands for.

use std::path::{Path, PathBuf};

use super::same_name;

/// Spark's `escapePathName` (the partition directory escaping).
pub(crate) fn escape_path_name(s: &str) -> String {
    krishiv_io::partition::escape_partition_value(s)
}

/// Spark's `unescapePathName`: `%XX` (two hex digits) becomes that character.
pub(super) fn unescape_path_name(s: &str) -> String {
    let chars: Vec<char> = s.chars().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < chars.len() {
        if chars[i] == '%'
            && i + 2 < chars.len()
            && let (Some(h), Some(l)) = (chars[i + 1].to_digit(16), chars[i + 2].to_digit(16))
            && let Some(c) = char::from_u32(h * 16 + l)
        {
            out.push(c);
            i += 3;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

/// The directory of the partition `spec` below the table directory `root` (`ExternalCatalogUtils
/// .generatePartitionPath`): `<col>=<value>` per column, NULL and empty values as the default partition.
pub(crate) fn partition_path(root: &Path, spec: &[(String, String)]) -> PathBuf {
    let mut path = root.to_path_buf();
    for (k, v) in spec {
        path.push(format!(
            "{}={}",
            escape_path_name(k),
            krishiv_io::partition::partition_segment(Some(v))
        ));
    }
    path
}

/// `col=value/...` of a partition (Spark's partition name, as `SHOW PARTITIONS` lists it).
pub(super) fn partition_name(spec: &[(String, String)]) -> String {
    spec.iter()
        .map(|(k, v)| format!("{}={}", escape_path_name(k), escape_path_name(v)))
        .collect::<Vec<_>>()
        .join("/")
}

/// The spec of the partition directory `dir` (`col=value/...` below the table directory, escaped), when its
/// segments name the partition `columns` in order.
pub(crate) fn spec_of_dir(
    dir: &str,
    columns: &[String],
    case_sensitive: bool,
) -> Option<Vec<(String, String)>> {
    let segments: Vec<&str> = dir.split('/').collect();
    if segments.len() != columns.len() {
        return None;
    }
    segments
        .iter()
        .zip(columns)
        .map(|(segment, column)| {
            let (name, value) = segment.split_once('=')?;
            same_name(&unescape_path_name(name), column, case_sensitive)
                .then(|| (column.clone(), unescape_path_name(value)))
        })
        .collect()
}

/// Whether `path`, a directory under a table's `location`, is its own path in the table once links resolve: the
/// deepest part of it that exists resolves to the same place under the table's resolved root. A table root that does
/// not exist has nothing under it to delete or move.
pub(super) fn resolves_in_place(location: &Path, path: &Path) -> bool {
    let root = match std::fs::canonicalize(location) {
        Ok(r) => r,
        Err(e) => return e.kind() == std::io::ErrorKind::NotFound,
    };
    let mut existing = path;
    loop {
        match std::fs::canonicalize(existing) {
            Ok(real) => {
                return existing
                    .strip_prefix(location)
                    .is_ok_and(|rel| real == root.join(rel));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => match existing.parent() {
                Some(up) if up.starts_with(location) => existing = up,
                _ => return false,
            },
            Err(_) => return false,
        }
    }
}
