// SPDX-License-Identifier: Apache-2.0
//! The table that a row names. The name comes from data, so `dynamicNamespace` is a security
//! boundary: every accepted name is a table below it, and anything unclear is refused.

/// The longest part of a name, in bytes.
pub(crate) const MAX_PART_BYTES: usize = 255;

/// Iceberg's metadata tables: `t.<one of these>` reads as metadata of `t`.
const METADATA_TABLES: [&str; 16] = [
    "all_data_files",
    "all_delete_files",
    "all_entries",
    "all_files",
    "all_manifests",
    "data_files",
    "delete_files",
    "entries",
    "files",
    "history",
    "manifests",
    "metadata_log_entries",
    "partitions",
    "position_deletes",
    "refs",
    "snapshots",
];

/// Why a row's table name is refused. The row is a conflict: it goes to the dead letter table or
/// fails the query.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum NameError {
    /// The row has no table name.
    #[error("the table name is NULL")]
    Null,
    /// No name, or nothing between two dots.
    #[error("the table name has an empty part")]
    EmptyPart,
    /// A character that needs backquotes, or text next to a quoted part.
    #[error("the table name has the character {0:?} outside of backquotes")]
    Unquoted(char),
    /// A backquote without its pair.
    #[error("the table name has an open backquote")]
    OpenQuote,
    /// A control character, a path separator, or a part `.` or `..`.
    #[error("the table name has a part that is not allowed: {0:?}")]
    Forbidden(String),
    /// A part over [`MAX_PART_BYTES`].
    #[error("a part of the table name has {0} bytes, more than {MAX_PART_BYTES}")]
    TooLong(usize),
    /// A metadata table.
    #[error("the table name ends in the metadata table {0:?}")]
    MetadataTable(String),
    /// More namespace levels than `dynamicMaxNamespaceDepth`.
    #[error("the table name has {depth} namespace levels, more than {max}")]
    TooDeep {
        /// The levels of the name.
        depth: usize,
        /// The limit.
        max: usize,
    },
    /// The sink's own dead letter table.
    #[error("the table name is the dead letter table")]
    DeadLetter,
}

/// A table below the sink's namespace.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Target {
    /// The whole namespace; it starts with the sink's.
    pub(crate) namespace: Vec<String>,
    /// The table.
    pub(crate) table: String,
}

/// Resolves the names of one sink.
#[derive(Debug, Clone)]
pub(crate) struct Router {
    namespace: Vec<String>,
    max_depth: usize,
    dead_letter: Option<Target>,
}

impl Router {
    /// A router for tables below `namespace`, with at most `max_depth` namespace levels below it.
    pub(crate) fn new(
        namespace: Vec<String>,
        max_depth: usize,
        dead_letter: Option<Target>,
    ) -> Self {
        Self {
            namespace,
            max_depth,
            dead_letter,
        }
    }

    /// The table that `name` means.
    ///
    /// The dead letter table is compared without regard to case, because some catalogs fold it.
    pub(crate) fn resolve(&self, name: Option<&str>) -> Result<Target, NameError> {
        let mut parts = name_parts(name.ok_or(NameError::Null)?)?;
        let table = parts.pop().ok_or(NameError::EmptyPart)?;
        if METADATA_TABLES
            .iter()
            .any(|m| m.eq_ignore_ascii_case(&table))
        {
            return Err(NameError::MetadataTable(table));
        }
        if parts.len() > self.max_depth {
            return Err(NameError::TooDeep {
                depth: parts.len(),
                max: self.max_depth,
            });
        }
        let mut namespace = self.namespace.clone();
        namespace.append(&mut parts);
        let target = Target { namespace, table };
        if self
            .dead_letter
            .as_ref()
            .is_some_and(|d| d.folded() == target.folded())
        {
            return Err(NameError::DeadLetter);
        }
        Ok(target)
    }
}

impl Target {
    fn folded(&self) -> (Vec<String>, String) {
        let namespace = self.namespace.iter().map(|p| p.to_lowercase()).collect();
        (namespace, self.table.to_lowercase())
    }
}

/// The parts of a name, each of them allowed.
pub(crate) fn name_parts(name: &str) -> Result<Vec<String>, NameError> {
    let parts = parse(name)?;
    for part in &parts {
        check_part(part)?;
    }
    Ok(parts)
}

fn check_part(part: &str) -> Result<(), NameError> {
    if part.is_empty() {
        return Err(NameError::EmptyPart);
    }
    if part.len() > MAX_PART_BYTES {
        return Err(NameError::TooLong(part.len()));
    }
    // A catalog may build the table's location from the name.
    let path = part == "." || part == ".." || part.contains(['/', '\\']);
    if path || part.chars().any(char::is_control) {
        return Err(NameError::Forbidden(part.to_owned()));
    }
    Ok(())
}

/// Splits a name at its dots. A part is ASCII letters, digits and `_`, or anything in backquotes,
/// where two backquotes stand for one.
fn parse(name: &str) -> Result<Vec<String>, NameError> {
    let mut parts = Vec::new();
    let mut chars = name.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.next_if_eq(&'`').is_some() {
            loop {
                match chars.next() {
                    None => return Err(NameError::OpenQuote),
                    Some('`') if chars.next_if_eq(&'`').is_none() => break,
                    Some(c) => part.push(c),
                }
            }
        } else {
            while let Some(c) = chars.next_if(|c| c.is_ascii_alphanumeric() || *c == '_') {
                part.push(c);
            }
        }
        // An unknown character directly after a dot is reported as itself, not as an empty part.
        match chars.next() {
            Some('.') => parts.push(part),
            Some(c) => return Err(NameError::Unquoted(c)),
            None => {
                parts.push(part);
                return Ok(parts);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(namespace: &[&str], table: &str) -> Target {
        Target {
            namespace: namespace.iter().map(|&p| p.to_owned()).collect(),
            table: table.to_owned(),
        }
    }

    fn router() -> Router {
        let dead = target(&["lake", "events"], "rejected");
        Router::new(vec!["lake".into(), "events".into()], 2, Some(dead))
    }

    #[test]
    fn names_resolve_below_the_namespace() {
        for (name, expected) in [
            ("orders", target(&["lake", "events"], "orders")),
            ("eu.orders", target(&["lake", "events", "eu"], "orders")),
            ("a.b.t1", target(&["lake", "events", "a", "b"], "t1")),
            // Spelling out the sink's namespace does not leave it or repeat a table outside.
            ("lake.x", target(&["lake", "events", "lake"], "x")),
            ("`a-b`.`x``y`", target(&["lake", "events", "a-b"], "x`y")),
            ("`a.b`", target(&["lake", "events"], "a.b")),
            ("`100%2F`", target(&["lake", "events"], "100%2F")),
            ("`größe`", target(&["lake", "events"], "größe")),
        ] {
            assert_eq!(router().resolve(Some(name)), Ok(expected), "{name}");
        }
    }

    #[test]
    fn unclear_names_are_refused() {
        let forbidden = |p: &str| NameError::Forbidden(p.to_owned());
        for (name, expected) in [
            ("", NameError::EmptyPart),
            (".", NameError::EmptyPart),
            ("a..b", NameError::EmptyPart),
            ("a.", NameError::EmptyPart),
            (".a", NameError::EmptyPart),
            ("``", NameError::EmptyPart),
            ("a b", NameError::Unquoted(' ')),
            ("a-b", NameError::Unquoted('-')),
            ("`a`b", NameError::Unquoted('b')),
            ("a`b`", NameError::Unquoted('`')),
            ("größe", NameError::Unquoted('ö')),
            ("`a", NameError::OpenQuote),
            ("`..`.t", forbidden("..")),
            ("`.`", forbidden(".")),
            ("`../x`", forbidden("../x")),
            ("`a\\b`", forbidden("a\\b")),
            ("`a\u{1f}b`", forbidden("a\u{1f}b")),
            ("`a\nb`", forbidden("a\nb")),
            ("a.b.c.t", NameError::TooDeep { depth: 3, max: 2 }),
        ] {
            assert_eq!(router().resolve(Some(name)), Err(expected), "{name:?}");
        }
        assert_eq!(router().resolve(None), Err(NameError::Null));
    }

    #[test]
    fn a_part_has_at_most_255_bytes() {
        let longest = "a".repeat(MAX_PART_BYTES);
        assert!(router().resolve(Some(&longest)).is_ok());
        let longer = format!("{longest}a");
        assert_eq!(
            router().resolve(Some(&longer)),
            Err(NameError::TooLong(256))
        );
        // Bytes, not characters.
        let wide = format!("`{}`", "ö".repeat(128));
        assert_eq!(router().resolve(Some(&wide)), Err(NameError::TooLong(256)));
    }

    #[test]
    fn metadata_tables_and_the_dead_letter_table_are_refused() {
        for name in ["orders.snapshots", "orders.SNAPSHOTS", "files", "`refs`"] {
            let result = router().resolve(Some(name));
            assert!(matches!(result, Err(NameError::MetadataTable(_))), "{name}");
        }
        for name in ["rejected", "Rejected", "`rejected`"] {
            assert_eq!(router().resolve(Some(name)), Err(NameError::DeadLetter));
        }
        // The same table name in another namespace is an ordinary table.
        assert!(router().resolve(Some("eu.rejected")).is_ok());
    }
}
