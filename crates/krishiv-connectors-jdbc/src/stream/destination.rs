// SPDX-License-Identifier: Apache-2.0
//! Where staged rows are to go and what they mean there, written in front of the rows of each prepared
//! transaction.
//!
//! Only the mark row of the server, table and mark table a group was staged for can say whether the
//! group is committed. A restart that writes elsewhere would find no mark there and apply the rows a
//! second time, so it compares this first. A restart with another key or delete column would apply the
//! same bytes as other changes, so it compares that too.
//!
//! Since format version 2 a payload starts with the object ids of the target and of the mark table,
//! each `u32`, then the server's place, the target's name and the mark table's name, each a length
//! `u16` and UTF-8 text. Version 3 adds the scope of the mark row, a text of the same form, and the
//! [`Meaning`]: whether the last column marks deleted rows (`u8`), the number of key columns (`u16`) and
//! their names. The rows follow (`stream/stage.rs`). Integers are little-endian. A payload of version 1
//! has the rows alone.

use std::fmt;

use super::stage::{FORMAT, OLDEST, StageError, array, take};

/// The table a group of rows is committed to, and the mark that says so. Holds no secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Destination {
    /// The object id of the target table.
    pub target_oid: u32,
    /// The object id of the mark table: one that was dropped and made again holds no mark.
    pub mark_oid: u32,
    /// The server and database, without user, password or options.
    pub place: String,
    /// The target's quoted name.
    pub target_name: String,
    /// The mark table's quoted name.
    pub mark_table: String,
    /// What the mark row belongs to.
    pub scope: String,
}

/// How staged rows change the table. The names of the columns are in the rows themselves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Meaning {
    /// Whether the last staged column marks deleted rows and is not written.
    pub delete: bool,
    /// The key columns, in the order of the written ones.
    pub key: Vec<String>,
}

impl fmt::Display for Meaning {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.key.is_empty() {
            f.write_str("without an upsertKey")?;
        } else {
            write!(f, "with upsertKey ({})", self.key.join(", "))?;
        }
        f.write_str(if self.delete {
            " and with a deleteColumn"
        } else {
            " and without a deleteColumn"
        })
    }
}

/// What a payload holds.
#[derive(Debug, PartialEq, Eq)]
pub struct Framed<'a> {
    /// Where the rows were to go; version 1 does not say.
    pub destination: Option<Destination>,
    /// What they mean; versions before 3 do not say.
    pub meaning: Option<Meaning>,
    /// The bytes of the rows.
    pub rows: &'a [u8],
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "table {} (object id {}) at {} with mark table {} (object id {}, scope {})",
            self.target_name,
            self.target_oid,
            self.place,
            self.mark_table,
            self.mark_oid,
            self.scope
        )
    }
}

impl Destination {
    /// Whether the mark of `other` speaks for rows staged for this one. A renamed table is the same.
    #[must_use]
    pub fn same_mark(&self, other: &Self) -> bool {
        self.target_oid == other.target_oid
            && self.mark_oid == other.mark_oid
            && self.place == other.place
            && self.scope == other.scope
    }

    /// `rows` with this and their `meaning` in front.
    ///
    /// # Errors
    /// [`StageError::Damaged`] when a name or the key is too long for the format.
    pub fn frame(&self, meaning: &Meaning, rows: &[u8]) -> Result<Vec<u8>, StageError> {
        let mut out = self.target_oid.to_le_bytes().to_vec();
        out.extend(self.mark_oid.to_le_bytes());
        for text in [
            &self.place,
            &self.target_name,
            &self.mark_table,
            &self.scope,
        ] {
            put(&mut out, text)?;
        }
        out.push(u8::from(meaning.delete));
        let keys = u16::try_from(meaning.key.len())
            .map_err(|_| StageError::Damaged("the key has too many columns"))?;
        out.extend(keys.to_le_bytes());
        for name in &meaning.key {
            put(&mut out, name)?;
        }
        out.extend_from_slice(rows);
        Ok(out)
    }

    /// Takes a payload of format `version` apart. Version 2 was written only for mark rows that belong
    /// to the `query`.
    ///
    /// # Errors
    /// [`StageError::Damaged`] and [`StageError::Version`].
    pub fn split<'a>(
        version: u8,
        mut bytes: &'a [u8],
        query: &str,
    ) -> Result<Framed<'a>, StageError> {
        if !(OLDEST..=FORMAT).contains(&version) {
            return Err(StageError::Version(version));
        }
        if version == OLDEST {
            return Ok(Framed {
                destination: None,
                meaning: None,
                rows: bytes,
            });
        }
        let from = &mut bytes;
        let mut destination = Self {
            target_oid: u32::from_le_bytes(array(from)?),
            mark_oid: u32::from_le_bytes(array(from)?),
            place: text(from)?,
            target_name: text(from)?,
            mark_table: text(from)?,
            scope: query.to_owned(),
        };
        let mut meaning = None;
        if version >= 3 {
            destination.scope = text(from)?;
            let delete = match array(from)? {
                [0] => false,
                [1] => true,
                [_] => return Err(StageError::Damaged("its delete flag is no flag")),
            };
            let keys = u16::from_le_bytes(array(from)?);
            let key = (0..keys).map(|_| text(from)).collect::<Result<_, _>>()?;
            meaning = Some(Meaning { delete, key });
        }
        Ok(Framed {
            destination: Some(destination),
            meaning,
            rows: bytes,
        })
    }
}

fn put(out: &mut Vec<u8>, text: &str) -> Result<(), StageError> {
    let length =
        u16::try_from(text.len()).map_err(|_| StageError::Damaged("a name is too long"))?;
    out.extend(length.to_le_bytes());
    out.extend_from_slice(text.as_bytes());
    Ok(())
}

fn text(from: &mut &[u8]) -> Result<String, StageError> {
    let length = usize::from(u16::from_le_bytes(array(from)?));
    std::str::from_utf8(take(from, length)?)
        .map(str::to_owned)
        .map_err(|_| StageError::Damaged("a name is not text"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn destination() -> Destination {
        Destination {
            target_oid: 7,
            mark_oid: 9,
            place: "postgresql://db:5432/app".into(),
            target_name: "\"public\".\"t\"".into(),
            mark_table: "\"public\".\"marks\"".into(),
            scope: "q".into(),
        }
    }

    fn meaning() -> Meaning {
        Meaning {
            delete: true,
            key: vec!["id".into(), "day".into()],
        }
    }

    #[test]
    fn a_framed_payload_reads_back_and_a_cut_one_is_damaged() {
        let framed = destination().frame(&meaning(), b"rows").unwrap();
        let read = Destination::split(FORMAT, &framed, "other").unwrap();
        assert_eq!(read.destination, Some(destination()));
        assert_eq!(read.meaning, Some(meaning()));
        assert_eq!(read.rows, b"rows");
        for cut in 0..framed.len() - 4 {
            assert!(
                Destination::split(FORMAT, &framed[..cut], "q").is_err(),
                "{cut}"
            );
        }
    }

    /// The bytes an engine with format 2 wrote.
    #[test]
    fn the_older_formats_are_still_read() {
        let mut old = vec![7, 0, 0, 0, 9, 0, 0, 0];
        for text in ["p", "t", "m"] {
            old.extend([1, 0]);
            old.extend(text.as_bytes());
        }
        old.extend(b"rows");
        let read = Destination::split(2, &old, "q").unwrap();
        let named = read.destination.unwrap();
        assert_eq!((named.target_oid, named.mark_oid), (7, 9));
        assert_eq!(
            [
                &*named.place,
                &*named.target_name,
                &*named.mark_table,
                &*named.scope
            ],
            ["p", "t", "m", "q"]
        );
        assert_eq!((read.meaning, read.rows), (None, &b"rows"[..]));

        let read = Destination::split(1, b"rows", "q").unwrap();
        assert_eq!((read.destination, read.rows), (None, &b"rows"[..]));
        for version in [0, FORMAT + 1] {
            assert!(matches!(
                Destination::split(version, &old, "q"),
                Err(StageError::Version(_))
            ));
        }
    }

    #[test]
    fn only_a_new_name_keeps_the_mark() {
        let old = destination();
        let changed = |change: fn(&mut Destination)| {
            let mut new = destination();
            change(&mut new);
            old.same_mark(&new)
        };
        assert!(changed(|d| d.target_name = "renamed".into()));
        assert!(!changed(|d| d.target_oid = 8));
        assert!(!changed(|d| d.place = "postgresql://other:5432/app".into()));
        assert!(changed(|d| d.mark_table = "renamed".into()));
        assert!(!changed(|d| d.mark_oid = 10));
        assert!(!changed(|d| d.scope = "pipeline/t".into()));
    }
}
