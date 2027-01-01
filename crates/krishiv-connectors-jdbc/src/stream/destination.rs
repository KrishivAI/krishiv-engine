// SPDX-License-Identifier: Apache-2.0
//! Where staged rows are to go, written in front of the rows of each prepared transaction.
//!
//! Only the mark row of the server, table and mark table a group was staged for can say whether the
//! group is committed. A restart that writes elsewhere would find no mark there and apply the rows a
//! second time, so it compares this first.
//!
//! Since format version 2 a payload starts with the object ids of the target and of the mark table,
//! each `u32`, then the server's place, the target's name and the mark table's name, each a length
//! `u16` and UTF-8 text; the rows follow (`stream/stage.rs`). Integers are little-endian. A payload of
//! version 1 names no destination.

use std::fmt;

use super::stage::{StageError, array, take};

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
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "table {} (object id {}) at {} with mark table {} (object id {})",
            self.target_name, self.target_oid, self.place, self.mark_table, self.mark_oid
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
    }

    /// `rows` with this in front.
    ///
    /// # Errors
    /// [`StageError::Damaged`] when a name is too long for the format.
    pub fn frame(&self, rows: &[u8]) -> Result<Vec<u8>, StageError> {
        let mut out = self.target_oid.to_le_bytes().to_vec();
        out.extend(self.mark_oid.to_le_bytes());
        for text in [&self.place, &self.target_name, &self.mark_table] {
            let length =
                u16::try_from(text.len()).map_err(|_| StageError::Damaged("a name is too long"))?;
            out.extend(length.to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        out.extend_from_slice(rows);
        Ok(out)
    }

    /// The destination in front of a payload, and the bytes of its rows.
    ///
    /// # Errors
    /// [`StageError::Damaged`].
    pub fn split(mut bytes: &[u8]) -> Result<(Self, &[u8]), StageError> {
        let from = &mut bytes;
        let target_oid = u32::from_le_bytes(array(from)?);
        let mark_oid = u32::from_le_bytes(array(from)?);
        let mut text = || {
            let length = usize::from(u16::from_le_bytes(array(from)?));
            std::str::from_utf8(take(from, length)?)
                .map(str::to_owned)
                .map_err(|_| StageError::Damaged("a name is not text"))
        };
        let (place, target_name, mark_table) = (text()?, text()?, text()?);
        let destination = Self {
            target_oid,
            mark_oid,
            place,
            target_name,
            mark_table,
        };
        Ok((destination, bytes))
    }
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
        }
    }

    #[test]
    fn a_framed_payload_reads_back_and_a_cut_one_is_damaged() {
        let framed = destination().frame(b"rows").unwrap();
        let (read, rows) = Destination::split(&framed).unwrap();
        assert_eq!((read, rows), (destination(), &b"rows"[..]));
        for cut in 0..framed.len() - 4 {
            assert!(Destination::split(&framed[..cut]).is_err(), "{cut}");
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
    }
}
