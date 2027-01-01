// SPDX-License-Identifier: Apache-2.0
//! Protobuf encoding of the messages an ORC file ends with. The reader's structs (`orc::proto`)
//! only decode; the few messages a writer needs are built field by field, by tag.

/// Wire type of varints.
const VARINT: u64 = 0;
/// Wire type of 8-byte values.
const FIXED64: u64 = 1;
/// Wire type of strings, bytes, messages and packed lists.
const DELIMITED: u64 = 2;

/// A message being built. Fields are written in the order of the calls.
#[derive(Debug, Default, Clone, PartialEq)]
pub(super) struct Message(Vec<u8>);

impl Message {
    /// Bytes held.
    pub(super) fn held_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.0.capacity()
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.0.push(v.to_le_bytes()[0] | 0x80);
            v >>= 7;
        }
        self.0.push(v.to_le_bytes()[0]);
    }

    fn key(&mut self, tag: u32, wire: u64) {
        self.varint(u64::from(tag) << 3 | wire);
    }

    /// An unsigned integer, enum or bool field.
    pub(super) fn uint(&mut self, tag: u32, v: u64) -> &mut Self {
        self.key(tag, VARINT);
        self.varint(v);
        self
    }

    /// A `sint32` or `sint64` field (zigzag).
    pub(super) fn sint(&mut self, tag: u32, v: i64) -> &mut Self {
        self.uint(tag, (v << 1 ^ v >> 63).cast_unsigned())
    }

    /// A `double` field.
    pub(super) fn double(&mut self, tag: u32, v: f64) -> &mut Self {
        self.key(tag, FIXED64);
        self.0.extend_from_slice(&v.to_le_bytes());
        self
    }

    /// A `string` or `bytes` field.
    pub(super) fn bytes(&mut self, tag: u32, v: &[u8]) -> &mut Self {
        self.key(tag, DELIMITED);
        self.varint(v.len() as u64);
        self.0.extend_from_slice(v);
        self
    }

    /// An embedded message field.
    pub(super) fn message(&mut self, tag: u32, v: &Self) -> &mut Self {
        self.bytes(tag, &v.0)
    }

    /// A packed list of unsigned integers.
    pub(super) fn packed(&mut self, tag: u32, values: impl IntoIterator<Item = u64>) -> &mut Self {
        let mut list = Self::default();
        for v in values {
            list.varint(v);
        }
        self.message(tag, &list)
    }

    /// The encoded message.
    pub(super) fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::Message;
    use crate::orc::proto;
    use crate::orc::proto::wire::Decode;

    /// What is written reads back through the reader's decoder.
    #[test]
    fn the_reader_decodes_what_is_written() {
        let mut int = Message::default();
        int.sint(1, i64::MIN).sint(2, i64::MAX).sint(3, -1);
        let mut column = Message::default();
        column.uint(1, 300).message(2, &int).uint(10, 1);
        let c = proto::ColumnStatistics::decode(column.as_bytes()).unwrap();
        assert_eq!(c.number_of_values, Some(300));
        assert_eq!(c.has_null, Some(true));
        let i = c.int_statistics.unwrap();
        assert_eq!(
            (i.minimum, i.maximum, i.sum),
            (Some(i64::MIN), Some(i64::MAX), Some(-1))
        );

        let mut ty = Message::default();
        ty.uint(1, 12)
            .packed(2, [1, 200])
            .bytes(3, b"a")
            .bytes(3, "é".as_bytes());
        let t = proto::Type::decode(ty.as_bytes()).unwrap();
        assert_eq!(t.subtypes, [1, 200]);
        assert_eq!(t.field_names, ["a", "é"]);
    }

    #[test]
    fn doubles_are_little_endian() {
        let mut m = Message::default();
        m.double(1, 1.5);
        assert_eq!(m.as_bytes(), [9, 0, 0, 0, 0, 0, 0, 0xf8, 0x3f]);
    }
}
