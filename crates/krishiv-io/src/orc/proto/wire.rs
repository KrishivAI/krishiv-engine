// SPDX-License-Identifier: Apache-2.0

//! A protobuf wire reader for ORC's metadata messages (postscript, footer, stripe footers, row
//! indexes, Bloom filter indexes). Krishiv's own in place of `prost`, which `xtask/layers.toml`
//! forbids under `krishiv-plan` (a dependent of this crate). The bytes are file input: every read is
//! bounded by the buffer, varints by ten bytes, and nesting by [`MAX_DEPTH`].

use std::cell::Cell;

/// The deepest message nesting decoded (ORC's messages nest at most three levels).
pub(crate) const MAX_DEPTH: usize = 32;

/// Why ORC metadata did not decode.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum ProtoError {
    /// The buffer ended inside a field.
    #[error("protobuf message truncated")]
    Truncated,
    /// A varint longer than ten bytes.
    #[error("protobuf varint too long")]
    BadVarint,
    /// A field number of 0 or a wire type that is not 0, 1, 2 or 5.
    #[error("invalid protobuf field key {0}")]
    BadKey(u64),
    /// A known field with a wire type its type cannot have.
    #[error("protobuf field {tag} has wire type {wire}")]
    WrongWireType {
        /// The field number.
        tag: u32,
        /// The wire type found.
        wire: u8,
    },
    /// A string field that is not UTF-8.
    #[error("protobuf string field is not UTF-8")]
    InvalidUtf8,
    /// More messages and repeated values than the decode's budget: each
    /// becomes a struct or a vector entry many times its encoded size, so a
    /// small section that inflates well cannot fill memory with them.
    #[error("protobuf section holds more than {0} messages and repeated values")]
    TooManyElements(u64),
    /// The decoded structs, vectors and strings would take more than this many
    /// bytes of memory: a footer of many small messages, each a few bytes on the
    /// wire and a hundred or more in memory, is refused by what it builds.
    #[error("protobuf section decodes to more than {0} bytes of structs and values")]
    TooManyBytes(u64),
    /// Messages nested deeper than [`MAX_DEPTH`].
    #[error("protobuf messages nest deeper than {MAX_DEPTH}")]
    TooDeep,
    /// An enum field holding a value its enum does not name (a newer writer's, or corruption).
    #[error("protobuf field {tag} holds unknown enum value {value}")]
    UnknownEnum {
        /// The field number.
        tag: u32,
        /// The value found.
        value: i32,
    },
}

/// Wire type 0.
pub(crate) const VARINT: u8 = 0;
/// Wire type 1.
pub(crate) const FIXED64: u8 = 1;
/// Wire type 2.
pub(crate) const LEN: u8 = 2;
/// Wire type 5.
pub(crate) const FIXED32: u8 = 5;

/// A message decoded field by field.
pub(crate) trait Decode: Default {
    /// Reads field `tag` (wire type `wire`) into `self`, or skips it when unknown.
    fn merge_field(&mut self, tag: u32, wire: u8, r: &mut Wire<'_>) -> Result<(), ProtoError>;

    /// The message in `buf`. Every element takes at least one byte, so the
    /// budget is the buffer's length.
    fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        Self::decode_bounded(buf, buf.len() as u64)
    }

    /// The message in `buf`, refused with [`ProtoError::TooManyElements`]
    /// past `elements` messages and repeated values in all.
    fn decode_bounded(buf: &[u8], elements: u64) -> Result<Self, ProtoError> {
        Self::decode_limited(buf, elements, u64::MAX)
    }

    /// The message in `buf`, refused past `elements` messages and repeated
    /// values ([`ProtoError::TooManyElements`]) or past `bytes` bytes of
    /// decoded structs, vector entries and strings ([`ProtoError::TooManyBytes`]).
    fn decode_limited(buf: &[u8], elements: u64, bytes: u64) -> Result<Self, ProtoError> {
        let budget = Budget {
            left: Cell::new(elements),
            limit: elements,
            bytes_left: Cell::new(bytes),
            bytes_limit: bytes,
        };
        let mut message = Self::default();
        message.merge(&mut Wire::new(buf, 0, &budget))?;
        Ok(message)
    }

    /// Reads every field of `r` into `self` (a repeated occurrence of a message merges).
    fn merge(&mut self, r: &mut Wire<'_>) -> Result<(), ProtoError> {
        while !r.is_empty() {
            let (tag, wire) = r.key()?;
            self.merge_field(tag, wire, r)?;
        }
        Ok(())
    }
}

/// What one decode may still build, shared by its nested readers.
#[derive(Debug)]
pub(crate) struct Budget {
    left: Cell<u64>,
    limit: u64,
    bytes_left: Cell<u64>,
    bytes_limit: u64,
}

impl Budget {
    /// One element of `size` bytes in memory.
    fn take(&self, size: usize) -> Result<(), ProtoError> {
        let left = self.left.get();
        if left == 0 {
            return Err(ProtoError::TooManyElements(self.limit));
        }
        self.left.set(left - 1);
        self.charge(size)
    }

    /// `size` bytes of memory the decode builds.
    fn charge(&self, size: usize) -> Result<(), ProtoError> {
        let size = size as u64;
        let left = self.bytes_left.get();
        if size > left {
            return Err(ProtoError::TooManyBytes(self.bytes_limit));
        }
        self.bytes_left.set(left - size);
        Ok(())
    }
}

/// The unread part of one message's bytes.
#[derive(Debug)]
pub(crate) struct Wire<'a> {
    buf: &'a [u8],
    depth: usize,
    budget: &'a Budget,
}

/// The low 32 bits of a varint, as protobuf reads `uint32`/`int32`/enum values.
fn low32(v: u64) -> [u8; 4] {
    let b = v.to_le_bytes();
    [b[0], b[1], b[2], b[3]]
}

impl<'a> Wire<'a> {
    /// A reader over `buf`, a message nested `depth` levels deep, building
    /// within `budget`.
    pub(crate) fn new(buf: &'a [u8], depth: usize, budget: &'a Budget) -> Self {
        Self { buf, depth, budget }
    }

    fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], ProtoError> {
        if n > self.buf.len() {
            return Err(ProtoError::Truncated);
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    fn raw_varint(&mut self) -> Result<u64, ProtoError> {
        let mut value = 0u64;
        for i in 0..10 {
            let byte = *self.buf.get(i).ok_or(ProtoError::Truncated)?;
            value |= u64::from(byte & 0x7f) << (7 * i);
            if byte < 0x80 {
                self.buf = &self.buf[i + 1..];
                return Ok(value);
            }
        }
        Err(ProtoError::BadVarint)
    }

    fn key(&mut self) -> Result<(u32, u8), ProtoError> {
        let key = self.raw_varint()?;
        let wire = (key & 7) as u8;
        let tag = u32::try_from(key >> 3).map_err(|_| ProtoError::BadKey(key))?;
        if tag == 0 || !matches!(wire, VARINT | FIXED64 | LEN | FIXED32) {
            return Err(ProtoError::BadKey(key));
        }
        Ok((tag, wire))
    }

    fn expect(tag: u32, wire: u8, want: u8) -> Result<(), ProtoError> {
        if wire == want {
            Ok(())
        } else {
            Err(ProtoError::WrongWireType { tag, wire })
        }
    }

    /// Skips a field this reader does not keep.
    pub(crate) fn skip(&mut self, wire: u8) -> Result<(), ProtoError> {
        match wire {
            VARINT => self.raw_varint().map(drop),
            FIXED64 => self.take(8).map(drop),
            FIXED32 => self.take(4).map(drop),
            _ => self.len_delimited().map(drop),
        }
    }

    fn len_delimited(&mut self) -> Result<&'a [u8], ProtoError> {
        let len = usize::try_from(self.raw_varint()?).map_err(|_| ProtoError::Truncated)?;
        self.take(len)
    }

    /// A varint field.
    pub(crate) fn varint(&mut self, tag: u32, wire: u8) -> Result<u64, ProtoError> {
        Self::expect(tag, wire, VARINT)?;
        self.raw_varint()
    }

    /// A `uint64` field.
    pub(crate) fn uint64(&mut self, tag: u32, wire: u8) -> Result<u64, ProtoError> {
        self.varint(tag, wire)
    }

    /// A `uint32` field.
    pub(crate) fn uint32(&mut self, tag: u32, wire: u8) -> Result<u32, ProtoError> {
        Ok(u32::from_le_bytes(low32(self.varint(tag, wire)?)))
    }

    /// An `int32` (or enum) field.
    pub(crate) fn int32(&mut self, tag: u32, wire: u8) -> Result<i32, ProtoError> {
        Ok(i32::from_le_bytes(low32(self.varint(tag, wire)?)))
    }

    /// An enum field, as its raw value; a value `E` does not name is refused, so no getter can
    /// read it as the enum's default.
    pub(crate) fn enumeration<E: TryFrom<i32, Error = i32>>(
        &mut self,
        tag: u32,
        wire: u8,
    ) -> Result<i32, ProtoError> {
        let value = self.int32(tag, wire)?;
        E::try_from(value)
            .map(|_| value)
            .map_err(|value| ProtoError::UnknownEnum { tag, value })
    }

    /// A `sint64` field (zigzag).
    pub(crate) fn sint64(&mut self, tag: u32, wire: u8) -> Result<i64, ProtoError> {
        let v = self.varint(tag, wire)?;
        Ok(i64::from_le_bytes(
            ((v >> 1) ^ (v & 1).wrapping_neg()).to_le_bytes(),
        ))
    }

    /// A `sint32` field (zigzag).
    pub(crate) fn sint32(&mut self, tag: u32, wire: u8) -> Result<i32, ProtoError> {
        let v = u32::from_le_bytes(low32(self.varint(tag, wire)?));
        Ok(i32::from_le_bytes(
            ((v >> 1) ^ (v & 1).wrapping_neg()).to_le_bytes(),
        ))
    }

    /// A `bool` field.
    pub(crate) fn bool(&mut self, tag: u32, wire: u8) -> Result<bool, ProtoError> {
        Ok(self.varint(tag, wire)? != 0)
    }

    /// A `fixed64` field.
    pub(crate) fn fixed64(&mut self, tag: u32, wire: u8) -> Result<u64, ProtoError> {
        Self::expect(tag, wire, FIXED64)?;
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    /// A `double` field.
    pub(crate) fn double(&mut self, tag: u32, wire: u8) -> Result<f64, ProtoError> {
        self.fixed64(tag, wire).map(f64::from_bits)
    }

    /// A `bytes` field.
    pub(crate) fn bytes(&mut self, tag: u32, wire: u8) -> Result<Vec<u8>, ProtoError> {
        Self::expect(tag, wire, LEN)?;
        let body = self.len_delimited()?;
        self.budget.charge(body.len())?;
        Ok(body.to_vec())
    }

    /// A `string` field.
    pub(crate) fn string(&mut self, tag: u32, wire: u8) -> Result<String, ProtoError> {
        String::from_utf8(self.bytes(tag, wire)?).map_err(|_| ProtoError::InvalidUtf8)
    }

    /// Merges a message field into `into`.
    pub(crate) fn merge_message<M: Decode>(
        &mut self,
        tag: u32,
        wire: u8,
        into: &mut M,
    ) -> Result<(), ProtoError> {
        Self::expect(tag, wire, LEN)?;
        let depth = self.depth + 1;
        if depth > MAX_DEPTH {
            return Err(ProtoError::TooDeep);
        }
        let body = self.len_delimited()?;
        self.budget.take(size_of::<M>())?;
        into.merge(&mut Wire::new(body, depth, self.budget))
    }

    /// One occurrence of a repeated message field.
    pub(crate) fn message<M: Decode>(&mut self, tag: u32, wire: u8) -> Result<M, ProtoError> {
        let mut message = M::default();
        self.merge_message(tag, wire, &mut message)?;
        Ok(message)
    }

    /// One occurrence of a repeated varint field, packed or not.
    pub(crate) fn repeated_varint<T>(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<T>,
        convert: impl Fn(u64) -> T,
    ) -> Result<(), ProtoError> {
        if wire == LEN {
            let mut packed = Wire::new(self.len_delimited()?, self.depth, self.budget);
            while !packed.is_empty() {
                let v = packed.raw_varint()?;
                self.budget.take(size_of::<T>())?;
                out.push(convert(v));
            }
            Ok(())
        } else {
            let v = self.varint(tag, wire)?;
            self.budget.take(size_of::<T>())?;
            out.push(convert(v));
            Ok(())
        }
    }

    /// One occurrence of a repeated `uint64` field.
    pub(crate) fn repeated_uint64(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<u64>,
    ) -> Result<(), ProtoError> {
        self.repeated_varint(tag, wire, out, |v| v)
    }

    /// One occurrence of a repeated `uint32` field.
    pub(crate) fn repeated_uint32(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<u32>,
    ) -> Result<(), ProtoError> {
        self.repeated_varint(tag, wire, out, |v| u32::from_le_bytes(low32(v)))
    }

    /// One occurrence of a repeated `fixed64` field, packed or not.
    pub(crate) fn repeated_fixed64(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<u64>,
    ) -> Result<(), ProtoError> {
        if wire == LEN {
            let body = self.len_delimited()?;
            if body.len() % 8 != 0 {
                return Err(ProtoError::Truncated);
            }
            for _ in 0..body.len() / 8 {
                self.budget.take(size_of::<u64>())?;
            }
            out.extend(
                body.as_chunks::<8>()
                    .0
                    .iter()
                    .map(|b| u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])),
            );
            Ok(())
        } else {
            let v = self.fixed64(tag, wire)?;
            self.budget.take(size_of::<u64>())?;
            out.push(v);
            Ok(())
        }
    }

    /// One occurrence of a repeated `string` field.
    pub(crate) fn repeated_string(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<String>,
    ) -> Result<(), ProtoError> {
        let s = self.string(tag, wire)?;
        self.budget.take(size_of::<String>())?;
        out.push(s);
        Ok(())
    }

    /// One occurrence of a repeated `bytes` field.
    pub(crate) fn repeated_bytes(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<Vec<u8>>,
    ) -> Result<(), ProtoError> {
        let b = self.bytes(tag, wire)?;
        self.budget.take(size_of::<Vec<u8>>())?;
        out.push(b);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Default, PartialEq)]
    struct Inner {
        a: Option<u64>,
    }

    impl Decode for Inner {
        fn merge_field(&mut self, tag: u32, wire: u8, r: &mut Wire<'_>) -> Result<(), ProtoError> {
            match tag {
                1 => self.a = Some(r.uint64(tag, wire)?),
                _ => r.skip(wire)?,
            }
            Ok(())
        }
    }

    #[derive(Debug, Default, PartialEq)]
    struct Outer {
        s: Option<i64>,
        name: Option<String>,
        ids: Vec<u32>,
        bits: Vec<u64>,
        inner: Option<Inner>,
        inners: Vec<Inner>,
        signed: Option<i32>,
    }

    impl Decode for Outer {
        fn merge_field(&mut self, tag: u32, wire: u8, r: &mut Wire<'_>) -> Result<(), ProtoError> {
            match tag {
                1 => self.s = Some(r.sint64(tag, wire)?),
                2 => self.name = Some(r.string(tag, wire)?),
                3 => r.repeated_uint32(tag, wire, &mut self.ids)?,
                4 => r.repeated_fixed64(tag, wire, &mut self.bits)?,
                5 => r.merge_message(tag, wire, self.inner.get_or_insert_with(Default::default))?,
                6 => self.inners.push(r.message(tag, wire)?),
                7 => self.signed = Some(r.sint32(tag, wire)?),
                _ => r.skip(wire)?,
            }
            Ok(())
        }
    }

    #[test]
    fn the_element_budget_counts_messages_and_repeated_values() {
        // Three empty messages (field 6) and a packed list of four ids (field 3).
        let bytes = [0x32, 0x00, 0x32, 0x00, 0x32, 0x00, 0x1a, 0x04, 1, 2, 3, 4];
        let all = Outer::decode_bounded(&bytes, 7).unwrap();
        assert_eq!((all.inners.len(), all.ids.len()), (3, 4));
        assert_eq!(
            Outer::decode_bounded(&bytes, 6),
            Err(ProtoError::TooManyElements(6))
        );
        assert_eq!(
            Outer::decode_bounded(&bytes[..6], 2),
            Err(ProtoError::TooManyElements(2))
        );
        // Unbounded decode: one element per byte at most, so the buffer's length always suffices.
        assert_eq!(Outer::decode(&bytes).unwrap(), all);
    }

    #[test]
    fn the_byte_budget_counts_what_the_decode_builds() {
        // Two empty messages (field 6), a packed list of two ids (field 3) and a 2-byte string.
        let bytes = [
            0x32, 0x00, 0x32, 0x00, 0x1a, 0x02, 1, 2, 0x12, 0x02, b'h', b'i',
        ];
        let built = (2 * size_of::<Inner>() + 2 * size_of::<u32>() + 2) as u64;
        let all = Outer::decode_limited(&bytes, u64::MAX, built).unwrap();
        assert_eq!((all.inners.len(), all.ids.len()), (2, 2));
        assert_eq!(
            Outer::decode_limited(&bytes, u64::MAX, built - 1),
            Err(ProtoError::TooManyBytes(built - 1))
        );
        // The element budget still applies alongside.
        assert_eq!(
            Outer::decode_limited(&bytes, 3, u64::MAX),
            Err(ProtoError::TooManyElements(3))
        );
        // Repeated strings, bytes and fixed64 values are charged their entries.
        let list = [
            0x0a, 0x01, b'a', 0x12, 0x01, 0x07, 0x19, 1, 0, 0, 0, 0, 0, 0, 0,
        ];
        let need = (size_of::<String>() + 1 + size_of::<Vec<u8>>() + 1 + size_of::<u64>()) as u64;
        let many = Many::decode_limited(&list, u64::MAX, need).unwrap();
        assert_eq!((many.s.len(), many.b.len(), many.f.len()), (1, 1, 1));
        // A packed fixed64 list is charged per value; an unknown field builds nothing.
        let packed = [
            0x1a, 0x10, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0x20, 0x05,
        ];
        let two = (2 * size_of::<u64>()) as u64;
        assert_eq!(
            Many::decode_limited(&packed, u64::MAX, two).unwrap().f,
            vec![1, 2]
        );
        assert_eq!(
            Many::decode_limited(&packed, u64::MAX, two - 1),
            Err(ProtoError::TooManyBytes(two - 1))
        );
        assert_eq!(
            Many::decode_limited(&list, u64::MAX, need - 1),
            Err(ProtoError::TooManyBytes(need - 1))
        );
    }

    #[derive(Debug, Default, PartialEq)]
    struct Many {
        s: Vec<String>,
        b: Vec<Vec<u8>>,
        f: Vec<u64>,
    }

    impl Decode for Many {
        fn merge_field(&mut self, tag: u32, wire: u8, r: &mut Wire<'_>) -> Result<(), ProtoError> {
            match tag {
                1 => r.repeated_string(tag, wire, &mut self.s)?,
                2 => r.repeated_bytes(tag, wire, &mut self.b)?,
                3 => r.repeated_fixed64(tag, wire, &mut self.f)?,
                _ => r.skip(wire)?,
            }
            Ok(())
        }
    }

    #[test]
    fn decodes_scalars_strings_repeated_packed_and_nested() {
        let bytes = [
            0x08, 0x03, // 1: sint64 -2
            0x12, 0x02, b'h', b'i', // 2: "hi"
            0x18, 0x05, // 3: 5 (unpacked)
            0x1a, 0x02, 0x06, 0x07, // 3: [6, 7] packed
            0x21, 1, 0, 0, 0, 0, 0, 0, 0, // 4: fixed64 1
            0x2a, 0x02, 0x08, 0x09, // 5: inner { a: 9 }
            0x2a, 0x00, // 5: merges (still 9)
            0x32, 0x02, 0x08, 0x01, // 6: inners[0] { a: 1 }
            0x38, 0x01, // 7: sint32 -1
            0x48, 0x96, 0x01, // 9: unknown varint, skipped
            0x55, 1, 2, 3, 4, // 10: unknown fixed32, skipped
        ];
        let m = Outer::decode(&bytes).unwrap();
        assert_eq!(
            m,
            Outer {
                s: Some(-2),
                name: Some("hi".into()),
                ids: vec![5, 6, 7],
                bits: vec![1],
                inner: Some(Inner { a: Some(9) }),
                inners: vec![Inner { a: Some(1) }],
                signed: Some(-1),
            }
        );
    }

    #[test]
    fn malformed_input_is_an_error() {
        assert_eq!(
            Outer::decode(&[0x12, 0x05, b'h']),
            Err(ProtoError::Truncated)
        );
        assert_eq!(Outer::decode(&[0x08]), Err(ProtoError::Truncated));
        let mut long = vec![0x08];
        long.extend_from_slice(&[0xff; 10]);
        long.push(0x01);
        assert_eq!(Outer::decode(&long), Err(ProtoError::BadVarint));
        assert_eq!(Outer::decode(&[0x00, 0x00]), Err(ProtoError::BadKey(0)));
        assert_eq!(Outer::decode(&[0x0b]), Err(ProtoError::BadKey(0x0b)));
        assert_eq!(
            Outer::decode(&[0x0a, 0x00]),
            Err(ProtoError::WrongWireType { tag: 1, wire: 2 })
        );
        assert_eq!(
            Outer::decode(&[0x12, 0x01, 0xff]),
            Err(ProtoError::InvalidUtf8)
        );
        assert_eq!(
            Outer::decode(&[0x22, 0x03, 1, 2, 3]),
            Err(ProtoError::Truncated)
        );
        // A length past the buffer, and a huge length.
        assert_eq!(Outer::decode(&[0x4a, 0x7f]), Err(ProtoError::Truncated));
        let mut huge = vec![0x4a];
        huge.extend_from_slice(&[0xff; 9]);
        huge.push(0x01);
        assert_eq!(Outer::decode(&huge), Err(ProtoError::Truncated));
    }

    #[derive(Debug, Default)]
    struct Nest(Option<Box<Nest>>);

    impl Decode for Nest {
        fn merge_field(&mut self, tag: u32, wire: u8, r: &mut Wire<'_>) -> Result<(), ProtoError> {
            let child = self.0.get_or_insert_with(Default::default);
            r.merge_message(tag, wire, child.as_mut())
        }
    }

    #[test]
    fn an_unknown_enum_value_is_refused() {
        use crate::orc::proto::{CompressionKind, PostScript};
        // 2: compression = 1 (ZLIB) decodes; 2: compression = 99 names no codec.
        let ps = PostScript::decode(&[0x10, 0x01]).unwrap();
        assert_eq!(ps.compression(), CompressionKind::Zlib);
        assert_eq!(
            PostScript::decode(&[0x10, 0x63]),
            Err(ProtoError::UnknownEnum { tag: 2, value: 99 })
        );
        assert_eq!(
            crate::orc::proto::Stream::decode(&[0x08, 0x0b]),
            Err(ProtoError::UnknownEnum { tag: 1, value: 11 })
        );
    }

    #[test]
    fn nesting_is_bounded() {
        let mut bytes: Vec<u8> = vec![];
        for _ in 0..=MAX_DEPTH {
            let mut outer = vec![0x0a, u8::try_from(bytes.len()).unwrap()];
            outer.extend_from_slice(&bytes);
            bytes = outer;
        }
        assert_eq!(Nest::decode(&bytes).unwrap_err(), ProtoError::TooDeep);
    }
}
