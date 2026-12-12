// SPDX-License-Identifier: Apache-2.0

//! A protobuf wire reader for ORC's metadata messages (postscript, footer, stripe footers, row
//! indexes, Bloom filter indexes). Krishiv's own in place of `prost`, which `xtask/layers.toml`
//! forbids under `krishiv-plan` (a dependent of this crate). The bytes are file input: every read is
//! bounded by the buffer, varints by ten bytes, and nesting by [`MAX_DEPTH`].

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
    /// Messages nested deeper than [`MAX_DEPTH`].
    #[error("protobuf messages nest deeper than {MAX_DEPTH}")]
    TooDeep,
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

    /// The message in `buf`.
    fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut message = Self::default();
        message.merge(&mut Wire::new(buf, 0))?;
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

/// The unread part of one message's bytes.
#[derive(Debug)]
pub(crate) struct Wire<'a> {
    buf: &'a [u8],
    depth: usize,
}

/// The low 32 bits of a varint, as protobuf reads `uint32`/`int32`/enum values.
fn low32(v: u64) -> [u8; 4] {
    let b = v.to_le_bytes();
    [b[0], b[1], b[2], b[3]]
}

impl<'a> Wire<'a> {
    /// A reader over `buf`, a message nested `depth` levels deep.
    pub(crate) fn new(buf: &'a [u8], depth: usize) -> Self {
        Self { buf, depth }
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
        Ok(self.len_delimited()?.to_vec())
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
        into.merge(&mut Wire::new(body, depth))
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
            let mut packed = Wire::new(self.len_delimited()?, self.depth);
            while !packed.is_empty() {
                out.push(convert(packed.raw_varint()?));
            }
            Ok(())
        } else {
            let v = self.varint(tag, wire)?;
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
    #[cfg(test)]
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
            out.extend(
                body.as_chunks::<8>()
                    .0
                    .iter()
                    .map(|b| u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])),
            );
            Ok(())
        } else {
            let v = self.fixed64(tag, wire)?;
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
        out.push(s);
        Ok(())
    }

    /// One occurrence of a repeated `bytes` field.
    #[cfg(test)]
    pub(crate) fn repeated_bytes(
        &mut self,
        tag: u32,
        wire: u8,
        out: &mut Vec<Vec<u8>>,
    ) -> Result<(), ProtoError> {
        let b = self.bytes(tag, wire)?;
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
    fn nesting_is_bounded() {
        let mut bytes: Vec<u8> = vec![];
        for _ in 0..=MAX_DEPTH {
            let mut outer = vec![0x0a, u8::try_from(bytes.len()).unwrap()];
            outer.extend_from_slice(&bytes);
            bytes = outer;
        }
        assert_eq!(Nest::decode(&bytes).unwrap_err(), ProtoError::TooDeep);
    }

    /// A field key and varint value.
    fn varint_field(out: &mut Vec<u8>, tag: u32, v: u64) {
        varint(out, u64::from(tag) << 3);
        varint(out, v);
    }

    fn bytes_field(out: &mut Vec<u8>, tag: u32, b: &[u8]) {
        varint(out, (u64::from(tag) << 3) | 2);
        varint(out, b.len() as u64);
        out.extend_from_slice(b);
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "test encoder: each byte keeps the low seven bits"
    )]
    fn varint(out: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    /// Field 1000 (not a field of any ORC message; `PostScript.magic` is 8000), varint 7.
    const UNKNOWN: &[u8] = &[0xC0, 0x3E, 0x07];

    fn skips<M: Decode + PartialEq + std::fmt::Debug>() {
        assert_eq!(M::decode(UNKNOWN).unwrap(), M::default());
    }

    #[test]
    fn generated_messages_skip_unknown_fields_and_read_their_own() {
        use super::super::{
            ColumnEncoding, ColumnStatistics, CompressionKind, FileStatistics, Footer, Metadata,
            PostScript, Stream, StringPair, StripeFooter, StripeInformation, StripeStatistics,
            Type, UserMetadataItem, column_encoding, stream, r#type,
        };
        skips::<ColumnStatistics>();
        skips::<Stream>();
        skips::<ColumnEncoding>();
        skips::<StripeFooter>();
        skips::<StringPair>();
        skips::<Type>();
        skips::<StripeInformation>();
        skips::<UserMetadataItem>();
        skips::<StripeStatistics>();
        skips::<Metadata>();
        skips::<FileStatistics>();
        skips::<Footer>();
        skips::<PostScript>();

        let mut b = Vec::new();
        varint_field(&mut b, 2, 9);
        let mut e = ColumnEncoding::decode(&b).unwrap();
        assert_eq!(e.dictionary_size(), 9);
        e.set_kind(column_encoding::Kind::Dictionary);
        assert_eq!(e.kind(), column_encoding::Kind::Dictionary);

        let mut st = Stream::default();
        st.set_kind(stream::Kind::Secondary);
        assert_eq!(st.kind(), stream::Kind::Secondary);

        let mut b = Vec::new();
        bytes_field(&mut b, 2, b"v");
        assert_eq!(StringPair::decode(&b).unwrap().value(), "v");

        let mut b = Vec::new();
        bytes_field(&mut b, 1, b"n");
        bytes_field(&mut b, 2, &[1, 2]);
        let u = UserMetadataItem::decode(&b).unwrap();
        assert_eq!((u.name(), u.value()), ("n", &[1_u8, 2][..]));

        let mut b = Vec::new();
        varint_field(&mut b, 1, 77);
        assert_eq!(PostScript::decode(&b).unwrap().footer_length(), 77);

        // Every enum value reads back from its number; an unknown number is refused.
        for k in [
            stream::Kind::Present,
            stream::Kind::Data,
            stream::Kind::Length,
            stream::Kind::DictionaryData,
            stream::Kind::DictionaryCount,
            stream::Kind::Secondary,
            stream::Kind::RowIndex,
            stream::Kind::BloomFilter,
            stream::Kind::BloomFilterUtf8,
            stream::Kind::EncryptedIndex,
            stream::Kind::EncryptedData,
            stream::Kind::StripeStatistics,
            stream::Kind::FileStatistics,
        ] {
            assert_eq!(stream::Kind::try_from(k as i32), Ok(k));
        }
        assert_eq!(stream::Kind::try_from(11), Err(11));
        for k in [
            column_encoding::Kind::Direct,
            column_encoding::Kind::Dictionary,
            column_encoding::Kind::DirectV2,
            column_encoding::Kind::DictionaryV2,
        ] {
            assert_eq!(column_encoding::Kind::try_from(k as i32), Ok(k));
        }
        assert_eq!(column_encoding::Kind::try_from(4), Err(4));
        for v in 0..=18 {
            let k = r#type::Kind::try_from(v).unwrap();
            assert_eq!(k as i32, v);
        }
        assert_eq!(r#type::Kind::try_from(19), Err(19));
        for v in 0..=5 {
            assert_eq!(CompressionKind::try_from(v).unwrap() as i32, v);
        }
        assert_eq!(CompressionKind::try_from(6), Err(6));
    }
}
