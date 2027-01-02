// SPDX-License-Identifier: Apache-2.0
//! HDF5 datatypes, and their stored values as little-endian bytes without
//! padding.

use hdf5_reader::error::ByteOrder;
use hdf5_reader::{Datatype, StringPadding, StringSize, VarLenKind};
use krishiv_io::FormatResult;

use crate::error::{bad_chunk, bad_metadata, printable, unsupported};

/// Compounds and arrays inside each other, at most.
const MAX_DEPTH: usize = 16;

/// What an element is, and what its bytes in
/// [`Elements`](crate::Elements) hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Hdf5Type {
    /// An integer of 1, 2, 4 or 8 bytes.
    Int {
        /// Bytes.
        size: usize,
        /// Two's complement, or unsigned.
        signed: bool,
    },
    /// An IEEE 754 number of 2, 4 or 8 bytes.
    Float {
        /// Bytes.
        size: usize,
    },
    /// One byte, 0 or 1: the enum of `FALSE` and `TRUE` that h5py writes.
    Bool,
    /// Two floats, real then imaginary: the compound of `r` and `i` that h5py
    /// writes.
    Complex {
        /// Bytes of one of the floats.
        part: usize,
    },
    /// Bits, 1, 2, 4 or 8 bytes of them, as an unsigned integer.
    Bitfield {
        /// Bytes.
        size: usize,
    },
    /// Text of any length, without its padding. The bytes are as stored:
    /// HDF5 calls them ASCII or UTF-8 and nothing checks them.
    String,
    /// Text inside a struct or array, with its padding; see [`Padding::trim`].
    FixedString {
        /// Bytes, padding included.
        size: usize,
        /// What fills a short value.
        padding: Padding,
    },
    /// Bytes without a meaning known here.
    Opaque {
        /// Bytes.
        size: usize,
        /// What the writer says they are.
        tag: String,
    },
    /// An integer with names for some values.
    Enum {
        /// Bytes.
        size: usize,
        /// Two's complement, or unsigned.
        signed: bool,
        /// Each name and its value, little-endian.
        members: Vec<(String, Vec<u8>)>,
    },
    /// A fixed number of elements, the last dimension fastest.
    Array {
        /// The type of one.
        element: Box<Self>,
        /// The dimensions.
        dims: Vec<usize>,
    },
    /// Any number of elements, back to back.
    Sequence(Box<Self>),
    /// Named fields, back to back.
    Struct(Vec<(String, Self)>),
}

/// How a string of fixed size is filled up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Padding {
    /// Ends at the first NUL.
    NullTerminated,
    /// NULs at the end.
    Null,
    /// Spaces at the end.
    Space,
}

impl Padding {
    /// `value` without the padding.
    #[must_use]
    pub fn trim(self, value: &[u8]) -> &[u8] {
        let end = match self {
            Self::NullTerminated => value.iter().position(|b| *b == 0),
            Self::Null => Some(value.iter().rposition(|b| *b != 0).map_or(0, |i| i + 1)),
            Self::Space => Some(value.iter().rposition(|b| *b != b' ').map_or(0, |i| i + 1)),
        };
        value.get(..end.unwrap_or(value.len())).unwrap_or(value)
    }
}

impl From<StringPadding> for Padding {
    fn from(p: StringPadding) -> Self {
        match p {
            StringPadding::NullTerminate => Self::NullTerminated,
            StringPadding::NullPad => Self::Null,
            StringPadding::SpacePad => Self::Space,
        }
    }
}

/// How the values of a column are stored.
#[derive(Debug, Clone)]
pub(super) enum Stored {
    /// Values of one size.
    Fixed(Packer),
    /// Text of a fixed size, to trim.
    Text(Padding),
    /// References to text of any length.
    HeapText(Padding),
    /// References to sequences of a type.
    Heap(Packer),
}

/// The type of a column, or of the fields of a compound.
pub(super) fn column(dt: &Datatype) -> FormatResult<(Hdf5Type, Stored)> {
    Ok(match dt {
        Datatype::String {
            size: StringSize::Fixed(size),
            padding,
            ..
        } => {
            length(*size)?;
            (Hdf5Type::String, Stored::Text((*padding).into()))
        }
        Datatype::String {
            size: StringSize::Variable,
            padding,
            ..
        }
        | Datatype::VarLen {
            kind: VarLenKind::String,
            padding,
            ..
        } => (Hdf5Type::String, Stored::HeapText((*padding).into())),
        Datatype::VarLen {
            kind: VarLenKind::Sequence,
            base,
            ..
        } => (
            Hdf5Type::Sequence(Box::new(fixed(base, 0)?)),
            Stored::Heap(Packer::new(base)?),
        ),
        _ => (fixed(dt, 0)?, Stored::Fixed(Packer::new(dt)?)),
    })
}

/// A type whose values all have one size.
pub(super) fn fixed(dt: &Datatype, depth: usize) -> FormatResult<Hdf5Type> {
    if depth > MAX_DEPTH {
        return Err(unsupported("deeply nested HDF5 datatypes"));
    }
    Ok(match dt {
        Datatype::FixedPoint { size, signed, .. } => Hdf5Type::Int {
            size: number("integers", *size, &[1, 2, 4, 8])?,
            signed: *signed,
        },
        Datatype::FloatingPoint { size, .. } => Hdf5Type::Float {
            size: number("floats", *size, &[2, 4, 8])?,
        },
        Datatype::Bitfield { size, .. } => Hdf5Type::Bitfield {
            size: number("bit fields", *size, &[1, 2, 4, 8])?,
        },
        Datatype::String {
            size: StringSize::Fixed(size),
            padding,
            ..
        } => Hdf5Type::FixedString {
            size: length(*size)?,
            padding: (*padding).into(),
        },
        Datatype::Opaque { size, tag } => Hdf5Type::Opaque {
            size: length(*size)?,
            tag: tag.clone(),
        },
        Datatype::Enum { base, members } => {
            let Hdf5Type::Int { size, signed } = fixed(base, depth + 1)? else {
                return Err(unsupported("HDF5 enums that are not integers"));
            };
            let members = (members.iter())
                .map(|m| {
                    if m.value.len() != size {
                        return Err(bad_metadata("an HDF5 enum value is not of its size"));
                    }
                    let mut value = Vec::with_capacity(size);
                    Packer::new(base)?.pack(&m.value, &mut value)?;
                    Ok((m.name.clone(), value))
                })
                .collect::<FormatResult<Vec<_>>>()?;
            if size == 1 && is_bool(&members) {
                Hdf5Type::Bool
            } else {
                Hdf5Type::Enum {
                    size,
                    signed,
                    members,
                }
            }
        }
        Datatype::Array { base, dims } => Hdf5Type::Array {
            element: Box::new(fixed(base, depth + 1)?),
            dims: (dims.iter())
                .map(|d| match usize::try_from(*d) {
                    Ok(0) => Err(bad_metadata("an HDF5 array has a dimension of zero")),
                    Ok(d) => Ok(d),
                    Err(_) => Err(too_wide()),
                })
                .collect::<FormatResult<_>>()?,
        },
        Datatype::Compound { fields, .. } => {
            let fields = (fields.iter())
                .map(|f| Ok((f.name.clone(), fixed(&f.datatype, depth + 1)?)))
                .collect::<FormatResult<Vec<_>>>()?;
            complex(&fields).unwrap_or(Hdf5Type::Struct(fields))
        }
        Datatype::String { .. } | Datatype::VarLen { .. } => {
            return Err(unsupported(
                "HDF5 values of variable length inside an array, a sequence or a nested compound",
            ));
        }
        Datatype::Reference { .. } => return Err(unsupported("HDF5 references")),
    })
}

fn is_bool(members: &[(String, Vec<u8>)]) -> bool {
    let has = |name: &str, value: u8| members.iter().any(|(n, v)| n == name && *v == [value]);
    members.len() == 2 && has("FALSE", 0) && has("TRUE", 1)
}

/// The complex number that `fields` are, if they are one.
pub(super) fn complex(fields: &[(String, Hdf5Type)]) -> Option<Hdf5Type> {
    match fields {
        [
            (r, Hdf5Type::Float { size: a }),
            (i, Hdf5Type::Float { size: b }),
        ] if r == "r" && i == "i" && a == b => Some(Hdf5Type::Complex { part: *a }),
        _ => None,
    }
}

fn number(what: &str, size: u8, known: &[usize]) -> FormatResult<usize> {
    let size = usize::from(size);
    if known.contains(&size) {
        Ok(size)
    } else {
        Err(unsupported(format!("HDF5 {what} of {size} bytes")))
    }
}

fn length(size: u32) -> FormatResult<usize> {
    match usize::try_from(size) {
        Ok(0) => Err(bad_metadata("an HDF5 datatype has no size")),
        Ok(n) => Ok(n),
        Err(_) => Err(too_wide()),
    }
}

fn too_wide() -> krishiv_io::FormatError {
    bad_metadata("an HDF5 element is too large to address")
}

/// Bytes that a value takes in the file, padding included. `heap` is the
/// size of a reference to a value of variable length.
pub(super) fn stored_size(dt: &Datatype, heap: usize) -> FormatResult<usize> {
    Ok(match dt {
        Datatype::FixedPoint { size, .. }
        | Datatype::FloatingPoint { size, .. }
        | Datatype::Bitfield { size, .. } => usize::from(*size),
        Datatype::String {
            size: StringSize::Fixed(size),
            ..
        }
        | Datatype::Opaque { size, .. }
        | Datatype::Compound { size, .. } => length(*size)?,
        Datatype::Enum { base, .. } => stored_size(base, heap)?,
        Datatype::Array { base, dims } => (dims.iter())
            .try_fold(stored_size(base, heap)?, |n, d| {
                n.checked_mul(usize::try_from(*d).ok()?)
            })
            .ok_or_else(too_wide)?,
        Datatype::String { .. } | Datatype::VarLen { .. } => heap,
        _ => return Err(unsupported("HDF5 references")),
    })
}

/// How the stored bytes of a type become its values: little-endian and
/// without padding. Worked out once, then used for every element. A value is
/// never larger than what is stored: fields that overlap are refused.
#[derive(Debug, Clone)]
pub(super) struct Packer {
    /// Bytes of one stored element.
    stored: usize,
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    /// The bytes are the value.
    Copy,
    /// Each number of so many bytes is big-endian.
    Swap(usize),
    /// Elements back to back: an enum or an array.
    Each(Box<Packer>),
    /// The fields of a compound and where they start.
    Fields(Vec<(usize, Packer)>),
}

impl Packer {
    /// For `dt`, which [`fixed`] accepts.
    pub(super) fn new(dt: &Datatype) -> FormatResult<Self> {
        let stored = stored_size(dt, 0)?;
        if stored == 0 {
            return Err(bad_metadata("an HDF5 datatype has no size"));
        }
        let kind = match dt {
            Datatype::FixedPoint {
                size,
                byte_order: ByteOrder::BigEndian,
                ..
            }
            | Datatype::FloatingPoint {
                size,
                byte_order: ByteOrder::BigEndian,
            }
            | Datatype::Bitfield {
                size,
                byte_order: ByteOrder::BigEndian,
            } => Kind::Swap(usize::from(*size).max(1)),
            Datatype::Enum { base, .. } | Datatype::Array { base, .. } => {
                Kind::Each(Box::new(Self::new(base)?))
            }
            Datatype::Compound { fields, .. } => {
                let fields = (fields.iter())
                    .map(|f| {
                        let start = usize::try_from(f.byte_offset).map_err(|_| too_wide())?;
                        Ok((start, Self::new(&f.datatype)?))
                    })
                    .collect::<FormatResult<Vec<_>>>()?;
                if fields.is_empty() {
                    return Err(bad_metadata("an HDF5 compound has no fields"));
                }
                check_fields(fields.iter().map(|(start, f)| (*start, f.stored)), stored)?;
                Kind::Fields(fields)
            }
            _ => Kind::Copy,
        };
        Ok(Self { stored, kind })
    }

    /// Bytes of one stored element.
    pub(super) fn stored(&self) -> usize {
        self.stored
    }

    /// Bytes of one value, at most [`Self::stored`].
    pub(super) fn packed(&self) -> usize {
        match &self.kind {
            Kind::Copy | Kind::Swap(_) => self.stored,
            Kind::Each(element) => self.stored / element.stored.max(1) * element.packed(),
            Kind::Fields(fields) => fields.iter().map(|(_, field)| field.packed()).sum(),
        }
    }

    /// Appends the values in `raw`, which holds whole stored elements.
    pub(super) fn pack(&self, raw: &[u8], out: &mut Vec<u8>) -> FormatResult<()> {
        if !raw.len().is_multiple_of(self.stored) {
            return Err(bad_chunk("an HDF5 value ends inside an element"));
        }
        match &self.kind {
            Kind::Copy => out.extend_from_slice(raw),
            Kind::Swap(width) => {
                for value in raw.chunks_exact(*width) {
                    out.extend(value.iter().rev());
                }
            }
            Kind::Each(element) => element.pack(raw, out)?,
            Kind::Fields(fields) => {
                for row in raw.chunks_exact(self.stored) {
                    for (start, field) in fields {
                        field.pack(slice(row, *start, field.stored, "?")?, out)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Refuses fields, each a start and a size, that leave a compound of `size`
/// bytes or share a byte. The HDF5 library writes neither.
pub(super) fn check_fields(
    fields: impl Iterator<Item = (usize, usize)>,
    size: usize,
) -> FormatResult<()> {
    let mut fields: Vec<_> = fields.collect();
    fields.sort_unstable();
    let mut end = 0;
    for (start, len) in fields {
        if start < end {
            return Err(bad_metadata("fields of an HDF5 compound overlap"));
        }
        end = (start.checked_add(len))
            .filter(|end| *end <= size)
            .ok_or_else(|| bad_metadata("an HDF5 field is outside its compound"))?;
    }
    Ok(())
}

/// A field of the compound value `row`.
pub(super) fn slice<'a>(
    row: &'a [u8],
    start: usize,
    size: usize,
    name: &str,
) -> FormatResult<&'a [u8]> {
    (start.checked_add(size))
        .and_then(|end| row.get(start..end))
        .ok_or_else(|| {
            bad_chunk(format!(
                "the HDF5 field '{}' is outside its compound",
                printable(name)
            ))
        })
}

#[cfg(test)]
mod tests {
    use hdf5_reader::error::ByteOrder::{BigEndian, LittleEndian};
    use hdf5_reader::{CompoundField, Datatype, EnumMember};

    use super::{Hdf5Type, Packer, Padding, fixed, stored_size};

    fn int(size: u8, byte_order: hdf5_reader::error::ByteOrder) -> Datatype {
        Datatype::FixedPoint {
            size,
            signed: true,
            byte_order,
        }
    }

    fn field(name: &str, byte_offset: u32, datatype: Datatype) -> CompoundField {
        CompoundField {
            name: name.into(),
            byte_offset,
            datatype,
        }
    }

    #[test]
    fn packs_big_endian_fields_and_drops_padding() {
        let dt = Datatype::Compound {
            size: 8,
            fields: vec![
                field("a", 0, int(1, LittleEndian)),
                field(
                    "b",
                    2,
                    Datatype::Array {
                        base: Box::new(int(2, BigEndian)),
                        dims: vec![2],
                    },
                ),
            ],
        };
        let mut out = Vec::new();
        Packer::new(&dt)
            .unwrap()
            .pack(&[1, 9, 0, 2, 0, 3, 9, 9, 4, 9, 0, 5, 0, 6, 9, 9], &mut out)
            .unwrap();
        assert_eq!(out, [1, 2, 0, 3, 0, 4, 5, 0, 6, 0]);
        assert_eq!(stored_size(&dt, 0).unwrap(), 8);
        assert_eq!(Packer::new(&dt).unwrap().packed(), 5);
        let rows = Datatype::Array {
            base: Box::new(dt),
            dims: vec![3],
        };
        assert_eq!(Packer::new(&rows).unwrap().packed(), 15);
    }

    #[test]
    fn a_field_outside_its_compound_is_an_error() {
        let dt = Datatype::Compound {
            size: 2,
            fields: vec![field("a", 1, int(2, LittleEndian))],
        };
        assert!(Packer::new(&dt).is_err());
    }

    #[test]
    fn overlapping_empty_and_zero_sized_compounds_are_refused() {
        let compound = |fields| Datatype::Compound { size: 4, fields };
        let byte = || int(1, LittleEndian);
        let four = || int(4, LittleEndian);
        let twice = compound(vec![field("a", 0, four()), field("b", 0, four())]);
        assert!(Packer::new(&twice).is_err());
        let inner = compound(vec![field("a", 1, byte()), field("b", 1, byte())]);
        assert!(Packer::new(&compound(vec![field("x", 0, inner)])).is_err());
        assert!(Packer::new(&compound(Vec::new())).is_err());
        let none = Datatype::Array {
            base: Box::new(byte()),
            dims: vec![0],
        };
        assert!(fixed(&none, 0).is_err());
        assert!(Packer::new(&none).is_err());
        let long = Datatype::Enum {
            base: Box::new(byte()),
            members: vec![EnumMember {
                name: "a".into(),
                value: vec![0, 0],
            }],
        };
        assert!(fixed(&long, 0).is_err());
    }

    #[test]
    fn h5py_booleans_and_complex_numbers() {
        let member = |name: &str, value: u8| EnumMember {
            name: name.into(),
            value: vec![value],
        };
        let dt = Datatype::Enum {
            base: Box::new(int(1, LittleEndian)),
            members: vec![member("FALSE", 0), member("TRUE", 1)],
        };
        assert_eq!(fixed(&dt, 0).unwrap(), Hdf5Type::Bool);
        let float = Datatype::FloatingPoint {
            size: 4,
            byte_order: LittleEndian,
        };
        let dt = Datatype::Compound {
            size: 8,
            fields: vec![field("r", 0, float.clone()), field("i", 4, float)],
        };
        assert_eq!(fixed(&dt, 0).unwrap(), Hdf5Type::Complex { part: 4 });
    }

    #[test]
    fn padding() {
        assert_eq!(Padding::NullTerminated.trim(b"a\0b\0"), b"a");
        assert_eq!(Padding::Null.trim(b"a\0b\0"), b"a\0b");
        assert_eq!(Padding::Space.trim(b" a  "), b" a");
        assert_eq!(Padding::Space.trim(b"  "), b"");
    }
}
