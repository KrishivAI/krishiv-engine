// SPDX-License-Identifier: Apache-2.0
//! Refuses numbers with an unusual bit layout, at any depth of a datatype.
//!
//! `hdf5-reader` reads the precision, the bit offset and the exponent of a
//! number and drops them, so its values would be wrong without an error. This
//! walks the stored datatype message again and looks at just those.

use krishiv_io::FormatResult;

use crate::error::{bad_metadata, unsupported};

/// Types inside each other, at most: the limit of `hdf5-reader`.
const MAX_DEPTH: usize = 32;

/// Checks every number in `message`, the stored datatype of a dataset.
pub(super) fn check(message: &[u8]) -> FormatResult<()> {
    Walk { rest: message }.datatype(0).map(drop)
}

/// What is left of the message.
struct Walk<'a> {
    rest: &'a [u8],
}

impl<'a> Walk<'a> {
    fn take(&mut self, n: usize) -> FormatResult<&'a [u8]> {
        let (head, rest) = (self.rest)
            .split_at_checked(n)
            .ok_or_else(|| bad_metadata("an HDF5 datatype ends early"))?;
        self.rest = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> FormatResult<[u8; N]> {
        let mut out = [0; N];
        out.copy_from_slice(self.take(N)?);
        Ok(out)
    }

    fn u32(&mut self) -> FormatResult<u32> {
        self.array().map(u32::from_le_bytes)
    }

    /// Skips a name and the zero that ends it; old versions pad both to 8.
    fn name(&mut self, version: u32) -> FormatResult<()> {
        let len = (self.rest.iter())
            .position(|b| *b == 0)
            .ok_or_else(|| bad_metadata("a name in an HDF5 datatype does not end"))?
            + 1;
        self.take(if version < 3 {
            len.next_multiple_of(8)
        } else {
            len
        })?;
        Ok(())
    }

    /// Walks one datatype; returns the size it declares.
    fn datatype(&mut self, depth: usize) -> FormatResult<u32> {
        if depth > MAX_DEPTH {
            return Err(unsupported("HDF5 datatypes nested this deep"));
        }
        let word = self.u32()?;
        let (class, version, flags) = (word & 0xF, (word >> 4) & 0xF, word >> 8);
        let size = self.u32()?;
        let walked = match class {
            // Integers and bit fields.
            0 | 4 => whole(self.array()?, size),
            1 => self.float(flags, size),
            // Times, which are read as opaque bytes: their precision.
            2 => self.take(2).map(drop),
            // Text and references.
            3 | 7 => Ok(()),
            // Opaque: what the writer says it is.
            5 => {
                let tag = (flags & 0xFF) as usize;
                self.take(tag.next_multiple_of(8)).map(drop)
            }
            6 => self.compound(version, flags & 0xFFFF, size, depth),
            // Enum: the integer, the names, a value for each.
            8 => {
                if self.datatype(depth + 1)? != size {
                    return Err(bad_metadata("an HDF5 enum is not as large as its integer"));
                }
                for _ in 0..flags & 0xFFFF {
                    self.name(version)?;
                }
                let values = u64::from(flags & 0xFFFF) * u64::from(size);
                let values = usize::try_from(values)
                    .map_err(|_| bad_metadata("an HDF5 datatype ends early"))?;
                self.take(values).map(drop)
            }
            // Sequences and text of any length.
            9 => self.datatype(depth + 1).map(drop),
            // Arrays: the rank, the dimensions, and before version 3 their
            // permutation.
            10 => {
                let [rank] = self.array()?;
                let rank = usize::from(rank);
                self.take(if version < 3 { 3 + rank * 8 } else { rank * 4 })?;
                self.datatype(depth + 1).map(drop)
            }
            _ => Err(unsupported(format!("the HDF5 datatype class {class}"))),
        };
        walked.map(|()| size)
    }

    fn compound(
        &mut self,
        version: u32,
        members: u32,
        size: u32,
        depth: usize,
    ) -> FormatResult<()> {
        let offset = match size {
            _ if version < 3 => 4,
            0..=0xFF => 1,
            0x100..=0xFFFF => 2,
            0x1_0000..=0xFF_FFFF => 3,
            _ => 4,
        };
        for _ in 0..members {
            self.name(version)?;
            self.take(offset)?;
            if version == 1 {
                // The rank of an array field, which `hdf5-reader` skips: it
                // would give the first element only.
                let [rank, ..] = self.array::<28>()?;
                if rank != 0 {
                    return Err(unsupported("HDF5 array fields of datatype version 1"));
                }
            }
            self.datatype(depth + 1)?;
        }
        Ok(())
    }

    fn float(&mut self, flags: u32, size: u32) -> FormatResult<()> {
        whole(self.array()?, size)?;
        let places = self.array::<4>()?;
        let bias = self.u32()?;
        // Where the exponent is and its bits, the same for the mantissa, the
        // bias of the exponent, and which bit is the sign.
        let ieee = match size {
            2 => ([10, 5, 0, 10], 15, 15),
            4 => ([23, 8, 0, 23], 127, 31),
            8 => ([52, 11, 0, 52], 1023, 63),
            _ => return Err(not_standard()),
        };
        // VAX byte order, and a first mantissa bit that is not left out.
        let vax = flags & 0x40 != 0;
        let implied = (flags >> 4) & 3 == 2;
        if vax || !implied || (places, bias, (flags >> 8) & 0xFF) != ieee {
            return Err(not_standard());
        }
        Ok(())
    }
}

/// The first bit a number uses and how many, against its size in bytes.
fn whole(bits: [u8; 4], size: u32) -> FormatResult<()> {
    let [o0, o1, p0, p1] = bits;
    let precision = u32::from(u16::from_le_bytes([p0, p1]));
    if u16::from_le_bytes([o0, o1]) != 0 || Some(precision) != size.checked_mul(8) {
        return Err(not_standard());
    }
    Ok(())
}

fn not_standard() -> krishiv_io::FormatError {
    unsupported("HDF5 numbers of a non-standard bit layout")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(class: u32, version: u32, flags: u32, size: u32) -> Vec<u8> {
        let word = class | version << 4 | flags << 8;
        [word.to_le_bytes(), size.to_le_bytes()].concat()
    }

    fn int(size: u32, precision: u16) -> Vec<u8> {
        let mut out = head(0, 1, 8, size);
        out.extend([0, 0]);
        out.extend(precision.to_le_bytes());
        out
    }

    /// A 4-byte float with these flags, exponent bits and bias.
    fn float(flags: u32, exponent: u8, bias: u32) -> Vec<u8> {
        let mut out = head(1, 1, flags, 4);
        out.extend([0, 0, 32, 0, 23, exponent, 0, 23]);
        out.extend(bias.to_le_bytes());
        out
    }

    const IEEE: u32 = 0x1F20;

    /// `member` in every type that can hold one, in each version.
    fn wrapped(member: &[u8]) -> Vec<(&'static str, Vec<u8>)> {
        let mut out = vec![("alone", member.to_vec())];

        let mut v1 = head(6, 1, 1, 8);
        v1.extend(b"field\0\0\0");
        v1.extend([0; 32]);
        v1.extend(member);
        out.push(("compound 1", v1));

        // The second field, after one whose name fills its padding.
        let mut v2 = head(6, 2, 2, 8);
        v2.extend(b"sevench\0\0\0\0\0");
        v2.extend(int(4, 32));
        v2.extend(b"field\0\0\0\x04\0\0\0");
        v2.extend(member);
        out.push(("compound 2", v2));

        for (name, size, width) in [
            ("compound 3, small", 8, 1),
            ("compound 3, 2 bytes", 0x100, 2),
            ("compound 3, 3 bytes", 0x1_0000, 3),
            ("compound 3, 4 bytes", 0x100_0000, 4),
        ] {
            let mut v3 = head(6, 3, 1, size);
            v3.extend(b"field\0");
            v3.extend(vec![0; width]);
            v3.extend(member);
            out.push((name, v3));
        }

        let mut old = head(10, 2, 0, 24);
        old.extend([2, 0, 0, 0]);
        old.extend([0; 16]);
        old.extend(member);
        out.push(("array 2", old));

        let mut new = head(10, 3, 0, 24);
        new.extend([2]);
        new.extend([0; 8]);
        new.extend(member);
        out.push(("array 3", new));

        out.push(("sequence", [head(9, 1, 0, 16), member.to_vec()].concat()));

        // Fields that hold no number, then the member.
        let mut mixed = head(6, 3, 5, 64);
        for field in [
            head(3, 1, 0, 4),
            [head(5, 1, 3, 4), b"tag\0\0\0\0\0".to_vec()].concat(),
            [head(2, 1, 0, 4), vec![32, 0]].concat(),
            [
                head(8, 3, 2, 2),
                int(2, 16),
                b"A\0BC\0\x01\0\x02\0".to_vec(),
            ]
            .concat(),
            member.to_vec(),
        ] {
            mixed.extend(b"f\0\0");
            mixed.extend(field);
        }
        out.push(("after others", mixed));
        out
    }

    fn refused(message: &[u8], why: &str) -> bool {
        check(message).is_err_and(|e| e.to_string().contains(why))
    }

    #[test]
    fn usual_numbers_pass_at_any_depth() {
        for member in [int(2, 16), int(8, 64), float(IEEE, 8, 127)] {
            for (name, message) in wrapped(&member) {
                assert!(check(&message).is_ok(), "{name}");
            }
        }
    }

    #[test]
    fn unusual_numbers_are_refused_at_any_depth() {
        for member in [
            int(2, 12),
            float(IEEE, 7, 127),
            float(IEEE, 8, 128),
            // VAX order, a stored first mantissa bit, another sign bit.
            float(IEEE | 0x41, 8, 127),
            float(0x1F00, 8, 127),
            float(0x0F20, 8, 127),
        ] {
            for (name, message) in wrapped(&member) {
                assert!(refused(&message, "bit layout"), "{name}");
            }
        }
        let shifted = [head(4, 1, 0, 1), vec![1, 0, 8, 0]].concat();
        assert!(refused(&shifted, "bit layout"));
        // The integer of an enum, which has padded names here.
        let mut colour = head(8, 1, 1, 2);
        colour.extend(int(2, 12));
        colour.extend(b"RED\0\0\0\0\0\x01\0");
        assert!(refused(&colour, "bit layout"));
    }

    #[test]
    fn old_array_fields_are_refused() {
        let mut message = head(6, 1, 1, 8);
        message.extend(b"field\0\0\0\0\0\0\0\x01");
        message.extend([0; 27]);
        message.extend(int(4, 32));
        assert!(refused(&message, "version 1"));
    }

    #[test]
    fn a_cut_message_is_an_error() {
        for (name, message) in wrapped(&float(IEEE, 8, 127)) {
            for end in 0..message.len() {
                assert!(check(&message[..end]).is_err(), "{name}, {end} bytes");
            }
        }
        // Many values of a large size, and no bytes.
        let mut names = head(8, 3, 1, u32::MAX);
        names.extend(int(4, 32));
        names.extend(b"A\0");
        assert!(check(&names).is_err());
    }

    #[test]
    fn deep_nesting_is_refused() {
        let nested = |n| [head(9, 1, 0, 16).repeat(n), int(4, 32)].concat();
        assert!(check(&nested(MAX_DEPTH)).is_ok());
        assert!(refused(&nested(MAX_DEPTH + 1), "nested"));
    }
}
