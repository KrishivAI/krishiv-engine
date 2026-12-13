// SPDX-License-Identifier: Apache-2.0
//! Length checks on MCAP records before the `mcap` crate parses them.
//!
//! The crate's record parser allocates a string or byte field by its length
//! prefix before it reads the bytes, so a damaged prefix (up to 4 GiB) would
//! allocate that much from a record of a few bytes. Every record the reader
//! hands to [`mcap::parse_record`], and every summary record, is first
//! walked here field by field (`website/docs/spec/index.md` of
//! foxglove/mcap): each length prefix must fit in what is left of its
//! record, so nothing larger than the record itself is ever allocated.

/// A cursor over one record body.
struct Body<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Body<'a> {
    fn left(&self) -> usize {
        self.b.len() - self.at
    }

    fn skip(&mut self, n: usize) -> Result<(), String> {
        if n > self.left() {
            return Err(format!(
                "a field of {n} bytes where {} are left in the record",
                self.left()
            ));
        }
        self.at += n;
        Ok(())
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let start = self.at;
        self.skip(n)?;
        Ok(&self.b[start..self.at])
    }

    fn u32(&mut self) -> Result<usize, String> {
        let raw = self.take(4)?;
        let mut v = [0; 4];
        v.copy_from_slice(raw);
        usize::try_from(u32::from_le_bytes(v)).map_err(|_| "a length too large".to_owned())
    }

    fn u64(&mut self) -> Result<usize, String> {
        let raw = self.take(8)?;
        let mut v = [0; 8];
        v.copy_from_slice(raw);
        usize::try_from(u64::from_le_bytes(v)).map_err(|_| "a length too large".to_owned())
    }

    /// A u32-prefixed string or byte array.
    fn bytes32(&mut self) -> Result<(), String> {
        let n = self.u32()?;
        self.skip(n)
    }

    /// A u64-prefixed byte array.
    fn bytes64(&mut self) -> Result<(), String> {
        let n = self.u64()?;
        self.skip(n)
    }

    /// A u32 byte-length-prefixed map of strings to strings.
    fn string_map(&mut self) -> Result<(), String> {
        let n = self.u32()?;
        let inner = self.take(n)?;
        let mut m = Body { b: inner, at: 0 };
        while m.left() > 0 {
            m.bytes32()?;
            m.bytes32()?;
        }
        Ok(())
    }

    /// A u32 byte-length-prefixed array or map of fixed-size entries.
    fn fixed_entries(&mut self, entry: usize) -> Result<(), String> {
        let n = self.u32()?;
        if n % entry != 0 {
            return Err(format!("{n} bytes of {entry}-byte entries"));
        }
        self.skip(n)
    }
}

/// Checks that every length field of the record `opcode` with `body` lies
/// within the body. Opcode `0x00` is reserved as invalid and refused; other
/// unknown opcodes (private and future records) pass: they are skipped,
/// never parsed.
pub(crate) fn record(opcode: u8, body: &[u8]) -> Result<(), String> {
    let mut b = Body { b: body, at: 0 };
    let r = &mut b;
    match opcode {
        0x00 => return Err("a record of the reserved opcode 0x00".to_owned()),
        // Header: profile, library.
        0x01 => {
            r.bytes32()?;
            r.bytes32()?;
        }
        // Footer: summary start, summary offset start, CRC.
        0x02 => r.skip(20)?,
        // Schema: id, name, encoding, data.
        0x03 => {
            r.skip(2)?;
            r.bytes32()?;
            r.bytes32()?;
            r.bytes32()?;
        }
        // Channel: id, schema id, topic, message encoding, metadata.
        0x04 => {
            r.skip(4)?;
            r.bytes32()?;
            r.bytes32()?;
            r.string_map()?;
        }
        // Message: channel, sequence, log time, publish time, then data.
        0x05 => r.skip(22)?,
        // Chunk: times, uncompressed size and CRC, compression, records.
        0x06 => {
            r.skip(28)?;
            r.bytes32()?;
            r.bytes64()?;
        }
        // Message index: channel, (time, offset) entries.
        0x07 => {
            r.skip(2)?;
            r.fixed_entries(16)?;
        }
        // Chunk index: times, offset, length, channel offsets, index
        // length, compression, sizes.
        0x08 => {
            r.skip(32)?;
            r.fixed_entries(10)?;
            r.skip(8)?;
            r.bytes32()?;
            r.skip(16)?;
        }
        // Attachment: times, name, media type, data, CRC.
        0x09 => {
            r.skip(16)?;
            r.bytes32()?;
            r.bytes32()?;
            r.bytes64()?;
            r.skip(4)?;
        }
        // Attachment index: offset, length, times, data size, name, media
        // type.
        0x0A => {
            r.skip(40)?;
            r.bytes32()?;
            r.bytes32()?;
        }
        // Statistics: counts, times, per-channel counts.
        0x0B => {
            r.skip(42)?;
            r.fixed_entries(10)?;
        }
        // Metadata: name, map.
        0x0C => {
            r.bytes32()?;
            r.string_map()?;
        }
        // Metadata index: offset, length, name.
        0x0D => {
            r.skip(16)?;
            r.bytes32()?;
        }
        // Summary offset: opcode, start, length.
        0x0E => r.skip(17)?,
        // Data end: CRC.
        0x0F => r.skip(4)?,
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::record;

    #[test]
    fn length_prefixes_must_fit_in_the_record() {
        let mut schema = 1u16.to_le_bytes().to_vec();
        for f in [&b"Imu"[..], b"jsonschema", b"{}"] {
            schema.extend_from_slice(&u32::try_from(f.len()).unwrap().to_le_bytes());
            schema.extend_from_slice(f);
        }
        assert!(record(0x03, &schema).is_ok());
        let mut huge = schema.clone();
        huge[2..6].copy_from_slice(&0xFF00_0003_u32.to_le_bytes());
        assert!(record(0x03, &huge).is_err());
        assert!(record(0x03, &schema[..schema.len() - 1]).is_err());
        assert!(record(0x05, &[0; 21]).is_err());
        assert!(record(0x05, &[0; 22]).is_ok());
        // A map whose byte length is not a whole number of entries.
        let mut stats = vec![0; 42];
        stats.extend_from_slice(&7u32.to_le_bytes());
        stats.extend_from_slice(&[0; 7]);
        assert!(record(0x0B, &stats).is_err());
        // Private and future records are not parsed; opcode 0x00 is invalid.
        assert!(record(0x80, &[1, 2, 3]).is_ok());
        assert!(record(0x10, &[]).is_ok());
        assert!(record(0x00, &[]).is_err());
    }
}
