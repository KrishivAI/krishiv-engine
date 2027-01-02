// SPDX-License-Identifier: Apache-2.0
//! [`WriteMessage`]: what one process of a write sends to the process that commits it. The files its writers
//! closed ([`WrittenDataFile`]) and their column sketches, as bytes.
//!
//! - **Not a stored format.** The bytes live as long as the write; the version in front refuses a message of
//!   another build instead of misreading it.
//! - **Layout**: little-endian; a string, byte string or list is its `u32` count and then its items; an optional
//!   value is one byte, 0 or 1, and then the value. A count is never trusted for an allocation, and bytes left
//!   over are an error.
//! - A partition value is one tag byte and the value; floats keep their exact bits. A literal no partition tuple
//!   holds (nested, `AboveMax`, `BelowMin`) is refused when encoding.
//! - The message names its table, its schema and its write, which the committing sink compares with its own
//!   (`sink.rs`): files of another table or statement are never committed.

use std::collections::BTreeMap;

use iceberg::spec::{Literal, PrimitiveLiteral, Struct};
use krishiv_common::error::{InternalError, KrishivError};

use super::data_file::WrittenDataFile;
use crate::plan::file_metrics::FileMetrics;

/// The version this build writes and reads.
pub(super) const VERSION: u16 = 1;

/// One task's compact sketches by field id; `None` when the task has none.
pub(super) type SketchBytes = Option<Vec<(i32, Vec<u8>)>>;

/// One process's part of a write (module docs).
#[derive(Debug)]
pub(super) struct WriteMessage {
    /// The table's UUID.
    pub(super) table: String,
    /// The id of the schema the files were written with.
    pub(super) schema_id: i32,
    /// The write's id.
    pub(super) write_id: String,
    /// The files written.
    pub(super) files: Vec<WrittenDataFile>,
    /// The sketches of each writer task.
    pub(super) sketches: Vec<SketchBytes>,
}

fn internal(what: impl std::fmt::Display) -> KrishivError {
    InternalError {
        message: format!("an Iceberg write message: {what}"),
    }
    .into()
}

impl WriteMessage {
    /// The message as bytes.
    ///
    /// # Errors
    /// An internal error for a partition value or a length the layout has no room for.
    pub(super) fn encode(&self) -> Result<Vec<u8>, KrishivError> {
        let mut out = Out(VERSION.to_le_bytes().to_vec());
        out.bytes(self.table.as_bytes())?;
        out.i32(self.schema_id);
        out.bytes(self.write_id.as_bytes())?;
        out.list(&self.files, Out::file)?;
        out.list(&self.sketches, |out, task| {
            out.option(task.as_ref(), |out, columns| {
                out.list(columns, |out, (id, sketch)| {
                    out.i32(*id);
                    out.bytes(sketch)
                })
            })
        })?;
        Ok(out.0)
    }

    /// The message `bytes` hold.
    ///
    /// # Errors
    /// An internal error for another version, and for bytes that are cut short, malformed or left over.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, KrishivError> {
        let mut r = In(bytes);
        let version = u16::from_le_bytes(r.array()?);
        if version != VERSION {
            return Err(internal(format_args!(
                "version {version}, this build reads {VERSION}"
            )));
        }
        let message = Self {
            table: r.string()?,
            schema_id: r.i32()?,
            write_id: r.string()?,
            files: r.list(In::file)?,
            sketches: r.list(|r| r.option(|r| r.list(|r| Ok((r.i32()?, r.bytes()?)))))?,
        };
        if !r.0.is_empty() {
            return Err(internal(format_args!("{} bytes left over", r.0.len())));
        }
        Ok(message)
    }
}

/// The bytes written so far.
struct Out(Vec<u8>);

impl Out {
    fn u8(&mut self, v: u8) {
        self.0.push(v);
    }

    fn i32(&mut self, v: i32) {
        self.0.extend(v.to_le_bytes());
    }

    fn i64(&mut self, v: i64) {
        self.0.extend(v.to_le_bytes());
    }

    fn u64(&mut self, v: u64) {
        self.0.extend(v.to_le_bytes());
    }

    fn count(&mut self, n: usize) -> Result<(), KrishivError> {
        let n = u32::try_from(n).map_err(|_| internal(format_args!("{n} items in one list")))?;
        self.0.extend(n.to_le_bytes());
        Ok(())
    }

    fn bytes(&mut self, v: &[u8]) -> Result<(), KrishivError> {
        self.count(v.len())?;
        self.0.extend_from_slice(v);
        Ok(())
    }

    fn list<T>(
        &mut self,
        items: &[T],
        mut item: impl FnMut(&mut Self, &T) -> Result<(), KrishivError>,
    ) -> Result<(), KrishivError> {
        self.count(items.len())?;
        items.iter().try_for_each(|i| item(self, i))
    }

    fn option<T>(
        &mut self,
        value: Option<T>,
        some: impl FnOnce(&mut Self, T) -> Result<(), KrishivError>,
    ) -> Result<(), KrishivError> {
        self.u8(u8::from(value.is_some()));
        value.map_or(Ok(()), |v| some(self, v))
    }

    fn file(&mut self, f: &WrittenDataFile) -> Result<(), KrishivError> {
        // Every field by name: a new one does not compile until the message carries it.
        let WrittenDataFile {
            location,
            size,
            rows,
            metrics,
            partition,
            spec_id,
            split_offsets,
            sort_order_id,
        } = f;
        self.bytes(location.as_bytes())?;
        self.u64(*size);
        self.u64(*rows);
        self.metrics(metrics)?;
        self.count(partition.iter().count())?;
        for value in partition.iter() {
            self.option(value, Self::literal)?;
        }
        self.i32(*spec_id);
        self.option(split_offsets.as_ref(), |out, offsets| {
            out.list(offsets, |out, o| {
                out.i64(*o);
                Ok(())
            })
        })?;
        self.option(*sort_order_id, |out, id| {
            out.i32(id);
            Ok(())
        })
    }

    fn metrics(&mut self, m: &FileMetrics) -> Result<(), KrishivError> {
        let FileMetrics {
            column_sizes,
            value_counts,
            null_counts,
            nan_counts,
            lower_bounds,
            upper_bounds,
        } = m;
        for counts in [column_sizes, value_counts, null_counts, nan_counts] {
            self.count(counts.len())?;
            for (id, n) in counts {
                self.i32(*id);
                self.u64(*n);
            }
        }
        for bounds in [lower_bounds, upper_bounds] {
            self.count(bounds.len())?;
            for (id, bound) in bounds {
                self.i32(*id);
                self.bytes(bound)?;
            }
        }
        Ok(())
    }

    fn literal(&mut self, value: &Literal) -> Result<(), KrishivError> {
        let refused = || internal(format_args!("the partition value {value:?}"));
        let Literal::Primitive(p) = value else {
            return Err(refused());
        };
        match p {
            PrimitiveLiteral::Boolean(v) => {
                self.u8(0);
                self.u8(u8::from(*v));
            }
            PrimitiveLiteral::Int(v) => {
                self.u8(1);
                self.i32(*v);
            }
            PrimitiveLiteral::Long(v) => {
                self.u8(2);
                self.i64(*v);
            }
            PrimitiveLiteral::Float(v) => {
                self.u8(3);
                self.0.extend(v.0.to_bits().to_le_bytes());
            }
            PrimitiveLiteral::Double(v) => {
                self.u8(4);
                self.u64(v.0.to_bits());
            }
            PrimitiveLiteral::String(v) => {
                self.u8(5);
                self.bytes(v.as_bytes())?;
            }
            PrimitiveLiteral::Binary(v) => {
                self.u8(6);
                self.bytes(v)?;
            }
            PrimitiveLiteral::Int128(v) => {
                self.u8(7);
                self.0.extend(v.to_le_bytes());
            }
            PrimitiveLiteral::UInt128(v) => {
                self.u8(8);
                self.0.extend(v.to_le_bytes());
            }
            PrimitiveLiteral::AboveMax | PrimitiveLiteral::BelowMin => return Err(refused()),
        }
        Ok(())
    }
}

/// The bytes not read yet.
struct In<'a>(&'a [u8]);

impl<'a> In<'a> {
    fn array<const N: usize>(&mut self) -> Result<[u8; N], KrishivError> {
        let (head, rest) = self
            .0
            .split_first_chunk::<N>()
            .ok_or_else(|| internal("cut short"))?;
        self.0 = rest;
        Ok(*head)
    }

    fn u8(&mut self) -> Result<u8, KrishivError> {
        self.array::<1>().map(|[b]| b)
    }

    fn i32(&mut self) -> Result<i32, KrishivError> {
        self.array().map(i32::from_le_bytes)
    }

    fn i64(&mut self) -> Result<i64, KrishivError> {
        self.array().map(i64::from_le_bytes)
    }

    fn u64(&mut self) -> Result<u64, KrishivError> {
        self.array().map(u64::from_le_bytes)
    }

    fn bool(&mut self) -> Result<bool, KrishivError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            b => Err(internal(format_args!("the flag {b}"))),
        }
    }

    fn slice(&mut self) -> Result<&'a [u8], KrishivError> {
        let n = u32::from_le_bytes(self.array()?);
        let (head, rest) = usize::try_from(n)
            .ok()
            .and_then(|n| self.0.split_at_checked(n))
            .ok_or_else(|| internal("cut short"))?;
        self.0 = rest;
        Ok(head)
    }

    fn bytes(&mut self) -> Result<Vec<u8>, KrishivError> {
        self.slice().map(<[u8]>::to_vec)
    }

    fn string(&mut self) -> Result<String, KrishivError> {
        String::from_utf8(self.bytes()?).map_err(internal)
    }

    /// Grows as items are read: a count larger than the bytes ends in "cut short".
    fn list<T>(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<T, KrishivError>,
    ) -> Result<Vec<T>, KrishivError> {
        let n = u32::from_le_bytes(self.array()?);
        let mut out = Vec::new();
        for _ in 0..n {
            out.push(item(self)?);
        }
        Ok(out)
    }

    fn map<T>(
        &mut self,
        mut value: impl FnMut(&mut Self) -> Result<T, KrishivError>,
    ) -> Result<BTreeMap<i32, T>, KrishivError> {
        Ok(self
            .list(|r| Ok((r.i32()?, value(r)?)))?
            .into_iter()
            .collect())
    }

    fn option<T>(
        &mut self,
        some: impl FnOnce(&mut Self) -> Result<T, KrishivError>,
    ) -> Result<Option<T>, KrishivError> {
        if self.bool()? {
            some(self).map(Some)
        } else {
            Ok(None)
        }
    }

    fn file(&mut self) -> Result<WrittenDataFile, KrishivError> {
        // Struct fields are evaluated in the order written here, which is the encoder's.
        Ok(WrittenDataFile {
            location: self.string()?,
            size: self.u64()?,
            rows: self.u64()?,
            metrics: FileMetrics {
                column_sizes: self.map(Self::u64)?,
                value_counts: self.map(Self::u64)?,
                null_counts: self.map(Self::u64)?,
                nan_counts: self.map(Self::u64)?,
                lower_bounds: self.map(Self::bytes)?,
                upper_bounds: self.map(Self::bytes)?,
            },
            partition: Struct::from_iter(self.list(|r| r.option(Self::literal))?),
            spec_id: self.i32()?,
            split_offsets: self.option(|r| r.list(Self::i64))?,
            sort_order_id: self.option(Self::i32)?,
        })
    }

    fn literal(&mut self) -> Result<Literal, KrishivError> {
        Ok(match self.u8()? {
            0 => Literal::bool(self.bool()?),
            1 => Literal::int(self.i32()?),
            2 => Literal::long(self.i64()?),
            3 => Literal::float(f32::from_bits(u32::from_le_bytes(self.array()?))),
            4 => Literal::double(f64::from_bits(self.u64()?)),
            5 => Literal::string(self.string()?),
            6 => Literal::binary(self.bytes()?),
            7 => Literal::Primitive(PrimitiveLiteral::Int128(i128::from_le_bytes(self.array()?))),
            8 => Literal::Primitive(PrimitiveLiteral::UInt128(u128::from_le_bytes(
                self.array()?,
            ))),
            tag => return Err(internal(format_args!("the partition value tag {tag}"))),
        })
    }
}
