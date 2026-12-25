// SPDX-License-Identifier: Apache-2.0
//! One dataset: its shape and types, and its elements.

use hdf5_reader::Datatype;
use krishiv_io::{FormatError, FormatResult};

use super::Limits;
use super::storage::lower;
use super::types::{Hdf5Type, Stored, column, complex, fixed, pack, slice, stored_size};
use crate::Elements;
use crate::error::{bad_chunk, bad_metadata, too_large, unsupported};

/// Chunks of one dataset, at most: the list of them is held in memory.
const MAX_CHUNKS: u64 = 1 << 24;

/// A column: the values of a dataset, or of one field of its compound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hdf5Column {
    /// The field, or the last part of the dataset's path.
    pub name: String,
    /// What each element is.
    pub data_type: Hdf5Type,
}

/// Where a column is in a stored element.
#[derive(Debug, Clone)]
struct Place {
    start: usize,
    size: usize,
    stored: Stored,
}

/// A dataset of an open file.
pub struct Hdf5Dataset {
    raw: hdf5_reader::Dataset,
    limits: Limits,
    columns: Vec<Hdf5Column>,
    places: Vec<Place>,
    element_size: usize,
}

impl std::fmt::Debug for Hdf5Dataset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hdf5Dataset")
            .field("shape", &self.shape())
            .field("chunk_shape", &self.chunk_shape())
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

/// Decoded elements of one chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hdf5Chunk {
    /// Where its first element is in the dataset.
    pub offset: Vec<u64>,
    /// Its shape. A chunk at the edge has its full shape too: elements
    /// outside the dataset hold anything.
    pub shape: Vec<u64>,
    /// The elements in C order, one entry per column.
    pub columns: Vec<Elements>,
}

impl Hdf5Dataset {
    pub(super) fn new(raw: hdf5_reader::Dataset, name: &str, limits: Limits) -> FormatResult<Self> {
        let heap = raw.vlen_reference_size();
        let dt = raw.dtype();
        standard_number(&raw)?;
        let element_size = stored_size(dt, heap)?;
        if element_size == 0 {
            return Err(bad_metadata("an HDF5 element has no size"));
        }
        let mut columns = Vec::new();
        let mut places = Vec::new();
        let mut add = |name: &str, dt: &Datatype, start: usize| {
            let (data_type, stored) = column(dt)?;
            columns.push(Hdf5Column {
                name: name.to_owned(),
                data_type,
            });
            places.push(Place {
                start,
                size: stored_size(dt, heap)?,
                stored,
            });
            Ok::<_, FormatError>(())
        };
        match dt {
            Datatype::Compound { fields, .. } if !is_complex(dt) => {
                for f in fields {
                    let start = usize::try_from(f.byte_offset)
                        .map_err(|_| bad_metadata("an HDF5 field is too far to address"))?;
                    add(&f.name, &f.datatype, start)?;
                }
            }
            _ => add(name, dt, 0)?,
        }
        Ok(Self {
            raw,
            limits,
            columns,
            places,
            element_size,
        })
    }

    /// The dimensions; none for a single value.
    #[must_use]
    pub fn shape(&self) -> &[u64] {
        self.raw.shape()
    }

    /// The dimensions of a chunk, or `None` when the data is in one piece.
    #[must_use]
    pub fn chunk_shape(&self) -> Option<Vec<u64>> {
        let chunks = self.raw.chunks()?;
        Some(chunks.into_iter().map(u64::from).collect())
    }

    /// One column per field of a compound, or a single one.
    #[must_use]
    pub fn columns(&self) -> &[Hdf5Column] {
        &self.columns
    }

    /// How many elements there are. An empty dataspace has none.
    ///
    /// # Errors
    /// When the count is too large for a `u64`.
    pub fn element_count(&self) -> FormatResult<u64> {
        self.raw.num_elements().map_err(lower)
    }

    /// Every element in C order, one entry per column. Chunks that were
    /// never written hold the fill value.
    ///
    /// # Errors
    /// When the elements take more than [`Limits::read_bytes`], a read fails
    /// or the data is damaged.
    pub fn read(&self) -> FormatResult<Vec<Elements>> {
        self.check_chunk_count()?;
        let bytes = usize::try_from(self.element_count()?)
            .ok()
            .and_then(|n| n.checked_mul(self.element_size));
        if bytes.is_none_or(|n| n > self.limits.read_bytes) {
            return Err(too_large("HDF5 dataset", self.limits.read_bytes));
        }
        self.decode(&self.raw.read_raw_bytes().map_err(lower)?)
    }

    /// The chunks that were written, decoded one at a time. A chunk that is
    /// not among them holds the fill value; [`Self::read`] fills it in. Data
    /// in one piece is one chunk.
    ///
    /// # Errors
    /// When the list of the chunks cannot be read; each item can fail too.
    pub fn chunks(&self) -> FormatResult<impl Iterator<Item = FormatResult<Hdf5Chunk>> + '_> {
        self.check_chunk_count()?;
        let (chunks, whole) = if self.raw.chunks().is_some() {
            (Some(self.raw.iter_chunks().map_err(lower)?), None)
        } else {
            (None, Some(()))
        };
        let whole = whole.map(|()| {
            Ok(Hdf5Chunk {
                offset: vec![0; self.shape().len()],
                shape: self.shape().to_vec(),
                columns: self.read()?,
            })
        });
        let chunks = chunks.into_iter().flatten().map(|chunk| {
            let chunk = chunk.map_err(lower)?;
            Ok(Hdf5Chunk {
                offset: chunk.offsets().to_vec(),
                shape: chunk.shape().to_vec(),
                columns: self.decode(chunk.bytes())?,
            })
        });
        Ok(whole.into_iter().chain(chunks))
    }

    /// Refuses a shape that claims more chunks than can be listed.
    fn check_chunk_count(&self) -> FormatResult<()> {
        let Some(chunk) = self.chunk_shape() else {
            return Ok(());
        };
        if chunk.contains(&0) || chunk.len() != self.shape().len() {
            return Err(bad_metadata("an HDF5 chunk shape does not fit its dataset"));
        }
        let count = (self.shape().iter().zip(&chunk))
            .try_fold(1_u64, |n, (len, chunk)| n.checked_mul(len.div_ceil(*chunk)));
        if count.is_none_or(|n| n > MAX_CHUNKS) {
            return Err(unsupported(format!(
                "HDF5 datasets of more than {MAX_CHUNKS} chunks"
            )));
        }
        Ok(())
    }

    /// The columns of the stored elements `raw`.
    fn decode(&self, raw: &[u8]) -> FormatResult<Vec<Elements>> {
        if !raw.len().is_multiple_of(self.element_size) {
            return Err(bad_chunk("an HDF5 chunk ends inside an element"));
        }
        // Text and sequences can be longer than what refers to them, and
        // many elements can refer to one value.
        let mut room = self.limits.read_bytes;
        (self.places.iter().zip(&self.columns))
            .map(|(place, column)| self.decode_column(place, &column.name, raw, &mut room))
            .collect()
    }

    fn decode_column(
        &self,
        place: &Place,
        name: &str,
        raw: &[u8],
        room: &mut usize,
    ) -> FormatResult<Elements> {
        let count = raw.len() / self.element_size;
        let mut bytes = Vec::new();
        if let Stored::Fixed(dt) = &place.stored {
            bytes.reserve_exact(count * place.size.min(self.element_size));
            if place.start == 0 && place.size == self.element_size {
                pack(dt, raw, &mut bytes)?;
            } else {
                for row in raw.chunks_exact(self.element_size) {
                    pack(dt, slice(row, place.start, place.size, name)?, &mut bytes)?;
                }
            }
            return Ok(Elements::Fixed(bytes));
        }
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0);
        for row in raw.chunks_exact(self.element_size) {
            let value = slice(row, place.start, place.size, name)?;
            let before = bytes.len();
            match &place.stored {
                Stored::Fixed(dt) => pack(dt, value, &mut bytes)?,
                Stored::Text(padding) => bytes.extend_from_slice(padding.trim(value)),
                Stored::HeapText(padding) => {
                    bytes.extend_from_slice(padding.trim(&self.heap(value, 1, *room)?));
                }
                Stored::Heap(dt) => {
                    let size = stored_size(dt, 0)?;
                    let value = self.heap(value, size, *room)?;
                    if size == 0 || !value.len().is_multiple_of(size) {
                        return Err(bad_chunk("an HDF5 sequence ends inside an element"));
                    }
                    pack(dt, &value, &mut bytes)?;
                }
            }
            *room = (room.checked_sub(bytes.len() - before))
                .ok_or_else(|| too_large("HDF5 text and sequences", self.limits.read_bytes))?;
            offsets.push(bytes.len());
        }
        Ok(Elements::Variable { offsets, bytes })
    }

    /// The value that `reference` points to. Its length comes first there.
    fn heap(&self, reference: &[u8], size: usize, room: usize) -> FormatResult<Vec<u8>> {
        let len = (reference.first_chunk::<4>())
            .and_then(|n| usize::try_from(u32::from_le_bytes(*n)).ok())
            .and_then(|n| n.checked_mul(size));
        if len.is_none_or(|n| n > room) {
            return Err(too_large("HDF5 text and sequences", self.limits.read_bytes));
        }
        self.raw
            .resolve_vlen_reference_bytes(reference, size)
            .map_err(lower)
    }
}

fn is_complex(dt: &Datatype) -> bool {
    let Datatype::Compound { fields, .. } = dt else {
        return false;
    };
    let fields = (fields.iter())
        .map(|f| Ok((f.name.clone(), fixed(&f.datatype, 0)?)))
        .collect::<FormatResult<Vec<_>>>();
    fields.is_ok_and(|f| complex(&f).is_some())
}

/// Refuses numbers that do not use all their bits the usual way.
/// `hdf5-reader` drops that part of the datatype, and the values would be
/// wrong. Only for the dataset's own type, not for fields.
fn standard_number(raw: &hdf5_reader::Dataset) -> FormatResult<()> {
    let (size, float) = match raw.dtype() {
        Datatype::FixedPoint { size, .. } | Datatype::Bitfield { size, .. } => (*size, false),
        Datatype::FloatingPoint { size, .. } => (*size, true),
        _ => return Ok(()),
    };
    let message = raw.raw_datatype().map_err(lower)?;
    // Class and version, 3 bytes of flags, the size; then the properties: bit
    // offset and precision, and for floats where the exponent and mantissa are.
    let properties = message.get(8..).unwrap_or_default();
    let bits = u16::from(size) * 8;
    let whole = properties.first_chunk::<4>().is_some_and(|p| {
        u16::from_le_bytes([p[0], p[1]]) == 0 && u16::from_le_bytes([p[2], p[3]]) == bits
    });
    let ieee: Option<[u8; 4]> = match size {
        2 => Some([10, 5, 0, 10]),
        4 => Some([23, 8, 0, 23]),
        8 => Some([52, 11, 0, 52]),
        _ => None,
    };
    if !whole || (float && properties.get(4..8) != ieee.as_ref().map(<[u8; 4]>::as_slice)) {
        return Err(unsupported("HDF5 numbers of a non-standard bit layout"));
    }
    Ok(())
}
