// SPDX-License-Identifier: Apache-2.0
//! One dataset: its shape and types, and its elements.

use hdf5_reader::Datatype;
use krishiv_io::{FormatError, FormatResult};

use super::storage::lower;
use super::types::{Hdf5Type, Stored, check_fields, column, complex, fixed, slice, stored_size};
use super::{Limits, layout};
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
        layout::check(&raw.raw_datatype().map_err(lower)?)?;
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
        check_fields(places.iter().map(|p| (p.start, p.size)), element_size)?;
        if places.is_empty() {
            return Err(bad_metadata("an HDF5 compound has no fields"));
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
        let raw = self.raw.read_raw_bytes().map_err(lower)?;
        if Some(raw.len()) != bytes {
            return Err(bad_chunk("an HDF5 dataset is not as long as its shape"));
        }
        self.decode(&raw)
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
            let bytes = (chunk.shape().iter()).try_fold(self.element_size, |n, len| {
                n.checked_mul(usize::try_from(*len).ok()?)
            });
            if Some(chunk.bytes().len()) != bytes {
                return Err(bad_chunk("an HDF5 chunk is not as long as its shape"));
            }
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
        // One budget for all columns. Text and sequences can be longer than
        // what refers to them, and many elements can refer to one value.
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
        if let Stored::Fixed(packer) = &place.stored {
            // The values only: the padding of the stored elements is dropped.
            let size = count.checked_mul(packer.packed());
            take(room, size, self.limits.read_bytes)?;
            bytes.reserve_exact(size.unwrap_or(0));
            if place.size == self.element_size {
                packer.pack(raw, &mut bytes)?;
            } else {
                for row in raw.chunks_exact(self.element_size) {
                    packer.pack(slice(row, place.start, place.size, name)?, &mut bytes)?;
                }
            }
            return Ok(Elements::Fixed(bytes));
        }
        // The offsets count against the budget too: a value can be empty.
        let table = (count.checked_add(1)).and_then(|n| n.checked_mul(size_of::<usize>()));
        take(room, table, self.limits.read_bytes)?;
        let mut offsets = Vec::with_capacity(count + 1);
        offsets.push(0);
        for row in raw.chunks_exact(self.element_size) {
            let value = slice(row, place.start, place.size, name)?;
            let before = bytes.len();
            // What the value took while it was decoded, trimmed or not.
            let mut held = 0;
            match &place.stored {
                Stored::Fixed(packer) => packer.pack(value, &mut bytes)?,
                Stored::Text(padding) => bytes.extend_from_slice(padding.trim(value)),
                Stored::HeapText(padding) => {
                    let value = self.heap(value, 1, *room)?;
                    held = value.len();
                    bytes.extend_from_slice(padding.trim(&value));
                }
                Stored::Heap(packer) => {
                    let value = self.heap(value, packer.stored(), *room)?;
                    held = value.len();
                    packer.pack(&value, &mut bytes)?;
                }
            }
            take(
                room,
                Some(held.max(bytes.len() - before)),
                self.limits.read_bytes,
            )?;
            offsets.push(bytes.len());
        }
        Ok(Elements::Variable { offsets, bytes })
    }

    /// The value that `reference` points to. Its length comes first there.
    fn heap(&self, reference: &[u8], size: usize, room: usize) -> FormatResult<Vec<u8>> {
        let count = (reference.first_chunk::<4>())
            .ok_or_else(|| bad_chunk("an HDF5 reference ends early"))?;
        let len =
            (usize::try_from(u32::from_le_bytes(*count)).ok()).and_then(|n| n.checked_mul(size));
        if len.is_none_or(|n| n > room) {
            return Err(too_large("HDF5 text and sequences", self.limits.read_bytes));
        }
        self.raw
            .resolve_vlen_reference_bytes(reference, size)
            .map_err(lower)
    }
}

/// Takes `n` bytes from what is left of the budget of `limit`.
fn take(room: &mut usize, n: Option<usize>, limit: usize) -> FormatResult<()> {
    *room =
        (n.and_then(|n| room.checked_sub(n))).ok_or_else(|| too_large("HDF5 columns", limit))?;
    Ok(())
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
