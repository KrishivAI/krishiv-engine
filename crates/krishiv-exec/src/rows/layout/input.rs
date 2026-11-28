// SPDX-License-Identifier: Apache-2.0
//! Keys read straight from the input columns (design `P3-perf3-A1`): the
//! hash of every row without writing a row ([`RowLayout::hash_columns`]),
//! a stored row compared with an input row ([`RowLayout::eq_input`]) and
//! an input row written into a table's partition only when its group is
//! new ([`RowLayout::push_input`]). Each writes and hashes what
//! [`RowLayout::encode`] does, byte for byte.

use super::*;
use arrow_buffer::Buffer;

/// One key column of an input batch, downcast once.
#[derive(Debug)]
enum Data<'a> {
    Bool(&'a BooleanArray),
    F32(&'a [f32]),
    F64(&'a [f64]),
    /// Fixed-width values: `w` bytes each, from byte `from` of `buf`.
    Fixed {
        w: usize,
        buf: Buffer,
        from: usize,
    },
    Offsets32 {
        offsets: &'a [i32],
        values: &'a [u8],
    },
    Offsets64 {
        offsets: &'a [i64],
        values: &'a [u8],
    },
    /// Arrow views and their data buffers.
    Views {
        views: &'a [u128],
        buffers: &'a [Buffer],
    },
}

#[derive(Debug)]
struct InColumn<'a> {
    data: Data<'a>,
    nulls: Option<NullBuffer>,
}

impl InColumn<'_> {
    #[inline]
    fn is_null(&self, k: usize) -> bool {
        self.nulls.as_ref().is_some_and(|n| n.is_null(k))
    }

    /// The bytes of string or binary value `k` (`scratch` holds an inline
    /// Arrow view's bytes).
    #[inline]
    fn bytes<'b>(&'b self, k: usize, scratch: &'b mut [u8; 16]) -> &'b [u8] {
        match &self.data {
            Data::Offsets32 { offsets, values } => {
                let (a, b) = (offsets.get(k).copied(), offsets.get(k + 1).copied());
                match (a, b) {
                    (Some(a), Some(b)) => values
                        .get(usize::try_from(a).unwrap_or(0)..usize::try_from(b).unwrap_or(0))
                        .unwrap_or_default(),
                    _ => &[],
                }
            }
            Data::Offsets64 { offsets, values } => {
                let (a, b) = (offsets.get(k).copied(), offsets.get(k + 1).copied());
                match (a, b) {
                    (Some(a), Some(b)) => values
                        .get(usize::try_from(a).unwrap_or(0)..usize::try_from(b).unwrap_or(0))
                        .unwrap_or_default(),
                    _ => &[],
                }
            }
            Data::Views { views, buffers } => {
                let v = views.get(k).copied().unwrap_or(0);
                #[expect(clippy::cast_possible_truncation, reason = "the view's fields")]
                let (len, index, at) = (
                    (v as u32) as usize,
                    (v >> 64) as u32 as usize,
                    (v >> 96) as u32 as usize,
                );
                if len <= INLINE_MAX {
                    *scratch = v.to_le_bytes();
                    scratch.get(4..4 + len).unwrap_or_default()
                } else {
                    buffers
                        .get(index)
                        .and_then(|b| b.as_slice().get(at..at + len))
                        .unwrap_or_default()
                }
            }
            _ => &[],
        }
    }

    /// The length of string or binary value `k`.
    #[inline]
    fn len_of(&self, k: usize) -> usize {
        match &self.data {
            Data::Offsets32 { offsets, .. } => match (offsets.get(k), offsets.get(k + 1)) {
                (Some(&a), Some(&b)) => usize::try_from(b - a).unwrap_or(0),
                _ => 0,
            },
            Data::Offsets64 { offsets, .. } => match (offsets.get(k), offsets.get(k + 1)) {
                (Some(&a), Some(&b)) => usize::try_from(b - a).unwrap_or(0),
                _ => 0,
            },
            Data::Views { views, .. } => views
                .get(k)
                .map_or(0, |&v| (v & u128::from(u32::MAX)) as usize),
            _ => 0,
        }
    }

    /// Fixed-width value `k`'s bytes.
    #[inline]
    fn fixed(&self, k: usize) -> &[u8] {
        match &self.data {
            Data::Fixed { w, buf, from } => buf
                .as_slice()
                .get(from + k * w..from + (k + 1) * w)
                .unwrap_or_default(),
            _ => &[],
        }
    }
}

/// The key columns of one input batch, validated against a layout.
#[derive(Debug)]
pub struct KeyInput<'a> {
    columns: Vec<InColumn<'a>>,
    len: usize,
}

impl<'a> KeyInput<'a> {
    /// Rows.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether some valid string or binary value is longer than inline
    /// (stops at the first).
    pub fn has_long(&self, layout: &RowLayout) -> bool {
        layout
            .columns
            .iter()
            .zip(&self.columns)
            .filter(|(c, _)| c.kind == Kind::View)
            .any(|(_, col)| (0..self.len).any(|k| !col.is_null(k) && col.len_of(k) > INLINE_MAX))
    }

    /// Bytes of row `k`'s long values (the heap bytes a new row appends).
    #[inline]
    pub fn long_bytes(&self, layout: &RowLayout, k: usize) -> usize {
        layout
            .columns
            .iter()
            .zip(&self.columns)
            .filter(|(c, _)| c.kind == Kind::View)
            .map(|(_, col)| {
                let len = col.len_of(k);
                if len > INLINE_MAX && !col.is_null(k) {
                    len
                } else {
                    0
                }
            })
            .sum()
    }
}

impl RowLayout {
    /// The `columns` of one batch as a [`KeyInput`].
    ///
    /// # Errors
    /// `INTERNAL_ERROR` where [`encode`](Self::encode) refuses: a wrong
    /// column count, columns of different lengths, a fixed-width column not
    /// of its key type, a NULL in a key declared non-nullable; and for a
    /// layout that has no stored hash or is lenient.
    pub fn key_input<'a>(&self, columns: &'a [ArrayRef]) -> Result<KeyInput<'a>> {
        if columns.len() != self.columns.len() {
            return Err(internal(format!(
                "{} key columns for a {}-key layout",
                columns.len(),
                self.columns.len()
            )));
        }
        if !self.hashed || self.lenient {
            return Err(internal(
                "keys read in place need a strict key layout".to_owned(),
            ));
        }
        let n = columns.first().map_or(0, Array::len);
        let mut out = Vec::with_capacity(columns.len());
        for (column, array) in self.columns.iter().zip(columns) {
            if array.len() != n {
                return Err(internal("key columns of different lengths".to_owned()));
            }
            let nulls = array.logical_nulls();
            if column.null_bit.is_none() && nulls.as_ref().is_some_and(|v| v.null_count() > 0) {
                return Err(internal("NULL in a key declared non-nullable".to_owned()));
            }
            let nulls = nulls.filter(|v| v.null_count() > 0);
            let data = match column.kind {
                Kind::View => views_of(array)?,
                kind => {
                    if array.data_type() != &column.data_type {
                        return Err(internal(format!(
                            "key column of type {} for a {} key",
                            array.data_type(),
                            column.data_type
                        )));
                    }
                    fixed_of(kind, array, n)?
                }
            };
            out.push(InColumn { data, nulls });
        }
        Ok(KeyInput {
            columns: out,
            len: n,
        })
    }

    /// The stored hash `h` of every row of `input`, with no row written:
    /// the hashes [`encode`](Self::encode) computes. The result holds no
    /// rows (`row` is empty) and goes back to the layout's spares on drop.
    pub fn hash_columns(&self, input: &KeyInput<'_>) -> EncodedKeys {
        let n = input.len;
        let Buffers {
            rows,
            heap,
            mut hashes,
        } = self.spares.take();
        hashes.clear();
        hashes.resize(n, fold(SEEDLESS, MIX));
        let strings = foldhash::fast::FixedState::with_seed(SEEDLESS);
        for (column, col) in self.columns.iter().zip(&input.columns) {
            hash_column(column.kind, col, &mut hashes, &strings);
        }
        for h in &mut hashes {
            *h = fold(*h, FINISH);
        }
        let mut keys = EncodedKeys {
            stride: self.stride,
            len: n,
            rows,
            heap,
            hashes,
            hashed: true,
            spares: Some(Arc::clone(&self.spares)),
        };
        keys.rows.clear();
        keys.heap.clear();
        keys
    }

    /// Whether the stored `row` (long values in `heap`, hash `h` as stored)
    /// has the key of input row `k` with hash `h`.
    #[inline]
    pub fn eq_input(
        &self,
        row: &[u8],
        heap: &[u8],
        input: &KeyInput<'_>,
        k: usize,
        h: u64,
    ) -> bool {
        if word(row, 0) != h || row.len() < self.stride {
            return false;
        }
        for (column, col) in self.columns.iter().zip(&input.columns) {
            let stored_null = column.null_bit.is_some_and(|b| {
                row.get(self.validity_at + b / 8)
                    .is_some_and(|v| (v >> (b % 8)) & 1 == 1)
            });
            let null = col.is_null(k);
            if stored_null != null {
                return false;
            }
            if null {
                continue;
            }
            let at = column.offset;
            let same = match (&col.data, column.kind) {
                (Data::Bool(a), Kind::Bool) => row[at] == u8::from(a.value(k)),
                (Data::F32(v), Kind::F32) => {
                    row[at..at + 4] == normalize32(v[k]).to_bits().to_le_bytes()
                }
                (Data::F64(v), Kind::F64) => {
                    row[at..at + 8] == normalize64(v[k]).to_bits().to_le_bytes()
                }
                (Data::Fixed { w, .. }, Kind::Fixed(_)) => row[at..at + w] == *col.fixed(k),
                (_, Kind::View) => {
                    let mut scratch = [0; 16];
                    let b = col.bytes(k, &mut scratch);
                    if view_len(row, at) != b.len() {
                        return false;
                    }
                    if b.len() <= INLINE_MAX {
                        row[at + 4..at + 4 + b.len()] == *b
                    } else {
                        row[at + 4..at + 8] == b[..4]
                            && heap_bytes(row, heap, at, b.len()) == Some(b)
                    }
                }
                _ => false,
            };
            if !same {
                return false;
            }
        }
        true
    }

    /// Appends the row of input row `k` (hash `h`) to `rows`, and its long
    /// values to `dst_heap`: the bytes [`encode`](Self::encode) then
    /// [`push_row`](Self::push_row) write.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a value over 4 GiB; nothing is appended then.
    pub fn push_input(
        &self,
        input: &KeyInput<'_>,
        k: usize,
        h: u64,
        rows: &mut Vec<u8>,
        dst_heap: &mut Vec<u8>,
    ) -> Result<()> {
        let (start, heap_start) = (rows.len(), dst_heap.len());
        rows.resize(start + self.stride, 0);
        let written = self.write_input(input, k, h, &mut rows[start..], dst_heap);
        if written.is_err() {
            rows.truncate(start);
            dst_heap.truncate(heap_start);
        }
        written
    }

    fn write_input(
        &self,
        input: &KeyInput<'_>,
        k: usize,
        h: u64,
        row: &mut [u8],
        dst_heap: &mut Vec<u8>,
    ) -> Result<()> {
        row[..8].copy_from_slice(&h.to_le_bytes());
        for (column, col) in self.columns.iter().zip(&input.columns) {
            if col.is_null(k) {
                if let Some(b) = column.null_bit {
                    row[self.validity_at + b / 8] |= 1 << (b % 8);
                }
                continue;
            }
            let at = column.offset;
            match (&col.data, column.kind) {
                (Data::Bool(a), Kind::Bool) => row[at] = u8::from(a.value(k)),
                (Data::F32(v), Kind::F32) => {
                    row[at..at + 4].copy_from_slice(&normalize32(v[k]).to_bits().to_le_bytes());
                }
                (Data::F64(v), Kind::F64) => {
                    row[at..at + 8].copy_from_slice(&normalize64(v[k]).to_bits().to_le_bytes());
                }
                (Data::Fixed { w, .. }, Kind::Fixed(_)) => {
                    row[at..at + w].copy_from_slice(col.fixed(k));
                }
                (_, Kind::View) => {
                    let mut scratch = [0; 16];
                    let b = col.bytes(k, &mut scratch);
                    let len = u32::try_from(b.len())
                        .map_err(|_| internal("a key value longer than 4 GiB".to_owned()))?;
                    row[at..at + 4].copy_from_slice(&len.to_le_bytes());
                    if b.len() <= INLINE_MAX {
                        row[at + 4..at + 4 + b.len()].copy_from_slice(b);
                    } else {
                        row[at + 4..at + 8].copy_from_slice(&b[..4]);
                        row[at + 8..at + 16]
                            .copy_from_slice(&(dst_heap.len() as u64).to_le_bytes());
                        dst_heap.extend_from_slice(b);
                    }
                }
                _ => return Err(internal("key column does not match its layout".to_owned())),
            }
        }
        Ok(())
    }
}

fn views_of(array: &ArrayRef) -> Result<Data<'_>> {
    let bad = || internal(format!("string key expected, got {}", array.data_type()));
    Ok(match array.data_type() {
        DataType::Utf8 => {
            let a = array.as_string_opt::<i32>().ok_or_else(bad)?;
            Data::Offsets32 {
                offsets: a.value_offsets(),
                values: a.value_data(),
            }
        }
        DataType::LargeUtf8 => {
            let a = array.as_string_opt::<i64>().ok_or_else(bad)?;
            Data::Offsets64 {
                offsets: a.value_offsets(),
                values: a.value_data(),
            }
        }
        DataType::Binary => {
            let a = array.as_binary_opt::<i32>().ok_or_else(bad)?;
            Data::Offsets32 {
                offsets: a.value_offsets(),
                values: a.value_data(),
            }
        }
        DataType::LargeBinary => {
            let a = array.as_binary_opt::<i64>().ok_or_else(bad)?;
            Data::Offsets64 {
                offsets: a.value_offsets(),
                values: a.value_data(),
            }
        }
        DataType::Utf8View => {
            let a = array.as_string_view_opt().ok_or_else(bad)?;
            Data::Views {
                views: a.views().as_ref(),
                buffers: a.data_buffers(),
            }
        }
        DataType::BinaryView => {
            let a = array.as_binary_view_opt().ok_or_else(bad)?;
            Data::Views {
                views: a.views().as_ref(),
                buffers: a.data_buffers(),
            }
        }
        _ => return Err(bad()),
    })
}

fn fixed_of(kind: Kind, array: &ArrayRef, n: usize) -> Result<Data<'_>> {
    Ok(match kind {
        Kind::Bool => Data::Bool(
            array
                .as_boolean_opt()
                .ok_or_else(|| internal("boolean key expected".to_owned()))?,
        ),
        Kind::F32 => Data::F32(
            array
                .as_primitive_opt::<Float32Type>()
                .ok_or_else(|| internal("float key expected".to_owned()))?
                .values()
                .as_ref(),
        ),
        Kind::F64 => Data::F64(
            array
                .as_primitive_opt::<Float64Type>()
                .ok_or_else(|| internal("double key expected".to_owned()))?
                .values()
                .as_ref(),
        ),
        Kind::Fixed(w) => {
            let data = array.to_data();
            let buf = data
                .buffers()
                .first()
                .filter(|b| b.len() >= (data.offset() + n) * w)
                .cloned()
                .ok_or_else(|| internal("fixed-width key buffer too short".to_owned()))?;
            Data::Fixed {
                w,
                buf,
                from: data.offset() * w,
            }
        }
        Kind::View => return Err(internal("view read as fixed".to_owned())),
    })
}

/// Mixes column `col`'s values into `hashes` (a NULL as `encode` does).
fn hash_column(
    kind: Kind,
    col: &InColumn<'_>,
    hashes: &mut [u64],
    strings: &foldhash::fast::FixedState,
) {
    for (k, h) in hashes.iter_mut().enumerate() {
        if col.is_null(k) {
            *h = mix(*h, NULL_HASH);
            continue;
        }
        *h = match (&col.data, kind) {
            (Data::Bool(a), _) => mix(*h, u64::from(u8::from(a.value(k)))),
            (Data::F32(v), _) => mix(*h, u64::from(normalize32(v[k]).to_bits())),
            (Data::F64(v), _) => mix(*h, normalize64(v[k]).to_bits()),
            (Data::Fixed { .. }, _) => col.fixed(k).chunks(8).fold(*h, |acc, chunk| {
                let mut word = [0u8; 8];
                word[..chunk.len()].copy_from_slice(chunk);
                mix(acc, u64::from_le_bytes(word))
            }),
            _ => {
                let mut scratch = [0; 16];
                let b = col.bytes(k, &mut scratch);
                if b.len() <= INLINE_MAX {
                    let mut v = [0u8; VIEW_BYTES];
                    #[expect(clippy::cast_possible_truncation, reason = "at most 12")]
                    v[..4].copy_from_slice(&(b.len() as u32).to_le_bytes());
                    v[4..4 + b.len()].copy_from_slice(b);
                    mix(*h, inline_hash(u128::from_le_bytes(v)))
                } else {
                    mix(*h, strings.hash_one(b))
                }
            }
        };
    }
}

#[cfg(test)]
mod tests;
