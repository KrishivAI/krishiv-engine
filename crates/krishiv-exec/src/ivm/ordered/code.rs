// SPDX-License-Identifier: Apache-2.0
//! The sort code: bytes that compare as an `ORDER BY` compares its rows (layout: [`super`]).

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use crate::error::{Result, internal};
use crate::rows::norm_key::NormKeyEncoder;

/// The sentinel of a value.
const VALID: u8 = 1;
/// The sentinel of a NULL that sorts before every value.
const NULL_FIRST: u8 = 0;
/// The sentinel of a NULL that sorts after every value.
const NULL_LAST: u8 = 2;

/// One sort column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortColumn {
    /// The column's type.
    pub data_type: DataType,
    /// `DESC`.
    pub descending: bool,
    /// `NULLS FIRST`.
    pub nulls_first: bool,
}

/// Encodes sort columns, one code per row.
#[derive(Debug)]
pub struct SortCode {
    columns: Vec<(NormKeyEncoder, SortColumn)>,
}

impl SortCode {
    /// The encoder of `columns`, the most significant first.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type `norm v1` does not encode.
    pub fn new(columns: Vec<SortColumn>) -> Result<Self> {
        let columns = columns
            .into_iter()
            .map(|c| Ok((NormKeyEncoder::new(std::slice::from_ref(&c.data_type))?, c)))
            .collect::<Result<_>>()?;
        Ok(Self { columns })
    }

    /// The number of sort columns.
    #[must_use]
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// Whether there is no sort column.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Whether a code holds a collation key (it is then part of the state's name).
    #[must_use]
    pub fn collated(&self) -> bool {
        self.columns.iter().any(|(encoder, _)| encoder.collated())
    }

    /// The codes of `num_rows` rows.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the columns do not match the encoder.
    pub fn encode(&self, columns: &[ArrayRef], num_rows: usize) -> Result<Vec<Vec<u8>>> {
        if columns.len() != self.columns.len() {
            return Err(internal(format!(
                "a sort code of {} columns got {}",
                self.columns.len(),
                columns.len()
            )));
        }
        let mut codes = vec![Vec::new(); num_rows];
        for ((encoder, sort), column) in self.columns.iter().zip(columns) {
            let values = encoder.encode(std::slice::from_ref(column), num_rows)?;
            for (code, value) in codes.iter_mut().zip(values) {
                match value.split_first() {
                    Some((&VALID, bytes)) => {
                        code.push(VALID);
                        if sort.descending {
                            code.extend(bytes.iter().map(|b| !b));
                        } else {
                            code.extend_from_slice(bytes);
                        }
                    }
                    _ if sort.nulls_first => code.push(NULL_FIRST),
                    _ => code.push(NULL_LAST),
                }
            }
        }
        Ok(codes)
    }
}
