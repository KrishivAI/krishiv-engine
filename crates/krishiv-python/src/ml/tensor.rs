// SPDX-License-Identifier: Apache-2.0
//! One batch column as a tensor, handed over by DLPack.
//!
//! A column is copied once into a buffer of the process allocator, outside
//! the engine's memory pool, so a tensor may outlive the batch, the loader and
//! the session. Its deleter only frees that buffer: it needs neither the GIL
//! nor the engine and may run on any thread.
//!
//! No Python type appears here, so the tests compile this file on its own.

use std::ffi::c_void;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_buffer::MutableBuffer;
use arrow_schema::{DataType as ArrowType, Schema};
use krishiv_common::error::{KrishivError, KrishivMlLoaderInvalidArgument};

type Result<T> = std::result::Result<T, KrishivError>;

/// `kDLCPU`.
const CPU: i32 = 1;

/// `DLDevice` of DLPack.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct DLDevice {
    pub(crate) device_type: i32,
    pub(crate) device_id: i32,
}

/// `DLDataType` of DLPack.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DLDataType {
    pub(crate) code: u8,
    pub(crate) bits: u8,
    pub(crate) lanes: u16,
}

impl DLDataType {
    const fn int(bits: u8) -> Self {
        Self {
            code: 0,
            bits,
            lanes: 1,
        }
    }

    const fn float(bits: u8) -> Self {
        Self {
            code: 2,
            bits,
            lanes: 1,
        }
    }

    const BOOL: Self = Self {
        code: 6,
        bits: 8,
        lanes: 1,
    };
}

/// `DLTensor` of DLPack.
#[repr(C)]
#[derive(Debug)]
pub(crate) struct DLTensor {
    pub(crate) data: *mut c_void,
    pub(crate) device: DLDevice,
    pub(crate) ndim: i32,
    pub(crate) dtype: DLDataType,
    pub(crate) shape: *mut i64,
    pub(crate) strides: *mut i64,
    pub(crate) byte_offset: u64,
}

/// `DLManagedTensor` of DLPack (the unversioned struct, which every PyTorch
/// release reads).
#[repr(C)]
#[derive(Debug)]
pub(crate) struct DLManagedTensor {
    pub(crate) dl_tensor: DLTensor,
    pub(crate) manager_ctx: *mut c_void,
    pub(crate) deleter: Option<unsafe extern "C" fn(*mut DLManagedTensor)>,
}

/// A column copied into memory of its own.
#[derive(Debug)]
pub(crate) struct Tensor {
    buffer: MutableBuffer,
    dtype: DLDataType,
    /// Rows, and the vector length of a two-dimensional tensor.
    shape: [i64; 2],
    ndim: i32,
}

/// What a managed tensor points into.
struct Owned {
    managed: DLManagedTensor,
    shape: [i64; 2],
    strides: [i64; 2],
    buffer: MutableBuffer,
}

impl Tensor {
    /// Copies `column`.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_ARGUMENT` naming the column, for a null or
    /// a type [`check_type`] refuses.
    pub(crate) fn copy(name: &str, column: &ArrayRef) -> Result<Self> {
        check_type(name, column.data_type())?;
        if column.logical_null_count() > 0 {
            return Err(has_nulls(name));
        }
        let rows = column.len();
        macro_rules! flat {
            ($ty:ty, $dtype:expr) => {
                Self::flat(
                    column.as_primitive::<$ty>().values().inner().as_slice(),
                    $dtype,
                    rows,
                )
            };
        }
        match column.data_type() {
            ArrowType::Int8 => flat!(Int8Type, DLDataType::int(8)),
            ArrowType::Int16 => flat!(Int16Type, DLDataType::int(16)),
            ArrowType::Int32 => flat!(Int32Type, DLDataType::int(32)),
            ArrowType::Int64 => flat!(Int64Type, DLDataType::int(64)),
            ArrowType::Float32 => flat!(Float32Type, DLDataType::float(32)),
            ArrowType::Float64 => flat!(Float64Type, DLDataType::float(64)),
            ArrowType::Boolean => {
                let mut buffer = MutableBuffer::with_capacity(rows);
                buffer.extend(column.as_boolean().values().iter().map(u8::from));
                Ok(Self {
                    buffer,
                    dtype: DLDataType::BOOL,
                    shape: [dimension(rows)?, 1],
                    ndim: 1,
                })
            }
            ArrowType::FixedSizeList(_, length) => {
                let list = column.as_fixed_size_list();
                let width = usize::try_from(*length).unwrap_or(0);
                let start = list.value_offset_at(0);
                let values = list.values().slice(start, rows.saturating_mul(width));
                let mut tensor = Self::copy(name, &values)?;
                tensor.shape = [dimension(rows)?, i64::from(*length)];
                tensor.ndim = 2;
                Ok(tensor)
            }
            other => Err(refused(name, other)),
        }
    }

    fn flat(bytes: &[u8], dtype: DLDataType, rows: usize) -> Result<Self> {
        let mut buffer = MutableBuffer::with_capacity(bytes.len());
        buffer.extend_from_slice(bytes);
        Ok(Self {
            buffer,
            dtype,
            shape: [dimension(rows)?, 1],
            ndim: 1,
        })
    }

    /// Gives the tensor to a DLPack consumer, which frees it by calling the
    /// struct's `deleter` once.
    pub(crate) fn into_managed(self) -> *mut DLManagedTensor {
        let strides = if self.ndim == 2 {
            [self.shape[1], 1]
        } else {
            [1, 1]
        };
        let owned = Box::into_raw(Box::new(Owned {
            managed: DLManagedTensor {
                dl_tensor: DLTensor {
                    data: std::ptr::null_mut(),
                    device: DLDevice {
                        device_type: CPU,
                        device_id: 0,
                    },
                    ndim: self.ndim,
                    dtype: self.dtype,
                    shape: std::ptr::null_mut(),
                    strides: std::ptr::null_mut(),
                    byte_offset: 0,
                },
                manager_ctx: std::ptr::null_mut(),
                deleter: Some(delete),
            },
            shape: self.shape,
            strides,
            buffer: self.buffer,
        }));
        // SAFETY: `owned` comes from `Box::into_raw` just above, so it is
        // valid, aligned and not aliased. The pointers written point into the
        // box, or into the buffer the box owns, and the box is not moved or
        // freed before `delete` runs.
        unsafe {
            (*owned).managed.dl_tensor.data = (*owned).buffer.as_mut_ptr().cast();
            (*owned).managed.dl_tensor.shape = (&raw mut (*owned).shape).cast();
            (*owned).managed.dl_tensor.strides = (&raw mut (*owned).strides).cast();
            (*owned).managed.manager_ctx = owned.cast();
            &raw mut (*owned).managed
        }
    }
}

/// Frees a tensor made by [`Tensor::into_managed`].
///
/// # Safety
/// `managed` is null, or a pointer `into_managed` returned that was not
/// deleted before.
unsafe extern "C" fn delete(managed: *mut DLManagedTensor) {
    if managed.is_null() {
        return;
    }
    // SAFETY: by the contract above `managed` is live and its `manager_ctx`
    // is the box `into_managed` leaked, dropped here once.
    drop(unsafe { Box::from_raw((*managed).manager_ctx.cast::<Owned>()) });
}

fn dimension(rows: usize) -> Result<i64> {
    i64::try_from(rows).map_err(|_| {
        KrishivMlLoaderInvalidArgument {
            argument: "global_batch_size".to_owned(),
            reason: format!("{rows} rows do not fit one tensor"),
        }
        .into()
    })
}

/// The bytes the tensor of `column` takes: what to reserve before the copy.
pub(crate) fn tensor_bytes(column: &ArrayRef) -> usize {
    fn width(data_type: &ArrowType) -> usize {
        match data_type {
            ArrowType::Boolean => 1,
            ArrowType::FixedSizeList(field, length) => {
                width(field.data_type()).saturating_mul(usize::try_from(*length).unwrap_or(0))
            }
            other => other.primitive_width().unwrap_or(0),
        }
    }
    column.len().saturating_mul(width(column.data_type()))
}

/// Checks the output columns of a loader query: at least one, no name twice,
/// every name of `keep_arrow` among them, and a tensor type for the others.
///
/// # Errors
/// `KRISHIV_ML_LOADER.INVALID_ARGUMENT`.
pub(crate) fn check_columns(schema: &Schema, keep_arrow: &[String]) -> Result<()> {
    if schema.fields().is_empty() {
        return Err(invalid("df", "the query has no column".to_owned()));
    }
    // First: a misspelled name leaves its column to fail the type check, which hides the cause.
    for name in keep_arrow {
        if schema.fields().iter().all(|f| f.name() != name) {
            return Err(invalid(
                "keep_arrow",
                format!("the query has no column `{name}`"),
            ));
        }
    }
    for (i, field) in schema.fields().iter().enumerate() {
        let name = field.name();
        if schema.fields().iter().take(i).any(|f| f.name() == name) {
            return Err(invalid(
                "df",
                format!("two columns are named `{name}`; a batch is a dict, so rename one"),
            ));
        }
        if !keep_arrow.contains(name) {
            check_type(name, field.data_type())?;
        }
    }
    Ok(())
}

/// Checks that a column of this type becomes a tensor.
///
/// # Errors
/// `KRISHIV_ML_LOADER.INVALID_ARGUMENT` naming the column and what to do.
pub(crate) fn check_type(name: &str, data_type: &ArrowType) -> Result<()> {
    match data_type {
        ArrowType::Boolean
        | ArrowType::Int8
        | ArrowType::Int16
        | ArrowType::Int32
        | ArrowType::Int64
        | ArrowType::Float32
        | ArrowType::Float64 => Ok(()),
        ArrowType::FixedSizeList(field, length)
            if *length > 0
                && matches!(field.data_type(), ArrowType::Float32 | ArrowType::Float64) =>
        {
            Ok(())
        }
        other => Err(refused(name, other)),
    }
}

fn refused(name: &str, data_type: &ArrowType) -> KrishivError {
    let hint = match data_type {
        ArrowType::Decimal32(..)
        | ArrowType::Decimal64(..)
        | ArrowType::Decimal128(..)
        | ArrowType::Decimal256(..) => "cast it to double, ",
        ArrowType::Date32 | ArrowType::Date64 => "use unix_date(), ",
        ArrowType::Timestamp(..) => "use unix_micros(), ",
        ArrowType::Float16 => "cast it to float, ",
        ArrowType::UInt8 | ArrowType::UInt16 | ArrowType::UInt32 | ArrowType::UInt64 => {
            "cast it to a signed integer, "
        }
        ArrowType::List(_) | ArrowType::LargeList(_) => {
            "store it as a vector of one fixed length, "
        }
        ArrowType::Struct(_) => "select its fields, ",
        _ => "",
    };
    invalid(
        "df",
        format!(
            "column `{name}` ({data_type}) does not become a tensor: {hint}leave it out, or name \
             it in keep_arrow to get a pyarrow array"
        ),
    )
}

fn has_nulls(name: &str) -> KrishivError {
    invalid(
        "df",
        format!(
            "column `{name}` has nulls, which a tensor cannot hold: replace them with coalesce(), \
             filter them out, or name the column in keep_arrow"
        ),
    )
}

/// An argument error of the loader.
pub(crate) fn invalid(argument: &str, reason: String) -> KrishivError {
    KrishivMlLoaderInvalidArgument {
        argument: argument.to_owned(),
        reason,
    }
    .into()
}
