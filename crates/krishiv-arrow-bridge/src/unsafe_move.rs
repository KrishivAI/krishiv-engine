// SPDX-License-Identifier: Apache-2.0
//! The crate's only `unsafe`: moving C Data Interface structs from one Arrow
//! major's Rust types to another's, and importing the moved array. The code is
//! written once and expanded per pair of majors.

/// Defines module `$name`, which moves exports of `$from` (an `arrow-array`
/// major) into `$to`'s. `$label` names the pair in errors.
macro_rules! unsafe_move {
    ($(#[$meta:meta])* $name:ident, $from:ident => $to:ident, $label:literal) => {
        $(#[$meta])*
        pub(crate) mod $name {
            use std::mem::{align_of, size_of};

            use $from::ffi::{FFI_ArrowArray as FromArray, FFI_ArrowSchema as FromSchema};
            use $from::Array;
            use $from::ffi::to_ffi;
            use $to::{ArrayRef, make_array};
            use $to::ffi::{FFI_ArrowArray as ToArray, FFI_ArrowSchema as ToSchema, from_ffi};

            use crate::{Result, arrow_error};

            // Both majors' structs are `#[repr(C)]` transcriptions of the C Data
            // Interface's `ArrowSchema` / `ArrowArray`; the reads below rely on it.
            // A change in either shows up here at compile time (field offsets are
            // checked in the `ffi_layout` tests, as far as private fields allow).
            const _: () = {
                assert!(size_of::<FromSchema>() == size_of::<ToSchema>());
                assert!(align_of::<FromSchema>() == align_of::<ToSchema>());
                assert!(size_of::<FromArray>() == size_of::<ToArray>());
                assert!(align_of::<FromArray>() == align_of::<ToArray>());
            };

            /// Moves an exported schema. `exported` is left released (release
            /// callback NULL), so dropping it frees nothing.
            pub(crate) fn schema(mut exported: FromSchema) -> ToSchema {
                let ptr = (&raw mut exported).cast::<ToSchema>();
                // SAFETY: `ptr` points to a live, aligned, initialised `FromSchema`,
                // which has the same `#[repr(C)]` layout as `ToSchema` (both
                // transcribe the C Data Interface's `ArrowSchema`; size and alignment
                // are asserted above, the offsets of public fields in `ffi_layout`, and
                // the round-trip tests cross every field). `from_raw` reads the
                // struct and writes an empty one (release NULL) in its place, so
                // `exported`'s drop runs no release and ownership of the export
                // passes to the result.
                unsafe { ToSchema::from_raw(ptr) }
            }

            /// Exports an array, imports it with its schema and validates it
            /// fully (the import itself trusts offsets and lengths). The export is
            /// made here so that array and schema always belong together. The
            /// result owns the export, which is released on an error too.
            /// Buffers are not copied, unless one is not aligned for its type.
            pub(crate) fn array(column: &dyn Array) -> Result<ArrayRef> {
                // An empty array may keep an offset into a values buffer it
                // exports as empty, so a new empty one is moved instead.
                let data = if column.is_empty() {
                    $from::new_empty_array(column.data_type()).to_data()
                } else {
                    column.to_data()
                };
                let (mut exported, c_schema) = to_ffi(&data)
                    .map_err(|e| arrow_error($label, "export batch", e))?;
                let c_schema = schema(c_schema);
                let ptr = (&raw mut exported).cast::<ToArray>();
                // SAFETY: as in `schema`: `ptr` points to a live, aligned, initialised
                // `FromArray` with `ToArray`'s layout; `from_raw` leaves it released,
                // so its drop frees nothing.
                let moved = unsafe { ToArray::from_raw(ptr) };
                // SAFETY: `moved` and `c_schema` are the export of `column` made above by
                // `$from`'s `to_ffi`, a conforming C Data Interface producer, so they
                // describe each other; the import keeps `moved` alive for as long as
                // its buffers are referenced and calls its release callback after.
                let imported = unsafe { from_ffi(moved, &c_schema) }
                    .map_err(|e| arrow_error($label, "import batch", e))?;
                imported
                    .validate_full()
                    .map_err(|e| arrow_error($label, "validate batch", e))?;
                Ok(make_array(imported))
            }
        }
    };
}

unsafe_move!(from_58, arrow_array_58 => arrow_array, "58 to 60");
unsafe_move!(
    #[cfg(feature = "arrow-59")]
    from_59, arrow_array_59 => arrow_array, "59 to 60"
);
unsafe_move!(
    #[cfg(feature = "arrow-59")]
    to_59, arrow_array => arrow_array_59, "60 to 59"
);
