// SPDX-License-Identifier: Apache-2.0
//! `vortex.uuid`, the extension type of a UUID column (DuckDB writes it). The crates this one depends on do not register
//! it, and Vortex refuses the whole footer of a file with a type it does not know. Registered here, the file opens and
//! its other columns read, as in Spark; the UUID column itself is refused by `check_readable`.
//!
//! Vortex's own placeholder for foreign types (`ForeignExtDType`) does not do: it refuses a column that is not nullable.

use std::fmt;

use vortex_array::dtype::DType;
use vortex_array::dtype::extension::{ExtDType, ExtId, ExtVTable};
use vortex_array::scalar::ScalarValue;
use vortex_error::VortexResult;

/// A UUID column whose metadata and storage are kept as the file states them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct OpaqueUuid;

/// The metadata as stored, and the storage with a nullable top level.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Stored {
    bytes: Vec<u8>,
    storage: DType,
}

impl fmt::Display for Stored {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}B", self.bytes.len())
    }
}

impl ExtVTable for OpaqueUuid {
    type Metadata = Stored;
    type StoredMetadata = Vec<u8>;
    type NativeValue<'a> = &'a ScalarValue;

    fn id(&self) -> ExtId {
        ExtId::from("vortex.uuid")
    }

    fn serialize_metadata(&self, metadata: &Stored) -> VortexResult<Vec<u8>> {
        Ok(metadata.bytes.clone())
    }

    fn deserialize_metadata(&self, bytes: &[u8]) -> VortexResult<Vec<u8>> {
        Ok(bytes.to_vec())
    }

    fn metadata_from_storage(&self, bytes: Vec<u8>, storage: &DType) -> VortexResult<Stored> {
        Ok(Stored {
            bytes,
            storage: storage.as_nullable(),
        })
    }

    fn storage_dtype(metadata: &Stored) -> DType {
        metadata.storage.clone()
    }

    fn unpack_native<'a>(
        _: &'a ExtDType<Self>,
        value: &'a ScalarValue,
    ) -> VortexResult<&'a ScalarValue> {
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::dtype::extension::ExtDTypePlugin;
    use vortex_array::dtype::{DType, Nullability, PType};

    use super::OpaqueUuid;

    #[test]
    fn a_uuid_column_opens_nullable_or_not() {
        let byte = Arc::new(DType::Primitive(PType::U8, Nullability::NonNullable));
        for nullability in [Nullability::NonNullable, Nullability::Nullable] {
            let storage = DType::FixedSizeList(Arc::clone(&byte), 16, nullability);
            let uuid = OpaqueUuid.deserialize(&[4], storage.clone()).unwrap();
            assert_eq!(uuid.storage_dtype(), &storage);
        }
    }
}
