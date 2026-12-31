// SPDX-License-Identifier: Apache-2.0
//! The schema id of a state value: a `u16` BE directly before the bytes that need the state's value
//! schema, inside every envelope. The checkpoint manifest lists the schemas of a state by id, so a
//! later build can decode a row in the schema it was written with.

use bytes::{Buf as _, BufMut, Bytes};
use krishiv_common::error::{CannotLoadStateStoreUncategorized, KrishivError};

use crate::backend::{Result, internal};

/// The length of a schema id, in bytes.
pub const SCHEMA_ID_BYTES: usize = 2;

/// The number of one value schema of a state, as the checkpoint manifest lists it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ValueSchemaId(pub u16);

/// Writes `id`; the bytes encoded in that schema follow it.
pub fn put_schema_id(id: ValueSchemaId, out: &mut impl BufMut) {
    out.put_u16(id.0);
}

/// Reads the schema id at the start of `value` and returns it with the bytes after it.
///
/// # Errors
/// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` when `value` is too short, or its id is not one of
/// `known`: the value is damaged.
pub fn take_schema_id<'a>(
    value: &'a [u8],
    known: &[ValueSchemaId],
) -> Result<(ValueSchemaId, &'a [u8])> {
    let Some((id, rest)) = value.split_first_chunk::<SCHEMA_ID_BYTES>() else {
        return Err(damaged(format!(
            "a state value of {} bytes has no schema id",
            value.len()
        )));
    };
    let id = ValueSchemaId(u16::from_be_bytes(*id));
    if !known.contains(&id) {
        return Err(damaged(format!(
            "state value schema id {} is not one of {known:?}",
            id.0
        )));
    }
    Ok((id, rest))
}

fn damaged(why: String) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(why))
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::*;

    #[test]
    fn an_id_comes_back_with_the_bytes_after_it() {
        let mut b = BytesMut::new();
        put_schema_id(ValueSchemaId(258), &mut b);
        b.put_slice(b"row");
        assert_eq!(&b[..], b"\x01\x02row");
        let (id, rest) = take_schema_id(&b, &[ValueSchemaId(0), ValueSchemaId(258)])
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!((id, rest), (ValueSchemaId(258), &b"row"[..]));
    }

    #[test]
    fn an_unlisted_id_or_a_short_value_is_damage() {
        for value in [&b""[..], b"\0", b"\0\x01row"] {
            let e = take_schema_id(value, &[ValueSchemaId(0)])
                .err()
                .unwrap_or_else(|| panic!("{value:?} was read"));
            assert!(e.to_string().contains("CANNOT_LOAD_STATE_STORE"), "{e}");
        }
    }
}
