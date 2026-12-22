// SPDX-License-Identifier: Apache-2.0
//! Plain strings made indeterminate (kept out of `collation.rs`, which is at its size cap).

use std::sync::Arc;

use krishiv_types::{Collation, DataType};

/// `t` with every plain `STRING` in it (map keys and values included) made `string collate null`.
pub(super) fn indeterminate_strings(t: &DataType) -> DataType {
    match t {
        DataType::String => DataType::collated_string(Collation::INDETERMINATE),
        DataType::Map(m) => DataType::Map(Arc::new(krishiv_types::MapType::new(
            indeterminate_strings(m.key_type()),
            indeterminate_strings(m.value_type()),
            m.value_contains_null(),
        ))),
        other => other.clone(),
    }
}
