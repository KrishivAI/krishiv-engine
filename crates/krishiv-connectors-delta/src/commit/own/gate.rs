// SPDX-License-Identifier: Apache-2.0
//! Which tables Krishiv writes with its own commit path, and which commits need it (design §3).
//!
//! `delta_kernel` refuses a table whose protocol merely supports CHECK constraints, generated
//! columns or identity columns, so it refuses every table at writer versions 3 to 6. Krishiv does
//! not enforce those features either, but a table that uses none of them has nothing to enforce.
//! The refusal therefore follows what the metadata uses.
//!
//! Pure functions: the caller asks them for the snapshot a commit goes on and for the protocol and
//! metadata it writes.

use std::collections::{BTreeSet, HashMap};

use delta_kernel::schema::StructType;
use krishiv_common::error::KrishivError;

use crate::commit::actions::refused_features;
use crate::commit::protocol::{FEATURES, feature};
use crate::features::{
    ReadProtocol, WRITABLE, has_invariants, invalid_writer_version, unsupported_for_write,
};

/// The features the kernel refuses when a protocol supports them and Krishiv only when the table
/// uses them.
const GATED: &[&str] = &["checkConstraints", "generatedColumns", "identityColumns"];

/// The features that refuse a write while in use, whatever the protocol says: delta-spark reads
/// CHECK constraints from the configuration alone, and Krishiv writes no Variant value.
const ALWAYS: &[&str] = &["checkConstraints", "variantType"];

/// The writer versions [`check_writable`] takes, for messages.
const WRITERS: &str = "[1, 2, 3, 4, 5, 6, 7]";

/// The features of a metadata that Krishiv's writer does not enforce or write: column invariants,
/// CHECK constraints, generated columns, identity columns and Variant columns, nested ones
/// included.
pub(in crate::commit) fn in_use(
    configuration: &HashMap<String, String>,
    schema: &StructType,
) -> BTreeSet<&'static str> {
    let mut used = refused_features(configuration, schema);
    if has_invariants(schema) {
        used.insert("invariants");
    }
    used
}

/// Checks that Krishiv writes the table `table` (a name or path, for messages) at `writer`, its
/// `minWriterVersion`, where `used` is [`in_use`] of its metadata.
///
/// # Errors
/// `DELTA_INVALID_PROTOCOL_VERSION` for a writer version outside 1 to 7;
/// `DELTA_UNSUPPORTED_FEATURES_FOR_WRITE` naming every feature in the way, first those the
/// protocol supports, in its order.
pub(in crate::commit) fn check_writable(
    table: &str,
    protocol: &ReadProtocol,
    writer: i32,
    used: &BTreeSet<&'static str>,
) -> Result<(), KrishivError> {
    let mut refused: Vec<&str> = match writer {
        1..=6 => FEATURES
            .iter()
            .filter(|f| f.legacy.is_some_and(|(_, since)| writer >= since))
            .map(|f| f.name)
            .filter(|f| used.contains(f))
            .collect(),
        7 => {
            let mut refused = Vec::new();
            // A valid protocol lists a reader feature in both lists; one named only as a reader
            // feature is judged the same way.
            let listed = protocol.writer_features.iter().flatten();
            for f in listed.chain(protocol.reader_features.iter().flatten()) {
                let f = f.as_str();
                let known = WRITABLE.contains(&f) || GATED.contains(&f);
                if (!known || used.contains(f)) && !refused.contains(&f) {
                    refused.push(f);
                }
            }
            refused
        }
        _ => {
            return Err(invalid_writer_version(
                table,
                protocol.min_reader_version,
                writer,
                WRITERS,
            ));
        }
    };
    for f in ALWAYS {
        if used.contains(f) && !refused.contains(f) {
            refused.push(f);
        }
    }
    if refused.is_empty() {
        Ok(())
    } else {
        Err(unsupported_for_write(table, &refused))
    }
}

/// Whether the kernel refuses to write a table [`check_writable`] takes, because its protocol
/// supports a gated feature: listed at writer version 7, implied by versions 3 to 6.
pub(in crate::commit) fn kernel_refuses(protocol: &ReadProtocol, writer: i32) -> bool {
    if writer == 7 {
        let mut listed = protocol.writer_features.iter().flatten();
        listed.any(|f| GATED.contains(&f.as_str()))
    } else {
        GATED.iter().any(|f| {
            let legacy = feature(f).and_then(|f| f.legacy);
            legacy.is_some_and(|(_, since)| writer >= since)
        })
    }
}
