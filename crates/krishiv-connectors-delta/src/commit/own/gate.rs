// SPDX-License-Identifier: Apache-2.0
//! Which tables Krishiv writes with its own commit path, and which commits need it (design §3).
//!
//! `delta_kernel` refuses a table whose protocol merely supports CHECK constraints, generated
//! columns or identity columns, so it refuses every table at writer versions 3 to 6. Krishiv does
//! not enforce those features either, but a table that uses none of them has nothing to enforce.
//! The refusal therefore follows what the metadata uses.
//!
//! No function here reads or writes the log: the caller asks them for the snapshot a commit goes on and for the protocol and
//! metadata it writes.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use delta_kernel::actions::Protocol;
use delta_kernel::schema::StructType;
use delta_kernel::snapshot::Snapshot;
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::{KernelError, SnapshotRef};
use krishiv_common::error::KrishivError;

use crate::commit::actions::refused_features;
use crate::commit::protocol::{FEATURES, feature};
use crate::error::from_kernel;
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
pub(crate) fn in_use(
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
pub(crate) fn check_writable(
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
pub(crate) fn kernel_refuses(protocol: &ReadProtocol, writer: i32) -> bool {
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

/// `snapshot` as the kernel plans a write on it: itself, or, when [`kernel_refuses`] its protocol,
/// the same version, files and metadata under the table-features protocol without the gated
/// features. The kernel's write state and stats schema follow the metadata and the features left,
/// so they are the table's own. For planning only: a commit is made on `snapshot`, whose protocol
/// it keeps.
///
/// # Errors
/// [`check_writable`]'s, so that a table that uses a gated feature is never planned; the kernel's.
pub(crate) fn plannable(table: &str, snapshot: &SnapshotRef) -> Result<SnapshotRef, KrishivError> {
    let kernel = |err: &KernelError| from_kernel(err, table);
    let configuration = snapshot.table_configuration();
    let writer = configuration.protocol().min_writer_version();
    let read = ReadProtocol::of(snapshot);
    if !kernel_refuses(&read, writer) {
        return Ok(Arc::clone(snapshot));
    }
    let used = in_use(&read.configuration, &snapshot.schema());
    check_writable(table, &read, writer, &used)?;
    let reader = read.min_reader_version;
    let left = |f: &&str| !GATED.contains(f);
    let writer_features: Vec<&str> = if writer == 7 {
        let listed = read.writer_features.iter().flatten();
        listed.map(String::as_str).filter(left).collect()
    } else {
        FEATURES
            .iter()
            .filter(|f| {
                f.legacy
                    .is_some_and(|(r, since)| reader >= r && writer >= since)
            })
            .map(|f| f.name)
            .filter(left)
            .collect()
    };
    let reader_features = read.reader_features.as_ref();
    let reader_features = reader_features.map(|f| f.iter().map(String::as_str));
    let protocol = Protocol::try_new(reader, 7, reader_features, Some(writer_features))
        .map_err(|err| kernel(&err))?;
    let accepted = TableConfiguration::try_new(
        configuration.metadata().clone(),
        protocol,
        configuration.table_root().clone(),
        configuration.version(),
    )
    .map_err(|err| kernel(&err))?;
    Snapshot::new(snapshot.log_segment().clone(), accepted)
        .map(Arc::new)
        .map_err(|err| kernel(&err))
}
