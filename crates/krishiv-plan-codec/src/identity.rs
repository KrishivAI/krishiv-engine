// SPDX-License-Identifier: Apache-2.0
//! Which table a scan reads or a write changes, to and from its wire form (codec feature `table_identity`), and the
//! typed option values its locations share with data source options.

use std::sync::Arc;

use krishiv_common::secret::{OptionValue, SecretUrl, SecretValue};
use krishiv_exec::planner::{TableBase, TableVersion as BaseVersion};
use krishiv_plan::{ReadSource, Scan, TableFormatIdentity, TableIdentity, TableStorage};

use crate::decode::{option as decode_option, required};
use crate::error::{CodecError, Result, corrupt};
use crate::proto as pb;

/// A plan carries plain text and `secret(scope, key)` references only.
pub(crate) fn option(key: &str, value: &OptionValue) -> Result<pb::OptionValue> {
    use pb::option_value::Kind;
    let kind = match value {
        OptionValue::Plain(s) => Kind::Plain(s.clone()),
        OptionValue::Secret(SecretValue::Reference { scope, key }) => Kind::Secret(pb::SecretRef {
            scope: scope.clone(),
            key: key.clone(),
        }),
        OptionValue::Secret(SecretValue::Inline(_)) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is an inline secret (use a secret reference)"
            )));
        }
        OptionValue::Url(_) => {
            return Err(CodecError::Unsupported(format!(
                "the option `{key}` is a URL with credentials (use a secret reference)"
            )));
        }
    };
    Ok(pb::OptionValue { kind: Some(kind) })
}

/// The identity of the table `scan` names; `base` is the pinned state of a written table. Refuses what a reader would
/// refuse, naming the table and never its location.
pub(crate) fn encode_identity(
    scan: &Scan,
    base: Option<&TableBase>,
) -> Result<Option<pb::TableIdentity>> {
    let Some(identity) = &scan.identity else {
        return Ok(None);
    };
    check(identity, scan, base).map_err(|why| {
        let table = match &scan.source {
            ReadSource::Table { name, .. } => format!("the table `{}`", name.join(".")),
            ReadSource::Files { format, .. } => format!("a {format} table read by path"),
            _ => "a source that is not a table".to_owned(),
        };
        CodecError::Unsupported(format!("the identity of {table}: {why}"))
    })?;
    let format = match &identity.format {
        TableFormatIdentity::Iceberg {
            table_uuid,
            ref_name,
            metadata_file,
        } => pb::table_identity::Format::Iceberg(pb::IcebergIdentity {
            table_uuid: table_uuid.clone(),
            ref_name: ref_name.clone(),
            metadata_file: Some(option("metadata_file", metadata_file)?),
        }),
        TableFormatIdentity::Delta { metadata_id, root } => {
            pb::table_identity::Format::Delta(pb::DeltaIdentity {
                metadata_id: metadata_id.clone(),
                root: Some(option("root", root)?),
            })
        }
        other => {
            // Its fields may hold a location, so they are not printed.
            let _ = other;
            return Err(CodecError::Unsupported(
                "the identity of a table of an unknown format".to_owned(),
            ));
        }
    };
    let storage = match identity.storage {
        TableStorage::Node => pb::TableStorage::Node,
        TableStorage::Vended => pb::TableStorage::Vended,
        other => {
            return Err(CodecError::Unsupported(format!(
                "the table storage {other:?}"
            )));
        }
    };
    Ok(Some(pb::TableIdentity {
        format: Some(format),
        storage: storage.into(),
    }))
}

/// A table's identity; [`checked`] holds it against its scan.
pub(crate) fn decode_identity(
    identity: Option<&pb::TableIdentity>,
) -> Result<Option<Arc<TableIdentity>>> {
    use pb::table_identity::Format;
    let Some(m) = identity else {
        return Ok(None);
    };
    let format = match required(&m.format, "a table identity's format")? {
        Format::Iceberg(i) => TableFormatIdentity::Iceberg {
            table_uuid: i.table_uuid.clone(),
            ref_name: i.ref_name.clone(),
            metadata_file: decode_option(required(
                &i.metadata_file,
                "a table identity's metadata file",
            )?)?,
        },
        Format::Delta(d) => TableFormatIdentity::Delta {
            metadata_id: d.metadata_id.clone(),
            root: decode_option(required(&d.root, "a table identity's root")?)?,
        },
    };
    let storage = match pb::TableStorage::try_from(m.storage) {
        Ok(pb::TableStorage::Node) => TableStorage::Node,
        Ok(pb::TableStorage::Vended) => TableStorage::Vended,
        Ok(pb::TableStorage::Unspecified) => {
            return Err(corrupt("a table identity without its storage"));
        }
        Err(_) => return Err(corrupt("an unknown table storage")),
    };
    Ok(Some(Arc::new(TableIdentity::new(format, storage))))
}

/// `scan`, whose identity (if any) fits what it reads and the pinned state `base` of a written table.
pub(crate) fn checked(scan: Scan, base: Option<&TableBase>) -> Result<Scan> {
    if let Some(identity) = &scan.identity {
        check(identity, &scan, base).map_err(|why| corrupt(format!("a table identity: {why}")))?;
    }
    Ok(scan)
}

/// Why `identity` cannot be the one of `scan` (design 0.4-scan-version §2.1), without any location in the text.
fn check(
    identity: &TableIdentity,
    scan: &Scan,
    base: Option<&TableBase>,
) -> std::result::Result<(), &'static str> {
    let format = match &identity.format {
        TableFormatIdentity::Iceberg { .. } => "iceberg",
        TableFormatIdentity::Delta { .. } => "delta",
        _ => return Err("an unknown format"),
    };
    match &scan.source {
        ReadSource::Table { .. } => {}
        // A read by path of the table format itself; plain files have no identity.
        ReadSource::Files { format: f, .. } if f.eq_ignore_ascii_case(format) => {}
        _ => return Err("the source is not a table of its format"),
    }
    let base_version = base.map(|b| &b.version);
    match &identity.format {
        TableFormatIdentity::Iceberg {
            table_uuid,
            ref_name,
            metadata_file,
        } => {
            if table_uuid.as_deref().is_some_and(|u| !is_uuid(u)) {
                return Err("`table_uuid` is not a UUID, or is the nil one");
            }
            if ref_name.as_deref() == Some("") {
                return Err("an empty `ref_name`");
            }
            location(metadata_file, "an empty `metadata_file`")?;
            match base_version {
                Some(BaseVersion::Iceberg { table_uuid: b, .. }) => {
                    if table_uuid
                        .as_ref()
                        .is_some_and(|u| !u.eq_ignore_ascii_case(b))
                    {
                        return Err("`table_uuid` is not the one of the write's base");
                    }
                }
                None if scan.version.is_none() && ref_name.is_none() => {
                    return Err("neither a version nor a `ref_name`");
                }
                // A write with no pinned base may have no version either.
                None | Some(BaseVersion::Absent) => {}
                Some(_) => return Err("the write's base is of another format"),
            }
        }
        TableFormatIdentity::Delta { metadata_id, root } => {
            if metadata_id.is_empty() {
                return Err("an empty `metadata_id`");
            }
            location(root, "an empty `root`")?;
            match base_version {
                None if scan.version.is_none() => {
                    return Err("a Delta table without a version");
                }
                None | Some(BaseVersion::Delta { .. } | BaseVersion::Absent) => {}
                Some(_) => return Err("the write's base is of another format"),
            }
            if base
                .and_then(|b| b.metadata_id.as_ref())
                .is_some_and(|b| b != metadata_id)
            {
                return Err("`metadata_id` is not the one of the write's base");
            }
        }
        _ => return Err("an unknown format"),
    }
    Ok(())
}

/// Whether `value` can stand in a plan as a location: a query string or fragment of a URL may be a signature, so
/// neither is let through, whatever its keys. In a path without a scheme both characters are part of a name.
fn location(value: &OptionValue, empty: &'static str) -> std::result::Result<(), &'static str> {
    match value {
        OptionValue::Plain(s) if s.is_empty() => Err(empty),
        OptionValue::Plain(s) if SecretUrl::parse(s).is_some() => {
            Err("a location with credentials in it")
        }
        OptionValue::Plain(s) if has_scheme(s) && s.contains(['?', '#']) => {
            Err("a location with a query string or fragment")
        }
        OptionValue::Plain(_) | OptionValue::Secret(SecretValue::Reference { .. }) => Ok(()),
        _ => Err("a location with credentials in it"),
    }
}

/// Whether `s` starts with a URL scheme.
fn has_scheme(s: &str) -> bool {
    s.split_once(':').is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    })
}

/// Whether `s` is a UUID in its hyphenated form, and not the nil one.
fn is_uuid(s: &str) -> bool {
    s.len() == 36
        && s.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        })
        && s.bytes().any(|b| !matches!(b, b'0' | b'-'))
}
