// SPDX-License-Identifier: Apache-2.0
//! What a scan reads and a table write changes (`ReadSource`), to and from
//! its wire form, and the typed option values sources and file writes share.

use std::cell::Cell;
use std::collections::BTreeMap;

use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_plan::{ConnectorVersion, ReadSource, TimeTravel};
use krishiv_types::{DataType, StructType};

use crate::arrow::schema_from;
use crate::decode::{required, spark_type as decode_type};
use crate::encode::{flagged_schema_bytes, spark_type};
use crate::error::{CodecError, Result, corrupt};
use crate::proto as pb;
use crate::secrets::{SecretSink, SecretSlots};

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

/// Whether `value` may not be written into a plan's bytes.
pub(crate) fn is_task_secret(value: &OptionValue) -> bool {
    matches!(
        value,
        OptionValue::Secret(SecretValue::Inline(_)) | OptionValue::Url(_)
    )
}

/// An option of a connector: a value that may not be written takes a slot,
/// when the encoding has any.
fn connector_option(
    key: &str,
    value: &OptionValue,
    secrets: &SecretSink,
) -> Result<pb::OptionValue> {
    if is_task_secret(value)
        && let Some(slot) = secrets.put(value)?
    {
        return Ok(pb::OptionValue {
            kind: Some(pb::option_value::Kind::TaskSecret(slot)),
        });
    }
    option(key, value)
}

pub(crate) fn options(
    options: &BTreeMap<String, OptionValue>,
) -> Result<BTreeMap<String, pb::OptionValue>> {
    options
        .iter()
        .map(|(k, v)| Ok((k.clone(), option(k, v)?)))
        .collect()
}

fn declared_schema(
    schema: Option<&StructType>,
    nested: &Cell<bool>,
) -> Result<Option<pb::DataType>> {
    schema
        .map(|s| spark_type(&DataType::Struct(s.clone()), nested))
        .transpose()
}

pub(crate) fn read_source(
    source: &ReadSource,
    nested: &Cell<bool>,
    secrets: &SecretSink,
) -> Result<pb::ReadSource> {
    use pb::read_source::Kind;
    // A resolved selector is not written: the scan's pin holds what it selected, and a worker never
    // resolves names. Any other clause was never answered by a catalog: refused, never read at the
    // current version.
    if matches!(
        source,
        ReadSource::Table {
            time_travel: Some(t),
            ..
        } | ReadSource::Files {
            time_travel: Some(t),
            ..
        } if !matches!(t, TimeTravel::Resolved(_))
    ) {
        return Err(CodecError::Unsupported(
            "a read with a time travel clause".to_owned(),
        ));
    }
    // The format has no word for a metadata table: sent on, it would read the rows of the table itself.
    if let ReadSource::Table {
        time_travel: Some(TimeTravel::Resolved(canonical)),
        ..
    } = source
        && let Some(table) = canonical.metadata_table()
    {
        return Err(CodecError::Unsupported(format!(
            "a read of the metadata table `{table}`"
        )));
    }
    let kind = match source {
        ReadSource::Table {
            time_travel: _,
            name,
            options: o,
        } => Kind::Table(pb::TableSource {
            name: name.clone(),
            options: options(o)?,
        }),
        // A JDBC scan's options hold the password, so it never travels in a plan (design 0.3.3 §2).
        ReadSource::Files { format, .. } if format.eq_ignore_ascii_case("jdbc") => {
            return Err(CodecError::ConnectorUnavailable {
                connector: "jdbc".to_owned(),
            });
        }
        ReadSource::Files {
            format,
            paths,
            options: o,
            schema,
            ..
        } => Kind::Files(pb::FilesSource {
            format: format.clone(),
            paths: paths
                .iter()
                .map(|p| option("path", p))
                .collect::<Result<_>>()?,
            options: options(o)?,
            // Written only when declared: a plan that infers keeps its bytes.
            schema: declared_schema(schema.as_ref(), nested)?,
        }),
        ReadSource::Local(l) => Kind::Local(pb::LocalSource {
            hash: l.relation().hash.as_bytes().to_vec(),
            schema: flagged_schema_bytes(l.schema(), nested),
            rows: l.rows(),
            batches: l.batches() as u64,
            bytes: l.bytes(),
        }),
        ReadSource::Connector {
            name,
            options,
            user_schema,
            version,
            snapshot,
            ..
        } => {
            if !is_connector_name(name) {
                return Err(CodecError::Unsupported(
                    "a connector name that is not one lower case word (an engine bug)".to_owned(),
                ));
            }
            // A source without a version (a stream source registered on the runtime) is local only.
            let version = version.ok_or_else(|| CodecError::ConnectorUnavailable {
                connector: name.clone(),
            })?;
            Kind::Connector(pb::ConnectorSource {
                name: name.clone(),
                version: Some(pb::ConnectorVersion {
                    major: version.major.into(),
                    minor: version.minor.into(),
                }),
                options: options
                    .iter()
                    .map(|(k, v)| Ok((k.clone(), connector_option(k, v, secrets)?)))
                    .collect::<Result<_>>()?,
                user_schema: declared_schema(user_schema.as_ref(), nested)?,
                snapshot: *snapshot,
            })
        }
        _ => {
            return Err(CodecError::Unsupported(
                "a read source this version does not know".to_owned(),
            ));
        }
    };
    Ok(pb::ReadSource { kind: Some(kind) })
}

/// Connectors are registered in lower case, under one word.
fn is_connector_name(name: &str) -> bool {
    !name.is_empty()
        && name.to_lowercase() == name
        && !name.chars().any(|c| c.is_whitespace() || c.is_control())
}

pub(crate) fn decode_read_source(
    m: &pb::ReadSource,
    secrets: &SecretSlots<'_>,
) -> Result<ReadSource> {
    use pb::read_source::Kind;
    Ok(match required(&m.kind, "a source kind")? {
        Kind::Table(t) => ReadSource::Table {
            time_travel: None,
            name: t.name.clone(),
            options: decode_stored_options(&t.options)?,
        },
        Kind::Files(f) => {
            let files = ReadSource::files(
                f.format.clone(),
                f.paths.iter().map(decode_stored).collect::<Result<_>>()?,
                decode_stored_options(&f.options)?,
            );
            match f.schema.as_ref().map(decode_type).transpose()? {
                None => files,
                Some(DataType::Struct(schema)) => files.with_schema(schema),
                Some(_) => return Err(corrupt("a declared file schema that is not a struct")),
            }
        }
        Kind::Local(l) => {
            let hash: [u8; 32] = l
                .hash
                .as_slice()
                .try_into()
                .map_err(|_| corrupt("a local relation hash that is not 32 bytes"))?;
            let batches = usize::try_from(l.batches)
                .map_err(|_| corrupt("a local relation batch count that does not fit"))?;
            ReadSource::Local(krishiv_plan::LocalRelation::from_decoded(
                schema_from(&l.schema)?,
                hash,
                batches,
                l.rows,
                l.bytes,
            ))
        }
        Kind::Connector(c) => connector(c, secrets)?,
    })
}

fn connector(c: &pb::ConnectorSource, secrets: &SecretSlots<'_>) -> Result<ReadSource> {
    if !is_connector_name(&c.name) {
        return Err(corrupt("a connector name that is not one lower case word"));
    }
    let version = required(&c.version, "a connector's version")?;
    let part =
        |v: u32| u16::try_from(v).map_err(|_| corrupt("a connector version part beyond 16 bits"));
    let source = ReadSource::connector(c.name.clone(), decode_options(&c.options, secrets)?)
        .with_connector_version(ConnectorVersion {
            major: part(version.major)?,
            minor: part(version.minor)?,
        })
        .with_connector_snapshot(c.snapshot);
    match c.user_schema.as_ref().map(decode_type).transpose()? {
        None => Ok(source),
        Some(DataType::Struct(schema)) => Ok(source.with_schema(schema)),
        Some(_) => Err(corrupt("a declared connector schema that is not a struct")),
    }
}

/// Options the plan itself holds: a source that writes no slots reads none.
pub(crate) fn decode_stored_options(
    options: &BTreeMap<String, pb::OptionValue>,
) -> Result<BTreeMap<String, OptionValue>> {
    options
        .iter()
        .map(|(k, v)| Ok((k.clone(), decode_stored(v)?)))
        .collect()
}

/// A connector's options: plain, referenced, or a task secret's slot.
pub(crate) fn decode_options(
    options: &BTreeMap<String, pb::OptionValue>,
    secrets: &SecretSlots<'_>,
) -> Result<BTreeMap<String, OptionValue>> {
    options
        .iter()
        .map(|(k, v)| Ok((k.clone(), decode_option(k, v, secrets)?)))
        .collect()
}

fn decode_option(key: &str, m: &pb::OptionValue, secrets: &SecretSlots<'_>) -> Result<OptionValue> {
    match required(&m.kind, "an option value")? {
        pb::option_value::Kind::TaskSecret(slot) => secrets.take(key, *slot),
        _ => decode_stored(m),
    }
}

/// An option value the plan itself holds: plain text or a reference.
pub(crate) fn decode_stored(m: &pb::OptionValue) -> Result<OptionValue> {
    Ok(match required(&m.kind, "an option value")? {
        pb::option_value::Kind::Plain(s) => OptionValue::Plain(s.clone()),
        pb::option_value::Kind::Secret(r) => OptionValue::Secret(SecretValue::Reference {
            scope: r.scope.clone(),
            key: r.key.clone(),
        }),
        pb::option_value::Kind::TaskSecret(_) => {
            return Err(corrupt("a task secret outside a connector's options"));
        }
    })
}
