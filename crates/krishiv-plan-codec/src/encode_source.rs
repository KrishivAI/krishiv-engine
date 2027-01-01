// SPDX-License-Identifier: Apache-2.0
//! What a table read names, to its wire form (kept out of `encode.rs`, which is at the file-size cap).

use std::cell::Cell;

use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_plan::{Canonical, ReadSource, TimeTravel};
use krishiv_types::DataType;

use crate::encode::{flagged_schema_bytes, spark_type};
use crate::encode_options::{identity_url, option};
use crate::error::{CodecError, Result};
use crate::proto as pb;

/// Whether a written table names a branch other than main.
pub(crate) fn names_branch(source: &ReadSource) -> bool {
    matches!(
        source,
        ReadSource::Table {
            time_travel: Some(TimeTravel::Resolved(Canonical::Branch(_))),
            ..
        }
    )
}

/// The branch a write commits to; `None` is the table's main branch. Unlike a read, a write does not say its
/// branch through the pin: the commit moves the ref, so the plan has to name it.
pub(crate) fn write_branch(source: &ReadSource) -> Result<Option<String>> {
    match source {
        ReadSource::Table {
            time_travel: Some(TimeTravel::Resolved(target)),
            ..
        } => match target {
            Canonical::Current => Ok(None),
            Canonical::Branch(name) if name.is_empty() => Err(CodecError::Unsupported(
                "a write to a branch without a name".to_owned(),
            )),
            Canonical::Branch(name) => Ok(Some(name.clone())),
            // A fixed version, or a target this encoder does not know:
            // dropping it here would commit to main.
            _ => Err(CodecError::Unsupported(
                "a write to a table at a fixed version".to_owned(),
            )),
        },
        _ => Ok(None),
    }
}

/// A read source; for an `identity` it is written only to be compared, so a credential is left
/// out and a connector's source is taken by its name and options.
pub(crate) fn read_source(
    source: &ReadSource,
    nested: &Cell<bool>,
    identity: bool,
) -> Result<pb::ReadSource> {
    use pb::read_source::Kind;
    let option = |key: &str, value: &OptionValue| match value {
        // No kind: never a value an encoded plan holds. A rotated credential is the same source.
        OptionValue::Secret(SecretValue::Inline(_)) if identity => {
            Ok(pb::OptionValue { kind: None })
        }
        OptionValue::Url(url) if identity => identity_url(key, url),
        _ => option(key, value),
    };
    let schema_type = |s: &Option<krishiv_types::StructType>| {
        s.as_ref()
            .map(|s| spark_type(&DataType::Struct(s.clone()), nested))
            .transpose()
    };
    let options = |options: &std::collections::BTreeMap<String, OptionValue>| {
        options
            .iter()
            .map(|(k, v)| Ok((k.clone(), option(k, v)?)))
            .collect::<Result<_>>()
    };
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
            schema: schema_type(schema)?,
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
            options: o,
            user_schema,
            ..
        } if identity => Kind::Files(pb::FilesSource {
            // `:` keeps it apart from a file format of the same name.
            format: format!("connector:{name}"),
            paths: Vec::new(),
            options: options(o)?,
            schema: schema_type(user_schema)?,
        }),
        ReadSource::Connector { name, .. } => {
            return Err(CodecError::ConnectorUnavailable {
                connector: name.clone(),
            });
        }
        _ => {
            return Err(CodecError::Unsupported(
                "a read source this version does not know".to_owned(),
            ));
        }
    };
    Ok(pb::ReadSource { kind: Some(kind) })
}
