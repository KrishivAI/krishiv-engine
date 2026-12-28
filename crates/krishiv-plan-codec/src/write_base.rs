// SPDX-License-Identifier: Apache-2.0
//! A write's pinned base and read context (codec feature `table_write_base`) and a rewrite's conflict filter
//! (`table_write_conflict`) to and from their wire form (kept out of
//! `encode.rs` and `decode.rs`, which are at the file-size cap).

use std::cell::Cell;
use std::sync::Arc;

use krishiv_exec::planner::{
    Isolation, ReadContext, ReadFiles, TableBase, TableVersion as BaseVersion,
};
use krishiv_plan::{BoundColumn, Expr};

use crate::encode::spark_type;
use crate::error::{CodecError, Result, corrupt};
use crate::proto as pb;

/// A write's pinned base; `None` for the unpinned base of a table the write creates, so a plan without one encodes
/// as before.
pub(crate) fn encode_base(base: &TableBase) -> Result<Option<pb::TableBase>> {
    use pb::table_base::Version;
    if *base == TableBase::new(BaseVersion::Absent) {
        return Ok(None);
    }
    let version = match &base.version {
        BaseVersion::Absent => None,
        BaseVersion::Iceberg {
            table_uuid,
            ref_name,
            snapshot_id,
        } => Some(Version::Iceberg(pb::IcebergVersion {
            table_uuid: table_uuid.clone(),
            ref_name: ref_name.clone(),
            snapshot_id: *snapshot_id,
        })),
        BaseVersion::Delta { version } => {
            Some(Version::Delta(pb::DeltaVersion { version: *version }))
        }
        other => {
            return Err(CodecError::Unsupported(format!(
                "the table version {other:?}"
            )));
        }
    };
    let isolation = match base.isolation {
        None => pb::Isolation::Unspecified,
        Some(Isolation::Serializable) => pb::Isolation::Serializable,
        Some(Isolation::Snapshot) => pb::Isolation::Snapshot,
        Some(other) => {
            return Err(CodecError::Unsupported(format!(
                "the isolation level {other:?}"
            )));
        }
    };
    Ok(Some(pb::TableBase {
        version,
        schema_id: base.schema_id,
        spec_id: base.spec_id,
        format_version: base.format_version.map(u32::from),
        metadata_id: base.metadata_id.clone(),
        isolation: isolation.into(),
    }))
}

/// A write's pinned base; absent: no table yet.
pub(crate) fn decode_base(base: Option<&pb::TableBase>) -> Result<TableBase> {
    use pb::table_base::Version;
    let Some(base) = base else {
        return Ok(TableBase::new(BaseVersion::Absent));
    };
    let version = match &base.version {
        None => BaseVersion::Absent,
        Some(Version::Iceberg(v)) => BaseVersion::Iceberg {
            table_uuid: v.table_uuid.clone(),
            ref_name: v.ref_name.clone(),
            snapshot_id: v.snapshot_id,
        },
        Some(Version::Delta(v)) => BaseVersion::Delta { version: v.version },
    };
    let mut out = TableBase::new(version);
    out.schema_id = base.schema_id;
    out.spec_id = base.spec_id;
    out.format_version = base
        .format_version
        .map(|v| u8::try_from(v).map_err(|_| corrupt("a format version out of range")))
        .transpose()?;
    out.metadata_id.clone_from(&base.metadata_id);
    out.isolation = match pb::Isolation::try_from(base.isolation) {
        Ok(pb::Isolation::Unspecified) => None,
        Ok(pb::Isolation::Serializable) => Some(Isolation::Serializable),
        Ok(pb::Isolation::Snapshot) => Some(Isolation::Snapshot),
        Err(_) => return Err(corrupt("an unknown isolation level")),
    };
    Ok(out)
}

/// A write's read context; `expr` encodes its filter.
pub(crate) fn encode_read(
    read: Option<&ReadContext>,
    expr: impl FnOnce(&Arc<Expr>) -> Result<u32>,
) -> Result<Option<pb::ReadContext>> {
    let Some(read) = read else {
        return Ok(None);
    };
    let (files, files_known) = match &read.files {
        ReadFiles::Exact(files) => (files.clone(), true),
        ReadFiles::Unknown => (Vec::new(), false),
        other => {
            return Err(CodecError::Unsupported(format!("the read files {other:?}")));
        }
    };
    Ok(Some(pb::ReadContext {
        filter: read.filter.as_ref().map(expr).transpose()?,
        files,
        files_known,
    }))
}

/// A write's read context; `expr` resolves its filter.
pub(crate) fn decode_read(
    read: Option<&pb::ReadContext>,
    expr: impl FnOnce(u32) -> Result<Arc<Expr>>,
) -> Result<Option<ReadContext>> {
    let Some(read) = read else {
        return Ok(None);
    };
    let files = if read.files_known {
        ReadFiles::Exact(read.files.clone())
    } else if read.files.is_empty() {
        ReadFiles::Unknown
    } else {
        return Err(corrupt("read files listed but marked unknown"));
    };
    let filter = read.filter.map(expr).transpose()?;
    Ok(Some(ReadContext::new(filter, files)))
}

pub(crate) fn bound_column(c: &BoundColumn, nested: &Cell<bool>) -> Result<pb::BoundColumn> {
    Ok(pb::BoundColumn {
        id: c.id.0,
        name: c.name.clone(),
        data_type: Some(spark_type(&c.data_type, nested)?),
        nullable: c.nullable,
    })
}

/// Columns in order, as a written table's output and a conflict filter's columns are written.
pub(crate) fn bound_columns(
    columns: &[BoundColumn],
    nested: &Cell<bool>,
) -> Result<Vec<pb::BoundColumn>> {
    columns.iter().map(|c| bound_column(c, nested)).collect()
}

/// A rewrite's conflict filter and the columns it reads; `expr` resolves the filter. One without the other is
/// refused: the writer never makes such a plan, and every row read is written as neither.
pub(crate) fn decode_conflict(
    r: &pb::RowLevelWriteRequest,
    expr: impl FnOnce(u32) -> Result<Arc<Expr>>,
) -> Result<(Option<Arc<Expr>>, Vec<BoundColumn>)> {
    match (r.conflict_filter.is_some(), r.conflict_columns.is_empty()) {
        (true, true) => return Err(corrupt("a conflict filter without its columns")),
        (false, false) => return Err(corrupt("conflict columns without their filter")),
        _ => {}
    }
    Ok((
        r.conflict_filter.map(expr).transpose()?,
        r.conflict_columns
            .iter()
            .map(crate::decode::bound_column)
            .collect::<Result<_>>()?,
    ))
}
