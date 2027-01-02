// SPDX-License-Identifier: Apache-2.0
//! [`IcebergFiles`]: the files of an Iceberg table, whose manifests name each
//! file's format, read as one [`FileFormat`].
//!
//! A table may hold Parquet, Avro and ORC files side by side: each write uses
//! the table's `write.format.default` of that time. A scan has one format, so
//! this one asks the file which of the three it is and hands over. Avro and
//! ORC files are read as Iceberg writes them (field ids, uuids, maps with any
//! key; `avro/iceberg.rs`), which their own formats do not do.
//!
//! The file's metadata remembers the format, so only
//! [`FileFormat::read_metadata`] looks at the file's name.

use std::collections::HashMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use object_store::path::Path;

use crate::avro::{AvroDecoder, AvroMetadata, AvroOptions};
use crate::error::{FormatError, FormatResult, unsupported};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, Granularity, MetadataNeeds,
    Splittable, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext, StoreId};
use crate::options::{FormatOptions, OptionSchema};
use crate::orc::{OrcFormat, OrcMetadata};
use crate::request::{FieldMapping, ScanRequest, WithoutFieldIds};
use crate::{AvroFormat, has_field_ids};

/// The format of one file of an Iceberg table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TableFileKind {
    /// Apache Parquet.
    #[default]
    Parquet,
    /// An Avro container file.
    Avro,
    /// Apache ORC.
    Orc,
}

/// Which files are not Parquet.
#[derive(Debug, Clone)]
enum Kinds {
    /// Every file is of this kind.
    All(TableFileKind),
    /// The kind of each file that is not Parquet.
    Each(Arc<HashMap<(StoreId, Path), TableFileKind>>),
}

/// Files of an Iceberg table, each in the format its manifest entry names (see
/// the module docs). Read only.
#[derive(Clone)]
pub struct IcebergFiles {
    kinds: Kinds,
    /// Reads the Parquet files. The caller gives it: this crate names Parquet
    /// only in the format's own module (`cargo xtask check-format-neutral`).
    parquet: Arc<dyn FileFormat>,
}

impl std::fmt::Debug for IcebergFiles {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergFiles")
            .field("kinds", &self.kinds)
            .field("parquet", &self.parquet.name())
            .finish()
    }
}

impl IcebergFiles {
    /// The format of files that are all `kind`. For Parquet that is `parquet`
    /// itself.
    #[must_use]
    pub fn all(kind: TableFileKind, parquet: Arc<dyn FileFormat>) -> Arc<dyn FileFormat> {
        match kind {
            TableFileKind::Parquet => parquet,
            _ => Arc::new(Self {
                kinds: Kinds::All(kind),
                parquet,
            }),
        }
    }

    /// The format of `files`; a file it is not given is Parquet. Files that
    /// are all Parquet have `parquet` itself.
    #[must_use]
    pub fn each(
        files: impl IntoIterator<Item = (StoreId, Path, TableFileKind)>,
        parquet: Arc<dyn FileFormat>,
    ) -> Arc<dyn FileFormat> {
        let kinds: HashMap<_, _> = files
            .into_iter()
            .filter(|(_, _, kind)| *kind != TableFileKind::Parquet)
            .map(|(store, path, kind)| ((store, path), kind))
            .collect();
        if kinds.is_empty() {
            return parquet;
        }
        Arc::new(Self {
            kinds: Kinds::Each(Arc::new(kinds)),
            parquet,
        })
    }

    fn kind(&self, file: &FileRef) -> TableFileKind {
        match &self.kinds {
            Kinds::All(kind) => *kind,
            Kinds::Each(kinds) => kinds
                .get(&(file.store.clone(), file.path.clone()))
                .copied()
                .unwrap_or_default(),
        }
    }
}

/// The kind of file `m` was read from.
fn kind_of(m: &dyn FileMetadata) -> TableFileKind {
    let any: &dyn std::any::Any = m;
    if any.is::<AvroMetadata>() {
        TableFileKind::Avro
    } else if any.is::<OrcMetadata>() {
        TableFileKind::Orc
    } else {
        TableFileKind::Parquet
    }
}

impl FileFormat for IcebergFiles {
    /// Not the name of a format of its own: it keys the metadata cache, whose
    /// Avro and ORC schemas have no field ids under those formats' names.
    fn name(&self) -> &'static str {
        "iceberg-files"
    }

    fn options(&self) -> &'static OptionSchema {
        self.parquet.options()
    }

    /// What all three formats can do. `statistics` is about what the planner
    /// may ask of a footer; a Parquet file's row groups are still pruned.
    fn capabilities(&self, _o: &FormatOptions) -> Capabilities {
        let mut c = Capabilities::new(Splittable::Yes);
        c.self_describing = true;
        c.row_index = true;
        c.selection = true;
        // Row indexes come from the block index or the stripe footers, and
        // `plan_units` keeps only the units with a selected row.
        c.random_access = Some(Granularity::Unit);
        c
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        self.parquet.file_suffix(o)
    }

    fn read_metadata<'a>(
        &'a self,
        io: &'a IoContext,
        file: &'a FileRef,
        needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        match self.kind(file) {
            TableFileKind::Parquet => self.parquet.read_metadata(io, file, needs, o),
            TableFileKind::Avro => Box::pin(async move {
                let opts = AvroOptions::iceberg()?;
                let m = crate::avro::read_meta(io, file, &opts).await?;
                Ok(Arc::new(m) as Arc<dyn FileMetadata>)
            }),
            TableFileKind::Orc => Box::pin(async move {
                let m = crate::orc::read_meta(io, file, true).await?;
                Ok(Arc::new(m) as Arc<dyn FileMetadata>)
            }),
        }
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        let mut plan = match kind_of(m) {
            TableFileKind::Parquet => return self.parquet.plan_units(m, split, req),
            TableFileKind::Avro => AvroFormat.plan_units(m, split, req)?,
            TableFileKind::Orc => OrcFormat.plan_units(m, split, req)?,
        };
        if let Some(rows) = &req.selection {
            plan.units.retain(|u| {
                let end = u.first_row.saturating_add(u.rows);
                !rows.within(u.first_row..end).is_empty()
            });
        }
        Ok(plan)
    }

    fn open<'a>(
        &'a self,
        io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        match kind_of(m.as_ref()) {
            TableFileKind::Parquet => self.parquet.open(io, m, units, req, o),
            TableFileKind::Avro => Box::pin(async move {
                let any: Arc<dyn std::any::Any + Send + Sync> = m;
                let meta = any
                    .downcast::<AvroMetadata>()
                    .map_err(|_| FormatError::Corrupt("not Avro metadata".to_owned()))?;
                let d = AvroDecoder::new(&meta, &units, req, &AvroOptions::iceberg()?)?;
                Ok(Box::new(d) as Box<dyn Decoder>)
            }),
            // The metadata says that the file is an Iceberg table's.
            TableFileKind::Orc => OrcFormat.open(io, m, units, req, o),
        }
    }

    /// Also refuses an Avro or ORC file without field ids unless the table has
    /// a name mapping: the fallback by position is Iceberg's rule for Parquet
    /// files only, and would read the wrong columns here.
    fn check_read(
        &self,
        m: &dyn FileMetadata,
        req: &ScanRequest,
        o: &FormatOptions,
    ) -> FormatResult<()> {
        let kind = kind_of(m);
        if kind == TableFileKind::Parquet {
            return self.parquet.check_read(m, req, o);
        }
        let by_position = matches!(
            req.mapping,
            FieldMapping::FieldIdOr(WithoutFieldIds::Position)
        );
        // A file of no columns (an ORC file of a table whose columns are all
        // `unknown`) has none to read wrongly: every column is missing in it.
        let schema = m.schema();
        let fields = schema.fields();
        if by_position && !fields.is_empty() && !has_field_ids(fields) {
            return Err(FormatError::Other(unsupported(format!(
                "reading the {kind:?} file of an Iceberg table that has neither field ids nor a \
                 table name mapping (schema.name-mapping.default)"
            ))));
        }
        Ok(())
    }

    fn writer<'a>(
        &'a self,
        _io: &'a IoContext,
        _schema: arrow_schema::SchemaRef,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        Box::pin(std::future::ready(Err(FormatError::Other(unsupported(
            "writing a file of an Iceberg table through its reader",
        )))))
    }

    fn check_write(
        &self,
        _schema: &arrow_schema::SchemaRef,
        _o: &FormatOptions,
    ) -> FormatResult<()> {
        Err(FormatError::Other(unsupported(
            "writing a file of an Iceberg table through its reader",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet::ParquetFormat;

    fn kinds(k: &[TableFileKind]) -> Arc<dyn FileFormat> {
        IcebergFiles::each(
            k.iter()
                .enumerate()
                .map(|(i, k)| (StoreId::new("s"), Path::from(format!("f{i}")), *k)),
            Arc::new(ParquetFormat),
        )
    }

    #[test]
    fn a_table_of_parquet_files_keeps_the_parquet_format() {
        use TableFileKind::{Avro, Orc, Parquet};
        assert_eq!(kinds(&[]).name(), ParquetFormat.name());
        assert_eq!(kinds(&[Parquet, Parquet]).name(), ParquetFormat.name());
        assert_eq!(
            IcebergFiles::all(Parquet, Arc::new(ParquetFormat)).name(),
            ParquetFormat.name()
        );
        for f in [
            kinds(&[Parquet, Avro]),
            kinds(&[Orc]),
            IcebergFiles::all(Orc, Arc::new(ParquetFormat)),
        ] {
            assert_eq!(f.name(), "iceberg-files");
        }
    }
}
