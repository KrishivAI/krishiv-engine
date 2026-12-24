// SPDX-License-Identifier: Apache-2.0
//! The text files of a partitioned Hive table: [`HiveTextFormat`] with other options per directory, because each
//! partition has its own serde and properties.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;

use super::HiveTextFormat;
use super::decode::HiveTextDecoder;
use crate::error::{FormatResult, internal};
use crate::format::{
    Capabilities, Decoder, Encoder, FileFormat, FileMetadata, MetadataNeeds, UnitPlan,
};
use crate::io::{ByteRange, FileRef, IoContext, StoreId};
use crate::options::{FormatOptions, OptionSchema};
use crate::request::ScanRequest;
use crate::stats::FileStatistics;
use crate::text::TextMetadata;

/// How the files of one partition are read.
#[derive(Debug, Clone)]
pub enum HiveTextPartition {
    /// With these options.
    Options(Arc<FormatOptions>),
    /// Not at all: reading one gives this error. A partition the scan skips gives none.
    Fails(KrishivError),
}

/// [`HiveTextFormat`] over the partitions of one table (see the module docs). The options a read passes are not
/// used: a file outside every directory given to [`Self::insert`] is an internal error.
#[derive(Debug, Default)]
pub struct HiveTextPartitions {
    by_directory: HashMap<(StoreId, String), HiveTextPartition>,
}

impl HiveTextPartitions {
    /// No partition.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets how the files directly under `directory` of `store` are read.
    pub fn insert(&mut self, store: StoreId, directory: String, partition: HiveTextPartition) {
        self.by_directory.insert((store, directory), partition);
    }
}

/// A file's metadata, and the directory whose options it is read with.
#[derive(Debug)]
struct PartitionFile {
    text: TextMetadata,
    directory: (StoreId, String),
}

impl FileMetadata for PartitionFile {
    fn schema(&self) -> SchemaRef {
        self.text.schema()
    }

    fn statistics(&self) -> FileStatistics {
        self.text.statistics()
    }

    fn heap_size(&self) -> usize {
        std::mem::size_of::<Self>() + self.directory.1.capacity()
    }
}

fn downcast(m: &dyn FileMetadata) -> FormatResult<&PartitionFile> {
    let any: &dyn std::any::Any = m;
    any.downcast_ref()
        .ok_or_else(|| internal("not the metadata of a partition's text file").into())
}

impl FileFormat for HiveTextPartitions {
    /// Another name than [`HiveTextFormat`]'s: the metadata cache keys on it, and the metadata differs.
    fn name(&self) -> &'static str {
        "hive_text_partitions"
    }

    fn options(&self) -> &'static OptionSchema {
        HiveTextFormat.options()
    }

    fn capabilities(&self, o: &FormatOptions) -> Capabilities {
        HiveTextFormat.capabilities(o)
    }

    fn file_suffix(&self, o: &FormatOptions) -> String {
        HiveTextFormat.file_suffix(o)
    }

    fn infer_schema<'a>(
        &'a self,
        io: &'a IoContext,
        files: &'a [FileRef],
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<SchemaRef>> {
        HiveTextFormat.infer_schema(io, files, o)
    }

    fn read_metadata<'a>(
        &'a self,
        _io: &'a IoContext,
        file: &'a FileRef,
        _needs: MetadataNeeds,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Arc<dyn FileMetadata>>> {
        let path = file.path.as_ref();
        let directory = path.rsplit_once('/').map_or("", |(d, _)| d).to_owned();
        Box::pin(std::future::ready(
            TextMetadata::of(file, o)
                .map(|text| {
                    Arc::new(PartitionFile {
                        text,
                        directory: (file.store.clone(), directory),
                    }) as Arc<dyn FileMetadata>
                })
                .map_err(Into::into),
        ))
    }

    fn plan_units(
        &self,
        m: &dyn FileMetadata,
        split: &ByteRange,
        _req: &ScanRequest,
    ) -> FormatResult<UnitPlan> {
        Ok(downcast(m)?.text.plan(split, false))
    }

    fn open<'a>(
        &'a self,
        _io: &'a IoContext,
        m: Arc<dyn FileMetadata>,
        units: UnitPlan,
        req: &'a ScanRequest,
        _o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Decoder>>> {
        let open = || {
            let file = downcast(m.as_ref())?;
            let options = match self.by_directory.get(&file.directory) {
                Some(HiveTextPartition::Options(o)) => o,
                Some(HiveTextPartition::Fails(e)) => return Err(e.clone().into()),
                None => return Err(internal("a text file of no partition").into()),
            };
            let text: Arc<dyn FileMetadata> = Arc::new(file.text.clone());
            let decoder = HiveTextDecoder::new(&text, &units, req, options)?;
            Ok(Box::new(decoder) as Box<dyn Decoder>)
        };
        Box::pin(std::future::ready(open()))
    }

    fn writer<'a>(
        &'a self,
        io: &'a IoContext,
        schema: SchemaRef,
        o: &'a FormatOptions,
    ) -> BoxFuture<'a, FormatResult<Box<dyn Encoder>>> {
        HiveTextFormat.writer(io, schema, o)
    }
}
