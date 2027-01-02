// SPDX-License-Identifier: Apache-2.0
//! Object store and file format I/O (layer L2, ADR 0014, P2-T117).
//!
//! # Model
//! - **One [`FileFormat`] per file format**, implemented once: schema
//!   inference, metadata (footer) reading, unit planning with statistics
//!   pruning, and a **sans-IO** [`Decoder`] / [`Encoder`] pair. A format never
//!   touches `object_store`: its decoder asks for byte ranges
//!   ([`Step::NeedData`]) and is pushed the bytes; its encoder hands out bytes.
//! - **All I/O goes through one [`IoScheduler`]** (per process) and the
//!   per-query [`IoContext`]: range coalescing, an in-flight cap per store,
//!   jittered retries honouring `Retry-After`, per-attempt timeouts, request
//!   and byte counters, `if_match` / `if_unmodified_since` version checks on
//!   every read, one speculative tail read per footer, the file-metadata
//!   cache, and multipart uploads that abort on cancel or error.
//! - **The framework owns everything multi-file and cross-format**: Spark's
//!   split planning ([`split`]), schema evolution and case rules
//!   ([`SchemaMapper`], applied to predicates before pruning and to batches
//!   after decode), typed options ([`OptionSchema`]), and the scan and write
//!   drivers ([`ScanStream`], [`FileWriter`]) that the executor's file source
//!   and sink wrap.
//!
//! # Stability
//! Public but **unstable** (outside the semver-checked API) until a second
//! columnar format is built on it; then frozen and re-exported by the
//! connector SDK (P2-T117 decision 11).

#![forbid(unsafe_code)]

pub mod avro;
mod bad_record;
mod binary_file;
pub mod calendar_switch;
mod commit;
pub mod commit_log;
mod constants;
pub mod csv;
mod error;
pub mod excel;
mod format;
mod image_source;
pub mod io;
pub mod json;
mod libsvm;
mod local_path;
pub mod mcap;
mod name_mapping;
mod options;
#[expect(
    dead_code,
    reason = "F7 port: the ORC reader is wired into FileFormat in the next commit"
)]
mod orc;
pub mod parquet;
pub mod protobuf;
mod registry;

mod held_reads;
pub mod key_bounds;
pub mod partition;
mod request;
mod rescued;
pub mod runtime_filter;
mod scan;
mod scan_gate;
mod schema_map;
mod shown_path;
pub mod spark_sink_log;
pub mod split;
mod stats;
mod table_files;
mod take;
pub mod text;
pub mod text_format;
mod unit_cost;
mod unknown_columns;
mod write;
pub mod xml;
pub mod xml_format;

pub use avro::{AvroFormat, IcebergAvroCodec, iceberg_avro_encoder};
pub use commit::{DirectoryWrite, SUCCESS_MARKER, SaveMode};
pub use csv::CsvFormat;
pub use error::{FormatError, FormatResult, Result, check_declared_schema};
pub use excel::ExcelFormat;
pub use format::{
    AsyncDecoder, Capabilities, ColumnBytes, Decoder, Encoder, FileFormat, FileMetadata,
    Granularity, MetadataNeeds, PushReadAt, ReadAt, ScanUnit, ScanUnitMetrics, Splittable, Step,
    UnitPlan, UnitWeight, WrittenFile,
};
#[cfg(target_os = "linux")]
pub use io::anchored_dir::AnchoredDir;
#[cfg(unix)]
pub use io::beneath::{AnchorError, BeneathStore, TreeEntry, TreeEntryKind};
pub use io::local_dirs::LocalDirsAsMissing;
#[cfg(unix)]
pub use io::local_listing::SettledLocalFileSystem;
pub use io::{
    BlockCacheStats, ByteRange, CacheKey, CacheScope, CacheStats, DistinctSample, DistinctSamples,
    FileRef, Held, HeldIntoIter, HeldUntilBound, InferKey, InferredSchemas, IoConfig, IoContext,
    IoCounters, IoScheduler, KeyFact, KeyFactKey, KeyFacts, LATENCY_BUCKETS, LatencyHistogram,
    LocationBytes, MAX_LOCATIONS, MetadataPins, ObjectScheme, ObjectUpTo, OnExceeded, OpenedStore,
    ParsedUrl, PinnedStore, PutIfAbsent, QueryIoMemory, ReadBudget, SampleKey, SecretRefresh,
    SecretResolver, SmallFile, StoreId, StorePlace, StorePolicy, StoreRegistry, StoreSettings,
    Tail, VersionToken, infer_schema_cached, is_server_scoped_option, parse_object_url,
    query_registry, register, register_with_options,
};
pub use json::{JsonFormat, row_as_json};
/// Whether this build has the cloud store builders, from `krishiv-store`.
pub use krishiv_store::CLOUD_BUILDERS;
/// A store that publishes a write at once, from `StoreRegistry::staged_write`.
pub use krishiv_store::StagedStore;
/// The egress address rule (design P3-T067 §5.1), from `krishiv-store`.
pub use krishiv_store::egress;
/// The count of calls to a catalog's request signer, from `krishiv-store`.
pub use krishiv_store::signer_calls;
/// Per-location credential sources (design P3-T067 §4.1), from `krishiv-store`.
pub use krishiv_store::{CredentialScope, CredentialSource, ScopedCredential};
/// The egress policy's HTTP clients (design P3-T067 §5.2), from `krishiv-store`.
#[cfg(feature = "cloud")]
pub use krishiv_store::{PolicyConnector, Redirects, SharedHttpClients};
pub use libsvm::LibSvmFormat;
pub use local_path::local_object_path;
pub use mcap::McapFormat;
pub use options::{
    FILE_SOURCE_OPTIONS, FormatOptions, ON_BAD_RECORD, OptionDefault, OptionKind, OptionSchema,
    OptionSpec, OptionWarning, on_bad_record_spec,
};
pub use orc::{IcebergOrcCodec, IcebergOrcOptions, iceberg_orc_encoder};
pub use registry::{FormatRegistry, SPARK_FILE_SOURCES, is_spark_file_source};
pub use rescued::{FILE_PATH_FIELD, RescuedData};
pub use table_files::{IcebergFiles, TableFileKind};
pub use take::{RowFile, TakeRequest, TakeStream, take};

pub use constants::{
    ARROW_EXTENSION_KEY, COLUMN_DOC_KEY, FileConstants, INITIAL_DEFAULT_KEY, UUID_EXTENSION,
    default_text, initial_default, scalar_column,
};
pub use held_reads::HeldReads;
pub use name_mapping::{MappedField, NameMapping};
pub use partition::{
    DEFAULT_PARTITION, check_partition_column,
    discover::{Segment, constant_column, file_values, parse_segment, partition_columns},
    escape_partition_value, partition_dir_name, partition_segment, partition_segments,
    partition_texts, partition_texts_in, renders_as_string, spark_partitioned_file_name,
    user_value::{
        PARTITION_VALUE_KEY, UserPartitionValue, user_partition_field, user_partition_value,
        user_value_mode,
    },
};
pub use request::{
    CmpOp, Collation, ColumnPath, FieldMapping, MembershipFilter, MetadataCols, PushdownExpr,
    ROW_INDEX_COLUMN, RowFilterPolicy, RowLevel, RowSelection, ScalarValue, ScanRequest,
    VARIANT_PLACEHOLDER_FIELD, VariantField, VariantFieldKind, VariantRequest, WithoutFieldIds,
    project_batch, project_schema,
};
pub use runtime_filter::{
    DisabledReason, FilterCounts, FilterForm, FilterId, FilterSnapshot, KeyFilter,
    KeyFilterBuilder, KeyFilterOptions, Published, RangeSide, RowHash, RuntimeFilter, ScanFilter,
};
pub use scan::{ReadStats, ScanOptions, ScanStream};
pub use scan_gate::{ScanGate, ScanTurn};
pub use schema_map::{FIELD_ID_KEY, SchemaMapper, has_field_ids};
pub use shown_path::{scan_path, uri_path};
pub use stats::{ColumnStatistics, FileStatistics, Precision, TriState, ValueBytes, prune};
pub use text_format::TextFormat;
pub use unit_cost::{UnitCost, unit_costs};
pub use write::{
    FileWriter, WriteOptions, WrittenFileInfo, bucket_id_of_file_name, effective_job_uuid,
    spark_bucketed_file_name, spark_file_name,
};
pub use xml_format::XmlFormat;

#[cfg(test)]
mod bad_record_tests;
#[cfg(test)]
mod iceberg_file_tests;
#[cfg(test)]
mod tests;
