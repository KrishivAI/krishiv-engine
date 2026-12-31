// SPDX-License-Identifier: Apache-2.0
//! The config entries of object-store and file IO: requests, coalescing, Parquet reads, caches and access roots.

use std::borrow::Cow;
use std::time::Duration;

use super::MIB;
use crate::config::{ConfigEntry, ConfigGroup, ConfigValue, Scope, SettableBy, ValueType};

/// The entries of this file; a test checks that none is missing.
pub(in crate::config) const ENTRIES: &[&ConfigEntry] = &[
    &IO_MAX_CONCURRENT_REQUESTS,
    &IO_BLOCKING_THREADS,
    &IO_COALESCE_BYTES,
    &IO_COALESCE_WASTE_BYTES,
    &IO_COALESCE_WASTE_DIVISOR,
    &IO_MAX_REQUEST_BYTES,
    &IO_PREFETCH_BYTES,
    &IO_PARQUET_PAGE_INDEX_ENABLED,
    &IO_PARQUET_BLOOM_FILTER_ENABLED,
    &IO_PARQUET_DICTIONARY_CODE_FILTER_ENABLED,
    &IO_PARQUET_DICTIONARY_FILTER_ENABLED,
    &IO_LATE_MATERIALIZATION,
    &IO_FOOTER_READ_BYTES,
    &IO_METADATA_CACHE_BYTES,
    &IO_CACHE_ENABLED,
    &IO_CACHE_PATH,
    &IO_LOCAL_ALLOWED_ROOTS,
    &IO_OBJECT_STORE_ALLOWED_PREFIXES,
    &IO_CACHE_DISK_BYTES,
    &IO_CACHE_BLOCK_BYTES,
    &IO_CACHE_MEMORY_BYTES,
    &IO_MULTIPART_PART_BYTES,
    &IO_MAX_RETRIES,
    &IO_REQUEST_TIMEOUT,
    &IO_CREDENTIALS_REFRESH_SKEW,
    &BINARY_FILE_MAX_LENGTH,
    &PARQUET_ENCRYPTION_KEY_SERVICE,
    &PARQUET_ENCRYPTION_MAX_CACHE_LIFETIME,
];

/// `krishiv.io.maxConcurrentRequests`.
pub static IO_MAX_CONCURRENT_REQUESTS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxConcurrentRequests",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(64)),
    doc: "Most object-store requests in flight at once per store, over all queries of the process. \
          The local file store also runs each request on a blocking thread of the I/O runtime, so \
          at most `krishiv.io.blockingThreads` of them run at once.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.blockingThreads`.
pub static IO_BLOCKING_THREADS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.blockingThreads",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(8)),
    doc: "Most blocking threads of the I/O runtime, where local-file reads and writes run: at most \
          this many local-file requests run at once per executor (`krishiv.io.maxConcurrentRequests` \
          still bounds those in flight). Each such thread keeps freed read buffers in its own \
          allocator cache, so the bound also bounds that memory. Read when the session starts its \
          executor.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.coalesceBytes`.
pub static IO_COALESCE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(MIB)),
    doc: "Byte ranges of one file closer than this are fetched with one request, as long as \
          the request reads few enough bytes outside the ranges \
          (`krishiv.io.coalesceWasteBytes`, `krishiv.io.coalesceWasteDivisor`).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Gap bytes any coalesced request may read.
pub static IO_COALESCE_WASTE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceWasteBytes",
    value_type: ValueType::Size,
    default: None,
    doc: "Bytes outside the requested ranges that any coalesced read may fetch (besides \
          `krishiv.io.coalesceWasteDivisor`'s share). A read's whole span is reserved while it is \
          in flight, so this trades bytes read for fewer requests. When unset: 64 KiB for local \
          files, 1 MiB for object stores and HTTP, where a request costs latency.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// A coalesced request's share of gap bytes.
pub static IO_COALESCE_WASTE_DIVISOR: ConfigEntry = ConfigEntry {
    key: "krishiv.io.coalesceWasteDivisor",
    value_type: ValueType::PositiveInt,
    default: Some(ConfigValue::Int(16)),
    doc: "A coalesced read may fetch up to 1/this of its bytes outside the requested ranges \
          (or `krishiv.io.coalesceWasteBytes`, whichever is larger).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.maxRequestBytes`.
pub static IO_MAX_REQUEST_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxRequestBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(16 * MIB)),
    doc: "Ranges are not coalesced into requests larger than this (a single larger range is \
          still fetched whole).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.prefetchBytes`.
pub static IO_PREFETCH_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.prefetchBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Bytes a file scan may fetch ahead of decoding, per scan driver. Prefetched bytes are \
          reserved from the query's memory pool and dropped first under memory pressure.",
    scope: Scope::Session,
    settable_by: SettableBy::Admin,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.pageIndex.enabled`.
pub static IO_PARQUET_PAGE_INDEX_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.pageIndex.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the page index of the row groups its statistics could not \
          decide and skips the pages the pushed filter rules out. Returned rows are the same \
          either way: the index only prunes, and an index that fails a check is ignored. Files \
          without a page index pay nothing.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.bloomFilter.enabled`.
pub static IO_PARQUET_BLOOM_FILTER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.bloomFilter.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the stored Bloom filters of the row groups its statistics \
          could not decide and skips a row group when a pushed equality or IN literal cannot be \
          in it. Returned rows are the same either way: the filter only prunes, and a filter \
          that fails a check is ignored. Files without Bloom filters pay nothing.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.dictionaryCodeFilter.enabled`.
pub static IO_PARQUET_DICTIONARY_CODE_FILTER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.dictionaryCodeFilter.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Whether a Parquet scan tests a join's runtime filter once per dictionary entry of the \
          key column and drops rows by their dictionary codes, before the other columns of the \
          row group are read and decoded. It applies to integer, string and binary keys whose \
          column chunk is all dictionary encoded, and turns itself off for a column when the \
          filter keeps more than 90% of the rows. Query results are the same either way.",
    scope: Scope::Session,
    group: ConfigGroup::General,
    settable_by: SettableBy::User,
    version_added: "0.4.0",
    spark_alias: None,
};

/// `krishiv.io.parquet.dictionaryFilter.enabled`.
pub static IO_PARQUET_DICTIONARY_FILTER_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.parquet.dictionaryFilter.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(true)),
    doc: "Whether a Parquet scan reads the dictionary page of a column chunk whose data pages \
          are all dictionary encoded, for the row groups its statistics could not decide, and \
          skips a row group when the dictionary holds no literal of a pushed equality or IN. \
          Returned rows are the same either way: the dictionary only prunes, and a page that \
          fails a check is ignored. Dictionary pages above 16 MiB are not read.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.lateMaterialization`.
pub static IO_LATE_MATERIALIZATION: ConfigEntry = ConfigEntry {
    key: "krishiv.io.lateMaterialization",
    value_type: ValueType::Enum(&["auto", "on", "off"]),
    default: Some(ConfigValue::String(Cow::Borrowed("auto"))),
    doc: "Whether a Parquet scan evaluates its pushed filter on the filter's columns before \
          decoding the others for the rows that pass: `auto` decides per row group from the \
          fraction of rows the filter kept before, `on` and `off` force it. Returned rows are \
          the same either way; with the filter, decode errors confined to rows it rejects \
          (a corrupt page or invalid UTF-8 in a column it does not read) are not raised.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.footerReadBytes`.
pub static IO_FOOTER_READ_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.footerReadBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * 1024)),
    doc: "Size of the speculative read at the end of a file that fetches its footer in one \
          request; a format may ask for more (up to 1 MiB).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.metadataCacheBytes`.
pub static IO_METADATA_CACHE_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.metadataCacheBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Size of the in-memory cache of decoded file footers and metadata (least recently used \
          entries are evicted). `0` disables it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.enabled`.
pub static IO_CACHE_ENABLED: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.enabled",
    value_type: ValueType::Bool,
    default: Some(ConfigValue::Bool(false)),
    doc: "Cache the byte ranges read from remote object stores (data pages, footers and page indexes alike) in aligned blocks on local disk, with a small in-memory tier in front. A block is keyed by the store, the path, the object's version (ETag or modification time) and the block index, so an overwritten object never serves old bytes. The disk part starts empty and is removed when the session ends. Any cache failure falls back to the store. Local files are never cached.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.path`.
pub static IO_CACHE_PATH: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.path",
    value_type: ValueType::String,
    default: None,
    doc: "Directory of the block cache's disk part (a local SSD). Each cache uses a subdirectory of its own, empties it when created and removes it when dropped; subdirectories no running cache holds any longer are removed too. When unset: `krishiv-block-cache-<uid>` under the system temp directory (a directory this user does not own is refused).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.local.allowedRoots`.
pub static IO_LOCAL_ALLOWED_ROOTS: ConfigEntry = ConfigEntry {
    key: "krishiv.io.local.allowedRoots",
    value_type: ValueType::String,
    default: None,
    doc: "Server mode (authentication configured): a comma-separated list of absolute paths of \
          existing local directories (a path holding a comma cannot be listed) that reads and \
          writes by path may use, for every role, admin included. A path is \
          compared after `.`, `..` and symbolic links are resolved, and a glob or directory \
          read below a root fails at a link out of every root. Unset or empty: no local path is \
          allowed in server mode. Embedded use is not confined by path; set there, the key only \
          makes listings refuse links out of the roots.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.objectStore.allowedPrefixes`.
pub static IO_OBJECT_STORE_ALLOWED_PREFIXES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.objectStore.allowedPrefixes",
    value_type: ValueType::String,
    default: None,
    doc: "Server mode (authentication configured) only: a comma-separated list of object-store \
          prefixes (`s3://bucket/prefix`, `gs://bucket`, \
          `abfss://container@account.dfs.core.windows.net/prefix`; an Azure prefix names its \
          account host) that reads and writes by path may use, for every role, admin included. \
          A prefix matches whole key segments (`s3://b/data` does not match \
          `s3://b/data2`) and holds no glob character; `s3` and `s3a` name the same store; a \
          path holding `%`, `?` or `#` is never allowed, so `?` globs are refused. It is the one \
          opt-in for the server's own (ambient) credentials and for `http(s)://` locations, which \
          are refused unless listed. Any `fs.*` store option but an inline access key, secret, \
          token or SAS (so endpoints, regions, accounts, key files, the GCS key JSON and tuning \
          keys alike), per read, on a table or set in a session, needs admin; a \
          table's options stored by an admin are not asked about again when others read or \
          insert. Unset or empty: no object-store path \
          is allowed. Embedded use and a server without authentication do not read it.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.2.0",
    spark_alias: None,
};

/// `krishiv.io.cache.diskBytes`.
pub static IO_CACHE_DISK_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.diskBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(10 * 1024 * MIB)),
    doc: "Size cap of the block cache's disk part; the least recently used blocks are removed to stay under it (it may exceed the cap by one block while a block is written).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.blockBytes`.
pub static IO_CACHE_BLOCK_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.blockBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(MIB)),
    doc: "Size of the aligned blocks the cache stores and fetches; a read is served from the blocks it overlaps.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.cache.memoryBytes`.
pub static IO_CACHE_MEMORY_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.cache.memoryBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(64 * MIB)),
    doc: "Size of the block cache's in-memory tier (least recently used blocks). `0` keeps blocks on disk only.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.multipartPartBytes`.
pub static IO_MULTIPART_PART_BYTES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.multipartPartBytes",
    value_type: ValueType::Size,
    default: Some(ConfigValue::Size(8 * MIB)),
    doc: "Part size of multipart uploads (at least 5 MiB; doubled every 1,000 parts so a file \
          never needs more than the 10,000 parts object stores allow).",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.maxRetries`.
pub static IO_MAX_RETRIES: ConfigEntry = ConfigEntry {
    key: "krishiv.io.maxRetries",
    value_type: ValueType::Int,
    default: Some(ConfigValue::Int(5)),
    doc: "Retries of an object-store request that failed transiently (throttling, unavailable, \
          timeout), with jittered exponential backoff honouring `Retry-After`.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.requestTimeout`.
pub static IO_REQUEST_TIMEOUT: ConfigEntry = ConfigEntry {
    key: "krishiv.io.requestTimeout",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(30))),
    doc: "Timeout of one object-store request attempt; a timed-out attempt is retried.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::General,
    version_added: "0.1.0",
    spark_alias: None,
};

/// `krishiv.io.credentials.refreshSkew`.
pub static IO_CREDENTIALS_REFRESH_SKEW: ConfigEntry = ConfigEntry {
    key: "krishiv.io.credentials.refreshSkew",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(300))),
    doc: "How long before its expiry a short-lived object-store credential (vended by a catalog \
          or a token service) is refreshed. A request that arrives inside this window fetches a \
          new credential first; an expired credential is never used. `0s` refreshes only at \
          expiry.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Credential,
    version_added: "0.1.0",
    spark_alias: None,
};

/// Longest file the `binaryFile` source reads into its `content` column.
pub static BINARY_FILE_MAX_LENGTH: ConfigEntry = ConfigEntry {
    key: "krishiv.io.binaryFile.maxLength",
    value_type: ValueType::Int32 { min: i32::MIN },
    default: Some(ConfigValue::Int(2_147_483_647)),
    doc: "The longest file, in bytes, whose content the `binaryFile` data source reads: a query \
          that reads the `content` of a longer file fails.",
    scope: Scope::Session,
    settable_by: SettableBy::User,
    group: ConfigGroup::General,
    version_added: "0.4.0",
    spark_alias: Some("spark.sql.sources.binaryFile.maxLength"),
};

/// Where the master keys of Parquet modular encryption come from.
pub static PARQUET_ENCRYPTION_KEY_SERVICE: ConfigEntry = ConfigEntry {
    key: "krishiv.parquet.encryption.keyService",
    value_type: ValueType::Enum(&["none", "secrets"]),
    default: Some(ConfigValue::String(Cow::Borrowed("none"))),
    doc: "The service that wraps and unwraps the keys of encrypted Parquet files. `secrets` uses \
          the master keys declared as `krishiv.parquet.encryption.keys.<id> = \
          secret('<scope>','<key>')`, each the base64 text of a 128 or 256-bit key. With `none` \
          encrypted columns are not readable and encrypted writes fail. The service a file names \
          is never used.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};

/// The longest time an unwrapped Parquet key is reused.
pub static PARQUET_ENCRYPTION_MAX_CACHE_LIFETIME: ConfigEntry = ConfigEntry {
    key: "krishiv.parquet.encryption.maxCacheLifetime",
    value_type: ValueType::Duration,
    default: Some(ConfigValue::Duration(Duration::from_secs(600))),
    doc: "The longest time an unwrapped Parquet key is reused, for the same principal only. The \
          option `parquet.encryption.cache.lifetime.seconds` can shorten it, not lengthen it. A \
          withdrawn right to a key takes effect after at most this time.",
    scope: Scope::Cluster,
    settable_by: SettableBy::Startup,
    group: ConfigGroup::Security,
    version_added: "0.4.0",
    spark_alias: None,
};
