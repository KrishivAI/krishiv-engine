// SPDX-License-Identifier: Apache-2.0
//! The Hive metastore's side of an Iceberg commit (design `0.4-hms-glue.md` §4, IF-2 PR 3): [`HmsPointerStore`], the
//! connector's [`PointerStore`] over [`HiveCatalog`]'s connections, written from Iceberg 1.12.0's
//! `HiveTableOperations.doCommit`, `MetastoreLock`, `HMSTablePropertyHelper`, `HiveOperationsBase` and
//! `HiveSchemaUtil` (tag `apache-iceberg-1.12.0`), and checked against what Spark 4.1 with
//! `iceberg-spark-runtime-4.1_2.13:1.12.0` leaves in a Hive 2.3.10 metastore
//! (`tests/fixtures/iceberg-hms/spark-4.1/`).
//!
//! **The swap, two modes chosen per table as Java chooses** (`hiveLockEnabled(base)`): the base metadata's
//! `engine.hive.lock-enabled` when set, else the catalog's `option.lock-enabled`, else lock mode. Mixed writers are
//! safe only when every writer uses the same mode, so the mode is never picked against the table.
//! - Lock mode: `lock` (EXCLUSIVE, TABLE), `check_lock` with a backoff from `lock-check-min-wait-ms` (50 ms) by 1.5
//!   to `lock-check-max-wait-ms` (5 s) until `lock-timeout-ms` (3 min); then `get_table`, whose `metadata_location`
//!   must be the base (else a conflict); a `heartbeat` when the lock has been held for `lock-heartbeat-interval-ms`;
//!   `alter_table_with_environment_context` with `DO_NOT_UPDATE_STATS`; `unlock` on every path. Java retries the
//!   `lock` call itself and finds a lost one by its agent through `show_locks`; here a failed `lock` call fails the
//!   commit (nothing was sent), and a lock the metastore made from a lost answer expires on the server
//!   (`hive.txn.timeout`).
//! - No-lock mode (HIVE-26882, Hive 4): `get_table`, the same check, then the alter with
//!   `expected_parameter_key=metadata_location` and `expected_parameter_value=<base>`, which a Hive 4 metastore
//!   checks under its own lock. A Hive 2 or 3 metastore ignores them, as it does for Java.
//!
//! **The answer**: the alter's success is `Swapped`. Hive 4's refusal ("The table has been modified. The parameter
//! value for key 'metadata_location' is ...") is `Conflict`: this client sends the alter once, so no retry of its
//! own can have landed first (Java checks in strict mode because its client may resend). Anything else after the
//! alter was sent is `Unknown`, as Java's `checkCommitStatus` path: the loop's probe decides. A failure before the
//! alter was sent (the lock, the table read, the heartbeat, a type Hive cannot hold) is `Failed`, a moved pointer
//! or a lock not granted in time `Conflict`.
//!
//! **The table it sends** is the one `get_table` returned, every field kept ([`TValue`]), with a new storage
//! descriptor (the current schema as Hive columns, `FileInputFormat`/`FileOutputFormat`/`LazySimpleSerDe`, or the
//! `HiveIceberg*` classes with `engine.hive.enabled`) and parameters as `HMSTablePropertyHelper` sets them: every
//! Iceberg property but `hive.metastore.table.owner` (`gc.enabled` as `external.table.purge`), properties the
//! commit removed taken out, `uuid`, `table_type=ICEBERG`, `metadata_location`, `previous_metadata_location`,
//! `current-schema`, `storage_handler` (only with `engine.hive.enabled`), `numFiles`/`numRows`/`totalSize` from the
//! snapshot summary, `current-snapshot-id`/`-timestamp-ms`/`-summary`, `snapshot-count`, `default-partition-spec`,
//! `default-sort-order` (each JSON value only up to `iceberg.hive.table-property-max-size`, 32,672), and, as Java
//! without `iceberg.hive.keep.stats`, `COLUMN_STATS_ACCURATE` removed and `DO_NOT_UPDATE_STATS=true`. The JSON
//! values carry Java's key order; a snapshot summary's keys are sorted (Iceberg's metadata keeps no order for them).
//! Encrypted tables (`encryption.key-id`) are refused before anything is sent.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_connectors_iceberg::pointer_store::spec::{
    NestedField, PrimitiveType, TableMetadata, Type,
};
use krishiv_connectors_iceberg::{CompactionOwner, Pointer, PointerStore, Proposed, SwapOutcome};
use thrift::protocol::TType;

use crate::hive::catalog::HiveCatalog;
use crate::hive::client::HmsError;
use crate::hive::value::TValue;
use crate::hive::write::{LockState, TableLock};
use crate::location::{LocationPolicy, check_location};

/// `metadata_location`.
pub(crate) const METADATA_LOCATION: &str = "metadata_location";
const PREVIOUS_METADATA_LOCATION: &str = "previous_metadata_location";
const TABLE_TYPE: &str = "table_type";
const ICEBERG: &str = "ICEBERG";
const HMS_TABLE_OWNER: &str = "hive.metastore.table.owner";
const LOCK_ENABLED: &str = "engine.hive.lock-enabled";
const ENGINE_HIVE_ENABLED: &str = "engine.hive.enabled";
const ENCRYPTION_KEY: &str = "encryption.key-id";
const STORAGE_HANDLER: &str = "storage_handler";
const ICEBERG_STORAGE_HANDLER: &str = "org.apache.iceberg.mr.hive.HiveIcebergStorageHandler";
/// Hive 4's refusal of a moved pointer (`HiveTableOperations` matches the same text).
const MODIFIED: &str =
    "The table has been modified. The parameter value for key 'metadata_location' is";

/// How a Hive catalog writes: the catalog's options and Java's defaults.
#[derive(Debug, Clone)]
pub(crate) struct HmsWriteSettings {
    /// `option.lock-enabled` (Java's `iceberg.engine.hive.lock-enabled`, default true).
    pub(crate) lock_enabled: bool,
    /// `option.engine.hive.enabled` (Java's `iceberg.engine.hive.enabled`, default false).
    pub(crate) engine_hive_enabled: bool,
    /// `iceberg.hive.keep.stats` (default false).
    pub(crate) keep_stats: bool,
    /// `iceberg.hive.table-property-max-size` (default 32,672; 0 or less keeps the JSON values out).
    pub(crate) max_property_size: i64,
    /// `iceberg.hive.lock-timeout-ms` (3 min).
    pub(crate) lock_timeout: Duration,
    /// `iceberg.hive.lock-check-min-wait-ms` (50 ms).
    pub(crate) lock_check_min: Duration,
    /// `iceberg.hive.lock-check-max-wait-ms` (5 s).
    pub(crate) lock_check_max: Duration,
    /// `iceberg.hive.lock-heartbeat-interval-ms` (4 min).
    pub(crate) heartbeat_interval: Duration,
    /// The lock's `user`, and a new table's owner.
    pub(crate) user: String,
    /// The lock's `hostname`.
    pub(crate) hostname: String,
    /// `option.maintenance.compaction`.
    pub(crate) compaction: CompactionOwner,
}

impl Default for HmsWriteSettings {
    fn default() -> Self {
        Self {
            lock_enabled: true,
            engine_hive_enabled: false,
            keep_stats: false,
            max_property_size: 32_672,
            lock_timeout: Duration::from_secs(180),
            lock_check_min: Duration::from_millis(50),
            lock_check_max: Duration::from_secs(5),
            heartbeat_interval: Duration::from_secs(240),
            user: std::env::var("USER").unwrap_or_else(|_| "krishiv".to_owned()),
            hostname: std::env::var("HOSTNAME").unwrap_or_else(|_| "localhost".to_owned()),
            compaction: CompactionOwner::Engine,
        }
    }
}

/// Java's `propertyAsBoolean`: `true` in any case is true, anything else false.
fn java_bool(value: &str) -> bool {
    value.eq_ignore_ascii_case("true")
}

/// `HiveTableOperations.hiveLockEnabled(base, conf)`.
pub(crate) fn lock_mode(base: &TableMetadata, settings: &HmsWriteSettings) -> bool {
    base.properties()
        .get(LOCK_ENABLED)
        .map_or(settings.lock_enabled, |v| java_bool(v))
}

fn engine_hive(metadata: &TableMetadata, settings: &HmsWriteSettings) -> bool {
    metadata
        .properties()
        .get(ENGINE_HIVE_ENABLED)
        .map_or(settings.engine_hive_enabled, |v| java_bool(v))
}

/// `HiveSchemaUtil.convertToTypeString` with Spark's Hive 2.3 client: both timestamps are `timestamp` (the
/// `timestamp with local time zone` form needs a Hive 3 client library); a variant is `unknown`. Nanosecond
/// timestamps have no Hive type:
/// Java throws, and the commit fails before anything is sent.
pub(crate) fn hive_type(t: &Type) -> Result<String, String> {
    Ok(match t {
        Type::Primitive(p) => match p {
            PrimitiveType::Boolean => "boolean".to_owned(),
            PrimitiveType::Int => "int".to_owned(),
            PrimitiveType::Long => "bigint".to_owned(),
            PrimitiveType::Float => "float".to_owned(),
            PrimitiveType::Double => "double".to_owned(),
            PrimitiveType::Date => "date".to_owned(),
            PrimitiveType::Time | PrimitiveType::String | PrimitiveType::Uuid => {
                "string".to_owned()
            }
            PrimitiveType::Timestamp | PrimitiveType::Timestamptz => "timestamp".to_owned(),
            PrimitiveType::Fixed(_) | PrimitiveType::Binary => "binary".to_owned(),
            PrimitiveType::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            other => return Err(format!("{other} is not supported")),
        },
        Type::Struct(s) => {
            let mut out = String::from("struct<");
            for (i, f) in s.fields().iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                let _ = write!(out, "{}:{}", f.name, hive_type(&f.field_type)?);
            }
            out.push('>');
            out
        }
        Type::List(l) => format!("array<{}>", hive_type(&l.element_field.field_type)?),
        // Java's `case VARIANT: return "unknown"`.
        Type::Variant(_) => "unknown".to_owned(),
        Type::Map(m) => format!(
            "map<{},{}>",
            hive_type(&m.key_field.field_type)?,
            hive_type(&m.value_field.field_type)?
        ),
    })
}

/// `FieldSchema` (1 name, 2 type, 3 comment = the field's doc).
fn column(f: &NestedField) -> Result<TValue, String> {
    let mut fields = vec![
        (1, TValue::string(&f.name)),
        (2, TValue::string(&hive_type(&f.field_type)?)),
    ];
    if let Some(doc) = &f.doc {
        fields.push((3, TValue::string(doc)));
    }
    Ok(TValue::Struct(fields))
}

/// `HiveOperationsBase.storageDescriptor(schema, location, hiveEngineEnabled)`: the fields Java's object writes (its
/// primitives `compressed` and `numBuckets` at their zero values, a `SerDeInfo` with empty parameters).
pub(crate) fn storage_descriptor(
    metadata: &TableMetadata,
    hive_engine: bool,
) -> Result<TValue, String> {
    let cols = metadata
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| column(f))
        .collect::<Result<Vec<_>, _>>()?;
    let (input, output, serde) = if hive_engine {
        (
            "org.apache.iceberg.mr.hive.HiveIcebergInputFormat",
            "org.apache.iceberg.mr.hive.HiveIcebergOutputFormat",
            "org.apache.iceberg.mr.hive.HiveIcebergSerDe",
        )
    } else {
        (
            "org.apache.hadoop.mapred.FileInputFormat",
            "org.apache.hadoop.mapred.FileOutputFormat",
            "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
        )
    };
    Ok(TValue::Struct(vec![
        (1, TValue::List(TType::Struct, cols)),
        (2, TValue::string(metadata.location())),
        (3, TValue::string(input)),
        (4, TValue::string(output)),
        (5, TValue::Bool(false)),
        (6, TValue::I32(0)),
        (
            7,
            TValue::Struct(vec![
                (2, TValue::string(serde)),
                (3, TValue::string_map(&BTreeMap::new())),
            ]),
        ),
    ]))
}

/// The keys of a JSON object in Java's order (`SchemaParser`, `PartitionSpecParser`, `SortOrderParser`); a key this
/// list does not name goes last, in sorted order.
fn java_key_rank(object: &serde_json::Map<String, serde_json::Value>, key: &str) -> usize {
    const FIELD: &[&str] = &[
        "id",
        "name",
        "required",
        "type",
        "doc",
        "initial-default",
        "write-default",
    ];
    const PARTITION_FIELD: &[&str] = &["name", "transform", "source-id", "field-id"];
    const SORT_FIELD: &[&str] = &["transform", "source-id", "direction", "null-order"];
    const OTHER: &[&str] = &[
        "type",
        "schema-id",
        "identifier-field-ids",
        "spec-id",
        "order-id",
        "fields",
        "element-id",
        "element",
        "element-required",
        "key-id",
        "key",
        "value-id",
        "value",
        "value-required",
    ];
    let order = if object.contains_key("id") {
        FIELD
    } else if object.contains_key("field-id") {
        PARTITION_FIELD
    } else if object.contains_key("direction") {
        SORT_FIELD
    } else {
        OTHER
    };
    order.iter().position(|k| *k == key).unwrap_or(order.len())
}

/// `value` as compact JSON with object keys in Java's order; `identifier-field-ids` only when not empty.
fn java_json(value: &serde_json::Value, out: &mut String) {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<&String> = map
                .iter()
                .filter(|(k, v)| {
                    !(k.as_str() == "identifier-field-ids"
                        && v.as_array().is_some_and(Vec::is_empty))
                })
                .map(|(k, _)| k)
                .collect();
            keys.sort_by(|a, b| {
                java_key_rank(map, a)
                    .cmp(&java_key_rank(map, b))
                    .then_with(|| a.cmp(b))
            });
            out.push('{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::Value::String(k.clone()).to_string());
                out.push(':');
                java_json(&map[k], out);
            }
            out.push('}');
        }
        serde_json::Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                java_json(item, out);
            }
            out.push(']');
        }
        other => out.push_str(&other.to_string()),
    }
}

fn to_java_json(value: serde_json::Result<serde_json::Value>) -> Option<String> {
    let v = value.ok()?;
    let mut out = String::new();
    java_json(&v, &mut out);
    Some(out)
}

/// Sets `key` to `value` when it fits `max` characters (Java's `setField`), else leaves it out.
fn set_field(params: &mut BTreeMap<String, String>, key: &str, value: Option<String>, max: i64) {
    if let Some(v) = value
        && i64::try_from(v.chars().count()).is_ok_and(|n| n <= max)
    {
        params.insert(key.to_owned(), v);
    }
}

/// `HMSTablePropertyHelper.updateHmsTableForIcebergTable` and `doCommit`'s stats rule, over the parameters the
/// table has now.
pub(crate) fn table_parameters(
    mut params: BTreeMap<String, String>,
    new_location: &str,
    metadata: &TableMetadata,
    base: Option<&TableMetadata>,
    previous_location: Option<&str>,
    settings: &HmsWriteSettings,
) -> BTreeMap<String, String> {
    let max = settings.max_property_size;
    let expose = max > 0;
    for (k, v) in metadata.properties() {
        if k.eq_ignore_ascii_case(HMS_TABLE_OWNER) {
            continue;
        }
        let key = if k == "gc.enabled" {
            "external.table.purge"
        } else {
            k.as_str()
        };
        params.insert(key.to_owned(), v.clone());
    }
    params.insert("uuid".to_owned(), metadata.uuid().to_string());
    if let Some(base) = base {
        for k in base.properties().keys() {
            if !metadata.properties().contains_key(k) {
                params.remove(k);
            }
        }
    }
    params.insert(TABLE_TYPE.to_owned(), ICEBERG.to_owned());
    params.insert(METADATA_LOCATION.to_owned(), new_location.to_owned());
    if let Some(previous) = previous_location.filter(|p| !p.is_empty()) {
        params.insert(PREVIOUS_METADATA_LOCATION.to_owned(), previous.to_owned());
    }
    params.remove("current-schema");
    if expose {
        set_field(
            &mut params,
            "current-schema",
            to_java_json(serde_json::to_value(metadata.current_schema().as_ref())),
            max,
        );
    }
    if engine_hive(metadata, settings) {
        params.insert(
            STORAGE_HANDLER.to_owned(),
            ICEBERG_STORAGE_HANDLER.to_owned(),
        );
    } else {
        params.remove(STORAGE_HANDLER);
    }
    let summary = metadata
        .current_snapshot()
        .map(|s| s.summary().additional_properties.clone())
        .unwrap_or_default();
    for (from, to) in [
        ("total-data-files", "numFiles"),
        ("total-records", "numRows"),
        ("total-files-size", "totalSize"),
    ] {
        if let Some(v) = summary.get(from) {
            params.insert(to.to_owned(), v.clone());
        }
    }
    for k in [
        "current-snapshot-id",
        "current-snapshot-timestamp-ms",
        "current-snapshot-summary",
    ] {
        params.remove(k);
    }
    if expose && let Some(snapshot) = metadata.current_snapshot() {
        params.insert(
            "current-snapshot-id".to_owned(),
            snapshot.snapshot_id().to_string(),
        );
        params.insert(
            "current-snapshot-timestamp-ms".to_owned(),
            snapshot.timestamp_ms().to_string(),
        );
        let sorted: BTreeMap<&String, &String> = summary.iter().collect();
        set_field(
            &mut params,
            "current-snapshot-summary",
            serde_json::to_string(&sorted).ok(),
            max,
        );
    }
    params.insert(
        "snapshot-count".to_owned(),
        metadata.snapshots().len().to_string(),
    );
    params.remove("default-partition-spec");
    let spec = metadata.default_partition_spec();
    if expose && !spec.is_unpartitioned() {
        set_field(
            &mut params,
            "default-partition-spec",
            to_java_json(serde_json::to_value(spec.as_ref())),
            max,
        );
    }
    params.remove("default-sort-order");
    let order = metadata.default_sort_order();
    if expose && !order.is_unsorted() {
        set_field(
            &mut params,
            "default-sort-order",
            to_java_json(serde_json::to_value(order.as_ref())),
            max,
        );
    }
    if !settings.keep_stats {
        params.remove("COLUMN_STATS_ACCURATE");
        params.insert("DO_NOT_UPDATE_STATS".to_owned(), "true".to_owned());
    }
    params
}

/// The table as it goes back to the metastore: `current` with the new storage descriptor (field 7) and parameters
/// (field 9), every other field as it came.
pub(crate) fn altered_table(
    mut current: TValue,
    proposed: &Proposed<'_>,
    previous_location: &str,
    settings: &HmsWriteSettings,
) -> Result<TValue, String> {
    let sd = storage_descriptor(proposed.metadata, engine_hive(proposed.metadata, settings))?;
    let params = current
        .field(9)
        .and_then(TValue::as_string_map)
        .unwrap_or_default();
    let params = table_parameters(
        params,
        proposed.location,
        proposed.metadata,
        Some(proposed.base),
        Some(previous_location),
        settings,
    );
    current.set_field(7, sd);
    current.set_field(9, TValue::string_map(&params));
    Ok(current)
}

/// One table's metadata pointer in a Hive metastore.
#[derive(Clone)]
pub(crate) struct HmsPointerStore {
    catalog: HiveCatalog,
    database: String,
    table: String,
    relation: String,
    settings: Arc<HmsWriteSettings>,
    /// The catalog's location rules: the metastore's answers are checked as the read path checks them.
    policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// Called once a swap landed: the declared catalog drops its cached answer for the table.
    on_swapped: Arc<dyn Fn() + Send + Sync>,
}

impl std::fmt::Debug for HmsPointerStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HmsPointerStore")
            .field("relation", &self.relation)
            .finish_non_exhaustive()
    }
}

/// Why a swap stopped, before or after the alter was sent.
enum Stop {
    /// Nothing changed: another writer moved the pointer, or the lock was not granted in time.
    Conflict,
    /// Nothing was sent that could move the pointer.
    Failed(String),
    /// The alter was sent and its answer says nothing.
    Unknown(String),
}

impl Stop {
    /// The swap future was dropped before the alter went out.
    fn cancelled() -> Self {
        Self::Failed("the swap was cancelled before the alter was sent".to_owned())
    }
}

impl HmsPointerStore {
    pub(crate) fn new(
        catalog: HiveCatalog,
        database: String,
        table: String,
        relation: String,
        settings: Arc<HmsWriteSettings>,
        policy: Arc<dyn LocationPolicy + Send + Sync>,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Self {
        Self {
            catalog,
            database,
            table,
            relation,
            settings,
            policy,
            on_swapped,
        }
    }

    /// The store under another location policy (tests).
    #[cfg(test)]
    pub(crate) fn with_policy(mut self, policy: Arc<dyn LocationPolicy + Send + Sync>) -> Self {
        self.policy = policy;
        self
    }

    fn failure(&self, detail: &str) -> KrishivError {
        self.catalog.failure_of(&self.relation, detail)
    }

    /// The table as the metastore has it, every field kept; `Failed` when it is gone.
    fn read_table(&self) -> Result<TValue, Stop> {
        match self
            .catalog
            .call(|c| c.get_table_value(&self.database, &self.table))
        {
            Ok(Some(t)) => Ok(t),
            Ok(None) => Err(Stop::Failed("the table no longer exists".to_owned())),
            Err(e) => Err(Stop::Failed(format!("reading the table failed ({e:?})"))),
        }
    }

    /// Waits for the lock: `Conflict` when it is not granted in time.
    fn acquire(&self, agent: &str, stop: &AtomicBool) -> Result<i64, Stop> {
        let request = TableLock {
            database: self.database.clone(),
            table: self.table.clone(),
            user: self.settings.user.clone(),
            hostname: self.settings.hostname.clone(),
            agent_info: agent.to_owned(),
        };
        let first = self
            .catalog
            .call(|c| c.lock(&request))
            .map_err(|e| Stop::Failed(lock_failure(&e)))?;
        let id = first.lock_id;
        let start = Instant::now();
        let mut state = first.state;
        let mut wait = self.settings.lock_check_min;
        while state == LockState::Waiting {
            let left = self
                .settings
                .lock_timeout
                .checked_sub(start.elapsed())
                .filter(|d| !d.is_zero());
            let Some(left) = left else {
                self.release(id);
                return Err(Stop::Conflict);
            };
            if stop.load(Ordering::Acquire) {
                self.release(id);
                return Err(Stop::cancelled());
            }
            std::thread::sleep(wait.min(left));
            wait = wait.mul_f64(1.5).min(self.settings.lock_check_max);
            state = match self.catalog.call(|c| c.check_lock(id)) {
                Ok(r) => r.state,
                Err(e) => {
                    self.release(id);
                    return Err(Stop::Failed(lock_failure(&e)));
                }
            };
        }
        if state == LockState::Acquired {
            Ok(id)
        } else {
            self.release(id);
            Err(Stop::Conflict)
        }
    }

    /// Unlocks, logging a failure (the metastore expires a lock nobody heartbeats).
    fn release(&self, id: i64) {
        if let Err(e) = self.catalog.call(|c| c.unlock(id)) {
            tracing::warn!(
                target: "krishiv::catalog",
                table = self.relation.as_str(),
                lock = id,
                detail = format!("{e:?}").as_str(),
                "unlocking the Hive table lock failed; the metastore expires it"
            );
        }
    }

    /// The swap on the blocking pool.
    ///
    /// `stop` is set when the swap future was dropped: it is checked before the lock, while waiting for it and
    /// before the alter, so a cancelled swap never sends the alter (once sent, it cannot be taken back).
    fn swap_blocking(
        &self,
        base: &str,
        proposed: &Proposed<'_>,
        lock: bool,
        stop: &AtomicBool,
    ) -> Result<(), Stop> {
        if proposed.metadata.properties().contains_key(ENCRYPTION_KEY) {
            return Err(Stop::Failed(
                "an encrypted Iceberg table (encryption.key-id)".to_owned(),
            ));
        }
        // A type Hive cannot hold fails here, before any lock.
        storage_descriptor(proposed.metadata, false).map_err(Stop::Failed)?;
        let agent = format!(
            "Krishiv-{}-{}",
            proposed.metadata.uuid(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        );
        if stop.load(Ordering::Acquire) {
            return Err(Stop::cancelled());
        }
        let held = if lock {
            Some((self.acquire(&agent, stop)?, Instant::now()))
        } else {
            None
        };
        let result = self.alter(base, proposed, held, stop);
        if let Some((id, _)) = held {
            self.release(id);
        }
        result
    }

    fn alter(
        &self,
        base: &str,
        proposed: &Proposed<'_>,
        held: Option<(i64, Instant)>,
        stop: &AtomicBool,
    ) -> Result<(), Stop> {
        let current = self.read_table()?;
        let pointer = current
            .field(9)
            .and_then(TValue::as_string_map)
            .and_then(|p| p.get(METADATA_LOCATION).cloned());
        if pointer.as_deref() != Some(base) {
            return Err(Stop::Conflict);
        }
        let table = altered_table(current, proposed, base, &self.settings).map_err(Stop::Failed)?;
        // The lock is held only for the table read and this alter, so the interval (4 min by default) passes here
        // only when the metastore is slow; Java heartbeats from a timer thread, which a blocking call cannot.
        if let Some((id, since)) = held
            && since.elapsed() >= self.settings.heartbeat_interval
            && let Err(e) = self.catalog.call(|c| c.heartbeat(id))
        {
            return Err(Stop::Failed(format!("the lock could not be kept ({e:?})")));
        }
        if stop.load(Ordering::Acquire) {
            return Err(Stop::cancelled());
        }
        let mut environment =
            BTreeMap::from([("DO_NOT_UPDATE_STATS".to_owned(), "true".to_owned())]);
        if held.is_none() {
            environment.insert(
                "expected_parameter_key".to_owned(),
                METADATA_LOCATION.to_owned(),
            );
            environment.insert("expected_parameter_value".to_owned(), base.to_owned());
        }
        let mut sent = false;
        let answer = self.catalog.call(|c| {
            sent = true;
            c.alter_table_with_environment_context(
                &self.database,
                &self.table,
                &table,
                &environment,
            )
        });
        match answer {
            Ok(()) => Ok(()),
            Err(HmsError::Refused(m)) if m.contains(MODIFIED) => Err(Stop::Conflict),
            Err(e) if !sent => Err(Stop::Failed(format!(
                "the metastore could not be reached ({e:?})"
            ))),
            Err(e) => Err(Stop::Unknown(format!(
                "the metastore's answer to the alter says nothing ({e:?})"
            ))),
        }
    }
}

fn lock_failure(e: &HmsError) -> String {
    match e {
        // A metastore without lock tables (embedded Derby) fails `lock` inside the server.
        HmsError::Failed(m) if m.contains("Internal error processing lock") => format!(
            "the metastore could not make a table lock ({m}); a metastore without the HIVE_LOCKS table (embedded \
             Derby) cannot lock: use a metastore with transactions, or a Hive 4 metastore with \
             option.lock-enabled = false"
        ),
        e => format!("the table lock failed ({e:?})"),
    }
}

#[async_trait]
impl PointerStore for HmsPointerStore {
    fn name(&self) -> String {
        self.relation.clone()
    }

    fn compaction_owner(&self) -> CompactionOwner {
        self.settings.compaction
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        check_location(
            krishiv_plan::analyzer::Catalog::name(&self.catalog),
            &self.relation,
            location,
            self.policy.as_ref(),
        )
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        let this = self.clone();
        let read = tokio::task::spawn_blocking(move || {
            this.catalog
                .call(|c| c.get_table_value(&this.database, &this.table))
        })
        .await
        .map_err(|e| self.failure(&format!("the read did not finish ({e})")))?;
        let table = match read {
            Ok(Some(t)) => t,
            Ok(None) => return Err(self.failure("the table no longer exists")),
            Err(e) => return Err(self.catalog.error_of(&self.relation, &e)),
        };
        let params = table
            .field(9)
            .and_then(TValue::as_string_map)
            .unwrap_or_default();
        if !params
            .get(TABLE_TYPE)
            .is_some_and(|t| t.eq_ignore_ascii_case(ICEBERG))
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!("writing {} (not an Iceberg table)", self.relation),
            }
            .into());
        }
        let location = params
            .get(METADATA_LOCATION)
            .filter(|l| !l.is_empty())
            .ok_or_else(|| self.failure("the Iceberg table has no metadata_location"))?;
        self.check_location(location)?;
        Ok(Pointer::new(location.clone(), None))
    }

    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome {
        let lock = lock_mode(new.base, &self.settings);
        // The blocking pool needs owned values: the proposal's metadata is cloned once.
        let (location, metadata, base_metadata) = (
            new.location.to_owned(),
            new.metadata.clone(),
            new.base.clone(),
        );
        let (this, base_location) = (self.clone(), base.location.clone());
        let stop = Arc::new(AtomicBool::new(false));
        // Dropping the future (a cancelled query) stops a task that has not yet sent the alter.
        let _on_drop = StopOnDrop(Arc::clone(&stop));
        let task_stop = Arc::clone(&stop);
        // A statement that is cancelled is not ended while this call runs.
        let kept = krishiv_exec::kept();
        let joined = tokio::task::spawn_blocking(move || {
            let _kept = kept;
            let proposed = Proposed::new(&location, &metadata, &base_metadata);
            let done = this.swap_blocking(&base_location, &proposed, lock, &task_stop);
            // Invalidate here, not after the await: a dropped swap future must still
            // drop the cache when the alter went out.
            if matches!(done, Ok(()) | Err(Stop::Unknown(_))) {
                (this.on_swapped)();
            }
            done
        })
        .await;
        match joined {
            Ok(Ok(())) => SwapOutcome::Swapped,
            Ok(Err(Stop::Conflict)) => SwapOutcome::Conflict,
            Ok(Err(Stop::Failed(why))) => SwapOutcome::Failed(self.failure(&why)),
            Ok(Err(Stop::Unknown(why))) => SwapOutcome::Unknown(why),
            // The task may have sent the alter before it stopped.
            Err(e) => {
                (self.on_swapped)();
                SwapOutcome::Unknown(format!("the swap did not finish ({e})"))
            }
        }
    }
}

/// Sets the flag when dropped.
struct StopOnDrop(Arc<AtomicBool>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}
