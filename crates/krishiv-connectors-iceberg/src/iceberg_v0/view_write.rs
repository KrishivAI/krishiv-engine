// SPDX-License-Identifier: Apache-2.0
//! The next metadata document of an Iceberg view (view spec, format 1), as Java's
//! `ViewMetadata.Builder` makes it, and the file a catalog without a server writes it to.
//!
//! The document stays raw JSON, so what another engine wrote and this build does not know (a
//! representation that is not SQL, a field of a later writer) survives a change by Krishiv.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::Write as _;

use bytes::Bytes;
use flate2::Compression;
use flate2::write::GzEncoder;
use krishiv_common::config::Config;
use krishiv_common::error::{InternalError, KrishivError, KrishivIcebergViewUnsupported};
use krishiv_io::PutIfAbsent;
use krishiv_plan::analyzer::{TableIdent, ViewDraft};
use krishiv_types::DataType;
use serde_json::{Map, Value, json};

use super::metastore_commit::version_of;
use super::sink::{io_clock, random_uuid};
use super::storage::StorageRegistration;
use super::view::{IcebergViewMetadata, load_json};

static NO_PROPERTIES: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);

/// Java's `ViewProperties.VERSION_HISTORY_SIZE` and its default.
const HISTORY_SIZE: &str = "version.history.num-entries";
const DEFAULT_HISTORY_SIZE: i32 = 10;
/// Java's `ViewProperties.REPLACE_DROP_DIALECT_ALLOWED` (default false).
const DROP_DIALECT: &str = "replace.drop-dialect.allowed";
/// Java's `ViewProperties.METADATA_COMPRESSION` (default gzip) and `WRITE_METADATA_LOCATION`.
const COMPRESSION: &str = "write.metadata.compression-codec";
const METADATA_PATH: &str = "write.metadata.path";
/// The end of a compressed metadata file's name.
const GZIP_SUFFIX: &str = ".gz.metadata.json";

/// A view's whole metadata document, to change and to commit.
#[derive(Clone)]
pub struct ViewDocument {
    view: String,
    doc: Value,
}

impl fmt::Debug for ViewDocument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ViewDocument")
            .field("view", &self.view)
            .field("current_version", &self.doc["current-version-id"])
            .finish_non_exhaustive()
    }
}

/// The time new versions get, in milliseconds since the epoch.
///
/// # Errors
/// `INTERNAL_ERROR` when the I/O scheduler has no runtime.
pub fn view_now_ms(storage: &StorageRegistration) -> Result<i64, KrishivError> {
    Ok(io_clock(&storage.registered()?)?.now_ms())
}

impl ViewDocument {
    /// The first document of the view `ident`: version 1 over schema 0, at `location`.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_VIEW_UNSUPPORTED` for a column type Iceberg has no type for and a
    /// property with a value Iceberg refuses.
    pub fn create(
        ident: &TableIdent,
        draft: &ViewDraft,
        location: &str,
        now_ms: i64,
    ) -> Result<Self, KrishivError> {
        let mut properties = draft.create_properties.clone();
        properties.extend(draft.properties.clone());
        let empty = Self {
            view: display_name(ident),
            doc: json!({
                "view-uuid": random_uuid(),
                "format-version": 1,
                "location": location.trim_end_matches('/'),
                "properties": properties,
                "schemas": [],
                "versions": [],
                "version-log": [],
            }),
        };
        empty.with_version(draft, now_ms)
    }

    /// The document `value` of the view `ident`, as a REST server answers it.
    ///
    /// # Errors
    /// As [`IcebergViewMetadata::from_json`].
    pub fn from_json(ident: &TableIdent, value: Value) -> Result<Self, KrishivError> {
        IcebergViewMetadata::from_json(value.clone())?;
        Ok(Self {
            view: display_name(ident),
            doc: value,
        })
    }

    /// The document of the view `ident` from its metadata file.
    ///
    /// # Errors
    /// As [`IcebergViewMetadata::load`].
    pub async fn load(
        storage: &StorageRegistration,
        ident: &TableIdent,
        location: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        Self::from_json(ident, load_json(storage, ident, location, config).await?)
    }

    /// The document as JSON.
    #[must_use]
    pub fn json(&self) -> &Value {
        &self.doc
    }

    /// The document as the reader of views parses it.
    ///
    /// # Errors
    /// As [`IcebergViewMetadata::from_json`].
    pub fn metadata(&self) -> Result<IcebergViewMetadata, KrishivError> {
        IcebergViewMetadata::from_json(self.doc.clone())
    }

    /// The view's uuid, which no change touches.
    #[must_use]
    pub fn uuid(&self) -> &str {
        self.doc["view-uuid"].as_str().unwrap_or_default()
    }

    /// The document after `CREATE OR REPLACE` with `draft`: its properties over the old ones, and
    /// its version current. A version or a schema the document already holds is used again.
    ///
    /// # Errors
    /// As [`Self::create`], and `KRISHIV_ICEBERG_VIEW_UNSUPPORTED` when the new version has no
    /// text in a dialect the current one has.
    pub fn replace(&self, draft: &ViewDraft, now_ms: i64) -> Result<Self, KrishivError> {
        let mut next = self.clone();
        let properties = next.object("properties")?;
        // A view another engine wrote may lack a property every new view gets.
        for (key, value) in &draft.create_properties {
            properties
                .entry(key.clone())
                .or_insert_with(|| json!(value));
        }
        for (key, value) in &draft.properties {
            properties.insert(key.clone(), json!(value));
        }
        if let Some(location) = &draft.location {
            next.doc["location"] = json!(location.trim_end_matches('/'));
        }
        next.with_version(draft, now_ms)
    }

    /// The document with the properties `set` over its own and those of `unset` removed. A key of
    /// `unset` the view does not have is skipped.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_VIEW_UNSUPPORTED` for a value Iceberg refuses.
    pub fn with_properties(
        &self,
        set: &BTreeMap<String, String>,
        unset: &[String],
    ) -> Result<Self, KrishivError> {
        let mut next = self.clone();
        let properties = next.object("properties")?;
        for key in unset {
            properties.remove(key);
        }
        for (key, value) in set {
            properties.insert(key.clone(), json!(value));
        }
        next.expire()?;
        Ok(next)
    }

    fn with_version(mut self, draft: &ViewDraft, now_ms: i64) -> Result<Self, KrishivError> {
        let fields = self.schema_fields(draft)?;
        let schemas = self.array("schemas")?;
        let schema_id = if let Some(same) = schemas.iter().find(|s| same_schema(s, &fields)) {
            id_of(same, "schema-id").unwrap_or(0)
        } else {
            let id = next_id(schemas, "schema-id", 0);
            schemas.push(json!({"type": "struct", "schema-id": id, "fields": fields}));
            id
        };
        let last_logged = self
            .array("version-log")?
            .iter()
            .filter_map(|e| id_of(e, "timestamp-ms"))
            .max();
        let now = last_logged.map_or(now_ms, |last| last.max(now_ms));

        let mut version = json!({
            "version-id": 0,
            "timestamp-ms": now,
            "schema-id": schema_id,
            "summary": draft.summary,
            "default-namespace": draft.default_namespace,
            "representations": [
                {"type": "sql", "sql": draft.text.sql, "dialect": draft.text.dialect},
            ],
        });
        if let Some(catalog) = &draft.default_catalog {
            version["default-catalog"] = json!(catalog);
        }
        let versions = self.array("versions")?;
        let id = if let Some(same) = versions.iter().find(|v| same_version(v, &version)) {
            id_of(same, "version-id").unwrap_or(1)
        } else {
            let id = next_id(versions, "version-id", 1);
            version["version-id"] = json!(id);
            versions.push(version);
            id
        };
        self.set_current(id, now)?;
        self.expire()?;
        Ok(self)
    }

    /// Makes the version `id` current, with a log entry unless it already is.
    fn set_current(&mut self, id: i64, now: i64) -> Result<(), KrishivError> {
        let before = id_of(&self.doc, "current-version-id");
        if before == Some(id) {
            return Ok(());
        }
        if let Some(before) = before
            && !self
                .property(DROP_DIALECT)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            let old = self.dialects(before);
            let new = self.dialects(id);
            if !old.iter().all(|d| new.contains(d)) {
                return Err(self.unsupported(format!(
                    "Cannot replace view due to loss of view dialects ({DROP_DIALECT}=false):\n\
                     Previous dialects: [{}]\nNew dialects: [{}]",
                    joined(&old),
                    joined(&new)
                )));
            }
        }
        self.doc["current-version-id"] = json!(id);
        self.array("version-log")?
            .push(json!({"timestamp-ms": now, "version-id": id}));
        Ok(())
    }

    /// Drops the versions past the history size, never the current one, and the log up to the
    /// last entry of a dropped version.
    fn expire(&mut self) -> Result<(), KrishivError> {
        let keep = match self.property(HISTORY_SIZE) {
            None => DEFAULT_HISTORY_SIZE,
            Some(text) => text
                .parse::<i32>()
                .map_err(|_| self.unsupported(format!("For input string: \"{text}\"")))?,
        };
        if keep <= 0 {
            return Err(self.unsupported(format!("{HISTORY_SIZE} must be positive but was {keep}")));
        }
        let keep = usize::try_from(keep).unwrap_or(usize::MAX);
        let current = id_of(&self.doc, "current-version-id");
        let versions = self.array("versions")?;
        if versions.len() <= keep {
            return Ok(());
        }
        // The current version first, then the newest: the order Java writes them in.
        versions.sort_by_key(|v| {
            let id = id_of(v, "version-id");
            (id != current, std::cmp::Reverse(id))
        });
        versions.truncate(keep);
        let kept: BTreeSet<i64> = versions
            .iter()
            .filter_map(|v| id_of(v, "version-id"))
            .collect();
        let log = self.array("version-log")?;
        let dropped = log
            .iter()
            .rposition(|e| id_of(e, "version-id").is_none_or(|id| !kept.contains(&id)));
        if let Some(last) = dropped {
            log.drain(..=last);
        }
        Ok(())
    }

    /// The updates that make `base` this document, in the REST protocol's form.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a document without its parts.
    pub fn updates_since(&self, base: &Self) -> Result<Vec<Value>, KrishivError> {
        let mut updates = Vec::new();
        let (old, new) = (base.properties()?, self.properties()?);
        let set: Map<String, Value> = new
            .iter()
            .filter(|(k, v)| old.get(*k) != Some(*v))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if !set.is_empty() {
            updates.push(json!({"action": "set-properties", "updates": set}));
        }
        let removed: Vec<&String> = old.keys().filter(|k| !new.contains_key(*k)).collect();
        if !removed.is_empty() {
            updates.push(json!({"action": "remove-properties", "removals": removed}));
        }
        if self.doc["location"] != base.doc["location"] {
            updates.push(json!({"action": "set-location", "location": self.doc["location"]}));
        }
        let mut new_schema = None;
        for schema in self.added(base, "schemas", "schema-id") {
            new_schema = id_of(schema, "schema-id");
            updates.push(json!({
                "action": "add-schema",
                "schema": schema,
                "last-column-id": highest_field_id(schema),
            }));
        }
        let mut new_version = None;
        for version in self.added(base, "versions", "version-id") {
            new_version = id_of(version, "version-id");
            let mut version = version.clone();
            if new_schema.is_some() && id_of(&version, "schema-id") == new_schema {
                // -1 is the schema added last: the server numbers it.
                version["schema-id"] = json!(-1);
            }
            updates.push(json!({"action": "add-view-version", "view-version": version}));
        }
        let current = id_of(&self.doc, "current-version-id");
        if current != id_of(&base.doc, "current-version-id") {
            let id = if current == new_version {
                Some(-1)
            } else {
                current
            };
            updates.push(json!({"action": "set-current-view-version", "view-version-id": id}));
        }
        Ok(updates)
    }

    /// The body of the REST request that creates the view `name` with this document, at `location`.
    /// Without a location the request names none and the server chooses.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a document without its version or schema.
    pub fn create_request(
        &self,
        name: &str,
        location: Option<&str>,
    ) -> Result<Value, KrishivError> {
        let last = |field: &str| {
            self.doc[field]
                .as_array()
                .and_then(|a| a.last())
                .ok_or_else(|| malformed(&self.view, field))
        };
        let mut request = json!({
            "name": name,
            "schema": last("schemas")?,
            "view-version": last("versions")?,
            "properties": self.doc["properties"],
        });
        if let Some(location) = location {
            request["location"] = location.into();
        }
        Ok(request)
    }

    /// Whether this document, loaded from a server, is the view that the create request of `sent`
    /// made. Answers a create whose outcome is unknown. The server gives a view its uuid, may choose
    /// its location and may add properties and summary entries, so those are not compared; the
    /// version's time, text and defaults are, and every property and summary entry that was sent.
    #[must_use]
    pub fn created_from(&self, sent: &Self, location: Option<&str>) -> bool {
        let (Some(here), Some(there)) = (self.current_version(), sent.current_version()) else {
            return false;
        };
        [
            "timestamp-ms",
            "representations",
            "default-catalog",
            "default-namespace",
        ]
        .iter()
        .all(|field| here[*field] == there[*field])
            && holds_all(&here["summary"], &there["summary"])
            && holds_all(&self.doc["properties"], &sent.doc["properties"])
            && location.is_none_or(|l| self.doc["location"] == l)
    }

    fn current_version(&self) -> Option<&Value> {
        self.version(id_of(&self.doc, "current-version-id")?)
    }

    /// Whether this document shows the change that made `wanted`: its version current and its
    /// properties set. Answers a commit whose outcome is unknown.
    #[must_use]
    pub fn shows(&self, wanted: &Self) -> bool {
        let (Some(here), Some(there)) = (self.current_version(), wanted.current_version()) else {
            return false;
        };
        self.uuid() == wanted.uuid()
            && here["version-id"] == there["version-id"]
            && here["timestamp-ms"] == there["timestamp-ms"]
            && same_version(here, there)
            && self.doc["properties"] == wanted.doc["properties"]
            && self.doc["location"] == wanted.doc["location"]
    }

    /// Writes the document to the new metadata file `location`, one [`Self::next_location`]
    /// answered and the caller has checked. The caller then points the catalog at it.
    ///
    /// # Errors
    /// The store's.
    pub async fn write(
        &self,
        storage: &StorageRegistration,
        location: &str,
    ) -> Result<(), KrishivError> {
        self.metadata()?;
        let bytes = self.encoded(location.ends_with(GZIP_SUFFIX))?;
        let registered = storage.registered()?;
        let at = registered.paths.locate(location)?;
        let io = &registered.io;
        match io.put_if_absent(&at.store, &at.path, bytes.clone()).await? {
            PutIfAbsent::Created => {}
            PutIfAbsent::Exists => {
                return Err(InternalError {
                    message: format!(
                        "the new Iceberg metadata file {} is already there",
                        at.display
                    ),
                }
                .into());
            }
            PutIfAbsent::Unsupported => io.put_object(&at.store, &at.path, bytes).await?,
        }
        Ok(())
    }

    /// Deletes the metadata file `location` of a commit that did not land, logging (never
    /// failing) when the store refuses.
    pub async fn discard(storage: &StorageRegistration, location: &str) {
        let deleted = async {
            let registered = storage.registered()?;
            let at = registered.paths.locate(location)?;
            registered.io.delete(&at.store, &at.path).await
        };
        if let Err(e) = deleted.await {
            tracing::warn!(
                target: "krishiv::catalog",
                location,
                error = %e,
                "an Iceberg view's metadata file was not deleted"
            );
        }
    }

    /// Where the metadata file after `base` (the first without it) goes: a new name on every
    /// call. The view's own properties and location choose the folder, so check it against the
    /// catalog's location policy before writing there.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_VIEW_UNSUPPORTED` for a compression codec other than `gzip` and `none`.
    pub fn next_location(&self, base: Option<&str>) -> Result<String, KrishivError> {
        let number = match base {
            None => 0,
            // A name without a number counts as -1, as in Java.
            Some(base) => version_of(base)
                .unwrap_or(-1)
                .checked_add(1)
                .ok_or_else(|| InternalError {
                    message: format!("the metadata file {base} is at the highest version number"),
                })?,
        };
        let gzip = match self.property(COMPRESSION) {
            None => true,
            Some(codec) if codec.eq_ignore_ascii_case("gzip") => true,
            Some(codec) if codec.eq_ignore_ascii_case("none") => false,
            Some(codec) => {
                return Err(self.unsupported(format!("{COMPRESSION} '{codec}'")));
            }
        };
        let folder = match self.property(METADATA_PATH) {
            Some(path) => path.trim_end_matches('/').to_owned(),
            None => format!(
                "{}/metadata",
                self.doc["location"].as_str().unwrap_or_default()
            ),
        };
        let suffix = if gzip { GZIP_SUFFIX } else { ".metadata.json" };
        let uuid = random_uuid();
        Ok(format!("{folder}/{number:05}-{uuid}{suffix}"))
    }

    fn encoded(&self, gzip: bool) -> Result<Bytes, KrishivError> {
        let failed = |e: &dyn fmt::Display| InternalError {
            message: format!("Iceberg view metadata that does not serialize: {e}"),
        };
        let json = serde_json::to_vec(&self.doc).map_err(|e| failed(&e))?;
        if !gzip {
            return Ok(Bytes::from(json));
        }
        let mut out = GzEncoder::new(Vec::new(), Compression::default());
        out.write_all(&json).map_err(|e| failed(&e))?;
        Ok(Bytes::from(out.finish().map_err(|e| failed(&e))?))
    }

    /// The fields of the draft's columns, numbered as Java's `TypeUtil.assignFreshIds`: the
    /// columns first, then the children of each in turn.
    fn schema_fields(&self, draft: &ViewDraft) -> Result<Vec<Value>, KrishivError> {
        let mut ids = i64::try_from(draft.columns.len()).unwrap_or(i64::MAX);
        (0_i64..)
            .zip(&draft.columns)
            .map(|(id, column)| {
                let mut field = json!({
                    "id": id,
                    "name": column.name,
                    "required": !column.nullable,
                    "type": self.iceberg_type(&column.data_type, &mut ids)?,
                });
                if let Some(comment) = draft.column_comments.get(&column.name) {
                    field["doc"] = json!(comment);
                }
                Ok(field)
            })
            .collect()
    }

    fn iceberg_type(&self, t: &DataType, ids: &mut i64) -> Result<Value, KrishivError> {
        let fresh = |ids: &mut i64| {
            let id = *ids;
            *ids = ids.saturating_add(1);
            id
        };
        Ok(match t {
            DataType::Boolean => json!("boolean"),
            DataType::Byte | DataType::Short | DataType::Integer => json!("int"),
            DataType::Long => json!("long"),
            DataType::Float => json!("float"),
            DataType::Double => json!("double"),
            DataType::Decimal(d) => json!(format!("decimal({}, {})", d.precision(), d.scale())),
            DataType::Date => json!("date"),
            DataType::Timestamp => json!("timestamptz"),
            DataType::TimestampNtz => json!("timestamp"),
            DataType::String => json!("string"),
            DataType::Binary => json!("binary"),
            DataType::Struct(s) => {
                let types = s
                    .fields()
                    .iter()
                    .map(|f| self.iceberg_type(f.data_type(), ids))
                    .collect::<Result<Vec<_>, _>>()?;
                let fields: Vec<Value> = s
                    .fields()
                    .iter()
                    .zip(types)
                    .map(|(f, ty)| {
                        let mut field = json!({
                            "id": fresh(ids),
                            "name": f.name(),
                            "required": !f.nullable(),
                            "type": ty,
                        });
                        if let Some(comment) = f.metadata().comment() {
                            field["doc"] = json!(comment);
                        }
                        field
                    })
                    .collect();
                json!({"type": "struct", "fields": fields})
            }
            DataType::Array(a) => {
                let element = self.iceberg_type(a.element_type(), ids)?;
                json!({
                    "type": "list",
                    "element-id": fresh(ids),
                    "element": element,
                    "element-required": !a.contains_null(),
                })
            }
            DataType::Map(m) => {
                let key = self.iceberg_type(m.key_type(), ids)?;
                let value = self.iceberg_type(m.value_type(), ids)?;
                let key_id = fresh(ids);
                json!({
                    "type": "map",
                    "key-id": key_id,
                    "key": key,
                    "value-id": fresh(ids),
                    "value": value,
                    "value-required": !m.value_contains_null(),
                })
            }
            other => {
                return Err(self.unsupported(format!(
                    "Cannot convert unknown type to Iceberg: {}",
                    other.sql()
                )));
            }
        })
    }

    fn property(&self, key: &str) -> Option<&str> {
        self.doc["properties"].get(key)?.as_str()
    }

    fn properties(&self) -> Result<&Map<String, Value>, KrishivError> {
        match &self.doc["properties"] {
            // The member is optional; a catalog may leave it out.
            Value::Null => Ok(&NO_PROPERTIES),
            other => other
                .as_object()
                .ok_or_else(|| malformed(&self.view, "properties")),
        }
    }

    fn version(&self, id: i64) -> Option<&Value> {
        let versions = self.doc["versions"].as_array()?;
        versions.iter().find(|v| id_of(v, "version-id") == Some(id))
    }

    /// The dialects the version `id` has a text in, as Java compares them (lower case).
    fn dialects(&self, id: i64) -> BTreeSet<String> {
        let texts = self
            .version(id)
            .and_then(|v| v["representations"].as_array());
        texts
            .into_iter()
            .flatten()
            .filter_map(|r| r["dialect"].as_str())
            .map(str::to_lowercase)
            .collect()
    }

    /// The entries of `list` that `base` does not have, by `id`, oldest first.
    fn added<'a>(&'a self, base: &Self, list: &str, id: &str) -> Vec<&'a Value> {
        let ids = |d: &'a Value| d[list].as_array().map_or(&[][..], Vec::as_slice);
        let old: BTreeSet<i64> = base.doc[list]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|e| id_of(e, id))
            .collect();
        let mut new: Vec<&Value> = ids(&self.doc)
            .iter()
            .filter(|e| id_of(e, id).is_some_and(|i| !old.contains(&i)))
            .collect();
        new.sort_by_key(|e| id_of(e, id));
        new
    }

    /// The object `field` of the document; the spec lets a writer leave the properties out.
    fn object(&mut self, field: &str) -> Result<&mut Map<String, Value>, KrishivError> {
        if self.doc[field].is_null() {
            self.doc[field] = json!({});
        }
        let view = &self.view;
        self.doc[field]
            .as_object_mut()
            .ok_or_else(|| malformed(view, field))
    }

    fn array(&mut self, field: &str) -> Result<&mut Vec<Value>, KrishivError> {
        let view = &self.view;
        self.doc[field]
            .as_array_mut()
            .ok_or_else(|| malformed(view, field))
    }

    fn unsupported(&self, message: String) -> KrishivError {
        KrishivIcebergViewUnsupported {
            view: self.view.clone(),
            message,
        }
        .into()
    }
}

fn malformed(view: &str, field: &str) -> KrishivError {
    InternalError {
        message: format!("the metadata of the Iceberg view {view} has no `{field}`"),
    }
    .into()
}

/// The name of a view in messages: `catalog.namespace.view`.
fn display_name(ident: &TableIdent) -> String {
    let mut parts = vec![ident.catalog.clone()];
    parts.extend(ident.namespace.iter().cloned());
    parts.push(ident.name.clone());
    parts.join(".")
}

fn joined(dialects: &BTreeSet<String>) -> String {
    let names: Vec<&str> = dialects.iter().map(String::as_str).collect();
    names.join(", ")
}

fn id_of(entry: &Value, field: &str) -> Option<i64> {
    entry.get(field)?.as_i64()
}

fn next_id(entries: &[Value], field: &str, first: i64) -> i64 {
    let highest = entries.iter().filter_map(|e| id_of(e, field)).max();
    highest.map_or(first, |id| id.saturating_add(1))
}

/// Whether `schema` has exactly `fields` and no identifier fields.
fn same_schema(schema: &Value, fields: &[Value]) -> bool {
    schema["fields"].as_array().is_some_and(|f| f == fields)
        && schema["identifier-field-ids"]
            .as_array()
            .is_none_or(Vec::is_empty)
}

/// Whether two versions differ in nothing but their id and time (Java's `sameViewVersion`).
fn same_version(a: &Value, b: &Value) -> bool {
    [
        "summary",
        "representations",
        "default-catalog",
        "default-namespace",
        "schema-id",
    ]
    .iter()
    .all(|field| a[*field] == b[*field])
}

/// Whether the object `outer` holds every entry of the object `inner`.
fn holds_all(outer: &Value, inner: &Value) -> bool {
    inner
        .as_object()
        .is_none_or(|entries| entries.iter().all(|(k, v)| outer.get(k) == Some(v)))
}

/// The highest field id in a schema or type.
fn highest_field_id(node: &Value) -> i64 {
    let own = ["id", "element-id", "key-id", "value-id"]
        .iter()
        .filter_map(|k| id_of(node, k))
        .max();
    let nested = ["type", "element", "key", "value"]
        .iter()
        .filter_map(|k| node.get(*k))
        .chain(node["fields"].as_array().into_iter().flatten())
        .filter(|n| n.is_object())
        .map(highest_field_id)
        .max();
    own.max(nested).unwrap_or(0)
}

#[cfg(test)]
#[path = "view_write_tests.rs"]
mod tests;
