// SPDX-License-Identifier: Apache-2.0
//! The Delta REST API calls of a Unity Catalog managed Delta table (v0.7.0 `delta.yaml`; design `0.4-unity.md` §6):
//! load a table with its unpublished commits, allocate a staging table and its credentials, register the table written
//! there, send a commit and report the backfill.
//!
//! These are the calls only. Which commits make a snapshot, when a commit is sent again and when a staged file may be
//! deleted are decisions of the commit store; [`UcCommitAnswer`] tells it apart every case that needs its own. A file
//! name the server sends is refused unless it is a bare name, so it can never leave `_staged_commits/`. Locations are
//! returned as sent: the caller puts them through the location policy.

use serde_json::{Map, json};

use super::*;

/// The Delta API's codes for "there is no such table".
const ABSENT: [&str; 2] = ["NoSuchTableException", "NoSuchSchemaException"];

/// A Delta protocol: the versions and the named features.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UcProtocol {
    /// `min-reader-version`.
    pub min_reader_version: i32,
    /// `min-writer-version`.
    pub min_writer_version: i32,
    /// `reader-features`, as sent.
    pub reader_features: Vec<String>,
    /// `writer-features`, as sent.
    pub writer_features: Vec<String>,
}

/// One commit of a managed table that lives in `_delta_log/_staged_commits/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UcCommit {
    /// The table version.
    pub version: i64,
    /// The in-commit timestamp, epoch milliseconds.
    pub timestamp_ms: i64,
    /// The bare file name under `_delta_log/_staged_commits/`.
    pub file_name: String,
    /// The file's size in bytes.
    pub file_size: i64,
    /// The file's modification time, epoch milliseconds.
    pub file_modified_ms: i64,
}

/// A table as the Delta API loads it.
#[derive(Debug, Clone)]
pub struct UcManagedTable {
    /// `table-type`: `MANAGED` or `EXTERNAL`.
    pub table_type: String,
    /// `table-uuid`, which every commit asserts.
    pub table_id: String,
    /// The storage location, not yet checked against a policy.
    pub location: String,
    /// The schema in Delta's JSON form (`{"type":"struct","fields":[..]}`).
    pub columns: Value,
    /// The partition columns, by logical name.
    pub partition_columns: Vec<String>,
    /// The table properties, with keys the server derives (`delta.feature.*` and others): never write them back.
    pub properties: BTreeMap<String, String>,
    /// The unpublished commits, oldest first, no version twice. Gaps are not checked here.
    pub commits: Vec<UcCommit>,
    /// `latest-table-version`: the version a snapshot is pinned at.
    pub latest_version: Option<i64>,
}

/// What the server allocated for a managed table about to be created.
#[derive(Debug)]
pub struct UcStagingTable {
    /// The id the table will have.
    pub table_id: String,
    /// Where version 0 is written, not yet checked against a policy.
    pub location: String,
    /// The credentials of the location, for reading and writing.
    pub credentials: UcTemporaryCredentials,
    /// The least protocol version 0 must have.
    pub required_protocol: UcProtocol,
    /// Properties version 0 must set; `None` leaves the value to the client.
    pub required_properties: BTreeMap<String, Option<String>>,
    /// Reader features the server suggests.
    pub suggested_reader_features: Vec<String>,
    /// Writer features the server suggests.
    pub suggested_writer_features: Vec<String>,
    /// Properties the server suggests; `None` asks the client for a value.
    pub suggested_properties: BTreeMap<String, Option<String>>,
}

/// A managed table to register, its version 0 already written at a staging location.
#[derive(Debug, Clone)]
pub struct UcNewManagedTable {
    /// The schema.
    pub schema: String,
    /// The table name, the one its staging table was made for.
    pub name: String,
    /// The staging table's location, exactly as the server sent it.
    pub location: String,
    /// The table comment.
    pub comment: Option<String>,
    /// The schema in Delta's JSON form.
    pub columns: Value,
    /// The partition columns.
    pub partition_columns: Vec<String>,
    /// Version 0's protocol.
    pub protocol: UcProtocol,
    /// Version 0's `metaData.configuration`.
    pub properties: BTreeMap<String, String>,
    /// Version 0's in-commit timestamp, epoch milliseconds.
    pub timestamp_ms: i64,
}

/// What the server made of an `add-commit`.
#[derive(Debug)]
pub enum UcCommitAnswer {
    /// The version is this commit's (also the answer to the same commit sent twice).
    Accepted,
    /// Another commit has the version.
    VersionExists,
    /// Too many commits are unpublished: publish them, then send this commit again.
    BackfillFirst(KrishivError),
    /// The server asks for fewer requests: wait, then send this commit again.
    Throttled(KrishivError),
    /// The commit may or may not have landed. Its staged file must stay; only the same commit may be sent again.
    Unknown(KrishivError),
    /// The commit did not land by this request.
    Refused(KrishivError),
}

impl UnityClient {
    /// `GET delta/v1/catalogs/{c}/schemas/{s}/tables/{t}`: the table and its unpublished commits, or `None` when the
    /// server has no such table or schema.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_FAILURE` (a name that would reshape the URL, before any request, and a table that is not
    /// Delta included), `KRISHIV_CATALOG_LIMIT_EXCEEDED` or `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.
    pub fn load_managed_table_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<Option<UcManagedTable>, KrishivError> {
        let run = || -> Result<Option<UcManagedTable>, UnityError> {
            let url = self.url(&self.delta_table(schema, table)?, &[])?;
            let deadline = Instant::now() + self.config.limits.request_timeout;
            match self.get_json(caller, &url, deadline) {
                Ok(answer) => loaded(&answer, &self.config.limits).map(Some),
                Err(UnityError::Status {
                    status: 404,
                    code: Some(code),
                    ..
                }) if ABSENT.contains(&code.as_str()) => Ok(None),
                Err(e) => Err(e),
            }
        };
        run().map_err(|e| self.fail(e, &self.table_relation(schema, table)))
    }

    /// `POST delta/v1/catalogs/{c}/schemas/{s}/staging-tables`: an id, a location and credentials for a managed table
    /// to be created as `table`. Nothing is visible in the catalog until [`Self::create_managed_table_as`].
    ///
    /// # Errors
    /// As [`Self::rename_table_as`].
    pub fn create_staging_table_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
    ) -> Result<UcStagingTable, UcWriteError> {
        let run = || -> Result<UcStagingTable, WriteFailure> {
            if !is_name(schema) || !is_name(table) {
                return Err(protocol("an unusable table name").into());
            }
            let catalog = self.config.catalog.as_str();
            let segments = [
                "delta",
                "v1",
                "catalogs",
                catalog,
                "schemas",
                schema,
                "staging-tables",
            ];
            let answer =
                self.write_answer(caller, &segments, &[], Some(&json!({"name": table})))?;
            staging(answer).map_err(|error| WriteFailure { error, sent: true })
        };
        run().map_err(|e| self.write_failure(e, &self.table_relation(schema, table), "TABLE"))
    }

    /// `GET delta/v1/staging-tables/{id}/credentials`: fresh read and write credentials of a staging table, for a
    /// first write that outlives the ones it came with.
    ///
    /// # Errors
    /// As [`Self::load_managed_table_as`].
    pub fn staging_table_credentials_as(
        &self,
        caller: &RestCaller,
        table_id: &str,
        relation: &str,
    ) -> Result<UcTemporaryCredentials, KrishivError> {
        let run = || -> Result<UcTemporaryCredentials, UnityError> {
            if !is_id(table_id) {
                return Err(protocol("a table id that cannot be sent"));
            }
            let segments = ["delta", "v1", "staging-tables", table_id, "credentials"];
            let url = self.url(&segments, &[])?;
            let deadline = Instant::now() + self.config.limits.request_timeout;
            let answer = self.get_json(caller, &url, deadline)?;
            credentials::parse_delta(answer, UcOperation::ReadWrite)
        };
        run().map_err(|e| self.fail(e, relation))
    }

    /// `POST delta/v1/catalogs/{c}/schemas/{s}/tables`: makes the table whose version 0 is at `table.location` visible
    /// as a managed table. After [`UcWriteError::Unclear`] the files must stay: the table may exist.
    ///
    /// # Errors
    /// As [`Self::rename_table_as`].
    pub fn create_managed_table_as(
        &self,
        caller: &RestCaller,
        table: &UcNewManagedTable,
    ) -> Result<UcManagedTable, UcWriteError> {
        let run = || -> Result<UcManagedTable, WriteFailure> {
            if !is_name(&table.schema) || !is_name(&table.name) {
                return Err(protocol("an unusable table name").into());
            }
            let catalog = self.config.catalog.as_str();
            let schema = table.schema.as_str();
            let segments = [
                "delta", "v1", "catalogs", catalog, "schemas", schema, "tables",
            ];
            let mut body = json!({
                "name": table.name,
                "location": table.location,
                "table-type": "MANAGED",
                "columns": table.columns,
                "partition-columns": table.partition_columns,
                "protocol": protocol_json(&table.protocol),
                "properties": table.properties,
                "last-commit-timestamp-ms": table.timestamp_ms,
            });
            if let (Some(comment), Some(body)) = (&table.comment, body.as_object_mut()) {
                body.insert("comment".into(), json!(comment));
            }
            let answer = self.write_answer(caller, &segments, &[], Some(&body))?;
            loaded(&answer, &self.config.limits).map_err(|error| WriteFailure { error, sent: true })
        };
        run().map_err(|e| {
            self.write_failure(e, &self.table_relation(&table.schema, &table.name), "TABLE")
        })
    }

    /// `POST delta/v1/catalogs/{c}/schemas/{s}/tables/{t}` with `add-commit`: asks for `commit.version`, its file already
    /// in `_staged_commits/`, on condition that the table is still `table_id`. `published` is the newest version whose
    /// `<v>.json` is known to be in the log, reported with it. The request is sent once.
    pub fn add_commit_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
        table_id: &str,
        commit: &UcCommit,
        published: Option<i64>,
    ) -> UcCommitAnswer {
        if !is_file_name(&commit.file_name) {
            let e = protocol("a commit file name that cannot be sent");
            return UcCommitAnswer::Refused(self.fail(e, &self.table_relation(schema, table)));
        }
        let mut updates = vec![json!({"action": "add-commit", "commit": {
            "version": commit.version,
            "timestamp": commit.timestamp_ms,
            "file-name": commit.file_name,
            "file-size": commit.file_size,
            "file-modification-timestamp": commit.file_modified_ms,
        }})];
        updates.extend(published.map(backfilled));
        match self.update(caller, schema, table, table_id, updates) {
            Ok(()) => UcCommitAnswer::Accepted,
            Err(failure) => self.commit_answer(failure, &self.table_relation(schema, table)),
        }
    }

    /// The same call with `set-latest-backfilled-version` alone: every version up to `published` is in the log as
    /// `<v>.json`, so the server may forget their staged commits.
    ///
    /// # Errors
    /// As [`Self::rename_table_as`]. The commits stay valid either way; a later call reports the version again.
    pub fn set_backfilled_version_as(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
        table_id: &str,
        published: i64,
    ) -> Result<(), UcWriteError> {
        self.update(caller, schema, table, table_id, vec![backfilled(published)])
            .map_err(|e| self.write_failure(e, &self.table_relation(schema, table), "TABLE"))
    }

    fn update(
        &self,
        caller: &RestCaller,
        schema: &str,
        table: &str,
        table_id: &str,
        updates: Vec<Value>,
    ) -> Result<(), WriteFailure> {
        if !is_id(table_id) {
            return Err(protocol("a table id that cannot be sent").into());
        }
        let segments = self.delta_table(schema, table)?;
        let body = json!({
            "requirements": [{"type": "assert-table-uuid", "uuid": table_id}],
            "updates": updates,
        });
        self.write(caller, &segments, &[], Some(&body))
    }

    /// Design §6.2's table of commit answers. A 501 is a refusal: the server does not have the call.
    fn commit_answer(&self, failure: WriteFailure, relation: &str) -> UcCommitAnswer {
        let WriteFailure { error: e, sent } = failure;
        let unknown = match &e {
            UnityError::Status { status, code, .. } => match (*status, code.as_deref()) {
                (409, Some("CommitVersionConflictException")) => {
                    return UcCommitAnswer::VersionExists;
                }
                (429, Some("ResourceExhaustedException")) => {
                    return UcCommitAnswer::BackfillFirst(self.fail(e, relation));
                }
                (429, _) => return UcCommitAnswer::Throttled(self.fail(e, relation)),
                (status, _) => status == 408 || (status >= 500 && status != 501),
            },
            UnityError::Timeout
            | UnityError::Protocol(_)
            | UnityError::Transport(_)
            | UnityError::Limit(_) => true,
            _ => false,
        };
        let e = self.fail(e, relation);
        if sent && unknown {
            UcCommitAnswer::Unknown(e)
        } else {
            UcCommitAnswer::Refused(e)
        }
    }

    fn delta_table<'a>(
        &'a self,
        schema: &'a str,
        table: &'a str,
    ) -> Result<[&'a str; 8], UnityError> {
        if !is_name(schema) || !is_name(table) {
            return Err(protocol("a table name that cannot be sent"));
        }
        let catalog = self.config.catalog.as_str();
        Ok([
            "delta", "v1", "catalogs", catalog, "schemas", schema, "tables", table,
        ])
    }

    fn table_relation(&self, schema: &str, table: &str) -> String {
        format!("{}.{}", self.schema_relation(schema), quoted(table))
    }
}

fn backfilled(version: i64) -> Value {
    json!({"action": "set-latest-backfilled-version", "latest-published-version": version})
}

fn protocol_json(p: &UcProtocol) -> Value {
    let mut out = Map::new();
    out.insert("min-reader-version".into(), json!(p.min_reader_version));
    out.insert("min-writer-version".into(), json!(p.min_writer_version));
    // Feature lists belong to reader version 3 and writer version 7 only.
    if p.min_reader_version >= 3 {
        out.insert("reader-features".into(), json!(p.reader_features));
    }
    if p.min_writer_version >= 7 {
        out.insert("writer-features".into(), json!(p.writer_features));
    }
    Value::Object(out)
}

/// An id that is safe as one URL segment.
fn is_id(id: &str) -> bool {
    credentials::is_table_id(id) && is_name(id)
}

/// A bare file name: no separator, no control character, not `.` or `..`.
fn is_file_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..")
        && name.len() <= 1024
        && !name
            .chars()
            .any(|c| matches!(c, '/' | '\\') || c.is_control())
}

/// A `DeltaLoadTableResponse`.
fn loaded(answer: &Value, limits: &UnityLimits) -> Result<UcManagedTable, UnityError> {
    let meta = answer
        .get("metadata")
        .filter(|m| m.is_object())
        .ok_or_else(|| protocol("a table without metadata"))?;
    let columns = meta
        .get("columns")
        .ok_or_else(|| protocol("a table without columns"))?;
    let fields = columns
        .get("fields")
        .and_then(Value::as_array)
        .ok_or_else(|| protocol("columns that are not a struct"))?;
    if fields.len() > limits.max_columns {
        return Err(UnityError::Limit(UnityLimit::Columns));
    }
    let mut commits = match answer.get("commits") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(a)) => a.iter().map(commit).collect::<Result<Vec<_>, _>>()?,
        Some(_) => return Err(protocol("commits that are not a list")),
    };
    commits.sort_by_key(|c| c.version);
    if commits
        .windows(2)
        .any(|w| matches!(w, [a, b] if a.version == b.version))
    {
        return Err(protocol("two commits of one version"));
    }
    let latest_version = match answer.get("latest-table-version") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .filter(|v| *v >= 0)
                .ok_or_else(|| protocol("an unusable latest-table-version"))?,
        ),
    };
    let mut properties = BTreeMap::new();
    for (key, value) in nullable_strings(meta, "properties")? {
        let value = value.ok_or_else(|| protocol("a table property that is not a string"))?;
        properties.insert(key, value);
    }
    Ok(UcManagedTable {
        table_type: text(meta, "table-type")?,
        table_id: table_id(meta, "table-uuid")?,
        location: text(meta, "location")?,
        columns: columns.clone(),
        partition_columns: strings(meta, "partition-columns")?,
        properties,
        commits,
        latest_version,
    })
}

fn commit(v: &Value) -> Result<UcCommit, UnityError> {
    let file_name = text(v, "file-name")?;
    if !is_file_name(&file_name) {
        return Err(protocol("a commit file name that is not a bare name"));
    }
    Ok(UcCommit {
        version: count(v, "version")?,
        timestamp_ms: count(v, "timestamp")?,
        file_name,
        file_size: count(v, "file-size")?,
        file_modified_ms: count(v, "file-modification-timestamp")?,
    })
}

/// A `DeltaStagingTableResponse`. The credentials parser consumes the answer on every path, so its secrets are wiped
/// also when another field is unusable.
fn staging(answer: Value) -> Result<UcStagingTable, UnityError> {
    let parts = StagingParts::of(&answer);
    let credentials = credentials::parse_delta(answer, UcOperation::ReadWrite);
    let (parts, credentials) = (parts?, credentials?);
    Ok(UcStagingTable {
        table_id: parts.table_id,
        location: parts.location,
        credentials,
        required_protocol: parts.required_protocol,
        required_properties: parts.required_properties,
        suggested_reader_features: parts.suggested_reader_features,
        suggested_writer_features: parts.suggested_writer_features,
        suggested_properties: parts.suggested_properties,
    })
}

/// A staging answer without its credentials.
struct StagingParts {
    table_id: String,
    location: String,
    required_protocol: UcProtocol,
    required_properties: BTreeMap<String, Option<String>>,
    suggested_reader_features: Vec<String>,
    suggested_writer_features: Vec<String>,
    suggested_properties: BTreeMap<String, Option<String>>,
}

impl StagingParts {
    fn of(v: &Value) -> Result<Self, UnityError> {
        if text(v, "table-type")? != "MANAGED" {
            return Err(protocol("a staging table that is not managed"));
        }
        let required = v
            .get("required-protocol")
            .ok_or_else(|| protocol("a staging table without a required protocol"))?;
        if !v.get("required-properties").is_some_and(Value::is_object) {
            return Err(protocol("a staging table without required properties"));
        }
        let suggested = v.get("suggested-protocol").unwrap_or(&Value::Null);
        Ok(Self {
            table_id: table_id(v, "table-id")?,
            location: text(v, "location")?,
            required_protocol: UcProtocol {
                min_reader_version: version(required, "min-reader-version")?,
                min_writer_version: version(required, "min-writer-version")?,
                reader_features: strings(required, "reader-features")?,
                writer_features: strings(required, "writer-features")?,
            },
            required_properties: nullable_strings(v, "required-properties")?,
            suggested_reader_features: strings(suggested, "reader-features")?,
            suggested_writer_features: strings(suggested, "writer-features")?,
            suggested_properties: nullable_strings(v, "suggested-properties")?,
        })
    }
}

fn unusable(key: &str) -> UnityError {
    protocol(&format!("a missing or unusable {key}"))
}

/// The non-empty string `key`.
fn text(v: &Value, key: &str) -> Result<String, UnityError> {
    match v.get(key).and_then(Value::as_str) {
        Some(s) if !s.is_empty() => Ok(s.to_owned()),
        _ => Err(unusable(key)),
    }
}

fn table_id(v: &Value, key: &str) -> Result<String, UnityError> {
    text(v, key).and_then(|id| {
        if is_id(&id) {
            Ok(id)
        } else {
            Err(unusable(key))
        }
    })
}

/// The non-negative integer `key`.
fn count(v: &Value, key: &str) -> Result<i64, UnityError> {
    v.get(key)
        .and_then(Value::as_i64)
        .filter(|n| *n >= 0)
        .ok_or_else(|| unusable(key))
}

fn version(v: &Value, key: &str) -> Result<i32, UnityError> {
    count(v, key).and_then(|n| i32::try_from(n).map_err(|_| unusable(key)))
}

/// The list of strings `key`; absent or null is empty.
fn strings(v: &Value, key: &str) -> Result<Vec<String>, UnityError> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(a)) => a
            .iter()
            .map(|s| s.as_str().map(str::to_owned).ok_or_else(|| unusable(key)))
            .collect(),
        Some(_) => Err(unusable(key)),
    }
}

/// The object `key` of strings and nulls; absent or null is empty.
fn nullable_strings(v: &Value, key: &str) -> Result<BTreeMap<String, Option<String>>, UnityError> {
    match v.get(key) {
        None | Some(Value::Null) => Ok(BTreeMap::new()),
        Some(Value::Object(o)) => o
            .iter()
            .map(|(k, v)| match v {
                Value::String(s) => Ok((k.clone(), Some(s.clone()))),
                Value::Null => Ok((k.clone(), None)),
                _ => Err(unusable(key)),
            })
            .collect(),
        Some(_) => Err(unusable(key)),
    }
}
