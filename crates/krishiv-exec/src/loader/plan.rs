// SPDX-License-Identifier: Apache-2.0
//! The loader plan and its file.
//!
//! The file is one header line and a JSON document:
//!
//! ```text
//! krishiv-loader-plan <format version> sha256:<checksum>
//! {"files": [...], "order": {...}, "query": "<hex>", ...}
//! ```
//!
//! The checksum covers the format version and the document. It finds damage;
//! it does not protect against someone who edits the file and computes it
//! again. So a plan file is **untrusted input**: every number and path is
//! checked here, and the caller analyses the query as the current user and
//! compares the files with the ones that query reads ([`super::bind_units`]).
//!
//! The query is opaque here: the bytes of the relation as its encoder in
//! `krishiv-python` wrote them. Nothing of the file runs or is resolved when
//! it is read.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    KrishivError, KrishivMlLoaderInvalidPlanFile, KrishivMlLoaderPlanOutdated,
};
use krishiv_io::{StoreId, VersionToken};
use object_store::path::Path;
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256};

use super::units::{file_key, same_version};
use super::{EpochEnd, LoaderUnit, ORDER_VERSION, OrderSettings, UnitKind, UnitSize};
use crate::error::Result;
use crate::physical::SplitFileRef;

/// Version of the plan file.
pub const PLAN_FORMAT_VERSION: u32 = 1;

const MAGIC: &str = "krishiv-loader-plan";
const ROW_GROUP: &str = "parquet_row_group";

/// A digest of what a query reads, and the version of the summary under it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadHash {
    /// Version of the summary's layout.
    pub version: u32,
    /// The digest, in hex.
    pub hash: String,
}

/// Everything a rank needs to produce its batches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoaderPlan {
    /// The table as the user named it.
    pub table: String,
    /// The table's version; `None` for plain files, which have none.
    pub table_version: Option<String>,
    /// The units in plan order, counted.
    pub units: Arc<[LoaderUnit]>,
    /// The unresolved query, encoded.
    pub query: Vec<u8>,
    /// The output schema, as Spark's schema JSON.
    pub schema: String,
    /// The output columns handed out as Arrow arrays instead of tensors. They
    /// change neither the rows nor their order, so no hash covers them.
    pub keep_arrow: Vec<String>,
    /// The order settings; the order version is [`ORDER_VERSION`].
    pub order: OrderSettings,
    /// The engine settings the query was analysed with, and those its units'
    /// sizes were calculated with (`krishiv.io.*`).
    pub settings: BTreeMap<String, String>,
    /// Ties a state to this plan ([`plan_hash`]). Computed when the plan is
    /// made, and never again.
    pub plan_hash: String,
    /// What the query read when the plan was made.
    pub read_hash: ReadHash,
}

/// The hash that ties a [`super::LoaderState`] to a plan: over the units with
/// their row counts, the order settings, the engine settings the query was
/// analysed with and the canonical encoding of the unresolved query.
///
/// Byte estimates and the `krishiv.io.*` settings they were calculated with are
/// left out: they do not move a row.
#[must_use]
pub fn plan_hash(
    units: &[LoaderUnit],
    order: &OrderSettings,
    settings: &BTreeMap<String, String>,
    query_encoding: &[u8],
) -> String {
    let mut hash = Fields(Sha256::new());
    hash.text("krishiv loader plan 1");
    hash.number(units.len() as u64);
    for unit in units {
        hash.text(match unit.kind {
            UnitKind::ParquetRowGroup => ROW_GROUP,
        });
        hash.text(&unit.file.store.to_string());
        hash.text(unit.file.path.as_ref());
        hash.number(unit.file.size);
        match &unit.file.version {
            VersionToken::ETag(tag) => {
                hash.text("etag");
                hash.text(tag);
            }
            VersionToken::Modified(micros) => {
                hash.text("modified");
                hash.0.update(micros.to_le_bytes());
            }
            VersionToken::Immutable => hash.text("immutable"),
        }
        hash.number(u64::from(unit.group));
        hash.number(unit.group_rows);
        hash.number(unit.size.rows);
    }
    hash.number(u64::from(ORDER_VERSION));
    hash.number(order.global_batch);
    hash.number(u64::from(order.lanes));
    hash.number(u64::from(order.window_units));
    hash.number(order.seed);
    hash.number(u64::from(order.shuffle));
    hash.text(epoch_end_name(order.epoch_end));
    let settings = row_settings(settings);
    hash.number(settings.len() as u64);
    for (name, value) in settings {
        hash.text(name);
        hash.text(value);
    }
    hash.bytes(query_encoding);
    hex(&hash.0.finalize())
}

/// The settings that can change a row. Those under `krishiv.io.` decide only how
/// files are read.
fn row_settings(settings: &BTreeMap<String, String>) -> Vec<(&String, &String)> {
    let moves_a_row = |(name, _): &(&String, &String)| !name.starts_with("krishiv.io.");
    settings.iter().filter(moves_a_row).collect()
}

/// Hashes fields so that no two lists of fields give the same input: each
/// with its length first.
pub(super) struct Fields(pub(super) Sha256);

impl Fields {
    pub(super) fn bytes(&mut self, bytes: &[u8]) {
        self.number(bytes.len() as u64);
        self.0.update(bytes);
    }

    pub(super) fn text(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }

    pub(super) fn number(&mut self, number: u64) {
        self.0.update(number.to_le_bytes());
    }
}

impl LoaderPlan {
    /// Takes over the hash of `old`, so that its states work with this plan,
    /// if both plans give the same rows in the same order. The encodings are
    /// those of both queries by the running release: an engine upgrade that
    /// changed the encoding does not count as another query.
    ///
    /// Returns the parts that differ; empty when the hash was taken.
    pub fn take_hash(
        &mut self,
        old: &Self,
        old_encoding: &[u8],
        encoding: &[u8],
    ) -> Vec<&'static str> {
        let mut differs = Vec::new();
        if old_encoding != encoding {
            differs.push("the query");
        }
        if !same_units(&old.units, &self.units) {
            differs.push("the row groups");
        }
        if old.order != self.order {
            differs.push("the order settings");
        }
        if row_settings(&old.settings) != row_settings(&self.settings) {
            differs.push("the engine settings");
        }
        if differs.is_empty() {
            self.plan_hash.clone_from(&old.plan_hash);
        }
        differs
    }

    /// Compares what the query reads now, for this user, with what it read
    /// when the plan was made. `now` has one hash per summary version this
    /// release computes.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.PLAN_OUTDATED` naming what differs.
    pub fn check_current(
        &self,
        now: &[ReadHash],
        settings: &BTreeMap<String, String>,
    ) -> Result<()> {
        let outdated = |reason: String| Err(KrishivMlLoaderPlanOutdated { reason }.into());
        let names = self.settings.keys().chain(settings.keys());
        for name in names {
            let (then, today) = (self.settings.get(name), settings.get(name));
            if then != today {
                let show =
                    |v: Option<&String>| v.map_or("not set".to_owned(), |v| format!("`{v}`"));
                return outdated(format!(
                    "the setting {name} was {} and is now {}",
                    show(then),
                    show(today)
                ));
            }
        }
        match now.iter().find(|h| h.version == self.read_hash.version) {
            Some(hash) if hash.hash == self.read_hash.hash => Ok(()),
            Some(_) => outdated(
                "the query reads other columns, types, functions or rows than when the plan was made"
                    .to_owned(),
            ),
            None => outdated(format!(
                "its read summary has version {}, which this release does not compute",
                self.read_hash.version
            )),
        }
    }

    /// The plan file's bytes.
    #[must_use]
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut files: Vec<Value> = Vec::new();
        for units in self.units.chunk_by(|a, b| a.file == b.file) {
            let file = &units[0].file;
            let groups: Vec<Value> = units
                .iter()
                .map(|u| {
                    json!([
                        u.group,
                        u.bytes.start,
                        u.bytes.end,
                        u.group_rows,
                        u.size.rows,
                        u.size.bytes,
                        u.size.decoded_bytes
                    ])
                })
                .collect();
            files.push(json!({
                "kind": match units[0].kind { UnitKind::ParquetRowGroup => ROW_GROUP },
                // The location: a store's key also holds what it was opened
                // with, credentials included.
                "store": file.store.to_string(),
                "path": file.path.as_ref(),
                "size": file.size,
                "version": match &file.version {
                    VersionToken::ETag(tag) => json!({"etag": tag.as_ref()}),
                    VersionToken::Modified(micros) => json!({"modified": micros}),
                    VersionToken::Immutable => json!("immutable"),
                },
                "modified": file.modified_micros,
                "deletes": null,
                "groups": groups,
            }));
        }
        let body = json!({
            "table": self.table,
            "table_version": self.table_version,
            "files": files,
            "query": hex(&self.query),
            "schema": self.schema,
            "keep_arrow": self.keep_arrow,
            "order": {
                "version": ORDER_VERSION,
                "global_batch": self.order.global_batch,
                "lanes": self.order.lanes,
                "window_units": self.order.window_units,
                "seed": self.order.seed,
                "shuffle": self.order.shuffle,
                "epoch_end": epoch_end_name(self.order.epoch_end),
            },
            "settings": self.settings,
            "plan_hash": self.plan_hash,
            "read_hash": {"version": self.read_hash.version, "hash": self.read_hash.hash},
        })
        .to_string();
        let sum = checksum(PLAN_FORMAT_VERSION, body.as_bytes());
        format!("{MAGIC} {PLAN_FORMAT_VERSION} sha256:{sum}\n{body}\n").into_bytes()
    }

    /// Reads a plan file [`Self::to_bytes`] wrote.
    ///
    /// # Errors
    /// `KRISHIV_ML_LOADER.INVALID_PLAN_FILE` for another format or order
    /// version, damage, a unit kind this release does not read, deletes, or
    /// values no planner writes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let line = bytes.iter().position(|&b| b == b'\n');
        let (header, body) = match line {
            Some(end) => (&bytes[..end], &bytes[end + 1..]),
            None => (bytes, &[][..]),
        };
        let header = std::str::from_utf8(header).unwrap_or_default();
        let mut words = header.split(' ');
        if words.next() != Some(MAGIC) {
            return Err(invalid("it is not a loader plan"));
        }
        let version: u32 = words
            .next()
            .and_then(|v| v.parse().ok())
            .ok_or_else(|| invalid("its header has no format version"))?;
        if version != PLAN_FORMAT_VERSION {
            return Err(invalid(format!(
                "it has format version {version}; this release reads version {PLAN_FORMAT_VERSION}"
            )));
        }
        let body = body.strip_suffix(b"\n").unwrap_or(body);
        let sum = words.next().and_then(|w| w.strip_prefix("sha256:"));
        if sum != Some(checksum(version, body).as_str()) || words.next().is_some() {
            return Err(invalid(
                "its checksum does not match: it is damaged or cut short",
            ));
        }
        let body: Value = serde_json::from_slice(body)
            .map_err(|e| invalid(format!("it is not valid JSON: {e}")))?;
        let body = Fielded::new(&body, "the plan")?;

        let order = body.object("order")?;
        let order_version = order.number("version")?;
        if order_version != u64::from(ORDER_VERSION) {
            return Err(invalid(format!(
                "it uses order version {order_version}; this release has version {ORDER_VERSION}"
            )));
        }
        let order = OrderSettings {
            global_batch: order.number("global_batch")?,
            lanes: order.small("lanes")?,
            window_units: order.small("window_units")?,
            seed: order.number("seed")?,
            shuffle: order.flag("shuffle")?,
            epoch_end: match order.text("epoch_end")? {
                "drop" => EpochEnd::Drop,
                "pad" => EpochEnd::Pad,
                other => return Err(invalid(format!("it has the unknown epoch end `{other}`"))),
            },
        };
        if let Some((setting, reason)) = order.problem() {
            return Err(invalid(format!("its {setting} is not usable: {reason}")));
        }

        let settings = body
            .object("settings")?
            .fields
            .iter()
            .map(|(name, value)| match value {
                Value::String(value) => Ok((name.clone(), value.clone())),
                _ => Err(invalid(format!("the setting {name} is not a string"))),
            })
            .collect::<Result<_>>()?;
        let read_hash = body.object("read_hash")?;
        Ok(Self {
            table: body.text("table")?.to_owned(),
            table_version: body.optional_text("table_version")?,
            units: read_units(body.array("files")?)?.into(),
            query: unhex(body.text("query")?).ok_or_else(|| invalid("its query is not hex"))?,
            schema: body.text("schema")?.to_owned(),
            keep_arrow: body
                .array("keep_arrow")?
                .iter()
                .map(|name| match name {
                    Value::String(name) => Ok(name.clone()),
                    _ => Err(invalid("a name in `keep_arrow` is not a string")),
                })
                .collect::<Result<_>>()?,
            order,
            settings,
            plan_hash: body.text("plan_hash")?.to_owned(),
            read_hash: ReadHash {
                version: read_hash.small("version")?,
                hash: read_hash.text("hash")?.to_owned(),
            },
        })
    }
}

/// Whether two unit lists give the same rows: byte estimates may differ.
fn same_units(a: &[LoaderUnit], b: &[LoaderUnit]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            a.kind == b.kind
                && file_key(&a.file) == file_key(&b.file)
                && same_version(&a.file, &b.file)
                && a.group == b.group
                && a.group_rows == b.group_rows
                && a.size.rows == b.size.rows
        })
}

fn read_units(files: &[Value]) -> Result<Vec<LoaderUnit>> {
    let mut units: Vec<LoaderUnit> = Vec::new();
    let mut last_key = None;
    let mut total = 0_u64;
    for file in files {
        let fields = Fielded::new(file, "a file")?;
        let kind = match fields.text("kind")? {
            ROW_GROUP => UnitKind::ParquetRowGroup,
            other => {
                return Err(invalid(format!(
                    "it has units of the kind `{other}`, which this release does not read"
                )));
            }
        };
        if !fields.get("deletes")?.is_null() {
            return Err(invalid("it has deletes, which this release does not read"));
        }
        let path = fields.text("path")?;
        let bad = |what: &str| invalid(format!("{what} of the file `{path}` is not usable"));
        let version = match fields.get("version")? {
            Value::String(s) if s == "immutable" => VersionToken::Immutable,
            Value::Object(v) => match (v.get("etag"), v.get("modified")) {
                (Some(Value::String(tag)), None) => VersionToken::ETag(tag.as_str().into()),
                (None, Some(at)) => {
                    VersionToken::Modified(at.as_i64().ok_or_else(|| bad("the version"))?)
                }
                _ => return Err(bad("the version")),
            },
            _ => return Err(bad("the version")),
        };
        let modified = fields.get("modified")?;
        let file = SplitFileRef {
            store: StoreId::new(fields.text("store")?),
            path: Path::parse(path).map_err(|_| bad("the path"))?,
            size: fields.number("size")?,
            version,
            modified_micros: match modified {
                Value::Null => None,
                at => Some(at.as_i64().ok_or_else(|| bad("the modification time"))?),
            },
        };
        // One order and no file twice: a row group read twice would repeat
        // its rows without a word.
        let key = file_key(&file);
        if last_key.as_ref().is_some_and(|last| *last >= key) {
            return Err(invalid("its files are not in order"));
        }
        last_key = Some(key);
        let mut last_group = None;
        let mut ranges = Vec::new();
        for group in fields.array("groups")? {
            let numbers: Option<Vec<u64>> = group
                .as_array()
                .and_then(|g| g.iter().map(Value::as_u64).collect());
            let Some(&[index, start, end, group_rows, rows, bytes, decoded_bytes]) =
                numbers.as_deref()
            else {
                return Err(bad("a row group"));
            };
            let index = u32::try_from(index).map_err(|_| bad("a row group"))?;
            total = total
                .checked_add(rows)
                .filter(|&t| i64::try_from(t).is_ok())
                .ok_or_else(|| bad("a row count"))?;
            if start >= end
                || end > file.size
                || rows > group_rows
                || last_group.is_some_and(|last| last >= index)
            {
                return Err(bad("a row group"));
            }
            last_group = Some(index);
            ranges.push((start, end));
            units.push(LoaderUnit {
                kind,
                file: file.clone(),
                group: index,
                bytes: start..end,
                group_rows,
                size: UnitSize {
                    rows,
                    bytes,
                    decoded_bytes,
                },
            });
        }
        // Two indexes over the same bytes would read their rows twice.
        ranges.sort_unstable();
        if ranges.windows(2).any(|w| w[0].1 > w[1].0) {
            return Err(bad("a row group"));
        }
    }
    Ok(units)
}

fn epoch_end_name(end: EpochEnd) -> &'static str {
    match end {
        EpochEnd::Drop => "drop",
        EpochEnd::Pad => "pad",
    }
}

fn checksum(version: u32, body: &[u8]) -> String {
    let mut hash = Fields(Sha256::new());
    hash.text(MAGIC);
    hash.number(u64::from(version));
    hash.bytes(body);
    hex(&hash.0.finalize())
}

fn invalid(reason: impl Into<String>) -> KrishivError {
    KrishivMlLoaderInvalidPlanFile {
        reason: reason.into(),
    }
    .into()
}

pub(super) fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]])
        .map(char::from)
        .collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|&[high, low]| Some(digit(high)? << 4 | digit(low)?))
        .collect()
}

/// A JSON object of the file, whose fields are read with their types checked.
struct Fielded<'a> {
    fields: &'a Map<String, Value>,
    what: &'static str,
}

impl<'a> Fielded<'a> {
    fn new(value: &'a Value, what: &'static str) -> Result<Self> {
        match value {
            Value::Object(fields) => Ok(Self { fields, what }),
            _ => Err(invalid(format!("{what} is not a JSON object"))),
        }
    }

    fn get(&self, name: &str) -> Result<&'a Value> {
        self.fields
            .get(name)
            .ok_or_else(|| invalid(format!("{} has no `{name}`", self.what)))
    }

    fn typed<T>(&self, name: &str, read: impl FnOnce(&'a Value) -> Option<T>) -> Result<T> {
        read(self.get(name)?)
            .ok_or_else(|| invalid(format!("`{name}` of {} has the wrong type", self.what)))
    }

    fn text(&self, name: &str) -> Result<&'a str> {
        self.typed(name, Value::as_str)
    }

    fn optional_text(&self, name: &str) -> Result<Option<String>> {
        self.typed(name, |v| match v {
            Value::Null => Some(None),
            v => v.as_str().map(|s| Some(s.to_owned())),
        })
    }

    fn number(&self, name: &str) -> Result<u64> {
        self.typed(name, Value::as_u64)
    }

    fn small(&self, name: &str) -> Result<u32> {
        self.typed(name, |v| u32::try_from(v.as_u64()?).ok())
    }

    fn flag(&self, name: &str) -> Result<bool> {
        self.typed(name, Value::as_bool)
    }

    fn array(&self, name: &str) -> Result<&'a [Value]> {
        self.typed(name, |v| v.as_array().map(Vec::as_slice))
    }

    fn object(&self, name: &'static str) -> Result<Self> {
        Self::new(self.get(name)?, name)
    }
}

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
