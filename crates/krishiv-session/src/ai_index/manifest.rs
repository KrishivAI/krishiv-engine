// SPDX-License-Identifier: Apache-2.0
//! The files of an AI index: its folder, the pointer the table keeps to it, and the log of
//! manifests that says which build is current.
//!
//! ```text
//! <schema location>/__ai_index_<name>-<uuid>/
//!   log/00000000000000000001.json     one manifest per build, the highest number is current
//!   build-<uuid>/{centroids,lists-<n>,files}.parquet
//!   build-<uuid>/{codebook,codes-<n>}.parquet      of an `ivf_pq` build
//!   build-<uuid>/{terms,postings-<n>}.parquet      of a build with a text column
//! ```
//!
//! A manifest is created with a conditional put, so of two refreshes that started from the same
//! one only one lands. Log entries are never deleted: a number that was freed could be taken
//! again by a refresh that started before.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::{StreamExt as _, TryStreamExt as _};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::files::{PathLocator, native_path};
use krishiv_io::{IoContext, PutIfAbsent, StoreId};
use krishiv_kernels::bm25::Bm25Params;
use object_store::path::Path;
use serde_json::{Map, Value, json};

use super::options::{Kind, Metric};

/// The version of the pointer, and of a manifest every reader understands.
pub(super) const FORMAT: u64 = 1;
/// The version of a manifest that names `ivf_pq` or a text column, and the oldest reader that
/// knows them.
const FORMAT_PQ: u64 = 2;
/// The newest `min_reader` this build understands.
pub(super) const READER: u64 = 2;

/// How long an unreferenced build is kept: a refresh that still runs has not named its build yet.
const UNNAMED_BUILD_AGE: Duration = Duration::from_secs(24 * 60 * 60);

/// Deletes in flight at once while a folder is removed.
const DELETES: usize = 16;

/// What the table's `krishiv.ai-index` property says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Pointer {
    pub(super) name: String,
    /// The index's folder, as a path or URL.
    pub(super) location: String,
    /// The table it was made for: a clone copies the property, never the index.
    pub(super) table_uuid: String,
    /// The metric and the column, which never change: a search needs them also when the index's
    /// own files cannot be read.
    pub(super) metric: Metric,
    pub(super) column_id: String,
    pub(super) format: u64,
}

impl Pointer {
    pub(super) fn to_text(&self) -> String {
        json!({
            "name": self.name,
            "location": self.location,
            "table_uuid": self.table_uuid,
            "metric": self.metric.name(),
            "column_id": self.column_id,
            "format": self.format,
        })
        .to_string()
    }

    /// `None` when the text is not a pointer.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let value: Value = serde_json::from_str(text).ok()?;
        Some(Self {
            name: value.get("name")?.as_str()?.to_owned(),
            location: value.get("location")?.as_str()?.to_owned(),
            table_uuid: value.get("table_uuid")?.as_str()?.to_owned(),
            metric: Metric::of(value.get("metric")?.as_str()?)?,
            column_id: value.get("column_id")?.as_str()?.to_owned(),
            format: value.get("format")?.as_u64()?,
        })
    }
}

/// A file of a build, by its path below the index's folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct StoredFile {
    pub(super) path: String,
    pub(super) size: u64,
    /// SHA-256 of its bytes, in hexadecimal.
    pub(super) sha256: String,
}

impl StoredFile {
    fn to_json(&self) -> Value {
        json!({"path": self.path, "size": self.size, "sha256": self.sha256})
    }

    fn of(value: &Value) -> Result<Self, String> {
        let path = text(value, "path")?;
        // A path is only ever joined below the index's folder.
        if path.split('/').any(|p| matches!(p, "" | "." | "..")) {
            return Err(format!("the file name '{path}' leaves the index's folder"));
        }
        Ok(Self {
            path,
            size: number(value, "size")?,
            sha256: text(value, "sha256")?,
        })
    }
}

/// The product quantizer of an `ivf_pq` build and the codes it gave.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Pq {
    /// Bytes of a code: the parts a vector is cut into.
    pub(super) subspaces: u32,
    /// Centroids per part.
    pub(super) centroids: u32,
    pub(super) codebook: StoredFile,
    /// One per list file, with the same rows in the same order.
    pub(super) code_files: Vec<StoredFile>,
}

impl Pq {
    fn to_json(&self) -> Value {
        json!({
            "subspaces": self.subspaces,
            "centroids": self.centroids,
            // A code is of the vector minus its list's centroid.
            "residual": true,
            "codebook": self.codebook.to_json(),
            "code_files": self.code_files.iter().map(StoredFile::to_json).collect::<Vec<_>>(),
        })
    }

    fn of(value: &Value) -> Result<Self, String> {
        if value.get("residual").and_then(Value::as_bool) != Some(true) {
            return Err("'residual' is not true".to_owned());
        }
        Ok(Self {
            subspaces: small(value, "subspaces")?,
            centroids: small(value, "centroids")?,
            codebook: given(value, "codebook")
                .ok_or_else(|| "'codebook' is missing".to_owned())
                .and_then(StoredFile::of)?,
            code_files: array(value, "code_files")?
                .iter()
                .map(StoredFile::of)
                .collect::<Result<_, _>>()?,
        })
    }
}

/// The keyword part of a build with a text column.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Keyword {
    /// The text column's name when it was built, and the id its table's format gives it.
    pub(super) column: String,
    pub(super) column_id: String,
    /// BM25's two parameters.
    pub(super) k1: f64,
    pub(super) b: f64,
    /// The version of the rule that cuts a text into words.
    pub(super) tokenizer: u32,
    /// The texts it covers, NULLs left out, and the words of all of them.
    pub(super) documents: u64,
    pub(super) tokens: u64,
    pub(super) terms: StoredFile,
    /// None when no text has a word.
    pub(super) postings: Vec<StoredFile>,
}

impl Keyword {
    fn to_json(&self) -> Value {
        json!({
            "column": self.column,
            "column_id": self.column_id,
            "k1": self.k1,
            "b": self.b,
            "tokenizer": self.tokenizer,
            "documents": self.documents,
            "tokens": self.tokens,
            "terms": self.terms.to_json(),
            "postings": self.postings.iter().map(StoredFile::to_json).collect::<Vec<_>>(),
        })
    }

    fn of(value: &Value) -> Result<Self, String> {
        let real = |name: &str| {
            value
                .get(name)
                .and_then(Value::as_f64)
                .ok_or_else(|| format!("'{name}' is missing or not a number"))
        };
        let (k1, b) = (real("k1")?, real("b")?);
        if Bm25Params::new(k1, b).is_none() {
            return Err(format!("'k1' is {k1} and 'b' is {b}"));
        }
        Ok(Self {
            column: text(value, "column")?,
            column_id: text(value, "column_id")?,
            k1,
            b,
            tokenizer: small(value, "tokenizer")?,
            documents: number(value, "documents")?,
            tokens: number(value, "tokens")?,
            terms: given(value, "terms")
                .ok_or_else(|| "'terms' is missing".to_owned())
                .and_then(StoredFile::of)?,
            postings: array(value, "postings")?
                .iter()
                .map(StoredFile::of)
                .collect::<Result<_, _>>()?,
        })
    }
}

/// One build of an index.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Manifest {
    /// The indexed column's name (the text column's when it has no vectors) when it was built, and the id its table's format gives it.
    pub(super) column: String,
    pub(super) column_id: String,
    pub(super) key: Vec<String>,
    /// What `CREATE` asked for; a refresh decides from it again.
    pub(super) requested: Kind,
    /// What this build is.
    pub(super) kind: Kind,
    pub(super) metric: Metric,
    /// `None` while the column holds no vector.
    pub(super) dimension: Option<u32>,
    pub(super) table_uuid: String,
    /// The table version it was built from.
    pub(super) version: String,
    /// The vectors it covers, or the texts of an index without vectors.
    pub(super) rows: u64,
    pub(super) lists: u32,
    pub(super) seed: u64,
    pub(super) owner: String,
    /// The build's folder name.
    pub(super) build: String,
    pub(super) centroids: Option<StoredFile>,
    pub(super) list_files: Vec<StoredFile>,
    pub(super) files: Option<StoredFile>,
    /// Given for an `ivf_pq` build.
    pub(super) pq: Option<Pq>,
    /// Given for a build with a text column.
    pub(super) keyword: Option<Keyword>,
}

/// A manifest as read.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Loaded {
    Ready(Box<Manifest>),
    /// Written for readers from version `required` on.
    TooNew {
        required: u64,
        /// The table it says it belongs to.
        table_uuid: Option<String>,
    },
    /// Not a manifest; the text says why.
    Damaged(String),
}

fn text(value: &Value, name: &str) -> Result<String, String> {
    value
        .get(name)
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| format!("'{name}' is missing or not a text"))
}

fn number(value: &Value, name: &str) -> Result<u64, String> {
    value
        .get(name)
        .and_then(Value::as_u64)
        .ok_or_else(|| format!("'{name}' is missing or not a whole number"))
}

fn small(value: &Value, name: &str) -> Result<u32, String> {
    u32::try_from(number(value, name)?).map_err(|_| format!("'{name}' is out of range"))
}

fn given<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value.get(name).filter(|v| !v.is_null())
}

fn array<'a>(value: &'a Value, name: &str) -> Result<&'a [Value], String> {
    value
        .get(name)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or_else(|| format!("'{name}' is missing or not a list"))
}

fn kind(value: &Value, name: &str) -> Result<Kind, String> {
    let written = text(value, name)?;
    Kind::of(&written).ok_or_else(|| format!("'{name}' is '{written}'"))
}

impl Manifest {
    /// Whether `column` holds vectors.
    pub(super) fn has_vectors(&self) -> bool {
        self.keyword
            .as_ref()
            .is_none_or(|k| k.column != self.column)
    }

    pub(super) fn to_text(&self) -> String {
        let file = |f: &Option<StoredFile>| f.as_ref().map_or(Value::Null, StoredFile::to_json);
        let mut out = Map::new();
        let mut put = |name: &str, value: Value| out.insert(name.to_owned(), value);
        // Older engines go on reading every build that says nothing they do not know.
        let newer = self.keyword.is_some() || [self.kind, self.requested].contains(&Kind::IvfPq);
        let format = if newer { FORMAT_PQ } else { FORMAT };
        put("format", format.into());
        put("min_reader", format.into());
        put("index_type", self.kind.name().into());
        put("requested_type", self.requested.name().into());
        put("metric", self.metric.name().into());
        put("dimension", self.dimension.into());
        put("column", self.column.as_str().into());
        put("column_id", self.column_id.as_str().into());
        put("key", self.key.clone().into());
        put("table_uuid", self.table_uuid.as_str().into());
        put("version", self.version.as_str().into());
        put("rows", self.rows.into());
        put("lists", self.lists.into());
        put("seed", self.seed.into());
        put("owner", self.owner.as_str().into());
        put("build", self.build.as_str().into());
        put("centroids", file(&self.centroids));
        put(
            "list_files",
            self.list_files.iter().map(StoredFile::to_json).collect(),
        );
        put("files", file(&self.files));
        if let Some(pq) = &self.pq {
            put("pq", pq.to_json());
        }
        if let Some(keyword) = &self.keyword {
            put("keyword", keyword.to_json());
        }
        Value::Object(out).to_string()
    }

    /// Reads a manifest; fields it does not know are ignored.
    pub(super) fn parse(bytes: &[u8]) -> Loaded {
        let value: Value = match serde_json::from_slice(bytes) {
            Ok(value) => value,
            Err(e) => return Loaded::Damaged(format!("its manifest is not JSON ({e})")),
        };
        match number(&value, "min_reader") {
            Ok(required) if required > READER => {
                return Loaded::TooNew {
                    required,
                    table_uuid: text(&value, "table_uuid").ok(),
                };
            }
            Ok(_) => {}
            Err(e) => return Loaded::Damaged(format!("in its manifest {e}")),
        }
        match Self::of(&value) {
            Ok(manifest) => Loaded::Ready(Box::new(manifest)),
            Err(e) => Loaded::Damaged(format!("in its manifest {e}")),
        }
    }

    fn of(value: &Value) -> Result<Self, String> {
        let metric = text(value, "metric")?;
        let build = text(value, "build")?;
        if !is_build(&build) {
            return Err(format!("'build' is '{build}'"));
        }
        let file = |name: &str| given(value, name).map(StoredFile::of).transpose();
        Ok(Self {
            column: text(value, "column")?,
            column_id: text(value, "column_id")?,
            key: array(value, "key")?
                .iter()
                .map(|k| k.as_str().map(str::to_owned))
                .collect::<Option<_>>()
                .ok_or("'key' is not a list of names")?,
            requested: kind(value, "requested_type")?,
            kind: kind(value, "index_type")?,
            metric: Metric::of(&metric).ok_or_else(|| format!("'metric' is '{metric}'"))?,
            dimension: given(value, "dimension")
                .map(|_| small(value, "dimension"))
                .transpose()?,
            table_uuid: text(value, "table_uuid")?,
            version: text(value, "version")?,
            rows: number(value, "rows")?,
            lists: small(value, "lists")?,
            seed: number(value, "seed")?,
            owner: text(value, "owner")?,
            build,
            centroids: file("centroids")?,
            list_files: array(value, "list_files")?
                .iter()
                .map(StoredFile::of)
                .collect::<Result<_, _>>()?,
            files: file("files")?,
            pq: given(value, "pq").map(Pq::of).transpose()?,
            keyword: given(value, "keyword").map(Keyword::of).transpose()?,
        })
    }
}

/// `build-` and one path segment.
fn is_build(name: &str) -> bool {
    name.strip_prefix("build-").is_some_and(|id| {
        !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    })
}

/// The number of a log entry's file name.
fn entry_number(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".json")?;
    (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

/// The folder of one index.
#[derive(Clone)]
pub(super) struct Folder {
    io: IoContext,
    store: StoreId,
    path: Path,
    /// The location it was opened from, qualified.
    shown: String,
    local: bool,
}

impl Folder {
    /// The folder at `location`; `paths` registers a cloud location's store.
    pub(super) fn open(
        io: &IoContext,
        paths: &dyn PathLocator,
        location: &str,
    ) -> Result<Self, KrishivError> {
        let at = paths.locate(location)?;
        Ok(Self {
            io: io.clone(),
            local: at.store == krishiv_io::StoreId::new(crate::session::LOCAL_STORE),
            store: at.store,
            path: at.path,
            shown: at.display,
        })
    }

    pub(super) fn io(&self) -> &IoContext {
        &self.io
    }

    pub(super) fn store(&self) -> &StoreId {
        &self.store
    }

    /// The path of `relative`, whose segments are divided by `/`.
    pub(super) fn child(&self, relative: &str) -> Path {
        relative
            .split('/')
            .fold(self.path.clone(), |path, part| path.join(part))
    }

    /// The current manifest and its number, `None` when nothing was committed.
    pub(super) async fn current(&self) -> Result<Option<(u64, Loaded)>, KrishivError> {
        let newest = self
            .io
            .list(&self.store, &self.child("log"))
            .await?
            .iter()
            .filter_map(|o| entry_number(o.location.filename()?))
            .max();
        match newest {
            Some(number) => Ok(Some((number, self.entry(number).await?))),
            None => Ok(None),
        }
    }

    async fn entry(&self, number: u64) -> Result<Loaded, KrishivError> {
        let path = self.child(&format!("log/{number:020}.json"));
        Ok(match self.io.get_object(&self.store, &path).await? {
            Some(bytes) => Manifest::parse(&bytes),
            None => Loaded::Damaged("its manifest is gone".to_owned()),
        })
    }

    /// Makes `manifest` the one after number `after` (0 for the first). `false` when another
    /// build took that number.
    pub(super) async fn commit(
        &self,
        after: u64,
        manifest: &Manifest,
    ) -> Result<bool, KrishivError> {
        let path = self.child(&format!("log/{:020}.json", after.saturating_add(1)));
        let bytes = manifest.to_text().into_bytes();
        match self
            .io
            .put_if_absent(&self.store, &path, bytes.into())
            .await?
        {
            PutIfAbsent::Created => Ok(true),
            PutIfAbsent::Exists => Ok(false),
            PutIfAbsent::Unsupported => Err(KrishivUnsupportedFeature {
                feature: "an AI index on a store without conditional writes".to_owned(),
            }
            .into()),
        }
    }

    /// Deletes what `relative` holds (the whole folder for an empty text).
    pub(super) async fn remove(&self, relative: &str) -> Result<(), KrishivError> {
        let below = if relative.is_empty() {
            self.path.clone()
        } else {
            self.child(relative)
        };
        let objects = self.io.list(&self.store, &below).await?;
        futures::stream::iter(objects.into_iter().map(Ok::<_, KrishivError>))
            .try_for_each_concurrent(DELETES, |object| async move {
                self.io.delete(&self.store, &object.location).await
            })
            .await?;
        if self.local {
            let mut dir = native_path(&self.shown);
            if !relative.is_empty() {
                dir.extend(relative.split('/'));
            }
            // Only empty directories go, so a file this did not list stays.
            let _ = tokio::task::spawn_blocking(move || remove_empty(&dir)).await;
        }
        Ok(())
    }

    /// After manifest `number` landed: deletes the build of the manifest before the previous one,
    /// and builds no manifest names once they are a day old. The previous build stays for the
    /// queries that still read it. Best effort: what fails is left for the next refresh.
    pub(super) async fn sweep(&self, number: u64, current: &Manifest) {
        if let Err(e) = self.try_sweep(number, current).await {
            tracing::debug!(error = %e, folder = %self.shown, "AI index sweep stopped");
        }
    }

    async fn try_sweep(&self, number: u64, current: &Manifest) -> Result<(), KrishivError> {
        let mut keep = vec![current.build.clone()];
        let mut old = None;
        if number > 1 {
            // Without the previous manifest its build is unknown, so nothing can be deleted.
            let Loaded::Ready(previous) = self.entry(number - 1).await? else {
                return Ok(());
            };
            keep.push(previous.build);
        }
        if number > 2
            && let Loaded::Ready(m) = self.entry(number - 2).await?
        {
            old = Some(m.build);
        }
        // The newest write in each build's folder.
        let mut builds = BTreeMap::<String, i64>::new();
        for object in self.io.list(&self.store, &self.path).await? {
            let Some(mut below) = object.location.prefix_match(&self.path) else {
                continue;
            };
            let Some(first) = below.next() else { continue };
            let name = first.as_ref();
            if is_build(name) {
                let at = object.last_modified.timestamp();
                let newest = builds.entry(name.to_owned()).or_insert(at);
                *newest = at.max(*newest);
            }
        }
        let limit = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|now| now.checked_sub(UNNAMED_BUILD_AGE))
            .and_then(|at| i64::try_from(at.as_secs()).ok())
            .unwrap_or(i64::MIN);
        let gone: Vec<String> = builds
            .into_iter()
            .filter(|(name, newest)| {
                !keep.contains(name) && (old.as_ref() == Some(name) || *newest < limit)
            })
            .map(|(name, _)| name)
            .collect();
        let mut gone = futures::stream::iter(gone);
        while let Some(name) = gone.next().await {
            self.remove(&name).await?;
        }
        Ok(())
    }
}

/// Removes the directories below `dir` and `dir` itself where they are empty, without following
/// links.
fn remove_empty(dir: &std::path::Path) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                remove_empty(&entry.path());
            }
        }
    }
    let _ = std::fs::remove_dir(dir);
}

#[cfg(test)]
pub(super) fn sample(build: &str) -> Manifest {
    let file = |path: &str| StoredFile {
        path: format!("{build}/{path}"),
        size: 7,
        sha256: "ab".to_owned(),
    };
    Manifest {
        column: "v".to_owned(),
        column_id: "3".to_owned(),
        key: vec!["id".to_owned()],
        requested: Kind::Auto,
        kind: Kind::IvfFlat,
        metric: Metric::L2,
        dimension: Some(4),
        table_uuid: "t-1".to_owned(),
        version: "12".to_owned(),
        rows: 9,
        lists: 3,
        seed: u64::MAX,
        owner: "ann".to_owned(),
        build: build.to_owned(),
        centroids: Some(file("centroids.parquet")),
        list_files: vec![file("lists-0.parquet")],
        files: Some(file("files.parquet")),
        pq: None,
        keyword: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_manifest_reads_back_and_ignores_unknown_fields() {
        let whole = sample("build-1");
        let empty = Manifest {
            dimension: None,
            kind: Kind::None,
            centroids: None,
            list_files: Vec::new(),
            files: None,
            ..sample("build-2")
        };
        let coded = Manifest {
            requested: Kind::IvfPq,
            kind: Kind::IvfPq,
            pq: Some(sample_pq("build-3")),
            ..sample("build-3")
        };
        for manifest in [whole, empty, coded] {
            let mut value: Value = serde_json::from_str(&manifest.to_text()).unwrap();
            value["later"] = json!({"x": 1});
            value["format"] = json!(FORMAT_PQ + 1);
            let read = Manifest::parse(value.to_string().as_bytes());
            assert_eq!(read, Loaded::Ready(Box::new(manifest)));
        }
    }

    fn sample_pq(build: &str) -> Pq {
        let file = |path: &str| StoredFile {
            path: format!("{build}/{path}"),
            size: 7,
            sha256: "ab".to_owned(),
        };
        Pq {
            subspaces: 2,
            centroids: 9,
            codebook: file("codebook.parquet"),
            code_files: vec![file("codes-0.parquet")],
        }
    }

    fn sample_keyword(build: &str) -> Keyword {
        let file = |name: &str| StoredFile {
            path: format!("{build}/{name}.parquet"),
            size: 7,
            sha256: "ab".to_owned(),
        };
        Keyword {
            column: "body".to_owned(),
            column_id: "4".to_owned(),
            k1: 1.2,
            b: 0.75,
            tokenizer: 1,
            documents: 3,
            tokens: 12,
            terms: file("terms"),
            postings: vec![file("postings-0")],
        }
    }

    #[test]
    fn a_keyword_part_reads_back_and_needs_the_newer_reader() {
        let mut manifest = Manifest {
            keyword: Some(sample_keyword("build-1")),
            ..sample("build-1")
        };
        assert!(manifest.has_vectors());
        let text = manifest.to_text();
        assert_eq!(
            Manifest::parse(text.as_bytes()),
            Loaded::Ready(Box::new(manifest.clone()))
        );
        let written: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(written["min_reader"], json!(2));
        for (name, bad) in [
            ("k1", json!(-1.0)),
            ("b", json!(1.5)),
            ("tokenizer", Value::Null),
            ("documents", json!("3")),
            ("terms", Value::Null),
            (
                "postings",
                json!([{"path": "../x", "size": 1, "sha256": ""}]),
            ),
        ] {
            let mut broken = written.clone();
            broken["keyword"][name] = bad;
            let read = Manifest::parse(broken.to_string().as_bytes());
            assert!(matches!(read, Loaded::Damaged(_)), "{name}: {read:?}");
        }
        manifest.column = "body".to_owned();
        assert!(!manifest.has_vectors());
    }

    #[test]
    fn only_a_manifest_that_names_ivf_pq_needs_the_newer_reader() {
        let needs = |manifest: &Manifest| {
            let value: Value = serde_json::from_str(&manifest.to_text()).unwrap();
            assert_eq!(value["format"], value["min_reader"]);
            value["min_reader"].as_u64()
        };
        let mut manifest = sample("build-1");
        assert_eq!(needs(&manifest), Some(1));
        // An empty table's build has no codes, but a refresh reads what was asked for.
        manifest.requested = Kind::IvfPq;
        manifest.kind = Kind::None;
        assert_eq!(needs(&manifest), Some(2));
    }

    #[test]
    fn a_quantizer_with_a_bad_field_is_not_used() {
        let manifest = Manifest {
            kind: Kind::IvfPq,
            pq: Some(sample_pq("build-1")),
            ..sample("build-1")
        };
        for (name, bad) in [
            ("residual", json!(false)),
            ("subspaces", json!(-1)),
            ("codebook", Value::Null),
            (
                "code_files",
                json!([{"path": "../x", "size": 1, "sha256": ""}]),
            ),
        ] {
            let mut broken: Value = serde_json::from_str(&manifest.to_text()).unwrap();
            broken["pq"][name] = bad;
            let read = Manifest::parse(broken.to_string().as_bytes());
            assert!(matches!(read, Loaded::Damaged(_)), "{name}: {read:?}");
        }
    }

    #[test]
    fn a_manifest_for_newer_readers_or_with_a_bad_field_is_not_used() {
        let mut value: Value = serde_json::from_str(&sample("build-1").to_text()).unwrap();
        value["min_reader"] = json!(READER + 1);
        value["index_type"] = json!("later");
        assert_eq!(
            Manifest::parse(value.to_string().as_bytes()),
            Loaded::TooNew {
                required: READER + 1,
                table_uuid: Some("t-1".to_owned()),
            }
        );
        value["min_reader"] = json!(READER);
        for (name, bad) in [
            ("index_type", json!("later")),
            ("build", json!("build-../x")),
            ("build", json!("log")),
            (
                "files",
                json!({"path": "../t/data.parquet", "size": 1, "sha256": ""}),
            ),
            ("lists", json!(-1)),
        ] {
            let mut broken: Value = serde_json::from_str(&sample("build-1").to_text()).unwrap();
            broken[name] = bad;
            let read = Manifest::parse(broken.to_string().as_bytes());
            assert!(matches!(read, Loaded::Damaged(_)), "{name}: {read:?}");
        }
        assert!(matches!(Manifest::parse(b"{"), Loaded::Damaged(_)));
    }

    #[test]
    fn a_pointer_reads_back() {
        let pointer = Pointer {
            name: "i \"x\"".to_owned(),
            location: "s3://b/k".to_owned(),
            table_uuid: "u".to_owned(),
            metric: Metric::L2,
            column_id: "3".to_owned(),
            format: FORMAT,
        };
        assert_eq!(Pointer::parse(&pointer.to_text()), Some(pointer));
        assert_eq!(Pointer::parse("{}"), None);
    }

    #[test]
    fn only_twenty_digits_name_a_log_entry() {
        assert_eq!(entry_number("00000000000000000012.json"), Some(12));
        for other in [
            "12.json",
            "00000000000000000012",
            "0000000000000000001x.json",
        ] {
            assert_eq!(entry_number(other), None, "{other}");
        }
    }
}
