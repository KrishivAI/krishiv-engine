// SPDX-License-Identifier: Apache-2.0
//! Kept results in object storage (ADR 0067 §8), so a result is readable after a restart.
//!
//! `<prefix>/<statement id>/` holds the chunk files as the local store wrote them and, written
//! **last**, `statement.json`: no record means no result. The record names its owner by a
//! fingerprint, the role and the access-policy version, never the statement's text or a token.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::StreamExt as _;
use krishiv_common::config::{Config, ConfigValue, STATEMENT_RESULT_URL};
use krishiv_common::error::{KrishivError, KrishivStatementUnavailable};
use krishiv_store::{StoreRegistry, parse_object_url};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt as _, WriteMultipart};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use super::model::{Chunk, Column, Format, Manifest};

/// The record's version: a release reads its own and the previous one.
const FORMAT_VERSION: u64 = 1;
/// The record's object name.
const RECORD: &str = "statement.json";
/// The most bytes of one uploaded part.
const PART_BYTES: usize = 8 * 1024 * 1024;

/// Where kept results are uploaded: an object store and the prefix under it.
#[derive(Debug, Clone)]
pub struct ResultObjectStore {
    store: Arc<dyn ObjectStore>,
    prefix: ObjPath,
}

/// What `statement.json` says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Stored {
    /// The fingerprint of the owner.
    pub(crate) owner: String,
    /// The owner's role when the statement ran.
    pub(crate) role: Option<String>,
    /// The access-policy version it ran under.
    pub(crate) policy_version: u64,
    /// When it was submitted.
    pub(crate) created_at: SystemTime,
    /// When it finished.
    pub(crate) finished_at: SystemTime,
    /// The result.
    pub(crate) manifest: Manifest,
}

fn unavailable(what: &str, e: &dyn std::fmt::Display) -> KrishivError {
    KrishivStatementUnavailable {
        reason: format!("{what}: {e}"),
    }
    .into()
}

fn millis(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn time(v: &Value) -> Option<SystemTime> {
    UNIX_EPOCH.checked_add(Duration::from_millis(v.as_u64()?))
}

impl Stored {
    fn to_json(&self) -> Value {
        let m = &self.manifest;
        json!({
            "format_version": FORMAT_VERSION,
            "owner": self.owner,
            "role": self.role,
            "policy_version": self.policy_version,
            "created_at_ms": millis(self.created_at),
            "finished_at_ms": millis(self.finished_at),
            "format": m.format.as_str(),
            "columns": m.columns.iter().map(|c| json!({
                "name": c.name, "type": c.type_name, "nullable": c.nullable,
                // `type` is for readers of the record and Spark cuts long
                // struct types short in it; the result is read from this.
                "spark": c.spark.as_ref().map(krishiv_types::DataType::json),
            })).collect::<Vec<_>>(),
            "chunks": m.chunks.iter().map(|c| json!({
                "rows": c.rows, "bytes": c.bytes,
            })).collect::<Vec<_>>(),
        })
    }

    /// The record of `v`; `None` for another format version or anything unreadable.
    fn from_json(v: &Value) -> Option<Self> {
        if v.get("format_version")?.as_u64()? != FORMAT_VERSION {
            return None;
        }
        let format = match v.get("format")?.as_str()? {
            f if f == Format::Json.as_str() => Format::Json,
            f if f == Format::ArrowStream.as_str() => Format::ArrowStream,
            _ => return None,
        };
        let columns = v
            .get("columns")?
            .as_array()?
            .iter()
            .map(|c| {
                let type_name = c.get("type")?.as_str()?.to_owned();
                let spark = match c.get("spark")? {
                    Value::Null => None,
                    json => Some(krishiv_types::DataType::from_json(json.as_str()?).ok()?),
                };
                Some(Column {
                    name: c.get("name")?.as_str()?.to_owned(),
                    type_name,
                    nullable: c.get("nullable")?.as_bool()?,
                    spark,
                })
            })
            .collect::<Option<Vec<_>>>()?;
        let mut row_offset = 0_u64;
        let chunks = v
            .get("chunks")?
            .as_array()?
            .iter()
            .enumerate()
            .map(|(index, c)| {
                let chunk = Chunk {
                    index,
                    row_offset,
                    rows: c.get("rows")?.as_u64()?,
                    bytes: c.get("bytes")?.as_u64()?,
                };
                row_offset = row_offset.checked_add(chunk.rows)?;
                Some(chunk)
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            owner: v.get("owner")?.as_str()?.to_owned(),
            role: match v.get("role")? {
                Value::Null => None,
                r => Some(r.as_str()?.to_owned()),
            },
            policy_version: v.get("policy_version")?.as_u64()?,
            created_at: time(v.get("created_at_ms")?)?,
            finished_at: time(v.get("finished_at_ms")?)?,
            manifest: Manifest {
                format,
                columns,
                chunks,
            },
        })
    }
}

fn chunk_name(index: usize) -> String {
    format!("chunk-{index}.arrows")
}

impl ResultObjectStore {
    /// Results under `prefix` of `store`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, prefix: ObjPath) -> Self {
        Self { store, prefix }
    }

    /// The store `krishiv.statement.resultUrl` names, built from the server's own `fs.*`
    /// settings; `None` when the key is unset.
    ///
    /// # Errors
    /// A URL that does not parse, or a store that cannot be built.
    pub fn from_config(config: &Config) -> Result<Option<Self>, KrishivError> {
        let url = match config.get(&STATEMENT_RESULT_URL) {
            Some(ConfigValue::String(s)) if !s.trim().is_empty() => s.trim().to_string(),
            _ => return Ok(None),
        };
        let parsed = parse_object_url(&url)?;
        let store = StoreRegistry::new(Arc::new(config.clone())).store(&parsed)?;
        Ok(Some(Self::new(store, parsed.key)))
    }

    fn path(&self, id: &str, name: &str) -> ObjPath {
        self.prefix.clone().join(id).join(name)
    }

    async fn upload(&self, to: &ObjPath, from: &Path) -> Result<(), KrishivError> {
        let failed = |e: &dyn std::fmt::Display| unavailable("uploading a result chunk", e);
        let mut file = tokio::fs::File::open(from).await.map_err(|e| failed(&e))?;
        let upload = self.store.put_multipart(to).await.map_err(|e| failed(&e))?;
        let mut writer = WriteMultipart::new_with_chunk_size(upload, PART_BYTES);
        let mut buffer = vec![0_u8; 64 * 1024];
        loop {
            let n = file.read(&mut buffer).await.map_err(|e| failed(&e))?;
            if n == 0 {
                break;
            }
            // At most two parts in flight, so memory stays bounded.
            writer.wait_for_capacity(2).await.map_err(|e| failed(&e))?;
            writer.write(buffer.get(..n).unwrap_or_default());
        }
        writer.finish().await.map_err(|e| failed(&e))?;
        Ok(())
    }

    /// Uploads the chunks in `dir` and then the record.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_UNAVAILABLE` when anything could not be written.
    pub(crate) async fn publish(
        &self,
        id: &str,
        dir: &Path,
        record: &Stored,
    ) -> Result<(), KrishivError> {
        for index in 0..record.manifest.chunks.len() {
            let name = chunk_name(index);
            self.upload(&self.path(id, &name), &dir.join(&name)).await?;
        }
        self.store
            .put(&self.path(id, RECORD), record.to_json().to_string().into())
            .await
            .map_err(|e| unavailable("writing a result record", &e))?;
        Ok(())
    }

    /// The record of `id`; `None` when there is none or it cannot be read by this release.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_UNAVAILABLE` when the store cannot answer.
    pub(crate) async fn record(&self, id: &str) -> Result<Option<Stored>, KrishivError> {
        let failed = |e: &dyn std::fmt::Display| unavailable("reading a result record", e);
        let got = match self.store.get(&self.path(id, RECORD)).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(failed(&e)),
        };
        let bytes = got.bytes().await.map_err(|e| failed(&e))?;
        Ok(serde_json::from_slice(&bytes)
            .ok()
            .and_then(|v| Stored::from_json(&v)))
    }

    /// Writes chunk `index` of `id` to `to`, whole or not at all. `false` when it is gone.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_UNAVAILABLE` when the store or the disk fails.
    pub(crate) async fn fetch(
        &self,
        id: &str,
        index: usize,
        to: &Path,
        partial: &Path,
    ) -> Result<bool, KrishivError> {
        let failed = |e: &dyn std::fmt::Display| unavailable("reading a result chunk", e);
        let got = match self.store.get(&self.path(id, &chunk_name(index))).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(failed(&e)),
        };
        // The file is made with its guard in one blocking task: whenever this future is dropped,
        // the guard is dropped with it (or with the task's unread answer) and the file goes.
        let at = partial.to_owned();
        let (file, mut guard) = tokio::task::spawn_blocking(move || {
            #[expect(clippy::disallowed_methods, reason = "on the blocking pool")]
            let file = std::fs::File::create(&at)?;
            Ok::<_, std::io::Error>((file, Partial(Some(at))))
        })
        .await
        .map_err(|e| failed(&e))?
        .map_err(|e| failed(&e))?;
        let written = async {
            let mut file = tokio::fs::File::from_std(file);
            let mut stream = got.into_stream();
            while let Some(part) = stream.next().await {
                file.write_all(&part.map_err(|e| failed(&e))?)
                    .await
                    .map_err(|e| failed(&e))?;
            }
            file.flush().await.map_err(|e| failed(&e))?;
            tokio::fs::rename(partial, to).await.map_err(|e| failed(&e))
        }
        .await;
        if written.is_ok() {
            guard.0 = None;
        }
        written.map(|()| true)
    }

    /// Removes everything of `id`, the record first. What cannot be removed is left to
    /// [`Self::sweep`].
    pub(crate) async fn remove(&self, id: &str) {
        let mut paths = vec![self.path(id, RECORD)];
        let under = self.prefix.clone().join(id);
        let mut list = self.store.list(Some(&under));
        while let Some(meta) = list.next().await {
            match meta {
                Ok(m) if m.location != self.path(id, RECORD) => paths.push(m.location),
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(target: "krishiv::statement", error = %e, "could not list a kept result");
                    break;
                }
            }
        }
        self.delete(paths).await;
    }

    async fn delete(&self, paths: Vec<ObjPath>) {
        for path in paths {
            match self.store.delete(&path).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => {
                    tracing::warn!(target: "krishiv::statement", error = %e, "could not remove a kept result object");
                }
            }
        }
    }

    /// Removes every statement whose newest object is older than `ttl` at `now`: expired results,
    /// and the parts of an upload a crash cut short.
    pub(crate) async fn sweep(&self, now: SystemTime, ttl: Duration) {
        let mut groups: HashMap<String, (SystemTime, Vec<ObjPath>)> = HashMap::new();
        let mut list = self.store.list(Some(&self.prefix));
        while let Some(meta) = list.next().await {
            let meta = match meta {
                Ok(m) => m,
                Err(e) => {
                    tracing::warn!(target: "krishiv::statement", error = %e, "could not list kept results");
                    return;
                }
            };
            let id = meta
                .location
                .prefix_match(&self.prefix)
                .and_then(|mut parts| parts.next().map(|p| p.as_ref().to_owned()));
            // Only what this store writes is ever removed.
            let Some(id) = id.filter(|id| super::store::is_statement_dir(id)) else {
                continue;
            };
            let modified = SystemTime::from(meta.last_modified);
            let group = groups.entry(id).or_insert((modified, Vec::new()));
            group.0 = group.0.max(modified);
            group.1.push(meta.location);
        }
        for (newest, paths) in groups.into_values() {
            if now.duration_since(newest).is_ok_and(|age| age >= ttl) {
                self.delete(paths).await;
            }
        }
    }
}

/// A download's partial file, removed on drop (after the rename there is nothing to remove).
struct Partial(Option<PathBuf>);

impl Drop for Partial {
    fn drop(&mut self) {
        #[expect(
            clippy::disallowed_methods,
            reason = "one unlink; a drop cannot await the blocking pool"
        )]
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

#[cfg(test)]
#[expect(clippy::disallowed_methods, reason = "the test runtime's block_on")]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    const ID: &str = "0123456789abcdef0123456789abcdef";

    fn stored(types: &[&str]) -> Stored {
        Stored {
            owner: "o".to_owned(),
            role: Some("admin".to_owned()),
            policy_version: 0,
            created_at: UNIX_EPOCH + Duration::from_millis(1_000),
            finished_at: UNIX_EPOCH + Duration::from_millis(2_000),
            manifest: Manifest {
                format: Format::Json,
                columns: types
                    .iter()
                    .map(|t| Column {
                        name: (*t).to_owned(),
                        type_name: (*t).to_owned(),
                        nullable: true,
                        spark: Some(krishiv_types::parse_data_type(t).unwrap()),
                    })
                    .collect(),
                chunks: vec![Chunk {
                    index: 0,
                    row_offset: 0,
                    rows: 3,
                    bytes: 4,
                }],
            },
        }
    }

    /// Every Spark type a manifest names is read back as the type it was: the JSON rows of a
    /// restored result depend on it.
    #[test]
    fn a_record_round_trips_with_every_type() {
        let all = stored(&[
            "boolean",
            "tinyint",
            "smallint",
            "int",
            "bigint",
            "float",
            "double",
            "decimal(38,10)",
            "string",
            "binary",
            "date",
            "timestamp",
            "timestamp_ntz",
            "void",
            "variant",
            "interval year to month",
            "interval day to second",
            "array<int>",
            "map<string,bigint>",
            "struct<a:int,b:array<struct<c:string>>>",
        ]);
        assert_eq!(Stored::from_json(&all.to_json()), Some(all));
    }

    /// A struct of more than 25 fields is cut short in its `type` text, and a field name may
    /// need quoting: both are still read back as they were.
    #[test]
    fn a_record_round_trips_a_type_its_text_does_not_hold() {
        let fields: Vec<String> = (0..30).map(|i| format!("f{i}:int")).collect();
        let wide = format!("struct<`a b,c`:int,{}>", fields.join(","));
        let mut record = stored(&[&wide]);
        let column = &mut record.manifest.columns[0];
        column.type_name = column.spark.as_ref().unwrap().simple_string();
        assert!(column.type_name.contains("more fields"));
        assert_eq!(Stored::from_json(&record.to_json()), Some(record));
    }

    #[test]
    fn a_record_of_another_version_is_not_read() {
        let mut v = stored(&["int"]).to_json();
        v["format_version"] = json!(FORMAT_VERSION + 1);
        assert_eq!(Stored::from_json(&v), None);
    }

    /// A fetch dropped mid-download (its request was cancelled) leaves no partial file (#1388).
    #[tokio::test]
    async fn a_dropped_fetch_removes_its_partial_file() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};

        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        tokio::fs::create_dir(&source).await.unwrap();
        tokio::fs::write(source.join("chunk-0.arrows"), b"data")
            .await
            .unwrap();
        let memory = Arc::new(InMemory::new());
        let prefix = ObjPath::from("results");
        ResultObjectStore::new(Arc::clone(&memory) as Arc<dyn ObjectStore>, prefix.clone())
            .publish(ID, &source, &stored(&["int"]))
            .await
            .unwrap();
        let slow = ThrottledStore::new(
            memory,
            ThrottleConfig {
                wait_get_per_byte: Duration::from_secs(60),
                ..ThrottleConfig::default()
            },
        );
        let remote = ResultObjectStore::new(Arc::new(slow), prefix);

        let to = dir.path().join("copy");
        let partial = dir.path().join("copy.part");
        {
            let fetch = remote.fetch(ID, 0, &to, &partial);
            tokio::pin!(fetch);
            let started = async {
                while !tokio::fs::try_exists(&partial).await.unwrap() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::select! {
                r = &mut fetch => panic!("the download cannot finish: {r:?}"),
                () = started => {}
            }
        }
        // The guard may still be on the blocking thread, with the task's unread answer.
        tokio::time::timeout(Duration::from_secs(5), async {
            while tokio::fs::try_exists(&partial).await.unwrap() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert!(!tokio::fs::try_exists(&to).await.unwrap());
    }

    #[tokio::test]
    async fn publish_fetch_and_sweep() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("chunk-0.arrows"), b"data")
            .await
            .unwrap();
        let remote = ResultObjectStore::new(Arc::new(InMemory::new()), ObjPath::from("results"));
        let record = stored(&["int"]);
        remote.publish(ID, dir.path(), &record).await.unwrap();
        assert_eq!(remote.record(ID).await.unwrap(), Some(record));

        let to = dir.path().join("copy");
        let partial = dir.path().join("copy.part");
        assert!(remote.fetch(ID, 0, &to, &partial).await.unwrap());
        assert_eq!(tokio::fs::read(&to).await.unwrap(), b"data");
        assert!(!remote.fetch(ID, 1, &to, &partial).await.unwrap());

        let hour = Duration::from_secs(3600);
        remote.sweep(SystemTime::now(), hour).await;
        assert!(remote.record(ID).await.unwrap().is_some());
        remote.sweep(SystemTime::now() + hour * 2, hour).await;
        assert_eq!(remote.record(ID).await.unwrap(), None);
        assert!(!remote.fetch(ID, 0, &to, &partial).await.unwrap());
    }
}
