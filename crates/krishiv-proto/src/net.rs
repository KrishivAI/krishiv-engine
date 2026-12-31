// SPDX-License-Identifier: Apache-2.0
//! How map outputs travel, for experiment E14: the codec of their frames, a limit on the bytes a process sends and
//! receives, and an object store in place of the workers' disks.
//!
//! With `--shuffle-store` a worker puts each map output in one object, its frames ordered by reduce partition, before
//! it reports the task. Readers ask the worker only where the bytes are and read them from the store. The design has
//! one object per worker and the places from the leader (P5-T010 §6); both cost less than what is done here.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use bytes::Bytes;
use krishiv_exec::physical::ExchangeId;
use krishiv_shuffle::LocalShuffle;
use krishiv_shuffle::codec::Codec;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _};

use crate::flight::Extent;
use crate::{Result, internal};

/// How map outputs travel.
#[derive(Debug, Clone, Default, clap::Args)]
pub struct NetArgs {
    /// How a worker compresses its map outputs: `none`, `lz4` or `zstd:LEVEL`.
    #[arg(long, env = "KRISHIV_PROTO_SHUFFLE_CODEC", default_value = "none")]
    pub shuffle_codec: Codec,
    /// Map outputs go through this S3 store, `ENDPOINT/BUCKET/PREFIX`, with the keys in the `AWS_` variables. Every
    /// process of a cluster needs it.
    #[arg(long, env = "KRISHIV_PROTO_SHUFFLE_STORE")]
    pub shuffle_store: Option<String>,
    /// The map output bytes this process sends, and those it receives, stay under this many Gbit/s.
    #[arg(long, env = "KRISHIV_PROTO_LINK_GBIT")]
    pub link_gbit: Option<f64>,
}

/// One direction of a limited link.
#[derive(Debug)]
struct Link {
    bytes_per_second: f64,
    /// When the bytes that were let through are over.
    free_at: Mutex<Instant>,
}

impl Link {
    /// What a link that was idle may send at once.
    const BURST: Duration = Duration::from_millis(2);

    /// Waits until `bytes` more would have passed the link.
    async fn pass(&self, bytes: usize) {
        #[expect(
            clippy::cast_precision_loss,
            reason = "messages are far under 2^52 bytes"
        )]
        let takes = Duration::from_secs_f64(bytes as f64 / self.bytes_per_second);
        let now = Instant::now();
        let until = {
            let mut free_at = self.free_at.lock().unwrap_or_else(PoisonError::into_inner);
            let idle = now.checked_sub(Self::BURST).unwrap_or(now);
            *free_at = (*free_at).max(idle) + takes;
            *free_at
        };
        if until > now {
            tokio::time::sleep_until(until.into()).await;
        }
    }
}

/// A process's side of the network, with what went over it.
#[derive(Default)]
pub struct Net {
    /// The codec of the map outputs this process writes.
    pub codec: Codec,
    up: Option<Link>,
    down: Option<Link>,
    store: Option<(Arc<dyn ObjectStore>, Path)>,
    sent: AtomicU64,
    received: AtomicU64,
    gets: AtomicU64,
}

impl fmt::Debug for Net {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Net")
            .field("codec", &self.codec)
            .field("up", &self.up)
            .field("store", &self.store.as_ref().map(|(_, prefix)| prefix))
            .finish_non_exhaustive()
    }
}

impl Net {
    /// From a process's options.
    pub fn open(args: &NetArgs) -> Result<Self> {
        let link = match args.link_gbit {
            Some(gbit) if !(gbit.is_finite() && gbit > 0.0) => {
                return Err(internal(format!("a link of {gbit} Gbit/s")));
            }
            gbit => move || {
                gbit.map(|gbit| Link {
                    bytes_per_second: gbit * 1e9 / 8.0,
                    free_at: Mutex::new(Instant::now()),
                })
            },
        };
        Ok(Self {
            codec: args.shuffle_codec,
            up: link(),
            down: link(),
            store: args.shuffle_store.as_deref().map(store).transpose()?,
            ..Self::default()
        })
    }

    /// Whether map outputs are read from an object store.
    pub fn stores(&self) -> bool {
        self.store.is_some()
    }

    /// Counts `bytes` that leave, and waits for the link.
    pub async fn send(&self, bytes: usize) {
        self.sent.fetch_add(bytes as u64, Ordering::Relaxed);
        if let Some(link) = &self.up {
            link.pass(bytes).await;
        }
    }

    /// Counts `bytes` that came in, and waits for the link.
    pub async fn receive(&self, bytes: usize) {
        self.received.fetch_add(bytes as u64, Ordering::Relaxed);
        if let Some(link) = &self.down {
            link.pass(bytes).await;
        }
    }

    /// Bytes sent, bytes received and objects read since the last call.
    pub fn take(&self) -> [u64; 3] {
        [&self.sent, &self.received, &self.gets].map(|n| n.swap(0, Ordering::Relaxed))
    }

    /// Reads one extent.
    pub async fn get(&self, extent: &Extent) -> std::result::Result<Bytes, String> {
        let (store, _) = self.store.as_ref().ok_or("no --shuffle-store here")?;
        let range = extent.offset..extent.offset + extent.length;
        self.gets.fetch_add(1, Ordering::Relaxed);
        let bytes = store
            .get_range(&Path::from(extent.key.as_str()), range)
            .await
            .map_err(|e| e.to_string())?;
        self.receive(bytes.len()).await;
        Ok(bytes)
    }
}

/// The store of `ENDPOINT/BUCKET/PREFIX`.
fn store(url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let wrong = || {
        internal(format!(
            "{url:?} is not like http://HOST:PORT/BUCKET/PREFIX"
        ))
    };
    let (scheme, rest) = url.split_once("://").ok_or_else(wrong)?;
    let mut parts = rest.splitn(3, '/');
    let (Some(host), Some(bucket), Some(prefix)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(wrong());
    };
    let store = object_store::aws::AmazonS3Builder::from_env()
        .with_endpoint(format!("{scheme}://{host}"))
        .with_bucket_name(bucket)
        .with_allow_http(true)
        .build()
        .map_err(|e| internal(format!("the store {url}: {e}")))?;
    Ok((Arc::new(store), Path::from(prefix)))
}

/// Exchange, stage attempt, map partition and attempt of a map output.
type OutputKey = (u64, u32, u32, u32);

/// The objects a worker made of one query's map outputs.
#[derive(Debug, Default)]
pub struct Objects(Mutex<HashMap<OutputKey, Vec<Extent>>>);

impl Objects {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<OutputKey, Vec<Extent>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Where one reduce partition of a map output is; none if the output is not in the store.
    #[must_use]
    pub fn extent(&self, output: OutputKey, reduce: u32) -> Option<Extent> {
        self.lock().get(&output)?.get(reduce as usize).cloned()
    }

    /// Puts a committed map output in the store of `net`, if it has one.
    pub async fn put(
        &self,
        net: &Net,
        shuffle: &Arc<LocalShuffle>,
        query: u64,
        output: OutputKey,
    ) -> Result<()> {
        let Some((store, prefix)) = &net.store else {
            return Ok(());
        };
        let (exchange, stage_attempt, map, attempt) = output;
        // Not `Path::join`: it would escape the `/`, and a reader that parses the key would escape it again.
        let key = Path::from(format!(
            "{prefix}/q{query}/x{exchange}-s{stage_attempt}-m{map}-a{attempt}"
        ));
        let from = Arc::clone(shuffle);
        let name = key.to_string();
        let (bytes, extents) = tokio::task::spawn_blocking(move || {
            let exchange = ExchangeId(exchange);
            let mut bytes = Vec::new();
            let mut extents = Vec::new();
            for reduce in 0..from.partitions(exchange, stage_attempt, map).unwrap_or(0) {
                let offset = bytes.len() as u64;
                let mut reader = from.raw_reader(exchange, stage_attempt, map, reduce)?;
                while let Some(frame) = reader.next_frame()? {
                    bytes.extend_from_slice(&frame.bytes);
                }
                extents.push(Extent {
                    key: name.clone(),
                    offset,
                    length: bytes.len() as u64 - offset,
                });
            }
            Ok::<_, krishiv_common::error::KrishivError>((bytes, extents))
        })
        .await
        .map_err(|e| internal(format!("ordering a map output: {e}")))??;
        if !bytes.is_empty() {
            net.send(bytes.len()).await;
            store
                .put(&key, bytes.into())
                .await
                .map_err(|e| internal(format!("writing {key}: {e}")))?;
        }
        self.lock().insert(output, extents);
        Ok(())
    }

    /// Deletes the objects.
    pub async fn delete(&self, net: &Net) {
        let outputs = std::mem::take(&mut *self.lock());
        let Some((store, _)) = &net.store else { return };
        for extents in outputs.values() {
            if let Some(extent) = extents.iter().find(|e| e.length > 0)
                && let Err(e) = store.delete(&Path::from(extent.key.as_str())).await
            {
                crate::events::emit(
                    "delete_failed",
                    serde_json::json!({ "key": extent.key, "error": e.to_string() }),
                );
            }
        }
    }
}
