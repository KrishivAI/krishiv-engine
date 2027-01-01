// SPDX-License-Identifier: Apache-2.0
//! A client of one Fluss cluster: which server leads a bucket, and the requests of the connector.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use krishiv_store::egress::EgressScope;
use rustls::ClientConfig;
use tokio::time::timeout;

use crate::connect::{self, Login, Node, Tls, pause};
use crate::connection::Connection;
use crate::error::{FlussError, LEADER_NOT_AVAILABLE, TABLE_NOT_EXIST, UNKNOWN_TABLE_OR_BUCKET};
use crate::proto::{
    BucketMetadata, Call, FetchBucket, FetchLogRequest, FetchTable, ListOffsetsRequest,
    MetadataRequest, MetadataResponse, PartitionInfo, PartitionsRequest, PhysicalTablePath,
    ProduceBucket, ProduceLogRequest, RemoteLog, TableInfoRequest, TableInfoResponse, TablePath,
    TableSchemaRequest,
};

/// How often one operation is tried before its error is given to the query.
const ATTEMPTS: u32 = 10;
/// The server id of a client in requests that replicas send too.
const NO_REPLICA: i32 = -1;
/// The write is confirmed when all replicas in sync have it.
const ALL_REPLICAS: i32 = -1;

/// What a client needs to connect.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) servers: Vec<Node>,
    /// Certificates when the connection is encrypted, none for plain text.
    pub(crate) tls: Option<Tls>,
    pub(crate) login: Login,
    pub(crate) timeout: Duration,
}

/// A table as it was when the query opened it. A table made again under the same name has another id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Table {
    pub(crate) path: TablePath,
    pub(crate) id: i64,
}

/// One bucket of a table or of one of its partitions.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct Bucket {
    /// The id and the name of the partition.
    pub(crate) partition: Option<(i64, String)>,
    pub(crate) number: i32,
}

impl Bucket {
    fn partition_id(&self) -> Option<i64> {
        self.partition.as_ref().map(|(id, _)| *id)
    }
}

/// A position a server can look up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lookup {
    Earliest,
    Latest,
    /// The first record at or after this time in milliseconds.
    Since(i64),
}

/// What a server gave for one position of a bucket.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Fetched {
    /// Whole log batches. Empty when nothing came in time.
    Records(Bytes),
    /// The records are no longer on the server's disk, only in the remote storage.
    Remote(RemoteLog),
}

/// A client of one Fluss cluster.
pub(crate) struct Client {
    settings: Settings,
    tls: Option<Arc<ClientConfig>>,
    scope: EgressScope,
    pool: Mutex<HashMap<Node, Arc<Connection>>>,
    leaders: Mutex<HashMap<(i64, Bucket), Node>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("servers", &self.settings.servers)
            .finish_non_exhaustive()
    }
}

impl Client {
    pub(crate) fn new(settings: Settings, scope: EgressScope) -> Result<Self, FlussError> {
        let tls = match &settings.tls {
            Some(tls) => Some(Arc::new(tls.config()?)),
            None => None,
        };
        Ok(Self {
            settings,
            tls,
            scope,
            pool: Mutex::default(),
            leaders: Mutex::default(),
        })
    }

    fn pool(&self) -> MutexGuard<'_, HashMap<Node, Arc<Connection>>> {
        self.pool.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn leaders(&self) -> MutexGuard<'_, HashMap<(i64, Bucket), Node>> {
        self.leaders.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `operation` until it succeeds, fails for good, or was tried often enough.
    async fn retry<T, F: Future<Output = Result<T, FlussError>>>(
        &self,
        mut operation: impl FnMut() -> F,
    ) -> Result<T, FlussError> {
        let mut attempt = 1;
        loop {
            match operation().await {
                Err(e) if e.is_transient() && attempt < ATTEMPTS => {
                    tracing::debug!(error = %e, detail = e.log_detail(), attempt, "a Fluss request is tried again");
                    tokio::time::sleep(pause(attempt)).await;
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    /// The open connection to `node`, or a new one.
    async fn connection(&self, node: &Node) -> Result<Arc<Connection>, FlussError> {
        if let Some(open) = self.pool().get(node).filter(|c| !c.is_closed()) {
            return Ok(Arc::clone(open));
        }
        let limit = self.settings.timeout;
        let stream = timeout(limit, connect::open(node, self.tls.as_ref(), &self.scope))
            .await
            .map_err(|_| FlussError::Timeout)??;
        let new = Arc::new(Connection::start(stream, &self.settings.login, limit).await?);
        let mut pool = self.pool();
        // Another task may have been faster. Its connection stays, and this one closes.
        if let Some(open) = pool.get(node).filter(|c| !c.is_closed()) {
            return Ok(Arc::clone(open));
        }
        pool.insert(node.clone(), Arc::clone(&new));
        Ok(new)
    }

    /// A connection to any of the configured servers.
    async fn any(&self) -> Result<Arc<Connection>, FlussError> {
        let mut last = FlussError::Client {
            reason: "no server is configured",
            detail: String::new(),
        };
        for (at, node) in self.settings.servers.iter().enumerate() {
            match self.connection(node).await {
                Ok(open) => return Ok(open),
                // An error that stays says more than a server that is down.
                Err(e) if at == 0 || last.is_transient() => last = e,
                Err(_) => {}
            }
        }
        Err(last)
    }

    async fn ask<C: Call>(&self, call: &C) -> Result<C::Answer, FlussError> {
        self.retry(|| async { self.any().await?.request(call).await })
            .await
    }

    /// The table with its properties.
    pub(crate) async fn table(&self, path: &TablePath) -> Result<TableInfoResponse, FlussError> {
        self.ask(&TableInfoRequest {
            table_path: path.clone(),
        })
        .await
    }

    /// One version of the table's schema as JSON.
    pub(crate) async fn schema(&self, path: &TablePath, id: i32) -> Result<Bytes, FlussError> {
        let answer = self
            .ask(&TableSchemaRequest {
                table_path: path.clone(),
                schema_id: Some(id),
            })
            .await?;
        if answer.schema_id != id {
            return Err(FlussError::Protocol(
                "the server gave another schema than the one asked for",
            ));
        }
        Ok(answer.schema_json)
    }

    pub(crate) async fn partitions(
        &self,
        path: &TablePath,
    ) -> Result<Vec<PartitionInfo>, FlussError> {
        let answer = self
            .ask(&PartitionsRequest {
                table_path: path.clone(),
            })
            .await?;
        Ok(answer.partitions_info)
    }

    /// The server that leads `bucket`. The leaders of the other buckets in the answer are kept too.
    async fn leader(&self, table: &Table, bucket: &Bucket) -> Result<Node, FlussError> {
        let key = (table.id, bucket.clone());
        if let Some(node) = self.leaders().get(&key) {
            return Ok(node.clone());
        }
        let request = match &bucket.partition {
            None => MetadataRequest {
                table_path: vec![table.path.clone()],
                partitions_path: Vec::new(),
            },
            Some((_, name)) => MetadataRequest {
                table_path: Vec::new(),
                partitions_path: vec![PhysicalTablePath {
                    database_name: table.path.database_name.clone(),
                    table_name: table.path.table_name.clone(),
                    partition_name: Some(name.clone()),
                }],
            },
        };
        let answer = self.any().await?.request(&request).await?;
        let found = placed(&answer, table, bucket)?;
        let mut leaders = self.leaders();
        for (number, node) in found {
            let bucket = Bucket {
                partition: bucket.partition.clone(),
                number,
            };
            leaders.insert((table.id, bucket), node);
        }
        leaders
            .get(&key)
            .cloned()
            .ok_or_else(|| FlussError::service(LEADER_NOT_AVAILABLE, ""))
    }

    /// Sends `call` to the bucket's leader. `read` takes the bucket's part out of the answer.
    async fn at_leader<C: Call, T>(
        &self,
        table: &Table,
        bucket: &Bucket,
        call: &C,
        read: impl Fn(C::Answer) -> Result<T, FlussError>,
    ) -> Result<T, FlussError> {
        let read = &read;
        self.retry(|| async move {
            let node = self.leader(table, bucket).await?;
            let result = async { read(self.connection(&node).await?.request(call).await?) }.await;
            if result.as_ref().is_err_and(FlussError::is_moved) {
                self.leaders().remove(&(table.id, bucket.clone()));
            }
            result
        })
        .await
    }

    /// The offset of `lookup` in the bucket.
    pub(crate) async fn offset(
        &self,
        table: &Table,
        bucket: &Bucket,
        lookup: Lookup,
    ) -> Result<i64, FlussError> {
        let (offset_type, start_timestamp) = match lookup {
            Lookup::Earliest => (0, None),
            Lookup::Latest => (1, None),
            Lookup::Since(time) => (2, Some(time)),
        };
        let call = ListOffsetsRequest {
            follower_server_id: NO_REPLICA,
            offset_type,
            table_id: table.id,
            partition_id: bucket.partition_id(),
            bucket_id: vec![bucket.number],
            start_timestamp,
        };
        self.at_leader(table, bucket, &call, |answer| {
            let found = answer
                .buckets_resp
                .into_iter()
                .find(|b| b.bucket_id == bucket.number)
                .ok_or(MISSING)?;
            check(found.error_code, found.error_message)?;
            match found.offset {
                Some(offset) if offset >= 0 => Ok(offset),
                _ => Err(FlussError::Protocol("the server gave no valid offset")),
            }
        })
        .await
    }

    /// The batches from the one that holds `offset`, up to about `max_bytes`. Waits up to `wait` for the first record.
    pub(crate) async fn fetch(
        &self,
        table: &Table,
        bucket: &Bucket,
        offset: i64,
        max_bytes: i32,
        wait: Duration,
    ) -> Result<Fetched, FlussError> {
        // The answer has to come before the request's own limit.
        let wait = wait.min(self.settings.timeout / 2);
        let call = FetchLogRequest {
            follower_server_id: NO_REPLICA,
            max_bytes,
            tables_req: vec![FetchTable {
                table_id: table.id,
                projection_pushdown_enabled: false,
                buckets_req: vec![FetchBucket {
                    partition_id: bucket.partition_id(),
                    bucket_id: bucket.number,
                    fetch_offset: offset,
                    max_fetch_bytes: max_bytes,
                }],
            }],
            max_wait_ms: Some(i32::try_from(wait.as_millis()).unwrap_or(i32::MAX)),
            min_bytes: Some(1),
        };
        self.at_leader(table, bucket, &call, |answer| {
            let found = answer
                .tables_resp
                .into_iter()
                .filter(|t| t.table_id == table.id)
                .flat_map(|t| t.buckets_resp)
                .find(|b| b.bucket_id == bucket.number && b.partition_id == bucket.partition_id())
                .ok_or(MISSING)?;
            check(found.error_code, found.error_message)?;
            Ok(match found.remote_log_fetch_info {
                Some(remote) => Fetched::Remote(remote),
                None => Fetched::Records(found.records.unwrap_or_default()),
            })
        })
        .await
    }

    /// Appends one log batch. It is written again after a transient error, so it can be in the log twice.
    pub(crate) async fn append(
        &self,
        table: &Table,
        bucket: &Bucket,
        records: Bytes,
    ) -> Result<(), FlussError> {
        let call = ProduceLogRequest {
            acks: ALL_REPLICAS,
            table_id: table.id,
            timeout_ms: i32::try_from(self.settings.timeout.as_millis()).unwrap_or(i32::MAX),
            buckets_req: vec![ProduceBucket {
                partition_id: bucket.partition_id(),
                bucket_id: bucket.number,
                records,
            }],
        };
        self.at_leader(table, bucket, &call, |answer| {
            let found = answer
                .buckets_resp
                .into_iter()
                .find(|b| b.bucket_id == bucket.number && b.partition_id == bucket.partition_id())
                .ok_or(MISSING)?;
            check(found.error_code, found.error_message)
        })
        .await
    }
}

const MISSING: FlussError = FlussError::Protocol("the server's answer leaves out the bucket");

/// The error a server put into the part of one bucket.
fn check(code: Option<i32>, message: Option<String>) -> Result<(), FlussError> {
    match code {
        None | Some(0) => Ok(()),
        Some(code) => Err(FlussError::service(code, message.unwrap_or_default())),
    }
}

/// The leaders in `answer` of the buckets that are in the same table or partition as `bucket`.
fn placed(
    answer: &MetadataResponse,
    table: &Table,
    bucket: &Bucket,
) -> Result<Vec<(i32, Node)>, FlussError> {
    let buckets: &[BucketMetadata] = match bucket.partition_id() {
        None => {
            let found = answer
                .table_metadata
                .iter()
                .find(|t| t.table_path == table.path)
                .ok_or_else(|| FlussError::service(UNKNOWN_TABLE_OR_BUCKET, ""))?;
            if found.table_id != table.id {
                return Err(FlussError::service(TABLE_NOT_EXIST, ""));
            }
            &found.bucket_metadata
        }
        Some(id) => {
            let found = answer
                .partition_metadata
                .iter()
                .find(|p| p.table_id == table.id && p.partition_id == id)
                .ok_or_else(|| FlussError::service(UNKNOWN_TABLE_OR_BUCKET, ""))?;
            &found.bucket_metadata
        }
    };
    let mut placed = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        let server = bucket
            .leader_id
            .and_then(|id| answer.tablet_servers.iter().find(|s| s.node_id == id));
        // A bucket without a leader is left out: one is being chosen.
        if let Some(server) = server {
            let port = u16::try_from(server.port)
                .map_err(|_| FlussError::Protocol("a server has a port that does not exist"))?;
            let node = Node {
                host: server.host.clone(),
                port,
            };
            placed.push((bucket.bucket_id, node));
        }
    }
    Ok(placed)
}
