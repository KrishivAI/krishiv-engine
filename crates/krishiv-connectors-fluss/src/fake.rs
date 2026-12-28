// SPDX-License-Identifier: Apache-2.0
//! An in-process Fluss server for the tests: one tablet server that keeps the logs in memory.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use krishiv_exec::Result as ExecResult;
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use prost::Message;
use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};

use crate::FlussSource;
use crate::connection::next_message;
use crate::error::{
    INVALID_TIMESTAMP, OFFSET_OUT_OF_RANGE, PARTITION_NOT_EXISTS, TABLE_NOT_EXIST,
    UNKNOWN_TABLE_OR_BUCKET,
};
use crate::log::encode;
use crate::proto::{
    Api, ApiVersion, ApiVersionsResponse, AuthenticateRequest, AuthenticateResponse,
    BucketMetadata, BucketOffset, ErrorResponse, FetchLogRequest, FetchLogResponse, FetchedBucket,
    FetchedTable, KeyValue, ListOffsetsRequest, ListOffsetsResponse, MetadataRequest,
    MetadataResponse, PartitionInfo, PartitionMetadata, PartitionSpec, PartitionsRequest,
    PartitionsResponse, ProduceLogRequest, ProduceLogResponse, ProducedBucket, RemoteLog,
    ServerNode, TableInfoRequest, TableInfoResponse, TableMetadata, TablePath, TableSchemaRequest,
    TableSchemaResponse,
};
use crate::schema::{Columns, Compression};

/// The version of a table's schema until a test adds another.
pub(crate) const SCHEMA: i32 = 1;
/// A time later than any row.
const FUTURE: i64 = 1_000_000;

struct Stored {
    base: i64,
    next: i64,
    time: i64,
    bytes: Bytes,
}

/// The log of one bucket.
#[derive(Default)]
pub(crate) struct Log {
    batches: Vec<Stored>,
    pub(crate) start: i64,
    /// Whether the rows are only in the remote storage.
    pub(crate) remote: bool,
}

impl Log {
    pub(crate) fn end(&self) -> i64 {
        self.batches.last().map_or(self.start, |b| b.next)
    }

    fn add(&mut self, batch: &[u8], time: i64) -> i64 {
        let base = self.end();
        let mut bytes = BytesMut::from(batch);
        bytes[..8].copy_from_slice(&base.to_le_bytes());
        bytes[13..21].copy_from_slice(&time.to_le_bytes());
        let rows = i32::from_le_bytes(bytes[44..48].try_into().unwrap());
        let next = base + i64::from(rows);
        self.batches.push(Stored {
            base,
            next,
            time,
            bytes: bytes.freeze(),
        });
        base
    }

    /// Deletes the batches before `offset`.
    pub(crate) fn delete_before(&mut self, offset: i64) {
        self.batches.retain(|b| b.next > offset);
        self.start = offset;
    }

    /// Deletes everything, as if the log had never had more than `offset` rows.
    pub(crate) fn cut(&mut self, offset: i64) {
        self.batches.retain(|b| b.next <= offset);
    }
}

pub(crate) struct FakeTable {
    pub(crate) id: i64,
    pub(crate) json: Value,
    pub(crate) schema_id: i32,
    schemas: BTreeMap<i32, Value>,
    /// The partitions, each with its id and bucket count; `None` is the table without partitions.
    pub(crate) partitions: BTreeMap<String, (i64, i32)>,
    /// The logs, by partition id and bucket.
    pub(crate) logs: BTreeMap<(Option<i64>, i32), Log>,
}

#[derive(Default)]
pub(crate) struct State {
    port: i32,
    next_id: i64,
    pub(crate) tables: BTreeMap<String, FakeTable>,
    /// Errors for the next calls of an API.
    pub(crate) fail: VecDeque<(Api, i32)>,
    /// The calls so far, without `ApiVersions`.
    pub(crate) calls: Vec<Api>,
    /// The protocol and token of each login.
    pub(crate) logins: Vec<(String, Bytes)>,
    /// Bytes of the log batches that writers sent, one entry for each request.
    pub(crate) produced: Vec<usize>,
}

impl State {
    fn new_id(&mut self) -> i64 {
        self.next_id += 1;
        self.next_id
    }

    pub(crate) fn table(&mut self, name: &str) -> &mut FakeTable {
        self.tables.get_mut(name).unwrap()
    }

    pub(crate) fn log(&mut self, name: &str, partition: Option<&str>, bucket: i32) -> &mut Log {
        let table = self.table(name);
        let id = partition.map(|p| table.partitions[p].0);
        table.logs.get_mut(&(id, bucket)).unwrap()
    }

    pub(crate) fn count(&self, api: Api) -> usize {
        self.calls.iter().filter(|c| **c == api).count()
    }

    fn found(&mut self, path: &TablePath) -> Result<&mut FakeTable, i32> {
        let name = format!("{}.{}", path.database_name, path.table_name);
        self.tables.get_mut(&name).ok_or(TABLE_NOT_EXIST)
    }

    fn log_of(&mut self, table: i64, partition: Option<i64>, bucket: i32) -> Result<&mut Log, i32> {
        let table = self.tables.values_mut().find(|t| t.id == table);
        let table = table.ok_or(UNKNOWN_TABLE_OR_BUCKET)?;
        table
            .logs
            .get_mut(&(partition, bucket))
            .ok_or(UNKNOWN_TABLE_OR_BUCKET)
    }
}

pub(crate) struct Fake {
    port: u16,
    state: Arc<Mutex<State>>,
}

impl Fake {
    /// Starts a server without tables.
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = Arc::new(Mutex::new(State {
            port: i32::from(port),
            ..State::default()
        }));
        let shared = Arc::clone(&state);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&shared)));
            }
        });
        Self { port, state }
    }

    /// Starts a server with the table `db.t`: `id BIGINT NOT NULL, name STRING`.
    pub(crate) async fn with_table(buckets: i32) -> Self {
        let fake = Self::start().await;
        fake.create("db.t", crate::schema::tests::table(&[], buckets));
        fake
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }

    /// Creates a table, or makes it again with a new id and empty logs.
    pub(crate) fn create(&self, name: &str, json: Value) {
        let mut state = self.state();
        let id = state.new_id();
        let count = i32::try_from(json["bucket_count"].as_i64().unwrap()).unwrap();
        let partitioned = !json["partition_key"].as_array().unwrap().is_empty();
        let buckets = if partitioned { 0 } else { count };
        let table = FakeTable {
            id,
            schema_id: SCHEMA,
            schemas: BTreeMap::from([(SCHEMA, json["schema"].clone())]),
            json,
            partitions: BTreeMap::new(),
            logs: (0..buckets).map(|b| ((None, b), Log::default())).collect(),
        };
        state.tables.insert(name.to_owned(), table);
    }

    /// Adds a partition, or makes it again with a new id.
    pub(crate) fn partition(&self, table: &str, name: &str, buckets: i32) {
        let mut state = self.state();
        let id = state.new_id();
        let table = state.table(table);
        table.partitions.insert(name.to_owned(), (id, buckets));
        table
            .logs
            .extend((0..buckets).map(|b| ((Some(id), b), Log::default())));
    }

    /// Gives the table a new version of its schema.
    pub(crate) fn evolve(&self, table: &str, schema: Value) {
        let mut state = self.state();
        let table = state.table(table);
        table.schema_id += 1;
        table.json["schema"] = schema.clone();
        table.schemas.insert(table.schema_id, schema);
    }

    /// Appends one batch of the rows `(id, name)` at `time` to a bucket.
    pub(crate) fn append(
        &self,
        table: &str,
        partition: Option<&str>,
        bucket: i32,
        time: i64,
        rows: &[(i64, Option<&str>)],
    ) {
        let mut state = self.state();
        let schema = state.table(table).schemas[&SCHEMA].to_string();
        let schema = Columns::parse(schema.as_bytes()).unwrap().stored();
        let ids: ArrayRef = Arc::new(rows.iter().map(|r| Some(r.0)).collect::<Int64Array>());
        let names: ArrayRef = Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>());
        let rows = RecordBatch::try_new(schema, vec![ids, names]).unwrap();
        let batch = encode(&rows, SCHEMA, Compression::Nothing).unwrap();
        state.log(table, partition, bucket).add(&batch, time);
    }

    /// The options of a connection to this server and the table `db.t`, with `more`.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let servers = format!("127.0.0.1:{}", self.port);
        let mut options: BTreeMap<String, String> = [
            ("bootstrapServers", servers.as_str()),
            ("tls", "false"),
            ("table", "db.t"),
        ]
        .iter()
        .chain(more)
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
        options.retain(|_, v| !v.is_empty());
        options
    }
}

/// Bounds of a read, by split.
pub(crate) type Offsets = BTreeMap<SplitId, SourceOffset>;
/// A row of `db.t` and the split it is from.
pub(crate) type Row = (String, i64, Option<String>);

/// Reads what is between two bounds of the source.
pub(crate) async fn read(
    source: &FlussSource,
    start: &Offsets,
    end: &Offsets,
) -> ExecResult<Vec<Row>> {
    let mut rows = Vec::new();
    for (split, to) in end {
        let from = start[split].clone();
        for unit in source
            .read_units(split.clone(), from, Some(to.clone()))
            .await?
        {
            let mut reader = source.reader(unit).await?;
            loop {
                match reader.next().await? {
                    SplitEvent::Data(batch) => {
                        let batch = batch.into_parts().0;
                        let ids = batch.column(0).as_primitive::<Int64Type>();
                        let names = batch.column(1).as_string_view();
                        rows.extend(ids.values().iter().zip(names).map(|(id, name)| {
                            (split.as_str().to_owned(), *id, name.map(str::to_owned))
                        }));
                    }
                    SplitEvent::End | SplitEvent::SplitEnd => break,
                    SplitEvent::Idle | SplitEvent::Watermark(_) => {}
                }
            }
        }
    }
    Ok(rows)
}

/// Every row of the table `db.t`, in the order of the splits and offsets.
pub(crate) async fn contents(fake: &Fake) -> Vec<Row> {
    let options = fake.options(&[("startingOffsets", "earliest")]);
    let id = SourceId(0);
    let source = FlussSource::open(id, &options, scope()).await.unwrap();
    let mut start = Offsets::new();
    for split in source.splits().await.unwrap() {
        let offset = source.initial_offset(split.clone(), true).await.unwrap();
        start.insert(split, offset);
    }
    let end = source.latest_offset(&start, &ReadLimit::All).await.unwrap();
    read(&source, &start, &end).await.unwrap()
}

/// An egress policy that lets the tests reach this machine.
pub(crate) fn scope() -> EgressScope {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    Arc::new(policy).scope(Vec::<String>::new())
}

async fn serve(mut socket: TcpStream, state: Arc<Mutex<State>>) {
    while let Ok(mut request) = next_message(&mut socket).await {
        let api = Api::of(request.get_i16()).unwrap();
        assert_eq!(request.get_i16(), 0, "the version of {api:?}");
        let id = request.get_i32();
        let (answer, idle) = answer(&mut state.lock().unwrap(), api, &request);
        if idle {
            // A server waits for rows; a short wait keeps a reader from asking all the time.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let (kind, body) = match answer {
            Ok(body) => (0, body),
            Err(code) => {
                let error = ErrorResponse {
                    error_code: code,
                    error_message: Some("private detail of the server".to_owned()),
                };
                (1, error.encode_to_vec())
            }
        };
        let mut frame = BytesMut::new();
        frame.put_i32(i32::try_from(body.len() + 5).unwrap());
        frame.put_u8(kind);
        frame.put_i32(id);
        frame.put_slice(&body);
        if socket.write_all(&frame).await.is_err() {
            return;
        }
    }
}

/// The answer to one request, and whether it is a fetch that found nothing.
fn answer(state: &mut State, api: Api, body: &Bytes) -> (Result<Vec<u8>, i32>, bool) {
    if api == Api::ApiVersions {
        let keys = [1007, 1009, 1011, 1012, 1014, 1015, 1021, 1038, 1000];
        let api_versions = keys
            .map(|api_key| ApiVersion {
                api_key,
                min_version: 0,
                max_version: 0,
            })
            .to_vec();
        return (
            Ok(ApiVersionsResponse { api_versions }.encode_to_vec()),
            false,
        );
    }
    state.calls.push(api);
    if state
        .fail
        .front()
        .is_some_and(|(failing, _)| *failing == api)
    {
        let (_, code) = state.fail.pop_front().unwrap();
        return (Err(code), false);
    }
    let mut idle = false;
    let answer = match api {
        Api::ApiVersions => unreachable!("answered above"),
        Api::Authenticate => {
            let login = AuthenticateRequest::decode(body.clone()).unwrap();
            state.logins.push((login.protocol, login.token));
            Ok(AuthenticateResponse { challenge: None }.encode_to_vec())
        }
        Api::TableInfo => {
            let call = TableInfoRequest::decode(body.clone()).unwrap();
            state.found(&call.table_path).map(|table| {
                let answer = TableInfoResponse {
                    table_id: table.id,
                    schema_id: table.schema_id,
                    table_json: table.json.to_string().into(),
                };
                answer.encode_to_vec()
            })
        }
        Api::TableSchema => {
            let call = TableSchemaRequest::decode(body.clone()).unwrap();
            state.found(&call.table_path).map(|table| {
                let schema_id = call.schema_id.unwrap_or(table.schema_id);
                let schema_json = table.schemas[&schema_id].to_string().into();
                TableSchemaResponse {
                    schema_id,
                    schema_json,
                }
                .encode_to_vec()
            })
        }
        Api::Partitions => {
            let call = PartitionsRequest::decode(body.clone()).unwrap();
            state
                .found(&call.table_path)
                .map(|table| partitions(table).encode_to_vec())
        }
        Api::Metadata => metadata(state, &MetadataRequest::decode(body.clone()).unwrap()),
        Api::ListOffsets => {
            let call = ListOffsetsRequest::decode(body.clone()).unwrap();
            Ok(offsets(state, &call).encode_to_vec())
        }
        Api::FetchLog => {
            let call = FetchLogRequest::decode(body.clone()).unwrap();
            let answer = fetch(state, &call);
            idle = answer
                .tables_resp
                .iter()
                .flat_map(|t| &t.buckets_resp)
                .all(|b| b.error_code.is_none() && b.records.as_ref().is_none_or(Bytes::is_empty));
            Ok(answer.encode_to_vec())
        }
        Api::ProduceLog => {
            let call = ProduceLogRequest::decode(body.clone()).unwrap();
            Ok(produce(state, call).encode_to_vec())
        }
    };
    (answer, idle)
}

fn partitions(table: &FakeTable) -> PartitionsResponse {
    let keys = table.json["partition_key"].as_array().unwrap();
    let info = |(name, (id, buckets)): (&String, &(i64, i32))| PartitionInfo {
        partition_id: *id,
        partition_spec: PartitionSpec {
            partition_key_values: keys
                .iter()
                .zip(name.split('$'))
                .map(|(key, value)| KeyValue {
                    key: key.as_str().unwrap().to_owned(),
                    value: value.to_owned(),
                })
                .collect(),
        },
        bucket_count: Some(*buckets),
    };
    PartitionsResponse {
        partitions_info: table.partitions.iter().map(info).collect(),
    }
}

fn metadata(state: &mut State, call: &MetadataRequest) -> Result<Vec<u8>, i32> {
    let placed = |table: &FakeTable, partition: Option<i64>| -> Vec<BucketMetadata> {
        let logs = table.logs.keys().filter(|(id, _)| *id == partition);
        logs.map(|(_, bucket_id)| BucketMetadata {
            bucket_id: *bucket_id,
            leader_id: Some(1),
        })
        .collect()
    };
    let server = ServerNode {
        node_id: 1,
        host: "127.0.0.1".to_owned(),
        port: state.port,
    };
    let mut answer = MetadataResponse {
        tablet_servers: vec![server],
        table_metadata: Vec::new(),
        partition_metadata: Vec::new(),
    };
    for path in &call.table_path {
        let table = state.found(path)?;
        answer.table_metadata.push(TableMetadata {
            table_path: path.clone(),
            table_id: table.id,
            bucket_metadata: placed(table, None),
        });
    }
    for path in &call.partitions_path {
        let name = path.partition_name.clone().unwrap();
        let table = state.found(&TablePath {
            database_name: path.database_name.clone(),
            table_name: path.table_name.clone(),
        })?;
        let (id, _) = *table.partitions.get(&name).ok_or(PARTITION_NOT_EXISTS)?;
        answer.partition_metadata.push(PartitionMetadata {
            table_id: table.id,
            partition_name: name,
            partition_id: id,
            bucket_metadata: placed(table, Some(id)),
        });
    }
    Ok(answer.encode_to_vec())
}

fn offsets(state: &mut State, call: &ListOffsetsRequest) -> ListOffsetsResponse {
    let mut one = |bucket: i32| -> Result<i64, i32> {
        let log = state.log_of(call.table_id, call.partition_id, bucket)?;
        match call.offset_type {
            0 => Ok(log.start),
            1 => Ok(log.end()),
            _ => {
                let time = call.start_timestamp.unwrap();
                if time >= FUTURE {
                    return Err(INVALID_TIMESTAMP);
                }
                let found = log.batches.iter().find(|b| b.time >= time);
                Ok(found.map_or(log.end(), |b| b.base))
            }
        }
    };
    let answer = |bucket_id: &i32| {
        let found = one(*bucket_id);
        BucketOffset {
            bucket_id: *bucket_id,
            error_code: found.err(),
            error_message: None,
            offset: found.ok(),
        }
    };
    ListOffsetsResponse {
        buckets_resp: call.bucket_id.iter().map(answer).collect(),
    }
}

fn fetch(state: &mut State, call: &FetchLogRequest) -> FetchLogResponse {
    let mut tables_resp = Vec::new();
    for table in &call.tables_req {
        let mut buckets_resp = Vec::new();
        for wanted in &table.buckets_req {
            let mut answer = FetchedBucket {
                partition_id: wanted.partition_id,
                bucket_id: wanted.bucket_id,
                error_code: None,
                error_message: None,
                high_watermark: None,
                log_start_offset: None,
                remote_log_fetch_info: None,
                records: None,
            };
            match state.log_of(table.table_id, wanted.partition_id, wanted.bucket_id) {
                Err(code) => answer.error_code = Some(code),
                Ok(log) if wanted.fetch_offset < log.start || wanted.fetch_offset > log.end() => {
                    answer.error_code = Some(OFFSET_OUT_OF_RANGE);
                }
                Ok(log) if log.remote => {
                    answer.remote_log_fetch_info = Some(RemoteLog {
                        remote_log_tablet_dir: "s3://private/log".to_owned(),
                    });
                }
                Ok(log) => {
                    let mut records = BytesMut::new();
                    for batch in log.batches.iter().filter(|b| b.next > wanted.fetch_offset) {
                        records.put_slice(&batch.bytes);
                    }
                    // As a server that cuts the answer where the budget ends.
                    records.truncate(usize::try_from(wanted.max_fetch_bytes).unwrap());
                    answer.high_watermark = Some(log.end());
                    answer.log_start_offset = Some(log.start);
                    answer.records = Some(records.freeze());
                }
            }
            buckets_resp.push(answer);
        }
        tables_resp.push(FetchedTable {
            table_id: table.table_id,
            buckets_resp,
        });
    }
    FetchLogResponse { tables_resp }
}

fn produce(state: &mut State, call: ProduceLogRequest) -> ProduceLogResponse {
    assert_eq!(call.acks, -1, "a write waits for all replicas");
    let mut buckets_resp = Vec::new();
    for bucket in call.buckets_req {
        state.produced.push(bucket.records.len());
        let log = state.log_of(call.table_id, bucket.partition_id, bucket.bucket_id);
        let base = log.map(|log| log.add(&bucket.records, 0));
        buckets_resp.push(ProducedBucket {
            partition_id: bucket.partition_id,
            bucket_id: bucket.bucket_id,
            error_code: base.err(),
            error_message: None,
            base_offset: base.ok(),
        });
    }
    ProduceLogResponse { buckets_resp }
}
