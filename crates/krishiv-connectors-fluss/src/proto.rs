// SPDX-License-Identifier: Apache-2.0
//! The messages of the Fluss protocol that this client uses, written by hand from `FlussApi.proto` of Apache Fluss.
//!
//! The protocol is proto2: a `required` field is written also when it is zero, because the server refuses a message
//! without it.

use bytes::Bytes;

/// The number of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i16)]
#[expect(
    clippy::enum_variant_names,
    reason = "`ApiVersions` is the Fluss protocol's name of the call"
)]
pub(crate) enum Api {
    ApiVersions = 1000,
    TableInfo = 1007,
    Partitions = 1009,
    TableSchema = 1011,
    Metadata = 1012,
    ProduceLog = 1014,
    FetchLog = 1015,
    ListOffsets = 1021,
    Authenticate = 1038,
}

impl Api {
    /// The call with this number, for the fake server.
    #[cfg(test)]
    pub(crate) fn of(key: i16) -> Option<Self> {
        [
            Self::ApiVersions,
            Self::TableInfo,
            Self::Partitions,
            Self::TableSchema,
            Self::Metadata,
            Self::ProduceLog,
            Self::FetchLog,
            Self::ListOffsets,
            Self::Authenticate,
        ]
        .into_iter()
        .find(|api| *api as i16 == key)
    }
}

/// A request and the answer that belongs to it.
pub(crate) trait Call: prost::Message {
    const API: Api;
    type Answer: prost::Message + Default;
}

macro_rules! call {
    ($request:ty, $api:ident, $answer:ty) => {
        impl Call for $request {
            const API: Api = Api::$api;
            type Answer = $answer;
        }
    };
}

call!(ApiVersionsRequest, ApiVersions, ApiVersionsResponse);
call!(AuthenticateRequest, Authenticate, AuthenticateResponse);
call!(MetadataRequest, Metadata, MetadataResponse);
call!(TableInfoRequest, TableInfo, TableInfoResponse);
call!(TableSchemaRequest, TableSchema, TableSchemaResponse);
call!(PartitionsRequest, Partitions, PartitionsResponse);
call!(ListOffsetsRequest, ListOffsets, ListOffsetsResponse);
call!(FetchLogRequest, FetchLog, FetchLogResponse);
call!(ProduceLogRequest, ProduceLog, ProduceLogResponse);

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ErrorResponse {
    #[prost(int32, required, tag = "1")]
    pub(crate) error_code: i32,
    #[prost(string, optional, tag = "2")]
    pub(crate) error_message: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ApiVersionsRequest {
    #[prost(string, required, tag = "1")]
    pub(crate) client_software_name: String,
    #[prost(string, required, tag = "2")]
    pub(crate) client_software_version: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ApiVersion {
    #[prost(int32, required, tag = "1")]
    pub(crate) api_key: i32,
    #[prost(int32, required, tag = "2")]
    pub(crate) min_version: i32,
    #[prost(int32, required, tag = "3")]
    pub(crate) max_version: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ApiVersionsResponse {
    #[prost(message, repeated, tag = "1")]
    pub(crate) api_versions: Vec<ApiVersion>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct AuthenticateRequest {
    #[prost(string, required, tag = "1")]
    pub(crate) protocol: String,
    #[prost(bytes = "bytes", required, tag = "2")]
    pub(crate) token: Bytes,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct AuthenticateResponse {
    #[prost(bytes = "bytes", optional, tag = "1")]
    pub(crate) challenge: Option<Bytes>,
}

#[derive(Clone, PartialEq, Eq, Hash, prost::Message)]
pub(crate) struct TablePath {
    #[prost(string, required, tag = "1")]
    pub(crate) database_name: String,
    #[prost(string, required, tag = "2")]
    pub(crate) table_name: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PhysicalTablePath {
    #[prost(string, required, tag = "1")]
    pub(crate) database_name: String,
    #[prost(string, required, tag = "2")]
    pub(crate) table_name: String,
    #[prost(string, optional, tag = "3")]
    pub(crate) partition_name: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct MetadataRequest {
    #[prost(message, repeated, tag = "1")]
    pub(crate) table_path: Vec<TablePath>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) partitions_path: Vec<PhysicalTablePath>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ServerNode {
    #[prost(int32, required, tag = "1")]
    pub(crate) node_id: i32,
    #[prost(string, required, tag = "2")]
    pub(crate) host: String,
    #[prost(int32, required, tag = "3")]
    pub(crate) port: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct BucketMetadata {
    #[prost(int32, required, tag = "1")]
    pub(crate) bucket_id: i32,
    #[prost(int32, optional, tag = "2")]
    pub(crate) leader_id: Option<i32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TableMetadata {
    #[prost(message, required, tag = "1")]
    pub(crate) table_path: TablePath,
    #[prost(int64, required, tag = "2")]
    pub(crate) table_id: i64,
    #[prost(message, repeated, tag = "5")]
    pub(crate) bucket_metadata: Vec<BucketMetadata>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PartitionMetadata {
    #[prost(int64, required, tag = "1")]
    pub(crate) table_id: i64,
    #[prost(string, required, tag = "2")]
    pub(crate) partition_name: String,
    #[prost(int64, required, tag = "3")]
    pub(crate) partition_id: i64,
    #[prost(message, repeated, tag = "4")]
    pub(crate) bucket_metadata: Vec<BucketMetadata>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct MetadataResponse {
    #[prost(message, repeated, tag = "2")]
    pub(crate) tablet_servers: Vec<ServerNode>,
    #[prost(message, repeated, tag = "3")]
    pub(crate) table_metadata: Vec<TableMetadata>,
    #[prost(message, repeated, tag = "4")]
    pub(crate) partition_metadata: Vec<PartitionMetadata>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TableInfoRequest {
    #[prost(message, required, tag = "1")]
    pub(crate) table_path: TablePath,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TableInfoResponse {
    #[prost(int64, required, tag = "1")]
    pub(crate) table_id: i64,
    #[prost(int32, required, tag = "2")]
    pub(crate) schema_id: i32,
    #[prost(bytes = "bytes", required, tag = "3")]
    pub(crate) table_json: Bytes,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TableSchemaRequest {
    #[prost(message, required, tag = "1")]
    pub(crate) table_path: TablePath,
    #[prost(int32, optional, tag = "2")]
    pub(crate) schema_id: Option<i32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TableSchemaResponse {
    #[prost(int32, required, tag = "1")]
    pub(crate) schema_id: i32,
    #[prost(bytes = "bytes", required, tag = "2")]
    pub(crate) schema_json: Bytes,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct KeyValue {
    #[prost(string, required, tag = "1")]
    pub(crate) key: String,
    #[prost(string, required, tag = "2")]
    pub(crate) value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PartitionSpec {
    #[prost(message, repeated, tag = "1")]
    pub(crate) partition_key_values: Vec<KeyValue>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PartitionInfo {
    #[prost(int64, required, tag = "1")]
    pub(crate) partition_id: i64,
    #[prost(message, required, tag = "2")]
    pub(crate) partition_spec: PartitionSpec,
    #[prost(int32, optional, tag = "4")]
    pub(crate) bucket_count: Option<i32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PartitionsRequest {
    #[prost(message, required, tag = "1")]
    pub(crate) table_path: TablePath,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct PartitionsResponse {
    #[prost(message, repeated, tag = "1")]
    pub(crate) partitions_info: Vec<PartitionInfo>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ListOffsetsRequest {
    #[prost(int32, required, tag = "1")]
    pub(crate) follower_server_id: i32,
    #[prost(int32, required, tag = "2")]
    pub(crate) offset_type: i32,
    #[prost(int64, required, tag = "3")]
    pub(crate) table_id: i64,
    #[prost(int64, optional, tag = "4")]
    pub(crate) partition_id: Option<i64>,
    #[prost(int32, repeated, tag = "5")]
    pub(crate) bucket_id: Vec<i32>,
    #[prost(int64, optional, tag = "6")]
    pub(crate) start_timestamp: Option<i64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct BucketOffset {
    #[prost(int32, required, tag = "1")]
    pub(crate) bucket_id: i32,
    #[prost(int32, optional, tag = "2")]
    pub(crate) error_code: Option<i32>,
    #[prost(string, optional, tag = "3")]
    pub(crate) error_message: Option<String>,
    #[prost(int64, optional, tag = "4")]
    pub(crate) offset: Option<i64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ListOffsetsResponse {
    #[prost(message, repeated, tag = "1")]
    pub(crate) buckets_resp: Vec<BucketOffset>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchBucket {
    #[prost(int64, optional, tag = "1")]
    pub(crate) partition_id: Option<i64>,
    #[prost(int32, required, tag = "2")]
    pub(crate) bucket_id: i32,
    #[prost(int64, required, tag = "3")]
    pub(crate) fetch_offset: i64,
    #[prost(int32, required, tag = "4")]
    pub(crate) max_fetch_bytes: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchTable {
    #[prost(int64, required, tag = "1")]
    pub(crate) table_id: i64,
    #[prost(bool, required, tag = "2")]
    pub(crate) projection_pushdown_enabled: bool,
    #[prost(message, repeated, tag = "4")]
    pub(crate) buckets_req: Vec<FetchBucket>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchLogRequest {
    #[prost(int32, required, tag = "1")]
    pub(crate) follower_server_id: i32,
    #[prost(int32, required, tag = "2")]
    pub(crate) max_bytes: i32,
    #[prost(message, repeated, tag = "3")]
    pub(crate) tables_req: Vec<FetchTable>,
    #[prost(int32, optional, tag = "4")]
    pub(crate) max_wait_ms: Option<i32>,
    #[prost(int32, optional, tag = "5")]
    pub(crate) min_bytes: Option<i32>,
}

/// Where the segments of a bucket are that are no longer on the server's disk. The client only sees that there are any.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct RemoteLog {
    #[prost(string, required, tag = "1")]
    pub(crate) remote_log_tablet_dir: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchedBucket {
    #[prost(int64, optional, tag = "1")]
    pub(crate) partition_id: Option<i64>,
    #[prost(int32, required, tag = "2")]
    pub(crate) bucket_id: i32,
    #[prost(int32, optional, tag = "3")]
    pub(crate) error_code: Option<i32>,
    #[prost(string, optional, tag = "4")]
    pub(crate) error_message: Option<String>,
    #[prost(int64, optional, tag = "5")]
    pub(crate) high_watermark: Option<i64>,
    #[prost(int64, optional, tag = "6")]
    pub(crate) log_start_offset: Option<i64>,
    #[prost(message, optional, tag = "7")]
    pub(crate) remote_log_fetch_info: Option<RemoteLog>,
    #[prost(bytes = "bytes", optional, tag = "8")]
    pub(crate) records: Option<Bytes>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchedTable {
    #[prost(int64, required, tag = "1")]
    pub(crate) table_id: i64,
    #[prost(message, repeated, tag = "2")]
    pub(crate) buckets_resp: Vec<FetchedBucket>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct FetchLogResponse {
    #[prost(message, repeated, tag = "1")]
    pub(crate) tables_resp: Vec<FetchedTable>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ProduceBucket {
    #[prost(int64, optional, tag = "1")]
    pub(crate) partition_id: Option<i64>,
    #[prost(int32, required, tag = "2")]
    pub(crate) bucket_id: i32,
    #[prost(bytes = "bytes", required, tag = "3")]
    pub(crate) records: Bytes,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ProduceLogRequest {
    #[prost(int32, required, tag = "1")]
    pub(crate) acks: i32,
    #[prost(int64, required, tag = "2")]
    pub(crate) table_id: i64,
    #[prost(int32, required, tag = "3")]
    pub(crate) timeout_ms: i32,
    #[prost(message, repeated, tag = "4")]
    pub(crate) buckets_req: Vec<ProduceBucket>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ProducedBucket {
    #[prost(int64, optional, tag = "1")]
    pub(crate) partition_id: Option<i64>,
    #[prost(int32, required, tag = "2")]
    pub(crate) bucket_id: i32,
    #[prost(int32, optional, tag = "3")]
    pub(crate) error_code: Option<i32>,
    #[prost(string, optional, tag = "4")]
    pub(crate) error_message: Option<String>,
    #[prost(int64, optional, tag = "5")]
    pub(crate) base_offset: Option<i64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ProduceLogResponse {
    #[prost(message, repeated, tag = "1")]
    pub(crate) buckets_resp: Vec<ProducedBucket>,
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn a_zero_of_a_required_field_is_written() {
        let bucket = FetchBucket::default();
        assert_eq!(bucket.encode_to_vec(), [0x10, 0, 0x18, 0, 0x20, 0]);
    }

    #[test]
    fn repeated_numbers_are_packed() {
        let request = ListOffsetsRequest {
            follower_server_id: 1,
            bucket_id: vec![3, 4],
            ..Default::default()
        };
        let bytes = request.encode_to_vec();
        assert!(bytes.ends_with(&[0x2a, 2, 3, 4]), "{bytes:?}");
    }
}
