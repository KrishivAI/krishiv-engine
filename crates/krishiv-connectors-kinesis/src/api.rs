// SPDX-License-Identifier: Apache-2.0
//! The calls of the Kinesis Data Streams API that the connector makes, and what they answer.

use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::client::KinesisClient;
use crate::error::KinesisError;
use crate::sequence::SequenceNumber;
use crate::shards::{HashKeyRange, Shard};
use crate::subscription::Subscription;

/// `ListShards` returns up to 1,000 shards in a page; the largest streams have some 20,000.
const MAX_SHARD_PAGES: usize = 1_000;
/// The most records one `PutRecords` request may have.
pub const MAX_PUT_RECORDS: usize = 500;

/// Which stream a call is about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamRef {
    /// A stream of the caller's account.
    Name(String),
    /// Any stream the caller may use.
    Arn(String),
}

impl StreamRef {
    /// Reads a stream name or ARN.
    ///
    /// # Errors
    /// [`KinesisError::Config`] when `text` is neither.
    pub fn parse(text: &str) -> Result<Self, KinesisError> {
        let is_name = |name: &str| {
            (1..=128).contains(&name.len())
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        };
        if is_name(text) {
            return Ok(Self::Name(text.to_owned()));
        }
        // arn:<partition>:kinesis:<region>:<account>:stream/<name>
        let parts: Vec<&str> = text.split(':').collect();
        if let ["arn", partition, "kinesis", region, account, resource] = parts.as_slice()
            && !partition.is_empty()
            && !region.is_empty()
            && account.len() == 12
            && account.bytes().all(|b| b.is_ascii_digit())
            && resource.strip_prefix("stream/").is_some_and(is_name)
        {
            return Ok(Self::Arn(text.to_owned()));
        }
        Err(KinesisError::Config(
            "the stream is neither a stream name nor a stream ARN",
        ))
    }

    /// The name of the stream.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Name(name) => name,
            Self::Arn(arn) => arn.rsplit('/').next().unwrap_or(arn),
        }
    }

    fn body(&self, mut body: Value) -> Value {
        let (key, value) = match self {
            Self::Name(name) => ("StreamName", name),
            Self::Arn(arn) => ("StreamARN", arn),
        };
        body[key] = Value::from(value.as_str());
        body
    }

    /// The body of a call that names the stream by its iterator, and takes an ARN besides.
    fn body_by_iterator(&self, body: Value) -> Value {
        match self {
            Self::Name(_) => body,
            Self::Arn(_) => self.body(body),
        }
    }
}

/// What `DescribeStreamSummary` says of a stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSummary {
    /// The ARN.
    pub arn: String,
    /// `ACTIVE`, `UPDATING`, `CREATING` or `DELETING`.
    pub status: String,
    /// How long the stream keeps a record.
    pub retention_hours: u64,
    /// The largest record the stream takes, data and partition key together, in bytes.
    pub max_record_bytes: usize,
}

/// The largest record of a stream whose limit was not raised, in KiB.
const DEFAULT_RECORD_KIB: u64 = 1024;

/// Where a shard iterator starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IteratorStart {
    /// At the oldest record.
    TrimHorizon,
    /// After the newest record.
    Latest,
    /// At the first record that arrived at or after this time, in milliseconds since 1970.
    AtTimestamp(i64),
    /// At this record.
    At(SequenceNumber),
    /// After this record.
    After(SequenceNumber),
}

/// One record of a shard, as it is stored: a producer library aggregate is not unpacked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// `SequenceNumber`.
    pub sequence_number: SequenceNumber,
    /// `PartitionKey`.
    pub partition_key: String,
    /// `Data`.
    pub data: Bytes,
    /// `ApproximateArrivalTimestamp`, in milliseconds since 1970.
    pub arrival_ms: Option<i64>,
}

/// What `GetRecords` answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordsPage {
    /// The records, which can be none although the shard has more.
    pub records: Vec<Record>,
    /// The iterator to go on with; none at the end of a closed shard.
    pub next: Option<String>,
    /// How far the page is behind the end of the shard; 0 at the end.
    pub millis_behind_latest: Option<u64>,
}

/// One record to write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutRecord {
    /// `Data`.
    pub data: Bytes,
    /// `PartitionKey`.
    pub partition_key: String,
    /// `ExplicitHashKey`: the hash key to use in place of the partition key's.
    pub explicit_hash_key: Option<u128>,
}

/// What became of one record of a `PutRecords` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutOutcome {
    /// It was written.
    Written {
        /// The shard it is in.
        shard_id: String,
        /// Its sequence number.
        sequence_number: SequenceNumber,
    },
    /// It was not written; the service's error code says why.
    Failed(String),
}

impl KinesisClient {
    /// `DescribeStreamSummary`.
    ///
    /// # Errors
    /// [`KinesisError`].
    pub async fn describe_stream(&self, stream: &StreamRef) -> Result<StreamSummary, KinesisError> {
        let mut answer = self
            .call("DescribeStreamSummary", &stream.body(json!({})))
            .await?;
        let summary = object(&mut answer, "StreamDescriptionSummary")?;
        Ok(StreamSummary {
            arn: take_text(summary, "StreamARN")?,
            status: take_text(summary, "StreamStatus")?,
            retention_hours: summary["RetentionPeriodHours"]
                .as_u64()
                .ok_or(KinesisError::Protocol("it has no RetentionPeriodHours"))?,
            max_record_bytes: summary["MaxRecordSizeInKiB"]
                .as_u64()
                .unwrap_or(DEFAULT_RECORD_KIB)
                .checked_mul(1024)
                .and_then(|bytes| usize::try_from(bytes).ok())
                .ok_or(KinesisError::Protocol(
                    "its MaxRecordSizeInKiB is too large",
                ))?,
        })
    }

    /// `ListShards`, all pages: every shard that still holds records, closed ones included.
    ///
    /// # Errors
    /// [`KinesisError`].
    pub async fn list_shards(&self, stream: &StreamRef) -> Result<Vec<Shard>, KinesisError> {
        let mut shards = Vec::new();
        let mut body = stream.body(json!({}));
        for _ in 0..MAX_SHARD_PAGES {
            let mut page = self.call("ListShards", &body).await?;
            for shard in take_list(&mut page, "Shards")? {
                shards.push(read_shard(shard)?);
            }
            match take_optional_text(&mut page, "NextToken")? {
                // The token names the stream, and the API refuses the name besides it.
                Some(token) => body = json!({ "NextToken": token }),
                None => return Ok(shards),
            }
        }
        Err(KinesisError::Protocol(
            "the list of shards does not come to an end",
        ))
    }

    /// `GetShardIterator`. An iterator is good for one call within five minutes.
    ///
    /// # Errors
    /// [`KinesisError`].
    pub async fn shard_iterator(
        &self,
        stream: &StreamRef,
        shard_id: &str,
        start: &IteratorStart,
    ) -> Result<String, KinesisError> {
        let mut body = stream.body(json!({ "ShardId": shard_id }));
        let kind = set_start(&mut body, start, "StartingSequenceNumber")?;
        body["ShardIteratorType"] = kind.into();
        let mut answer = self.call("GetShardIterator", &body).await?;
        take_text(&mut answer, "ShardIterator")
    }

    /// `GetRecords`: up to `limit` records (at most 10,000) and 10 MB.
    ///
    /// # Errors
    /// [`KinesisError`]; its code is `ExpiredIteratorException` when `iterator` is too old.
    pub async fn get_records(
        &self,
        stream: &StreamRef,
        iterator: &str,
        limit: usize,
    ) -> Result<RecordsPage, KinesisError> {
        let limit = limit.clamp(1, 10_000);
        let body = json!({ "ShardIterator": iterator, "Limit": limit });
        let mut answer = self
            .call("GetRecords", &stream.body_by_iterator(body))
            .await?;
        read_page(&mut answer, "NextShardIterator")
    }

    /// `DescribeStreamConsumer`: the consumer's ARN and whether it can read yet; `None` when it is not registered.
    pub(crate) async fn describe_consumer(
        &self,
        stream_arn: &str,
        name: &str,
    ) -> Result<Option<(String, bool)>, KinesisError> {
        let body = json!({ "StreamARN": stream_arn, "ConsumerName": name });
        let mut answer = match self.call("DescribeStreamConsumer", &body).await {
            Ok(answer) => answer,
            Err(e) if e.code() == Some("ResourceNotFoundException") => return Ok(None),
            Err(e) => return Err(e),
        };
        let consumer = object(&mut answer, "ConsumerDescription")?;
        let active = consumer["ConsumerStatus"] == "ACTIVE";
        Ok(Some((take_text(consumer, "ConsumerARN")?, active)))
    }

    /// `RegisterStreamConsumer`. That another query registered the same name just now is no error.
    pub(crate) async fn register_consumer(
        &self,
        stream_arn: &str,
        name: &str,
    ) -> Result<(), KinesisError> {
        let body = json!({ "StreamARN": stream_arn, "ConsumerName": name });
        match self.call("RegisterStreamConsumer", &body).await {
            Err(e) if e.code() != Some("ResourceInUseException") => Err(e),
            _ => Ok(()),
        }
    }

    /// `SubscribeToShard`: the service pushes the shard's records from `start` on.
    pub(crate) async fn subscribe(
        &self,
        consumer_arn: &str,
        shard_id: &str,
        start: &IteratorStart,
    ) -> Result<Subscription, KinesisError> {
        let mut position = json!({});
        let kind = set_start(&mut position, start, "SequenceNumber")?;
        position["Type"] = kind.into();
        let body = json!({
            "ConsumerARN": consumer_arn,
            "ShardId": shard_id,
            "StartingPosition": position,
        });
        self.open_subscription(&body).await
    }

    /// `PutRecords`: writes up to [`MAX_PUT_RECORDS`] records and says for each, in order, what became of it.
    ///
    /// A request that is sent again after a lost answer writes its records twice.
    ///
    /// # Errors
    /// [`KinesisError`] when the request as a whole failed. Single records can fail in a request that succeeds.
    pub async fn put_records(
        &self,
        stream: &StreamRef,
        records: &[PutRecord],
    ) -> Result<Vec<PutOutcome>, KinesisError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        if records.len() > MAX_PUT_RECORDS {
            return Err(KinesisError::Config(
                "one request can write 500 records at most",
            ));
        }
        let entries: Vec<Value> = records.iter().map(put_entry).collect();
        let body = stream.body(json!({ "Records": entries }));
        let mut answer = self.call("PutRecords", &body).await?;
        let outcomes = take_list(&mut answer, "Records")?;
        if outcomes.len() != records.len() {
            return Err(KinesisError::Protocol(
                "it does not have one result for each record",
            ));
        }
        outcomes.into_iter().map(read_outcome).collect()
    }
}

/// Writes where to start into `body`, the sequence number under `number_name`. Returns the name of the kind.
fn set_start(
    body: &mut Value,
    start: &IteratorStart,
    number_name: &str,
) -> Result<&'static str, KinesisError> {
    Ok(match start {
        IteratorStart::TrimHorizon => "TRIM_HORIZON",
        IteratorStart::Latest => "LATEST",
        IteratorStart::AtTimestamp(ms) => {
            body["Timestamp"] = seconds(*ms)?;
            "AT_TIMESTAMP"
        }
        IteratorStart::At(number) => {
            body[number_name] = number.as_str().into();
            "AT_SEQUENCE_NUMBER"
        }
        IteratorStart::After(number) => {
            body[number_name] = number.as_str().into();
            "AFTER_SEQUENCE_NUMBER"
        }
    })
}

fn read_page(from: &mut Value, next: &str) -> Result<RecordsPage, KinesisError> {
    let records = take_list(from, "Records")?;
    Ok(RecordsPage {
        records: records
            .into_iter()
            .map(read_record)
            .collect::<Result<_, _>>()?,
        next: take_optional_text(from, next)?,
        millis_behind_latest: from["MillisBehindLatest"].as_u64(),
    })
}

/// The page of a `SubscribeToShardEvent`. Its `next` is none at the end of the shard, as in `GetRecords`.
pub(crate) fn read_event(mut event: Value) -> Result<RecordsPage, KinesisError> {
    let mut page = read_page(&mut event, "ContinuationSequenceNumber")?;
    // The service names the child shards only at the end of the shard.
    if event["ChildShards"]
        .as_array()
        .is_some_and(|c| !c.is_empty())
    {
        page.next = None;
    }
    Ok(page)
}

fn put_entry(record: &PutRecord) -> Value {
    let mut entry = Map::new();
    entry.insert(
        "Data".to_owned(),
        BASE64_STANDARD.encode(&record.data).into(),
    );
    entry.insert(
        "PartitionKey".to_owned(),
        record.partition_key.as_str().into(),
    );
    if let Some(key) = record.explicit_hash_key {
        entry.insert("ExplicitHashKey".to_owned(), key.to_string().into());
    }
    Value::Object(entry)
}

fn read_outcome(mut entry: Value) -> Result<PutOutcome, KinesisError> {
    if let Some(code) = take_optional_text(&mut entry, "ErrorCode")? {
        return Ok(PutOutcome::Failed(code));
    }
    Ok(PutOutcome::Written {
        sequence_number: read_sequence_number(&entry)?,
        shard_id: take_text(&mut entry, "ShardId")?,
    })
}

fn read_shard(mut shard: Value) -> Result<Shard, KinesisError> {
    let key = |name: &str| {
        let text = shard["HashKeyRange"][name].as_str();
        text.and_then(|t| t.parse::<u128>().ok())
            .ok_or(KinesisError::Protocol("a shard has no hash key range"))
    };
    let range = HashKeyRange {
        start: key("StartingHashKey")?,
        end: key("EndingHashKey")?,
    };
    Ok(Shard {
        range,
        id: take_text(&mut shard, "ShardId")?,
        parent: take_optional_text(&mut shard, "ParentShardId")?,
        adjacent_parent: take_optional_text(&mut shard, "AdjacentParentShardId")?,
    })
}

fn read_record(mut record: Value) -> Result<Record, KinesisError> {
    let data = record["Data"]
        .as_str()
        .and_then(|text| BASE64_STANDARD.decode(text).ok())
        .ok_or(KinesisError::Protocol("the data of a record is not base64"))?;
    Ok(Record {
        sequence_number: read_sequence_number(&record)?,
        data: data.into(),
        arrival_ms: record["ApproximateArrivalTimestamp"]
            .as_f64()
            .and_then(milliseconds),
        partition_key: take_text(&mut record, "PartitionKey")?,
    })
}

fn read_sequence_number(from: &Value) -> Result<SequenceNumber, KinesisError> {
    from["SequenceNumber"]
        .as_str()
        .and_then(|text| SequenceNumber::parse(text).ok())
        .ok_or(KinesisError::Protocol(
            "a record has no valid sequence number",
        ))
}

/// A time as the API writes it (seconds with a fraction), in milliseconds.
fn milliseconds(seconds: f64) -> Option<i64> {
    // Formatting rounds to the nearest millisecond, which the binary fraction is only close to.
    format!("{seconds:.3}").replace('.', "").parse().ok()
}

/// Milliseconds since 1970 as the API reads a time. A time before 1970 is 1970: no record is older.
fn seconds(ms: i64) -> Result<Value, KinesisError> {
    let ms = ms.max(0);
    serde_json::from_str(&format!("{}.{:03}", ms / 1000, ms % 1000))
        .map_err(|_| KinesisError::Config("the timestamp is out of range"))
}

/// The object `name` of an answer, which can be any JSON value.
fn object<'a>(from: &'a mut Value, name: &str) -> Result<&'a mut Value, KinesisError> {
    from.get_mut(name)
        .filter(|value| value.is_object())
        .ok_or(KinesisError::Protocol("an object is missing"))
}

fn take_list(from: &mut Value, name: &str) -> Result<Vec<Value>, KinesisError> {
    match from.get_mut(name).map(Value::take) {
        Some(Value::Array(list)) => Ok(list),
        _ => Err(KinesisError::Protocol("a list is missing")),
    }
}

/// The text `name`, none when the answer leaves it out or gives null.
fn take_optional_text(from: &mut Value, name: &str) -> Result<Option<String>, KinesisError> {
    match from.get_mut(name).map(Value::take) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) if !text.is_empty() => Ok(Some(text)),
        _ => Err(KinesisError::Protocol(
            "a text field is empty or not a text",
        )),
    }
}

fn take_text(from: &mut Value, name: &str) -> Result<String, KinesisError> {
    take_optional_text(from, name)?.ok_or(KinesisError::Protocol("a text field is missing"))
}

#[cfg(test)]
mod tests;
