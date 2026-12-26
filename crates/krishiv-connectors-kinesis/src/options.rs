// SPDX-License-Identifier: Apache-2.0
//! The options of `format("kinesis")` for reading and for writing, and the errors of both.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivInvalidFormatOptionValue, KrishivKinesisClientError,
};
use krishiv_common::secret::{REDACTED, SecretString};
use krishiv_exec::Result;
use krishiv_store::PolicyConnector;
use serde_json::Value;

use crate::api::StreamRef;
use crate::client::{ClientConfig, Credentials, CredentialsProvider, KinesisClient};
use crate::error::KinesisError;
use crate::sequence::{Position, SequenceNumber};

/// The format's name.
pub(crate) const FORMAT: &str = "kinesis";

/// Options of the connection, for reading and writing.
const CONNECTION: [&str; 9] = [
    "streamName",
    "streamARN",
    "region",
    "endpointUrl",
    "allowHttp",
    "awsAccessKey",
    "awsSecretKey",
    "awsSessionToken",
    "requestTimeoutMs",
];

/// Options for reading only.
const READING: [&str; 7] = [
    "consumerMode",
    "consumerName",
    "startingOffsets",
    "startingTimestamp",
    "failOnDataLoss",
    "maxOffsetsPerTrigger",
    "maxRecordsPerFetch",
];

/// Options for a batch read.
const BATCH: [&str; 6] = [
    "startingOffsets",
    "startingTimestamp",
    "endingOffsets",
    "endingTimestamp",
    "failOnDataLoss",
    "maxRecordsPerFetch",
];

const STREAM_ONLY: [&str; 3] = ["consumerMode", "consumerName", "maxOffsetsPerTrigger"];

const BATCH_ONLY: [&str; 2] = ["endingOffsets", "endingTimestamp"];

/// Options for writing only.
const WRITING: [&str; 2] = ["ordered", "deliveryTimeoutMs"];

/// Options whose values never reach an error message.
const SECRET: [&str; 3] = ["awsAccessKey", "awsSecretKey", "awsSessionToken"];

/// Where a shard known at the start of the query begins, or where a batch read of it ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Start {
    Earliest,
    Latest,
    Time(i64),
    At(Position),
}

/// Where the query begins, or where a batch read ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Starting {
    /// The same in every shard.
    All(Start),
    /// By shard id.
    Shards(BTreeMap<String, Start>),
}

/// Which stream, and how to reach it.
#[derive(Debug, Clone)]
pub(crate) struct Connection {
    pub(crate) stream: StreamRef,
    pub(crate) client: ClientConfig,
    pub(crate) credentials: Option<Credentials>,
}

/// The options for reading, checked.
#[derive(Debug, Clone)]
pub(crate) struct KinesisOptions {
    pub(crate) connection: Connection,
    /// The name of the consumer for enhanced fan-out; none reads by polling.
    pub(crate) consumer: Option<String>,
    pub(crate) starting: Starting,
    pub(crate) fail_on_data_loss: bool,
    pub(crate) max_offsets_per_trigger: Option<u64>,
    pub(crate) max_records_per_fetch: usize,
}

/// The options for writing, checked.
#[derive(Debug, Clone)]
pub(crate) struct SinkOptions {
    pub(crate) connection: Connection,
    /// Records of one partition key are written one after the other.
    pub(crate) ordered: bool,
    /// How long one request's records are tried.
    pub(crate) delivery_timeout: Duration,
}

/// Refuses an option that is neither the connection's nor in `own`.
fn check_names(options: &BTreeMap<String, String>, own: &[&str], reason: &str) -> Result<()> {
    let known = |name: &str| {
        let mut all = CONNECTION.iter().chain(own);
        all.any(|k| k.eq_ignore_ascii_case(name))
    };
    if let Some(name) = options.keys().find(|name| !known(name)) {
        // The value may be a secret under a misspelled name.
        return Err(invalid(name, REDACTED, reason));
    }
    let mut seen = BTreeSet::new();
    for name in options.keys() {
        if !seen.insert(name.to_ascii_lowercase()) {
            let reason = "it is given more than once; option names ignore case";
            return Err(invalid(name, REDACTED, reason));
        }
    }
    Ok(())
}

/// Refuses the options of the other kind of read.
fn refuse(options: &BTreeMap<String, String>, others: &[&str], reason: &str) -> Result<()> {
    let other = |name: &str| others.iter().any(|o| o.eq_ignore_ascii_case(name));
    match options.iter().find(|(name, _)| other(name)) {
        Some((name, value)) => Err(invalid(name, value, reason)),
        None => Ok(()),
    }
}

/// Looks an option up; names ignore case.
fn getter<'a>(options: &'a BTreeMap<String, String>) -> impl Fn(&str) -> Option<&'a str> {
    move |name| {
        options
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

impl SinkOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        check_names(options, &WRITING, "there is no such option for writing")?;
        let get = getter(options);
        Ok(Self {
            connection: Connection::parse(&get)?,
            ordered: flag(&get, "ordered", false)?,
            delivery_timeout: timeout(&get, "deliveryTimeoutMs")?
                .unwrap_or(Duration::from_secs(120)),
        })
    }
}

impl Connection {
    fn parse<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Self> {
        let (stream, arn_region) = stream(get)?;
        let region = match (get("region"), arn_region) {
            (Some(region), Some(arn)) if region != arn => {
                return Err(invalid(
                    "region",
                    region,
                    "the stream's ARN names another region",
                ));
            }
            (Some(region), _) => region.to_owned(),
            (None, Some(arn)) => arn,
            (None, None) => {
                return Err(invalid("region", "", "it is required with `streamName`"));
            }
        };
        let mut client = ClientConfig::new(region);
        client.endpoint = get("endpointUrl").map(ToOwned::to_owned);
        client.allow_http = flag(get, "allowHttp", false)?;
        if let Some(limit) = timeout(get, "requestTimeoutMs")? {
            client.request_timeout = limit;
        }
        Ok(Self {
            stream,
            client,
            credentials: credentials(get)?,
        })
    }

    /// The client of this connection. `given` is used when the options hold no access key.
    pub(crate) fn open(
        &self,
        connector: &PolicyConnector,
        given: Option<Arc<dyn CredentialsProvider>>,
    ) -> Result<KinesisClient> {
        let credentials = match (&self.credentials, given) {
            (Some(keys), _) => Arc::new(keys.clone()) as Arc<dyn CredentialsProvider>,
            (None, Some(provider)) => provider,
            (None, None) => {
                return Err(invalid(
                    "awsAccessKey",
                    "",
                    "set it and `awsSecretKey`: there are no other credentials",
                ));
            }
        };
        KinesisClient::new(&self.client, connector, credentials)
            .map_err(|e| client_error("set up its connection", &e))
    }
}

impl KinesisOptions {
    pub(crate) fn parse(options: &BTreeMap<String, String>) -> Result<Self> {
        refuse(options, &BATCH_ONLY, "it is for a batch read only")?;
        check_names(options, &READING, "there is no such option for reading")?;
        let get = getter(options);
        let connection = Connection::parse(&get)?;
        Ok(Self {
            connection,
            consumer: consumer(&get)?,
            starting: STREAM_START.parse(&get)?,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: number(&get, "maxOffsetsPerTrigger")?,
            max_records_per_fetch: max_records_per_fetch(&get)?,
        })
    }

    /// The options of a batch read, and where it ends.
    pub(crate) fn parse_batch(options: &BTreeMap<String, String>) -> Result<(Self, Starting)> {
        refuse(options, &STREAM_ONLY, "it is for a streaming read only")?;
        check_names(options, &BATCH, "there is no such option for reading")?;
        let get = getter(options);
        let read = Self {
            connection: Connection::parse(&get)?,
            consumer: None,
            starting: BATCH_START.parse(&get)?,
            fail_on_data_loss: flag(&get, "failOnDataLoss", true)?,
            max_offsets_per_trigger: None,
            max_records_per_fetch: max_records_per_fetch(&get)?,
        };
        Ok((read, BATCH_END.parse(&get)?))
    }
}

fn max_records_per_fetch<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<usize> {
    let Some(n) = number(get, "maxRecordsPerFetch")? else {
        return Ok(10_000);
    };
    let small = usize::try_from(n).ok().filter(|n| *n <= 10_000);
    small.ok_or_else(|| {
        let reason = "it must be at most 10000";
        invalid("maxRecordsPerFetch", &n.to_string(), reason)
    })
}

/// The consumer's name when `consumerMode` is `efo`.
fn consumer<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<String>> {
    let mode = get("consumerMode").unwrap_or("polling");
    let name = get("consumerName");
    if mode.eq_ignore_ascii_case("polling") {
        return match name {
            None => Ok(None),
            Some(name) => Err(invalid(
                "consumerName",
                name,
                "it is for `consumerMode` = `efo` only",
            )),
        };
    }
    if !mode.eq_ignore_ascii_case("efo") {
        return Err(invalid(
            "consumerMode",
            mode,
            "it must be `polling` or `efo`",
        ));
    }
    let name = name.unwrap_or_default();
    let allowed = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-');
    if !(1..=128).contains(&name.len()) || !name.bytes().all(allowed) {
        return Err(invalid(
            "consumerName",
            name,
            "`consumerMode` = `efo` needs a name of 1 to 128 letters, digits, `_`, `.` or `-`",
        ));
    }
    Ok(Some(name.to_owned()))
}

/// The stream, and the region when an ARN names it.
fn stream<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<(StreamRef, Option<String>)> {
    let (option, text) = match (get("streamName"), get("streamARN")) {
        (Some(name), None) => ("streamName", name),
        (None, Some(arn)) => ("streamARN", arn),
        (Some(name), Some(_)) => {
            return Err(invalid(
                "streamName",
                name,
                "`streamARN` is set too; set one of them",
            ));
        }
        (None, None) => {
            return Err(invalid("streamName", "", "set it or `streamARN`"));
        }
    };
    let stream = StreamRef::parse(text)
        .map_err(|_| invalid(option, text, "it is not a Kinesis stream name or ARN"))?;
    match (&stream, option) {
        (StreamRef::Name(_), "streamARN") => Err(invalid(option, text, "it is not an ARN")),
        (StreamRef::Arn(_), "streamName") => {
            Err(invalid(option, text, "it is an ARN; use `streamARN`"))
        }
        (StreamRef::Name(_), _) => Ok((stream, None)),
        (StreamRef::Arn(_), _) => {
            let region = text.split(':').nth(3).map(ToOwned::to_owned);
            Ok((stream, region))
        }
    }
}

fn credentials<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<Option<Credentials>> {
    let token = get("awsSessionToken");
    match (get("awsAccessKey"), get("awsSecretKey")) {
        (Some(id), Some(secret)) => Ok(Some(Credentials {
            access_key_id: id.to_owned(),
            secret_access_key: SecretString::new(secret),
            session_token: token.map(SecretString::new),
        })),
        (Some(_), None) => Err(invalid("awsSecretKey", "", "`awsAccessKey` needs it")),
        (None, Some(_)) => Err(invalid("awsAccessKey", "", "`awsSecretKey` needs it")),
        (None, None) if token.is_some() => {
            Err(invalid("awsAccessKey", "", "`awsSessionToken` needs it"))
        }
        (None, None) => Ok(None),
    }
}

/// The options that give one side of a read.
struct Side {
    offsets: &'static str,
    timestamp: &'static str,
    /// The words the side takes, the default one first.
    words: &'static [(&'static str, Start)],
}

const STREAM_START: Side = Side {
    offsets: "startingOffsets",
    timestamp: "startingTimestamp",
    words: &[("latest", Start::Latest), ("earliest", Start::Earliest)],
};

const BATCH_START: Side = Side {
    words: &[("earliest", Start::Earliest)],
    ..STREAM_START
};

const BATCH_END: Side = Side {
    offsets: "endingOffsets",
    timestamp: "endingTimestamp",
    words: &[("latest", Start::Latest)],
};

impl Side {
    fn parse<'a>(&self, get: &impl Fn(&str) -> Option<&'a str>) -> Result<Starting> {
        let offsets = get(self.offsets);
        if let Some(text) = get(self.timestamp) {
            if offsets.is_some() {
                let reason = format!("`{}` is set too; set one of them", self.offsets);
                return Err(invalid(self.timestamp, text, &reason));
            }
            let ms = text.trim().parse::<i64>().ok().filter(|ms| *ms >= 0);
            return ms.map(|ms| Starting::All(Start::Time(ms))).ok_or_else(|| {
                invalid(self.timestamp, text, "it must be milliseconds since 1970")
            });
        }
        let default = self.words.first().map_or("", |(word, _)| *word);
        let text = offsets.map_or(default, str::trim);
        if let Some(start) = self.word(text) {
            return Ok(Starting::All(start));
        }
        let bad = || {
            let words: Vec<_> = self.words.iter().map(|(w, _)| format!("`{w}`")).collect();
            let words = words.join(", ");
            let reason = format!(
                "it must be {words} or a JSON object of shard ids, each with {words}, a sequence number or \
                 `<sequence number>:<sub-sequence number>`, as strings"
            );
            invalid(self.offsets, text, &reason)
        };
        let Ok(Value::Object(shards)) = serde_json::from_str::<Value>(text) else {
            return Err(bad());
        };
        if shards.is_empty() {
            return Err(bad());
        }
        shards
            .into_iter()
            .map(|(shard, start)| {
                let start = start
                    .as_str()
                    .and_then(|s| self.word(s).or_else(|| position(s)));
                Ok((shard, start.ok_or_else(bad)?))
            })
            .collect::<Result<_>>()
            .map(Starting::Shards)
    }

    fn word(&self, text: &str) -> Option<Start> {
        let mut words = self.words.iter();
        words
            .find(|(word, _)| text.eq_ignore_ascii_case(word))
            .map(|(_, start)| start.clone())
    }
}

fn position(text: &str) -> Option<Start> {
    let (number, sub) = text.split_once(':').unwrap_or((text, "0"));
    Some(Start::At(Position {
        sequence_number: SequenceNumber::parse(number).ok()?,
        sub_sequence_number: sub.parse().ok()?,
    }))
}

fn flag<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str, default: bool) -> Result<bool> {
    match get(name) {
        None => Ok(default),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(v) => Err(invalid(name, v, "it must be `true` or `false`")),
    }
}

/// A time in milliseconds, at most a day: a longer one could overflow the clock it is added to.
fn timeout<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<Duration>> {
    const DAY_MS: u64 = 86_400_000;
    match number(get, name)? {
        Some(ms) if ms > DAY_MS => Err(invalid(
            name,
            get(name).unwrap_or_default(),
            "it must be at most 86400000 (one day)",
        )),
        ms => Ok(ms.map(Duration::from_millis)),
    }
}

/// A number of at least 1.
fn number<'a>(get: &impl Fn(&str) -> Option<&'a str>, name: &str) -> Result<Option<u64>> {
    get(name)
        .map(|v| {
            v.trim()
                .parse::<u64>()
                .ok()
                .filter(|n| *n > 0)
                .ok_or_else(|| invalid(name, v, "it must be a whole number above 0"))
        })
        .transpose()
}

pub(crate) fn invalid(option: &str, value: &str, reason: &str) -> KrishivError {
    let value = if SECRET.iter().any(|s| s.eq_ignore_ascii_case(option)) && !value.is_empty() {
        REDACTED
    } else {
        value
    };
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{option}\""),
        format: format!("\"{FORMAT}\""),
        reason: reason.to_owned(),
    }
    .into()
}

/// The error of a call; what the service wrote goes to the log only.
pub(crate) fn client_error(operation: &str, error: &KinesisError) -> KrishivError {
    tracing::warn!(operation, detail = error.log_detail(), "Kinesis: {error}");
    KrishivKinesisClientError {
        operation: operation.to_owned(),
        reason: error.to_string(),
    }
    .into()
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<KinesisOptions> {
        let mut all = BTreeMap::from([
            ("streamname".to_owned(), "orders".to_owned()),
            ("REGION".to_owned(), "eu-west-1".to_owned()),
        ]);
        all.extend(
            options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        KinesisOptions::parse(&all)
    }

    fn only(options: &[(&str, &str)]) -> Result<KinesisOptions> {
        KinesisOptions::parse(
            &options
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }

    #[test]
    fn names_ignore_case_and_defaults_apply() {
        let o = parse(&[]).unwrap();
        assert_eq!(o.connection.stream.name(), "orders");
        assert_eq!(o.connection.client.region, "eu-west-1");
        assert_eq!(o.starting, Starting::All(Start::Latest));
        assert!(o.fail_on_data_loss && !o.connection.client.allow_http);
        assert!(o.max_offsets_per_trigger.is_none() && o.connection.credentials.is_none());
        assert_eq!(o.max_records_per_fetch, 10_000);
    }

    #[test]
    fn an_arn_brings_its_region() {
        let arn = "arn:aws:kinesis:us-east-2:123456789012:stream/orders";
        assert_eq!(
            only(&[("streamARN", arn)])
                .unwrap()
                .connection
                .client
                .region,
            "us-east-2"
        );
        assert!(only(&[("streamARN", arn), ("region", "eu-west-1")]).is_err());
        assert!(only(&[("streamName", arn), ("region", "us-east-2")]).is_err());
        assert!(only(&[("streamARN", "orders"), ("region", "us-east-2")]).is_err());
        assert!(only(&[("streamName", "orders")]).is_err());
        assert!(only(&[("region", "eu-west-1")]).is_err());
        assert!(parse(&[("streamARN", arn)]).is_err());
    }

    #[test]
    fn starting_offsets_by_shard() {
        let json = r#"{"a":"earliest","b":"LATEST","c":"17","d":"17:3"}"#;
        let Starting::Shards(shards) = parse(&[("startingOffsets", json)]).unwrap().starting else {
            panic!("by shard");
        };
        let at = |sub| {
            Start::At(Position {
                sequence_number: SequenceNumber::parse("17").unwrap(),
                sub_sequence_number: sub,
            })
        };
        assert_eq!(shards["a"], Start::Earliest);
        assert_eq!(shards["b"], Start::Latest);
        assert_eq!(shards["c"], at(0));
        assert_eq!(shards["d"], at(3));
        for bad in [
            "",
            "17",
            "{}",
            "[]",
            r#"{"a":17}"#,
            r#"{"a":"x"}"#,
            r#"{"a":"1:-1"}"#,
        ] {
            assert!(parse(&[("startingOffsets", bad)]).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_starting_time_is_milliseconds() {
        let o = parse(&[("startingTimestamp", "1700000000000")]).unwrap();
        assert_eq!(o.starting, Starting::All(Start::Time(1_700_000_000_000)));
        assert!(parse(&[("startingTimestamp", "-1")]).is_err());
        assert!(parse(&[("startingTimestamp", "1"), ("startingOffsets", "latest")]).is_err());
    }

    #[test]
    fn fan_out_needs_a_consumer_name() {
        assert_eq!(
            parse(&[("consumerMode", "Polling")]).unwrap().consumer,
            None
        );
        let o = parse(&[("consumerMode", "EFO"), ("consumerName", "krishiv-1")]).unwrap();
        assert_eq!(o.consumer.as_deref(), Some("krishiv-1"));
        for bad in [
            &[("consumerMode", "efo")][..],
            &[("consumerMode", "efo"), ("consumerName", "a b")],
            &[("consumerName", "a")],
        ] {
            let error = parse(bad).unwrap_err().to_string();
            assert!(error.contains("consumerName"), "{error}");
        }
    }

    #[test]
    fn bad_values_name_the_option() {
        for (option, value) in [
            ("failOnDataLoss", "yes"),
            ("allowHttp", "1"),
            ("maxOffsetsPerTrigger", "0"),
            ("maxRecordsPerFetch", "10001"),
            ("requestTimeoutMs", "x"),
            ("requestTimeoutMs", "86400001"),
            ("consumerMode", "push"),
        ] {
            let error = parse(&[(option, value)]).unwrap_err().to_string();
            assert!(error.contains(option) && error.contains(value), "{error}");
        }
    }

    #[test]
    fn writing_has_its_own_options() {
        let sink = |name: &str, value: &str| {
            SinkOptions::parse(&BTreeMap::from([
                ("streamName".to_owned(), "orders".to_owned()),
                ("region".to_owned(), "eu-west-1".to_owned()),
                (name.to_owned(), value.to_owned()),
            ]))
        };
        let o = sink("allowHttp", "false").unwrap();
        assert!(!o.ordered);
        assert_eq!(o.delivery_timeout, Duration::from_secs(120));
        assert!(sink("ORDERED", "true").unwrap().ordered);
        assert_eq!(
            sink("deliveryTimeoutMs", "5").unwrap().delivery_timeout,
            Duration::from_millis(5)
        );
        assert!(sink("deliveryTimeoutMs", "0").is_err());
        assert!(sink("deliveryTimeoutMs", "18446744073709551615").is_err());
        let error = sink("startingOffsets", "latest").unwrap_err().to_string();
        assert!(error.contains("for writing"), "{error}");
        let error = parse(&[("ordered", "true")]).unwrap_err().to_string();
        assert!(error.contains("for reading"), "{error}");
    }

    #[test]
    fn an_option_given_twice_in_different_case_is_refused() {
        for name in ["REGION", "awssecretkey"] {
            let options = [("region", "a"), ("awsSecretKey", "b"), (name, "hunter2")];
            let options = options.map(|(k, v)| (k.to_owned(), v.to_owned()));
            let options = BTreeMap::from(options);
            for error in [
                KinesisOptions::parse(&options).unwrap_err().to_string(),
                SinkOptions::parse(&options).unwrap_err().to_string(),
            ] {
                assert!(error.contains("more than once"), "{error}");
                assert!(!error.contains("hunter2"), "{error}");
            }
        }
    }

    #[test]
    fn unknown_options_and_secrets_do_not_show_values() {
        let error = parse(&[("awsSecretKye", "hunter2")])
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("awsSecretKye") && !error.contains("hunter2"),
            "{error}"
        );
        let error = parse(&[("awsAccessKey", "AKID")]).unwrap_err().to_string();
        assert!(
            error.contains("awsSecretKey") && !error.contains("AKID"),
            "{error}"
        );
        assert!(parse(&[("awsSecretKey", "x")]).is_err());
        assert!(parse(&[("awsSessionToken", "x")]).is_err());
        let o = parse(&[("awsAccessKey", "AKID"), ("awsSecretKey", "hunter2")]).unwrap();
        assert!(!format!("{o:?}").contains("hunter2"));
    }
}
