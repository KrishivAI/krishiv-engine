// SPDX-License-Identifier: Apache-2.0
//! The source against the fake server: epochs, replay, faults and messages that are gone.
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, TimestampMicrosecondType};
use krishiv_store::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::source::SplitEvent;
use krishiv_types::batch::Batch;

use super::*;
use crate::fake::{DAY, FakeNats, STREAM, Step, open_scope};

const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const MAY_LOSE: (&str, &str) = ("failOnDataLoss", "false");
const TWO_A_PAGE: (&str, &str) = ("maxRecordsPerFetch", "2");

fn add(fake: &FakeNats, numbers: std::ops::RangeInclusive<u64>) {
    for n in numbers {
        fake.add("orders.new", &format!("v{n}"), &[]);
    }
}

async fn filled(n: u64) -> FakeNats {
    let fake = FakeNats::start().await;
    add(&fake, 1..=n);
    fake
}

fn source(fake: &FakeNats, more: &[(&str, &str)]) -> NatsSource {
    NatsSource::try_new(SourceId(1), &fake.options(more), open_scope()).unwrap()
}

async fn start(source: &NatsSource) -> SourceOffset {
    let split = SplitId::new(STREAM);
    source.initial_offset(split, true).await.unwrap()
}

async fn cut_by(
    source: &NatsSource,
    from: &SourceOffset,
    limit: ReadLimit,
) -> Result<SourceOffset> {
    let start = BTreeMap::from([(SplitId::new(STREAM), from.clone())]);
    let mut end = source.latest_offset(&start, &limit).await?;
    Ok(end.remove(&SplitId::new(STREAM)).unwrap())
}

async fn cut(source: &NatsSource, from: &SourceOffset) -> SourceOffset {
    cut_by(source, from, ReadLimit::SourceDefault)
        .await
        .unwrap()
}

async fn batches(
    source: &NatsSource,
    from: &SourceOffset,
    to: &SourceOffset,
) -> Result<Vec<Batch>> {
    let split = SplitId::new(STREAM);
    let units = source
        .read_units(split, from.clone(), Some(to.clone()))
        .await?;
    let mut found = Vec::new();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => found.push(batch),
                SplitEvent::Idle => {}
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(&reader.position(), to);
    }
    Ok(found)
}

fn values(batches: &[Batch]) -> Vec<String> {
    let texts = batches
        .iter()
        .flat_map(|b| b.data().column(0).as_binary_view().iter());
    texts
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect()
}

async fn read(source: &NatsSource, from: &SourceOffset, to: &SourceOffset) -> Vec<String> {
    values(&batches(source, from, to).await.unwrap())
}

fn numbered(numbers: std::ops::RangeInclusive<u64>) -> Vec<String> {
    numbers.map(|n| format!("v{n}")).collect()
}

#[tokio::test]
async fn epochs_have_each_message_once() {
    let fake = filled(5).await;
    let source = source(&fake, &[EARLIEST, TWO_A_PAGE]);
    assert_eq!(source.splits().await.unwrap(), [SplitId::new(STREAM)]);
    let first = start(&source).await;
    let second = cut(&source, &first).await;
    add(&fake, 6..=7);
    let third = cut(&source, &second).await;
    assert_eq!(read(&source, &first, &second).await, numbered(1..=5));
    assert_eq!(read(&source, &second, &third).await, numbered(6..=7));
    assert_eq!(cut(&source, &third).await, third);
    assert!(read(&source, &third, &third).await.is_empty());
}

#[tokio::test]
async fn an_epoch_read_again_by_a_new_source_is_the_same() {
    let fake = filled(4).await;
    let before = source(&fake, &[EARLIEST, TWO_A_PAGE]);
    let from = start(&before).await;
    let to = cut(&before, &from).await;
    let once = read(&before, &from, &to).await;
    drop(before);
    add(&fake, 5..=9);
    let after = source(&fake, &[EARLIEST, TWO_A_PAGE]);
    assert_eq!(read(&after, &from, &to).await, once);
}

#[tokio::test]
async fn a_stream_starts_at_its_end_unless_told_otherwise() {
    let fake = filled(3).await;
    let newest = source(&fake, &[]);
    let from = start(&newest).await;
    add(&fake, 4..=5);
    let to = cut(&newest, &from).await;
    assert_eq!(read(&newest, &from, &to).await, numbered(4..=5));

    let offsets = format!(r#"{{"{STREAM}":3}}"#);
    let named = source(&fake, &[("startingOffsets", &offsets)]);
    let from = start(&named).await;
    assert_eq!(read(&named, &from, &to).await, numbered(3..=5));

    let millis = ((DAY + 2) * 1000).to_string();
    let timed = source(&fake, &[("startingTimestamp", &millis)]);
    let from = start(&timed).await;
    assert_eq!(read(&timed, &from, &to).await, numbered(2..=5));
}

#[tokio::test]
async fn an_empty_stream_has_an_epoch_without_rows() {
    let fake = FakeNats::start().await;
    let source = source(&fake, &[EARLIEST]);
    let from = start(&source).await;
    let empty = cut(&source, &from).await;
    assert!(read(&source, &from, &empty).await.is_empty());
    add(&fake, 1..=2);
    let to = cut(&source, &empty).await;
    assert_eq!(read(&source, &empty, &to).await, numbered(1..=2));
}

#[tokio::test]
async fn an_epoch_has_no_more_rows_than_the_limits_allow() {
    let fake = filled(7).await;
    let limited = source(
        &fake,
        &[EARLIEST, ("maxOffsetsPerTrigger", "3"), TWO_A_PAGE],
    );
    let from = start(&limited).await;
    let to = cut(&limited, &from).await;
    assert_eq!(read(&limited, &from, &to).await, numbered(1..=3));
    let limit = ReadLimit::Composite(vec![ReadLimit::MaxFiles(1), ReadLimit::MaxRows(1)]);
    let next = cut_by(&limited, &to, limit).await.unwrap();
    assert_eq!(read(&limited, &to, &next).await, numbered(4..=4));
    let all = cut_by(&limited, &to, ReadLimit::All).await.unwrap();
    assert_eq!(read(&limited, &to, &all).await, numbered(4..=7));
}

#[tokio::test]
async fn a_row_has_the_payload_and_where_it_was() {
    let fake = FakeNats::start().await;
    fake.add("orders.new", "x", &[("Trace", "t1"), ("Kind", "a")]);
    fake.add("orders.old", "", &[]);
    let source = source(&fake, &[EARLIEST, ("includeHeaders", "true")]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    let found = batches(&source, &from, &to).await.unwrap();
    let [batch] = found.as_slice() else {
        panic!("{found:?}")
    };
    let data = batch.data();
    assert_eq!(data.schema().fields().len(), 6);
    assert_eq!(data.column(0).as_binary_view().value(0), b"x");
    assert_eq!(data.column(0).as_binary_view().value(1), b"");
    assert_eq!(data.column(1).as_string_view().value(1), "orders.old");
    assert_eq!(data.column(2).as_string_view().value(0), STREAM);
    assert_eq!(data.column(3).as_primitive::<Int64Type>().values(), &[1, 2]);
    let time = data.column(4).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), (DAY + 1) * 1_000_000);
    let headers = data.column(5).as_list::<i32>();
    let first = headers.value(0);
    let keys = first.as_struct().column(0).as_string_view();
    let mut keys: Vec<_> = keys.iter().flatten().collect();
    keys.sort_unstable();
    assert_eq!(keys, ["Kind", "Trace"]);
    assert_eq!(headers.value(1).len(), 0);
}

#[tokio::test]
async fn subjects_choose_messages_and_what_they_leave_out_is_not_lost() {
    let fake = FakeNats::start().await;
    for n in 1..=9 {
        let subject = ["a.x", "b", "c.y"][n % 3];
        fake.add(subject, &format!("v{n}"), &[]);
    }
    let source = source(&fake, &[EARLIEST, TWO_A_PAGE, ("subjects", "a.*,b")]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    let found = read(&source, &from, &to).await;
    assert_eq!(found, ["v1", "v3", "v4", "v6", "v7", "v9"]);
    assert!(!source.data_lost());
}

#[tokio::test]
async fn faults_do_not_lose_or_repeat_a_message() {
    let faults = [
        ("next", Step::Close),
        ("next", Step::LoseReply),
        ("next", Step::ForgetConsumers),
        ("next", Step::LoseMessage),
        ("create", Step::Close),
        ("create", Step::NoResponders),
        (
            "create",
            Step::Error(503, 10008, "system temporarily unavailable"),
        ),
        ("info", Step::Close),
        (
            "info",
            Step::Error(503, 10008, "system temporarily unavailable"),
        ),
    ];
    for (kind, fault) in faults {
        let fake = filled(7).await;
        let source = source(&fake, &[EARLIEST, ("maxRecordsPerFetch", "3")]);
        let from = start(&source).await;
        let to = cut(&source, &from).await;
        // A read asks for messages more than once, and creates a consumer and asks for the stream once.
        let steps = match kind {
            "next" => vec![Step::Normal, fault.clone()],
            _ => vec![fault.clone()],
        };
        fake.script(kind, steps);
        let found = read(&source, &from, &to).await;
        assert_eq!(found, numbered(1..=7), "{kind} {fault:?}");
        assert!(!source.data_lost(), "{kind} {fault:?}");
    }
}

#[tokio::test]
async fn messages_that_a_limit_deleted_are_an_error_or_are_reported() {
    let fake = filled(6).await;
    let strict = source(&fake, &[EARLIEST]);
    let lax = source(&fake, &[EARLIEST, MAY_LOSE]);
    let from = start(&strict).await;
    let to = cut(&strict, &from).await;
    fake.trim(4);
    let error = batches(&strict, &from, &to).await.unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_SOURCE_DATA_LOSS"
    );
    let text = error.to_string();
    assert!(
        text.contains(STREAM) && text.contains("begins at 4"),
        "{text}"
    );
    assert!(!lax.data_lost());
    assert_eq!(read(&lax, &from, &to).await, numbered(4..=6));
    assert!(lax.data_lost());
}

#[tokio::test]
async fn a_message_deleted_from_the_middle_does_not_stop_the_read() {
    let fake = filled(5).await;
    fake.delete(3);
    fake.delete(5);
    let source = source(&fake, &[EARLIEST, TWO_A_PAGE]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    assert_eq!(read(&source, &from, &to).await, ["v1", "v2", "v4"]);
}

#[tokio::test]
async fn a_stream_made_again_is_not_taken_for_the_old_one() {
    let fake = filled(3).await;
    let strict = source(&fake, &[EARLIEST]);
    let lax = source(&fake, &[EARLIEST, MAY_LOSE]);
    let from = start(&strict).await;
    let old = cut(&strict, &from).await;
    fake.recreate();
    add(&fake, 1..=5);
    let error = cut_by(&strict, &old, ReadLimit::All).await.unwrap_err();
    assert!(error.to_string().contains("made again"), "{error}");
    let to = cut(&lax, &old).await;
    assert_eq!(read(&lax, &old, &to).await, numbered(1..=5));
    assert!(lax.data_lost());
}

#[tokio::test]
async fn a_stream_that_deletes_acknowledged_messages_is_refused() {
    let fake = filled(1).await;
    for retention in ["workqueue", "interest"] {
        fake.retention(retention);
        let source = source(&fake, &[EARLIEST]);
        let split = SplitId::new(STREAM);
        let error = source.initial_offset(split, true).await.unwrap_err();
        assert!(error.to_string().contains("limits"), "{error}");
    }
}

#[tokio::test]
async fn an_error_has_the_servers_code_and_neither_its_text_nor_a_secret() {
    let fake = filled(1).await;
    let login = [("username", "ada"), ("password", "hunter2")];
    let refused = source(&fake, &login);
    fake.script("info", [Step::Error(403, 10_100, "private words")]);
    let split = SplitId::new(STREAM);
    let error = refused
        .initial_offset(split.clone(), true)
        .await
        .unwrap_err();
    let text = format!("{error} {error:?} {refused:?}");
    assert!(text.contains("10100"), "{text}");
    assert!(
        !text.contains("private words") && !text.contains("hunter2"),
        "{text}"
    );
    assert_eq!(fake.logins()[0]["pass"], "hunter2");

    fake.refuse_login();
    let error = source(&fake, &login).initial_offset(split, true).await;
    let text = format!("{:?}", error.unwrap_err());
    assert!(!text.contains("hunter2"), "{text}");
}

#[tokio::test]
async fn a_private_address_is_refused_when_the_policy_denies_them() {
    let fake = filled(1).await;
    let providers = ProviderEndpoints::default();
    let policy = EgressPolicy::new(PrivateAddresses::Deny, Vec::new(), providers);
    let scope = Arc::new(policy).scope(Vec::<String>::new());
    let source = NatsSource::try_new(SourceId(1), &fake.options(&[]), scope).unwrap();
    let split = SplitId::new(STREAM);
    assert!(source.initial_offset(split, true).await.is_err());
    assert!(fake.logins().is_empty());
}

#[test]
fn everything_available_overrides_the_option() {
    assert_eq!(row_limit(&ReadLimit::SourceDefault, Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::SourceDefault, None), None);
    assert_eq!(row_limit(&ReadLimit::MaxRows(7), Some(5)), Some(5));
    assert_eq!(row_limit(&ReadLimit::All, Some(5)), None);
    let composite = ReadLimit::Composite(vec![ReadLimit::MaxRows(4), ReadLimit::All]);
    assert_eq!(row_limit(&composite, Some(5)), None);
}
