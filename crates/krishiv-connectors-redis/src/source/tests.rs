// SPDX-License-Identifier: Apache-2.0
//! The source against the fake server: epochs, replay, faults and entries that are gone.
use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;

use krishiv_store::egress::{EgressPolicy, EgressRefusal, PrivateAddresses, ProviderEndpoints};
use krishiv_stream::source::SplitEvent;
use krishiv_types::batch::Batch;

use super::*;
use crate::fake::{FakeRedis, Step, open_scope};
use crate::reply::EntryId;

const KEY: &str = "orders";

/// A server whose stream has the entries `1-0` to `n-0`, each with its number in the field `value`.
async fn filled(n: u64) -> FakeRedis {
    let fake = FakeRedis::start().await;
    add(&fake, 1..=n);
    fake
}

fn add(fake: &FakeRedis, numbers: std::ops::RangeInclusive<u64>) {
    for n in numbers {
        fake.add(KEY, n, &[("value", &format!("v{n}"))]);
    }
}

fn source(fake: &FakeRedis, more: &[(&str, &str)]) -> RedisSource {
    RedisSource::try_new(SourceId(1), &fake.options(KEY, more), open_scope()).unwrap()
}

const EARLIEST: (&str, &str) = ("startingOffsets", "earliest");
const MAY_LOSE: (&str, &str) = ("failOnDataLoss", "false");

async fn start(source: &RedisSource) -> SourceOffset {
    source
        .initial_offset(SplitId::new(KEY), true)
        .await
        .unwrap()
}

async fn cut_by(
    source: &RedisSource,
    from: &SourceOffset,
    limit: ReadLimit,
) -> Result<SourceOffset> {
    let start = BTreeMap::from([(SplitId::new(KEY), from.clone())]);
    let mut end = source.latest_offset(&start, &limit).await?;
    Ok(end.remove(&SplitId::new(KEY)).unwrap())
}

async fn cut(source: &RedisSource, from: &SourceOffset) -> SourceOffset {
    cut_by(source, from, ReadLimit::SourceDefault)
        .await
        .unwrap()
}

/// The batches of `(from, to]`.
async fn batches(
    source: &RedisSource,
    from: &SourceOffset,
    to: &SourceOffset,
) -> Result<Vec<Batch>> {
    let units = source
        .read_units(SplitId::new(KEY), from.clone(), Some(to.clone()))
        .await?;
    let mut found = Vec::new();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        loop {
            match reader.next().await? {
                SplitEvent::Data(batch) => found.push(batch),
                SplitEvent::End => break,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(id_of(&reader.position()), id_of(to));
    }
    Ok(found)
}

fn id_of(offset: &SourceOffset) -> EntryId {
    Position::decode(offset).unwrap().id
}

fn values(batches: &[Batch]) -> Vec<String> {
    let texts = batches
        .iter()
        .flat_map(|b| b.data().column(0).as_binary_view().iter());
    texts
        .map(|v| String::from_utf8(v.unwrap().to_vec()).unwrap())
        .collect()
}

async fn read(source: &RedisSource, from: &SourceOffset, to: &SourceOffset) -> Vec<String> {
    values(&batches(source, from, to).await.unwrap())
}

fn numbered(numbers: std::ops::RangeInclusive<u64>) -> Vec<String> {
    numbers.map(|n| format!("v{n}")).collect()
}

#[tokio::test]
async fn epochs_have_each_entry_once() {
    let fake = filled(5).await;
    let source = source(&fake, &[EARLIEST, ("maxRecordsPerFetch", "2")]);
    assert_eq!(source.splits().await.unwrap(), [SplitId::new(KEY)]);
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
    let options = [EARLIEST, ("maxRecordsPerFetch", "3")];
    let before = source(&fake, &options);
    let from = start(&before).await;
    let to = cut(&before, &from).await;
    let once = read(&before, &from, &to).await;
    drop(before);
    add(&fake, 5..=9);
    assert_eq!(read(&source(&fake, &options), &from, &to).await, once);
}

#[tokio::test]
async fn a_stream_starts_at_its_end_unless_told_otherwise() {
    let fake = filled(3).await;
    let newest = source(&fake, &[]);
    let from = start(&newest).await;
    add(&fake, 4..=5);
    let to = cut(&newest, &from).await;
    assert_eq!(read(&newest, &from, &to).await, numbered(4..=5));

    let named = source(&fake, &[("startingOffsets", r#"{"orders":"3-0"}"#)]);
    let from = start(&named).await;
    assert_eq!(read(&named, &from, &to).await, numbered(3..=5));

    let timed = source(&fake, &[("startingTimestamp", "2")]);
    let from = start(&timed).await;
    assert_eq!(read(&timed, &from, &to).await, numbered(2..=5));
}

#[tokio::test]
async fn an_epoch_has_no_more_rows_than_the_limits_allow() {
    let fake = filled(7).await;
    let limited = source(
        &fake,
        &[
            EARLIEST,
            ("maxOffsetsPerTrigger", "3"),
            ("maxRecordsPerFetch", "2"),
        ],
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
async fn a_row_has_the_value_the_other_fields_the_id_and_the_time() {
    let fake = FakeRedis::start().await;
    fake.add(
        KEY,
        1_700_000_000_123,
        &[("a", "1"), ("body", "x"), ("body", "y")],
    );
    fake.add(KEY, 1_700_000_000_124, &[("a", "2")]);
    let source = source(&fake, &[EARLIEST, ("valueField", "body")]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    let found = batches(&source, &from, &to).await.unwrap();
    let [batch] = found.as_slice() else {
        panic!("{found:?}")
    };
    let data = batch.data();
    let value = data.column(0).as_binary_view();
    assert_eq!(value.value(0), b"x");
    assert!(value.is_null(1));
    let fields = data.column(1).as_list::<i32>();
    let of_first = fields.value(0);
    let of_first = of_first.as_struct();
    let names: Vec<_> = of_first
        .column(0)
        .as_string_view()
        .iter()
        .flatten()
        .collect();
    assert_eq!(names, ["a", "body"]);
    assert_eq!(of_first.column(1).as_binary_view().value(1), b"y");
    assert_eq!(fields.value(1).len(), 1);
    assert_eq!(data.column(2).as_string_view().value(0), "1700000000123-0");
    let time = data.column(3).as_primitive::<TimestampMicrosecondType>();
    assert_eq!(time.value(0), 1_700_000_000_123_000);
    assert_eq!(data.column(4).as_string_view().value(1), KEY);
}

#[tokio::test]
async fn a_key_that_does_not_exist_yet_is_an_empty_stream() {
    let fake = FakeRedis::start().await;
    let source = source(&fake, &[]);
    let from = start(&source).await;
    let empty = cut(&source, &from).await;
    assert!(read(&source, &from, &empty).await.is_empty());
    add(&fake, 1..=2);
    let to = cut(&source, &empty).await;
    assert_eq!(read(&source, &empty, &to).await, numbered(1..=2));
}

#[tokio::test]
async fn a_read_goes_on_after_faults_of_the_server() {
    let fake = filled(4).await;
    let source = source(&fake, &[EARLIEST, ("maxRecordsPerFetch", "2")]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    let loading = "LOADING Redis is loading the dataset in memory".to_owned();
    fake.script([Step::Close, Step::Error(loading), Step::Normal, Step::Close]);
    assert_eq!(read(&source, &from, &to).await, numbered(1..=4));
    assert!(fake.connections() >= 3, "{}", fake.connections());
}

#[tokio::test]
async fn an_error_shows_the_code_and_not_the_text_of_the_server() {
    let fake = filled(1).await;
    fake.script([Step::Error("NOPERM hunter2 may not".to_owned())]);
    let source = source(&fake, &[EARLIEST]);
    let error = source
        .initial_offset(SplitId::new(KEY), true)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("NOPERM"), "{error}");
    assert!(!error.contains("hunter2"), "{error}");
}

#[tokio::test]
async fn a_wrong_password_is_refused_and_not_shown() {
    let fake = filled(1).await;
    fake.require_password("right");
    let refused = source(&fake, &[("password", "hunter2")]);
    let error = refused
        .initial_offset(SplitId::new(KEY), true)
        .await
        .unwrap_err();
    assert!(
        !format!("{error} {error:?} {refused:?}").contains("hunter2"),
        "{error}"
    );
    let taken = source(&fake, &[EARLIEST, ("password", "right"), ("database", "2")]);
    let from = start(&taken).await;
    let to = cut(&taken, &from).await;
    assert_eq!(read(&taken, &from, &to).await, numbered(1..=1));
    assert_eq!(fake.commands("SELECT").last().unwrap()[1], "2");
}

#[tokio::test]
async fn redirects_are_followed() {
    let (first, second) = (FakeRedis::start().await, filled(3).await);
    // The slot does not matter to the fake.
    let moved = Step::Error(format!("MOVED 1 127.0.0.1:{}", second.port()));
    first.script([moved]);
    let source = source(&first, &[EARLIEST]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    assert_eq!(read(&source, &from, &to).await, numbered(1..=3));
    assert!(first.commands("XRANGE").is_empty());
}

#[tokio::test]
async fn an_ask_redirect_holds_for_one_command() {
    let (first, second) = (filled(3).await, filled(3).await);
    let source = source(&first, &[EARLIEST]);
    let from = start(&source).await;
    first.script([Step::Error(format!("ASK 1 127.0.0.1:{}", second.port()))]);
    let to = cut(&source, &from).await;
    assert_eq!(second.commands("ASKING").len(), 1);
    assert_eq!(read(&source, &from, &to).await, numbered(1..=3));
    assert!(second.commands("XRANGE").is_empty());
}

#[tokio::test]
async fn the_sentinel_names_the_server() {
    let (sentinel, master) = (FakeRedis::start().await, filled(2).await);
    sentinel.name_master("main", master.port());
    let source = source(&sentinel, &[EARLIEST, ("sentinelMaster", "main")]);
    let from = start(&source).await;
    let to = cut(&source, &from).await;
    assert_eq!(read(&source, &from, &to).await, numbered(1..=2));
    assert!(sentinel.commands("XRANGE").is_empty());
}

/// The error of the next epoch after `from`, which must be about lost data.
async fn loss(source: &RedisSource, from: &SourceOffset) -> String {
    let error = cut_by(source, from, ReadLimit::All).await.unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_SOURCE_DATA_LOSS"
    );
    error.to_string()
}

#[tokio::test]
async fn entries_trimmed_before_they_were_read_are_an_error() {
    let fake = filled(2).await;
    let strict = source(&fake, &[EARLIEST]);
    let first = start(&strict).await;
    let from = cut(&strict, &first).await;
    add(&fake, 3..=6);
    fake.trim(KEY, 4);
    let whole = cut(&strict, &from).await;
    assert_eq!(read(&strict, &from, &whole).await, numbered(3..=6));
    fake.trim(KEY, 2);
    let error = loss(&strict, &from).await;
    assert!(
        error.contains("trimmed or deleted") && error.contains("2-0"),
        "{error}"
    );
    // The planned epoch is refused as well.
    let error = batches(&strict, &from, &whole).await.unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STREAM_SOURCE_DATA_LOSS"
    );
    assert!(!strict.may_lose());

    let lax = source(&fake, &[EARLIEST, MAY_LOSE]);
    assert!(lax.may_lose() && !lax.data_lost());
    let to = cut(&lax, &from).await;
    assert_eq!(read(&lax, &from, &to).await, numbered(5..=6));
    assert!(lax.data_lost());
    // The loss is reported once and the next epochs are strict again.
    add(&fake, 7..=7);
    let next = cut(&lax, &to).await;
    assert_eq!(read(&lax, &to, &next).await, numbered(7..=7));
}

#[tokio::test]
async fn an_entry_deleted_before_it_was_read_is_an_error() {
    let fake = filled(3).await;
    fake.delete(KEY, 2);
    let source = source(&fake, &[EARLIEST]);
    // What was gone before the query began is no loss, nor is what was read already.
    let first = start(&source).await;
    let from = cut(&source, &first).await;
    assert_eq!(read(&source, &first, &from).await, ["v1", "v3"]);
    fake.delete(KEY, 1);
    add(&fake, 4..=6);
    let to = cut(&source, &from).await;
    assert_eq!(read(&source, &from, &to).await, numbered(4..=6));
    fake.delete(KEY, 5);
    assert!(loss(&source, &from).await.contains("trimmed or deleted"));
}

#[tokio::test]
async fn a_key_made_again_is_an_error_or_read_from_its_beginning() {
    let fake = FakeRedis::start().await;
    add(&fake, 5..=9);
    let strict = source(&fake, &[EARLIEST]);
    let first = start(&strict).await;
    let from = cut(&strict, &first).await;
    fake.remove(KEY);
    add(&fake, 1..=2);
    assert!(loss(&strict, &from).await.contains("deleted or made again"));
    let lax = source(&fake, &[EARLIEST, MAY_LOSE]);
    let to = cut(&lax, &from).await;
    assert_eq!(read(&lax, &from, &to).await, numbered(1..=2));
    assert!(lax.data_lost());
}

// The new key holds as many entries between the two bounds as the old one did, and as many entries ever added as
// the start: only the end's count tells that it was made again.
#[tokio::test]
async fn a_key_made_again_between_counted_bounds_is_told_by_the_end() {
    let fake = filled(2).await;
    let strict = source(&fake, &[EARLIEST]);
    let first = start(&strict).await;
    let from = cut(&strict, &first).await;
    add(&fake, 3..=4);
    let to = cut(&strict, &from).await;
    fake.remove(KEY);
    add(&fake, 3..=4);
    let error = batches(&strict, &from, &to).await.unwrap_err().to_string();
    assert!(error.contains("deleted or made again"), "{error}");
    let lax = source(&fake, &[EARLIEST, MAY_LOSE, ("maxRecordsPerFetch", "1")]);
    assert_eq!(read(&lax, &from, &to).await, numbered(3..=4));
    assert!(lax.data_lost());
}

#[tokio::test]
async fn a_server_that_cannot_tell_of_losses_needs_the_option() {
    let fake = filled(2).await;
    fake.make_old();
    let strict = source(&fake, &[EARLIEST]);
    let error = strict
        .initial_offset(SplitId::new(KEY), true)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("older than Redis 7.0"), "{error}");
    let lax = source(&fake, &[EARLIEST, MAY_LOSE]);
    let from = start(&lax).await;
    let to = cut(&lax, &from).await;
    assert_eq!(read(&lax, &from, &to).await, numbered(1..=2));
}

#[tokio::test]
async fn a_read_without_an_end_waits_for_more() {
    let fake = filled(1).await;
    let source = source(&fake, &[EARLIEST]);
    let from = start(&source).await;
    let units = source
        .read_units(SplitId::new(KEY), from, None)
        .await
        .unwrap();
    let [unit] = units.as_slice() else {
        panic!("{units:?}")
    };
    let mut reader = source.reader(unit.clone()).await.unwrap();
    let SplitEvent::Data(batch) = reader.next().await.unwrap() else {
        panic!("no data")
    };
    assert_eq!(values(&[batch]), numbered(1..=1));
    assert!(matches!(reader.next().await.unwrap(), SplitEvent::Idle));
    add(&fake, 2..=2);
    let SplitEvent::Data(batch) = reader.next().await.unwrap() else {
        panic!("no data")
    };
    assert_eq!(values(&[batch]), numbered(2..=2));
    let combined =
        source.combine_positions(SplitId::new(KEY), &[(unit.clone(), reader.position())]);
    assert_eq!(id_of(&combined.unwrap()), EntryId { ms: 2, seq: 0 });
}

#[tokio::test]
async fn an_address_that_is_not_allowed_is_not_connected_to() {
    let fake = filled(1).await;
    let deny = EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    let scope = Arc::new(deny).scope(Vec::<String>::new());
    let source = RedisSource::try_new(SourceId(1), &fake.options(KEY, &[]), scope).unwrap();
    assert!(
        source
            .initial_offset(SplitId::new(KEY), true)
            .await
            .is_err()
    );
    assert_eq!(fake.connections(), 0);
}

#[tokio::test]
async fn a_credential_providers_name_is_not_a_server() {
    let deny = EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::from_env(|_| None),
    );
    let scope = Arc::new(deny).scope(Vec::<String>::new());
    let fake = filled(1).await;
    let options = fake.options(KEY, &[("servers", "metadata.google.internal:6379")]);
    let source = RedisSource::try_new(SourceId(1), &options, scope).unwrap();
    let error = source
        .initial_offset(SplitId::new(KEY), true)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&EgressRefusal::PrivateAddress.to_string()),
        "{error}"
    );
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
