// SPDX-License-Identifier: Apache-2.0
//! The `socket` source against a local TCP server.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpListener;
use std::time::{Duration, Instant};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use krishiv_common::error::ErrorClass;
use krishiv_stream::source::{ReadLimit, SplitEvent, StreamSource};
use krishiv_stream::sources::socket::SocketSource;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn offsets(split: &SplitId, offset: SourceOffset) -> BTreeMap<SplitId, SourceOffset> {
    BTreeMap::from([(split.clone(), offset)])
}

/// The rows of `[from, to)`, unit by unit.
async fn read(
    source: &SocketSource,
    split: &SplitId,
    from: &SourceOffset,
    to: &SourceOffset,
) -> krishiv_exec::Result<Vec<Vec<String>>> {
    let units = source
        .read_units(split.clone(), from.clone(), Some(to.clone()))
        .await?;
    let mut out = Vec::new();
    for unit in units {
        let mut reader = source.reader(unit).await?;
        let mut rows = Vec::new();
        while let SplitEvent::Data(batch) = reader.next().await? {
            let values = batch.data().column(0).as_string::<i32>();
            rows.extend((0..values.len()).map(|i| values.value(i).to_owned()));
        }
        assert_eq!(&reader.position(), to);
        out.push(rows);
    }
    Ok(out)
}

#[tokio::test]
async fn lines_are_rows_until_a_commit_drops_them() -> krishiv_exec::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port().to_string();
    let source = SocketSource::try_new(
        SourceId(0),
        &options(&[
            ("HOST", "127.0.0.1"),
            ("port", &port),
            ("numPartitions", "2"),
        ]),
    )?;
    assert!(!source.replayable());
    let split = source.splits().await?.remove(0);
    let start = source.initial_offset(split.clone(), true).await?;
    let begin = offsets(&split, start.clone());
    // The first cut connects.
    source.latest_offset(&begin, &ReadLimit::All).await?;
    let (mut server, _) = listener.accept().expect("accept");
    // Every line terminator, and a last line the close ends.
    server.write_all(b"a\nb\r\nc\rd\n\ne").expect("write");
    drop(server);

    let deadline = Instant::now() + Duration::from_secs(30);
    let (end, rows) = loop {
        let end = source.latest_offset(&begin, &ReadLimit::All).await?[&split].clone();
        let rows = read(&source, &split, &start, &end).await?;
        if rows.iter().map(Vec::len).sum::<usize>() == 6 {
            break (end, rows);
        }
        assert!(Instant::now() < deadline, "got only {rows:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(rows, [["a", "c", ""], ["b", "d", "e"]]);

    source.committed(&offsets(&split, end.clone())).await?;
    assert!(read(&source, &split, &start, &end).await.is_err());
    Ok(())
}

/// A new source, as a restarted query makes one, given the offset its checkpoint committed.
#[tokio::test]
async fn a_restart_takes_the_first_line_of_its_new_connection() -> krishiv_exec::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let port = listener.local_addr().expect("address").port().to_string();
    let pairs = options(&[("host", "127.0.0.1"), ("port", &port)]);
    let split = SplitId::new("0");
    let mut start = SocketSource::try_new(SourceId(0), &pairs)?
        .initial_offset(split.clone(), true)
        .await?;
    for lines in [["a", "b"], ["c", "d"]] {
        let source = SocketSource::try_new(SourceId(0), &pairs)?;
        let begin = offsets(&split, start.clone());
        source.latest_offset(&begin, &ReadLimit::All).await?;
        let (mut server, _) = listener.accept().expect("accept");
        writeln!(server, "{}\n{}", lines[0], lines[1]).expect("write");
        let deadline = Instant::now() + Duration::from_secs(30);
        let end = loop {
            let end = source.latest_offset(&begin, &ReadLimit::All).await?[&split].clone();
            let rows = read(&source, &split, &start, &end).await?;
            if rows == [lines] {
                break end;
            }
            assert!(Instant::now() < deadline, "got only {rows:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        source.committed(&offsets(&split, end.clone())).await?;
        start = end;
    }
    Ok(())
}

#[test]
fn options_are_checked_with_sparks_classes() {
    let class = |pairs: &[(&str, &str)]| {
        SocketSource::try_new(SourceId(0), &options(pairs))
            .expect_err("refused")
            .error_class()
    };
    assert_eq!(class(&[("port", "1")]), ErrorClass::LegacyErrorTemp1295);
    assert_eq!(class(&[("host", "h")]), ErrorClass::LegacyErrorTemp1296);
    assert_eq!(
        class(&[("host", "h"), ("port", "1"), ("includeTimestamp", "yes")]),
        ErrorClass::LegacyErrorTemp1297
    );
    for bad in [("port", "70000"), ("numPartitions", "0")] {
        let pairs = [("host", "h"), ("port", "1"), bad];
        assert!(SocketSource::try_new(SourceId(0), &options(&pairs)).is_err());
    }
}

#[test]
fn include_timestamp_adds_a_column() -> krishiv_exec::Result<()> {
    let pairs = [("host", "h"), ("port", "1"), ("includeTimestamp", "TRUE")];
    let source = SocketSource::try_new(SourceId(0), &options(&pairs))?;
    let names: Vec<_> = source
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["value", "timestamp"]);
    Ok(())
}
