// SPDX-License-Identifier: Apache-2.0
//! The streaming source over tables that Spark wrote.

use krishiv_stream::{ReadLimit, SplitEvent, StreamSource as _};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use super::changes::texts;
use super::*;
use crate::{PaimonStreamOptions, PaimonStreamSource};

type Offsets = BTreeMap<SplitId, SourceOffset>;

const FROM: &str = "scan.snapshot-id";
const MODE: &str = "scan.mode";
const FILES: &str = "read.stream.maxFilesPerTrigger";
/// The rows of the newest snapshot of `inc`, `clog` and `inv`.
const NEWEST: &str = "0a0 2a2 3a3 4b4 5c5 6b6 7b7";
/// Every row that these tables' snapshots added or deleted.
const CHANGES: &str = "0a0 1a1 1a1 2a2 3a3 4a4 4b4 5a5 5b5 5c5 6b6 7b7";

async fn source(name: &str, options: &[(&str, &str)]) -> Result<PaimonStreamSource, KrishivError> {
    let options: BTreeMap<_, _> = options
        .iter()
        .map(|&(key, value)| (key.to_owned(), OptionValue::Plain(value.to_owned())))
        .collect();
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark-4.1.db");
    PaimonStreamSource::open(
        SourceId(0),
        local(),
        Arc::new(StoreRegistry::new(Arc::new(Config::default()))),
        BTreeMap::new(),
        &url::Url::from_directory_path(folder.join(name)).unwrap(),
        Arc::new(|_, _| false),
        PaimonStreamOptions::parse(&options)?,
    )
    .await
}

async fn start(source: &PaimonStreamSource) -> Result<Offsets, KrishivError> {
    let split = source.splits().await?.remove(0);
    let offset = source.initial_offset(split.clone(), true).await?;
    Ok(Offsets::from([(split, offset)]))
}

/// The rows between two offsets.
async fn between(
    source: &PaimonStreamSource,
    from: &Offsets,
    to: &Offsets,
) -> Result<Vec<Batch>, KrishivError> {
    let mut batches = Vec::new();
    for (split, to) in to {
        let units = source.read_units(split.clone(), from[split].clone(), Some(to.clone()));
        for unit in units.await? {
            let mut reader = source.reader(unit).await?;
            loop {
                let event = reader.next().await?;
                if let SplitEvent::Data(batch) = event {
                    batches.push(batch);
                } else {
                    assert!(matches!(event, SplitEvent::End), "{event:?}");
                    break;
                }
            }
        }
    }
    Ok(batches)
}

/// Runs triggers until there is nothing new; the rows of each.
async fn triggers(source: &PaimonStreamSource, mut at: Offsets) -> Vec<Vec<Batch>> {
    let mut out = Vec::new();
    loop {
        let to = source.latest_offset(&at, &ReadLimit::All).await.unwrap();
        if to == at {
            return out;
        }
        out.push(between(source, &at, &to).await.unwrap());
        at = to;
        assert!(out.len() < 50, "the stream does not come to an end");
    }
}

async fn all(name: &str, options: &[(&str, &str)]) -> String {
    let source = source(name, options).await.unwrap();
    let at = start(&source).await.unwrap();
    texts(&triggers(&source, at).await.concat())
}

#[tokio::test]
async fn a_stream_starts_where_its_options_say() {
    for name in ["inc", "clog", "inv"] {
        assert_eq!(all(name, &[]).await, NEWEST, "{name}");
        assert_eq!(all(name, &[(MODE, "latest")]).await, "", "{name}");
        assert_eq!(all(name, &[(FROM, "1")]).await, CHANGES, "{name}");
    }
    assert_eq!(all("inc", &[(FROM, "4")]).await, "5c5");
    let full = [(MODE, "from-snapshot-full"), (FROM, "3")];
    assert_eq!(all("inc", &full).await, "0a0 2a2 3a3 4b4 5b5 5c5 6b6 7b7");
}

#[tokio::test]
async fn an_overwrite_is_no_change_of_an_append_table() {
    assert_eq!(all("log", &[]).await, "9o9");
    assert_eq!(all("log", &[(FROM, "1")]).await, "0a0 1a1 2a2 3a3");
}

#[tokio::test]
async fn a_limit_splits_the_work_and_loses_nothing() {
    let source = source("log", &[(FROM, "1"), (FILES, "1")]).await.unwrap();
    let steps = triggers(&source, start(&source).await.unwrap()).await;
    let rows: Vec<_> = steps
        .iter()
        .map(|step| texts(step))
        .filter(|rows| !rows.is_empty())
        .collect();
    assert_eq!(rows, ["0a0", "1a1", "2a2", "3a3"]);
}

#[tokio::test]
async fn another_source_goes_on_from_an_offset() {
    let options = [(FROM, "1"), (FILES, "1")];
    let first = source("log", &options).await.unwrap();
    let begin = start(&first).await.unwrap();
    let middle = first.latest_offset(&begin, &ReadLimit::All).await.unwrap();
    let before = between(&first, &begin, &middle).await.unwrap();

    // The start options count only without a checkpoint.
    let second = source("log", &[]).await.unwrap();
    let again = between(&second, &begin, &middle).await.unwrap();
    assert_eq!(texts(&again), texts(&before));
    let mut rows = before;
    rows.extend(triggers(&second, middle).await.concat());
    assert_eq!(texts(&rows), "0a0 1a1 2a2 3a3");
}

/// Copies the folder of a table.
fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let (from, to) = {
            let entry = entry.unwrap();
            (entry.path(), to.join(entry.file_name()))
        };
        if from.is_dir() {
            copy(&from, &to);
        } else {
            std::fs::copy(&from, &to).unwrap();
        }
    }
}

#[tokio::test]
async fn an_offset_the_table_no_longer_has_is_an_error() {
    let first = source("log", &[(FROM, "1")]).await.unwrap();
    let begin = start(&first).await.unwrap();
    let end = first.latest_offset(&begin, &ReadLimit::All).await.unwrap();

    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark-4.1.db");
    let folder = tempfile::tempdir().unwrap();
    let expired = folder.path().join("expired");
    copy(&fixtures.join("log"), &expired);
    std::fs::remove_file(expired.join("snapshot/snapshot-1")).unwrap();
    std::fs::write(expired.join("snapshot/EARLIEST"), "2").unwrap();
    let later = source(expired.to_str().unwrap(), &[]).await.unwrap();
    let error = later.latest_offset(&begin, &ReadLimit::All).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("expired"), "{error}");

    let replaced = folder.path().join("replaced");
    copy(&fixtures.join("log"), &replaced);
    for id in 2..=5 {
        std::fs::remove_file(replaced.join(format!("snapshot/snapshot-{id}"))).unwrap();
    }
    std::fs::write(replaced.join("snapshot/LATEST"), "1").unwrap();
    let earlier = source(replaced.to_str().unwrap(), &[]).await.unwrap();
    let error = earlier.latest_offset(&end, &ReadLimit::All).await;
    let error = error.unwrap_err().to_string();
    assert!(error.contains("replaced or rolled back"), "{error}");
}
