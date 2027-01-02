// SPDX-License-Identifier: Apache-2.0
//! `Trigger.AvailableNow` and `Trigger.Once` over the file source against the Spark 4.2.0 goldens
//! in `tests/spark-golden/streaming/triggers/`: the id and rows of every `foreachBatch` call.

use futures::future::ready;
use krishiv_common::error::InternalError;
use krishiv_types::batch::Batch;
use serde_json::{Value, json};

use super::*;
use crate::sources::file::{FileEntry, FileSource, FileSourceOptions, FileStore};

const GOLDEN: &str =
    include_str!("../../../../../tests/spark-golden/streaming/triggers/spark-4.2.0.json");

/// The input directory. As in the generator, each file is 10 s newer than the one before it.
#[derive(Debug, Default)]
struct Files(Mutex<Vec<Vec<i64>>>);

impl Files {
    fn add(&self, values: &[i64]) {
        self.0.lock().unwrap().push(values.to_vec());
    }

    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn entries(&self) -> Vec<FileEntry> {
        (0..self.len())
            .map(|i| FileEntry {
                path: format!("in/part-{i:04}.json"),
                size: 10,
                modified_ms: 1_700_000_000_000 + 10_000 * i64::try_from(i).unwrap(),
            })
            .collect()
    }

    fn bytes(&self, path: &str) -> Result<Vec<u8>, KrishivError> {
        let at = self.entries().iter().position(|e| e.path == path);
        let at = at.ok_or_else(|| InternalError {
            message: format!("no file {path}"),
        })?;
        Ok(self.json(at))
    }

    fn json(&self, at: usize) -> Vec<u8> {
        serde_json::to_vec(&self.0.lock().unwrap()[at]).unwrap()
    }
}

impl FileStore for Files {
    fn list(&self) -> BoxFuture<'_, Result<Vec<FileEntry>, KrishivError>> {
        ready(Ok(self.entries())).boxed()
    }

    fn is_dir<'a>(&'a self, _path: &'a str) -> BoxFuture<'a, Result<bool, KrishivError>> {
        ready(Ok(false)).boxed()
    }

    fn read<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Vec<u8>, KrishivError>> {
        ready(self.bytes(path)).boxed()
    }

    fn stat<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<FileEntry>, KrishivError>> {
        ready(Ok(self.entries().into_iter().find(|e| e.path == path))).boxed()
    }

    fn delete<'a>(&'a self, _path: &'a str) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no case cleans its source")
    }

    fn rename<'a>(
        &'a self,
        _path: &'a str,
        _to: &'a str,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no case cleans its source")
    }
}

/// One case: its input directory, its checkpoint and the batches its runs gave.
struct Case {
    query: Query,
    files: Arc<Files>,
    batches: u64,
}

impl Case {
    fn new(files: &[&[i64]]) -> Self {
        let case = Self {
            query: Query::new(),
            files: Arc::default(),
            batches: 0,
        };
        for values in files {
            case.files.add(values);
        }
        case
    }

    fn five_files() -> Self {
        Self::new(&[&[0, 1], &[2, 3], &[4, 5], &[6, 7], &[8, 9]])
    }

    /// Runs the query to its end from the case's checkpoint, with `during` called inside every
    /// `foreachBatch`, and returns the calls as the golden writes them.
    async fn run_with(
        &mut self,
        trigger: StreamTrigger,
        options: &[(&str, &str)],
        during: fn(&Files),
    ) -> Value {
        let options = options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let source = FileSource::new(
            SourceId(0),
            rows(&[]).schema(),
            Arc::<Files>::clone(&self.files),
            Arc::new(|_: &str, bytes: &[u8]| {
                let values: Vec<i64> = serde_json::from_slice(bytes).unwrap();
                Ok(Batch::new(rows(&values)))
            }),
            FileSourceOptions::parse(&options).unwrap(),
            "in",
        )
        .unwrap()
        .with_log(self.query.root.clone(), WriterId::random());
        // Every batch so far has one entry in the source's log.
        let position = i64::try_from(self.batches).unwrap() - 1;
        source.open(position).await.unwrap();

        let calls: Arc<Mutex<Vec<Value>>> = Arc::default();
        let (kept, files) = (Arc::clone(&calls), Arc::clone(&self.files));
        let sink = ForeachBatchSink::new(
            sink_id(),
            Arc::new(move |epoch: u64, batches: &[RecordBatch]| {
                let call = json!({"batchId": epoch, "rows": values(batches)});
                kept.lock().unwrap().push(call);
                during(&files);
                Ok(())
            }),
        );
        let mut run = self.query.run(Arc::new(sink), trigger);
        run.lowered = lowered(leaf(), Arc::new(source), vec![0]).unwrap();
        let end = run_query(run, &Checks, &Env::default(), |_| {}).await;
        assert_eq!(end.unwrap(), DriveEnd::Terminated);
        let calls = calls.lock().unwrap().clone();
        self.batches += u64::try_from(calls.len()).unwrap();
        json!({ "calls": calls })
    }

    async fn run(&mut self, trigger: StreamTrigger, options: &[(&str, &str)]) -> Value {
        self.run_with(trigger, options, |_| {}).await
    }
}

/// What a case of the generator (`tests/scripts/gen_streaming_triggers_goldens.py`) gives here.
async fn observed(id: &str) -> Value {
    use StreamTrigger::{AvailableNow, Once};
    let one = ("maxFilesPerTrigger", "1");
    let two = ("maxFilesPerTrigger", "2");
    match id {
        "available-now-no-limit" => Case::five_files().run(AvailableNow, &[]).await,
        "available-now-max-files-2" => Case::five_files().run(AvailableNow, &[two]).await,
        "available-now-max-files-1" => Case::five_files().run(AvailableNow, &[one]).await,
        "available-now-max-files-above-count" => {
            let nine = ("maxFilesPerTrigger", "9");
            Case::five_files().run(AvailableNow, &[nine]).await
        }
        "available-now-latest-first" => {
            let options = [two, ("latestFirst", "true")];
            Case::five_files().run(AvailableNow, &options).await
        }
        "once-ignores-max-files" => Case::five_files().run(Once, &[two]).await,
        "once-then-once" => {
            let mut case = Case::new(&[&[1]]);
            let first = case.run(Once, &[]).await;
            case.files.add(&[2]);
            json!({"runs": [first, case.run(Once, &[]).await]})
        }
        "available-now-target-is-captured" => {
            let mut case = Case::new(&[&[1], &[2]]);
            let add_late = |files: &Files| {
                if files.len() == 2 {
                    files.add(&[3]);
                }
            };
            let first = case.run_with(AvailableNow, &[one], add_late).await;
            json!({"runs": [first, case.run(AvailableNow, &[one]).await]})
        }
        "max-files-changed-between-runs" => {
            let mut case = Case::new(&[&[0], &[1], &[2], &[3]]);
            let four = ("maxFilesPerTrigger", "4");
            let first = case.run(AvailableNow, &[four]).await;
            for value in 4..8 {
                case.files.add(&[value]);
            }
            json!({"runs": [first, case.run(AvailableNow, &[two]).await]})
        }
        other => panic!("the golden has a case this test does not run: {other}"),
    }
}

#[tokio::test]
async fn bounded_triggers_give_the_batches_spark_gives() {
    let golden: Value = serde_json::from_str(GOLDEN).unwrap();
    let cases = golden["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 9);
    for case in cases {
        let id = case["id"].as_str().unwrap();
        assert_eq!(observed(id).await, case["observed"], "{id}");
    }
}
