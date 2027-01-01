// SPDX-License-Identifier: Apache-2.0
//! Tests of the writer: many tables, held rows and the limit on open files.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray as _;
use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, Int32Array};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::*;

/// What happened to the files and runs of a task.
#[derive(Default)]
struct Log {
    open: usize,
    most_open: usize,
    opened: Vec<(u32, Vec<u8>)>,
    flushed: Vec<(u32, Vec<u8>)>,
    kept: bool,
    runs: usize,
    readers: usize,
    most_readers: usize,
    /// Readers whose last batch is still charged.
    charged: usize,
    most_charged: usize,
    /// Writes to this partition fail.
    refuse: Option<Vec<u8>>,
}

type Shared = Arc<Mutex<Log>>;

struct FakeFiles(Shared);

struct FakeOpen {
    log: Shared,
    key: (u32, Vec<u8>),
    values: Vec<i32>,
    held: usize,
}

impl Drop for FakeOpen {
    fn drop(&mut self) {
        self.log.lock().unwrap().open -= 1;
    }
}

type FakeFile = (Vec<u8>, Vec<i32>);

impl KeyFiles for FakeFiles {
    type Open = FakeOpen;
    type File = FakeFile;

    async fn open(&mut self, section: u32, partition: &[u8]) -> Result<FakeOpen> {
        let key = (section, partition.to_vec());
        let mut log = self.0.lock().unwrap();
        log.open += 1;
        log.most_open = log.most_open.max(log.open);
        log.opened.push(key.clone());
        Ok(FakeOpen {
            log: Arc::clone(&self.0),
            key,
            values: Vec::new(),
            held: 0,
        })
    }

    fn keep(self) {
        self.0.lock().unwrap().kept = true;
    }
}

impl OpenFile for FakeOpen {
    type File = FakeFile;

    async fn write(&mut self, rows: &RecordBatch) -> Result<()> {
        if self.log.lock().unwrap().refuse.as_ref() == Some(&self.key.1) {
            return Err(internal("refused"));
        }
        self.values.extend(values(rows));
        self.held += rows.get_array_memory_size();
        Ok(())
    }

    fn held(&self) -> usize {
        self.held
    }

    async fn flush(&mut self) -> Result<()> {
        self.held = 0;
        self.log.lock().unwrap().flushed.push(self.key.clone());
        Ok(())
    }

    async fn finish(mut self) -> Result<Vec<FakeFile>> {
        Ok(vec![(self.key.1.clone(), std::mem::take(&mut self.values))])
    }
}

struct FakeRuns(Shared);

struct FakeReader {
    log: Shared,
    rows: std::vec::IntoIter<RecordBatch>,
    charged: bool,
}

impl FakeReader {
    fn charge(&mut self, charged: bool) {
        let mut log = self.log.lock().unwrap();
        log.charged -= usize::from(self.charged);
        log.charged += usize::from(charged);
        log.most_charged = log.most_charged.max(log.charged);
        self.charged = charged;
    }
}

impl Drop for FakeReader {
    fn drop(&mut self) {
        self.charge(false);
        self.log.lock().unwrap().readers -= 1;
    }
}

impl Runs for FakeRuns {
    type Writer = Vec<RecordBatch>;
    type Run = Vec<RecordBatch>;
    type Reader = FakeReader;

    async fn create(&self, _: SchemaRef) -> Result<Vec<RecordBatch>> {
        Ok(Vec::new())
    }

    async fn put(&self, to: &mut Vec<RecordBatch>, rows: &RecordBatch) -> Result<()> {
        to.push(rows.clone());
        Ok(())
    }

    async fn close(&self, writer: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        self.0.lock().unwrap().runs += 1;
        Ok(writer)
    }

    async fn read(&self, run: Vec<RecordBatch>) -> Result<FakeReader> {
        let mut log = self.0.lock().unwrap();
        log.readers += 1;
        log.most_readers = log.most_readers.max(log.readers);
        Ok(FakeReader {
            log: Arc::clone(&self.0),
            rows: run.into_iter(),
            charged: false,
        })
    }

    async fn next(&self, from: &mut FakeReader) -> Result<Option<RecordBatch>> {
        let rows = from.rows.next();
        from.charge(rows.is_some());
        Ok(rows)
    }

    fn release(&self, from: &mut FakeReader) {
        from.charge(false);
    }
}

fn batch(values: impl IntoIterator<Item = i32>) -> RecordBatch {
    let column: ArrayRef = Arc::new(Int32Array::from_iter_values(values));
    RecordBatch::try_from_iter([("v", column)]).unwrap()
}

fn values(rows: &RecordBatch) -> Vec<i32> {
    rows.column(0).as_primitive::<Int32Type>().values().to_vec()
}

struct Env {
    log: Shared,
    pool: Arc<dyn MemoryPool>,
}

impl Env {
    fn new(limit: Option<usize>) -> Self {
        let mut config = MemoryConfig::default();
        if limit.is_some() {
            config.limit = limit;
        }
        Self {
            log: Shared::default(),
            pool: TreePool::new(&config),
        }
    }

    fn writer(&self, max_open: usize) -> TaskWriter<FakeFiles, FakeRuns> {
        let id = self.pool.register("write", None);
        TaskWriter::new(
            FakeFiles(Arc::clone(&self.log)),
            FakeRuns(Arc::clone(&self.log)),
            max_open,
            Reservation::new(Arc::clone(&self.pool), id),
        )
    }

    fn log(&self) -> std::sync::MutexGuard<'_, Log> {
        self.log.lock().unwrap()
    }
}

#[tokio::test]
async fn each_key_gets_one_file_and_empty_batches_make_no_section() {
    let env = Env::new(None);
    let mut w = env.writer(64);
    w.write(1, b"a", batch(0..3)).await.unwrap();
    w.write(0, b"", batch(10..12)).await.unwrap();
    w.write(1, b"b", batch(3..4)).await.unwrap();
    w.write(1, b"a", batch(4..6)).await.unwrap();
    w.write(2, b"", batch([])).await.unwrap();
    let written = w.finish().await.unwrap();
    assert_eq!(
        written,
        [
            Written {
                section: 0,
                rows: 2,
                files: vec![(b"".to_vec(), vec![10, 11])],
            },
            Written {
                section: 1,
                rows: 6,
                files: vec![
                    (b"a".to_vec(), vec![0, 1, 2, 4, 5]),
                    (b"b".to_vec(), vec![3]),
                ],
            },
        ]
    );
    assert!(env.log().kept);
    assert_eq!(env.pool.reserved(), 0);
}

#[tokio::test]
async fn keys_over_the_limit_are_written_one_after_another() {
    let env = Env::new(None);
    let mut w = env.writer(2);
    for round in 0..3 {
        for key in 0..5_u8 {
            let rows = batch([i32::from(key) * 10 + round]);
            w.write(u32::from(key), &[key], rows).await.unwrap();
        }
    }
    // No file was finished to make room.
    assert_eq!(env.log().opened.len(), 2);
    let written = w.finish().await.unwrap();
    for (key, w) in (0..5_u8).zip(&written) {
        let first = i32::from(key) * 10;
        assert_eq!(w.rows, 3);
        assert_eq!(w.files, [(vec![key], vec![first, first + 1, first + 2])]);
    }
    assert_eq!(written.len(), 5);
    let log = env.log();
    assert_eq!((log.most_open, log.opened.len(), log.runs), (2, 5, 0));
}

#[tokio::test]
async fn the_largest_buffer_goes_first() {
    let env = Env::new(None);
    let mut w = env.writer(3);
    w.write(0, b"small", batch(0..10)).await.unwrap();
    w.write(0, b"large", batch(0..4_000)).await.unwrap();
    w.write(0, b"middle", batch(0..1_000)).await.unwrap();
    // Held back, smaller than `large` and larger than `middle`.
    w.write(1, b"", batch(0..2_000)).await.unwrap();
    let used = w.used();
    let freed = w.shed(1).await.unwrap();
    assert_eq!(env.log().flushed, [(0, b"large".to_vec())]);
    assert_eq!(env.log().runs, 0);
    assert_eq!(w.used(), used - freed);
    // The pool itself reserves in larger steps.
    assert_eq!(w.mem.size(), w.used());
    w.shed(1).await.unwrap();
    assert_eq!(env.log().flushed.len(), 1);
    assert_eq!(env.log().runs, 1);
    w.shed(usize::MAX).await.unwrap();
    assert_eq!(w.used(), 0);
    let flushed: Vec<_> = env.log().flushed.iter().map(|(_, p)| p.clone()).collect();
    assert_eq!(
        flushed,
        [b"large".to_vec(), b"middle".to_vec(), b"small".to_vec()]
    );
    // Nothing is left to free.
    assert_eq!(w.shed(1).await.unwrap(), 0);
    let written = w.finish().await.unwrap();
    assert_eq!(written[1].files, [(b"".to_vec(), (0..2_000).collect())]);
}

#[tokio::test]
async fn refused_memory_ends_the_opening_of_files() {
    let env = Env::new(Some(64 << 10));
    let mut w = env.writer(64);
    let mut next = 0;
    for round in 0..40 {
        for key in 0..10_u8 {
            // Two keys come only after the pressure started.
            if key >= 8 && round < 20 {
                continue;
            }
            w.write(0, &[key], batch(next..next + 1_000)).await.unwrap();
            next += 1_000;
        }
    }
    assert!(!env.log().flushed.is_empty());
    assert!(env.log().opened.iter().all(|(_, key)| key[0] < 8));
    let written = w.finish().await.unwrap();
    assert_eq!(written.len(), 1);
    assert_eq!(written[0].rows, u64::try_from(next).unwrap());
    // One file per key, each with its rows in the order of the writes.
    assert_eq!(written[0].files.len(), 10);
    assert!(written[0].files.iter().all(|(_, v)| v.is_sorted()));
    let mut all: Vec<_> = written[0]
        .files
        .iter()
        .flat_map(|(_, v)| v.clone())
        .collect();
    all.sort_unstable();
    assert_eq!(all, (0..next).collect::<Vec<_>>());
    assert_eq!(env.pool.reserved(), 0);
}

#[tokio::test]
async fn many_runs_are_merged_before_they_are_read() {
    let env = Env::new(None);
    let mut w = env.writer(1);
    w.write(0, b"open", batch([0])).await.unwrap();
    let rounds = 200;
    for round in 0..rounds {
        // `b` is only in some runs.
        w.write(1, b"a", batch([round])).await.unwrap();
        if round % 3 == 0 {
            w.write(1, b"b", batch([round])).await.unwrap();
        }
        w.shed(usize::MAX).await.unwrap();
    }
    // The last rows stay in memory.
    w.write(1, b"b", batch([rounds])).await.unwrap();
    let written = w.finish().await.unwrap();
    let b = (0..rounds).step_by(3).chain([rounds]).collect();
    assert_eq!(
        written[1].files,
        [
            (b"a".to_vec(), (0..rounds).collect::<Vec<_>>()),
            (b"b".to_vec(), b),
        ]
    );
    let log = env.log();
    assert_eq!(log.most_readers, MAX_RUNS);
    assert_eq!(log.readers, 0);
    // However many runs are open, only the batch in use is charged.
    assert_eq!((log.most_charged, log.charged), (1, 0));
}

#[tokio::test]
async fn small_batches_of_a_key_are_joined() {
    let env = Env::new(None);
    let mut w = env.writer(1);
    w.write(0, b"open", batch([0])).await.unwrap();
    for i in 0..20_000 {
        w.write(1, b"k", batch([i])).await.unwrap();
    }
    let held = &w.held[&1];
    let pieces = &held.rows[b"k".as_slice()];
    // Full pieces and a logarithmic rest.
    assert!(pieces.len() < 32, "{} pieces", pieces.len());
    assert!(pieces.iter().all(|p| p.num_rows() <= JOINED_ROWS));
    let bytes: usize = pieces.iter().map(RecordBatch::get_array_memory_size).sum();
    assert_eq!(held.bytes, bytes);
    let written = w.finish().await.unwrap();
    assert_eq!(written[1].files, [(b"k".to_vec(), (0..20_000).collect())]);
}

#[tokio::test]
async fn after_a_failure_nothing_is_returned() {
    let env = Env::new(None);
    let mut w = env.writer(2);
    w.write(0, b"a", batch([1])).await.unwrap();
    env.log().refuse = Some(b"b".to_vec());
    w.write(0, b"b", batch([2])).await.unwrap_err();
    env.log().refuse = None;
    // The rows of `b` are lost, so neither more rows nor the end are accepted.
    w.write(0, b"a", batch([3])).await.unwrap_err();
    w.shed(1).await.unwrap_err();
    w.finish().await.unwrap_err();
    let log = env.log();
    assert!(!log.kept);
    assert_eq!(log.open, 0);
}

#[tokio::test]
async fn a_failure_at_the_end_keeps_no_file() {
    let env = Env::new(None);
    let mut w = env.writer(1);
    w.write(0, b"a", batch([1])).await.unwrap();
    w.write(0, b"b", batch([2])).await.unwrap();
    env.log().refuse = Some(b"b".to_vec());
    w.finish().await.unwrap_err();
    assert!(!env.log().kept);
    assert_eq!(env.log().open, 0);
    assert_eq!(env.pool.reserved(), 0);
}

/// Random keys, batch sizes, limits and requests to free memory against a plain map.
#[tokio::test]
async fn random_epochs_lose_and_repeat_no_row() {
    for seed in 1..=300_u64 {
        // xorshift64*
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut random = |below: u64| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % below
        };
        let env = Env::new(None);
        let max_open = usize::try_from(random(6)).unwrap();
        let mut w = env.writer(max_open);
        let mut expected: BTreeMap<u32, BTreeMap<Vec<u8>, Vec<i32>>> = BTreeMap::new();
        let mut next = 0;
        for _ in 0..random(120) {
            let section = u32::try_from(random(4)).unwrap();
            let partition = vec![u8::try_from(random(5)).unwrap()];
            let rows = i32::try_from(random(50)).unwrap();
            if rows > 0 {
                let keys = expected.entry(section).or_default();
                let all = keys.entry(partition.clone()).or_default();
                all.extend(next..next + rows);
            }
            let rows = batch(next..next + rows);
            next += 50;
            w.write(section, &partition, rows).await.unwrap();
            if random(4) == 0 {
                let bytes = usize::try_from(random(4_000)).unwrap();
                w.shed(bytes).await.unwrap();
            }
        }
        let written = w.finish().await.unwrap();
        let mut got = BTreeMap::new();
        for w in written {
            let rows: usize = w.files.iter().map(|(_, v)| v.len()).sum();
            assert_eq!(w.rows, rows as u64, "seed {seed}");
            let files = w.files.len();
            let keys: BTreeMap<_, _> = w.files.into_iter().collect();
            assert_eq!(keys.len(), files, "seed {seed}: two files of one key");
            got.insert(w.section, keys);
        }
        assert_eq!(got, expected, "seed {seed}");
        assert!(env.log().most_open <= max_open.max(1), "seed {seed}");
        assert_eq!(env.pool.reserved(), 0, "seed {seed}");
    }
}
