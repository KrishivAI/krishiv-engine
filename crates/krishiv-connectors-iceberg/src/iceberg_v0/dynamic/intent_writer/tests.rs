// SPDX-License-Identifier: Apache-2.0
//! Tests of sharing records between tables.

use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::super::intent::Landed;
use super::*;

/// Keeps records in memory. Each one waits for a permit first.
struct Memory {
    permits: Semaphore,
    records: Mutex<Vec<(IntentId, Vec<String>)>>,
    /// This many of the next records fail.
    failures: Mutex<usize>,
    /// Numbers below this one are taken.
    free_from: u64,
}

impl Memory {
    fn new(permits: usize) -> Self {
        Self {
            permits: Semaphore::new(permits),
            records: Mutex::default(),
            failures: Mutex::default(),
            free_from: 0,
        }
    }

    /// The number, group and size of each record.
    fn sizes(&self) -> Vec<(u64, u64, usize)> {
        let records = self.records.lock().unwrap();
        let size = |(id, tables): &(IntentId, Vec<String>)| (id.n, id.group, tables.len());
        records.iter().map(size).collect()
    }
}

impl IntentStore for Arc<Memory> {
    async fn create(
        &self,
        group: u64,
        generation: u64,
        n: u64,
        tables: Vec<TableIntent>,
    ) -> Result<IntentId, RecordsError> {
        self.permits.acquire().await.unwrap().forget();
        {
            let mut failures = self.failures.lock().unwrap();
            if *failures > 0 {
                *failures -= 1;
                return Err(RecordsError::Taken("x".into()));
            }
        }
        let id = IntentId {
            group,
            generation,
            n: n.max(self.free_from),
        };
        let uuids = tables.into_iter().map(|t| t.uuid).collect();
        self.records.lock().unwrap().push((id, uuids));
        Ok(id)
    }
}

fn table(uuid: impl std::fmt::Display) -> TableIntent {
    TableIntent {
        uuid: format!("{uuid}"),
        branch: "main".into(),
        base: None,
        landed_through: Landed::None,
        first: 1,
    }
}

/// Runs `writes` so that all of them wait before the first gets its turn.
async fn together<F: Future>(
    writer: &IntentWriter<Arc<Memory>>,
    writes: impl IntoIterator<Item = F>,
) -> Vec<F::Output> {
    let turn = writer.next.lock().await;
    let mut all = std::pin::pin!(futures::future::join_all(writes));
    assert!(futures::poll!(&mut all).is_pending());
    drop(turn);
    all.await
}

fn writer(memory: &Arc<Memory>) -> IntentWriter<Arc<Memory>> {
    IntentWriter::new(Arc::clone(memory), 3)
}

#[tokio::test]
async fn tables_that_wait_share_a_record() {
    let memory = Arc::new(Memory::new(100));
    let writer = writer(&memory);
    let writes = (0..250).map(|i| writer.write(5, table(i)));
    let ids = together(&writer, writes).await;

    // All were waiting when the first got its turn.
    assert_eq!(memory.sizes(), [(0, 5, 100), (1, 5, 100), (2, 5, 50)]);
    let records = memory.records.lock().unwrap();
    for (i, id) in ids.into_iter().enumerate() {
        let id = id.unwrap();
        let (_, tables) = records.iter().find(|(found, _)| *found == id).unwrap();
        assert!(tables.contains(&i.to_string()), "{i}");
    }
}

#[tokio::test]
async fn groups_do_not_share_and_numbers_grow() {
    let memory = Arc::new(Memory::new(100));
    let writer = writer(&memory);
    let writes = [(5, "a"), (4, "b"), (5, "c")].map(|(group, t)| writer.write(group, table(t)));
    together(&writer, writes).await;
    writer.write(5, table("a")).await.unwrap();
    assert_eq!(memory.sizes(), [(0, 5, 2), (1, 4, 1), (2, 5, 1)]);
}

#[tokio::test]
async fn a_taken_number_moves_the_next_ones() {
    let mut memory = Memory::new(100);
    memory.free_from = 7;
    let memory = Arc::new(memory);
    let writer = writer(&memory);
    assert_eq!(writer.write(5, table("a")).await.unwrap().n, 7);
    assert_eq!(writer.write(5, table("a")).await.unwrap().n, 8);
}

#[tokio::test]
async fn an_error_reaches_every_table_of_the_record() {
    let memory = Arc::new(Memory::new(100));
    *memory.failures.lock().unwrap() = 1;
    let writer = writer(&memory);
    let writes = (0..3).map(|i| writer.write(5, table(i)));
    let ids = together(&writer, writes).await;
    assert!(ids.iter().all(Result::is_err));
    assert!(memory.sizes().is_empty());
    assert_eq!(writer.write(5, table(0)).await.unwrap().n, 1);
}

#[tokio::test]
async fn a_dropped_writer_leaves_nobody_behind() {
    let memory = Arc::new(Memory::new(0));
    let writer = writer(&memory);
    let first = writer.write(5, table("a"));
    let second = writer.write(5, table("b"));
    let short = Duration::from_millis(50);
    let first = timeout(short, first);
    // The first takes both tables into its record, and is dropped while it writes.
    let later = async {
        tokio::time::sleep(short * 2).await;
        memory.permits.add_permits(1);
    };
    let (first, second, ()) = tokio::join!(first, second, later);
    assert!(first.is_err());
    assert_eq!(second.unwrap().n, 1);
    let records = memory.records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1, ["b"]);
}
