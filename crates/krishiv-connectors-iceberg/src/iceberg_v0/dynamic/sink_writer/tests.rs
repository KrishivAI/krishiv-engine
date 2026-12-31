// SPDX-License-Identifier: Apache-2.0
//! Tests of the writer over several epochs, with real files and a catalog in memory.

use krishiv_types::stream::SinkId;

use super::super::prepared::sections;
use super::super::records::tests::Sink;
use super::super::task::tests::{Tables, VecRuns, World, consumer, typed, typed_input};
use super::*;

type TestWriter = SinkWriter<Arc<Tables>, Arc<Tables>, VecRuns>;

struct Run {
    world: World,
    sink: Sink,
    writer: TestWriter,
}

impl Run {
    fn new(dead_letter: bool) -> Self {
        let (world, sink) = (World::new(), Sink::new());
        let (resolver, settings) = world.parts(dead_letter);
        let parts = Parts {
            resolver,
            settings,
            runs: VecRuns,
            max_open: 8,
            consumer: consumer(),
            records: sink.records.clone(),
            preparer: Preparer {
                sink: SinkId::parse("s1").unwrap(),
                generation: 1,
                task: 2,
                attempt: 0,
            },
            branch: "main".to_owned(),
        };
        let writer = SinkWriter::new(parts, typed_input());
        Self {
            world,
            sink,
            writer,
        }
    }

    fn start(&mut self, number: u32) -> Result<()> {
        self.writer.start_epoch(Epoch {
            number: number.into(),
            at_micros: i64::from(number) * 1_000_000,
        })
    }

    fn write(&mut self, rows: &[(Option<&str>, Option<i64>)]) -> Result<()> {
        let batch = Batch::new(typed(rows));
        self.world.env.rt.block_on(self.writer.write(&batch))
    }

    fn prepare(&mut self, epoch: u64) -> Result<Vec<Section>> {
        let txn = self
            .world
            .env
            .rt
            .block_on(self.writer.prepare(EpochId(epoch)))?;
        assert_eq!(txn.epoch, EpochId(epoch));
        let sections = self.sink.run(sections(&self.sink.records, &txn))?;
        assert_eq!(txn.has_file_actions, !sections.is_empty());
        Ok(sections)
    }
}

/// `(table, epoch, rows)` of each section.
fn told(sections: &[Section]) -> Vec<(&str, u64, u64)> {
    let of = |s: &'_ Section| (s.files.epoch, s.files.rows);
    sections
        .iter()
        .map(|s| (s.table.as_str(), of(s).0, of(s).1))
        .collect()
}

#[test]
fn each_checkpoint_has_the_files_of_its_own_rows() {
    let mut run = Run::new(false);
    let mut locations = std::collections::HashSet::new();
    for epoch in 1..=3_u32 {
        run.start(epoch).unwrap();
        run.write(&[(Some("a"), Some(1)), (Some("a"), Some(2))])
            .unwrap();
        let sections = run.prepare(epoch.into()).unwrap();
        assert_eq!(told(&sections), [("a", epoch.into(), 2)]);
        for file in &sections[0].files.files {
            assert!(locations.insert(file.location().to_owned()));
        }
    }
    assert_eq!(run.world.files().len(), locations.len());
}

#[test]
fn an_epoch_without_rows_writes_nothing() {
    let mut run = Run::new(false);
    assert_eq!(run.prepare(1).unwrap(), []);
    run.start(2).unwrap();
    run.write(&[]).unwrap();
    assert_eq!(run.prepare(2).unwrap(), []);
    assert!(run.world.files().is_empty());
}

#[test]
fn a_checkpoint_covers_the_epochs_since_the_last_one() {
    let mut run = Run::new(true);
    run.start(4).unwrap();
    run.write(&[(Some("a"), Some(1)), (None, Some(2))]).unwrap();
    run.start(5).unwrap();
    run.write(&[(Some("a"), Some(3)), (None, Some(4))]).unwrap();
    let sections = run.prepare(5).unwrap();
    let mut told = told(&sections);
    told.sort_unstable();
    assert_eq!(told, [("a", 5, 2), ("dead", 5, 2)]);
}

#[test]
fn rows_need_a_started_epoch() {
    let mut run = Run::new(false);
    let row = [(Some("a"), Some(1))];
    run.write(&row).unwrap_err();
    run.start(1).unwrap();
    run.write(&row).unwrap();
    run.prepare(1).unwrap();
    run.write(&row).unwrap_err();
    // Neither error is of the task: the next epoch works.
    run.start(1).unwrap_err();
    run.start(2).unwrap();
    run.start(2).unwrap_err();
    run.write(&row).unwrap();
    assert_eq!(told(&run.prepare(2).unwrap()), [("a", 2, 1)]);
}

#[test]
fn a_writer_is_not_used_after_a_failure() {
    let mut run = Run::new(false);
    run.start(1).unwrap();
    // No table and no dead-letter table.
    run.write(&[(None, Some(1))]).unwrap_err();
    for error in [
        run.write(&[(Some("a"), Some(1))]).unwrap_err(),
        run.prepare(1).unwrap_err(),
    ] {
        assert!(error.to_string().contains("after a call"), "{error}");
    }

    // Rows of epoch 3 are not in the checkpoint of epoch 2.
    let mut run = Run::new(false);
    run.start(3).unwrap();
    run.write(&[(Some("a"), Some(1))]).unwrap();
    run.prepare(2).unwrap_err();
    run.prepare(3).unwrap_err();
}
