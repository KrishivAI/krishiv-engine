// SPDX-License-Identifier: Apache-2.0
//! Tests of the records in a local folder.

use std::path::PathBuf;
use std::sync::Arc;

use krishiv_exec::files::LocalPaths;
use krishiv_io::{IoConfig, IoScheduler, StoreId};

use super::super::clean::{Folder, plan_intents};
use super::super::defer::Files;
use super::super::intent::{Floor, Landed};
use super::*;

pub(crate) struct Sink {
    dir: tempfile::TempDir,
    runtime: tokio::runtime::Runtime,
    sched: Arc<IoScheduler>,
    paths: LocalPaths,
    pub(crate) records: Records,
}

impl Sink {
    pub(crate) fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let sched = IoScheduler::with_runtime(IoConfig::default(), runtime.handle().clone());
        let store = StoreId::new("file://");
        let files = object_store::local::LocalFileSystem::new();
        sched.register_store(store.clone(), Arc::new(files));
        let paths = LocalPaths::new(store, dir.path().to_string_lossy().into_owned());
        let root = paths.locate("cp/sinks/s1").unwrap();
        let records = Records::new(sched.context(), root);
        Self {
            dir,
            runtime,
            sched,
            paths,
            records,
        }
    }

    pub(crate) fn run<T>(&self, work: impl Future<Output = T>) -> T {
        self.runtime.block_on(work)
    }

    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join("cp/sinks/s1").join(name)
    }

    pub(crate) fn put(&self, name: &str, bytes: &[u8]) {
        let file = self.file(name);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(file, bytes).unwrap();
    }

    fn names(&self, folder: &str) -> Vec<String> {
        let names = self.run(self.records.list(folder)).unwrap();
        names.into_iter().collect()
    }
}

fn table(uuid: &str, first: u64) -> TableIntent {
    TableIntent {
        uuid: uuid.into(),
        branch: "main".into(),
        base: Some(41),
        landed_through: Landed::None,
        first,
    }
}

fn id(group: u64, generation: u64, n: u64) -> IntentId {
    IntentId {
        group,
        generation,
        n,
    }
}

fn deferred(epochs: &[u64], file: &str) -> Deferred<String> {
    let files = |epoch: &u64| Files {
        epoch: *epoch,
        schema_id: 0,
        spec_id: 0,
        rows: 3,
        files: vec![file.into()],
    };
    Deferred {
        table: "lake.events.a".into(),
        branch: "main".into(),
        at_ms: 5,
        denied: false,
        error: "503".into(),
        sections: epochs.iter().map(files).collect(),
    }
}

#[test]
fn an_empty_folder_has_no_records_and_no_floor() {
    let sink = Sink::new();
    let intents = sink.run(sink.records.intents()).unwrap();
    assert!(intents.records.is_empty() && intents.stable);
    assert_eq!(intents.proven_floor(), None);
    let deferred = sink.run(sink.records.deferred::<String>()).unwrap();
    assert!(deferred.is_empty());
    let touched = sink.run(sink.records.touched_before(9)).unwrap();
    assert_eq!(touched, TouchedRecords::default());
}

#[test]
fn an_intent_takes_the_next_free_number() {
    let sink = Sink::new();
    let write = |uuid: &str| {
        let tables = vec![table(uuid, 7)];
        sink.run(sink.records.write_intent(7, 2, 0, tables))
            .unwrap()
    };
    assert_eq!(write("a"), id(7, 2, 0));
    assert_eq!(write("b"), id(7, 2, 1));
    // The same record again is a lost answer, not a second record.
    assert_eq!(write("a"), id(7, 2, 0));
    sink.run(sink.records.write_floor(Floor::Group(0), 1))
        .unwrap();

    let intents = sink.run(sink.records.intents()).unwrap();
    let expected = [
        (id(7, 2, 0), vec![table("a", 7)]),
        (id(7, 2, 1), vec![table("b", 7)]),
    ];
    assert_eq!(intents.records, BTreeMap::from(expected));
    assert_eq!(intents.proven_floor(), Some(Floor::Group(0)));
}

#[test]
fn an_intent_gives_up_when_every_number_is_taken() {
    let sink = Sink::new();
    for n in 0..NUMBERS {
        sink.put(&format!("intents/e7/g2-{n}"), b"other");
    }
    let tables = vec![table("a", 7)];
    let result = sink.run(sink.records.write_intent(7, 2, 0, tables));
    assert!(matches!(result, Err(RecordsError::Taken(path)) if path.ends_with("intents/e7/g2-0")));
}

#[test]
fn an_unreadable_intent_takes_the_proof_away_and_stays() {
    let sink = Sink::new();
    sink.put("intents/e3/g1-0", br#"{"version":2}"#);
    sink.put("intents/e3/notes.txt", b"not ours");
    sink.run(sink.records.write_floor(Floor::Group(2), 1))
        .unwrap();
    let intents = sink.run(sink.records.intents()).unwrap();
    assert_eq!(intents.unreadable, ["e3/g1-0"]);
    assert_eq!(
        (intents.floor, intents.proven_floor()),
        (Some(Floor::Group(2)), None),
        "the floor file counts for the cleanup only"
    );

    let plan = plan_intents(&intents.records, 9, &HashSet::new(), intents.floor, 9);
    sink.run(sink.records.clean_intents(&intents, &plan, 1))
        .unwrap();
    assert_eq!(
        sink.names("intents"),
        ["e3/g1-0", "e3/notes.txt", "floor/2-g1"]
    );
}

#[test]
fn listings_that_never_agree_prove_nothing() {
    let intents = Intents {
        floor: Some(Floor::Group(4)),
        ..Intents::default()
    };
    assert_eq!(intents.proven_floor(), None);
    let stable = Intents {
        stable: true,
        ..intents
    };
    assert_eq!(stable.proven_floor(), Some(Floor::Group(4)));
}

#[test]
fn a_cleanup_raises_the_floor_and_deletes_by_name() {
    let sink = Sink::new();
    let write = |group, uuid: &str| {
        let tables = vec![table(uuid, group)];
        sink.run(sink.records.write_intent(group, 1, 0, tables))
            .unwrap();
    };
    sink.run(sink.records.write_floor(Floor::Group(0), 1))
        .unwrap();
    // `a` has a newer intent, `b` is old, `c` is recent.
    write(1, "a");
    write(2, "b");
    write(8, "a");
    write(9, "c");
    let intents = sink.run(sink.records.intents()).unwrap();
    // Another coordinator's record from after the listing.
    sink.run(sink.records.write_intent(2, 5, 0, vec![table("d", 2)]))
        .unwrap();

    let plan = plan_intents(&intents.records, 5, &HashSet::new(), intents.floor, 9);
    assert_eq!((plan.floor, plan.expired.len()), (Some(Floor::Group(2)), 1));
    sink.run(sink.records.clean_intents(&intents, &plan, 1))
        .unwrap();
    assert_eq!(
        sink.names("intents"),
        ["e2/g5-0", "e8/g1-0", "e9/g1-0", "floor/2-g1"]
    );
    // After a crash the same plan runs again.
    sink.run(sink.records.clean_intents(&intents, &plan, 1))
        .unwrap();
    assert_eq!(sink.names("intents").len(), 4);
}

#[test]
fn a_floor_that_cannot_be_written_keeps_the_expired_intents() {
    let sink = Sink::new();
    let tables = vec![table("a", 1)];
    sink.run(sink.records.write_intent(1, 1, 0, tables))
        .unwrap();
    // A file where the folder must be.
    sink.put("intents/floor", b"");
    let intents = sink.run(sink.records.intents()).unwrap();
    let plan = plan_intents(&intents.records, 5, &HashSet::new(), intents.floor, 9);
    assert_eq!(plan.expired, [id(1, 1, 0)]);
    let result = sink.run(sink.records.clean_intents(&intents, &plan, 1));
    assert!(matches!(result, Err(RecordsError::Storage(_))));
    assert!(sink.file("intents/e1/g1-0").exists());
}

#[test]
fn deferred_records_read_back_by_table_and_group() {
    let sink = Sink::new();
    for (key, group) in [("a/6d", 4), ("a/6d", 11), ("a/6e", 4), ("b/6d", 4)] {
        let record = deferred(&[group], "x");
        let write = sink.records.write_deferred(key, group, record);
        sink.run(write).unwrap();
    }
    sink.put("deferred/a/notes.txt", b"not ours");
    let tables = sink.run(sink.records.deferred::<String>()).unwrap();
    let groups = |key: &str| tables[key].keys().copied().collect::<Vec<_>>();
    assert_eq!(groups("a/6d"), [4, 11]);
    // Another branch of the same table.
    assert_eq!((groups("a/6e"), groups("b/6d")), (vec![4], vec![4]));
    assert_eq!(tables["a/6d"][&11], deferred(&[11], "x"));

    sink.run(sink.records.delete_deferred("a/6d", &[4, 5]))
        .unwrap();
    assert_eq!(
        sink.names("deferred"),
        ["a/6d/e11", "a/6e/e4", "a/notes.txt", "b/6d/e4"]
    );
}

#[test]
fn an_earlier_deferred_record_counts_if_it_has_every_epoch() {
    let sink = Sink::new();
    let write = |record| sink.run(sink.records.write_deferred("a/6d", 6, record));
    let first = deferred(&[5, 6], "first");
    assert_eq!(write(first.clone()).unwrap(), first);
    // The files in storage are the ones to commit.
    assert_eq!(write(deferred(&[6], "again")).unwrap(), first);
    // Epoch 4 would be lost.
    let short = write(deferred(&[4, 6], "again"));
    assert!(matches!(short, Err(RecordsError::Taken(_))));
    let branch = Deferred {
        branch: "audit".into(),
        ..deferred(&[6], "again")
    };
    assert!(matches!(write(branch), Err(RecordsError::Taken(_))));
}

#[test]
fn a_deferred_record_that_cannot_be_read_is_an_error() {
    let sink = Sink::new();
    sink.put("deferred/a/6d/e4", br#"{"version":1,"tab"#);
    let read = sink.run(sink.records.deferred::<String>());
    let Err(RecordsError::Unreadable { path, .. }) = read else {
        panic!("{read:?}");
    };
    assert!(path.ends_with("cp/sinks/s1/deferred/a/6d/e4"), "{path}");
    let write = sink.records.write_deferred("a/6d", 4, deferred(&[4], "x"));
    let write = sink.run(write);
    assert!(matches!(write, Err(RecordsError::Unreadable { .. })));
}

#[test]
fn a_skipped_record_keeps_every_epoch() {
    let sink = Sink::new();
    let skipped = |epochs: &[u64], reason: &str| Skipped {
        table: "lake.events.a".into(),
        rows: epochs.iter().map(|epoch| (*epoch, 3)).collect(),
        reason: reason.into(),
    };
    let write = |record| sink.run(sink.records.write_skipped("a/6d", 6, record));
    let first = skipped(&[5, 6], "the table is gone");
    assert_eq!(write(first.clone()).unwrap(), first);
    assert_eq!(write(skipped(&[6], "again")).unwrap(), first);
    assert!(matches!(
        write(skipped(&[7], "again")),
        Err(RecordsError::Taken(_))
    ));
}

#[test]
fn only_older_generations_give_their_touched_records() {
    let sink = Sink::new();
    let record = |table: &str| Touched {
        folders: vec![Folder {
            uuid: table.into(),
            prefix: format!("file:/lake/{table}/data/s1/"),
            namespace: vec!["db".into()],
            table: table.into(),
        }],
    };
    let touched = |generation, n| TouchedId {
        generation,
        task: 12,
        attempt: 0,
        n,
    };
    let write = |id, name| {
        let record = record(name);
        sink.run(sink.records.write_touched(id, &record)).unwrap()
    };
    assert_eq!(write(touched(2, 0), "a"), touched(2, 0));
    assert_eq!(write(touched(2, 0), "b"), touched(2, 1));
    write(touched(3, 0), "c");
    sink.put("touched/g1/0-0-0", b"{}");

    let found = sink.run(sink.records.touched_before(3)).unwrap();
    let expected = [(touched(2, 0), record("a")), (touched(2, 1), record("b"))];
    assert_eq!(found.records, BTreeMap::from(expected));
    assert_eq!(found.unreadable, ["g1/0-0-0"]);

    sink.run(sink.records.delete_touched(&[touched(2, 0)]))
        .unwrap();
    assert_eq!(
        sink.names("touched"),
        ["g1/0-0-0", "g2/12-0-1", "g3/12-0-0"]
    );
}

#[test]
fn missing_files_are_named_once() {
    let sink = Sink::new();
    sink.put("a.parquet", b"x");
    let url = |name: &str| krishiv_exec::files::file_url(&sink.file(name));
    let urls = [
        url("c.parquet"),
        url("a.parquet"),
        url("b.parquet"),
        url("c.parquet"),
    ];
    let context = sink.sched.context();
    let missing = missing_files(&context, &sink.paths, urls.iter().map(String::as_str));
    assert_eq!(
        sink.run(missing).unwrap(),
        [url("b.parquet"), url("c.parquet")]
    );
}
