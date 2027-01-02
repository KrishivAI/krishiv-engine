// SPDX-License-Identifier: Apache-2.0
//! `MetastoreCommit` (IF-2 PR 2, design note `0.4-hms-glue.md` §3) over an in-memory
//! `PointerStore` whose swap answers can be scripted: the next metadata file's name, codec and
//! directory, each swap answer's cleanup, the refusals before anything is written, and the
//! append loop end to end (a plain append, a foreign commit rebased over, a swap conflict).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::{SnapshotReference, SnapshotRetention, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};

use super::append_tests::{MAX, rows};
use super::commit::{CommitContext, CommitOutcome, CommitTable, commit_append};
use super::commit_tests::{Case, INIT, MINE, OUR_KEY, OURS, case_with};
use super::metastore_commit::MetastoreCommit;
use super::sink_tests::local_path;
use crate::pointer_store::{Pointer, PointerStore, Proposed, SwapOutcome};

/// A scripted swap answer, used instead of the real compare-and-set.
#[derive(Clone, Copy)]
pub(super) enum Answer {
    Conflict,
    Unknown,
    Failed,
}

pub(super) struct Store {
    pointer: Mutex<Pointer>,
    script: Mutex<VecDeque<Answer>>,
    swaps: Mutex<Vec<String>>,
    fail_reads: Mutex<bool>,
    /// A location containing this text is refused by `check_location`.
    pub(super) refused: Mutex<Option<String>>,
}

impl Store {
    pub(super) fn new(location: &str) -> Arc<Self> {
        Arc::new(Self {
            pointer: Mutex::new(Pointer::new(location, Some("1".to_owned()))),
            script: Mutex::new(VecDeque::new()),
            swaps: Mutex::new(Vec::new()),
            fail_reads: Mutex::new(false),
            refused: Mutex::new(None),
        })
    }

    pub(super) fn script(&self, answers: &[Answer]) {
        self.script.lock().unwrap().extend(answers);
    }

    pub(super) fn location(&self) -> String {
        self.pointer.lock().unwrap().location.clone()
    }

    pub(super) fn swaps(&self) -> Vec<String> {
        self.swaps.lock().unwrap().clone()
    }
}

#[async_trait]
impl PointerStore for Store {
    fn name(&self) -> String {
        "hms.db.t".to_owned()
    }

    fn check_location(&self, location: &str) -> Result<(), KrishivError> {
        let refused = self.refused.lock().map_err(|_| InternalError {
            message: "poisoned".to_owned(),
        })?;
        match refused.as_deref() {
            Some(bad) if location.contains(bad) => Err(InternalError {
                message: format!("location refused: {location}"),
            }
            .into()),
            _ => Ok(()),
        }
    }

    async fn current(&self) -> Result<Pointer, KrishivError> {
        if *self.fail_reads.lock().unwrap() {
            return Err(InternalError {
                message: "metastore down".to_owned(),
            }
            .into());
        }
        Ok(self.pointer.lock().unwrap().clone())
    }

    async fn swap(&self, base: &Pointer, proposed: Proposed<'_>) -> SwapOutcome {
        let new = proposed.location;
        assert_eq!(proposed.metadata.uuid(), proposed.base.uuid());
        self.swaps.lock().unwrap().push(new.to_owned());
        match self.script.lock().unwrap().pop_front() {
            Some(Answer::Conflict) => return SwapOutcome::Conflict,
            Some(Answer::Unknown) => return SwapOutcome::Unknown("read timed out".to_owned()),
            Some(Answer::Failed) => {
                return SwapOutcome::Failed(
                    InternalError {
                        message: "access denied".to_owned(),
                    }
                    .into(),
                );
            }
            None => {}
        }
        let mut pointer = self.pointer.lock().unwrap();
        if *pointer != *base {
            return SwapOutcome::Conflict;
        }
        let version = pointer
            .version
            .as_deref()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        *pointer = Pointer::new(new, Some(version.to_string()));
        SwapOutcome::Swapped
    }
}

/// A [`Case`] (its table at the test catalog's `v101-test.metadata.json`) with a store pointing
/// at that file and the commit under test.
pub(super) struct Fixture {
    pub(super) c: Case,
    pub(super) store: Arc<Store>,
    commit: MetastoreCommit,
}

pub(super) fn fixture(properties: &[(&str, &str)]) -> Fixture {
    fixture_capped(properties, MAX)
}

fn fixture_capped(properties: &[(&str, &str)], max_metadata_bytes: u64) -> Fixture {
    let c = case_with(2, properties);
    let store = Store::new(&c.cat.metadata().1);
    let commit = MetastoreCommit::new(
        Arc::clone(&store) as Arc<dyn PointerStore>,
        c.env.reg.file_io(),
        c.env.reg.registered().unwrap(),
        max_metadata_bytes,
    );
    Fixture { c, store, commit }
}

impl Fixture {
    fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        self.c
            .env
            .rt
            .block_on(self.commit.commit(requirements, updates))
    }

    pub(super) fn set(&self, key: &str, value: &str) -> CommitOutcome {
        self.commit(vec![], vec![set_property(key, value)])
    }

    /// The table's metadata as the pointer names it, read back through the commit.
    pub(super) fn current(&self) -> (TableMetadata, String) {
        let (m, at) = self
            .c
            .env
            .rt
            .block_on(self.commit.load_located(false))
            .unwrap();
        (m, at.unwrap())
    }

    /// The names in the table's `metadata/` directory ending in `metadata.json`.
    pub(super) fn metadata_files(&self) -> Vec<String> {
        metadata_files_in(&format!("{}/metadata", self.c.base.location()))
    }

    /// The loop's append of the case's write through this commit.
    fn append(&mut self) -> Result<TableMetadata, KrishivError> {
        let io = self.c.env.reg.file_io();
        let cx = CommitContext {
            io: &io,
            clock: self.c.clock.as_ref(),
            max_metadata_bytes: MAX,
        };
        self.c.env.rt.block_on(commit_append(
            &self.commit,
            cx,
            &self.c.base,
            &mut self.c.new,
            super::append_tests::ids(OUR_KEY),
        ))
    }
}

fn metadata_files_in(dir: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(local_path(dir))
        .map(|d| {
            d.map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|n| n.ends_with("metadata.json"))
                .collect()
        })
        .unwrap_or_default();
    names.sort();
    names
}

pub(super) fn set_property(key: &str, value: &str) -> TableUpdate {
    TableUpdate::SetProperties {
        updates: HashMap::from([(key.to_owned(), value.to_owned())]),
    }
}

fn file_name(location: &str) -> &str {
    location.rsplit('/').next().unwrap()
}

pub(super) fn committed(outcome: CommitOutcome) -> TableMetadata {
    match outcome {
        CommitOutcome::Committed(m) => *m,
        other => panic!("not committed: {other:?}"),
    }
}

pub(super) fn failed(outcome: CommitOutcome) -> KrishivError {
    match outcome {
        CommitOutcome::Failed(e) => e,
        other => panic!("not failed: {other:?}"),
    }
}

/// The base name `v101-test.metadata.json` carries no version, so the first file is `00000-`
/// (Java's `parseVersion` answering -1); the next counts from it. Each commit moves the pointer
/// to a plain JSON file holding the update, and a load reads it back with its location.
#[test]
fn commits_write_the_next_file_and_move_the_pointer() {
    let f = fixture(&[]);
    let base = f.store.location();
    assert!(file_name(&base).starts_with("v101-"), "{base}");

    let m = committed(f.set("k", "1"));
    assert_eq!(m.properties().get("k").map(String::as_str), Some("1"));
    let first = f.store.location();
    let name = file_name(&first);
    assert!(
        name.starts_with("00000-") && name.ends_with(".metadata.json"),
        "{name}"
    );
    assert!(!name.ends_with(".gz.metadata.json"), "{name}");
    let bytes = std::fs::read(local_path(&first)).unwrap();
    assert_eq!(bytes.first(), Some(&b'{'));
    // The new file logs the one it replaced.
    assert_eq!(
        m.metadata_log().last().map(|l| l.metadata_file.as_str()),
        Some(base.as_str())
    );

    committed(f.set("k", "2"));
    let second = f.store.location();
    assert!(file_name(&second).starts_with("00001-"), "{second}");
    let (m, at) = f.current();
    assert_eq!(at, second);
    assert_eq!(m.properties().get("k").map(String::as_str), Some("2"));
    assert_eq!(f.c.env.rt.block_on(f.commit.load(true)).unwrap(), m);
    assert_eq!(f.commit.name(), "hms.db.t");
}

/// An unmet requirement is a conflict found before anything is written: no file, no swap.
#[test]
fn an_unmet_requirement_is_a_conflict_and_writes_nothing() {
    let f = fixture(&[]);
    let before = f.metadata_files();
    let outcome = f.commit(
        vec![TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: 99,
        }],
        vec![set_property("k", "1")],
    );
    assert!(
        matches!(
            outcome,
            CommitOutcome::Conflict {
                stale: false,
                class: None
            }
        ),
        "{outcome:?}"
    );
    assert!(f.store.swaps().is_empty());
    assert_eq!(f.metadata_files(), before);
}

/// An update the builder refuses fails the commit before a file is written.
#[test]
fn a_refused_update_fails_and_writes_nothing() {
    let f = fixture(&[]);
    let before = f.metadata_files();
    let e = failed(f.commit(
        vec![],
        vec![TableUpdate::SetSnapshotRef {
            ref_name: "main".to_owned(),
            reference: SnapshotReference::new(424_242, SnapshotRetention::branch(None, None, None)),
        }],
    ));
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitFailed);
    assert!(e.to_string().contains("an update was refused"), "{e}");
    assert!(f.store.swaps().is_empty());
    assert_eq!(f.metadata_files(), before);
}

/// A failed pointer read and a metadata file over `krishiv.catalog.maxMetadataBytes` both fail
/// the commit, naming the table, and write nothing; a load returns the error.
#[test]
fn an_unread_or_oversized_base_fails() {
    let f = fixture(&[]);
    *f.store.fail_reads.lock().unwrap() = true;
    let e = failed(f.set("k", "1"));
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitFailed);
    let text = e.to_string();
    assert!(
        text.contains("hms.db.t") && text.contains("metastore down"),
        "{text}"
    );
    assert!(f.c.env.rt.block_on(f.commit.load(false)).is_err());

    let f = fixture_capped(&[], 16);
    let before = f.metadata_files();
    let e = failed(f.set("k", "1"));
    assert!(e.to_string().contains("was not read"), "{e}");
    assert!(f.store.swaps().is_empty());
    assert_eq!(f.metadata_files(), before);
}

/// A current metadata file that is damaged is reported under its own class, naming the file and the
/// reason: one that is not JSON, one whose gzip data is broken.
#[test]
fn a_damaged_metadata_file_is_named() {
    for (bytes, reason) in [
        (&b"{ not json"[..], "does not parse"),
        (&b"\x1f\x8b broken"[..], "does not decompress"),
    ] {
        let f = fixture(&[]);
        let at = f.store.location();
        std::fs::write(local_path(&at), bytes).unwrap();
        let e = f.c.env.rt.block_on(f.commit.load(false)).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergMetadataUnreadable
        );
        let text = e.to_string();
        assert!(text.contains(&at) && text.contains(reason), "{text}");
    }
}

/// An intact gzip metadata file that decompresses past the limit is a limit error, not a damaged
/// file: its answer is to raise the limit, not to restore the file.
#[test]
fn a_metadata_file_over_the_limit_is_not_called_damaged() {
    use std::io::Write as _;
    let f = fixture_capped(&[], 50_000);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&vec![b' '; 100_000]).unwrap();
    let at = f.store.location();
    std::fs::write(local_path(&at), gz.finish().unwrap()).unwrap();
    let e = f.c.env.rt.block_on(f.commit.load(false)).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
    let text = e.to_string();
    assert!(
        text.contains(&at) && text.contains("krishiv.catalog.maxMetadataBytes"),
        "{text}"
    );
}

/// The swap's answers: a conflict and a failure delete the new file (the pointer never named
/// it); an unknown answer keeps it, as the table may point at it.
#[test]
fn each_swap_answer_cleans_up_as_its_outcome_says() {
    let f = fixture(&[]);
    let before = f.metadata_files();
    f.store
        .script(&[Answer::Conflict, Answer::Failed, Answer::Unknown]);

    let outcome = f.set("k", "1");
    assert!(
        matches!(
            outcome,
            CommitOutcome::Conflict {
                stale: false,
                class: None
            }
        ),
        "{outcome:?}"
    );
    assert_eq!(f.metadata_files(), before);

    let e = failed(f.set("k", "1"));
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergCommitFailed);
    assert!(e.to_string().contains("refused the swap"), "{e}");
    assert_eq!(f.metadata_files(), before);

    let outcome = f.set("k", "1");
    assert!(
        matches!(&outcome, CommitOutcome::Unknown(why) if why == "read timed out"),
        "{outcome:?}"
    );
    let kept = f.store.swaps()[2].clone();
    assert!(local_path(&kept).exists(), "{kept}");
    assert_eq!(f.metadata_files().len(), before.len() + 1);
    // Nothing moved: the pointer still names the base.
    assert!(file_name(&f.store.location()).starts_with("v101-"));
}

/// `write.metadata.compression-codec=gzip` writes `*.gz.metadata.json` gzip bytes, and the
/// next commit reads that file back.
#[test]
fn gzip_metadata_is_written_and_read_back() {
    let f = fixture(&[("write.metadata.compression-codec", "gzip")]);
    committed(f.set("k", "1"));
    let first = f.store.location();
    assert!(file_name(&first).ends_with(".gz.metadata.json"), "{first}");
    let bytes = std::fs::read(local_path(&first)).unwrap();
    assert_eq!(bytes.get(..2), Some(&[0x1f, 0x8b][..]));

    let m = committed(f.set("k", "2"));
    assert_eq!(m.properties().get("k").map(String::as_str), Some("2"));
    let second = f.store.location();
    assert!(file_name(&second).starts_with("00001-"), "{second}");
    assert_eq!(f.current().0, m);
}

/// A directory the catalog's rules refuse (the metastore chose the base, `write.metadata.path`
/// names another) gets no file and no swap.
#[test]
fn a_refused_location_writes_and_swaps_nothing() {
    let f = fixture(&[]);
    *f.store.refused.lock().unwrap() = Some("elsewhere".to_owned());
    let dir = f.c.env.at("elsewhere");
    let outcome = f.set("write.metadata.path", &dir);
    let e = failed(outcome);
    assert!(e.to_string().contains("location refused"), "{e}");
    assert!(f.store.swaps().is_empty());
    assert!(metadata_files_in(&dir).is_empty());
}

/// A table whose metadata file names a refused `location` is refused on load, before an append
/// writes a manifest, a manifest list or a data file there.
#[test]
fn a_refused_table_location_is_refused_on_load() {
    let f = fixture(&[]);
    let base = f.c.base.location().to_owned();
    *f.store.refused.lock().unwrap() = Some(base.clone());
    let e =
        f.c.env
            .rt
            .block_on(f.commit.load_located(false))
            .unwrap_err();
    assert!(e.to_string().contains("location refused"), "{e}");
    let before = metadata_files_in(&format!("{base}/metadata"));
    let mut f = f;
    assert!(f.append().is_err());
    assert_eq!(metadata_files_in(&format!("{base}/metadata")), before);
    assert!(f.store.swaps().is_empty());
}

/// `write.metadata.path` places the new file in that directory.
#[test]
fn write_metadata_path_places_the_file() {
    let f = fixture(&[]);
    let dir = f.c.env.at("elsewhere");
    committed(f.set("write.metadata.path", &dir));
    let at = f.store.location();
    assert!(at.starts_with(&format!("{dir}/00000-")), "{at}");
    assert_eq!(metadata_files_in(&dir).len(), 1);
}

/// `write.metadata.delete-after-commit.enabled` with `previous-versions-max=1` deletes the
/// metadata files that fall out of the log; without it they stay.
#[test]
fn delete_after_commit_removes_expired_metadata_files() {
    let props = [("write.metadata.previous-versions-max", "1")];
    let f = fixture(&props);
    committed(f.set("a", "1"));
    let first = f.store.location();
    committed(f.set("a", "2"));
    committed(f.set("a", "3"));
    assert!(
        local_path(&first).exists(),
        "kept without the switch: {first}"
    );

    let f = fixture(&[
        ("write.metadata.previous-versions-max", "1"),
        ("write.metadata.delete-after-commit.enabled", "true"),
    ]);
    let base = f.store.location();
    committed(f.set("a", "1"));
    let first = f.store.location();
    let m = committed(f.set("a", "2"));
    assert_eq!(m.metadata_log().len(), 1);
    assert!(!local_path(&base).exists(), "expired base kept: {base}");
    assert!(
        local_path(&first).exists(),
        "the logged file deleted: {first}"
    );
    committed(f.set("a", "3"));
    assert!(!local_path(&first).exists(), "expired file kept: {first}");
    assert!(local_path(&f.store.location()).exists());
}

/// An expired metadata file whose location the catalog's rules refuse is kept, never deleted.
#[test]
fn an_expired_file_at_a_refused_location_is_kept() {
    let f = fixture(&[
        ("write.metadata.previous-versions-max", "1"),
        ("write.metadata.delete-after-commit.enabled", "true"),
    ]);
    let base = f.store.location();
    committed(f.set("a", "1"));
    *f.store.refused.lock().unwrap() = Some(base.clone());
    // The base falls out of the log on this commit; its location is refused, so it stays.
    let first = f.store.location();
    *f.store.refused.lock().unwrap() = Some(
        std::path::Path::new(&base)
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned(),
    );
    committed(f.set("a", "2"));
    assert!(
        local_path(&base).exists(),
        "refused expired file deleted: {base}"
    );
    assert!(local_path(&first).exists());
}

/// The append loop through the metastore commit: one request, add-snapshot and set-snapshot-ref
/// applied, the rows read back from the file the pointer names.
#[test]
fn an_append_commits_through_the_pointer() {
    let mut f = fixture(&[]);
    let m = f.append().unwrap();
    assert_eq!(m.current_snapshot_id(), Some(OURS));
    assert_eq!(f.store.swaps().len(), 1);
    let (read, at) = f.current();
    assert_eq!(read.current_snapshot_id(), Some(OURS));
    assert_eq!(rows(&f.c.env, &at), [INIT, MINE]);
}

/// A foreign writer moved `main` first: the first attempt's requirement fails before a file is
/// written, the loop rebases on the refreshed table and the second request lands on top.
#[test]
fn a_foreign_commit_is_rebased_over() {
    let mut f = fixture(&[]);
    let foreign = f.c.foreign("theirs.parquet", 901, "main");
    let request = f.c.env.rt.block_on(foreign(f.c.base.clone()));
    committed(f.commit(request.0, request.1));
    let m = f.append().unwrap();
    let ours = m.snapshot_by_id(OURS).unwrap();
    assert_eq!(ours.parent_snapshot_id(), Some(901));
    assert_eq!(f.store.swaps().len(), 2, "the foreign swap and ours");
    let at = f.store.location();
    assert_eq!(rows(&f.c.env, &at), [INIT, MINE, "901|1|theirs.parquet"]);
}

/// A swap conflict with the pointer unmoved (a lost race the store reports): the new file is
/// deleted, the loop's own-key search finds nothing and the rebased attempt lands; then
/// remove-snapshots and set-properties through the same store.
#[test]
fn a_swap_conflict_in_the_loop_retries_then_other_updates_apply() {
    let mut f = fixture(&[]);
    let before = f.metadata_files();
    f.store.script(&[Answer::Conflict]);
    let m = f.append().unwrap();
    assert_eq!(m.current_snapshot_id(), Some(OURS));
    assert_eq!(f.store.swaps().len(), 2);
    assert!(!local_path(&f.store.swaps()[0]).exists());
    assert_eq!(f.metadata_files().len(), before.len() + 1);

    let init = m
        .snapshot_by_id(OURS)
        .unwrap()
        .parent_snapshot_id()
        .unwrap();
    let m = committed(f.commit(
        vec![TableRequirement::RefSnapshotIdMatch {
            r#ref: "main".to_owned(),
            snapshot_id: Some(OURS),
        }],
        vec![
            TableUpdate::RemoveSnapshots {
                snapshot_ids: vec![init],
            },
            set_property("owner", "etl"),
        ],
    ));
    assert!(m.snapshot_by_id(init).is_none());
    assert_eq!(m.properties().get("owner").map(String::as_str), Some("etl"));
    assert_eq!(f.current().0, m);
}

/// `IcebergTable::with_pointer_store` attaches the metastore commit: a procedure's committer
/// commits through the store.
#[test]
fn a_table_with_a_pointer_store_commits_through_it() {
    let f = fixture(&[]);
    let at = f.store.location();
    let table =
        f.c.env
            .rt
            .block_on(super::table::IcebergTable::load(
                &f.c.env.reg,
                &at,
                "db",
                "t",
            ))
            .unwrap()
            .with_pointer_store(Arc::clone(&f.store) as Arc<dyn PointerStore>);
    let (committer, _, _) = table.maintenance_parts(super::sink::io_clock).unwrap();
    assert_eq!(committer.name(), "hms.db.t");
    let outcome =
        f.c.env
            .rt
            .block_on(committer.commit(vec![], vec![set_property("k", "1")]));
    committed(outcome);
    assert!(file_name(&f.store.location()).starts_with("00000-"));
}

/// The expire procedure's checked load reads a gzip metadata file (it read plain JSON only),
/// and refuses one that decompresses past the parse limit.
#[test]
fn the_checked_load_reads_gzip_metadata() {
    use super::maintenance::expire::checked_load_located;
    let f = fixture(&[("write.metadata.compression-codec", "gzip")]);
    let m = committed(f.set("k", "1"));
    let io = f.c.env.reg.file_io();
    let (read, at) =
        f.c.env
            .rt
            .block_on(checked_load_located(&f.commit, &io, MAX))
            .unwrap();
    assert!(file_name(&at).ends_with(".gz.metadata.json"), "{at}");
    assert_eq!(read, m);

    let compressed = std::fs::metadata(local_path(&at)).unwrap().len();
    let e =
        f.c.env
            .rt
            .block_on(checked_load_located(&f.commit, &io, compressed + 1))
            .unwrap_err();
    assert!(
        e.to_string().contains("differs from its metadata file"),
        "{e}"
    );
}

/// The helpers' refusals: a metadata file name already taken is never replaced, a codec iceberg
/// does not allow for metadata is an internal error (the table property is refused before:
/// `zstd` fails the commit naming it), and a delete the store cannot place only warns.
#[test]
fn a_taken_name_an_unknown_codec_and_an_unplaced_delete_are_refused() {
    use std::str::FromStr as _;

    use iceberg::MetadataLocation;
    use iceberg::compression::CompressionCodec;

    use super::metastore_commit::encode;

    let f = fixture(&[]);
    let m = committed(f.set("k", "1"));
    let taken = f.store.location();
    let location = MetadataLocation::from_str(&taken).unwrap();
    let before = std::fs::read(local_path(&taken)).unwrap();
    let e =
        f.c.env
            .rt
            .block_on(f.commit.write_new(&m, &location))
            .unwrap_err();
    assert!(e.to_string().contains("is already there"), "{e}");
    assert_eq!(std::fs::read(local_path(&taken)).unwrap(), before);

    let e = encode(&m, CompressionCodec::Lz4).unwrap_err();
    assert!(e.to_string().contains("does not compress"), "{e}");
    assert_eq!(
        encode(&m, CompressionCodec::None).unwrap().first(),
        Some(&b'{')
    );

    let e = failed(f.set("write.metadata.compression-codec", "zstd"));
    assert!(e.to_string().contains("zstd"), "{e}");

    f.c.env.rt.block_on(
        f.commit
            .delete("unregistered://nowhere/t/metadata/x.metadata.json"),
    );
    assert!(local_path(&taken).exists());
}
