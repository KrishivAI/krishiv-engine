// SPDX-License-Identifier: Apache-2.0
//! Everything that is refused on an encrypted table, each before it writes a
//! file or commits.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use krishiv_memory::{MemoryConfig, MemoryPool as _, Reservation, TreePool};
use krishiv_plan::analyzer::{BoxFuture, TableChange};
use krishiv_plan::procedure::{ProcedureContext, ProcedureSource, ProcedureType, ProcedureValue};

use super::super::super::changelog::range::{ChangelogOptions, range_changes};
use super::super::super::dynamic::files::TableFiles;
use super::super::super::maintenance::alter::resolve;
use super::super::super::maintenance::snapshot::NewTable;
use super::super::super::maintenance::{ProcedureTables, procedure};
use super::super::super::metadata_tables::internal;
use super::super::super::storage::StorageRegistration;
use super::super::super::stream_source::{IcebergStreamOptions, IcebergStreamSource};
use super::super::super::write::TaskIds;
use super::*;

/// A catalog with one table, which also stages and registers only that one.
struct One {
    table: Mutex<Option<IcebergTable>>,
    storage: Mutex<Option<StorageRegistration>>,
}

impl std::fmt::Debug for One {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("One(..)")
    }
}

impl One {
    fn take(&self) -> IcebergTable {
        self.table.lock().unwrap().take().unwrap()
    }
}

impl ProcedureTables for One {
    fn open<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move { Ok(self.take()) })
    }

    fn stage_table<'a>(
        &'a self,
        _: &'a str,
        _: NewTable,
    ) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move { Ok(self.take()) })
    }

    fn register_storage(&self, _: &str) -> Result<(StorageRegistration, u64), KrishivError> {
        let storage = self.storage.lock().ok().and_then(|mut s| s.take());
        let storage = storage.ok_or_else(|| internal("the storage is taken".to_owned()))?;
        Ok((storage, 1 << 20))
    }
}

/// The table with one append, and its files and metadata before the refusal.
struct Before {
    secret: Secret,
    files: Vec<PathBuf>,
    metadata: TableMetadata,
}

impl Before {
    fn new() -> Self {
        let secret = Secret::new(&AVRO);
        secret.append(0, 3);
        Self {
            files: files(&secret),
            metadata: secret.catalog.metadata(),
            secret,
        }
    }

    fn assert_refused<T>(&self, what: &str, result: Result<T, KrishivError>) {
        let Err(e) = result else {
            panic!("{what} is not refused");
        };
        assert_unsupported(&e, "an encrypted Iceberg table");
        assert_eq!(files(&self.secret), self.files, "{what}");
        assert_eq!(self.secret.catalog.metadata(), self.metadata, "{what}");
    }

    fn tables(&self) -> Arc<One> {
        let on = self.secret.env.reg.registered().unwrap();
        Arc::new(One {
            table: Mutex::new(Some(self.secret.table())),
            storage: Mutex::new(Some(StorageRegistration::new(on.io, on.paths))),
        })
    }
}

fn files(secret: &Secret) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = walk(&local_path(&secret.env.at("secret")))
        .into_iter()
        .map(PathBuf::from)
        .collect();
    files.sort();
    files
}

fn mem() -> Reservation {
    let pool = TreePool::new(&MemoryConfig::default());
    let id = pool.register("refusals", None);
    Reservation::new(pool, id)
}

/// Arguments `name` accepts, so that only the table can be what it refuses.
fn arguments(name: &str, tables: &Arc<One>) -> Vec<ProcedureValue> {
    let p = procedure(name, Arc::clone(tables) as Arc<dyn ProcedureTables>).unwrap();
    p.parameters()
        .iter()
        .map(|p| match (p.required, p.data_type) {
            (false, _) => ProcedureValue::Null,
            (true, ProcedureType::String) => ProcedureValue::String("db.t".to_owned()),
            (true, ProcedureType::Int | ProcedureType::Long) => ProcedureValue::Long(1),
            (true, other) => panic!("{name}: a required {other:?}"),
        })
        .collect()
}

#[test]
fn procedures_that_write_files_are_refused() {
    let t = Before::new();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    for name in [
        "add_files",
        "rewrite_position_delete_files",
        "convert_equality_deletes",
        "compute_table_stats",
        "cherrypick_snapshot",
        "publish_changes",
    ] {
        let tables = t.tables();
        let args = arguments(name, &tables);
        let p = procedure(name, tables).unwrap();
        let got = t.secret.env.rt.block_on(p.call(&ctx, args));
        t.assert_refused(name, got);
    }
}

/// The procedures that work on an encrypted table need its key service: without
/// it they would write plain files, or fail after their commit.
#[test]
fn maintenance_without_the_key_service_is_refused() {
    let t = Before::new();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    for name in [
        "expire_snapshots",
        "rewrite_manifests",
        "rewrite_data_files",
        "remove_orphan_files",
    ] {
        let tables = t.tables();
        let args = arguments(name, &tables);
        tables.table.lock().unwrap().as_mut().unwrap().keys = None;
        let p = procedure(name, tables).unwrap();
        let got = t.secret.env.rt.block_on(p.call(&ctx, args));
        t.assert_refused(name, got);
    }
}

/// One that only reads the metadata works: the refusal is not for all.
#[test]
fn the_history_of_an_encrypted_table_is_listed() {
    let t = Before::new();
    let ctx = ProcedureContext::new("cat".to_owned(), None);
    let tables = t.tables();
    let args = arguments("ancestors_of", &tables);
    let p = procedure("ancestors_of", tables).unwrap();
    let rows = t.secret.env.rt.block_on(p.call(&ctx, args)).unwrap();
    assert_eq!(rows.num_rows(), 1);
}

/// `snapshot` into a table its properties, or the catalog's defaults, encrypt.
#[test]
fn a_snapshot_into_an_encrypted_table_is_refused() {
    let t = Before::new();
    let mut ctx = ProcedureContext::new("cat".to_owned(), None);
    let mut source = ProcedureSource::new(t.secret.env.at("source"), Some("parquet".to_owned()));
    source.name = "db.src".to_owned();
    // The columns of the staged table, so that its name mapping is no reason.
    source.properties = BTreeMap::from([(
        "schema.name-mapping.default".to_owned(),
        r#"[{"field-id": 1, "names": ["id"]}]"#.to_owned(),
    )]);
    ctx.source = Some(source);
    let tables = t.tables();
    let mut args = arguments("snapshot", &tables);
    args[0] = ProcedureValue::String("db.src".to_owned());
    let p = procedure("snapshot", tables).unwrap();
    let got = t.secret.env.rt.block_on(p.call(&ctx, args));
    t.assert_refused("snapshot", got);
}

#[test]
fn register_table_in_a_confined_session_is_refused() {
    let t = Before::new();
    let ctx = ProcedureContext::new("cat".to_owned(), None).with_confined(true);
    let tables = t.tables();
    let file = t.secret.env.at("secret/metadata/copy.metadata.json");
    std::fs::write(local_path(&file), serde_json::to_vec(&t.metadata).unwrap()).unwrap();
    let t = Before {
        files: files(&t.secret),
        ..t
    };
    let args = vec![
        ProcedureValue::String("db.copy".to_owned()),
        ProcedureValue::String(file),
    ];
    let p = procedure("register_table", tables).unwrap();
    let got = t.secret.env.rt.block_on(p.call(&ctx, args));
    t.assert_refused("register_table", got);
}

/// The files already written would stay as they are.
#[test]
fn the_encryption_properties_cannot_be_altered() {
    let encrypted = metadata("file:///t", FormatVersion::V3, &AVRO);
    let plain = metadata("file:///t", FormatVersion::V3, &[]);
    let set = |key: &str, value: &str| TableChange::SetProperty {
        key: key.to_owned(),
        value: value.to_owned(),
    };
    let remove = |key: &str| TableChange::RemoveProperty {
        key: key.to_owned(),
    };
    for (m, change) in [
        (&plain, set("encryption.key-id", "k1")),
        (&encrypted, set("encryption.key-id", "k2")),
        (&encrypted, remove("encryption.key-id")),
        (&encrypted, set("encryption.data-key-length", "32")),
    ] {
        let e = resolve("cat.db.t", m, std::slice::from_ref(&change), false).unwrap_err();
        let text = "can be set only when the table is created";
        assert!(e.to_string().contains(text), "{change:?}: {e}");
    }
    // The same value, and another property, are no change of the encryption.
    for change in [set("encryption.key-id", "k1"), set("owner", "me")] {
        resolve("cat.db.t", &encrypted, &[change], false).unwrap();
    }
}

#[test]
fn statistics_are_refused() {
    let t = Before::new();
    let table = t
        .secret
        .open()
        .row_level(RowLevelOperation::Delete)
        .unwrap();
    let got = t
        .secret
        .env
        .rt
        .block_on(table.table_stats(None, None, mem()));
    t.assert_refused("table_stats", got);
}

#[test]
fn a_materialized_view_is_not_written_to_it() {
    let t = Before::new();
    let pool = TreePool::new(&MemoryConfig::default());
    t.assert_refused("mv_sink", t.secret.table().mv_sink("main", pool));
}

#[test]
fn streams_are_refused() {
    let t = Before::new();
    let registered = t.secret.env.reg.registered().unwrap();
    let ids = TaskIds {
        partition_id: 0,
        attempt_id: 0,
        write_id: "w",
    };
    let got = TableFiles::default().add_section(0, &t.metadata, registered, ids, None, mem());
    t.assert_refused("a streaming write", got);

    let got = t.secret.env.rt.block_on(IcebergStreamSource::open(
        krishiv_types::stream::SourceId(1),
        t.secret.table(),
        Arc::new(|| panic!("the table is not loaded again")),
        IcebergStreamOptions::default(),
        krishiv_common::config::Config::new(),
        Arc::new(|_| panic!("nothing is scanned")),
    ));
    t.assert_refused("a streaming read", got);

    let options = ChangelogOptions::parse([]).unwrap();
    let table = t.secret.table();
    let got = t.secret.env.rt.block_on(range_changes(&table, &options));
    t.assert_refused("the change feed", got);
}
