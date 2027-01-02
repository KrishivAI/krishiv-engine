// SPDX-License-Identifier: Apache-2.0
//! Scans of encrypted Avro data and delete files through SQL: the table Iceberg
//! Java 1.12.0 wrote, tables of ours whose files are encrypted afterwards, and
//! changed files, each of which must fail and never give rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType as A;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, Struct};
use krishiv_common::error::{ErrorClass, KrishivError};

use super::cow_tests::{add_deletes, append, create};
use super::encrypted_file::tests::{AAD, BLOCK, CIPHER_BLOCK, KEY, encrypt, key_metadata};
use super::encrypted_plan_tests::{
    encrypted_snapshot, metadata, opened, plan_with, tables, warehouse,
};
use super::provider::IcebergTableProvider;
use super::provider_tests::{Env, batch, env, id_field, provider_session, render};
use super::sink_tests::{Catalog, expected, local_path, range};
use super::table::IcebergTable;
use crate::plan::{ContentFile, KeyMetadata, ScanPlan};

const ROWS: &str = "SELECT id, x, name FROM t ORDER BY id";

/// Every data and delete file of `plan`.
fn each_file(plan: &mut ScanPlan, mut f: impl FnMut(&mut ContentFile)) {
    for t in &mut plan.tasks {
        f(&mut Arc::make_mut(&mut t.file).file);
    }
    for d in &mut plan.delete_files {
        f(&mut Arc::make_mut(d).entry.file);
    }
}

/// A table whose files were encrypted in place after it was written.
struct Locked {
    env: Env,
    table: IcebergTable,
    /// The stored bytes of each file, by path.
    files: BTreeMap<String, Vec<u8>>,
}

impl Locked {
    fn new(env: Env, catalog: &Catalog) -> Self {
        let table = env
            .rt
            .block_on(IcebergTable::load(&env.reg, &catalog.location(), "db", "t"))
            .unwrap();
        let mut files = BTreeMap::new();
        env.rt
            .block_on(IcebergTableProvider::open_edited(&table, |_, plan| {
                each_file(plan, |f| {
                    let path = local_path(&f.path);
                    let stored = encrypt(&std::fs::read(&path).unwrap());
                    std::fs::write(&path, &stored).unwrap();
                    files.insert(f.path.clone(), stored);
                });
            }))
            .unwrap();
        Self { env, table, files }
    }

    /// The table's rows, with each file's key made of `key`.
    fn query(&self, sql: &str, key: Option<&[u8]>) -> Result<Vec<String>, KrishivError> {
        let open = IcebergTableProvider::open_edited(&self.table, |_, plan| {
            each_file(plan, |f| {
                let stored = self.files[&f.path].len();
                f.size = stored as u64;
                f.key_metadata =
                    key.map(|k| KeyMetadata::from(key_metadata(k, AAD, stored).as_slice()));
            });
        });
        let provider = self.env.rt.block_on(open)?;
        Ok(render(&provider_session(provider).run(sql)?))
    }

    fn put(&self, path: &str, stored: &[u8]) {
        std::fs::write(local_path(path), stored).unwrap();
    }
}

/// `rows` as an Avro delete file `name`.
fn delete_file(env: &Env, name: &str, rows: &RecordBatch, equality: bool) -> DataFile {
    let path = env.at(name);
    let properties: &[(&str, &str)] = if equality {
        &[("delete-type", "equality"), ("equality-ids", "1")]
    } else {
        &[("delete-type", "position")]
    };
    let codec = krishiv_io::IcebergAvroCodec::Snappy;
    let mut encoder =
        krishiv_io::iceberg_avro_encoder(&rows.schema(), codec, properties, &path).unwrap();
    encoder.write(rows).unwrap();
    let mut bytes = Vec::new();
    while let Some(part) = encoder.take_bytes() {
        bytes.extend_from_slice(&part);
    }
    bytes.extend_from_slice(&encoder.finish().unwrap().tail);
    std::fs::write(local_path(&path), &bytes).unwrap();
    let content = if equality {
        DataContentType::EqualityDeletes
    } else {
        DataContentType::PositionDeletes
    };
    DataFileBuilder::default()
        .content(content)
        .file_path(path)
        .file_format(DataFileFormat::Avro)
        .file_size_in_bytes(bytes.len() as u64)
        .record_count(rows.num_rows() as u64)
        .equality_ids(equality.then(|| vec![1]))
        .partition(Struct::empty())
        .partition_spec_id(0)
        .build()
        .unwrap()
}

/// Ids 0 to 5 less 1 (a position delete) and 4 (an equality delete).
fn with_deletes() -> Locked {
    let env = env();
    let t = create(&env, 2, false, &[("write.format.default", "avro")]);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, 6));
    add_deletes(&env, &catalog, |data| {
        let positions = batch(
            vec![
                id_field("file_path", A::Utf8, 2_147_483_546),
                id_field("pos", A::Int64, 2_147_483_545),
            ],
            vec![
                Arc::new(StringArray::from(vec![data[0].as_str()])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        );
        let keys = batch(
            vec![id_field("id", A::Int64, 1)],
            vec![Arc::new(Int64Array::from(vec![4]))],
        );
        vec![
            delete_file(&env, "pos.avro", &positions, false),
            delete_file(&env, "eq.avro", &keys, true),
        ]
    });
    Locked::new(env, &catalog)
}

fn assert_decryption_failed(e: &KrishivError, what: &str) {
    let class = ErrorClass::KrishivIcebergDecryptionFailed;
    assert_eq!(e.error_class(), class, "{what}: {e}");
}

#[test]
fn javas_encrypted_avro_table_is_read() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (_sched, reg) = {
        let _entered = rt.enter();
        warehouse()
    };
    let fixture = &tables()["avro"];
    let m = metadata(fixture);
    let snapshot = encrypted_snapshot(&m, m.current_snapshot_id().unwrap());
    let table = opened(&reg, fixture);
    let plan = rt
        .block_on(plan_with(&reg.file_io(), &snapshot, None))
        .unwrap();
    let run = |edit: &dyn Fn(&mut ContentFile)| {
        let mut plan = plan.clone();
        each_file(&mut plan, edit);
        let p = IcebergTableProvider::open_with_plan(&table, snapshot.clone(), plan)?;
        let rows = provider_session(p).run("SELECT id, s FROM t ORDER BY id")?;
        Ok::<_, KrishivError>(render(&rows))
    };
    assert_eq!(run(&|_| ()).unwrap(), ["1|one", "2|NULL"]);
    // With everything the first query left in the caches.
    run(&|f| f.key_metadata = None).unwrap_err();
    let other = |f: &mut ContentFile| {
        let stored = usize::try_from(f.size).unwrap();
        f.key_metadata = Some(KeyMetadata::from(
            key_metadata(&KEY, AAD, stored).as_slice(),
        ));
    };
    assert_decryption_failed(&run(&other).unwrap_err(), "another key");
}

#[test]
fn encrypted_avro_deletes_apply() {
    let t = with_deletes();
    assert_eq!(t.files.len(), 3);
    assert_eq!(t.query(ROWS, Some(&KEY)).unwrap(), expected([0, 2, 3, 5]));
    t.query(ROWS, None).unwrap_err();
    let e = t.query(ROWS, Some(&[8; 16])).unwrap_err();
    assert_decryption_failed(&e, "another key");
    assert_eq!(t.query(ROWS, Some(&KEY)).unwrap(), expected([0, 2, 3, 5]));
}

/// A changed delete file must not give back the rows it deletes.
#[test]
fn a_changed_file_of_any_kind_fails() {
    let t = with_deletes();
    for (path, stored) in &t.files {
        // The magic, the block size, the nonce, the text and the tag.
        for at in [0, 5, 10, 40, stored.len() - 1] {
            let mut changed = stored.clone();
            changed[at] ^= 1;
            t.put(path, &changed);
            let what = format!("{path} at {at}");
            let e = t.query(ROWS, Some(&KEY)).expect_err(&what);
            assert_decryption_failed(&e, &what);
        }
        t.put(path, &stored[..stored.len() - 1]);
        t.query(ROWS, Some(&KEY)).expect_err("a shortened file");
        t.put(path, stored);
    }
    assert_eq!(t.query(ROWS, Some(&KEY)).unwrap(), expected([0, 2, 3, 5]));
}

#[test]
fn a_file_of_several_encrypted_blocks() {
    const N: i64 = 600_000;
    let env = env();
    // Uncompressed: the rows alone must fill more than two blocks.
    let properties = [
        ("write.format.default", "avro"),
        ("write.avro.compression-codec", "uncompressed"),
    ];
    let t = create(&env, 2, false, &properties);
    let catalog = Catalog::new(&t);
    append(&env, &catalog, range(0, N));
    let t = Locked::new(env, &catalog);
    let (path, stored) = t.files.iter().max_by_key(|(_, b)| b.len()).unwrap();
    assert!(stored.len() > 8 + 2 * CIPHER_BLOCK, "{}", stored.len());
    let sql = "SELECT count(DISTINCT id), sum(id), count(name) FROM t";
    let want = [format!("{N}|{}|{N}", N * (N - 1) / 2)];
    assert_eq!(t.query(sql, Some(&KEY)).unwrap(), want);
    let some = "SELECT name FROM t WHERE id = 599999";
    assert_eq!(t.query(some, Some(&KEY)).unwrap(), ["n599999"]);

    // Whole blocks in each other's place: every tag is genuine.
    let mut swapped = stored.clone();
    let (a, b) = swapped[8..].split_at_mut(CIPHER_BLOCK);
    a.swap_with_slice(&mut b[..CIPHER_BLOCK]);
    t.put(path, &swapped);
    let e = t.query(sql, Some(&KEY)).unwrap_err();
    assert_decryption_failed(&e, "swapped blocks");
    // One bit of the second block.
    let mut changed = stored.clone();
    changed[8 + CIPHER_BLOCK + 12 + BLOCK / 2] ^= 1;
    t.put(path, &changed);
    let e = t.query(sql, Some(&KEY)).unwrap_err();
    assert_decryption_failed(&e, "a changed block");
}
