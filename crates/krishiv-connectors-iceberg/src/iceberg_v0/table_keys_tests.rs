// SPDX-License-Identifier: Apache-2.0
//! Tests of `table_keys.rs`: the keys of encrypted tables we write, from the
//! sinks to the metadata, and every refusal.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use iceberg::encryption::kms::{GeneratedKey, KeyManagementClient, MemoryKeyManagementClient};
use iceberg::encryption::{
    AesGcmCipher, AesKeySize, SecureKey, SensitiveBytes, StandardKeyMetadata,
};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, EncryptedKey, FormatVersion,
    ManifestFile, ManifestStatus, ManifestWriterBuilder, Struct, TableMetadata,
    TableMetadataBuilder, UnboundPartitionSpec,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::{RowLevelOperation, TableProvider as _};
use krishiv_exec::testing::Batches;
use krishiv_types::batch::Batch;

use super::super::append::NewManifests;
use super::super::append_tests::walk;
use super::super::commit::{CommitOutcome, CommitTable};
use super::super::encrypted_plan_tests::plan_with;
use super::super::filter::{Filtered, Removed};
use super::super::manifest_read::tests::manifest;
use super::super::merge::{Arranged, CopiedEntry};
use super::super::mor_tests::Mor;
use super::super::provider_tests::{Env, env, ixn_schema, provider_session, render};
use super::super::row_delta::WrittenDelete;
use super::super::scan::{list_entries, read_snapshot_manifests};
use super::super::sink_tests::{
    Catalog, expected, input_schema, local_path, provider, range, request, run,
};
use super::super::table::IcebergTable;
use super::super::validate::read_changes;
use super::{FileKeys, TableKeys, check_writable, list_key, refuse_encrypted};
use crate::plan::{KeyMetadata, ScanPlan, VersionSpec};

const MASTER: &[u8] = b"0123456789abcdef";

pub(in super::super) fn file_keys(length: usize) -> FileKeys {
    FileKeys {
        size: AesKeySize::from_key_length(length).unwrap(),
    }
}

/// The bytes of the test master key `id`: [`MASTER`] for `k1`; for `k16` and `k32`
/// the id padded with `0` to that length, as `tests/scripts/IcebergTestKms.java`.
fn master_key(id: &str) -> Option<Vec<u8>> {
    let length = match id {
        "k1" => return Some(MASTER.to_vec()),
        "k16" => 16,
        "k32" => 32,
        _ => return None,
    };
    let mut key = id.as_bytes().to_vec();
    key.resize(length, b'0');
    Some(key)
}

/// A key service with the keys of [`master_key`] that binds a wrapped key to the
/// master key's id.
#[derive(Debug)]
struct BoundKeys;

impl BoundKeys {
    fn master(id: &str) -> iceberg::Result<AesGcmCipher> {
        let Some(key) = master_key(id) else {
            let why = format!("no master key {id}");
            return Err(iceberg::Error::new(iceberg::ErrorKind::DataInvalid, why));
        };
        Ok(AesGcmCipher::new(SecureKey::new(&key)?))
    }
}

#[async_trait::async_trait]
impl KeyManagementClient for BoundKeys {
    async fn wrap_key(&self, key: &[u8], master: &str) -> iceberg::Result<Vec<u8>> {
        Self::master(master)?.encrypt(key, Some(master.as_bytes()))
    }

    async fn unwrap_key(&self, wrapped: &[u8], master: &str) -> iceberg::Result<SensitiveBytes> {
        let key = Self::master(master)?.decrypt(wrapped, Some(master.as_bytes()))?;
        Ok(SensitiveBytes::new(key))
    }

    fn supports_key_generation(&self) -> bool {
        false
    }

    async fn generate_key(&self, _: &str) -> iceberg::Result<GeneratedKey> {
        let why = "keys are not generated here";
        Err(iceberg::Error::new(
            iceberg::ErrorKind::FeatureUnsupported,
            why,
        ))
    }
}

/// The key service of these tests; a new [`TableKeys`] each time, as
/// another writer has it.
fn table_keys() -> Arc<TableKeys> {
    Arc::new(TableKeys::new(Arc::new(BoundKeys)))
}

fn metadata(location: &str, version: FormatVersion, properties: &[(&str, &str)]) -> TableMetadata {
    let properties: HashMap<String, String> = properties
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    TableMetadataBuilder::new(
        ixn_schema(),
        UnboundPartitionSpec::default(),
        iceberg::spec::SortOrder::unsorted_order(),
        location.to_owned(),
        version,
        properties,
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
}

const AVRO: [(&str, &str); 2] = [
    ("encryption.key-id", "k1"),
    ("write.format.default", "avro"),
];

/// An encrypted table and the catalog that holds it.
struct Secret {
    env: Env,
    catalog: Arc<Catalog>,
}

impl Secret {
    fn new(properties: &[(&str, &str)]) -> Self {
        Self::over(env(), properties)
    }

    /// The table in the warehouse of `env`.
    fn over(env: Env, properties: &[(&str, &str)]) -> Self {
        let m = metadata(&env.at("secret"), FormatVersion::V3, properties);
        let location = env.at("secret/metadata/v0.metadata.json");
        let path = local_path(&location);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, serde_json::to_vec(&m).unwrap()).unwrap();
        Self {
            catalog: Catalog::with_metadata(m, location),
            env,
        }
    }

    /// The key metadata of every snapshot's manifest list.
    fn list_keys(&self, m: &TableMetadata) -> BTreeMap<i64, KeyMetadata> {
        let keys = table_keys();
        let mut out = BTreeMap::new();
        for s in m.snapshots() {
            let key = self.env.rt.block_on(list_key(Some(&keys), m, s));
            out.insert(s.snapshot_id(), key.unwrap().unwrap());
        }
        out
    }

    /// The table as another session opens it now.
    fn table(&self) -> IcebergTable {
        let (m, location) = self.catalog.state();
        let list_keys = self.list_keys(&m);
        IcebergTable::encrypted(&self.env.reg, m, &location, table_keys(), list_keys)
            .unwrap()
            .with_committer(Arc::clone(&self.catalog) as Arc<dyn CommitTable>)
    }

    fn open(&self) -> super::super::provider::IcebergTableProvider {
        self.env
            .provider(&self.table(), &VersionSpec::Current)
            .unwrap()
    }

    fn append_with(
        &self,
        p: &super::super::provider::IcebergTableProvider,
        from: i64,
        to: i64,
    ) -> Result<(), KrishivError> {
        let sink = p.writer(&request(None))?;
        let input = Batches::new(input_schema(), vec![Batch::new(range(from, to))]);
        run(&self.env, sink, input, None).0
    }

    fn append(&self, from: i64, to: i64) {
        self.append_with(&self.open(), from, to).unwrap();
    }

    fn rows(&self) -> Vec<String> {
        let sql = "SELECT id, x, name FROM t ORDER BY id";
        render(&provider_session(self.open()).run(sql).unwrap())
    }

    fn plan(&self) -> ScanPlan {
        let snapshot = self.table().snapshot(&VersionSpec::Current).unwrap();
        let io = self.env.reg.file_io();
        self.env
            .rt
            .block_on(plan_with(&io, &snapshot, None))
            .unwrap()
    }

    /// Every stored object but the metadata files is encrypted, and none holds a
    /// file key of the table, `length` bytes each, or the master key: the number
    /// of objects.
    fn assert_nothing_shows(&self, length: &str) -> usize {
        let m = self.catalog.metadata();
        let plan = self.plan();
        let mut keys = Vec::new();
        let io = self.env.reg.file_io();
        for (id, key) in self.list_keys(&m) {
            let list = m.snapshot_by_id(id).unwrap().manifest_list();
            let read = read_snapshot_manifests(&io, list, Some(&key), 3, 1 << 20);
            let manifests = self.env.rt.block_on(read).unwrap();
            keys.extend(
                manifests
                    .iter()
                    .map(|f| KeyMetadata::from(f.key_metadata.as_deref().unwrap())),
            );
            keys.push(key);
        }
        let files = plan.tasks.iter().map(|t| &t.file.file);
        for f in files.chain(plan.delete_files.iter().map(|d| &d.entry.file)) {
            let stored = std::fs::read(local_path(&f.path)).unwrap();
            assert_eq!(f.size, stored.len() as u64, "{}", f.path);
            keys.push(f.key_metadata.clone().unwrap());
        }
        let keys: Vec<StandardKeyMetadata> = keys
            .iter()
            .map(|k| StandardKeyMetadata::decode(k.expose()).unwrap())
            .collect();
        let mut objects = 0;
        for path in walk(&local_path(&self.env.at("secret"))) {
            let stored = std::fs::read(&path).unwrap();
            let text = path.ends_with(".json");
            assert_eq!(stored.starts_with(b"AGS1"), !text, "{path}");
            for key in &keys {
                let key = key.encryption_key().as_bytes();
                assert_eq!(key.len().to_string(), length);
                assert!(!contains(&stored, key), "a key is in {path}");
                let hex: String = key.iter().map(|b| format!("{b:02x}")).collect();
                assert!(!contains(&stored, hex.as_bytes()), "a key is in {path}");
            }
            assert!(!contains(&stored, MASTER), "the master key is in {path}");
            objects += 1;
        }
        objects
    }
}

fn entries(m: &TableMetadata) -> BTreeMap<String, EncryptedKey> {
    m.encryption_keys_iter()
        .map(|k| (k.key_id().to_owned(), k.clone()))
        .collect()
}

/// The entries wrapped by the master key, and those wrapped by one of them.
fn key_ids(m: &TableMetadata) -> (BTreeSet<String>, BTreeSet<String>) {
    let by_master = |k: &EncryptedKey| k.encrypted_by_id() == Some("k1");
    let (kek, list): (Vec<_>, Vec<_>) = m.encryption_keys_iter().partition(|k| by_master(k));
    let ids = |keys: Vec<&EncryptedKey>| keys.iter().map(|k| k.key_id().to_owned()).collect();
    (ids(kek), ids(list))
}

fn contains(bytes: &[u8], part: &[u8]) -> bool {
    bytes.windows(part.len()).any(|w| w == part)
}

/// Appends and a merge-on-read delete through the sinks: the rows read back,
/// every file is encrypted, the snapshots share one KEK, and no key is in any
/// stored object.
#[test]
fn a_written_table_reads_back_and_shows_nothing() {
    for length in ["16", "32"] {
        let mut properties = AVRO.to_vec();
        properties.push(("encryption.data-key-length", length));
        let t = Secret::new(&properties);
        t.append(0, 6);
        t.append(6, 9);
        assert_eq!(t.rows(), expected(0..9));
        Mor::over(&t.env, t.open(), RowLevelOperation::Delete)
            .delete("id IN (1, 7)")
            .unwrap();
        assert_eq!(t.rows(), expected([0, 2, 3, 4, 5, 6, 8]));

        let m = t.catalog.metadata();
        let (kek, list) = key_ids(&m);
        assert_eq!((kek.len(), list.len(), m.snapshots().len()), (1, 3, 3));
        let named: BTreeSet<String> = m
            .snapshots()
            .map(|s| s.encryption_key_id().unwrap().to_owned())
            .collect();
        assert_eq!(named, list);

        let plan = t.plan();
        assert_eq!(plan.delete_files.len(), 2);
        let objects = t.assert_nothing_shows(length);
        // 3 lists, 3 manifests, 2 data files and the vectors' file at least.
        assert!(objects >= 9, "{objects}");
    }
}

/// A write whose base another writer moved: it commits on the new base, its
/// failed attempt's key is nowhere, and both writers' KEKs are kept.
#[test]
fn a_rebased_write_leaves_one_key_and_two_keks_stay() {
    let t = Secret::new(&AVRO);
    let ours = t.open();
    t.append(0, 3);
    t.append_with(&ours, 3, 6).unwrap();
    assert_eq!(t.rows(), expected(0..6));
    let m = t.catalog.metadata();
    let (kek, list) = key_ids(&m);
    // Ours made its KEK for its own base; the retry on one that has a KEK may
    // use either, and never leaves an entry without a use.
    assert!((1..=2).contains(&kek.len()), "{kek:?}");
    assert_eq!(list.len(), 2);
    let used: BTreeSet<String> = entries(&m)
        .values()
        .filter_map(|k| k.encrypted_by_id())
        .filter(|id| *id != "k1")
        .map(str::to_owned)
        .collect();
    assert_eq!(used, kek);
}

/// Two writers on one base without a KEK make one each: with both in the table,
/// a third one opens both lists.
#[test]
fn two_writers_that_both_make_a_kek_are_both_read() {
    let env = env();
    let base = metadata("file:///t", FormatVersion::V3, &AVRO);
    let mut builder = base.clone().into_builder(None);
    let mut lists = Vec::new();
    for _ in 0..2 {
        let key = file_keys(16).generate().unwrap();
        let wrapped = env.rt.block_on(table_keys().wrap(&base, &key)).unwrap();
        assert_eq!(wrapped.updates.len(), 2, "a KEK and a list key");
        for update in wrapped.updates {
            let iceberg::TableUpdate::AddEncryptionKey { encryption_key } = update else {
                panic!("not a key: {update:?}");
            };
            builder = builder.add_encryption_key(encryption_key);
        }
        lists.push((wrapped.id, key));
    }
    let m = builder.build().unwrap().metadata;
    let (kek, list) = key_ids(&m);
    assert_eq!((kek.len(), list.len()), (2, 2));
    let keys = table_keys();
    for (id, key) in lists {
        let opened = env.rt.block_on(keys.open(&m, &id, "list")).unwrap();
        assert_eq!(opened.expose(), super::encode(&key).unwrap().expose());
    }
}

/// Applies requests, and loses the answer.
struct Silent(Arc<Catalog>);

#[async_trait::async_trait]
impl CommitTable for Silent {
    fn name(&self) -> String {
        self.0.name()
    }

    async fn commit(
        &self,
        requirements: Vec<iceberg::TableRequirement>,
        updates: Vec<iceberg::TableUpdate>,
    ) -> CommitOutcome {
        self.0.commit(requirements, updates).await;
        CommitOutcome::Unknown("timed out after the request was sent".to_owned())
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        self.0.load(all_snapshots).await
    }
}

/// The commit landed: it is found, and its key is there once.
#[test]
fn a_lost_answer_leaves_the_key_of_the_commit() {
    let t = Secret::new(&AVRO);
    let silent = Arc::new(Silent(Arc::clone(&t.catalog)));
    let table = t.table().with_committer(silent);
    let p = t.env.provider(&table, &VersionSpec::Current).unwrap();
    t.append_with(&p, 0, 4).unwrap();
    assert_eq!(t.rows(), expected(0..4));
    let (kek, list) = key_ids(&t.catalog.metadata());
    assert_eq!((kek.len(), list.len()), (1, 1));
}

/// A KEK is used for 730 days; what it wrapped stays readable after them.
#[test]
fn an_old_kek_is_replaced_and_kept() {
    let t = Secret::new(&AVRO);
    t.append(0, 2);
    let (kek, _) = key_ids(&t.catalog.metadata());
    let old = age(&t);

    t.append(2, 5);
    assert_eq!(t.rows(), expected(0..5));
    let (after, list) = key_ids(&t.catalog.metadata());
    assert_eq!((after.len(), list.len()), (2, 2));
    assert!(after.contains(old[0].key_id()));
    assert!(after.is_disjoint(&kek));
}

/// Makes the KEK of a table with one snapshot 731 days old: the entries it has then.
fn age(t: &Secret) -> [EncryptedKey; 2] {
    let (m, location) = t.catalog.state();
    // The timestamp is the AAD of what the KEK wrapped, so an old table needs
    // its list key wrapped again: make one from the plain keys.
    let snapshot = m.current_snapshot().unwrap();
    let old = old_kek(t, &m);
    let mut json = serde_json::to_value(&m).unwrap();
    json["encryption-keys"] = serde_json::to_value(&old).unwrap();
    json["snapshots"][0]["key-id"] = old[1].key_id().into();
    let aged: TableMetadata = serde_json::from_value(json).unwrap();
    assert_eq!(aged.current_snapshot_id(), Some(snapshot.snapshot_id()));
    t.catalog.restore((aged, location));
    old
}

/// A KEK made 731 days ago, and the current snapshot's list key wrapped by it.
fn old_kek(t: &Secret, m: &TableMetadata) -> [EncryptedKey; 2] {
    let plain = t.list_keys(m).into_values().next().unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    let made = (now.as_millis() - 731 * 86_400_000).to_string();
    let kek = SecureKey::generate(AesKeySize::Bits128);
    let master = m.properties()["encryption.key-id"].as_str();
    let wrapped = BoundKeys::master(master)
        .unwrap()
        .encrypt(kek.as_bytes(), Some(master.as_bytes()))
        .unwrap();
    let list = AesGcmCipher::new(kek)
        .encrypt(plain.expose(), Some(made.as_bytes()))
        .unwrap();
    [
        EncryptedKey::builder()
            .key_id("old-kek")
            .encrypted_key_metadata(wrapped)
            .encrypted_by_id(master)
            .properties(HashMap::from([("KEY_TIMESTAMP".to_owned(), made)]))
            .build(),
        EncryptedKey::builder()
            .key_id("old-list")
            .encrypted_key_metadata(list)
            .encrypted_by_id("old-kek")
            .build(),
    ]
}

fn assert_unsupported(e: &KrishivError, text: &str) {
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains(text), "{e}");
}

/// Until Parquet files can be encrypted: refused by name, with nothing written.
#[test]
fn a_parquet_write_is_refused_before_it_writes() {
    let t = Secret::new(&AVRO[..1]);
    let before = walk(&local_path(&t.env.at("secret")));
    let e = t.append_with(&t.open(), 0, 2).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().to_lowercase().contains("parquet"), "{e}");
    assert_eq!(walk(&local_path(&t.env.at("secret"))), before);
    assert!(t.catalog.metadata().current_snapshot().is_none());
}

#[test]
fn a_table_is_written_only_with_its_keys_and_a_usable_length() {
    let build = |version, properties: &[(&str, &str)]| metadata("file:///t", version, properties);
    let plain = build(FormatVersion::V3, &[]);
    check_writable(&plain, None).unwrap();
    refuse_encrypted(&plain, "reading").unwrap();
    assert!(FileKeys::of(&plain).unwrap().is_none());

    let secret = build(FormatVersion::V3, &AVRO);
    let keys = table_keys();
    check_writable(&secret, Some(&keys)).unwrap();
    let e = check_writable(&secret, None).unwrap_err();
    assert_unsupported(&e, "without its key service");
    let e = refuse_encrypted(&secret, "adding files to").unwrap_err();
    assert_unsupported(&e, "adding files to an encrypted Iceberg table");

    let old = build(FormatVersion::V2, &AVRO);
    let e = check_writable(&old, Some(&keys)).unwrap_err();
    assert_unsupported(&e, "encryption needs version 3");
    for length in ["15", "0", "-1", "x", ""] {
        let properties = [AVRO[0], ("encryption.data-key-length", length)];
        let e = FileKeys::of(&build(FormatVersion::V3, &properties)).unwrap_err();
        assert_unsupported(&e, &format!("encryption.data-key-length = '{length}'"));
    }
}

/// A table that lost its key id but has keys would get plain files.
#[test]
fn a_table_that_lost_its_key_id_is_not_written() {
    let t = Secret::new(&AVRO);
    t.append(0, 2);
    let mut json = serde_json::to_value(t.catalog.metadata()).unwrap();
    let properties = json["properties"].as_object_mut().unwrap();
    properties.remove("encryption.key-id").unwrap();
    let lost: TableMetadata = serde_json::from_value(json).unwrap();
    let e = check_writable(&lost, Some(&table_keys())).unwrap_err();
    assert_unsupported(&e, "without its encryption.key-id");
}

/// The wrong master key: an error that names the list and no key.
#[test]
fn another_master_key_does_not_open_a_list() {
    let t = Secret::new(&AVRO);
    t.append(0, 2);
    let m = t.catalog.metadata();
    let kms = MemoryKeyManagementClient::new();
    kms.add_master_key_bytes("k1", SensitiveBytes::new(*b"another master.."))
        .unwrap();
    let other = TableKeys::new(Arc::new(kms));
    let snapshot = m.current_snapshot().unwrap();
    let opened = t.env.rt.block_on(list_key(Some(&other), &m, snapshot));
    let e = opened.unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergDecryptionFailed);
    assert!(e.to_string().contains(snapshot.manifest_list()), "{e}");
    let opened = t.env.rt.block_on(list_key(None, &m, snapshot));
    assert!(opened.unwrap_err().to_string().contains("without its key"));
    assert_eq!(format!("{other:?}"), "TableKeys(..)");
}

/// A plain table's provider never asks for keys.
#[test]
fn a_plain_table_is_written_as_before() {
    let env = env();
    let t = super::super::sink_tests::create(&env, ixn_schema(), false, &[]);
    let catalog = Catalog::new(&t);
    let p = provider(&env, &catalog.location(), &catalog);
    let sink = p.writer(&request(None)).unwrap();
    let input = Batches::new(input_schema(), vec![Batch::new(range(0, 3))]);
    run(&env, sink, input, None).0.unwrap();
    assert_eq!(catalog.metadata().encryption_keys_iter().count(), 0);
}

/// A key service that wraps nothing.
#[derive(Debug)]
struct WrapsNothing;

#[async_trait::async_trait]
impl KeyManagementClient for WrapsNothing {
    async fn wrap_key(&self, _: &[u8], _: &str) -> iceberg::Result<Vec<u8>> {
        let why = "the key service is away";
        Err(iceberg::Error::new(iceberg::ErrorKind::Unexpected, why))
    }

    async fn unwrap_key(&self, wrapped: &[u8], master: &str) -> iceberg::Result<SensitiveBytes> {
        BoundKeys.unwrap_key(wrapped, master).await
    }

    fn supports_key_generation(&self) -> bool {
        false
    }

    async fn generate_key(&self, master: &str) -> iceberg::Result<GeneratedKey> {
        BoundKeys.generate_key(master).await
    }
}

/// The manifest list is stored before its key is wrapped: when that fails, no
/// file of the write is left.
#[test]
fn a_write_whose_list_key_is_not_wrapped_leaves_no_file() {
    let t = Secret::new(&AVRO);
    let (m, location) = t.catalog.state();
    let keys = Arc::new(TableKeys::new(Arc::new(WrapsNothing)));
    let table = IcebergTable::encrypted(&t.env.reg, m.clone(), &location, keys, BTreeMap::new())
        .unwrap()
        .with_committer(Arc::clone(&t.catalog) as Arc<dyn CommitTable>);
    let p = t.env.provider(&table, &VersionSpec::Current).unwrap();
    t.append_with(&p, 0, 3).unwrap_err();
    assert_eq!(t.catalog.metadata(), m);
    let left: Vec<String> = walk(&local_path(&t.env.at("secret")))
        .into_iter()
        .filter(|path| !path.ends_with(".json"))
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

fn keyed_file() -> DataFile {
    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path("file:///t/data/a.avro".to_owned())
        .file_format(DataFileFormat::Avro)
        .file_size_in_bytes(10)
        .record_count(1)
        .partition(Struct::empty())
        .partition_spec_id(0)
        .key_metadata(Some(vec![201, 202, 203]))
        .build()
        .unwrap()
}

/// The change feed reads plain lists only: a plain manifest that names an
/// encrypted file is refused there as in a scan.
#[test]
fn changes_of_a_plain_manifest_name_no_encrypted_file() {
    let env = env();
    let m = metadata(&env.at("plain"), FormatVersion::V3, &[]);
    let io = env.reg.file_io();
    let e = env.rt.block_on(async {
        let mut w = ManifestWriterBuilder::new(
            io.new_output(env.at("m.avro")).unwrap(),
            Some(1),
            Arc::clone(m.current_schema()),
            m.default_partition_spec().as_ref().clone(),
        )
        .build_v3_data();
        w.add_file(keyed_file(), 1).unwrap();
        let mut manifest = w.write_manifest_file().await.unwrap();
        manifest.sequence_number = 1;
        manifest.min_sequence_number = 1;
        let listed = list_entries(vec![manifest]);
        read_changes(&io, &listed[0], false, false, 1 << 20).await
    });
    let e = e.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergDecryptionFailed,
        "{e}"
    );
    assert!(e.to_string().contains("a.avro"), "{e}");
}

/// What holds a manifest or a data file as the crate has them, key and all, does
/// not show the key.
#[test]
fn debug_texts_show_no_key() {
    let named = ManifestFile {
        key_metadata: Some(vec![201, 202, 203]),
        ..manifest("m.avro", 1)
    };
    let manifests = || vec![named.clone()];
    let texts = [
        format!(
            "{:?}",
            NewManifests::rewrite(1, "u".to_owned(), manifests(), Vec::new())
        ),
        format!(
            "{:?}",
            Arranged {
                manifests: manifests(),
                replaced: 0
            }
        ),
        format!(
            "{:?}",
            Filtered {
                manifests: manifests(),
                replaced: 0,
                removed: Removed::default()
            }
        ),
        format!(
            "{:?}",
            CopiedEntry {
                status: ManifestStatus::Added,
                file: keyed_file(),
                snapshot_id: 1,
                data_sequence_number: None,
                file_sequence_number: None,
                own_sequence_number: None,
            }
        ),
        format!(
            "{:?}",
            WrittenDelete {
                file: keyed_file(),
                spec_id: 0,
                data: "a".to_owned(),
                positions: None,
            }
        ),
    ];
    for text in texts {
        assert!(!text.contains("201"), "{text}");
    }
}

#[path = "table_keys_refusal_tests.rs"]
mod refusals;

#[path = "table_keys_maintenance_tests.rs"]
mod maintained;

#[path = "table_keys_interop_tests.rs"]
mod interop;
