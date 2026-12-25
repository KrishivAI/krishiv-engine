// SPDX-License-Identifier: Apache-2.0
//! Encrypted Parquet files, written and read through the format as a query
//! does it.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures::future::BoxFuture;
use krishiv_common::Principal;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_common::principal::PrincipalKind;
use krishiv_common::secret::SecretString;
use zeroize::Zeroizing;

use super::service::unavailable;
use super::{KeyRequest, ParquetKeyService, ParquetKeys, SecretsKeyService};
use crate::error::FormatError;
use crate::error::Result;
use crate::io::SecretResolver;
use crate::parquet::ParquetFormat;
use crate::parquet::tests::Env;
use crate::request::ColumnPath;
use crate::{FileFormat, FileRef, FormatOptions, IoContext, MetadataNeeds, ScanRequest};

mod spark;

const HOUR: Duration = Duration::from_secs(3600);
/// A value of the plain data: it must not be readable in an encrypted file.
const CANARY: &str = "canary-plaintext-value";

/// A key service that knows every master key starting with `k`, except the
/// `(principal, key)` pairs in `denied`, and records what it was asked.
#[derive(Debug, Default)]
struct Kms {
    denied: Mutex<BTreeSet<(String, String)>>,
    log: Mutex<Vec<String>>,
    /// How long an unwrap takes.
    delay: Mutex<Duration>,
    /// The unwraps that run now, and the most that ran at once.
    running: Mutex<(usize, usize)>,
}

/// One running unwrap of a [`Kms`], also when it is dropped half-way.
struct Running<'a>(&'a Kms);

impl<'a> Running<'a> {
    fn new(kms: &'a Kms) -> Self {
        let mut n = kms.running.lock().unwrap();
        n.0 += 1;
        n.1 = n.1.max(n.0);
        Self(kms)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.running.lock().unwrap().0 -= 1;
    }
}

impl Kms {
    fn deny(&self, principal: &str, key: &str) {
        let pair = (principal.to_owned(), key.to_owned());
        self.denied.lock().unwrap().insert(pair);
    }

    fn take_log(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.lock().unwrap())
    }

    #[expect(clippy::unwrap_in_result, reason = "a test")]
    fn check(&self, op: &str, r: &KeyRequest<'_>) -> Result<()> {
        let (who, key) = (r.principal.name.clone(), r.master_key_id.to_owned());
        self.log.lock().unwrap().push(format!("{op} {who} {key}"));
        if !key.starts_with('k') {
            return Err(unavailable(&key, "no such key"));
        }
        if self.denied.lock().unwrap().contains(&(who, key.clone())) {
            return Err(unavailable(&key, "not granted"));
        }
        Ok(())
    }
}

impl ParquetKeyService for Kms {
    fn wrap_key<'a>(&'a self, r: KeyRequest<'a>, key: &'a [u8]) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            self.check("wrap", &r)?;
            Ok(format!("{}|{}", r.master_key_id, STANDARD.encode(key)))
        })
    }

    fn unwrap_key<'a>(
        &'a self,
        r: KeyRequest<'a>,
        wrapped: &'a str,
    ) -> BoxFuture<'a, Result<Zeroizing<Vec<u8>>>> {
        Box::pin(async move {
            let _running = Running::new(self);
            let delay = *self.delay.lock().unwrap();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            self.check("unwrap", &r)?;
            let (id, key) = wrapped.split_once('|').unwrap();
            assert_eq!(id, r.master_key_id);
            Ok(Zeroizing::new(STANDARD.decode(key).unwrap()))
        })
    }

    fn authorize<'a>(&'a self, r: KeyRequest<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.check("authorize", &r) })
    }
}

struct Bench {
    env: Env,
    kms: Arc<Kms>,
    keys: Arc<ParquetKeys>,
}

impl Bench {
    fn new() -> Self {
        let kms = Arc::new(Kms::default());
        let service = Arc::clone(&kms) as Arc<dyn ParquetKeyService>;
        let mut b = Self {
            env: Env::new(),
            keys: Arc::new(ParquetKeys::new(service, HOUR)),
            kms,
        };
        b.become_user("ada");
        b
    }

    /// The next reads and writes run as `name`, on the same server.
    fn become_user(&mut self, name: &str) {
        self.env.io = self
            .env
            .io
            .clone()
            .with_parquet_keys(Arc::clone(&self.keys))
            .with_principal(Arc::new(Principal::new(name, PrincipalKind::User)));
    }

    fn write(&self, kv: &[(&str, &str)]) -> Vec<u8> {
        encode(&self.env, &self.env.io, &self.env.options(kv)).unwrap()
    }

    fn put(&self, name: &str, kv: &[(&str, &str)]) -> FileRef {
        self.env.put(name, self.write(kv))
    }

    fn read(&self, file: &FileRef, columns: &[&str]) -> Result<Vec<RecordBatch>> {
        let columns = columns.iter().map(|c| ColumnPath::new(*c)).collect();
        let request = ScanRequest::new(batch().schema(), columns);
        self.env.scan(file, &request, &self.env.options(&[]))
    }

    fn schema(&self, file: &FileRef) -> Result<SchemaRef> {
        let o = self.env.options(&[]);
        let needs = MetadataNeeds::default();
        let read = self.env.io.read_metadata(&ParquetFormat, file, needs, &o);
        Ok(self.env.rt.block_on(read)?.schema())
    }
}

/// 2,000 rows of `id`, `name` (holds the canary) and `pay`.
fn batch() -> RecordBatch {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("pay", DataType::Int64, true),
    ]);
    let names = (0..2000).map(|i| format!("{CANARY}-{i}"));
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from_iter_values(0..2000)),
            Arc::new(StringArray::from_iter_values(names)),
            Arc::new(Int64Array::from_iter_values((0..2000).map(|i| i * 7))),
        ],
    )
    .unwrap()
}

/// The bytes of a file that holds [`batch`].
fn encode(
    env: &Env,
    io: &IoContext,
    o: &FormatOptions,
) -> std::result::Result<Vec<u8>, FormatError> {
    encode_batch(env, io, &batch(), o)
}

/// The bytes of a file that holds `batch`.
fn encode_batch(
    env: &Env,
    io: &IoContext,
    batch: &RecordBatch,
    o: &FormatOptions,
) -> std::result::Result<Vec<u8>, FormatError> {
    let writer = ParquetFormat.writer(io, batch.schema(), o);
    let mut e = env.rt.block_on(writer)?;
    let mut file = Vec::new();
    e.write(batch)?;
    e.flush()?;
    while let Some(b) = e.take_bytes() {
        file.extend_from_slice(&b);
    }
    file.extend_from_slice(&e.finish()?.tail);
    Ok(file)
}

fn assert_rows(got: &[RecordBatch], columns: &[usize]) {
    let got = arrow_select::concat::concat_batches(&got[0].schema(), got).unwrap();
    assert_eq!(got.columns(), batch().project(columns).unwrap().columns());
}

fn holds(file: &[u8], text: &str) -> bool {
    file.windows(text.len()).any(|w| w == text.as_bytes())
}

#[track_caller]
fn assert_error(e: &KrishivError, class: &ErrorClass, text: &str) {
    assert_eq!(e.error_class(), *class, "{e}");
    assert!(e.to_string().contains(text), "{e}");
}

const FOOTER: (&str, &str) = ("parquet.encryption.footer.key", "kf");
const PAY: (&str, &str) = ("parquet.encryption.column.keys", "kpay:pay");
const COMPLETE: (&str, &str) = ("parquet.encryption.complete.columns", "true");
const PLAIN_FOOTER: (&str, &str) = ("parquet.encryption.plaintext.footer", "true");
const UNIFORM: (&str, &str) = ("parquet.encryption.uniform.key", "ku");
const SINGLE: (&str, &str) = ("parquet.encryption.double.wrapping", "false");
const BITS: (&str, &str) = ("parquet.encryption.data.key.length.bits", "256");
const KEK_BITS: (&str, &str) = ("parquet.encryption.kek.length.bits", "256");

/// A case's name, the write options, the file's magic bytes, and whether the
/// `name` column is encrypted too.
type WriteCase<'a> = (&'a str, &'a [(&'a str, &'a str)], &'a [u8; 4], bool);

#[test]
fn every_way_to_encrypt_reads_back() {
    let b = Bench::new();
    let cases: &[WriteCase<'_>] = &[
        ("uniform", &[UNIFORM], b"PARE", true),
        ("uniform-256", &[UNIFORM, BITS, KEK_BITS], b"PARE", true),
        ("uniform-single", &[UNIFORM, SINGLE], b"PARE", true),
        ("complete", &[FOOTER, PAY, COMPLETE], b"PARE", true),
        ("columns", &[FOOTER, PAY], b"PARE", false),
        ("plain-footer", &[FOOTER, PAY, PLAIN_FOOTER], b"PAR1", false),
        (
            "plain-single",
            &[FOOTER, PAY, PLAIN_FOOTER, SINGLE],
            b"PAR1",
            false,
        ),
    ];
    for (name, kv, magic, name_is_encrypted) in cases {
        for codec in ["zstd", "uncompressed"] {
            let mut kv = kv.to_vec();
            kv.push(("compression", codec));
            let bytes = b.write(&kv);
            assert_eq!(&bytes[..4], *magic, "{name}");
            assert_eq!(&bytes[bytes.len() - 4..], *magic, "{name}");
            if codec == "uncompressed" {
                assert_eq!(holds(&bytes, CANARY), !name_is_encrypted, "{name}");
            }
            let file = b.env.put(&format!("{name}-{codec}"), bytes);
            assert_eq!(b.schema(&file).unwrap().fields().len(), 3, "{name}");
            assert_rows(&b.read(&file, &["id", "name", "pay"]).unwrap(), &[0, 1, 2]);
            assert_rows(&b.read(&file, &["pay"]).unwrap(), &[2]);
        }
    }
}

#[test]
fn a_column_without_its_key_is_refused_only_when_it_is_read() {
    for (footer, name) in [(None, "enc"), (Some(PLAIN_FOOTER), "plain")] {
        let mut b = Bench::new();
        let mut kv = vec![FOOTER, PAY];
        kv.extend(footer);
        let file = b.put(name, &kv);
        b.kms.deny("bob", "kpay");
        b.become_user("bob");
        assert_eq!(b.schema(&file).unwrap().fields().len(), 3);
        assert_rows(&b.read(&file, &["id", "name"]).unwrap(), &[0, 1]);
        let e = b.read(&file, &["id", "pay"]).unwrap_err();
        assert_error(&e, &ErrorClass::KrishivParquetKeyUnavailable, "kpay");
        assert!(e.to_string().contains("not granted"), "{e}");
    }
}

#[test]
fn what_one_principal_read_is_not_served_to_another() {
    let mut b = Bench::new();
    let file = b.put("f", &[UNIFORM]);
    b.read(&file, &["id"]).unwrap();
    b.kms.deny("bob", "ku");
    b.become_user("bob");
    b.kms.take_log();
    let e = b.read(&file, &["id"]).unwrap_err();
    assert_error(&e, &ErrorClass::KrishivParquetKeyUnavailable, "ku");
    assert!(b.kms.take_log().iter().all(|l| l == "unwrap bob ku"));
    // The first one still may.
    b.become_user("ada");
    b.read(&file, &["id"]).unwrap();
}

#[test]
fn a_revoked_key_stops_the_next_read() {
    let b = Bench::new();
    let file = b.put("f", &[UNIFORM]);
    b.read(&file, &["id"]).unwrap();
    b.kms.take_log();
    b.read(&file, &["id"]).unwrap();
    // The key is still held, and each use of it is authorized.
    let log = b.kms.take_log();
    assert!(!log.is_empty());
    assert!(log.iter().all(|l| l == "authorize ada ku"), "{log:?}");
    // The option's default, 600 s, is under the server's cap of an hour.
    b.env
        .rt
        .block_on(async { tokio::time::advance(Duration::from_secs(601)).await });
    b.read(&file, &["id"]).unwrap();
    assert_eq!(b.kms.take_log()[0], "unwrap ada ku");
    b.kms.deny("ada", "ku");
    let e = b.read(&file, &["id"]).unwrap_err();
    assert_error(&e, &ErrorClass::KrishivParquetKeyUnavailable, "not granted");
    let log = b.kms.take_log();
    assert!(log.iter().all(|l| l == "authorize ada ku"), "{log:?}");
    // Nor does a write use the key encryption key it holds.
    let e = encode(&b.env, &b.env.io, &b.env.options(&[UNIFORM])).unwrap_err();
    assert!(e.to_string().contains("not granted"), "{e}");
}

/// A file of `n` columns `c0`, `c1`, … that all have the master key `kc`.
fn wide(b: &Bench, name: &str, n: usize, kv: &[(&str, &str)]) -> (FileRef, ScanRequest) {
    let names: Vec<String> = (0..n).map(|i| format!("c{i}")).collect();
    let fields: Vec<Field> = names
        .iter()
        .map(|c| Field::new(c, DataType::Int64, true))
        .collect();
    let column = Arc::new(Int64Array::from_iter_values(0..3));
    let columns = names.iter().map(|_| Arc::clone(&column) as _).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let keys = format!("kc:{}", names.join(","));
    let mut kv = kv.to_vec();
    kv.extend([FOOTER, ("parquet.encryption.column.keys", keys.as_str())]);
    let bytes = encode_batch(&b.env, &b.env.io, &batch, &b.env.options(&kv)).unwrap();
    b.kms.take_log();
    (b.env.put(name, bytes), ScanRequest::all(batch.schema()))
}

#[test]
fn a_file_makes_a_limited_number_of_requests() {
    let b = Bench::new();
    let o = b.env.options(&[]);
    let class = ErrorClass::KrishivParquetDecryptionFailed;
    // Single wrapping: one request for each column.
    let (file, all) = wide(&b, "plain", 257, &[SINGLE, PLAIN_FOOTER]);
    let e = b.env.scan(&file, &all, &o).unwrap_err();
    assert_error(&e, &class, "more than 256 requests");
    assert_eq!(b.kms.take_log(), Vec::<String>::new());
    // The footer's request counts too.
    let (file, all) = wide(&b, "enc", 256, &[SINGLE]);
    let e = b.env.scan(&file, &all, &o).unwrap_err();
    assert_error(&e, &class, "more than 256 requests");
    assert!(b.kms.take_log().iter().all(|l| l == "unwrap ada kf"));
    // Double wrapping: one request for each master key.
    let (file, all) = wide(&b, "double", 300, &[]);
    assert_eq!(b.env.scan(&file, &all, &o).unwrap()[0].num_columns(), 300);
    let log = b.kms.take_log();
    let unwraps = log.iter().filter(|l| l.starts_with("unwrap")).count();
    assert_eq!(unwraps, 2, "{log:?}");
}

#[test]
fn the_requests_of_a_file_run_together_and_stop_with_the_query() {
    let b = Bench::new();
    let (file, all) = wide(&b, "f", 40, &[SINGLE]);
    let o = b.env.options(&[]);
    *b.kms.delay.lock().unwrap() = Duration::from_secs(1);
    b.env.scan(&file, &all, &o).unwrap();
    assert_eq!(*b.kms.running.lock().unwrap(), (0, 16));
    // A service that does not answer does not hold a cancelled query.
    *b.kms.delay.lock().unwrap() = 24 * HOUR;
    let needs = MetadataNeeds::default();
    let (file, _) = wide(&b, "g", 40, &[SINGLE, PLAIN_FOOTER]);
    b.kms.running.lock().unwrap().1 = 0;
    b.env.rt.block_on(async {
        let read = b.env.io.read_metadata(&ParquetFormat, &file, needs, &o);
        let cancelled = tokio::time::timeout(Duration::from_secs(5), read).await;
        assert!(cancelled.is_err());
    });
    assert_eq!(*b.kms.running.lock().unwrap(), (0, 16));
    assert_eq!(b.kms.take_log(), Vec::<String>::new());
}

/// `AES_GCM_CTR_V1` is refused before any key is asked for.
#[test]
fn the_ctr_algorithm_is_refused_without_a_request() {
    let b = Bench::new();
    let mut bytes = b.write(&[FOOTER, PAY, PLAIN_FOOTER]);
    // `encryption_algorithm`: field 8 of the footer, a union whose field 1 is
    // GCM and field 2 is CTR; then the 8 bytes of the file's id.
    let at = bytes
        .windows(3)
        .rposition(|w| w == [0x1c, 0x1c, 0x28])
        .unwrap();
    bytes[at + 1] = 0x2c;
    let file = b.env.put("f", bytes);
    b.kms.take_log();
    let e = b.read(&file, &["pay"]).unwrap_err();
    assert!(e.to_string().contains("AES_GCM_CTR_V1"), "{e}");
    assert_eq!(b.kms.take_log(), Vec::<String>::new());
}

#[test]
fn a_bloom_filter_of_an_encrypted_column_is_refused() {
    const ALL: &str = "parquet.bloom.filter.enabled";
    const OF_PAY: &str = "parquet.bloom.filter.enabled#pay";
    const OF_ID: &str = "parquet.bloom.filter.enabled#id";
    let b = Bench::new();
    let encrypts_all: [&[(&str, &str)]; 2] = [&[UNIFORM], &[FOOTER, PAY, COMPLETE]];
    let mut refused = vec![(vec![FOOTER, PAY], ALL), (vec![FOOTER, PAY], OF_PAY)];
    for kv in encrypts_all {
        refused.extend([ALL, OF_PAY, OF_ID].map(|bloom| (kv.to_vec(), bloom)));
    }
    for (mut kv, bloom) in refused {
        kv.push((bloom, "true"));
        let e = encode(&b.env, &b.env.io, &b.env.options(&kv)).unwrap_err();
        let e = e.to_string();
        assert!(
            e.contains(bloom) && e.contains("parquet.encryption."),
            "{e}"
        );
    }
    assert_eq!(b.kms.take_log(), Vec::<String>::new());
    b.write(&[FOOTER, PAY, (OF_ID, "true"), (OF_PAY, "false")]);
    b.write(&[(ALL, "true")]);
}

#[test]
fn a_server_without_a_key_service_says_so() {
    let b = Bench::new();
    let encrypted = b.write(&[UNIFORM]);
    let plain_footer = b.write(&[FOOTER, PAY, PLAIN_FOOTER]);
    // `Env::new` has no key service.
    let env = Env::new();
    let all = ScanRequest::all(batch().schema());
    let o = env.options(&[]);
    let file = env.put("f", encrypted);
    let e = env.scan(&file, &all, &o).unwrap_err();
    let (class, text) = (
        ErrorClass::KrishivParquetKeyUnavailable,
        "krishiv.parquet.encryption.keyService",
    );
    assert_error(&e, &class, text);
    // The plain columns of a file with a readable footer need no key.
    let file = env.put("p", plain_footer);
    let ids = ScanRequest::new(batch().schema(), vec![ColumnPath::new("id")]);
    assert_rows(&env.scan(&file, &ids, &o).unwrap(), &[0]);
    let e = env.scan(&file, &all, &o).unwrap_err();
    assert_error(&e, &class, text);
    // Writing never falls back to a plain file.
    let e = encode(&env, &env.io, &env.options(&[UNIFORM])).unwrap_err();
    assert!(e.to_string().contains(text), "{e}");
}

/// Every changed byte of a file is an error or changes nothing: no wrong
/// value, no panic.
#[test]
fn a_changed_file_never_gives_wrong_values() {
    let b = Bench::new();
    let bytes = b.write(&[UNIFORM]);
    let mut refused = 0;
    let step = bytes.len() / 150 + 1;
    let last = bytes.len() - 40..bytes.len();
    for at in (0..bytes.len()).step_by(step).chain(last) {
        let mut changed = bytes.clone();
        changed[at] ^= 0x41;
        let file = b.env.put(&format!("c{at}"), changed);
        match b.read(&file, &["id", "name", "pay"]) {
            Ok(rows) => assert_rows(&rows, &[0, 1, 2]),
            Err(e) => {
                refused += 1;
                assert!(!e.to_string().contains(CANARY), "{e}");
            }
        }
    }
    assert!(refused > 100, "{refused}");
    for len in [0, 4, 8, 11, 12, 60, bytes.len() / 2, bytes.len() - 1] {
        let file = b.env.put(&format!("t{len}"), bytes[..len].to_vec());
        b.read(&file, &["id"]).unwrap_err();
    }
}

/// Parts of a file cannot be moved to another file encrypted with the same
/// master key, nor can its rows be read with another file's footer.
#[test]
fn modules_of_two_files_do_not_mix() {
    let b = Bench::new();
    let (one, two) = (b.write(&[UNIFORM]), b.write(&[UNIFORM]));
    assert_ne!(one, two);
    let mut mixed = two;
    mixed[4..1000].copy_from_slice(&one[4..1000]);
    let file = b.env.put("mixed", mixed);
    let e = b.read(&file, &["id"]).unwrap_err();
    let class = ErrorClass::KrishivParquetDecryptionFailed;
    assert_error(&e, &class, "does not decrypt");
}

#[test]
fn errors_and_debug_text_hold_no_key_material() {
    let mut b = Bench::new();
    let token = "token-canary";
    let secret = ("parquet.encryption.key.access.token", token);
    let file = b.put("f", &[UNIFORM, secret]);
    b.kms.deny("bob", "ku");
    b.become_user("bob");
    let o = b.env.options(&[secret]);
    let all = ScanRequest::all(batch().schema());
    let e = b.env.scan(&file, &all, &o).unwrap_err();
    for text in [
        e.to_string(),
        format!("{e:?}"),
        format!("{o:?}"),
        format!("{:?}", b.keys),
    ] {
        assert!(!text.contains(token), "{text}");
        assert!(!text.contains("ku|"), "{text}");
    }
}

#[test]
fn a_wrong_option_writes_nothing() {
    let b = Bench::new();
    let refused = |kv: &[(&str, &str)], text: &str| {
        let e = encode(&b.env, &b.env.io, &b.env.options(kv)).unwrap_err();
        assert!(e.to_string().contains(text), "{e}");
    };
    let nope = ("parquet.encryption.column.keys", "kpay:nope");
    refused(&[FOOTER, nope], "nope");
    refused(&[("parquet.encryption.uniform.key", "zz")], "zz");
    refused(&[FOOTER], "needs column keys");
}

/// The built-in service: master keys are secrets of the server.
#[test]
fn the_secrets_service_wraps_with_the_servers_secrets() {
    #[derive(Debug)]
    struct Vault;
    impl SecretResolver for Vault {
        fn resolve<'a>(
            &'a self,
            _principal: &'a Principal,
            _scope: &'a str,
            key: &'a str,
        ) -> BoxFuture<'a, Result<SecretString>> {
            Box::pin(async move {
                if key == "denied" {
                    return Err(unavailable(key, "a reason for the server's log"));
                }
                Ok(SecretString::new(match key {
                    "good" => STANDARD.encode([7; 32]),
                    "other" => STANDARD.encode([8; 32]),
                    _ => "short".to_owned(),
                }))
            })
        }
    }
    let io = |env: &Env, secret: &str| {
        let named = |id: &str, key: &str| (id.to_owned(), ("s".to_owned(), key.to_owned()));
        let keys = BTreeMap::from([
            named("k1", secret),
            named("bad", "bad"),
            named("den", "denied"),
        ]);
        let service = Arc::new(SecretsKeyService::new(keys));
        env.io
            .clone()
            .with_secrets(Arc::new(Vault))
            .with_principal(Arc::new(Principal::new("ada", PrincipalKind::User)))
            .with_parquet_keys(Arc::new(ParquetKeys::new(service, HOUR)))
    };
    let mut env = Env::new();
    let all = ScanRequest::all(batch().schema());
    let uniform = |env: &Env, k| env.options(&[("parquet.encryption.uniform.key", k)]);
    let bytes = encode(&env, &io(&env, "good"), &uniform(&env, "k1")).unwrap();
    let file = env.put("f", bytes);
    let o = env.options(&[]);
    env.io = io(&env, "good");
    assert_rows(&env.scan(&file, &all, &o).unwrap(), &[0, 1, 2]);
    // The same id with another secret does not unwrap the file's key.
    env.io = io(&env, "other");
    let class = ErrorClass::KrishivParquetKeyUnavailable;
    let e = env.scan(&file, &all, &o).unwrap_err();
    assert_error(&e, &class, "not wrapped with this master key");
    for (id, text) in [("bad", "128 or 256-bit"), ("none", "no such key")] {
        let e = encode(&env, &env.io, &uniform(&env, id)).unwrap_err();
        assert!(e.to_string().contains(text), "{e}");
        assert!(!e.to_string().contains("short"), "{e}");
    }
    // A key one may not use looks like one that does not exist.
    let [denied, unknown] = ["den", "nix"].map(|id| {
        let e = encode(&env, &env.io, &uniform(&env, id)).unwrap_err();
        e.to_string().replace(id, "ID")
    });
    assert_eq!(denied, unknown);
}
