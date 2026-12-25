// SPDX-License-Identifier: Apache-2.0
//! Encrypted files exchanged with Spark: the files Spark 4.2.1 wrote
//! (`tests/scripts/parquet_encryption_exchange.py write`), and files for
//! Spark to read (`writes_files_for_spark`, then the script's `read`).

use std::path::{Path, PathBuf};

use super::*;

/// The secrets of the script's test KMS: the key of master key `id` is the
/// id's own bytes, filled up with `0` to 16 bytes.
#[derive(Debug)]
struct TestKms;

impl SecretResolver for TestKms {
    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        _scope: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, Result<SecretString>> {
        Box::pin(async move { Ok(SecretString::new(STANDARD.encode(format!("{id:0<16}")))) })
    }
}

fn bench() -> Env {
    let mut env = Env::new();
    let named = |id: &str| (id.to_owned(), ("kms".to_owned(), id.to_owned()));
    let service = SecretsKeyService::new(["kf", "ku", "kpay"].map(named).into());
    env.io = env
        .io
        .clone()
        .with_secrets(Arc::new(TestKms))
        .with_principal(Arc::new(Principal::new("ada", PrincipalKind::User)))
        .with_parquet_keys(Arc::new(ParquetKeys::new(Arc::new(service), HOUR)));
    env
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/parquet/encrypted")
}

#[test]
fn files_written_by_spark_read_back() {
    let env = bench();
    let names = [
        "uniform",
        "uniform-single",
        "uniform-256",
        "columns",
        "complete",
        "plain-footer",
        // Its key material names a KMS address, which is never contacted.
        "foreign-kms",
    ];
    for name in names {
        let bytes = std::fs::read(fixtures().join(format!("{name}.parquet"))).unwrap();
        let file = env.put(name, bytes);
        let all = ScanRequest::all(batch().schema());
        let got = env.scan(&file, &all, &env.options(&[]));
        assert_rows(&got.unwrap_or_else(|e| panic!("{name}: {e}")), &[0, 1, 2]);
    }
}

/// Writes one file per way to encrypt into `$KRISHIV_ENCRYPTED_OUT`.
#[test]
#[ignore = "writes files for the Spark side of the exchange (KRISHIV_ENCRYPTED_OUT)"]
fn writes_files_for_spark() {
    let out = PathBuf::from(std::env::var_os("KRISHIV_ENCRYPTED_OUT").unwrap());
    let env = bench();
    let cases: &[(&str, &[(&str, &str)])] = &[
        ("uniform", &[UNIFORM]),
        ("uniform-single", &[UNIFORM, SINGLE]),
        ("uniform-256", &[UNIFORM, BITS]),
        ("columns", &[FOOTER, PAY]),
        ("complete", &[FOOTER, PAY, COMPLETE]),
        ("plain-footer", &[FOOTER, PAY, PLAIN_FOOTER]),
    ];
    std::fs::create_dir_all(&out).unwrap();
    for (name, options) in cases {
        let bytes = encode(&env, &env.io, &env.options(options)).unwrap();
        std::fs::write(out.join(format!("{name}.parquet")), bytes).unwrap();
    }
}
