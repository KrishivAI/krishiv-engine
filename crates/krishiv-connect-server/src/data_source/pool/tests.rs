// SPDX-License-Identifier: Apache-2.0
//! Reads of a planned partition on a real worker (`KRISHIV_TEST_UDF_PYTHON`, as in `tests/udf.rs`).

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};
use std::sync::Arc;

use krishiv_session::SourceRead;
use krishiv_sql::ParserOptions;
use krishiv_udf_pool::{Launcher, Owner, Pool, PoolConfig, SessionUdfs, SourcePayload};

use super::{SourceSecrets, SourceSpec, load};

/// The child entry: the sandbox trampoline when started with `--` and spec arguments.
#[test]
fn worker_child() {
    let args: Vec<OsString> = std::env::args_os().collect();
    let Some(split) = args.iter().position(|a| a == "--") else {
        return;
    };
    let spec: Vec<OsString> = args.get(split + 1..).unwrap_or_default().to_vec();
    if spec.is_empty() {
        return;
    }
    let code = krishiv_udf_sandbox::trampoline_main(spec);
    let failed = code == ExitCode::from(krishiv_udf_sandbox::EXIT_SANDBOX_FAILED);
    std::process::exit(if failed { 125 } else { 1 });
}

fn python(path: &Path, code: &str) -> Vec<u8> {
    let out = Command::new(path).args(["-c", code]).output().unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

const SOURCE: &str = "
import sys
from pyspark import cloudpickle
from pyspark.sql.datasource import DataSource, DataSourceReader
class R(DataSourceReader):
    def read(self, partition):
        for i in range(1000):
            yield (i,)
class F(DataSource):
    @classmethod
    def name(cls):
        return 'numbers'
    def schema(self):
        return 'k int'
    def reader(self, schema):
        return R()
sys.stdout.buffer.write(cloudpickle.dumps(F))
";

/// `open` hands out no stop guard, so the read must not end when it returns.
#[expect(
    clippy::disallowed_methods,
    reason = "the test macro blocks the test's own thread, not a worker"
)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_partition_opened_without_a_stop_guard_is_read_to_its_end() {
    let Some(path) = std::env::var_os("KRISHIV_TEST_UDF_PYTHON").map(PathBuf::from) else {
        assert!(
            std::env::var_os("KRISHIV_UDF_POOL_REQUIRED").is_none(),
            "KRISHIV_UDF_POOL_REQUIRED is set but KRISHIV_TEST_UDF_PYTHON is not"
        );
        return;
    };
    let version = python(
        &path,
        "import sys; print('%d.%d' % sys.version_info[:2], end='')",
    );
    let payload = SourcePayload::new(
        "numbers".to_owned(),
        Arc::from(python(&path, SOURCE).as_slice()),
        String::from_utf8(version).unwrap(),
    );
    let mut config = PoolConfig::default();
    config.executables = vec![path.display().to_string()];
    config.launcher = Launcher {
        program: std::env::current_exe().unwrap(),
        args: [
            "data_source::pool::tests::worker_child",
            "--exact",
            "--nocapture",
            "--",
        ]
        .map(OsString::from)
        .to_vec(),
    };
    let udfs = SessionUdfs::new(
        Pool::new(config).unwrap(),
        Owner {
            principal: "alice".to_owned(),
            session: "s1".to_owned(),
            tenant: None,
            capped: true,
        },
    );
    let spill = tempfile::tempdir().unwrap();
    let spec = SourceSpec {
        options: Vec::new(),
        schema: None,
        parser: ParserOptions::default(),
        pushdown: false,
        max_records_per_batch: 10,
        spill_dir: spill.path().to_path_buf(),
        max_spill_bytes: 1 << 20,
        secrets: SourceSecrets::default(),
    };
    let loaded = load(udfs.source_class(&payload), spec).await.unwrap();
    let SourceRead::Partitions(source) = loaded.source else {
        unreachable!("a pool source is read by partition")
    };
    let rows = tokio::task::spawn_blocking(move || {
        let batches = source.plan().unwrap().open(0).unwrap();
        batches.map(|b| b.unwrap().num_rows()).sum::<usize>()
    });
    assert_eq!(rows.await.unwrap(), 1000);
}
