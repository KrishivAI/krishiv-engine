// SPDX-License-Identifier: Apache-2.0
//! What `format("statestore")` checks before it reads a row. The rows are tested in `krishiv-stream`, whose tests
//! write the checkpoints.

use futures::executor::block_on;
use krishiv_common::error::KrishivError;

use super::*;
use crate::Session;

/// A join and an aggregate: no state this source shows yet.
const CHECKPOINT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/stream-state/current/checkpoint"
);

fn session() -> Session {
    Session::builder().build().unwrap()
}

/// The error of a load of `paths` with `options`.
fn refused(format: &str, paths: &[&str], options: &[(&str, &str)]) -> KrishivError {
    let read = (session().read().format(format)).options(options.iter().copied());
    block_on(read.load(paths).schema()).unwrap_err()
}

fn class(error: &KrishivError) -> String {
    error.error_class().name().to_owned()
}

#[test]
fn a_load_needs_one_path() {
    for paths in [&[][..], &["/a", "/b"][..]] {
        let error = refused("statestore", paths, &[]);
        assert_eq!(
            class(&error),
            "STDS_REQUIRED_OPTION_UNSPECIFIED",
            "{paths:?}: {error}"
        );
        assert!(error.message().contains("path"), "{error}");
    }
}

#[test]
fn the_format_has_no_case_and_bad_options_are_refused_before_the_checkpoint_is_read() {
    let error = refused("StateStore", &["/no/such/checkpoint"], &[("batchId", "-1")]);
    assert_eq!(
        class(&error),
        "STDS_INVALID_OPTION_VALUE.IS_NEGATIVE",
        "{error}"
    );
}

#[test]
fn a_secret_in_an_option_is_refused_without_its_text() {
    let option = |value| plain("storeName", value).map(|text| text.map(str::to_owned));
    let url = OptionValue::from_user("storeName", "https://u:hunter2@host/x");
    let error = option(&url).unwrap_err();
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    assert!(!format!("{error:?}").contains("hunter2"));
    // Spark ignores an option it does not know.
    let password = OptionValue::from_user("password", "hunter2");
    assert_eq!(plain("password", &password).unwrap(), None);
}

#[test]
fn a_read_has_its_own_schema() {
    let read = (session().read().format("statestore"))
        .schema_ddl("a INT")
        .unwrap();
    let error = block_on(read.load(["/c"]).schema()).unwrap_err();
    assert_eq!(class(&error), "_LEGACY_ERROR_TEMP_2242", "{error}");
    assert!(format!("{error}").contains("StateDataSource"), "{error}");
}

#[cfg(not(feature = "streaming-state"))]
#[test]
fn a_build_without_durable_state_says_so() {
    let error = refused("statestore", &["/c"], &[]);
    // Another crate of the same build may turn the durable store on.
    let class = class(&error);
    assert!(
        class == "KRISHIV_UNSUPPORTED_FEATURE" || class.starts_with("STDS_"),
        "{error}"
    );
}

#[cfg(feature = "streaming-state")]
#[test]
fn the_checkpoint_of_a_query_is_found_and_its_operators_named() {
    let error = refused("statestore", &[CHECKPOINT], &[]);
    assert_eq!(class(&error), "KRISHIV_UNSUPPORTED_FEATURE", "{error}");
    let error = refused("statestore", &[CHECKPOINT], &[("operatorId", "9")]);
    assert_eq!(class(&error), "STDS_FAILED_TO_READ_STATE_SCHEMA", "{error}");
    let error = refused("statestore", &[CHECKPOINT], &[("batchId", "99")]);
    assert_eq!(class(&error), "STDS_COMMITTED_BATCH_UNAVAILABLE", "{error}");
}

#[cfg(feature = "streaming-state")]
#[test]
fn a_folder_without_a_checkpoint_has_no_batch_and_stays_empty() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().to_str().unwrap();
    let error = refused("statestore", &[path], &[]);
    assert_eq!(class(&error), "STDS_COMMITTED_BATCH_UNAVAILABLE", "{error}");
    assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
}

/// The rows of a query over the `state-metadata` of `paths`, as text.
fn metadata(paths: &[&str], columns: &[&str]) -> Result<Vec<String>, KrishivError> {
    let read = session().read().format("State-Metadata").load(paths);
    let rows = block_on(read.select(columns.iter().copied()).collect())?;
    Ok(rows.iter().map(|row| format!("{row:?}")).collect())
}

#[test]
fn the_metadata_of_a_query_has_its_operators_and_a_hidden_column() {
    let read = (session().read().format("state-metadata")).load([CHECKPOINT]);
    let schema = block_on(read.schema()).unwrap();
    let names: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| f.name().to_owned())
        .collect();
    assert_eq!(
        names,
        [
            "operatorId",
            "operatorName",
            "stateStoreName",
            "numPartitions",
            "minBatchId",
            "maxBatchId",
            "operatorProperties"
        ]
    );
    let all = metadata(&[CHECKPOINT], &["*"]).unwrap();
    // An aggregate, and the four stores of a join.
    assert_eq!(all.len(), 5, "{all:?}");
    assert!(!all.iter().any(|row| row.contains("_numColsPrefixKey")));
    let prefixes = metadata(&[CHECKPOINT], &["_numColsPrefixKey", "operatorName"]).unwrap();
    assert_eq!(prefixes.len(), 5, "{prefixes:?}");
}

#[test]
fn a_metadata_read_fails_only_when_its_rows_are_read() {
    for paths in [&[][..], &["/a", "/b"][..]] {
        let read = session().read().format("state-metadata").load(paths);
        block_on(read.schema()).unwrap();
        let error = metadata(paths, &["*"]).unwrap_err();
        assert_eq!(class(&error), "STDS_REQUIRED_OPTION_UNSPECIFIED", "{error}");
    }
    let folder = tempfile::tempdir().unwrap();
    for path in [folder.path().to_owned(), folder.path().join("missing")] {
        let rows = metadata(&[path.to_str().unwrap()], &["*"]).unwrap();
        assert_eq!(rows, Vec::<String>::new(), "{path:?}");
    }
    assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
    let read = (session().read().format("state-metadata"))
        .schema_ddl("a INT")
        .unwrap();
    let error = block_on(read.load([CHECKPOINT]).schema()).unwrap_err();
    assert_eq!(class(&error), "_LEGACY_ERROR_TEMP_2242", "{error}");
    assert!(error.to_string().contains("StateMetadataSource"), "{error}");
}

#[test]
fn a_task_that_panics_is_an_error_after_its_rows() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rows = stream::iter(0..3).map(|n| {
        assert!(n < 2, "the reader broke");
        Ok(n)
    });
    let read: Vec<_> = block_on(on_runtime(runtime.handle().clone(), rows.boxed()).collect());
    assert_eq!(read.len(), 3);
    assert!(read[0].is_ok() && read[1].is_ok());
    assert_eq!(class(read[2].as_ref().unwrap_err()), "INTERNAL_ERROR");
}

#[test]
fn dropping_the_rows_stops_the_read() {
    struct Dropped(std::sync::mpsc::Sender<()>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            // The test may have ended.
            let _ = self.0.send(());
        }
    }
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (to, from) = std::sync::mpsc::channel();
    let guard = Dropped(to);
    let rows = stream::once(async move {
        let _guard = guard;
        std::future::pending::<Result<i32, KrishivError>>().await
    });
    let mut read = on_runtime(runtime.handle().clone(), rows.boxed());
    block_on(async {
        let poll = futures::poll!(read.next());
        assert!(poll.is_pending());
    });
    drop(read);
    from.recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
}
