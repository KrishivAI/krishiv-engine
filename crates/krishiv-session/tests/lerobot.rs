// SPDX-License-Identifier: Apache-2.0
//! `format("lerobot")` over small synthetic datasets written by the test.

use std::path::Path;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, PolicyVersion};
use krishiv_session::{
    AccessDecision, AccessPolicy, DataFrame, Principal, PrincipalKind, Privilege, Securable,
    Session,
};

const CAMERA: &str = "observation.images.top";

/// Writes the rows of `query` as Parquet under `dir`.
fn parquet(s: &Session, query: &str, dir: &Path) {
    let df = block_on(s.sql(query)).unwrap();
    block_on(df.write().parquet(&dir.display().to_string())).unwrap();
}

/// Two tasks, episode 0 of three frames and episode 1 of two, one camera, in the v3.0 layout.
fn dataset_v3(s: &Session, root: &Path) {
    std::fs::create_dir_all(root.join("meta")).unwrap();
    std::fs::write(
        root.join("meta/info.json"),
        format!(
            r#"{{"codebase_version":"v3.0","fps":10,"chunks_size":1000,
"video_path":"videos/{{video_key}}/chunk-{{chunk_index:03d}}/file-{{file_index:03d}}.mp4",
"features":{{"{CAMERA}":{{"dtype":"video"}},"action":{{"dtype":"float32"}}}}}}"#
        ),
    )
    .unwrap();
    parquet(
        s,
        "SELECT * FROM VALUES (0L, 0L, 0L, 0.0D), (0L, 1L, 0L, 0.1D), (0L, 2L, 0L, 0.2D), \
         (1L, 0L, 1L, 0.0D), (1L, 1L, 1L, 0.1D) \
         AS t(episode_index, frame_index, task_index, timestamp)",
        &root.join("data/chunk-000"),
    );
    parquet(
        s,
        "SELECT * FROM VALUES (0L, 'pick'), (1L, 'place') AS t(task_index, __index_level_0__)",
        &root.join("meta/tasks.parquet"),
    );
    parquet(
        s,
        &format!(
            "SELECT episode_index, length, 0L AS `videos/{CAMERA}/chunk_index`, \
             0L AS `videos/{CAMERA}/file_index`, from_ts AS `videos/{CAMERA}/from_timestamp`, \
             to_ts AS `videos/{CAMERA}/to_timestamp` \
             FROM VALUES (0L, 3L, 0.0D, 0.3D), (1L, 2L, 0.3D, 0.5D) \
             AS t(episode_index, length, from_ts, to_ts)"
        ),
        &root.join("meta/episodes/chunk-000"),
    );
}

fn read(s: &Session, root: &Path, table: &str) -> DataFrame {
    s.read()
        .format("lerobot")
        .option("table", table)
        .load([root.display().to_string()])
}

/// The one string column of `query`, in order.
fn strings(s: &Session, query: &str) -> Vec<String> {
    let df = block_on(s.sql(query)).unwrap();
    let batches = block_on(df.collect()).unwrap();
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch.column(0);
        match column.as_string_view_opt() {
            Some(c) => values.extend(c.iter().flatten().map(str::to_owned)),
            None => values.extend(
                column
                    .as_string::<i32>()
                    .iter()
                    .flatten()
                    .map(str::to_owned),
            ),
        }
    }
    values
}

#[test]
fn frames_carry_the_task_and_a_video_reference() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v3(&s, &root);
    // Through a temporary view, which is how SQL reaches a DataFrame read.
    block_on(read(&s, &root, "frames").create_or_replace_temp_view("frames")).unwrap();
    let rows = strings(
        &s,
        &format!(
            "SELECT concat_ws('|', episode_index, frame_index, task, \
             `{CAMERA}`.path, format_number(`{CAMERA}`.from_timestamp, 1), \
             format_number(`{CAMERA}`.to_timestamp, 1), \
             format_number(`{CAMERA}`.timestamp, 1)) \
             FROM frames ORDER BY episode_index, frame_index"
        ),
    );
    let video = format!("{}/videos/{CAMERA}/chunk-000/file-000.mp4", root.display());
    assert_eq!(
        rows,
        [
            format!("0|0|pick|{video}|0.0|0.3|0.0"),
            format!("0|1|pick|{video}|0.0|0.3|0.1"),
            format!("0|2|pick|{video}|0.0|0.3|0.2"),
            format!("1|0|place|{video}|0.3|0.5|0.3"),
            format!("1|1|place|{video}|0.3|0.5|0.4"),
        ]
    );
}

#[test]
fn episodes_tasks_and_info_are_tables_of_their_own() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v3(&s, &root);
    for table in ["episodes", "tasks", "info"] {
        block_on(read(&s, &root, table).create_or_replace_temp_view(table)).unwrap();
    }
    assert_eq!(
        strings(
            &s,
            "SELECT concat_ws('|', episode_index, length) FROM episodes ORDER BY episode_index"
        ),
        ["0|3", "1|2"]
    );
    assert_eq!(
        strings(
            &s,
            "SELECT concat_ws('|', task_index, task) FROM tasks ORDER BY task_index"
        ),
        ["0|pick", "1|place"]
    );
    assert_eq!(strings(&s, "SELECT codebase_version FROM info"), ["v3.0"]);
}

#[test]
fn an_unknown_version_and_an_unknown_table_are_refused() {
    let base = tempfile::tempdir().unwrap();
    let s = Session::new().unwrap();
    std::fs::create_dir_all(base.path().join("meta")).unwrap();
    std::fs::write(
        base.path().join("meta/info.json"),
        r#"{"codebase_version":"v4.0"}"#,
    )
    .unwrap();
    let refused = |root: &Path, table: &str, reason: &str| {
        let error = block_on(read(&s, root, table).collect()).unwrap_err();
        assert_eq!(error.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
        let message = format!("LeRobot dataset: {reason}");
        assert!(error.to_string().contains(&message), "{error}");
    };
    refused(
        base.path(),
        "frames",
        "codebase_version v4.0 is not supported (v2.0, v2.1 and v3.0 are)",
    );
    let supported = base.path().join("ds");
    dataset_v3(&s, &supported);
    refused(
        &supported,
        "videos",
        "`table` must be frames, episodes, tasks or info",
    );
}

/// The dataset of `dataset_v3` in the v2.1 layout: one data file per episode, JSON lines metadata.
fn dataset_v2(s: &Session, root: &Path) {
    std::fs::create_dir_all(root.join("meta")).unwrap();
    std::fs::write(
        root.join("meta/info.json"),
        format!(
            r#"{{"codebase_version":"v2.1","fps":10,"chunks_size":1000,
"video_path":"videos/chunk-{{episode_chunk:03d}}/{{video_key}}/episode_{{episode_index:06d}}.mp4",
"features":{{"{CAMERA}":{{"dtype":"video"}}}}}}"#
        ),
    )
    .unwrap();
    std::fs::write(
        root.join("meta/tasks.jsonl"),
        "{\"task_index\":0,\"task\":\"pick\"}\n{\"task_index\":1,\"task\":\"place\"}\n",
    )
    .unwrap();
    std::fs::write(
        root.join("meta/episodes.jsonl"),
        "{\"episode_index\":0,\"length\":3}\n{\"episode_index\":1,\"length\":2}\n",
    )
    .unwrap();
    for (episode, frames) in [(0, "(0L), (1L), (2L)"), (1, "(0L), (1L)")] {
        parquet(
            s,
            &format!(
                "SELECT {episode}L AS episode_index, frame_index, {episode}L AS task_index, \
                 frame_index / 10.0D AS timestamp FROM VALUES {frames} AS t(frame_index)"
            ),
            &root.join(format!("data/chunk-000/episode_{episode:06}.parquet")),
        );
    }
}

#[test]
fn a_v2_dataset_has_one_video_file_per_episode() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v2(&s, &root);
    block_on(read(&s, &root, "frames").create_or_replace_temp_view("frames")).unwrap();
    let rows = strings(
        &s,
        &format!(
            "SELECT concat_ws('|', episode_index, frame_index, task, \
             `{CAMERA}`.path, format_number(`{CAMERA}`.from_timestamp, 1), \
             format_number(`{CAMERA}`.to_timestamp, 1), \
             format_number(`{CAMERA}`.timestamp, 1)) \
             FROM frames ORDER BY episode_index, frame_index"
        ),
    );
    let video = |episode: u8| {
        format!(
            "{}/videos/chunk-000/{CAMERA}/episode_00000{episode}.mp4",
            root.display()
        )
    };
    let (first, second) = (video(0), video(1));
    assert_eq!(
        rows,
        [
            format!("0|0|pick|{first}|0.0|0.3|0.0"),
            format!("0|1|pick|{first}|0.0|0.3|0.1"),
            format!("0|2|pick|{first}|0.0|0.3|0.2"),
            format!("1|0|place|{second}|0.0|0.2|0.0"),
            format!("1|1|place|{second}|0.0|0.2|0.1"),
        ]
    );
}

#[test]
fn a_filter_on_the_episode_reads_fewer_rows() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v2(&s, &root);
    block_on(read(&s, &root, "frames").create_or_replace_temp_view("frames")).unwrap();
    let scanned = |marker: &str, filter: &str| -> (Vec<String>, i64) {
        let mut tasks = strings(&s, &format!("SELECT task AS {marker} FROM frames {filter}"));
        tasks.sort();
        let rows = strings(
            &s,
            &format!(
                "SELECT CAST(rows_read AS STRING) FROM system.queries \
                 WHERE query_text LIKE 'SELECT task AS {marker} %'"
            ),
        );
        (tasks, rows[0].parse().unwrap())
    };
    let (every, all) = scanned("every_episode", "");
    let (second, one) = scanned("one_episode", "WHERE episode_index = 1");
    assert_eq!(every, ["pick", "pick", "pick", "place", "place"]);
    assert_eq!(second, ["place", "place"]);
    assert!(one < all, "{one} of {all} rows");
}

/// Allows everything but managing the server.
struct NoManage;

impl AccessPolicy for NoManage {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match securable {
            Securable::System(_) => AccessDecision::Deny {
                reason: "no manage".to_owned(),
            },
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The metadata is read with the read's store options, so they are checked before it: the path
/// does not exist, and the refusal is the policy's, not the missing path's.
#[test]
fn a_store_option_is_authorized_before_the_metadata_is_read() {
    let base = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .principal(Principal::new("ana", PrincipalKind::User))
        .access_policy(std::sync::Arc::new(NoManage))
        .build()
        .unwrap();
    let read = s
        .read()
        .format("lerobot")
        .option("table", "frames")
        .option("fs.s3a.endpoint", "http://127.0.0.1:1")
        .load([base.path().join("missing").display().to_string()]);
    let error = block_on(read.collect()).unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{error}"
    );
}

#[test]
fn a_read_keeps_its_references_and_is_expanded_inside_a_subquery() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v3(&s, &root);
    let frames = read(&s, &root, "frames");
    let selected = frames.clone().select([frames.col("frame_index")]);
    let all = block_on(selected.collect()).unwrap();
    let all: usize = all.iter().map(arrow_array::RecordBatch::num_rows).sum();
    assert!(all > 0);
    block_on(frames.create_or_replace_temp_view("frames")).unwrap();
    let counted = strings(&s, "SELECT CAST((SELECT count(*) FROM frames) AS STRING)");
    assert_eq!(counted, [all.to_string()]);
}

/// A temporary view keeps the expanded plan, so an SQL view over one is an ordinary view, and a
/// permanent view over one is refused when it is created, not when it is read.
#[test]
fn views_over_a_temporary_view_of_a_read() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v2(&s, &root);
    block_on(read(&s, &root, "frames").create_or_replace_temp_view("frames")).unwrap();
    strings(&s, "CREATE TEMPORARY VIEW again AS SELECT task FROM frames");
    assert_eq!(
        strings(&s, "SELECT CAST(count(*) AS STRING) FROM again"),
        ["5"]
    );
    let error = block_on(async {
        s.sql("CREATE VIEW kept AS SELECT task FROM frames")
            .await?
            .collect()
            .await
    })
    .unwrap_err();
    assert_eq!(
        error.error_class().name(),
        "INVALID_TEMP_OBJ_REFERENCE",
        "{error}"
    );
}

#[test]
fn views_over_a_path_read_in_sql() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v2(&s, &root);
    let path = format!("SELECT * FROM lerobot.`{}`", root.display());
    strings(&s, &format!("CREATE TEMPORARY VIEW t AS {path}"));
    assert_eq!(strings(&s, "SELECT CAST(count(*) AS STRING) FROM t"), ["5"]);
    // A permanent view could not be read, so none is stored and the one there stays.
    strings(&s, "CREATE VIEW kept AS SELECT 'a' AS c");
    for sql in [
        format!("CREATE VIEW p AS {path}"),
        format!("CREATE OR REPLACE VIEW kept AS {path}"),
        format!("ALTER VIEW kept AS {path}"),
        format!("CREATE TEMPORARY VIEW c DEFAULT COLLATION UTF8_LCASE AS {path}"),
    ] {
        let error = block_on(async { s.sql(&sql).await?.collect().await }).unwrap_err();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{sql}: {error}"
        );
    }
    assert_eq!(strings(&s, "SELECT c FROM kept"), ["a"]);
}

#[test]
fn a_temporary_view_of_a_read_stays_a_view() {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("ds");
    let s = Session::new().unwrap();
    dataset_v2(&s, &root);
    let fails = |sql: &str| {
        let result = block_on(async { s.sql(sql).await?.collect().await });
        result.expect_err(sql).error_class().name().to_owned()
    };
    let path = format!("SELECT * FROM lerobot.`{}`", root.display());
    strings(&s, &format!("CREATE TEMPORARY VIEW by_path AS {path}"));
    // The files' hidden columns stop at the view, also where it is read twice.
    strings(
        &s,
        "SELECT CAST(count(*) AS STRING) FROM by_path a CROSS JOIN by_path b",
    );
    assert_eq!(
        fails("SELECT _metadata.file_path FROM by_path"),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    );
    // A view with a default collation over such a view could not be read.
    strings(&s, "CREATE TEMPORARY VIEW c AS SELECT 'a' AS x");
    assert_eq!(
        fails(
            "CREATE OR REPLACE TEMPORARY VIEW c DEFAULT COLLATION UTF8_LCASE AS SELECT * FROM by_path"
        ),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    assert_eq!(strings(&s, "SELECT x FROM c"), ["a"]);
}
