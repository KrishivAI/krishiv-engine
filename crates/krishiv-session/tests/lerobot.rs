// SPDX-License-Identifier: Apache-2.0
//! `format("lerobot")` over small synthetic datasets written by the test.

use std::path::Path;

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::{DataFrame, Session};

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
    for table in ["frames", "videos"] {
        let error = block_on(read(&s, base.path(), table).collect()).unwrap_err();
        assert!(error.to_string().contains("LeRobot dataset"), "{error}");
    }
}
