---
description: "Query LeRobot robot-learning datasets (v2.0, v2.1, v3.0) with SQL and DataFrames: frames, episodes, tasks and video references."
---

# Robot datasets (LeRobot)

Krishiv reads a [LeRobot](https://github.com/huggingface/lerobot) dataset as tables. This is a Krishiv extension;
Apache Spark has no `lerobot` format. Versions v2.0, v2.1 and v3.0 of the dataset format are read.

<!-- no-run: needs a LeRobot dataset at /data/pusht -->
```python
frames = spark.read.format("lerobot").load("/data/pusht")
frames.createOrReplaceTempView("frames")
spark.sql("SELECT task, count(*) FROM frames GROUP BY task").show()
```

The path is the dataset's root directory, the one that holds `meta/` and `data/`.

## The tables

Choose a table with the option `table`.

| `table` | Rows |
|---|---|
| `frames` (default) | one per frame: the data columns, the `task` text and one column per camera |
| `episodes` | one per episode, as `meta/episodes` stores it |
| `tasks` | `task_index` and `task` |
| `info` | the one row of `meta/info.json` |

<!-- no-run: needs a LeRobot dataset at /data/pusht -->
```python
spark.read.format("lerobot").option("table", "episodes").load("/data/pusht")
```

## Video

Video is not decoded. Each camera column of `frames`, named after the camera feature, is a struct that says where
the picture is:

| Field | Meaning |
|---|---|
| `path` | the video file |
| `from_timestamp`, `to_timestamp` | the time range of the episode in that file, in seconds |
| `timestamp` | the time of this frame in that file, in seconds |

<!-- no-run: needs a LeRobot dataset at /data/pusht -->
```sql
SELECT episode_index, frame_index, `observation.images.top`.path, `observation.images.top`.timestamp
FROM frames
WHERE episode_index = 3
```

## Limits

- A declared schema and time travel are not supported.
- A dataset with `storage_format` `lance` is not supported.
- A dataset path that carries a credential is refused, because the path is copied into the video references.
- For v2.1, the per-episode statistics file is not part of the `episodes` table.
