---
description: "Feed a query over Parquet files to a PyTorch training loop with krishiv.ml: a fixed row order over any number of ranks, exact resume, memory limits and what is refused."
---

# Feed PyTorch from Parquet files

`krishiv.ml` turns a DataFrame over Parquet files into batches for a PyTorch training loop. The order of the rows is
fixed by a **plan**: every rank reads its own part of each step, and a run that stops continues at the next batch, also
with another number of ranks.

You need an embedded session (`krishiv.SparkSession`, not Spark Connect) and the `torch` package. Krishiv does not
install PyTorch.

## Make a plan

<!-- no-run: needs the reader's own Parquet files at /data/clicks -->
```python
from krishiv import SparkSession
from krishiv.ml import loader_plan, torch_dataset

spark = SparkSession.builder.getOrCreate()

df = (
    spark.read.parquet("/data/clicks")
    .where("label IS NOT NULL")
    .selectExpr("CAST(label AS FLOAT) AS label", "user_id", "price * 0.01D AS price")
)

plan = loader_plan(df, global_batch_size=1024, seed=7)
print(plan.describe())
plan.save("/shared/run-1.plan")
```

`global_batch_size` is the number of rows in one step over **all** ranks. `describe()` shows the order settings, the
rows an epoch leaves out, and for each number of ranks the memory limit Krishiv calculates and the bytes read before
the first batch. Both numbers are calculated from the files' row groups; see [Not measured yet](#not-measured-yet).

Making a plan reads data. With a filter the query runs once over every row group, to count its rows. Without one the
largest row groups and those with fewer than 8,192 rows are read for their size. When the query gives text or lists, so
are the row groups whose text is long once decoded or whose footer does not say how long it is.

Make the plan once, save it where every rank can read it, and open the same file everywhere. The file holds the names
of the table's files and the query with its literals, so protect it as you protect the table.

## Train

<!-- no-run: needs PyTorch and the plan of block 1 -->
```python
import torch
from torch.utils.data import DataLoader
from krishiv.ml import LoaderPlan, torch_dataset

plan = LoaderPlan.load(spark, "/shared/run-1.plan")
dataset = torch_dataset(plan)
batches = DataLoader(dataset, batch_size=None)

for epoch in range(3):
    dataset.set_epoch(epoch)
    for batch in batches:
        train_step(batch["user_id"], batch["price"], batch["label"])
```

- Each batch is a `dict` from column name to tensor and holds this rank's rows of one step. Pass `batch_size=None`: the
  batches are already made.
- Keep `num_workers=0`. Reading and decoding run on the session's own threads, ahead of the loop
  (`prefetch_batches`, 2 by default). A worker process is refused.
- `rank` and `ranks` come from the `torch.distributed` process group if one is initialised. Otherwise give both to
  `torch_dataset`.
- Without `set_epoch`, iterating again repeats the same epoch.

## Stop and continue

Save the state with the model, and load it before the first batch:

<!-- no-run: needs PyTorch and the reader's own model -->
```python
torch.save({"model": model.state_dict(), "data": dataset.state_dict()}, "checkpoint.pt")

saved = torch.load("checkpoint.pt")
dataset.load_state_dict(saved["data"])
```

The state is the same on every rank and counts the batches **handed out**. Take it after the training step that used
the last batch. It may be loaded with another number of ranks, as long as that number divides the plan's `lanes`. A
state of another plan is refused.

## The order of the rows

The unit of reading is a Parquet row group. The plan deals the row groups to **lanes**, and each rank reads a fixed set
of lanes. Within a lane, the rows of `window_units` row groups are shuffled together.

| Setting | Meaning |
|---|---|
| `global_batch_size` | rows in one step over all ranks; `lanes` must divide it |
| `lanes` | the number of ranks must divide it, so 16 lanes allow 1, 2, 4, 8 or 16 ranks |
| `window_units` | more row groups mix better and need more memory |
| `seed` | another seed gives another order |
| `shuffle=False` | keeps the order of the files within each lane |
| `epoch_end` | `"drop"` leaves out the rows that do not fill a last step, `"pad"` repeats rows to fill it |

Krishiv chooses `lanes` and `window_units` if you do not. This is a shuffle in windows, not of the whole table: if the
files are sorted by label or by time, shuffle the rows once when you write them.

The loader fits its window and its decode threads to the smaller of `krishiv.memory.limit` and
`krishiv.session.memoryLimit`.

A table with fewer row groups than ranks is refused. Write it with smaller row groups.

## Columns and tensors

| Column | Tensor |
|---|---|
| integer, `FLOAT`, `DOUBLE` | one dimension, same type |
| `BOOLEAN` | one dimension, `torch.bool` |
| a vector column (fixed-size list of numbers) | two dimensions |

Other types are refused when the plan is made, and the message names the cast to use. A null in a tensor column is an
error that names the column: filter the rows or use `coalesce`. Vectors need the same length in every file that has rows; where
files differ, the column reads as an array, which is refused like other types. Name string and other columns in
`keep_arrow` to get them as `pyarrow` arrays:

<!-- no-run: continues the DataFrame of block 1 -->
```python
plan = loader_plan(df, global_batch_size=1024, keep_arrow=["title"])
```

## What a query may do

The query reads Parquet files with `spark.read.parquet`, and may select, filter and compute columns row by row. These
are refused with an error that says why:

- joins, aggregates, sorts, limits and `explode`: write the result to Parquet first;
- Delta and Iceberg tables, also when their folder is read as Parquet files;
- functions whose result depends on the time, the session time zone, the user or a random number;
- Python functions that are not registered with `spark.udf.register`;
- a table with a row filter or a column mask for the current user;
- credentials written into the query: use a named secret.

The plan stores the name of a registered Python function, not its code. Register the same function in each rank's session
before the rank opens the plan.

## When the table changes

The plan is checked each time a rank opens it and at each `set_epoch`:

- New files are left out, with a warning. Vectors of another length in them do not change the plan's columns.
- A missing or rewritten file is an error. Do not rewrite or compact the table while a run reads it.
- A changed schema, or a session setting that changes results, is an error.
- So is another value of a setting that decides how much one read takes, because the memory limits are calculated with
  it: `krishiv.io.coalesceBytes`, `krishiv.io.coalesceWasteBytes`, `krishiv.io.coalesceWasteDivisor`,
  `krishiv.io.maxRequestBytes`, and for Parquet whether the page index, Bloom filters and dictionaries are used to skip
  data. Give every rank the values of the session that made the plan.

After such a change, make a new plan. `like` takes the order settings of the old one:

<!-- no-run: continues the DataFrame and the plan of block 1 -->
```python
plan = loader_plan(df, like=LoaderPlan.load(spark, "/shared/run-1.plan"))
```

If only a setting of how files are read changed, a state of the old plan fits the new one. After any other change it
does not, so the run starts at the beginning of an epoch.

## Not measured yet

The loader is new, and these have not been measured:

- its speed, also compared with other loaders;
- the time to the first batch after a run continues;
- the real peak memory of a rank against the calculated limit.

The measurements are planned for January 2027. Until then, leave room above the calculated memory and try the loader
with your own data first.

## MLlib

`krishiv.ml` holds the data loader only. The names of `pyspark.ml`, such as `krishiv.ml.feature`, raise
`KRISHIV_UNSUPPORTED_FEATURE`.

Through a `SQL SECURITY DEFINER` view the loader needs a reader who may also read the view's sources, because the
loader's plan shows their files.
