// SPDX-License-Identifier: Apache-2.0
//! The dynamic Iceberg sink: one streaming query that writes each row to the table it names.
//!
//! Only [`records`] does IO. [`route`] turns a table name from the data into a table below the
//! configured namespace. [`evolve`] fits the row's columns to that table. [`intent`] is the
//! durable record that the sink writes before it tries to commit to a table. [`decide`] reads a
//! table's history against that record and says what happens to each section of prepared files,
//! so that every row lands once in its table. [`defer`] keeps the sections of a table that cannot
//! take them now. [`clean`] says which files of dead attempts and which old records may go.
//! [`records`] writes, lists and deletes the sink's own records in the checkpoint folder.
//! [`limits`] holds back calls to the catalog and new tables. [`attempt`] commits one table's
//! sections once, [`group`] all tables of a group side by side, and [`intent_writer`] puts the
//! intents of tables that commit together into one record. [`writer`] writes one task's rows with
//! a limit on open files, over the Parquet files of [`files`] and the spill runs of [`runs`].
//! [`shares`] runs table commits in other tasks. [`requests`] joins the requests to create or change one table.
//! [`resolve`] keeps a task's tables and the way each type of row is written to them, and
//! [`convert`] makes the table's columns out of the rows.
//! [`create`] creates the tables that are missing and changes those that the rows do not fit;
//! [`catalog`] is the real catalog behind it and behind [`resolve`];
//! [`partition_by`] reads the partition fields of new tables from their option.
//! [`exchange`] sends each table's rows to one task, or to several when [`spread`] says it is large.
//! [`task`] takes a task's batches to the tables they name and registers the files it wrote, and
//! [`progress`] reports the deferred tables. [`folders`] says where the data files go.
//! [`sink_writer`] is the engine's writer over the tasks,
//! one from each checkpoint to the next, and [`prepared`] is what it hands to the commit.
//! [`committer`] is that commit for all tables of the sink, and the cleaning after a crash.
//! [`coordinator`] is the committer over a run of the query, with [`retry`] between the groups.
//! [`sink`] is the whole sink: it makes the writers and holds the coordinator. [`start`] is how
//! another crate makes one.

pub(crate) mod attempt;
pub(crate) mod catalog;
pub(crate) mod clean;
pub(crate) mod committer;
pub(crate) mod convert;
pub(crate) mod coordinator;
pub(crate) mod create;
pub(crate) mod dead_letter;
pub(crate) mod decide;
pub(crate) mod defer;
pub(crate) mod evolve;
pub(crate) mod exchange;
pub(crate) mod files;
pub(crate) mod folders;
pub(crate) mod group;
pub(crate) mod intent;
pub(crate) mod intent_writer;
pub(crate) mod limits;
pub(crate) mod options;
pub(crate) mod partition_by;
pub(crate) mod payload;
pub(crate) mod prepared;
pub(crate) mod progress;
pub(crate) mod records;
pub(crate) mod requests;
pub(crate) mod resolve;
pub(crate) mod retry;
pub(crate) mod route;
pub(crate) mod runs;
pub(crate) mod shares;
pub(crate) mod sink;
pub(crate) mod sink_writer;
pub(crate) mod spread;
pub(crate) mod staged;
pub(crate) mod start;
pub(crate) mod table;
pub(crate) mod tables;
pub(crate) mod task;
pub(crate) mod writer;
