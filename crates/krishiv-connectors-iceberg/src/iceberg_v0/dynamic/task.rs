// SPDX-License-Identifier: Apache-2.0
//! One task of the dynamic sink from one checkpoint to the next: the rows of its input, written to the tables they name.
//!
//! [`Task::write`] takes a batch through the parts of this folder: the router reads each row's table name, the rows of
//! one table (and, for payload rows, of one row schema) form a group, the resolver answers with the table as it must
//! be for the group, the conversion makes the table's columns, and the writer puts the rows into files. Rows that
//! cannot be written go to the dead-letter table; without one the query fails. No row is dropped.
//!
//! Files belong to a *section*: one table (by uuid) at one schema and one partition spec. Two names of one table share
//! their sections, and a table that changes during the epoch gets a second one, so each file is committed with the
//! schema and the spec it was written with.
//!
//! A task that failed can only be dropped, which deletes the files it wrote. The copies made of the batch at hand are
//! not charged to the memory pool; the rows the writer holds are.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array as _, ArrayRef, RecordBatch, StringArray, StructArray, UInt32Array};
use arrow_schema::{DataType as ArrowType, Schema, SchemaRef};
use futures::StreamExt as _;
use iceberg::spec::TableMetadata;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_kernels::json::JsonOptions;
use krishiv_memory::ConsumerHandle;
use krishiv_types::{DataType, StructField, StructType};

use super::super::storage::Registered;
use super::super::types::arrow_schema;
use super::super::write::{TaskIds, target_file_bytes};
use super::convert::convert;
use super::dead_letter::{self, Dead, Source};
use super::defer::Files;
use super::evolve::Conflict;
use super::files::TableFiles;
use super::folders::Folders;
use super::payload::{PayloadReader, arrow};
use super::requests::{Changer, Refusal};
use super::resolve::{Loader, Resolved, Resolver, full_name};
use super::route::{NameError, Router, Target};
use super::spread::Volume;
use super::staged::StagedFile;
use super::writer::{Runs, TaskWriter};

/// A table as the catalog loaded it: what a task needs to write its files.
#[derive(Clone)]
pub(crate) struct OpenTable {
    pub(crate) metadata: Arc<TableMetadata>,
    pub(crate) registered: Registered,
    /// The sink's target file size; the table's own property when `None`.
    pub(crate) target: Option<u64>,
    /// The branch the sink writes: a setting of the session can name one for some tables only.
    pub(crate) branch: String,
}

/// What is the same for every batch of a task.
pub(crate) struct Settings {
    pub(crate) router: Router,
    pub(crate) dead_letter: Option<Target>,
    /// Tables resolved at once.
    pub(crate) in_flight: usize,
    pub(crate) partition_id: u32,
    /// Unique per attempt of the task.
    pub(crate) attempt_id: u64,
    /// Unique per sink and generation. With the task's first epoch it is part of every file name.
    pub(crate) write_id: String,
    pub(crate) folders: Folders,
    pub(crate) json: JsonOptions,
    pub(crate) zone: Arc<dyn TimeZoneRules>,
}

/// The epoch a task writes, with the one time all its dead-letter rows carry.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Epoch {
    pub(crate) number: u64,
    pub(crate) at_micros: i64,
}

/// Where a batch holds the table name and the row.
pub(crate) struct Input {
    name: usize,
    name_column: String,
    rows: Rows,
}

enum Rows {
    /// The row is every column but the name.
    Typed {
        schema: Arc<StructType>,
        columns: Vec<usize>,
    },
    /// The row is one column, its schema another.
    Payload {
        payload: usize,
        schemas: usize,
        reader: Box<PayloadReader>,
    },
}

impl Input {
    /// Rows whose values are the columns of `schema` other than the name column.
    pub(crate) fn typed(schema: &Schema, name: usize) -> Result<Self, KrishivError> {
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (at, field) in schema.fields().iter().enumerate() {
            if at == name {
                continue;
            }
            let data_type = DataType::from_arrow_field(field)?;
            fields.push(StructField::new(
                field.name().clone(),
                data_type,
                field.is_nullable(),
            ));
            columns.push(at);
        }
        Ok(Self {
            name,
            name_column: column_name(schema, name)?,
            rows: Rows::Typed {
                schema: Arc::new(StructType::new(fields)),
                columns,
            },
        })
    }

    /// Rows held by the column `payload`, each with the schema that the column `schemas` declares.
    pub(crate) fn payload(
        schema: &Schema,
        name: usize,
        payload: usize,
        schemas: usize,
        reader: PayloadReader,
    ) -> Result<Self, KrishivError> {
        Ok(Self {
            name,
            name_column: column_name(schema, name)?,
            rows: Rows::Payload {
                payload,
                schemas,
                reader: Box::new(reader),
            },
        })
    }
}

/// The rows of one batch that go to one table with one schema.
struct Group {
    target: Target,
    schema: Arc<StructType>,
    /// Their places in the batch, one per row of `values`.
    rows: Vec<u32>,
    values: StructArray,
}

struct Section {
    table: Target,
    uuid: Arc<str>,
    open: Arc<OpenTable>,
    schema: SchemaRef,
}

/// The files a task wrote for one table at one schema and spec.
#[derive(Debug)]
pub(crate) struct Staged {
    /// The name the table was first met under.
    pub(crate) table: Target,
    pub(crate) uuid: Arc<str>,
    pub(crate) branch: String,
    pub(crate) volume: Volume,
    pub(crate) files: Files<StagedFile>,
}

/// See the module's text.
pub(crate) struct Task<L: Loader<Table = OpenTable>, C: Changer, R: Runs> {
    resolver: Arc<Resolver<L, C>>,
    input: Input,
    settings: Arc<Settings>,
    epoch: Epoch,
    /// The epoch the task started with, whose folder its files go to.
    first: u64,
    write_id: String,
    writer: TaskWriter<TableFiles, R>,
    /// Sections by table uuid, schema id and spec id.
    known: HashMap<(Arc<str>, i32, i32), u32>,
    sections: Vec<Section>,
    consumer: Arc<ConsumerHandle>,
}

impl<L: Loader<Table = OpenTable>, C: Changer, R: Runs> Task<L, C, R> {
    /// A task that starts with `epoch`. The `resolver` belongs to this task alone and is kept from epoch to epoch.
    /// No two tasks of one [`Settings`] may start with the same epoch: their files would share names.
    pub(crate) fn new(
        resolver: Arc<Resolver<L, C>>,
        input: Input,
        settings: Arc<Settings>,
        epoch: Epoch,
        runs: R,
        max_open: usize,
        consumer: Arc<ConsumerHandle>,
    ) -> Self {
        resolver.start_epoch(Instant::now());
        let mem = consumer.reservation();
        Self {
            resolver,
            input,
            write_id: format!("{}-e{}", settings.write_id, epoch.number),
            settings,
            first: epoch.number,
            epoch,
            writer: TaskWriter::new(TableFiles::default(), runs, max_open, mem),
            known: HashMap::new(),
            sections: Vec::new(),
            consumer,
        }
    }

    /// The rows from now on are of `epoch`: a checkpoint can cover several.
    pub(crate) fn set_epoch(&mut self, epoch: Epoch) {
        self.epoch = epoch;
    }

    /// Writes the rows of `batch`. After an error the task can only be dropped.
    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<(), KrishivError> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let names = text(column(batch, self.input.name)?)?;
        let values = self.values(batch)?;
        let mut dead = Vec::new();
        let routed = self.route(&names, &mut dead)?;
        let groups = self.read(batch, &values, routed, &mut dead)?;
        self.land(&groups, &mut dead).await?;
        if dead.is_empty() {
            return Ok(());
        }
        self.bury(&names, &values, dead).await
    }

    /// Closes the files, as those of `epoch`: the checkpoint that covers the task's epochs. Returns the input for the
    /// next task. The caller owns the files from here: they are deleted only by whoever abandons the epoch.
    pub(crate) async fn finish(self, epoch: u64) -> Result<(Vec<Staged>, Input), KrishivError> {
        // A mark at a lower epoch would say that these rows are in the table.
        if epoch < self.epoch.number {
            return Err(internal(&format!(
                "rows of epoch {} in the checkpoint of epoch {epoch}",
                self.epoch.number
            )));
        }
        let written = self.writer.finish().await?;
        let mut staged = Vec::with_capacity(written.len());
        for part in written {
            let section = usize::try_from(part.section)
                .ok()
                .and_then(|at| self.sections.get(at))
                .ok_or_else(|| internal(&format!("no section {}", part.section)))?;
            let metadata = &section.open.metadata;
            let target = match section.open.target {
                Some(target) => target,
                None => target_file_bytes(metadata.properties())?,
            };
            let files = part
                .files
                .into_iter()
                .map(StagedFile::new)
                .collect::<Result<Vec<_>, _>>()?;
            staged.push(Staged {
                table: section.table.clone(),
                uuid: Arc::clone(&section.uuid),
                branch: section.open.branch.clone(),
                volume: Volume {
                    bytes: files.iter().map(StagedFile::size).sum(),
                    target,
                },
                files: Files {
                    epoch,
                    schema_id: metadata.current_schema_id(),
                    spec_id: metadata.default_partition_spec_id(),
                    rows: part.rows,
                    files,
                },
            });
        }
        Ok((staged, self.input))
    }

    /// The batch's rows as one column: the payload, or a struct of every column but the name.
    fn values(&self, batch: &RecordBatch) -> Result<ArrayRef, KrishivError> {
        match &self.input.rows {
            Rows::Typed { columns, .. } => {
                let rows = batch.project(columns).map_err(arrow)?;
                Ok(Arc::new(StructArray::from(rows)))
            }
            Rows::Payload { payload, .. } => {
                let payload = column(batch, *payload)?;
                match payload.data_type() {
                    ArrowType::LargeUtf8 | ArrowType::Utf8View => text(payload),
                    _ => Ok(Arc::clone(payload)),
                }
            }
        }
    }

    /// The rows of each table, tables in the order of their first row.
    fn route(
        &self,
        names: &ArrayRef,
        dead: &mut Vec<Dead>,
    ) -> Result<Vec<(Target, Vec<u32>)>, KrishivError> {
        let (routed, bad) = route(&self.settings.router, names.as_string::<i32>());
        for (name, error, rows) in bad {
            let reason = error.to_string();
            let column = std::slice::from_ref(&self.input.name_column);
            let error = Conflict::new(column, "a table name", reason.clone())
                .into_error(name.as_deref().unwrap_or("NULL"));
            self.refuse(dead, &rows, Some(reason), error)?;
        }
        Ok(routed)
    }

    fn read(
        &mut self,
        batch: &RecordBatch,
        values: &ArrayRef,
        routed: Vec<(Target, Vec<u32>)>,
        dead: &mut Vec<Dead>,
    ) -> Result<Vec<Group>, KrishivError> {
        let mut groups = Vec::with_capacity(routed.len());
        let mut unread = Vec::new();
        match &mut self.input.rows {
            Rows::Typed { schema, .. } => {
                for (target, rows) in routed {
                    let values = if rows.len() == batch.num_rows() {
                        Arc::clone(values)
                    } else {
                        let at = UInt32Array::from(rows.clone());
                        arrow_select::take::take(values, &at, None).map_err(arrow)?
                    };
                    groups.push(Group {
                        target,
                        schema: Arc::clone(schema),
                        rows,
                        values: structs(&values)?,
                    });
                }
            }
            Rows::Payload {
                schemas, reader, ..
            } => {
                let schemas = text(column(batch, *schemas)?)?;
                for (target, rows) in routed {
                    let found = reader.read(values, &schemas, &rows, self.epoch.at_micros)?;
                    for same in found.read {
                        groups.push(Group {
                            target: target.clone(),
                            schema: same.schema,
                            rows: same.rows,
                            values: structs(&same.values)?,
                        });
                    }
                    let name = full_name(&target);
                    for row in found.unread {
                        unread.push((row.row, row.reason.clone(), row.into_error(&name)));
                    }
                }
            }
        }
        for (row, reason, error) in unread {
            self.refuse(dead, &[row], Some(reason), error)?;
        }
        Ok(groups)
    }

    /// Resolves the tables of `groups`, many at once, and writes each group.
    async fn land(&mut self, groups: &[Group], dead: &mut Vec<Dead>) -> Result<(), KrishivError> {
        let resolver = Arc::clone(&self.resolver);
        let mut calls = Vec::with_capacity(groups.len());
        for group in groups {
            calls.push(resolver.resolve(&group.target, &group.schema));
        }
        let tables: Vec<_> = futures::stream::iter(calls)
            .buffered(self.settings.in_flight.max(1))
            .collect()
            .await;
        let found = groups.iter().zip(&tables);
        let found = found.filter_map(|(group, table)| Some((&group.target, table.as_ref().ok()?)));
        let found: Vec<_> = found.map(|(name, table)| entry(name, table)).collect();
        self.settings.folders.enter(found).await?;
        for (group, table) in groups.iter().zip(tables) {
            match table {
                Ok(table) => {
                    for (row, error) in self.put(group, &table).await? {
                        self.refuse(dead, &[row], None, error)?;
                    }
                }
                Err(Refusal::Conflict(error)) => self.refuse(dead, &group.rows, None, error)?,
                Err(Refusal::Failed(error)) => return Err(error),
            }
        }
        Ok(())
    }

    /// Writes `group` into `table`, which was [entered](Folders::enter); answers with the rows the
    /// table cannot hold.
    async fn put(
        &mut self,
        group: &Group,
        table: &Resolved<OpenTable>,
    ) -> Result<Vec<(u32, KrishivError)>, KrishivError> {
        let (section, schema) = self.section(&group.target, table)?;
        let converted = convert(
            schema.fields(),
            &table.columns,
            &group.values,
            table.table.metadata.location(),
        )?;
        let name = full_name(&group.target);
        let mut refused = Vec::with_capacity(converted.refused.len());
        for (at, conflict) in converted.refused {
            let row = usize::try_from(at)
                .ok()
                .and_then(|at| group.rows.get(at))
                .ok_or_else(|| internal(&format!("no row {at} in a group")))?;
            refused.push((*row, conflict.into_error(&name)));
        }
        for (partition, rows) in self.writer.files().split(section, &converted.batch)? {
            self.writer.write(section, &partition, rows).await?;
        }
        Ok(refused)
    }

    /// The section of `table` as it is now, with the Arrow schema of its files.
    fn section(
        &mut self,
        name: &Target,
        table: &Resolved<OpenTable>,
    ) -> Result<(u32, SchemaRef), KrishivError> {
        let open = &table.table;
        let key = (
            Arc::clone(&table.uuid),
            open.metadata.current_schema_id(),
            open.metadata.default_partition_spec_id(),
        );
        if let Some(&id) = self.known.get(&key) {
            let section = usize::try_from(id)
                .ok()
                .and_then(|at| self.sections.get(at))
                .ok_or_else(|| internal(&format!("no section {id}")))?;
            return Ok((id, Arc::clone(&section.schema)));
        }
        let id = u32::try_from(self.sections.len())
            .map_err(|_| internal("more sections than a u32 counts"))?;
        let schema = arrow_schema(open.metadata.current_schema())?;
        let place = self.settings.folders.redirect(&open.metadata, self.first)?;
        self.writer.files().add_section(
            id,
            &place,
            open.registered.clone(),
            TaskIds {
                partition_id: self.settings.partition_id,
                attempt_id: self.settings.attempt_id,
                write_id: &self.write_id,
            },
            open.target,
            self.consumer.reservation(),
        )?;
        self.known.insert(key, id);
        self.sections.push(Section {
            table: name.clone(),
            uuid: Arc::clone(&table.uuid),
            open: Arc::clone(open),
            schema: Arc::clone(&schema),
        });
        Ok((id, schema))
    }

    /// Marks `rows` for the dead-letter table, with the text of `error` unless a `reason` is given. Without a
    /// dead-letter table `error` is the query's.
    fn refuse(
        &self,
        dead: &mut Vec<Dead>,
        rows: &[u32],
        reason: Option<String>,
        error: KrishivError,
    ) -> Result<(), KrishivError> {
        if self.settings.dead_letter.is_none() {
            return Err(error);
        }
        let reason = reason.unwrap_or_else(|| error.to_string());
        dead.extend(rows.iter().map(|&row| Dead {
            row,
            reason: reason.clone(),
        }));
        Ok(())
    }

    /// Writes the refused rows to the dead-letter table. A row refused there too fails the query.
    async fn bury(
        &mut self,
        names: &ArrayRef,
        values: &ArrayRef,
        mut dead: Vec<Dead>,
    ) -> Result<(), KrishivError> {
        let Some(target) = self.settings.dead_letter.clone() else {
            return Err(internal("refused rows without a dead-letter table"));
        };
        dead.sort_by_key(|dead| dead.row);
        let source = match &self.input.rows {
            Rows::Typed { .. } => Source::Columns(values),
            Rows::Payload { .. } => Source::Payload(values),
        };
        let written = dead_letter::Written {
            epoch: self.epoch.number,
            at_micros: self.epoch.at_micros,
            json: &self.settings.json,
            zone: self.settings.zone.as_ref(),
        };
        let batch = dead_letter::rows(names, source, &dead, &written)?;
        let group = Group {
            target,
            schema: Arc::new(dead_letter::schema()),
            rows: dead.iter().map(|dead| dead.row).collect(),
            values: StructArray::from(batch),
        };
        let table = match self.resolver.resolve(&group.target, &group.schema).await {
            Ok(table) => table,
            Err(Refusal::Conflict(error) | Refusal::Failed(error)) => return Err(error),
        };
        let folders = &self.settings.folders;
        folders.enter([entry(&group.target, &table)]).await?;
        match self.put(&group, &table).await?.into_iter().next() {
            Some((_, error)) => Err(error),
            None => Ok(()),
        }
    }
}

/// What [`Folders::enter`] takes for one table.
fn entry<'a>(
    name: &'a Target,
    table: &'a Resolved<OpenTable>,
) -> (&'a Target, &'a str, &'a TableMetadata) {
    (name, &table.uuid, &table.table.metadata)
}

type Routed = Vec<(Target, Vec<u32>)>;
type BadNames = Vec<(Option<String>, NameError, Vec<u32>)>;

/// The rows of each table and of each name that names none, both in the order of their first row.
fn route(router: &Router, names: &StringArray) -> (Routed, BadNames) {
    enum At {
        Table(usize),
        Bad(usize),
    }
    let mut seen: HashMap<Option<&str>, At> = HashMap::new();
    let mut tables: HashMap<Target, usize> = HashMap::new();
    let mut routed: Routed = Vec::new();
    let mut bad: BadNames = Vec::new();
    for (row, name) in (0_u32..).zip(names) {
        let at = seen
            .entry(name)
            .or_insert_with(|| match router.resolve(name) {
                // Two spellings of one name are one table.
                Ok(target) => At::Table(*tables.entry(target).or_insert_with_key(|target| {
                    routed.push((target.clone(), Vec::new()));
                    routed.len() - 1
                })),
                Err(error) => {
                    bad.push((name.map(str::to_owned), error, Vec::new()));
                    At::Bad(bad.len() - 1)
                }
            });
        let rows = match *at {
            At::Table(at) => routed.get_mut(at).map(|(_, rows)| rows),
            At::Bad(at) => bad.get_mut(at).map(|(_, _, rows)| rows),
        };
        if let Some(rows) = rows {
            rows.push(row);
        }
    }
    (routed, bad)
}

fn column_name(schema: &Schema, at: usize) -> Result<String, KrishivError> {
    let field = schema.fields().get(at);
    field
        .map(|field| field.name().clone())
        .ok_or_else(|| internal(&format!("no column {at} in the input")))
}

pub(super) fn column(batch: &RecordBatch, at: usize) -> Result<&ArrayRef, KrishivError> {
    batch
        .columns()
        .get(at)
        .ok_or_else(|| internal(&format!("no column {at} in the input")))
}

/// A string column as `Utf8`.
pub(super) fn text(column: &ArrayRef) -> Result<ArrayRef, KrishivError> {
    if *column.data_type() == ArrowType::Utf8 {
        return Ok(Arc::clone(column));
    }
    arrow_cast::cast(column, &ArrowType::Utf8).map_err(arrow)
}

fn structs(values: &ArrayRef) -> Result<StructArray, KrishivError> {
    values
        .as_struct_opt()
        .cloned()
        .ok_or_else(|| internal(&format!("rows of type {}", values.data_type())))
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("dynamic sink, task: {what}"),
    }
    .into()
}

#[cfg(test)]
pub(super) mod tests;
