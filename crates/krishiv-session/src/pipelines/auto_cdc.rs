// SPDX-License-Identifier: Apache-2.0
//! AUTO CDC flows: one microbatch of change rows applied to a target table with two merges.
//!
//! This file holds what both types of a flow share, and type 1. [`type2`] holds the history of `STORED AS SCD TYPE 2`.
//!
//! Under type 1 the target holds the newest state of each key, and beside the user's columns the metadata column, a
//! struct of the sequences of the last delete and the last upsert. An auxiliary table beside it holds a tombstone for
//! each deleted key, so that an older change that comes later does not bring the key back. A batch is applied in this
//! order:
//!
//! 1. it is checked as a whole: a sequence that orders, and no null sequence or key. A fault fails the batch before
//!    any write;
//! 2. the row with the greatest sequence of each key is kept;
//! 3. rows older than the key's tombstone are dropped;
//! 4. the auxiliary table is merged, then the target.
//!
//! The two commits are not one. A batch applied again, in full or after a stop between the two, gives the same tables:
//! every clause compares sequences, and the rows step 3 drops are the same after the auxiliary merge. So no batch id is
//! stored, and the caller only has to apply the batches one after the other.
//!
//! Of two rows of one key with the same sequence in one batch Spark keeps either. Here an upsert beats a delete, and of
//! two upserts the one whose JSON text is greater stays, so a replay that splits the rows in another way ends the same.
//!
//! The behaviour is Spark 4.3.0's (`tests/fixtures/spark-4.3.0/auto-cdc-scd1.json`, from a real run).

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray as _;
use arrow_array::types::Int64Type;
use arrow_schema::SchemaRef;
use krishiv_common::error::{
    AutocdcColumnsNotFoundInSchema, AutocdcKeyNotInSelectedSchema,
    AutocdcMicrobatchValidationNonOrderableSequence, AutocdcMicrobatchValidationNullKey,
    AutocdcMicrobatchValidationNullSequence, AutocdcReservedColumnNameConflict,
    AutocdcReservedColumnNamePrefixConflict, KrishivError,
};
use krishiv_plan::analyzer::orderable;
use krishiv_types::DataType;

use super::analysis::{END_AT, METADATA, START_AT, same_name};
use crate::catalog::quote_parts;
use crate::column::Column;
use crate::dataframe::{DataFrame, JoinType};
use crate::functions::{
    coalesce, col, count_if, expr, lit, max_by, named_struct, struct_, to_json, when,
};
use crate::partitions::internal;
use crate::pipeline_graph::{AutoCdcSpec, CdcColumns, CdcExpr, ScdType};
use crate::session::Session;
use crate::table_commands::{ClauseKind, MergeFrameAction, MergeFrameClause, MergeFrameParts};

pub(crate) mod tables;
pub(super) mod type2;

/// The prefix Spark keeps for its own columns and tables.
pub(super) const RESERVED_PREFIX: &str = "__spark_autocdc_";
pub(super) const DELETE_SEQUENCE: &str = "deleteSequence";
pub(super) const UPSERT_SEQUENCE: &str = "upsertSequence";

/// What Spark's errors call the columns of a flow's source.
const SOURCE_SCHEMA: &str = "changeDataFeed";
/// What they call the columns `TRACK HISTORY ON` picks from.
const HISTORY_SCHEMA: &str = "trackHistorySelection";

/// The sequence of a change row while a batch is worked on.
const SEQUENCE: &str = "__spark_autocdc_sequence";
/// Whether a change row deletes its key.
const DELETED: &str = "__spark_autocdc_deleted";
/// The kept row of a key.
const ROW: &str = "__spark_autocdc_row";
/// The names the batch and the auxiliary table go by. They start with the reserved prefix, so no table has them.
const SOURCE: &str = "__spark_autocdc_source";
const STORED: &str = "__spark_autocdc_stored";

/// An Auto CDC flow, ready to apply batches.
#[derive(Debug, Clone)]
pub(crate) struct CdcFlow {
    target: Vec<String>,
    auxiliary: Vec<String>,
    spec: AutoCdcSpec,
}

impl CdcFlow {
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for case-sensitive names and an expression that is not SQL text.
    pub(crate) fn new(target: Vec<String>, spec: AutoCdcSpec) -> Result<Self, KrishivError> {
        supported(&spec)?;
        Ok(Self {
            auxiliary: tables::auxiliary_name(&target)?,
            target,
            spec,
        })
    }

    /// The tables a batch writes, by their name parts.
    pub(crate) fn tables(&self) -> [&[String]; 2] {
        [&self.target, &self.auxiliary]
    }

    /// Applies the change rows of batch `batch`. Batches must be applied one after the other. A batch applied again
    /// must have the id it had, and a new one an id no batch before it had: type 2 reads the id, see [`type2`].
    ///
    /// # Errors
    /// `AUTOCDC_MICROBATCH_VALIDATION` before anything is written, and the errors of the query and the merges.
    pub(crate) async fn apply(
        &self,
        session: &Session,
        batch: u64,
        schema: SchemaRef,
        rows: Vec<RecordBatch>,
    ) -> Result<(), KrishivError> {
        if rows.iter().all(|rows| rows.num_rows() == 0) {
            return Ok(());
        }
        let shape = self.shape(&schema)?;
        let rows = session.script_result(schema, rows).await?.internal();
        let typed = typed(&self.spec, &rows, &shape.source)?;
        self.validate(&typed, batch, &shape).await?;
        if self.spec.scd_type == ScdType::Type2 {
            return self.apply_type2(session, batch, &typed, &shape).await;
        }
        let changes = self.changes(session, &typed, &shape);
        // The auxiliary table first: after a stop between the two, the tombstones already hold the target's deletes.
        merge(session, &self.auxiliary, &changes, |table| {
            let on = same_keys(&shape.keys, table, SOURCE);
            (on, auxiliary_clauses(&shape.keys, table))
        })
        .await?;
        merge(session, &self.target, &changes, |table| {
            let on = same_keys(&shape.keys, table, SOURCE);
            (on, target_clauses(&shape, table))
        })
        .await
    }

    /// The names of the batch's columns, in the source's letter case.
    fn shape(&self, schema: &SchemaRef) -> Result<Shape, KrishivError> {
        let source: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        shape(&self.spec, source)
    }

    async fn validate(
        &self,
        typed: &DataFrame,
        batch: u64,
        shape: &Shape,
    ) -> Result<(), KrishivError> {
        let table_name = quote_parts(&self.target);
        let batch_id = batch.to_string();
        let sequence = sequence_type(typed).await?;
        if !orderable(&sequence) {
            return Err(AutocdcMicrobatchValidationNonOrderableSequence {
                table_name,
                batch_id,
                data_type: sequence.catalog_string(),
            }
            .into());
        }
        let nulls = std::iter::once(SEQUENCE)
            .chain(shape.keys.iter().map(String::as_str))
            .enumerate()
            .map(|(i, name)| count_if(column(&[name]).is_null()).alias(&format!("c{i}")));
        let counted = typed.agg(nulls).collect().await?;
        let counts = counted
            .iter()
            .find(|counts| counts.num_rows() > 0)
            .ok_or_else(|| internal("the null counts of a batch are missing".to_owned()))?;
        let count = |i: usize| -> Result<i64, KrishivError> {
            counts
                .columns()
                .get(i)
                .and_then(|c| c.as_primitive_opt::<Int64Type>())
                .and_then(|c| c.iter().next().flatten())
                .ok_or_else(|| internal("a null count of a batch is not a number".to_owned()))
        };
        let null_sequences = count(0)?;
        if null_sequences > 0 {
            return Err(AutocdcMicrobatchValidationNullSequence {
                table_name,
                batch_id,
                null_count: null_sequences.to_string(),
            }
            .into());
        }
        let mut null_keys = Vec::new();
        for (i, key) in shape.keys.iter().enumerate() {
            let found = count(i.saturating_add(1))?;
            if found > 0 {
                null_keys.push(format!(
                    "{}={found}",
                    quote_parts(std::slice::from_ref(key))
                ));
            }
        }
        if !null_keys.is_empty() {
            return Err(AutocdcMicrobatchValidationNullKey {
                table_name,
                batch_id,
                null_key_counts: null_keys.join(", "),
            }
            .into());
        }
        Ok(())
    }

    /// What the merges read: one row for each key that is not older than the key's tombstone.
    fn changes(&self, session: &Session, typed: &DataFrame, shape: &Shape) -> DataFrame {
        let all = || shape.source.iter().map(|name| column(&[name]));
        let order = struct_([
            col(SEQUENCE),
            col(DELETED).eq(lit(false)),
            json_text(&shape.source),
        ]);
        let row = struct_(all().chain([col(SEQUENCE), col(DELETED)]));
        let kept = typed
            .group_by(shape.keys.iter().map(|key| column(&[key])))
            .agg([max_by(row, order, None).alias(ROW)]);

        let field = |name: &str| col(ROW).get_field(name);
        let metadata = metadata(&field(SEQUENCE), &field(DELETED));
        let columns = shape
            .selected
            .iter()
            .map(|name| field(name).alias(name))
            .chain([metadata.alias(METADATA), field(SEQUENCE).alias(SEQUENCE)]);
        let kept = kept.select(columns).alias(SOURCE);
        let stored = session.table(&quote_parts(&self.auxiliary)).alias(STORED);
        let older = column(&[SOURCE, SEQUENCE]).lt(column(&[STORED, METADATA, DELETE_SEQUENCE]));
        let late = same_keys(&shape.keys, SOURCE, STORED).and(older);
        let output = shape
            .selected
            .iter()
            .map(String::as_str)
            .chain([METADATA])
            .map(|name| column(&[name]));
        kept.join(&stored, late, JoinType::LeftAnti)
            .select(output)
            // The tombstones and the target are read as they are now, never from a cache.
            .refreshing()
            .internal()
    }
}

/// The JSON text of a change row: what decides between two rows of one key and sequence.
fn json_text(source: &[String]) -> Column {
    // Spark's JSON text of a time ends at the millisecond, and leaves null fields out.
    to_json(
        struct_(source.iter().map(|name| column(&[name]))),
        Some(&[
            ("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
            ("timestampNTZFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"),
            ("ignoreNullFields", "false"),
        ]),
    )
}

/// The columns of a batch.
struct Shape {
    source: Vec<String>,
    keys: Vec<String>,
    /// The user's columns of the target, in the source's order.
    selected: Vec<String>,
}

/// The columns of a flow over a source with the columns `source`, all in the source's letter case.
fn shape(spec: &AutoCdcSpec, source: Vec<String>) -> Result<Shape, KrishivError> {
    let same = |a: &str, b: &str| same_name(a, b, spec.case_sensitive);
    let selected = chosen(spec, spec.columns.as_ref(), &source);
    let keys = spec
        .keys
        .iter()
        .map(|key| {
            let found = selected.iter().find(|name| same(name, key));
            found.cloned().ok_or_else(|| {
                AutocdcKeyNotInSelectedSchema {
                    case_sensitivity: case_sensitivity(spec),
                    key_column_name: key.clone(),
                }
                .into()
            })
        })
        .collect::<Result<_, KrishivError>>()?;
    Ok(Shape {
        source,
        keys,
        selected,
    })
}

/// The names of `names` that `selection` keeps, in their order.
fn chosen(spec: &AutoCdcSpec, selection: Option<&CdcColumns>, names: &[String]) -> Vec<String> {
    let listed = |listed: &[String], name: &str| {
        let mut listed = listed.iter();
        listed.any(|other| same_name(other, name, spec.case_sensitive))
    };
    names
        .iter()
        .filter(|name| match selection {
            Some(CdcColumns::Only(names)) => listed(names, name),
            Some(CdcColumns::Except(names)) => !listed(names, name),
            None => true,
        })
        .cloned()
        .collect()
}

/// The columns of `names`, the user's columns of a target, whose change starts a new interval under type 2.
///
/// # Errors
/// `AUTOCDC_COLUMNS_NOT_FOUND_IN_SCHEMA` when `TRACK HISTORY ON` names a column that is not there or a key.
fn history_columns(
    spec: &AutoCdcSpec,
    keys: &[String],
    names: &[String],
) -> Result<Vec<String>, KrishivError> {
    let is_key = |name: &String| {
        let mut keys = keys.iter();
        keys.any(|key| same_name(key, name, spec.case_sensitive))
    };
    let eligible: Vec<String> = names.iter().filter(|name| !is_key(name)).cloned().collect();
    all_found(spec, spec.track_history.as_ref(), &eligible, HISTORY_SCHEMA)?;
    Ok(chosen(spec, spec.track_history.as_ref(), &eligible))
}

/// Refuses a flow that nothing applies.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for case-sensitive names and an expression that is not SQL text.
pub(crate) fn supported(spec: &AutoCdcSpec) -> Result<(), KrishivError> {
    if spec.case_sensitive {
        return Err(super::unsupported(
            "AUTO CDC flows with case-sensitive names",
        ));
    }
    sql_text(&spec.sequence_by)?;
    spec.delete_when.as_ref().map(sql_text).transpose()?;
    Ok(())
}

/// `rows` with the sequence and whether each row is a delete.
fn typed(
    spec: &AutoCdcSpec,
    rows: &DataFrame,
    source: &[String],
) -> Result<DataFrame, KrishivError> {
    // A null condition is not a delete.
    let deleted = match &spec.delete_when {
        Some(condition) => coalesce([expr(sql_text(condition)?)?, lit(false)]),
        None => lit(false),
    };
    let columns = source.iter().map(|name| column(&[name])).chain([
        expr(sql_text(&spec.sequence_by)?)?.alias(SEQUENCE),
        deleted.alias(DELETED),
    ]);
    Ok(rows.select(columns))
}

/// The metadata of a change row with the sequence `sequence`.
fn metadata(sequence: &Column, deleted: &Column) -> Column {
    let sequence_when = |delete| when(deleted.clone().eq(lit(delete)), sequence.clone());
    named_struct([
        lit(DELETE_SEQUENCE),
        sequence_when(true),
        lit(UPSERT_SEQUENCE),
        sequence_when(false),
    ])
}

/// The columns of a flow's target, as a query over the flow's source: what a deploy takes the table's schema from.
///
/// # Errors
/// Spark's refusals of a flow its source does not fit: reserved names, unknown columns, a key that is not selected.
pub(super) async fn target_frame(
    spec: &AutoCdcSpec,
    source: &DataFrame,
) -> Result<DataFrame, KrishivError> {
    let schema = source.schema().await?;
    let names: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
    check_names(spec, &names)?;
    let shape = shape(spec, names)?;
    let typed = typed(spec, source, &shape.source)?;
    let selected = shape.selected.iter().map(|name| column(&[name]));
    Ok(match spec.scd_type {
        ScdType::Type1 => {
            let metadata = metadata(&col(SEQUENCE), &col(DELETED)).alias(METADATA);
            typed.select(selected.chain([metadata]))
        }
        ScdType::Type2 => {
            history_columns(spec, &shape.keys, &shape.selected)?;
            typed.select(selected.chain(type2::target_columns()))
        }
    })
}

fn check_names(spec: &AutoCdcSpec, source: &[String]) -> Result<(), KrishivError> {
    let reserved = source.iter().find(|name| {
        let start = name.get(..RESERVED_PREFIX.len());
        start.is_some_and(|start| same_name(start, RESERVED_PREFIX, spec.case_sensitive))
    });
    if let Some(name) = reserved {
        return Err(AutocdcReservedColumnNamePrefixConflict {
            case_sensitivity: case_sensitivity(spec),
            column_name: name.clone(),
            schema_name: SOURCE_SCHEMA.to_owned(),
            reserved_column_name_prefix: RESERVED_PREFIX.to_owned(),
        }
        .into());
    }
    if spec.scd_type == ScdType::Type2 {
        // In the order of the error's text.
        let reserved = [END_AT, START_AT];
        let taken = source.iter().find(|name| {
            let mut reserved = reserved.iter();
            reserved.any(|other| same_name(name, other, spec.case_sensitive))
        });
        if let Some(name) = taken {
            return Err(AutocdcReservedColumnNameConflict {
                case_sensitivity: case_sensitivity(spec),
                column_name: name.clone(),
                schema_name: SOURCE_SCHEMA.to_owned(),
                scd_type: "SCD2".to_owned(),
                reserved_column_names: reserved.join(", "),
            }
            .into());
        }
    }
    all_found(spec, spec.columns.as_ref(), source, SOURCE_SCHEMA)
}

/// Checks that each column `selection` names is one of `available`, which the error calls `schema_name`.
fn all_found(
    spec: &AutoCdcSpec,
    selection: Option<&CdcColumns>,
    available: &[String],
    schema_name: &str,
) -> Result<(), KrishivError> {
    let (Some(CdcColumns::Only(listed)) | Some(CdcColumns::Except(listed))) = selection else {
        return Ok(());
    };
    let known = |name: &String| {
        let mut available = available.iter();
        available.any(|other| same_name(other, name, spec.case_sensitive))
    };
    let missing: Vec<&str> = listed
        .iter()
        .filter(|name| !known(name))
        .map(String::as_str)
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(AutocdcColumnsNotFoundInSchema {
        case_sensitivity: case_sensitivity(spec),
        schema_name: schema_name.to_owned(),
        missing_columns: missing.join(", "),
        available_columns: available.join(", "),
    }
    .into())
}

fn case_sensitivity(spec: &AutoCdcSpec) -> String {
    let text = if spec.case_sensitive {
        "case-sensitive"
    } else {
        "case-insensitive"
    };
    text.to_owned()
}

/// The SQL text of an expression of a flow.
fn sql_text(expression: &CdcExpr) -> Result<&str, KrishivError> {
    match expression {
        CdcExpr::Sql(text) => Ok(text),
        CdcExpr::Connect { .. } => Err(super::unsupported(
            "AUTO CDC flows with an expression that is neither a column nor SQL text",
        )),
    }
}

/// The type of the sequence of a frame [`typed`] made.
async fn sequence_type(typed: &DataFrame) -> Result<DataType, KrishivError> {
    let schema = typed.schema().await?;
    let field = schema
        .field_with_name(SEQUENCE)
        .map_err(|e| internal(format!("a batch has no sequence: {e}")))?;
    Ok(DataType::from_arrow_field(field)?)
}

/// The column of these name parts, which may hold any character.
fn column(parts: &[&str]) -> Column {
    let parts: Vec<String> = parts.iter().map(|part| (*part).to_owned()).collect();
    col(&quote_parts(&parts))
}

fn same_keys(keys: &[String], left: &str, right: &str) -> Column {
    keys.iter()
        .map(|key| column(&[left, key]).eq(column(&[right, key])))
        .reduce(|all, one| all.and(one))
        .unwrap_or_else(|| lit(false))
}

/// A sequence of the batch's row.
fn incoming(name: &str) -> Column {
    column(&[SOURCE, METADATA, name])
}

fn take(names: &[&str]) -> Vec<(Vec<String>, Column)> {
    names
        .iter()
        .map(|name| (vec![(*name).to_owned()], column(&[SOURCE, name])))
        .collect()
}

fn clause(kind: ClauseKind, condition: Column, action: MergeFrameAction) -> MergeFrameClause {
    MergeFrameClause {
        kind,
        condition: Some(condition),
        action,
    }
}

fn auxiliary_clauses(keys: &[String], table: &str) -> Vec<MergeFrameClause> {
    let inserted: Vec<&str> = keys.iter().map(String::as_str).chain([METADATA]).collect();
    let stored = || column(&[table, METADATA, DELETE_SEQUENCE]);
    vec![
        clause(
            ClauseKind::Matched,
            incoming(DELETE_SEQUENCE).gt(stored()),
            MergeFrameAction::Update(take(&[METADATA])),
        ),
        clause(
            ClauseKind::Matched,
            incoming(UPSERT_SEQUENCE).gt_eq(stored()),
            MergeFrameAction::Delete,
        ),
        clause(
            ClauseKind::NotMatched,
            incoming(DELETE_SEQUENCE).is_not_null(),
            MergeFrameAction::Insert(take(&inserted)),
        ),
    ]
}

/// The clauses of the target's merge. A matched row keeps its key as it was first written, as in Spark.
fn target_clauses(shape: &Shape, table: &str) -> Vec<MergeFrameClause> {
    let selected = || shape.selected.iter().map(String::as_str);
    let inserted: Vec<&str> = selected().chain([METADATA]).collect();
    let updated: Vec<&str> = selected()
        .filter(|name| !shape.keys.iter().any(|key| key == name))
        .chain([METADATA])
        .collect();
    let stored = || column(&[table, METADATA, UPSERT_SEQUENCE]);
    vec![
        clause(
            ClauseKind::Matched,
            incoming(UPSERT_SEQUENCE).gt_eq(stored()),
            MergeFrameAction::Update(take(&updated)),
        ),
        clause(
            ClauseKind::Matched,
            incoming(DELETE_SEQUENCE).gt(stored()),
            MergeFrameAction::Delete,
        ),
        clause(
            ClauseKind::NotMatched,
            incoming(UPSERT_SEQUENCE).is_not_null(),
            MergeFrameAction::Insert(take(&inserted)),
        ),
    ]
}

/// Merges `changes` into `table`. `plan` gives the condition and the clauses for the name the table goes by.
async fn merge(
    session: &Session,
    table: &[String],
    changes: &DataFrame,
    plan: impl FnOnce(&str) -> (Column, Vec<MergeFrameClause>),
) -> Result<(), KrishivError> {
    let name = table
        .last()
        .ok_or_else(|| internal("a table of an AUTO CDC flow has no name".to_owned()))?;
    let (on, clauses) = plan(name);
    let parts = MergeFrameParts {
        source: changes.clone(),
        source_alias: SOURCE.to_owned(),
        on,
        clauses,
    };
    let (session, table) = (session.clone(), quote_parts(table));
    session
        .clone()
        .on_executor(async move {
            // The frame holds the counts of the merge, which nothing reads.
            Box::pin(session.exec_merge_frame(&table, parts))
                .await
                .map(drop)
        })
        .await
}

#[cfg(test)]
#[path = "auto_cdc_tests.rs"]
mod tests;
