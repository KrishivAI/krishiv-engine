// SPDX-License-Identifier: Apache-2.0
//! `KeyedMerge` (ADR 0079): of the versions of a row that a merge-on-read table keeps in several
//! files, the one its rule chooses.
//!
//! The input holds every version, sorted by the merge key (which includes the scope, such as the
//! file slice), then by the order the versions apply in: the spilling [`Sort`](super::Sort) below
//! it, so a table larger than memory is merged as a sort is. All versions of one key must reach
//! one driver in one run of rows, as for a window's partition; the order across keys does not matter
//! (the sort's hash buckets reach a driver one after another).
//!
//! The operator walks one key at a time and keeps only the current winner, so its state does not
//! grow with a key's number of versions. It knows no table format: the connector makes the columns
//! ([`MergeRule`]) and says which rule applies.
//!
//! # The Hudi rule
//! Log rows come first, oldest to newest, then the base rows of the key.
//! - Without an ordering column (commit time) the newer row wins.
//! - With one (event time) the newer row wins unless both ordering values are set and the older one
//!   is greater. A log row's NULL is "no ordering value", which only a delete has: such a delete
//!   wins over any older row, and stays until a data row replaces it.
//! - The base row is merged last, as the older side: a stale insert after a delete leaves it.
//! - Only the first base row of a key is merged; the others pass through.
//! - A winner that is a delete gives no row.
//!
//! **Weights:** defined for insert-only input; weighted input is `KRISHIV_UNSUPPORTED_FEATURE`.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as Atomic};

use arrow_array::cast::AsArray;
use arrow_array::types::Int8Type;
use arrow_array::{Array, Int8Array, RecordBatch};
use arrow_row::{OwnedRow, Row, Rows};
use arrow_schema::{DataType, SchemaRef};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::sort::{KeyEncoder, SortKey, interleave_batches, owned_rows};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{LocalState, Operator, OperatorOutput};

/// What a row of the input is ([`MergeRule::Hudi::kind`]), as an `Int8`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i8)]
pub enum RowKind {
    /// A log record with a new version of the row.
    Data = 0,
    /// A delete from a delete block.
    Delete = 1,
    /// A delete stored as a data record.
    DeleteRecord = 2,
    /// A row of the base file.
    Base = 3,
}

impl RowKind {
    fn of(value: i8) -> Result<Self> {
        [Self::Data, Self::Delete, Self::DeleteRecord, Self::Base]
            .into_iter()
            .find(|k| *k as i8 == value)
            .ok_or_else(|| internal(format!("a merge row of kind {value}")))
    }
}

/// Which version of a row wins. Columns are indices into the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeRule {
    /// Apache Hudi's rules (see the module docs).
    Hudi {
        /// The [`RowKind`] of each row (`Int8`, not NULL).
        kind: usize,
        /// The ordering value, or `None` to merge by commit time.
        ordering: Option<usize>,
    },
}

/// The merge of a sorted input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyedMergePlan {
    /// The columns whose equal values make two rows versions of one row: the scope, then the key.
    pub key: Vec<usize>,
    /// The column that says in which order the versions apply, lowest first.
    pub sequence: usize,
    /// The rule.
    pub rule: MergeRule,
}

crate::physical::data::plan_data!(
    enum MergeRule {
        Hudi { kind, ordering },
    }
);
crate::physical::data::plan_data!(struct KeyedMergePlan { key, sequence, rule });

impl KeyedMergePlan {
    /// The order the input must have: the key ascending, then the sequence.
    #[must_use]
    pub fn sort_keys(&self) -> Vec<SortKey> {
        self.key
            .iter()
            .chain([&self.sequence])
            .map(|&c| SortKey::asc(c))
            .collect()
    }
}

/// The operator (see the module docs).
#[derive(Debug)]
pub struct KeyedMerge {
    schema: SchemaRef,
    kind: usize,
    keys: Arc<KeyEncoder>,
    ordering: Option<(usize, Arc<KeyEncoder>)>,
    rows_in: AtomicU64,
    rows_out: AtomicU64,
}

impl KeyedMerge {
    /// The merge `plan` over batches of `schema`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a merge without key columns, a column outside `schema` or a kind column
    /// that is not `Int8`; `KRISHIV_UNSUPPORTED_FEATURE` for a type the sort cannot order.
    pub fn new(schema: SchemaRef, plan: &KeyedMergePlan) -> Result<Self> {
        if plan.key.is_empty() {
            return Err(internal("a keyed merge without a key".to_owned()));
        }
        let MergeRule::Hudi { kind, ordering } = plan.rule;
        if schema.fields().get(kind).map(|f| f.data_type()) != Some(&DataType::Int8) {
            return Err(internal("a keyed merge without its kind column".to_owned()));
        }
        if schema.fields().get(plan.sequence).is_none() {
            return Err(internal(
                "a keyed merge without its sequence column".to_owned(),
            ));
        }
        let encoder = |columns: &[usize]| {
            let keys: Vec<SortKey> = columns.iter().map(|&c| SortKey::asc(c)).collect();
            KeyEncoder::new(&schema, &keys)
        };
        Ok(Self {
            keys: encoder(&plan.key)?,
            ordering: ordering
                .map(|c| Ok::<_, KrishivError>((c, encoder(&[c])?)))
                .transpose()?,
            kind,
            schema,
            rows_in: AtomicU64::new(0),
            rows_out: AtomicU64::new(0),
        })
    }
}

/// Where a row is while a batch is folded.
#[derive(Clone, Copy, Debug)]
enum At {
    /// The row carried over from earlier batches.
    Carried,
    /// A row of the current batch.
    Batch(usize),
}

/// The newest log version so far.
#[derive(Clone, Copy, Debug)]
struct Winner {
    at: At,
    kind: RowKind,
}

/// What is carried from one batch to the next.
#[derive(Clone, Default)]
struct Carry {
    /// The key of the last row, `None` before the first.
    key: Option<OwnedRow>,
    /// A base row of the key was merged.
    base_seen: bool,
    /// The winner's row, kind and ordering value.
    winner: Option<(Batch, RowKind, Option<OwnedRow>)>,
}

impl Carry {
    fn bytes(&self) -> usize {
        let row = |r: &Option<OwnedRow>| r.as_ref().map_or(0, |r| r.as_ref().len());
        row(&self.key)
            + self.winner.as_ref().map_or(0, |(batch, _, ordering)| {
                batch.data().get_array_memory_size() + row(ordering)
            })
    }
}

struct Local {
    carry: Carry,
    /// Holds [`Carry::bytes`].
    held: Reservation,
}

/// The ordering values of a batch, with the carried winner's.
struct Orderings<'a> {
    batch: Option<(&'a Rows, &'a dyn Array)>,
    carried: Option<&'a OwnedRow>,
}

impl Orderings<'_> {
    /// The ordering value of the row at `at`; `None` when it has none.
    fn get(&self, at: At) -> Option<Row<'_>> {
        match at {
            At::Carried => self.carried.map(OwnedRow::row),
            At::Batch(i) => self
                .batch
                .filter(|(_, values)| values.is_valid(i))
                .map(|(rows, _)| rows.row(i)),
        }
    }

    /// Whether `newer` replaces `older`.
    fn replaces(&self, newer: Winner, older: Winner) -> Result<bool> {
        if self.batch.is_none() {
            return Ok(true);
        }
        let (new, old) = (self.get(newer.at), self.get(older.at));
        let is_delete = |k| matches!(k, RowKind::Delete | RowKind::DeleteRecord);
        // A delete without an ordering value: it stays until a data row (or a delete stored as
        // one) comes, and it wins over whatever is older.
        if is_delete(older.kind) && old.is_none() {
            return Ok(newer.kind != RowKind::Delete);
        }
        if is_delete(newer.kind) && new.is_none() {
            return Ok(true);
        }
        match (new, old) {
            (Some(new), Some(old)) => Ok(new >= old),
            _ => Err(KrishivUnsupportedFeature {
                feature: "merging table rows whose ordering value is NULL".to_owned(),
            }
            .into()),
        }
    }
}

impl KeyedMerge {
    /// Folds `input` onto `carry`: the rows it settles, as positions in the carried winner's batch
    /// (0) and `input` (1), and what to carry on.
    fn fold(&self, input: &Batch, carry: &Carry) -> Result<(Vec<(usize, usize)>, Carry)> {
        let data = input.data();
        let n = data.num_rows();
        let keys = self.keys.encode(data)?;
        let kinds: &Int8Array = data
            .column(self.kind)
            .as_primitive_opt::<Int8Type>()
            .filter(|k| k.null_count() == 0)
            .ok_or_else(|| internal("a merge input without row kinds".to_owned()))?;
        let encoded = self
            .ordering
            .as_ref()
            .map(|(c, enc)| Ok::<_, KrishivError>((enc.encode(data)?, data.column(*c))))
            .transpose()?;
        let orderings = Orderings {
            batch: encoded.as_ref().map(|(rows, c)| (rows, c.as_ref())),
            carried: carry.winner.as_ref().and_then(|w| w.2.as_ref()),
        };
        let mut winner = carry.winner.as_ref().map(|(_, kind, _)| Winner {
            at: At::Carried,
            kind: *kind,
        });
        let mut base_seen = carry.base_seen;
        let mut out = Vec::with_capacity(n);
        let settle = |out: &mut Vec<(usize, usize)>, w: Option<Winner>| {
            if let Some(w) = w
                && w.kind == RowKind::Data
            {
                out.push(match w.at {
                    At::Carried => (0, 0),
                    At::Batch(i) => (1, i),
                });
            }
        };
        for i in 0..n {
            let row = keys.row(i);
            let same = match i {
                0 => carry.key.as_ref().is_some_and(|k| k.row() == row),
                _ => keys.row(i - 1) == row,
            };
            if !same {
                // The key may be lower than the one before: the sort's hash buckets come one after another.
                settle(&mut out, winner.take());
                base_seen = false;
            }
            let new = Winner {
                at: At::Batch(i),
                kind: RowKind::of(kinds.value(i))?,
            };
            if new.kind == RowKind::Base {
                // The base row is the older side of the merge with what the logs left.
                let kept = match winner.take() {
                    Some(log) if !base_seen && orderings.replaces(log, new)? => {
                        settle(&mut out, Some(log));
                        false
                    }
                    _ => true,
                };
                base_seen = true;
                if kept {
                    out.push((1, i));
                }
                continue;
            }
            if base_seen {
                return Err(internal(
                    "a merge input with a log row after its base".to_owned(),
                ));
            }
            let replaces = match winner {
                Some(old) => orderings.replaces(new, old)?,
                None => true,
            };
            if replaces {
                winner = Some(new);
            }
        }
        let carried = match winner {
            None => None,
            Some(Winner {
                at: At::Carried, ..
            }) => carry.winner.clone(),
            Some(Winner {
                at: At::Batch(i),
                kind,
            }) => Some((
                owned_rows(input.slice(i, 1)?)?,
                kind,
                orderings.get(At::Batch(i)).map(|r| r.owned()),
            )),
        };
        let next = Carry {
            key: if n == 0 {
                carry.key.clone()
            } else {
                Some(keys.row(n - 1).owned())
            },
            base_seen,
            winner: carried,
        };
        Ok((out, next))
    }
}

/// What folding `data` holds while it runs.
fn scratch_bytes(data: &RecordBatch) -> usize {
    let columns = data.columns().iter().fold(0_usize, |sum, column| {
        let size = column.to_data().get_slice_memory_size();
        sum.saturating_add(size.unwrap_or_else(|_| column.get_array_memory_size()))
    });
    let row = size_of::<(usize, usize)>() + 2 * size_of::<usize>();
    // The columns twice: once for the encodings, once for the copy of the winner carried on.
    columns
        .saturating_mul(2)
        .saturating_add(data.num_rows().saturating_mul(row))
}

fn local_of(local: &mut LocalState) -> Result<&mut Local> {
    local
        .downcast_mut::<Local>()
        .ok_or_else(|| internal("wrong local state for KeyedMerge".to_owned()))
}

impl Operator for KeyedMerge {
    fn name(&self) -> &'static str {
        "KeyedMerge"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(Local {
            carry: Carry::default(),
            held: ctx.consumer().reservation(),
        }))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        if !input.is_unweighted() {
            return Err(KrishivUnsupportedFeature {
                feature: "a keyed merge over weighted (change stream) input".to_owned(),
            }
            .into());
        }
        let l = local_of(local)?;
        let n = input.num_rows();
        if n == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        // The fold encodes keys and ordering values, at most about the rows' own size, and lists the
        // rows it keeps.
        let (have, scratch) = (l.held.size(), scratch_bytes(input.data()));
        if l.held.try_grow(scratch).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes: scratch });
        }
        let (rows, next) = self.fold(input, &l.carry)?;
        // The winner carried on is paid for before it replaces the one held.
        let want = next.bytes();
        let more = want.saturating_sub(l.held.size());
        if more > 0 && l.held.try_grow(more).is_err() {
            l.held.shrink(l.held.size().saturating_sub(have));
            return Ok(OperatorOutput::NeedMemory {
                bytes: scratch.saturating_add(more),
            });
        }
        let out = if rows.is_empty() {
            None
        } else if rows.len() == n && rows.iter().all(|r| r.0 == 1) {
            // Every row stayed, in order: no copy.
            Some(input.clone())
        } else {
            let carried = match &l.carry.winner {
                Some((batch, ..)) => batch.clone(),
                None => input.slice(0, 0)?,
            };
            let merged = interleave_batches(&self.schema, &[carried, input.clone()], &rows)?;
            // As for a group limit: the sort's batches share buffers far larger than the rows kept.
            Some(owned_rows(merged)?)
        };
        l.carry = next;
        l.held.shrink(l.held.size().saturating_sub(want));
        self.rows_in.fetch_add(n as u64, Atomic::Relaxed);
        self.rows_out.fetch_add(rows.len() as u64, Atomic::Relaxed);
        Ok(OperatorOutput::NeedMoreInput(out))
    }

    fn finish(&self, local: &mut LocalState) -> Result<Option<Batch>> {
        let l = local_of(local)?;
        let last = std::mem::take(&mut l.carry).winner;
        l.held.shrink(l.held.size());
        Ok(last.and_then(|(batch, kind, _)| {
            (kind == RowKind::Data).then(|| {
                self.rows_out.fetch_add(1, Atomic::Relaxed);
                batch
            })
        }))
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        crate::metrics::counts([
            ("rows_in", self.rows_in.load(Atomic::Relaxed)),
            ("rows_kept", self.rows_out.load(Atomic::Relaxed)),
        ])
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
