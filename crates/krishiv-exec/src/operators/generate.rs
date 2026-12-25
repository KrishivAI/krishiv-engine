// SPDX-License-Identifier: Apache-2.0
//! Generators: a row per element of an array or map column (Spark's
//! `Generate` with `Explode`, `PosExplode` and `Inline`).

use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{Array, ArrayRef, BooleanArray, Int32Array, RecordBatch, UInt32Array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::nullif::nullif;
use arrow_select::take::{take, take_record_batch};
use krishiv_plan::GeneratorKind;
use krishiv_types::batch::{Batch, Weights};

use super::bad_rows::BadRows;
use super::expr::ScalarExpr;
use super::local_mut;
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::operator::{LocalState, Operator, OperatorOutput};

/// For each input row, the rows of the argument's elements it generates: a
/// row keeps its weight in every copy. With `outer`, a row whose argument
/// is NULL or empty is kept once with NULL generated columns; without, it
/// is dropped. Output batches hold at most the query's
/// `ExecConfig::batch_size` rows: a long array (or many rows) spreads over
/// several batches, a row's elements split between them, instead of one
/// allocation.
#[derive(Debug)]
pub struct Generate {
    schema: SchemaRef,
    kind: GeneratorKind,
    outer: bool,
    arg: Arc<dyn ScalarExpr>,
    /// The input column that is the argument: read, not carried.
    skip: Option<usize>,
    /// Set for `onBadRecord=skip`.
    bad_rows: Option<BadRows>,
}

impl Generate {
    /// Generates from `arg` over batches of `input`: the output is the
    /// input's columns followed by the generated ones, typed after the
    /// argument.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if the argument's type is not one the generator
    /// takes (the analyzer checked it).
    pub fn try_new(
        input: &SchemaRef,
        kind: GeneratorKind,
        outer: bool,
        arg: Arc<dyn ScalarExpr>,
        skip: Option<usize>,
    ) -> Result<Arc<Self>> {
        let mut fields: Vec<Arc<Field>> = input
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| Some(*i) != skip)
            .map(|(_, f)| Arc::clone(f))
            .collect();
        fields.extend(generated_fields(kind, outer, &arg.data_type())?);
        let schema = Arc::new(Schema::new(fields));
        Ok(Arc::new(Self {
            schema,
            kind,
            outer,
            arg,
            skip,
            bad_rows: None,
        }))
    }

    /// This operator leaving out the rows its expression fails on
    /// (`onBadRecord=skip`), counted in `bad`.
    pub(crate) fn skipping(&self, bad: BadRows) -> Arc<Self> {
        Arc::new(Self {
            schema: Arc::clone(&self.schema),
            kind: self.kind,
            outer: self.outer,
            arg: Arc::clone(&self.arg),
            skip: self.skip,
            bad_rows: Some(bad),
        })
    }
}

/// The generated columns for an argument of Arrow type `ty`.
fn generated_fields(kind: GeneratorKind, outer: bool, ty: &DataType) -> Result<Vec<Arc<Field>>> {
    let mut out = Vec::new();
    if matches!(
        kind,
        GeneratorKind::PosExplode | GeneratorKind::VariantExplode
    ) {
        out.push(Arc::new(Field::new("pos", DataType::Int32, outer)));
    }
    match (kind, ty) {
        (GeneratorKind::VariantExplode, t) if krishiv_types::arrow::is_variant_struct(t) => {
            out.push(Arc::new(Field::new("key", DataType::Utf8View, true)));
            out.push(Arc::new(
                krishiv_types::DataType::Variant.to_arrow_field("value", outer),
            ));
        }
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::List(f)) => {
            out.push(Arc::new(Field::new(
                "col",
                f.data_type().clone(),
                f.is_nullable() || outer,
            )));
        }
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::Map(entries, _)) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(internal("a map whose entries are not a struct".to_owned()));
            };
            for (i, f) in kv.iter().enumerate() {
                let name = if i == 0 { "key" } else { "value" };
                out.push(Arc::new(Field::new(
                    name,
                    f.data_type().clone(),
                    // Keys are never null, except in the NULL row of an outer
                    // generator.
                    f.is_nullable() || outer,
                )));
            }
        }
        (GeneratorKind::Inline, DataType::List(f)) => {
            let DataType::Struct(fields) = f.data_type() else {
                return Err(internal(
                    "inline of an array that is not of structs".to_owned(),
                ));
            };
            // A NULL element of the array gives NULL fields.
            let null_element = f.is_nullable();
            out.extend(fields.iter().map(|field| {
                Arc::new(Field::new(
                    field.name().as_str(),
                    field.data_type().clone(),
                    field.is_nullable() || null_element || outer,
                ))
            }));
        }
        _ => {
            return Err(internal(format!("a {kind:?} generator over a {ty} column")));
        }
    }
    Ok(out)
}

/// Where the operator is: the driver's partition (`arg` evaluates stateful
/// functions in it) and the input batch's elements still to emit.
struct Cursor {
    batch_size: usize,
    partition: super::PartitionState,
    /// Where the rows `arg` fails on are kept, when they are.
    kept: Option<Arc<krishiv_types::bad_record::BadRecords>>,
    pending: Option<Pending>,
}

/// The current input batch: the elements of its argument, the row being
/// generated and how many of its elements are out.
struct Pending {
    /// The input batch without its bad rows, when it had any: what
    /// `elements` and `row` count, instead of the batch passed in.
    good: Option<Batch>,
    elements: Elements,
    row: usize,
    done: usize,
}

/// The elements of an argument column: its offsets (the element range of
/// each row, `None` for a NULL row) and the arrays the elements are taken
/// from.
struct Elements {
    ranges: Vec<Option<(usize, usize)>>,
    /// `inline`: which struct elements are NULL (their fields are NULL).
    struct_nulls: Option<arrow_buffer::NullBuffer>,
    /// The columns the elements are read from, in output order, before any
    /// position.
    sources: Vec<ArrayRef>,
}

impl Elements {
    /// `variant_explode`'s elements: an object's fields (key and value) or
    /// an array's elements (no key), each value with its parent's metadata
    /// (Spark's `VariantVal(field.value.getValue, field.value.getMetadata)`).
    fn of_variant(arg: &ArrayRef) -> Result<Self> {
        use krishiv_kernels::variant::{VariantColumn, VariantColumnBuilder};
        use krishiv_types::variant::VariantKind;
        let col = VariantColumn::new(arg.as_ref())?;
        let mut keys = arrow_array::builder::StringViewBuilder::new();
        let mut values = VariantColumnBuilder::with_capacity(col.len());
        let mut ranges = Vec::with_capacity(col.len());
        let mut n = 0_usize;
        for i in 0..col.len() {
            let Some(v) = col.get(i)? else {
                ranges.push(None);
                continue;
            };
            let start = n;
            match v.kind() {
                VariantKind::Object => {
                    for f in 0..v.len()? {
                        keys.append_value(v.field_key_at(f)?);
                        values.append(v.metadata(), v.field_at(f)?.value_bytes());
                        n += 1;
                    }
                }
                VariantKind::Array => {
                    for e in 0..v.len()? {
                        keys.append_null();
                        values.append(v.metadata(), v.get_index(e)?.value_bytes());
                        n += 1;
                    }
                }
                // Any other value, a variant null included, gives no rows.
                _ => {}
            }
            ranges.push(Some((start, n)));
        }
        Ok(Self {
            ranges,
            struct_nulls: None,
            sources: vec![Arc::new(keys.finish()), values.finish()?],
        })
    }

    fn of(kind: GeneratorKind, arg: &ArrayRef) -> Result<Self> {
        if kind == GeneratorKind::VariantExplode {
            return Self::of_variant(arg);
        }
        let offsets_ranges =
            |offsets: &OffsetBuffer<i32>, nulls: Option<&arrow_buffer::NullBuffer>| {
                (0..offsets.len().saturating_sub(1))
                    .map(|i| {
                        if nulls.is_some_and(|n| n.is_null(i)) {
                            None
                        } else {
                            let start = usize::try_from(offsets[i]).ok()?;
                            let end = usize::try_from(offsets[i + 1]).ok()?;
                            Some((start, end))
                        }
                    })
                    .collect::<Vec<_>>()
            };
        if let Some(list) = arg.as_list_opt::<i32>() {
            let ranges = offsets_ranges(list.offsets(), list.nulls());
            let values = Arc::clone(list.values());
            let mut struct_nulls = None;
            let sources = if kind == GeneratorKind::Inline {
                let s = values.as_struct_opt().ok_or_else(|| {
                    internal("inline of an array that is not of structs".to_owned())
                })?;
                struct_nulls = s.nulls().cloned();
                s.columns().to_vec()
            } else {
                vec![values]
            };
            return Ok(Self {
                ranges,
                struct_nulls,
                sources,
            });
        }
        if let Some(map) = arg.as_map_opt() {
            if kind == GeneratorKind::Inline {
                return Err(internal("inline of a map".to_owned()));
            }
            let ranges = offsets_ranges(map.offsets(), map.nulls());
            let entries = map.entries();
            return Ok(Self {
                ranges,
                struct_nulls: None,
                sources: vec![Arc::clone(entries.column(0)), Arc::clone(entries.column(1))],
            });
        }
        Err(internal(format!(
            "a generator over a {} column",
            arg.data_type()
        )))
    }
}

impl Operator for Generate {
    /// Spark's `GenerateExec` keeps its child's partitioning.
    fn keeps_partitioning(&self) -> bool {
        true
    }

    fn lane_safe(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "Generate"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.bad_rows
            .as_ref()
            .map(BadRows::metrics)
            .unwrap_or_default()
    }

    fn local_state(&self, ctx: &TaskContext) -> Result<LocalState> {
        Ok(Box::new(Cursor {
            batch_size: ctx.query().config().batch_size.max(1),
            partition: super::PartitionState::of(ctx),
            kept: self
                .bad_rows
                .as_ref()
                .map(|b| b.collector(ctx))
                .transpose()?
                .flatten(),
            pending: None,
        }))
    }

    fn execute(&self, input: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let cur = local_mut::<Cursor>(local, "Generate")?;
        let mut pending = match cur.pending.take() {
            Some(p) => p,
            None => {
                if input.num_rows() == 0 {
                    return Ok(OperatorOutput::NeedMoreInput(None));
                }
                let partition = cur.partition.index(input.split());
                let eval = |b: &Batch| self.arg.evaluate_in(b.data(), partition);
                let (good, arg) = match &self.bad_rows {
                    None => (None, eval(input)?),
                    Some(bad) => {
                        let mut parts =
                            bad.run(input, cur.kept.as_deref(), |b| Ok((b.clone(), eval(b)?)))?;
                        match (parts.len(), parts.pop()) {
                            (_, None) => return Ok(OperatorOutput::NeedMoreInput(None)),
                            (1, Some((b, arg))) => (Some(b), arg),
                            (_, Some(last)) => {
                                parts.push(last);
                                let parts: Vec<Batch> = parts.into_iter().map(|(b, _)| b).collect();
                                let good = Batch::concat(&input.data().schema(), &parts)?
                                    .with_split(input.split());
                                let arg = eval(&good)?;
                                (Some(good), arg)
                            }
                        }
                    }
                };
                Pending {
                    good,
                    elements: Elements::of(self.kind, &arg)?,
                    row: 0,
                    done: 0,
                }
            }
        };
        let good = pending.good.clone();
        let input = good.as_ref().unwrap_or(input);
        let elements = &pending.elements;
        // The input row and the element each output row reads (`None`: the
        // NULL row of an outer generator), and its position.
        let mut rows: Vec<u32> = Vec::new();
        let mut taken: Vec<Option<u32>> = Vec::new();
        let mut positions: Vec<Option<i32>> = Vec::new();
        let mut row = pending.row;
        let mut done = pending.done;
        while row < elements.ranges.len() && rows.len() < cur.batch_size {
            let row32 =
                u32::try_from(row).map_err(|_| internal("a batch over 2^32 rows".to_owned()))?;
            let (start, end) = elements.ranges[row].unwrap_or((0, 0));
            if end > start {
                let room = cur.batch_size - rows.len();
                let n = (end - start - done).min(room);
                for pos in done..done + n {
                    rows.push(row32);
                    taken
                        .push(Some(u32::try_from(start + pos).map_err(|_| {
                            internal("an element index over 2^32".to_owned())
                        })?));
                    positions.push(Some(
                        i32::try_from(pos)
                            .map_err(|_| internal("a position over 2^31".to_owned()))?,
                    ));
                }
                done += n;
                if start + done == end {
                    row += 1;
                    done = 0;
                }
            } else {
                if self.outer {
                    rows.push(row32);
                    taken.push(None);
                    positions.push(None);
                }
                row += 1;
                done = 0;
            }
        }
        pending.row = row;
        pending.done = done;
        let more = row < pending.elements.ranges.len();
        let elements = &pending.elements;
        if rows.is_empty() {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let arrow = |e: arrow_schema::ArrowError| internal(e.to_string());
        let indices = UInt32Array::from(rows);
        // A relation without columns (`FROM explode(...)`) has rows only.
        let kept: Vec<usize> = (0..input.data().num_columns())
            .filter(|i| Some(*i) != self.skip)
            .collect();
        let mut columns: Vec<ArrayRef> = if kept.is_empty() {
            Vec::new()
        } else {
            let carried = input.data().project(&kept).map_err(arrow)?;
            take_record_batch(&carried, &indices)
                .map_err(arrow)?
                .columns()
                .to_vec()
        };
        if matches!(
            self.kind,
            GeneratorKind::PosExplode | GeneratorKind::VariantExplode
        ) {
            columns.push(Arc::new(Int32Array::from(positions)));
        }
        let element_indices = UInt32Array::from(taken);
        // A NULL struct of `inline`'s array gives NULL in every field.
        let struct_nulls: Option<BooleanArray> = elements.struct_nulls.as_ref().map(|nulls| {
            element_indices
                .iter()
                .map(|i| Some(i.is_some_and(|i| nulls.is_null(i as usize))))
                .collect()
        });
        for source in &elements.sources {
            let column = take(source.as_ref(), &element_indices, None).map_err(arrow)?;
            columns.push(match &struct_nulls {
                Some(mask) => nullif(&column, mask).map_err(arrow)?,
                None => column,
            });
        }
        let data = RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(arrow)?;
        let weights = match input.weights() {
            Weights::Const(w) => Weights::Const(*w),
            Weights::Column(c) => Weights::Column(
                take(c, &indices, None)
                    .map_err(arrow)?
                    .as_primitive_opt::<arrow_array::types::Int64Type>()
                    .ok_or_else(|| internal("weights that are not BIGINT".to_owned()))?
                    .clone(),
            ),
        };
        let out = Batch::with_weights(data, weights)?.with_split(input.split());
        if more {
            // A full batch with rows of this input left: same input again.
            cur.pending = Some(pending);
            Ok(OperatorOutput::HaveMoreOutput(out))
        } else {
            Ok(OperatorOutput::NeedMoreInput(Some(out)))
        }
    }
}
