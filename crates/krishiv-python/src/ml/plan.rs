// SPDX-License-Identifier: Apache-2.0
//! `MlLoaderPlan`: makes, stores and describes a loader plan (ADR 0081).

use std::fmt::Write as _;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::loader::{
    DEFAULT_SPREAD, EpochEnd, EpochOrder, LoaderPlan, LoaderUnit, MAX_ROW_LOSS, MemoryBound,
    OrderSettings, RankShape, UnitSize, WindowCap, default_lanes, default_window_units,
    expected_spread, plan_hash, read_hashes, row_loss,
};
use krishiv_plan::Plan;
use krishiv_session::{LoaderFrame, Session};
use krishiv_types::{DataType, StructField, StructType};
use pyo3::prelude::*;

use super::relation::{decode, drops_rows, encode, table_of};
use super::tensor::{check_columns, invalid};
use crate::dataframe::PyDataFrame;
use crate::errors::{block_on, to_py};
use crate::session::PySession;

type Result<T> = std::result::Result<T, KrishivError>;

/// Batches read ahead of the training step when the user names no number.
pub(crate) const DEFAULT_PREFETCH: u32 = 2;

/// The order arguments of `loader_plan`; `None` where the user gave none.
struct Asked {
    global_batch_size: Option<u64>,
    lanes: Option<u32>,
    window_units: Option<u32>,
    seed: Option<u64>,
    shuffle: Option<bool>,
    epoch_end: Option<EpochEnd>,
}

impl Asked {
    /// The first order argument given, for the refusal next to `like`.
    fn first_given(&self) -> Option<&'static str> {
        [
            ("global_batch_size", self.global_batch_size.is_some()),
            ("lanes", self.lanes.is_some()),
            ("window_units", self.window_units.is_some()),
            ("seed", self.seed.is_some()),
            ("shuffle", self.shuffle.is_some()),
            ("epoch_end", self.epoch_end.is_some()),
        ]
        .into_iter()
        .find_map(|(name, given)| given.then_some(name))
    }
}

/// A loader plan and its decoded query.
#[pyclass(name = "MlLoaderPlan", module = "krishiv._native", frozen)]
#[derive(Debug)]
pub(crate) struct PyMlLoaderPlan {
    pub(crate) plan: LoaderPlan,
    pub(crate) query: Plan,
}

#[pymethods]
impl PyMlLoaderPlan {
    /// Plans `df`; returns the plan and the warnings to show.
    #[staticmethod]
    #[pyo3(signature = (session, df, *, global_batch_size, lanes, window_units, seed, shuffle,
        epoch_end, ranks, keep_arrow, like, local_world_size))]
    #[expect(
        clippy::too_many_arguments,
        clippy::needless_pass_by_value,
        reason = "the keyword arguments of a Python function"
    )]
    fn create(
        py: Python<'_>,
        session: &Bound<'_, PySession>,
        df: &Bound<'_, PyDataFrame>,
        global_batch_size: Option<u64>,
        lanes: Option<u32>,
        window_units: Option<u32>,
        seed: Option<u64>,
        shuffle: Option<bool>,
        epoch_end: Option<&str>,
        ranks: u32,
        keep_arrow: Vec<String>,
        like: Option<Bound<'_, Self>>,
        local_world_size: Option<u32>,
    ) -> PyResult<(Self, Vec<String>)> {
        let epoch_end = epoch_end
            .map(epoch_end_of)
            .transpose()
            .map_err(|e| to_py(py, &e))?;
        let asked = Asked {
            global_batch_size,
            lanes,
            window_units,
            seed,
            shuffle,
            epoch_end,
        };
        let like = like.as_ref().map(pyo3::Bound::get);
        block_on(
            py,
            create(
                session.get().session(),
                &df.get().inner,
                asked,
                ranks,
                keep_arrow,
                like,
                local_world_size,
            ),
        )
    }

    /// Reads a plan file's bytes.
    #[staticmethod]
    fn from_bytes(py: Python<'_>, bytes: &[u8]) -> PyResult<Self> {
        let read = || {
            let plan = LoaderPlan::from_bytes(bytes)?;
            let query = decode(&plan.query)?;
            Ok(Self { plan, query })
        };
        read().map_err(|e: KrishivError| to_py(py, &e))
    }

    /// The plan file's bytes.
    fn to_bytes(&self) -> Vec<u8> {
        self.plan.to_bytes()
    }

    /// The plan in words: order, loss, and the memory each rank count needs.
    fn describe(&self, py: Python<'_>) -> PyResult<String> {
        describe(&self.plan).map_err(|e| to_py(py, &e))
    }

    #[getter]
    fn plan_hash(&self) -> &str {
        &self.plan.plan_hash
    }

    #[getter]
    fn global_batch_size(&self) -> u64 {
        self.plan.order.global_batch
    }

    #[getter]
    fn lanes(&self) -> u32 {
        self.plan.order.lanes
    }

    #[getter]
    fn window_units(&self) -> u32 {
        self.plan.order.window_units
    }

    #[getter]
    fn seed(&self) -> u64 {
        self.plan.order.seed
    }

    #[getter]
    fn shuffle(&self) -> bool {
        self.plan.order.shuffle
    }

    #[getter]
    fn keep_arrow(&self) -> Vec<String> {
        self.plan.keep_arrow.clone()
    }
}

fn epoch_end_of(name: &str) -> Result<EpochEnd> {
    match name {
        "drop" => Ok(EpochEnd::Drop),
        "pad" => Ok(EpochEnd::Pad),
        other => Err(invalid(
            "epoch_end",
            format!("`{other}` is neither \"drop\" nor \"pad\""),
        )),
    }
}

/// Rows per unit, as the order takes them.
pub(crate) fn unit_rows(units: &[LoaderUnit]) -> Vec<u64> {
    units.iter().map(|u| u.size.rows).collect()
}

fn unit_sizes(units: &[LoaderUnit]) -> Vec<UnitSize> {
    units.iter().map(|u| u.size).collect()
}

/// `n` parts of the machine's threads, at least one.
pub(crate) fn threads_of(parallelism: usize, n: u32) -> u32 {
    (u32::try_from(parallelism).unwrap_or(u32::MAX) / n.max(1)).max(1)
}

async fn create(
    session: &Session,
    df: &krishiv_session::DataFrame,
    asked: Asked,
    ranks: u32,
    keep_arrow: Vec<String>,
    like: Option<&PyMlLoaderPlan>,
    local_world_size: Option<u32>,
) -> Result<(PyMlLoaderPlan, Vec<String>)> {
    if ranks == 0 {
        return Err(invalid("ranks", "it must be at least 1".to_owned()));
    }
    if let (Some(_), Some(name)) = (like, asked.first_given()) {
        return Err(invalid(
            name,
            "`like` takes every order setting from the old plan; leave one of the two out"
                .to_owned(),
        ));
    }
    let mut warnings = Vec::new();
    // What is stored is what is planned: the frame comes from the stored form.
    let stored = encode(df.plan())?;
    let frame = session.from_plan(&stored.plan).loader_frame().await?;
    check_columns(frame.schema(), &keep_arrow)?;
    let parallelism = frame.executor().parallelism();
    let units = frame
        .units(drops_rows(stored.plan.root())?, parallelism.max(1))
        .await?;
    let shape = RankShape {
        ranks,
        decode_threads: threads_of(parallelism, local_world_size.unwrap_or(ranks)),
        prefetch_batches: DEFAULT_PREFETCH,
    };
    let rows = unit_rows(&units);
    let order = match like {
        Some(old) => old.plan.order,
        None => new_order(
            &asked,
            &units,
            &rows,
            &frame,
            shape,
            local_world_size,
            &mut warnings,
        )?,
    };
    order.check()?;
    if like.is_none() && asked.lanes.is_some() && order.epoch_end == EpochEnd::Drop {
        warn_loss(row_loss(&rows, &order)?, order.lanes, &mut warnings);
    }
    if EpochOrder::new(&rows, &order, 0)?.steps() == 0 {
        return Err(invalid(
            "global_batch_size",
            format!(
                "an epoch has no step: {} rows in {} lanes do not fill one batch of {}",
                rows.iter().sum::<u64>(),
                order.lanes,
                order.global_batch
            ),
        ));
    }
    // Refuses a rank count that does not divide the lanes.
    MemoryBound::new(&unit_sizes(&units), &order, &shape)?;

    let table = table_of(stored.plan.root())?;
    let schema = schema_json(&frame);
    let encoding = stored.plan.canonical_encoding();
    let read_hash = read_hashes(frame.analyzed(), &table, &schema)
        .into_iter()
        .next()
        .ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "a loader query has no read hash".to_owned(),
            })
        })?;
    let mut plan = LoaderPlan {
        table,
        table_version: None,
        plan_hash: plan_hash(&units, &order, frame.settings(), &encoding),
        units: units.into(),
        query: stored.bytes,
        schema,
        keep_arrow,
        order,
        settings: frame.settings().clone(),
        read_hash,
    };
    if let Some(old) = like {
        let differs = plan.take_hash(&old.plan, &old.query.canonical_encoding(), &encoding);
        if !differs.is_empty() {
            warnings.push(format!(
                "the new loader plan has a new plan hash, so a state saved under the old plan \
                 cannot be loaded: {} changed",
                differs.join(" and ")
            ));
        }
    }
    let query = stored.plan;
    Ok((PyMlLoaderPlan { plan, query }, warnings))
}

fn new_order(
    asked: &Asked,
    units: &[LoaderUnit],
    rows: &[u64],
    frame: &LoaderFrame,
    shape: RankShape,
    local_world_size: Option<u32>,
    warnings: &mut Vec<String>,
) -> Result<OrderSettings> {
    let global_batch = asked.global_batch_size.ok_or_else(|| {
        invalid(
            "global_batch_size",
            "give the rows of one step over all ranks, or `like=` an older plan".to_owned(),
        )
    })?;
    let seed = asked.seed.unwrap_or(0);
    let shuffle = asked.shuffle.unwrap_or(true);
    let lanes = if let Some(lanes) = asked.lanes {
        lanes
    } else {
        let choice = default_lanes(rows, global_batch, shape.ranks, seed, shuffle)?;
        // Padding repeats rows instead of leaving any out.
        if choice.loses_too_much() && asked.epoch_end.unwrap_or_default() == EpochEnd::Drop {
            warn_loss(choice.row_loss, choice.lanes, warnings);
        }
        choice.lanes
    };
    let mut order = OrderSettings {
        global_batch,
        lanes,
        window_units: 1,
        seed,
        shuffle,
        epoch_end: asked.epoch_end.unwrap_or_default(),
    };
    order.check()?;
    if let Some(window) = asked.window_units {
        order.window_units = window;
    } else if shuffle {
        let (limit, by_user) = frame.memory_limit();
        // The default limit is the whole machine's: the ranks on it share it.
        let limit = limit.map(|l| {
            if by_user {
                l
            } else {
                l / u64::from(local_world_size.unwrap_or(shape.ranks).max(1))
            }
        });
        let cap = MemoryBound::window_cap(
            &unit_sizes(units),
            &order,
            &shape,
            limit.unwrap_or(u64::MAX),
        )?;
        let count = u64::try_from(units.len()).unwrap_or(u64::MAX);
        let choice = default_window_units(count, global_batch, lanes, Some(cap));
        if let Some((wanted, cap)) = choice.capped {
            let cause = match cap {
                WindowCap::Memory => "a quarter of the memory limit",
                WindowCap::FirstBatch => "the bytes read before the first batch",
            };
            warnings.push(format!(
                "the shuffle window is {} row groups per lane, held down by {cause}: the expected \
                 spread is {:.2}, above {DEFAULT_SPREAD}; window_units={wanted} would reach it",
                choice.window_units, choice.spread
            ));
        }
        order.window_units = choice.window_units;
    }
    Ok(order)
}

fn warn_loss(loss: f64, lanes: u32, warnings: &mut Vec<String>) {
    if loss >= MAX_ROW_LOSS {
        warnings.push(format!(
            "with {lanes} lanes an epoch leaves out {:.1} % of the rows on average; fewer lanes, \
             smaller row groups or epoch_end=\"pad\" lose fewer",
            loss * 100.0
        ));
    }
}

/// The output schema in Spark's JSON form.
fn schema_json(frame: &LoaderFrame) -> String {
    let fields = frame
        .analyzed()
        .output
        .iter()
        .map(|c| StructField::new(c.name.as_str(), c.data_type.clone(), c.nullable))
        .collect::<Vec<_>>();
    DataType::Struct(StructType::new(fields)).json()
}

fn describe(plan: &LoaderPlan) -> Result<String> {
    const GB: f64 = 1e9;
    #[expect(clippy::cast_precision_loss, reason = "printed with two decimals")]
    let gb = |bytes: u64| bytes as f64 / GB;
    let order = &plan.order;
    let rows = unit_rows(&plan.units);
    let sizes = unit_sizes(&plan.units);
    let epoch = EpochOrder::new(&rows, order, 0)?;
    let count = u64::try_from(rows.len()).unwrap_or(u64::MAX);
    let parallelism = std::thread::available_parallelism().map_or(1, usize::from);
    let mut out = String::new();
    // Writing to a String cannot fail.
    let _ = writeln!(out, "Loader plan {}", plan.plan_hash);
    let _ = writeln!(
        out,
        "  table: {} ({} row groups, {} rows)",
        plan.table,
        rows.len(),
        rows.iter().sum::<u64>()
    );
    let _ = writeln!(
        out,
        "  order: global_batch_size={} lanes={} window_units={} seed={} shuffle={}",
        order.global_batch, order.lanes, order.window_units, order.seed, order.shuffle
    );
    let _ = writeln!(
        out,
        "  epoch 0: {} steps, {} rows left out, {} rows repeated",
        epoch.steps(),
        epoch.dropped_rows(),
        epoch.repeated_rows()
    );
    if order.shuffle {
        let spread = expected_spread(count, order.global_batch, order.lanes, order.window_units);
        let _ = writeln!(out, "  expected spread of a batch: {spread:.2}");
    }
    let _ = writeln!(
        out,
        "  per rank, all ranks on this machine, {DEFAULT_PREFETCH} batches read ahead:"
    );
    for ranks in (1..=order.lanes).filter(|n| order.lanes.is_multiple_of(*n)) {
        let shape = RankShape {
            ranks,
            decode_threads: threads_of(parallelism, ranks),
            prefetch_batches: DEFAULT_PREFETCH,
        };
        let bound = MemoryBound::new(&sizes, order, &shape)?;
        let _ = writeln!(
            out,
            "    {ranks} ranks: at most {:.2} GB of memory ({:.2} GB of it read ahead), {:.2} GB \
             read before the first batch",
            gb(bound.total()),
            gb(bound.prefetch),
            gb(bound.first_batch)
        );
    }
    Ok(out)
}

/// The frame of a stored plan, opened as the current user and checked against
/// what the plan was made for.
pub(crate) async fn open_frame(session: &Session, plan: &PyMlLoaderPlan) -> Result<LoaderFrame> {
    let frame = session.from_plan(&plan.query).loader_frame().await?;
    let schema = schema_json(&frame);
    let now = read_hashes(frame.analyzed(), &plan.plan.table, &schema);
    plan.plan.check_current(&now, frame.settings())?;
    check_columns(frame.schema(), &plan.plan.keep_arrow)?;
    Ok(frame)
}

/// The sizes a memory bound takes.
pub(crate) fn sizes(units: &Arc<[LoaderUnit]>) -> Vec<UnitSize> {
    unit_sizes(units)
}
