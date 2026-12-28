// SPDX-License-Identifier: Apache-2.0
//! The vector top-k pushdown (ADR 0047): with a table that serves it, a
//! nearest-neighbour query returns bit for bit what the exact plan returns,
//! and each case the design refuses reads every row.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, ListArray, RecordBatch, StringViewArray,
};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::{
    DefaultPlanner, MemoryTable, MemoryTables, PhysicalPlanner, PlanningContext, TableProvider,
};
use krishiv_exec::{
    FilterPushdown, PushedFilter, RankOrder, ScanPushdown, ScanPushdowns, Source, VectorMetric,
    VectorTopK, VectorTopKSupport,
};
use krishiv_kernels::SparkVersion;
use krishiv_kernels::vector::{cosine_similarity, inner_product, l2_distance};
use krishiv_plan::analyzer::testing::context;
use krishiv_plan::analyzer::{MemoryCatalog, ResolutionConf, TableColumn};
use krishiv_types::batch::Batch;
use krishiv_types::{ArrayType, DataType};
use krishiv_udf_sdk::UdfLibrary;
use proptest::prelude::*;

use super::{Env, Runnable, run};

/// How the reference table answers a vector top-k.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Not at all.
    Plain,
    /// The smallest superset the contract allows.
    Superset,
    /// Every second row of that superset.
    Approximate,
    /// As `Superset`, but a filter stays above the scan.
    InexactFilter,
}

/// A table that finds its candidates by comparing every row.
#[derive(Debug, Clone)]
struct Reference {
    batch: RecordBatch,
    mode: Mode,
    /// The length its schema gives every vector, as a fixed-size list.
    fixed: Option<i32>,
}

impl TableProvider for Reference {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(self.clone()))
    }
}

fn memory(batch: RecordBatch) -> MemoryTable {
    MemoryTable::new(batch.schema(), vec![Batch::new(batch)])
}

impl ScanPushdown for Reference {
    fn table_schema(&self) -> SchemaRef {
        let schema = self.batch.schema();
        let Some(len) = self.fixed else {
            return schema;
        };
        let fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                ArrowType::List(e) if f.name() == "v" => {
                    let fixed = ArrowType::FixedSizeList(Arc::clone(e), len);
                    f.as_ref().clone().with_data_type(fixed)
                }
                _ => f.as_ref().clone(),
            })
            .collect();
        Arc::new(Schema::new(fields))
    }

    fn filter_pushdown(&self, _: &PushedFilter) -> FilterPushdown {
        match self.mode {
            Mode::InexactFilter => FilterPushdown::Inexact,
            _ => FilterPushdown::Exact,
        }
    }

    fn vector_top_k(&self, _: &VectorTopK, _: &[PushedFilter]) -> VectorTopKSupport {
        let max_candidates = self.batch.num_rows() as u64;
        match self.mode {
            Mode::Plain => VectorTopKSupport::Unsupported,
            Mode::Superset | Mode::InexactFilter => VectorTopKSupport::Superset { max_candidates },
            Mode::Approximate => VectorTopKSupport::Approximate {
                max_candidates,
                method: "every second".to_owned(),
            },
        }
    }

    fn build(&self, mut pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        let Some(request) = pushdowns.vector_top_k.take() else {
            return memory(self.batch.clone()).scan()?.build(pushdowns);
        };
        let mut rows = self.batch.clone();
        for f in std::mem::take(&mut pushdowns.filters) {
            let keep = f.predicate.evaluate(&rows)?;
            rows = arrow_select::filter::filter_record_batch(&rows, &keep).unwrap();
        }
        let mut keep = candidates(&rows, &request);
        if self.mode == Mode::Approximate {
            for (seen, k) in keep.iter_mut().filter(|k| **k).enumerate() {
                *k = seen % 2 == 0;
            }
        }
        let rows =
            arrow_select::filter::filter_record_batch(&rows, &BooleanArray::from(keep)).unwrap();
        memory(rows).scan()?.build(pushdowns)
    }
}

/// Which rows a superset must hold: rows ranked no worse than the `k`-th,
/// and rows whose vector has another length.
fn candidates(rows: &RecordBatch, request: &VectorTopK) -> Vec<bool> {
    let vectors = rows
        .column_by_name(&request.column.0.join("."))
        .unwrap()
        .as_list::<i32>();
    // The rank of a row, smallest first: (0, _) before every distance.
    let mut mismatch = vec![false; rows.num_rows()];
    let ranks: Vec<(u8, f32)> = (0..rows.num_rows())
        .map(|r| {
            let none = (if request.nulls_first { 0 } else { 2 }, 0.0);
            if vectors.is_null(r) {
                return none;
            }
            let v = vectors.value(r);
            let v = v.as_primitive::<Float32Type>();
            if v.len() != request.query.len() {
                mismatch[r] = true;
                return none;
            }
            if v.null_count() > 0 {
                return none;
            }
            let d = match request.metric {
                VectorMetric::L2 => Some(l2_distance(v.values(), &request.query)),
                VectorMetric::InnerProduct => Some(inner_product(v.values(), &request.query)),
                VectorMetric::Cosine => cosine_similarity(v.values(), &request.query),
                other => panic!("no reference for {other:?}"),
            };
            d.map_or(none, |d| (1, d))
        })
        .collect();
    let better = |a: &(u8, f32), b: &(u8, f32)| {
        // Spark: NaN is greater than every number and equal to itself, and
        // -0.0 equals 0.0.
        let value = match (a.1.is_nan(), b.1.is_nan()) {
            (false, false) => a.1.partial_cmp(&b.1).unwrap(),
            (x, y) => x.cmp(&y),
        };
        let value = match request.order {
            RankOrder::Smallest => value,
            RankOrder::Greatest => value.reverse(),
        };
        a.0.cmp(&b.0).then(value)
    };
    let mut sorted = ranks.clone();
    sorted.sort_by(better);
    let last = usize::try_from(request.k)
        .unwrap()
        .checked_sub(1)
        .and_then(|k| sorted.get(k));
    ranks
        .iter()
        .zip(mismatch)
        .map(|(r, wrong)| wrong || last.is_none_or(|last| better(r, last).is_le()))
        .collect()
}

type Vector = Option<Vec<Option<f32>>>;

/// `vt(id INT, g INT, s STRING, v ARRAY<FLOAT>, w ARRAY<DOUBLE>)`.
fn batch(vectors: &[Vector]) -> RecordBatch {
    let n = i32::try_from(vectors.len()).unwrap();
    let list = |element: DataType| DataType::Array(Arc::new(ArrayType::new(element, true)));
    let types = [
        DataType::Integer,
        DataType::Integer,
        DataType::String,
        list(DataType::Float),
        list(DataType::Double),
    ];
    let fields: Vec<Field> = ["id", "g", "s", "v", "w"]
        .iter()
        .zip(&types)
        .map(|(name, t)| t.to_arrow_field(*name, true))
        .collect();
    let (_, offsets, floats, nulls) =
        ListArray::from_iter_primitive::<Float32Type, _, _>(vectors.iter().cloned()).into_parts();
    let doubles = floats
        .as_primitive::<Float32Type>()
        .unary::<_, Float64Type>(f64::from);
    let vectors = |field: &Field, values: ArrayRef| -> ArrayRef {
        let ArrowType::List(element) = field.data_type() else {
            panic!("{field}");
        };
        Arc::new(ListArray::new(
            Arc::clone(element),
            offsets.clone(),
            values,
            nulls.clone(),
        ))
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from_iter_values(0..n)),
        Arc::new(Int32Array::from_iter_values((0..n).map(|i| i % 3))),
        Arc::new(StringViewArray::from_iter_values(
            (0..n).map(|i| format!("s{i}")),
        )),
        vectors(&fields[3], floats),
        vectors(&fields[4], Arc::new(doubles)),
    ];
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// The recipe of the Spark goldens: 200 vectors of 4 with NULL vectors, a
/// NaN, a zero vector, a NULL element and an infinity.
fn golden_like() -> Vec<Vector> {
    (0..200_i16)
        .map(|i| {
            let mut v: Vec<Option<f32>> = (0..4_i16)
                .map(|j| Some(f32::from((i * 37 + j * 11) % 101) / 10.0 - 5.0))
                .collect();
            match i {
                _ if i % 97 == 5 => return None,
                13 => v[3] = Some(f32::NAN),
                29 => v = vec![Some(0.0); 4],
                41 => v[2] = None,
                57 => v[0] = Some(f32::INFINITY),
                _ => {}
            }
            Some(v)
        })
        .collect()
}

fn env_of(vectors: &[Vector], mode: Mode) -> Env {
    env_with(vectors, mode, None)
}

fn env_with(vectors: &[Vector], mode: Mode, fixed: Option<i32>) -> Env {
    let batch = batch(vectors);
    let columns = batch
        .schema()
        .fields()
        .iter()
        .map(|f| TableColumn {
            name: f.name().clone(),
            data_type: DataType::from_arrow_field(f).unwrap(),
            nullable: true,
            char_varchar: None,
        })
        .collect();
    let catalog = MemoryCatalog::new("spark_catalog").with_table(&["default"], "vt", columns, None);
    let tables = MemoryTables::new().with_table(
        &["spark_catalog", "default", "vt"],
        Arc::new(Reference { batch, mode, fixed }),
    );
    Env {
        ctx: context(catalog, ResolutionConf::default()),
        tables: Arc::new(tables),
    }
}

/// The plan in the 4.2 profile, whose distances the kernels compute. It is optimized as a session does it: only
/// that folds `array(...)` in a vector call to the constant a request carries.
fn plan(env: &Env, sql: &str) -> Runnable {
    let config = Config::new();
    let plan = krishiv_optimizer::optimize_with_udfs(
        &env.analyze(sql),
        &krishiv_optimizer::NoStatistics,
        &UdfLibrary::new(),
        &config,
    )
    .unwrap();
    let cx = PlanningContext::new(Arc::clone(&env.tables) as _, Arc::new(config))
        .with_spark_version(SparkVersion::V4_2);
    env.runnable(
        DefaultPlanner
            .plan(&plan, &cx)
            .unwrap_or_else(|e| panic!("{sql}: {e}")),
    )
}

/// `(id, distance bits)` of each row, in order.
fn rows(plan: &Runnable) -> Result<Vec<(i32, Option<u32>)>, KrishivError> {
    let mut out = Vec::new();
    for b in run(plan)? {
        let ids = b.column(0).as_primitive::<Int32Type>();
        let d = b.column(1).as_primitive::<Float32Type>();
        for r in 0..b.num_rows() {
            out.push((ids.value(r), d.is_valid(r).then(|| d.value(r).to_bits())));
        }
    }
    Ok(out)
}

fn pushed(plan: &Runnable) -> bool {
    plan.to_string().contains("vector top-k")
}

const Q: &str =
    "array(CAST(0.5 AS FLOAT), CAST(-1 AS FLOAT), CAST(2 AS FLOAT), CAST(1.5 AS FLOAT))";

fn l2(rest: &str) -> String {
    format!("SELECT id, vector_l2_distance(v, {Q}) AS d FROM vt {rest}")
}

/// Asserts `sql` is served by the index and returns the exact plan's rows.
fn same(vectors: &[Vector], sql: &str) {
    let (served, plain) = (
        plan(&env_of(vectors, Mode::Superset), sql),
        plan(&env_of(vectors, Mode::Plain), sql),
    );
    assert!(pushed(&served), "{sql}\n{served}");
    assert!(!pushed(&plain), "{sql}\n{plain}");
    assert_eq!(rows(&served).unwrap(), rows(&plain).unwrap(), "{sql}");
}

/// Asserts `sql` reads every row of a table that could serve it.
fn refused(sql: &str) {
    let plan = plan(&env_of(&golden_like(), Mode::Superset), sql);
    assert!(!pushed(&plan), "{sql}\n{plan}");
}

#[test]
fn a_served_query_returns_the_exact_rows() {
    let data = golden_like();
    for f in [
        "vector_l2_distance",
        "vector_cosine_similarity",
        "vector_inner_product",
    ] {
        for order in ["ASC", "DESC", "ASC NULLS LAST", "DESC NULLS FIRST"] {
            for limit in ["LIMIT 1", "LIMIT 10", "LIMIT 7 OFFSET 5", "LIMIT 500"] {
                for filter in ["", "WHERE g = 1", "WHERE g = 1 AND id > 100"] {
                    same(
                        &data,
                        &format!(
                            "SELECT id, {f}(v, {Q}) AS d FROM vt {filter} ORDER BY d {order}, id {limit}"
                        ),
                    );
                }
            }
        }
    }
}

#[test]
fn the_query_may_be_written_in_other_ways() {
    let data = golden_like();
    for sql in [
        // The arguments swapped, the distance only in ORDER BY, a subquery
        // that renames the column.
        format!("SELECT id, vector_l2_distance({Q}, v) AS d FROM vt ORDER BY d, id LIMIT 5"),
        format!(
            "SELECT id, CAST(id AS FLOAT) AS f FROM vt ORDER BY vector_l2_distance(v, {Q}), id LIMIT 5"
        ),
        format!(
            "SELECT id, vector_l2_distance(e, {Q}) AS d FROM (SELECT id, v AS e FROM vt) x \
             ORDER BY d, id LIMIT 5"
        ),
    ] {
        same(&data, &sql);
    }
}

#[test]
fn explain_names_the_request() {
    let plan = plan(
        &env_of(&golden_like(), Mode::Superset),
        &l2("ORDER BY d LIMIT 10"),
    );
    assert!(
        plan.to_string()
            .contains("[vector top-k: l2(v, q) k=10, superset ≤ 200 rows]"),
        "{plan}"
    );
}

#[test]
fn queries_an_index_cannot_answer_read_every_row() {
    refused(&l2("LIMIT 5"));
    refused(&l2("ORDER BY id, d LIMIT 5"));
    refused(&l2("ORDER BY d"));
    refused(&l2("ORDER BY d LIMIT 65537"));
    refused(&l2("ORDER BY d + 1 LIMIT 5"));
    // The optimizer does not move an OFFSET below a projection, so a key that
    // is not selected leaves a full sort and no top-k to offer.
    refused(&l2("ORDER BY d, g LIMIT 5 OFFSET 2"));
    // The rows a raising filter or key would have failed on must be read.
    refused(&l2("WHERE 10 / g > 1 ORDER BY d LIMIT 5"));
    refused(&l2("ORDER BY d, 10 / g LIMIT 5"));
    // Not a constant, or not a usable one.
    refused("SELECT id, vector_l2_distance(v, v) AS d FROM vt ORDER BY d LIMIT 5");
    refused(
        "SELECT id, vector_l2_distance(v, array(CAST(id AS FLOAT), CAST(1 AS FLOAT), \
         CAST(1 AS FLOAT), CAST(1 AS FLOAT))) AS d FROM vt WHERE id < 0 ORDER BY d LIMIT 5",
    );
    refused(
        "SELECT id, vector_l2_distance(v, CAST(NULL AS ARRAY<FLOAT>)) AS d FROM vt \
         ORDER BY d LIMIT 5",
    );
    // Not a column of the table.
    refused(&format!(
        "SELECT id, vector_l2_distance(CAST(w AS ARRAY<FLOAT>), {Q}) AS d FROM vt \
         ORDER BY d LIMIT 5"
    ));
    // Rows dropped or added between the scan and the top-k.
    refused(&format!(
        "SELECT id, vector_l2_distance(v, {Q}) AS d FROM (SELECT * FROM vt LIMIT 50) x \
         ORDER BY d LIMIT 5"
    ));
    refused(&format!(
        "SELECT a.id, vector_l2_distance(a.v, {Q}) AS d FROM vt a JOIN vt b ON a.id = b.g \
         ORDER BY d LIMIT 5"
    ));
    refused(&l2("WHERE rand() < 0.5 ORDER BY d LIMIT 5"));
}

#[test]
fn a_filter_left_above_the_scan_refuses_the_pushdown() {
    let env = env_of(&golden_like(), Mode::InexactFilter);
    assert!(!pushed(&plan(&env, &l2("WHERE g = 1 ORDER BY d LIMIT 5"))));
    assert!(pushed(&plan(&env, &l2("ORDER BY d LIMIT 5"))));
}

#[test]
fn a_vector_of_another_length_still_fails_the_query() {
    let mut data = golden_like();
    // Far from the query: only the contract brings it back.
    data[150] = Some(vec![Some(1e6); 3]);
    for mode in [Mode::Superset, Mode::Plain] {
        let plan = plan(&env_of(&data, mode), &l2("ORDER BY d LIMIT 3"));
        let e = rows(&plan).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "VECTOR_DIMENSION_MISMATCH",
            "{mode:?}"
        );
    }
}

#[test]
fn a_table_of_another_fixed_length_is_not_asked() {
    let sql = l2("ORDER BY d LIMIT 3");
    for (len, served) in [(4, true), (3, false)] {
        let env = env_with(&[], Mode::Superset, Some(len));
        assert_eq!(pushed(&plan(&env, &sql)), served, "{len}");
    }
}

#[test]
fn an_empty_table_gives_no_rows() {
    same(&[], &l2("ORDER BY d LIMIT 3"));
}

#[test]
fn approximate_rows_need_the_hint() {
    let env = env_of(&golden_like(), Mode::Approximate);
    let sql = l2("ORDER BY d, id LIMIT 10");
    let exact = plan(&env, &sql);
    assert!(!pushed(&exact), "{exact}");
    assert_eq!(exact.warnings().len(), 0);

    let hinted = plan(
        &env,
        &sql.replacen("SELECT", "SELECT /*+ APPROX_NEAREST(vt, 0.9) */", 1),
    );
    assert!(
        hinted
            .to_string()
            .contains("approximate (every second) ≤ 200 rows"),
        "{hinted}"
    );
    assert!(
        hinted
            .warnings()
            .iter()
            .any(|w| w.starts_with("APPROX_NEAREST: ") && w.contains("(every second)")),
        "{:?}",
        hinted.warnings()
    );

    // The exact rows of the oracle, on distinct distances: the four nearest
    // are ids 1, 4, 2 and 5; in row order the source keeps every second one
    // of them (1 and 4), and the engine ranks what it got.
    let vectors: Vec<Vector> = [5.0, 1.0, 3.0, 6.0, 2.0, 4.0]
        .iter()
        .map(|off: &f32| Some(vec![Some(0.5 + off), Some(-1.0), Some(2.0), Some(1.5)]))
        .collect();
    let env = env_of(&vectors, Mode::Approximate);
    let sql = l2("ORDER BY d, id LIMIT 4");
    let at = |id: i32, d: f32| (id, Some(d.to_bits()));
    assert_eq!(
        rows(&plan(&env, &sql)).unwrap(),
        [at(1, 1.0), at(4, 2.0), at(2, 3.0), at(5, 4.0)]
    );
    let sql = sql.replacen("SELECT", "SELECT /*+ APPROX_NEAREST(vt, 0.9) */", 1);
    assert_eq!(rows(&plan(&env, &sql)).unwrap(), [at(1, 1.0), at(4, 2.0)]);
}

#[test]
fn a_hint_no_index_can_use_warns() {
    let sql = l2("ORDER BY d LIMIT 10").replacen("SELECT", "SELECT /*+ APPROX_NEAREST(vt) */", 1);
    let plan = plan(&env_of(&golden_like(), Mode::Plain), &sql);
    let warnings: Vec<String> = plan.warnings().iter().map(ToString::to_string).collect();
    assert!(
        warnings
            .iter()
            .any(|w| w.starts_with("APPROX_NEAREST has no effect: ")),
        "{warnings:?}"
    );
}

#[test]
fn a_source_that_stops_serving_fails_the_query() {
    let served = plan(
        &env_of(&golden_like(), Mode::Superset),
        &l2("ORDER BY d LIMIT 5"),
    );
    // An approximate index may not take the place of the promised superset.
    for mode in [Mode::Plain, Mode::Approximate] {
        let other = Runnable::new(served.clone(), env_of(&golden_like(), mode).tables as _);
        let e = rows(&other).unwrap_err();
        assert_eq!(e.error_class().name(), "INTERNAL_ERROR", "{mode:?}");
    }
}

/// Vectors of 2 over few values, so distances tie often.
fn small() -> impl Strategy<Value = Vec<Vector>> {
    let element = prop_oneof![
        8 => (-2_i8..=2).prop_map(|x| Some(f32::from(x))),
        1 => Just(None),
        1 => Just(Some(f32::NAN)),
        1 => Just(Some(f32::INFINITY)),
        1 => Just(Some(-0.0)),
    ];
    let vector = prop_oneof![
        9 => prop::collection::vec(element, 2).prop_map(Some),
        1 => Just(None),
    ];
    prop::collection::vec(vector, 0..40)
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

    #[test]
    fn ties_nulls_and_nans_match_the_exact_plan(
        data in small(),
        q in prop::array::uniform2(-2_i8..=2),
        f in prop::sample::select(vec![
            "vector_l2_distance", "vector_cosine_similarity", "vector_inner_product",
        ]),
        order in prop::sample::select(vec![
            "ASC", "DESC", "ASC NULLS LAST", "DESC NULLS FIRST",
        ]),
        later in prop::sample::select(vec!["id", "id DESC", "g, id DESC"]),
        filter in prop::sample::select(vec!["", "WHERE g <> 1"]),
        k in 1_u32..12,
        offset in 0_u32..4,
    ) {
        same(&data, &format!(
            "SELECT id, {f}(v, array(CAST({} AS FLOAT), CAST({} AS FLOAT))) AS d, g \
             FROM vt {filter} ORDER BY d {order}, {later} LIMIT {k} OFFSET {offset}",
            q[0], q[1],
        ));
    }
}

/// Whether `sql` marks a scan, and the warnings its analysis gives.
fn hinted(sql: &str) -> (bool, Vec<String>) {
    let env = env_of(&golden_like(), Mode::Approximate);
    let warnings = env.analyzed(sql).warnings;
    (pushed(&plan(&env, sql)), warnings)
}

#[test]
fn the_hint_names_its_relations() {
    let sql = |hint: &str, from: &str| {
        format!(
            "SELECT /*+ {hint} */ id, vector_l2_distance(v, {Q}) AS d FROM {from} ORDER BY d LIMIT 3"
        )
    };
    for (hint, from) in [
        ("APPROX_NEAREST(vt)", "vt"),
        ("approx_nearest(VT)", "vt"),
        ("APPROX_NEAREST", "vt"),
        ("APPROX_NEAREST(0.95)", "vt"),
        ("APPROX_NEAREST(x)", "vt AS x"),
        ("APPROX_NEAREST(vt, 1)", "vt"),
    ] {
        let sql = sql(hint, from);
        assert_eq!(hinted(&sql), (true, Vec::new()), "{sql}");
    }
    // An alias hides the table's name, as for a join hint.
    for (hint, from, name) in [
        ("APPROX_NEAREST(vt)", "vt AS x", "vt"),
        ("APPROX_NEAREST(other)", "vt", "other"),
    ] {
        let sql = sql(hint, from);
        let (pushed, warnings) = hinted(&sql);
        assert!(!pushed, "{sql}");
        assert_eq!(warnings.len(), 1, "{sql}: {warnings:?}");
        assert!(
            warnings[0].starts_with(&format!("Count not find relation '{name}'")),
            "{warnings:?}"
        );
    }
}

#[test]
fn a_recall_outside_its_range_warns() {
    for recall in ["0", "0.0", "1.5"] {
        let sql = l2("ORDER BY d LIMIT 3").replacen(
            "SELECT",
            &format!("SELECT /*+ APPROX_NEAREST(vt, {recall}) */"),
            1,
        );
        let (pushed, warnings) = hinted(&sql);
        assert!(!pushed, "{sql}");
        assert_eq!(warnings.len(), 1, "{sql}: {warnings:?}");
        assert!(warnings[0].contains("the recall must be"), "{warnings:?}");
    }
}

#[test]
fn a_hint_on_a_with_reference_warns() {
    let (pushed, warnings) = hinted(&format!(
        "WITH c AS (SELECT * FROM vt) SELECT /*+ APPROX_NEAREST(c) */ id, \
         vector_l2_distance(v, {Q}) AS d FROM c ORDER BY d LIMIT 3"
    ));
    assert!(!pushed);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("no effect on 'c'"), "{warnings:?}");
}
