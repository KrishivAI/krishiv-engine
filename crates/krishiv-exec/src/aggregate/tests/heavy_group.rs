// SPDX-License-Identifier: Apache-2.0
//! One group far larger than the others (the skewed `collect_list` of
//! R-SESSION1): it spills in rows of a frame each, whatever it holds, and the
//! result is the in-memory one.

use arrow_array::cast::AsArray;

use super::disk::disk_by_hand;
use super::*;
use AggregateFunction::{
    AnyValue, CollectList, CollectSet, Count, First, Last, ListAgg, Max, MaxBy, Mode, ModeMax,
    ModeMin,
};

/// `n` rows: every other one of key 0, the rest over `keys` keys; `x` a
/// 30-byte string (NULL every 7th), `y` an integer (NULL every 5th), `f` a
/// float.
fn skewed(n: i64, keys: i64) -> (SchemaRef, Vec<Vec<ArrayRef>>) {
    let s = schema(vec![
        ("k", DataType::Int64),
        ("x", DataType::Utf8View),
        ("y", DataType::Int64),
        ("f", DataType::Float64),
    ]);
    let batches = (0..n)
        .step_by(1000)
        .map(|start| {
            let r = start..(start + 1000).min(n);
            let k: Vec<_> = r
                .clone()
                .map(|i| Some(if i % 2 == 0 { 0 } else { 1 + i % keys }))
                .collect();
            let x = StringViewArray::from_iter(
                r.clone()
                    .map(|i| (i % 7 != 0).then(|| format!("value-{i:08}-padding-to-grow"))),
            );
            let y: Vec<_> = r.clone().map(|i| (i % 5 != 0).then_some(i)).collect();
            let f = r
                .map(|i| Some(f64::from(i32::try_from(i % 1000).unwrap())))
                .collect();
            vec![i64s(&k), Arc::new(x) as ArrayRef, i64s(&y), f64s(f)]
        })
        .collect();
    (s, batches)
}

/// The rows of `batches` by their first column.
fn by_key(batches: &[Batch]) -> RecordBatch {
    let data: Vec<&RecordBatch> = batches.iter().map(Batch::data).collect();
    let all = arrow_select::concat::concat_batches(&data[0].schema(), data).unwrap();
    let keys = all
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>();
    let mut order: Vec<u32> = (0..u32::try_from(all.num_rows()).unwrap()).collect();
    order.sort_by_key(|&i| keys.value(i as usize));
    arrow_select::take::take_record_batch(&all, &arrow_array::UInt32Array::from(order)).unwrap()
}

/// Under a pool a few times the heavy group, every spill writes (no write
/// asks for scratch by the group's size) and both layouts give the rows of an
/// unlimited in-memory run: the collected order, and the state of every
/// aggregate beside the collected ones, which a cut row must not change. (The
/// final merge holds the heavy group whole, so a case has at most one state of
/// its strings beside one of its numbers.)
#[tokio::test]
async fn a_heavy_group_spills_in_frames() {
    let (s, b) = skewed(40_000, 5_000);
    // The input as one batch: no driver can take it in another order.
    let columns = (0..s.fields().len()).map(|c| {
        let parts: Vec<&dyn Array> = b.iter().map(|b| b[c].as_ref()).collect();
        arrow_select::concat::concat(&parts).unwrap()
    });
    let whole = vec![columns.collect::<Vec<_>>()];
    let pick = |f: AggregateFunction| agg(f, 1, &s);
    let mut max_by = agg(MaxBy, 2, &s);
    max_by.args = vec![2, 3];
    max_by.arg_type =
        DataType::Struct(vec![Arc::clone(&s.fields()[2]), Arc::clone(&s.fields()[3])].into());
    // `listagg(x, ';')`, and the same ordered by `y DESC, f`.
    let mut joined = pick(ListAgg {
        delimiter: b";".to_vec(),
        orders: Vec::new(),
    });
    joined.arg_type = DataType::Struct(vec![Arc::clone(&s.fields()[1])].into());
    let mut ordered = pick(ListAgg {
        delimiter: b";".to_vec(),
        orders: vec![(true, false), (false, true)],
    });
    ordered.args = vec![1, 2, 3];
    ordered.arg_type = DataType::Struct(
        [1, 2, 3]
            .map(|i| Arc::clone(&s.fields()[i]))
            .to_vec()
            .into(),
    );
    let cases: Vec<(&str, Vec<AggregateExpr>)> = vec![
        ("list", vec![pick(CollectList)]),
        (
            "list, set and numbers",
            vec![
                AggregateExpr::count_star("c"),
                pick(CollectList),
                agg(Sum, 2, &s),
                agg(Avg, 3, &s),
                agg(CollectSet, 2, &s),
                agg(Count, 2, &s),
            ],
        ),
        ("ordered strings", vec![ordered]),
        ("distinct strings", vec![agg(Count, 2, &s), pick(ModeMax)]),
        (
            "strings in input order",
            vec![agg(ModeMin, 2, &s), agg(Sum, 2, &s), joined],
        ),
        (
            "picks",
            vec![
                pick(First {
                    ignore_nulls: false,
                }),
                pick(Last {
                    ignore_nulls: false,
                }),
                pick(First { ignore_nulls: true }),
                pick(AnyValue { ignore_nulls: true }),
                pick(CollectList),
                pick(Min),
                agg(Max, 3, &s),
                max_by,
                agg(Mode, 3, &s),
            ],
        ),
    ];
    for (name, aggs) in cases {
        let plan = node(scan(&s, whole.clone()), spec(&s, vec![0], aggs.clone()));
        let expected = by_key(&exec(plan, Opts::default()).await.unwrap().0);
        assert_eq!(expected.num_rows(), 2_501, "{name}");
        for layout in [false, true] {
            let (_m, scope) = spill_dir();
            let mut sp = spec(&s, vec![0], aggs.clone());
            sp.spill = Some(scope);
            let agg = HashAggregate::new(sp).unwrap();
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
            let got = disk_by_hand(&agg, &s, &b, executor, 6 << 20, layout).await;
            assert!(agg.metrics().spill_runs > 0, "{name}, layout {layout}");
            // Not `assert_eq`: the heavy row is a megabyte of text.
            let got = by_key(&got.batches);
            assert_eq!(got.num_rows(), expected.num_rows(), "{name}, {layout}");
            for (i, field) in got.schema().fields().iter().enumerate() {
                let same = got.column(i) == expected.column(i);
                assert!(same, "{name}, layout {layout}: column {}", field.name());
            }
        }
    }
}
