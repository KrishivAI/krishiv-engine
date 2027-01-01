// SPDX-License-Identifier: Apache-2.0
//! One count-min sketch larger than a batch of partial states may be
//! (64 MiB), in a grouped table: writing it copies its counters, and the copy
//! is reserved wherever it is made (a finished table read from memory, the
//! disk phase, the partial phase). A limit that holds the counters but not
//! their copy refuses the query; a larger one gives the sketch.

use super::*;

/// The counters of the one row: 8 bytes each, 80 MB.
const WIDTH: u32 = 10_000_000;
/// The bytes of the table's counters, and of each copy.
const SKETCH: usize = 8 * WIDTH as usize;
/// Holds the counters, not a copy of them.
const ONE: usize = SKETCH + SKETCH / 2;
/// Holds the counters and a compressed write of them (twice the frame and a
/// little over twice its largest buffer: 4.02 sketches), 5.02 in all, but not
/// the copy that is written as well, which makes it 6.02.
const NO_COPY: usize = 5 * SKETCH + SKETCH / 2;
/// Holds every copy a phase makes at once.
const ENOUGH: usize = 7 * SKETCH;

/// One row: key 1, value 5.
fn input() -> (SchemaRef, Vec<Vec<ArrayRef>>) {
    let s = schema(vec![("k", DataType::Int64), ("v", DataType::Int64)]);
    let rows = vec![vec![i64s(&[Some(1)]), i64s(&[Some(5)])]];
    (s, rows)
}

fn sketch_spec(s: &SchemaRef) -> AggregateSpec {
    let f = AggregateFunction::CountMinSketch {
        depth: 1,
        width: WIDTH,
        seed: 1,
    };
    let sketch = AggregateExpr::new(f, 1, DataType::Int64, "sketch".to_owned());
    spec(s, vec![0], vec![sketch])
}

/// The length of the one sketch in `batches`.
fn sketch_len(batches: &[Batch]) -> usize {
    let lens: Vec<usize> = batches
        .iter()
        .flat_map(|b| {
            let c = b.data().column(1);
            (0..c.len()).map(move |r| match c.data_type() {
                DataType::BinaryView => c.as_binary_view().value(r).len(),
                _ => c.as_binary::<i32>().value(r).len(),
            })
        })
        .collect();
    assert_eq!(lens.len(), 1, "one group");
    lens.into_iter().sum()
}

fn refused<T: std::fmt::Debug>(r: crate::Result<T>, what: &str) {
    match r {
        Ok(_) => panic!("{what}: the copy was not reserved"),
        Err(e) => assert_eq!(
            e.error_class(),
            ErrorClass::UnableToAcquireMemory,
            "{what}: {e}"
        ),
    }
}

fn opts(limit: usize) -> Opts {
    Opts {
        slots: 1,
        limit,
        // Each test runs the layouts itself: their rows are 80 MB of text.
        both_layouts: false,
        ..Opts::default()
    }
}

/// A finished table read from memory: the driver asks for the copy before it
/// builds it.
#[tokio::test]
async fn the_output_of_a_large_sketch_is_reserved() {
    let (s, b) = input();
    for rows_layout in [false, true] {
        let run = |limit| {
            let plan = node(scan(&s, b.clone()), sketch_spec(&s));
            exec_with(plan, opts(limit), rows_layout)
        };
        refused(run(ONE).await.map(|_| ()), "output");
        let (out, _) = run(ENOUGH).await.unwrap();
        assert!(sketch_len(&out) >= SKETCH);
    }
}

/// The same group written to disk, merged there and written out again: a
/// limit with room for the write but not for the copy it writes refuses it, a
/// larger one gives the sketch.
#[tokio::test]
async fn a_large_sketch_goes_through_the_disk_phase() {
    let (s, b) = input();
    for rows_layout in [false, true] {
        for (limit, fits) in [(ONE, false), (NO_COPY, false), (ENOUGH, true)] {
            let (_dir, scope) = spill_dir();
            let mut sp = sketch_spec(&s);
            sp.spill = Some(scope);
            let out = finalize_batches(sp, &s, &b, 1, limit, true, rows_layout).await;
            if fits {
                assert!(sketch_len(&out.unwrap()) >= SKETCH);
            } else {
                refused(out, &format!("disk phase under {limit} bytes"));
            }
        }
    }
}

/// The partial phase asks the driver for the copy of the state it emits.
#[tokio::test]
async fn the_partial_state_of_a_large_sketch_is_reserved() {
    let (s, b) = input();
    for rows_layout in [false, true] {
        let run = |limit| {
            let mut first = sketch_spec(&s);
            first.output = AggregateOutput::Partial;
            let partial = PartialAggregate::new(first, BypassPolicy::default(), Some(7)).unwrap();
            let plan = PartialNode::new(scan(&s, b.clone()), partial);
            exec_with(plan, opts(limit), rows_layout)
        };
        refused(run(ONE).await.map(|_| ()), "partial state");
        let (out, _) = run(ENOUGH).await.unwrap();
        assert!(sketch_len(&out) >= SKETCH);
    }
}
