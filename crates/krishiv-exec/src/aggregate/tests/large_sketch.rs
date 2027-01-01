// SPDX-License-Identifier: Apache-2.0
//! Large count-min sketches in a grouped table, one below and one above the
//! 64 MiB other states are batched at: writing one copies its counters, and the
//! copy is reserved wherever it is made (a finished table read from memory,
//! the merge of the drivers' tables, the disk phase, the partial phase). A
//! limit that holds the counters but not their copy refuses the query; a
//! larger one gives the sketch.

use super::*;

/// The counters of the one row, 8 bytes each: 16 MB and 80 MB.
const WIDTHS: [u32; 2] = [2_000_000, 10_000_000];

/// The bytes of the counters of a sketch of `width`, and of each copy.
fn bytes(width: u32) -> usize {
    8 * width as usize
}

/// Holds the counters, not a copy of them.
fn one(width: u32) -> usize {
    bytes(width) * 3 / 2
}

/// Holds the counters and a compressed write of them (twice the frame and a
/// little over twice its largest buffer: 4.02 sketches), 5.02 in all, but not
/// the copy that is written as well, which makes it 6.02.
fn no_copy(width: u32) -> usize {
    bytes(width) * 11 / 2
}

/// Holds every copy a phase makes at once.
fn enough(width: u32) -> usize {
    7 * bytes(width)
}

/// One row: key 1, value 5.
fn row() -> Vec<ArrayRef> {
    vec![i64s(&[Some(1)]), i64s(&[Some(5)])]
}

fn input() -> (SchemaRef, Vec<Vec<ArrayRef>>) {
    let s = schema(vec![("k", DataType::Int64), ("v", DataType::Int64)]);
    (s, vec![row()])
}

fn sketch_spec(s: &SchemaRef, width: u32) -> AggregateSpec {
    let f = AggregateFunction::CountMinSketch {
        depth: 1,
        width,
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

/// Every width on both table layouts.
fn cases() -> impl Iterator<Item = (u32, bool)> {
    WIDTHS
        .into_iter()
        .flat_map(|w| [false, true].map(|rows| (w, rows)))
}

/// A finished table read from memory: the driver asks for the copy before it
/// builds it.
#[tokio::test]
async fn the_output_of_a_large_sketch_is_reserved() {
    let (s, b) = input();
    for (width, rows_layout) in cases() {
        let run = |limit| {
            let plan = node(scan(&s, b.clone()), sketch_spec(&s, width));
            exec_with(plan, opts(limit), rows_layout)
        };
        refused(run(one(width)).await.map(|_| ()), "output");
        let (out, _) = run(enough(width)).await.unwrap();
        assert!(sketch_len(&out) >= bytes(width));
    }
}

/// Two drivers' sketches of one group, merged in memory: the states the merge
/// builds are reserved first. Both tables and the one grown for the merge are
/// three sketches, the serialized state is the fourth.
#[tokio::test]
async fn the_merge_of_large_sketches_is_reserved() {
    let (s, _) = input();
    let b = vec![row(), row()];
    for (width, rows_layout) in cases() {
        let run = |limit| {
            let sp = sketch_spec(&s, width);
            finalize_batches(sp, &s, &b, 2, limit, Spill::No, rows_layout)
        };
        refused(run(4 * bytes(width)).await, "merge");
        // The state is built once: half a sketch more is enough.
        let out = run(bytes(width) * 9 / 2).await.unwrap();
        assert!(sketch_len(&out) >= bytes(width));
    }
}

/// The write of the group to disk alone: refused where the copy does not fit
/// beside the counters and the write, done where it does.
#[tokio::test]
async fn the_spill_of_a_large_sketch_is_reserved() {
    let (s, b) = input();
    for (width, rows_layout) in cases() {
        for limit in [no_copy(width), enough(width)] {
            let (_dir, scope) = spill_dir();
            let mut sp = sketch_spec(&s, width);
            sp.spill = Some(scope);
            let out = finalize_batches(sp, &s, &b, 1, limit, Spill::Only, rows_layout).await;
            if limit == no_copy(width) {
                refused(out, "spill");
            } else {
                out.unwrap();
            }
        }
    }
}

/// The same group written to disk (with room for it), merged there and written
/// out again: room for the write but not for the copy it writes refuses it,
/// more gives the sketch.
#[tokio::test]
async fn a_large_sketch_goes_through_the_disk_phase() {
    let (s, b) = input();
    for (width, rows_layout) in cases() {
        for spill in [Spill::Leaving(no_copy(width)), Spill::First] {
            let (_dir, scope) = spill_dir();
            let mut sp = sketch_spec(&s, width);
            sp.spill = Some(scope);
            let limit = enough(width);
            let out = finalize_batches(sp, &s, &b, 1, limit, spill, rows_layout).await;
            if matches!(spill, Spill::First) {
                assert!(sketch_len(&out.unwrap()) >= bytes(width));
            } else {
                refused(out, "disk phase");
            }
        }
    }
}

/// The partial phase asks the driver for the copy of the state it emits.
#[tokio::test]
async fn the_partial_state_of_a_large_sketch_is_reserved() {
    let (s, b) = input();
    for (width, rows_layout) in cases() {
        let run = |limit| {
            let mut first = sketch_spec(&s, width);
            first.output = AggregateOutput::Partial;
            let partial = PartialAggregate::new(first, BypassPolicy::default(), Some(7)).unwrap();
            let plan = PartialNode::new(scan(&s, b.clone()), partial);
            exec_with(plan, opts(limit), rows_layout)
        };
        refused(run(one(width)).await.map(|_| ()), "partial state");
        let (out, _) = run(enough(width)).await.unwrap();
        assert!(sketch_len(&out) >= bytes(width));
    }
}
