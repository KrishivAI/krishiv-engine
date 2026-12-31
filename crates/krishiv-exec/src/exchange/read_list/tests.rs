// SPDX-License-Identifier: Apache-2.0
//! The list's own rules and the default reader.

use std::sync::{Arc, Mutex};

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::executor::block_on;
use futures::future::BoxFuture;

use super::super::{ExchangeWriter, MapOutputId};
use super::*;

fn member(map: u32, reduce: Option<Range<u32>>) -> Member {
    Member {
        map,
        stage_attempt: map % 2,
        attempt: 0,
        reduce,
    }
}

fn list(reduce: Range<u32>, slice: Option<Slice>, members: Vec<Member>) -> ReadList {
    ReadList {
        exchange: ExchangeId(7),
        reduce,
        from: vec![ReadSource {
            at: OutputLocation::Worker {
                node: NodeId("a".into()),
                incarnation: 1,
                address: "127.0.0.1:1".to_owned(),
            },
            members,
            slice,
            rows: 0,
        }],
        ordered: true,
    }
}

const SLICE: Slice = Slice {
    from: Cut {
        map: 0,
        sequence: 0,
    },
    to: None,
};

#[test]
fn a_list_no_reader_can_answer_is_refused() {
    let refused = |l: ReadList| l.check().unwrap_err().to_string();
    assert!(refused(list(3..3, None, vec![])).contains("no reduce partition"));
    assert!(refused(list(0..2, Some(SLICE), vec![])).contains("more than one"));
    let own = vec![member(0, Some(1..2))];
    assert!(refused(list(0..1, Some(SLICE), own.clone())).contains("of its own"));
    assert!(refused(list(0..1, None, vec![member(0, Some(2..2))])).contains("a member with no"));
    list(0..1, None, own).check().unwrap();
    list(0..1, Some(SLICE), vec![member(0, None)])
        .check()
        .unwrap();
}

/// Yields one row naming what was asked for, and records the calls.
#[derive(Debug, Default)]
struct Named(Mutex<Vec<(u32, u32, u32)>>);

struct OneRow(Option<i32>);

impl ExchangeReader for OneRow {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        let frame = self.0.take().map_or(ExchangeFrame::End, |v| {
            let schema = Schema::new(vec![Field::new("v", DataType::Int32, false)]);
            let column = Arc::new(Int32Array::from(vec![v]));
            ExchangeFrame::Data(RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap())
        });
        Box::pin(std::future::ready(Ok(frame)))
    }
}

impl Exchange for Named {
    fn writer(&self, _: MapOutputId, _: u32, _: SchemaRef) -> Result<Box<dyn ExchangeWriter>> {
        Err(internal("read only".to_owned()))
    }

    fn reader(
        &self,
        _: ExchangeId,
        stage_attempt: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let mut asked = self.0.lock().map_err(|e| internal(e.to_string()))?;
        asked.push((stage_attempt, map, reduce));
        Ok(Box::new(OneRow(i32::try_from(map * 10 + reduce).ok())))
    }
}

#[test]
fn the_default_reads_the_outputs_in_list_order_with_their_own_ranges() {
    let named = Named::default();
    let l = list(
        4..6,
        None,
        vec![member(1, None), member(2, Some(0..1)), member(3, None)],
    );
    let mut reader = chained(&named, &l).unwrap();
    let mut got = Vec::new();
    while let ExchangeFrame::Data(b) = block_on(reader.next()).unwrap() {
        let column = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        got.push(column.value(0));
    }
    assert_eq!(got, [14, 15, 20, 34, 35]);
    assert!(matches!(
        block_on(reader.next()).unwrap(),
        ExchangeFrame::End
    ));
    // Each member at its own stage attempt.
    let asked = named.0.lock().unwrap().clone();
    assert_eq!(
        asked,
        [(1, 1, 4), (1, 1, 5), (0, 2, 0), (1, 3, 4), (1, 3, 5)]
    );
}

#[test]
fn the_default_refuses_a_slice() {
    let l = list(0..1, Some(SLICE), vec![member(0, None)]);
    let Err(e) = chained(&Named::default(), &l) else {
        panic!("a slice was read whole")
    };
    assert!(e.to_string().contains("slice"), "{e}");
}
