// SPDX-License-Identifier: Apache-2.0
//! A short circuit's operand copies only the columns it reads, and answers as
//! it does over a copy of the whole batch.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array as _, ArrayRef, Int64Array, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::config::Config;
use krishiv_plan::{AttrId, BoundColumn, Expr, ExprNode, Literal, ResolvedExpr};
use krishiv_types::DataType;

use super::{operand, selected_rows};
use crate::error::Result;
use crate::planner::eval::{EvalEnv, Input, PhysExpr, Value, compile, eval_where};

fn col(id: u64) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        BoundColumn {
            id: AttrId(id),
            name: format!("c{id}"),
            data_type: DataType::Long,
            nullable: true,
        },
    ))))
}

fn batch() -> (SchemaRef, RecordBatch) {
    let schema: SchemaRef = Arc::new(Schema::new(
        (1..=3)
            .map(|i| Field::new(format!("c{i}"), ArrowType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<ArrayRef> = (1..=3)
        .map(|c| Arc::new(Int64Array::from_iter_values((0..6).map(|r| c * 10 + r))) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    (schema, batch)
}

fn values(batch: &RecordBatch, column: usize) -> Vec<i64> {
    batch
        .column(column)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec()
}

#[test]
fn only_the_columns_read_are_filtered() {
    let (schema, batch) = batch();
    let mut config = Config::new();
    config.set("spark.sql.ansi.enabled", "true").unwrap();
    let env = EvalEnv::new(&config, Arc::from("test"));
    let layout = [AttrId(1), AttrId(2), AttrId(3)];
    let input = Input {
        layout: &layout,
        schema: &schema,
        env: &env,
        subqueries: &[],
    };
    let e = col(2);
    let second = operand(&e, input, compile(&e, input).unwrap());
    assert_eq!(second.columns_read(), Some(&[false, true, false][..]));

    let mask: BooleanBuffer = [false, true, false, true, true, false]
        .into_iter()
        .collect();
    let chosen = selected_rows(&batch, &mask, second.columns_read()).unwrap();
    assert_eq!(chosen.num_rows(), 3);
    assert_eq!(values(&chosen, 1), [21, 23, 24]);
    // The others are not copied: the input's own first rows, in place.
    assert_eq!(values(&chosen, 0), [10, 11, 12]);
    assert_eq!(values(&chosen, 2), [30, 31, 32]);

    // Two columns read, and none.
    let two = selected_rows(&batch, &mask, Some(&[true, false, true])).unwrap();
    assert_eq!(values(&two, 0), [11, 13, 14]);
    assert_eq!(values(&two, 2), [31, 33, 34]);
    let none = selected_rows(&batch, &mask, Some(&[false; 3])).unwrap();
    assert_eq!(none.num_rows(), 3);
    assert_eq!(values(&none, 0), [10, 11, 12]);

    let whole = selected_rows(&batch, &mask, None).unwrap();
    assert_eq!(values(&whole, 0), [11, 13, 14]);
}

#[test]
fn an_operand_reading_every_column_is_not_wrapped() {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("c1", ArrowType::Int64, true)]));
    let env = EvalEnv::new(&Config::new(), Arc::from("test"));
    let layout = [AttrId(1)];
    let input = Input {
        layout: &layout,
        schema: &schema,
        env: &env,
        subqueries: &[],
    };
    let e = col(1);
    assert!(
        operand(&e, input, compile(&e, input).unwrap())
            .columns_read()
            .is_none()
    );
}

#[test]
fn a_constant_operand_is_not_wrapped() {
    let (schema, _) = batch();
    let env = EvalEnv::new(&Config::new(), Arc::from("test"));
    let layout = [AttrId(1), AttrId(2), AttrId(3)];
    let input = Input {
        layout: &layout,
        schema: &schema,
        env: &env,
        subqueries: &[],
    };
    let e = Expr::new(ExprNode::Literal(Literal::Long(1)));
    assert!(
        operand(&e, input, compile(&e, input).unwrap())
            .columns_read()
            .is_none()
    );
}

/// Reads the first column only, and keeps the batch it was run over.
#[derive(Debug, Default)]
struct Spy(std::sync::Mutex<Option<RecordBatch>>);

impl PhysExpr for Spy {
    fn data_type(&self) -> &ArrowType {
        &ArrowType::Int64
    }

    fn nullable(&self) -> bool {
        true
    }

    fn eval(&self, batch: &RecordBatch, _partition: u32) -> Result<Value> {
        if let Ok(mut seen) = self.0.lock() {
            *seen = Some(batch.clone());
        }
        Ok(Value::Array(Arc::clone(batch.column(0))))
    }

    fn columns_read(&self) -> Option<&[bool]> {
        Some(&[true, false, false])
    }
}

#[test]
fn eval_where_leaves_the_unread_columns_uncopied() {
    let (_, batch) = batch();
    let mask = BooleanBuffer::from(vec![false, true, false, true, false, false]);
    let spy = Spy::default();
    eval_where(&spy, &batch, &mask, 0).unwrap();
    let seen = spy.0.into_inner().unwrap().unwrap();
    assert_eq!(values(&seen, 0), [11, 13]);
    for unread in 1..3 {
        assert_eq!(
            seen.column(unread).to_data().buffers()[0].as_ptr(),
            batch.column(unread).to_data().buffers()[0].as_ptr(),
            "column {unread}"
        );
    }
}
