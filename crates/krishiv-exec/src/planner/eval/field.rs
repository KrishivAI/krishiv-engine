// SPDX-License-Identifier: Apache-2.0
//! Struct field access: the analyzer-resolved field (`GetStructField`) of a
//! struct value, over the kernels' [`krishiv_kernels::r#struct::get_field`].

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType as ArrowType, Field};

use super::{PhysExpr, Value};
use crate::error::Result;
use crate::planner::build::internal;

/// Whether `field` holds the Spark type `declared` maps to. A scan's nested fields keep their
/// metadata (Parquet and Iceberg field ids), which a plan's types do not have.
fn holds(field: &Field, declared: &ArrowType) -> bool {
    field.data_type() == declared
        || krishiv_types::DataType::from_arrow_field(field).is_ok_and(|t| {
            t.to_arrow_field(field.name().as_str(), field.is_nullable())
                .data_type()
                == declared
        })
}

/// The field `ordinal` of `base` (of Arrow struct type).
#[derive(Debug)]
struct GetField {
    base: Arc<dyn PhysExpr>,
    ordinal: usize,
    data_type: ArrowType,
    nullable: bool,
}

impl PhysExpr for GetField {
    fn data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        self.nullable
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        Ok(match self.base.eval(batch, partition)? {
            Value::Array(a) => Value::Array(get(&a, self.ordinal)?),
            Value::Scalar(s) => Value::Scalar(get(&s, self.ordinal)?),
        })
    }
}

/// The field `ordinal` of the struct array `base`.
fn get(base: &arrow_array::ArrayRef, ordinal: usize) -> Result<arrow_array::ArrayRef> {
    krishiv_kernels::r#struct::get_field(base.as_ref(), ordinal)
        .map_err(|e| internal(&e.to_string()))
}

/// Compiles the field `ordinal` (of Arrow type `data_type`) of `base`. A
/// plan is data (it may come from the plan codec), so the ordinal and the
/// declared type are checked against the struct here, never per batch.
pub(super) fn compile(
    base: Arc<dyn PhysExpr>,
    ordinal: usize,
    data_type: &ArrowType,
    nullable: bool,
) -> Result<Arc<dyn PhysExpr>> {
    let ArrowType::Struct(fields) = base.data_type() else {
        return Err(internal(&format!("a struct field of {}", base.data_type())));
    };
    // The type of the values: the struct's own, metadata included.
    let data_type = match fields.get(ordinal) {
        Some(f) if holds(f, data_type) => f.data_type().clone(),
        Some(f) => {
            return Err(internal(&format!(
                "struct field {ordinal} declared as {data_type} is {}",
                f.data_type()
            )));
        }
        None => {
            return Err(internal(&format!(
                "struct field {ordinal} of a struct with {} fields",
                fields.len()
            )));
        }
    };
    Ok(Arc::new(GetField {
        base,
        ordinal,
        data_type,
        nullable,
    }))
}

#[cfg(test)]
mod tests {
    use arrow_schema::Fields;

    use super::*;

    fn base() -> Arc<dyn PhysExpr> {
        let fields: Fields = vec![
            Field::new("a", ArrowType::Int32, true),
            Field::new("b", ArrowType::Utf8, true),
        ]
        .into();
        Arc::new(super::super::Column {
            index: 0,
            data_type: ArrowType::Struct(fields),
            nullable: true,
        })
    }

    /// The field ids a scan's nested fields carry are no other type; the values keep them, so a
    /// field of the field compiles too. Another type under them is still refused.
    #[test]
    fn a_nested_struct_with_field_ids_is_the_declared_type() {
        let plain = |t| ArrowType::Struct(vec![Field::new("x", t, true)].into());
        let id = [("PARQUET:field_id".to_owned(), "3".to_owned())];
        let x = Field::new("x", ArrowType::Int32, true).with_metadata(id);
        let inner = ArrowType::Struct(vec![x].into());
        let base: Arc<dyn PhysExpr> = Arc::new(super::super::Column {
            index: 0,
            data_type: ArrowType::Struct(vec![Field::new("i", inner.clone(), true)].into()),
            nullable: true,
        });
        let i = compile(Arc::clone(&base), 0, &plain(ArrowType::Int32), true).unwrap();
        assert_eq!(i.data_type(), &inner);
        assert!(compile(i, 0, &ArrowType::Int32, true).is_ok());
        assert!(compile(base, 0, &plain(ArrowType::Int64), true).is_err());
    }

    /// A decoded plan's ordinal and declared type are checked when the
    /// expression compiles, not per batch.
    #[test]
    fn compile_checks_the_ordinal_and_the_declared_type() {
        assert!(compile(base(), 1, &ArrowType::Utf8, true).is_ok());
        let err = compile(base(), 2, &ArrowType::Utf8, true)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("struct field 2 of a struct with 2 fields"),
            "{err}"
        );
        let err = compile(base(), 0, &ArrowType::Utf8, true)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("struct field 0 declared as Utf8 is Int32"),
            "{err}"
        );
        let int: Arc<dyn PhysExpr> = Arc::new(super::super::Column {
            index: 0,
            data_type: ArrowType::Int32,
            nullable: true,
        });
        let err = compile(int, 0, &ArrowType::Int32, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("a struct field of Int32"), "{err}");
    }
}
