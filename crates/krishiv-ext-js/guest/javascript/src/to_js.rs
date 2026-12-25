// SPDX-License-Identifier: Apache-2.0
//! Arrow values as JavaScript values. The table is in `docs/guides/javascript-udfs.md`.

use arrow_array::{
    Array,
    cast::AsArray,
    types::{
        Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
        Int64Type, TimestampMicrosecondType,
    },
};
use arrow_schema::{DataType, TimeUnit};
use rquickjs::{
    Array as JsArray, BigInt, Ctx, Error, IntoJs, Object, Result, TypedArray, Value,
    function::Constructor, object::Property,
};

/// Milliseconds of a day.
pub(crate) const DAY_MS: f64 = 86_400_000.0;

/// The value at `row`; a SQL NULL is JavaScript's `null`.
pub(crate) fn value<'js>(cx: &Ctx<'js>, array: &dyn Array, row: usize) -> Result<Value<'js>> {
    if array.is_null(row) {
        return Ok(Value::new_null(cx.clone()));
    }
    match array.data_type() {
        DataType::Null => Ok(Value::new_null(cx.clone())),
        DataType::Boolean => array.as_boolean().value(row).into_js(cx),
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into_js(cx),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into_js(cx),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into_js(cx),
        DataType::Int64 => {
            BigInt::from_i64(cx.clone(), array.as_primitive::<Int64Type>().value(row))?.into_js(cx)
        }
        DataType::Float32 => f64::from(array.as_primitive::<Float32Type>().value(row)).into_js(cx),
        DataType::Float64 => array.as_primitive::<Float64Type>().value(row).into_js(cx),
        DataType::Decimal128(..) => array
            .as_primitive::<Decimal128Type>()
            .value_as_string(row)
            .into_js(cx),
        DataType::Utf8 => array.as_string::<i32>().value(row).into_js(cx),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row).into_js(cx),
        DataType::Utf8View => array.as_string_view().value(row).into_js(cx),
        DataType::Binary => bytes(cx, array.as_binary::<i32>().value(row)),
        DataType::LargeBinary => bytes(cx, array.as_binary::<i64>().value(row)),
        DataType::BinaryView => bytes(cx, array.as_binary_view().value(row)),
        DataType::Date32 => {
            (f64::from(array.as_primitive::<Date32Type>().value(row)) * DAY_MS).into_js(cx)
        }
        // Microseconds beyond a millisecond stay as the fraction; `new Date(x)` drops them.
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            (array.as_primitive::<TimestampMicrosecondType>().value(row) as f64 / 1000.0)
                .into_js(cx)
        }
        DataType::List(_) => list(cx, &array.as_list::<i32>().value(row)),
        DataType::LargeList(_) => list(cx, &array.as_list::<i64>().value(row)),
        DataType::Struct(fields) => {
            let object = Object::new(cx.clone())?;
            for (field, column) in fields.iter().zip(array.as_struct().columns()) {
                // Defined, not set: setting `__proto__` would change the prototype instead of adding a field.
                let field_value = Property::from(value(cx, column, row)?)
                    .writable()
                    .enumerable()
                    .configurable();
                object.prop(field.name(), field_value)?;
            }
            object.into_js(cx)
        }
        DataType::Map(..) => {
            let entries = array.as_map().value(row);
            let map: Constructor<'js> = cx.globals().get("Map")?;
            let pairs = JsArray::new(cx.clone())?;
            for i in 0..entries.len() {
                let pair = JsArray::new(cx.clone())?;
                pair.set(0, value(cx, entries.column(0), i)?)?;
                pair.set(1, value(cx, entries.column(1), i)?)?;
                pairs.set(i, pair)?;
            }
            map.construct((pairs,))
        }
        _ => Err(Error::new_into_js_message(
            "Arrow",
            "value",
            format!("type {}", array.data_type()),
        )),
    }
}

fn bytes<'js>(cx: &Ctx<'js>, v: &[u8]) -> Result<Value<'js>> {
    TypedArray::<u8>::new_copy(cx.clone(), v)?.into_js(cx)
}

fn list<'js>(cx: &Ctx<'js>, items: &dyn Array) -> Result<Value<'js>> {
    let out = JsArray::new(cx.clone())?;
    for i in 0..items.len() {
        out.set(i, value(cx, items, i)?)?;
    }
    out.into_js(cx)
}
