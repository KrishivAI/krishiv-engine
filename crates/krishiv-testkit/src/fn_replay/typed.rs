// SPDX-License-Identifier: Apache-2.0
//! Typed cells of the function matrix: one exact text form for a recorded JSON cell ([`recorded`]) and for the
//! same cell of a Krishiv column ([`cell`]), so that a float with other bits, a decimal of another scale or an
//! instant of another microsecond differs even where both print alike.
//!
//! All NaNs are one value, and the time zone label of an instant is left out: the recorder's client chose it.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type, TimestampMicrosecondType, TimestampNanosecondType,
};
use arrow_array::{Array, BinaryArray};
use arrow_schema::{DataType, TimeUnit};
use serde_json::Value;

const NULL: &str = "null";

/// Whether cells of this Spark type can be compared. The recorder kept a day-time interval only as Python's
/// text, and a variant as its encoded bytes, which are not Spark's answer; the text cells cover both.
pub(super) fn comparable(data_type: &str) -> bool {
    !data_type.contains("interval") && !data_type.contains("variant")
}

/// The text form of a recorded cell (manifest `typed_cell_format`). A form this does not know is given as its
/// JSON, which equals no Krishiv cell.
pub(super) fn recorded(cell: &Value) -> String {
    match cell {
        Value::Null => NULL.to_owned(),
        Value::String(s) => format!("{s:?}"),
        Value::Array(items) => list(items.iter().map(recorded)),
        Value::Object(o) => {
            let int = |key: &str| o.get(key).and_then(Value::as_i64);
            let text = |key: &str| o.get(key).and_then(Value::as_str);
            let pairs = |key: &str| o.get(key).and_then(Value::as_array);
            if let Some(bits) = text("f64").and_then(|h| u64::from_str_radix(h, 16).ok()) {
                double(f64::from_bits(bits))
            } else if let Some(bits) = text("f32").and_then(|h| u32::from_str_radix(h, 16).ok()) {
                float(f32::from_bits(bits))
            } else if let (Some(unscaled), Some(scale)) = (text("unscaled"), int("scale")) {
                format!("{unscaled}e-{scale}")
            } else if let Some(days) = int("days") {
                format!("days {days}")
            } else if let Some(hex) = text("hex") {
                format!("x{hex}")
            } else if let Some(hex) = text("utf8_hex") {
                format!("utf8 x{hex}")
            } else if let Some(entries) = pairs("map") {
                map(entries.iter().map(|e| (recorded(&e[0]), recorded(&e[1]))))
            } else if let Some(fields) = pairs("struct") {
                structure(
                    fields
                        .iter()
                        .map(|f| (f[0].as_str().unwrap_or_default(), recorded(&f[1]))),
                )
            } else if let Some((key, v)) = ["ts_us", "ntz_us", "ts_ns", "ntz_ns"]
                .into_iter()
                .find_map(|k| Some((k, int(k)?)))
            {
                format!("{key} {v}")
            } else {
                cell.to_string()
            }
        }
        Value::Bool(_) | Value::Number(_) => cell.to_string(),
    }
}

/// The text form of cell `i` of a Krishiv column. An Arrow type that no recorded cell has is given by its name.
pub(super) fn cell(a: &dyn Array, i: usize) -> String {
    if let Some(d) = a.as_any_dictionary_opt() {
        return if d.is_null(i) {
            NULL.to_owned()
        } else {
            cell(d.values().as_ref(), d.normalized_keys()[i])
        };
    }
    // A `NullArray` has no null buffer, so `is_null` is false for it.
    if a.is_null(i) || a.data_type() == &DataType::Null {
        return NULL.to_owned();
    }
    match a.data_type() {
        DataType::Boolean => a.as_boolean().value(i).to_string(),
        DataType::Int8 => a.as_primitive::<Int8Type>().value(i).to_string(),
        DataType::Int16 => a.as_primitive::<Int16Type>().value(i).to_string(),
        DataType::Int32 => a.as_primitive::<Int32Type>().value(i).to_string(),
        DataType::Int64 => a.as_primitive::<Int64Type>().value(i).to_string(),
        DataType::Float32 => float(a.as_primitive::<Float32Type>().value(i)),
        DataType::Float64 => double(a.as_primitive::<Float64Type>().value(i)),
        DataType::Decimal64(_, scale) => {
            format!("{}e-{scale}", a.as_primitive::<Decimal64Type>().value(i))
        }
        DataType::Decimal128(_, scale) => {
            format!("{}e-{scale}", a.as_primitive::<Decimal128Type>().value(i))
        }
        DataType::Date32 => format!("days {}", a.as_primitive::<Date32Type>().value(i)),
        DataType::Timestamp(unit, zone) => {
            let key = if zone.is_some() { "ts" } else { "ntz" };
            match unit {
                TimeUnit::Microsecond => {
                    let v = a.as_primitive::<TimestampMicrosecondType>().value(i);
                    format!("{key}_us {v}")
                }
                TimeUnit::Nanosecond => {
                    let v = a.as_primitive::<TimestampNanosecondType>().value(i);
                    format!("{key}_ns {v}")
                }
                TimeUnit::Second | TimeUnit::Millisecond => a.data_type().to_string(),
            }
        }
        // Read as bytes: Spark's strings need not be valid UTF-8.
        DataType::Utf8View => string(a.as_string_view().clone().to_binary_view().value(i)),
        DataType::Utf8 => string(BinaryArray::from(a.as_string::<i32>().clone()).value(i)),
        DataType::BinaryView => format!("x{}", hex(a.as_binary_view().value(i))),
        DataType::Binary => format!("x{}", hex(a.as_binary::<i32>().value(i))),
        DataType::List(_) => {
            let items = a.as_list::<i32>().value(i);
            list((0..items.len()).map(|j| cell(items.as_ref(), j)))
        }
        DataType::Map(_, _) => {
            let entries = a.as_map().value(i);
            let (keys, values) = (entries.column(0), entries.column(1));
            map((0..entries.len()).map(|j| (cell(keys.as_ref(), j), cell(values.as_ref(), j))))
        }
        DataType::Struct(fields) => structure(
            fields
                .iter()
                .zip(a.as_struct().columns())
                .map(|(f, c)| (f.name().as_str(), cell(c.as_ref(), i))),
        ),
        other => other.to_string(),
    }
}

fn double(v: f64) -> String {
    if v.is_nan() {
        "f64 NaN".to_owned()
    } else {
        format!("f64 {:016x}", v.to_bits())
    }
}

fn float(v: f32) -> String {
    if v.is_nan() {
        "f32 NaN".to_owned()
    } else {
        format!("f32 {:08x}", v.to_bits())
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

fn string(bytes: &[u8]) -> String {
    std::str::from_utf8(bytes)
        .map_or_else(|_| format!("utf8 x{}", hex(bytes)), |s| format!("{s:?}"))
}

fn list(items: impl Iterator<Item = String>) -> String {
    format!("[{}]", items.collect::<Vec<_>>().join(", "))
}

fn map(entries: impl Iterator<Item = (String, String)>) -> String {
    let entries: Vec<String> = entries.map(|(k, v)| format!("{k}: {v}")).collect();
    format!("{{{}}}", entries.join(", "))
}

fn structure<'a>(fields: impl Iterator<Item = (&'a str, String)>) -> String {
    let fields: Vec<String> = fields.map(|(name, v)| format!("{name:?}={v}")).collect();
    format!("({})", fields.join(", "))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, Decimal64Array, DictionaryArray, Float32Array, Float64Array, Int32Array,
        ListArray, MapArray, NullArray, StringViewArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{Field, Fields};
    use serde_json::json;

    use super::*;

    type R = Result<(), Box<dyn std::error::Error>>;

    /// Cell 0 of `column` reads as the recorded `want`.
    fn agrees(column: &dyn Array, want: &Value) {
        assert_eq!(cell(column, 0), recorded(want));
    }

    #[test]
    fn scalars_read_as_recorded() -> R {
        agrees(&Int32Array::from(vec![7]), &json!(7));
        agrees(&Int32Array::from(vec![None]), &Value::Null);
        agrees(&NullArray::new(1), &Value::Null);
        agrees(
            &Float64Array::from(vec![0.5]),
            &json!({"f64": "3fe0000000000000", "repr": "0.5"}),
        );
        agrees(
            &Float32Array::from(vec![1.5]),
            &json!({"f32": "3fc00000", "repr": "np.float32(1.5)"}),
        );
        agrees(
            &Decimal64Array::from(vec![1_000_001]).with_precision_and_scale(10, 6)?,
            &json!({"unscaled": "1000001", "scale": 6}),
        );
        let ts = TimestampMicrosecondArray::from(vec![5]);
        agrees(&ts, &json!({"ntz_us": 5}));
        agrees(
            &ts.with_timezone("Europe/Berlin"),
            &json!({"ts_us": 5, "tz": "UTC"}),
        );
        agrees(&StringViewArray::from(vec!["a\"b"]), &json!("a\"b"));
        agrees(
            &BinaryArray::from(vec![&[0xffu8][..]]),
            &json!({"hex": "FF"}),
        );
        assert_eq!(
            string(&[0xc3, 0x28]),
            recorded(&json!({"utf8_hex": "C328"}))
        );
        Ok(())
    }

    #[test]
    fn nan_is_one_value_and_zero_keeps_its_sign() {
        let nan = json!({"f64": "fff8000000000001", "repr": "nan"});
        agrees(&Float64Array::from(vec![f64::NAN]), &nan);
        let zero = json!({"f64": "0000000000000000", "repr": "0.0"});
        assert_ne!(cell(&Float64Array::from(vec![-0.0]), 0), recorded(&zero));
    }

    #[test]
    fn nested_cells_read_as_recorded() -> R {
        let ints = || -> ArrayRef { Arc::new(Int32Array::from(vec![Some(1), None])) };
        let item = Arc::new(Field::new("item", DataType::Int32, true));
        let list = ListArray::try_new(item, OffsetBuffer::from_lengths([2]), ints(), None)?;
        agrees(&list, &json!([1, null]));
        let fields = Fields::from(vec![
            Field::new("key", DataType::Utf8View, false),
            Field::new("value", DataType::Int32, true),
        ]);
        let keys: ArrayRef = Arc::new(StringViewArray::from(vec!["a", "b"]));
        let entries = StructArray::try_new(fields.clone(), vec![keys, ints()], None)?;
        agrees(&entries, &json!({"struct": [["key", "a"], ["value", 1]]}));
        let map = MapArray::try_new(
            Arc::new(Field::new("entries", DataType::Struct(fields), false)),
            OffsetBuffer::from_lengths([2]),
            entries,
            None,
            false,
        )?;
        agrees(&map, &json!({"map": [["a", 1], ["b", null]]}));
        let dictionary: DictionaryArray<Int32Type> = vec!["x", "y"].into_iter().collect();
        assert_eq!(cell(&dictionary, 1), recorded(&json!("y")));
        Ok(())
    }

    #[test]
    fn intervals_and_variants_are_left_to_the_text_cells() {
        assert!(comparable("array<decimal(10,2)>"));
        assert!(!comparable("interval day to second"));
        assert!(!comparable("struct<v:variant>"));
    }
}
