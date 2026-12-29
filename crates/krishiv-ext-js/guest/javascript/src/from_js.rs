// SPDX-License-Identifier: Apache-2.0
//! JavaScript results as Arrow arrays. Values are never converted silently: a string is not a number, and a number that
//! the type cannot hold is an error.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, MapArray, StringArray, StructArray,
    TimestampMicrosecondArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use rquickjs::{
    Array as JsArray, Ctx, Function, Object, TypedArray, Value, function::This, object::Property,
};

use crate::to_js::DAY_MS;

/// Why a result is refused: a text, or a JavaScript exception (a getter that throws) for `function::describe`.
pub(crate) enum Failure {
    Text(String),
    Js(rquickjs::Error),
}

impl From<String> for Failure {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<ArrowError> for Failure {
    fn from(e: ArrowError) -> Self {
        Self::Text(e.to_string())
    }
}

impl From<rquickjs::Error> for Failure {
    fn from(e: rquickjs::Error) -> Self {
        Self::Js(e)
    }
}

type Result<T> = std::result::Result<T, Failure>;

/// 2^53 - 1: past it a number no longer holds every integer.
const MAX_SAFE: f64 = 9_007_199_254_740_991.0;

/// A copy of one row's result that no later call can change: a function may return the same array, object,
/// `Map`, `Uint8Array` or `Date` for every row. A map becomes a list of `[key, value]` arrays, a date its time.
/// A value of the wrong kind is kept, and `array` refuses it.
pub(crate) fn snapshot<'js>(cx: &Ctx<'js>, v: Value<'js>, to: &DataType) -> Result<Value<'js>> {
    if is_null(&v) {
        return Ok(v);
    }
    Ok(match to {
        DataType::Binary => TypedArray::<u8>::new(cx.clone(), bytes(&v, to)?)?.into_value(),
        DataType::Date32 | DataType::Timestamp(..) => {
            Value::new_float(cx.clone(), millis(cx, &v, to)?)
        }
        DataType::List(field) => {
            let Some(from) = v.as_array() else {
                return Ok(v);
            };
            let copy = JsArray::new(cx.clone())?;
            for i in 0..from.len() {
                copy.set(i, snapshot(cx, from.get(i)?, field.data_type())?)?;
            }
            copy.into_value()
        }
        DataType::Struct(fields) => {
            let from = object(&v, to)?;
            let copy = Object::new(cx.clone())?;
            for field in fields {
                let item = snapshot(cx, member(cx, &from, field.name())?, field.data_type())?;
                // Defined, not assigned: a field may be called `__proto__`.
                copy.prop(field.name().as_str(), Property::from(item).enumerable())?;
            }
            copy.into_value()
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Ok(v);
            };
            let [key, value] = &kv[..] else {
                return Ok(v);
            };
            let copy = JsArray::new(cx.clone())?;
            for (i, pair) in pairs(cx, &v, to)?.into_iter().enumerate() {
                let entry = JsArray::new(cx.clone())?;
                entry.set(0, snapshot(cx, pair.get(0)?, key.data_type())?)?;
                entry.set(1, snapshot(cx, pair.get(1)?, value.data_type())?)?;
                copy.set(i, entry)?;
            }
            copy.into_value()
        }
        _ => v,
    })
}

/// The value of a struct field in a returned object. A field it lacks is NULL, also when every object inherits a
/// property of that name (`constructor`, `toString`, `__proto__`). A getter of the object's class counts.
fn member<'js>(cx: &Ctx<'js>, from: &Object<'js>, name: &str) -> Result<Value<'js>> {
    let object: Object<'js> = cx.globals().get("Object")?;
    let has_own: Function<'js> = object.get("hasOwn")?;
    let base: Object<'js> = object.get("prototype")?;
    let mut at = Some(from.clone());
    while let Some(o) = at.filter(|o| *o != base) {
        if has_own.call((o.clone(), name))? {
            return Ok(from.get(name)?);
        }
        at = o.get_prototype();
    }
    Ok(Value::new_null(cx.clone()))
}

/// The values as one array of `to`; `null` and `undefined` are SQL NULL.
pub(crate) fn array<'js>(cx: &Ctx<'js>, values: &[Value<'js>], to: &DataType) -> Result<ArrayRef> {
    Ok(match to {
        DataType::Null => match values.iter().find(|v| !is_null(v)) {
            Some(v) => return Err(mismatch(v, to)),
            None => new_null_array(to, values.len()),
        },
        DataType::Boolean => Arc::new(
            each(values, |v| v.as_bool().ok_or_else(|| mismatch(v, to)))?
                .into_iter()
                .collect::<BooleanArray>(),
        ),
        DataType::Int8 => Arc::new(
            each(values, |v| whole::<i8>(v, to))?
                .into_iter()
                .collect::<Int8Array>(),
        ),
        DataType::Int16 => Arc::new(
            each(values, |v| whole::<i16>(v, to))?
                .into_iter()
                .collect::<Int16Array>(),
        ),
        DataType::Int32 => Arc::new(
            each(values, |v| whole::<i32>(v, to))?
                .into_iter()
                .collect::<Int32Array>(),
        ),
        DataType::Int64 => Arc::new(
            each(values, |v| long(v, to))?
                .into_iter()
                .collect::<Int64Array>(),
        ),
        DataType::Float32 => Arc::new(
            each(values, |v| float(v, to))?
                .into_iter()
                .collect::<Float32Array>(),
        ),
        DataType::Float64 => Arc::new(
            each(values, |v| number(v, to))?
                .into_iter()
                .collect::<Float64Array>(),
        ),
        DataType::Decimal128(p, s) => {
            let v = each(values, |v| decimal(v, *p, *s, to))?;
            let a = v.into_iter().collect::<Decimal128Array>();
            Arc::new(a.with_precision_and_scale(*p, *s)?)
        }
        DataType::Utf8 => Arc::new(
            each(values, |v| string(v, to))?
                .into_iter()
                .collect::<StringArray>(),
        ),
        DataType::Binary => Arc::new(
            each(values, |v| bytes(v, to))?
                .into_iter()
                .collect::<BinaryArray>(),
        ),
        DataType::Date32 => {
            let days = |v: &Value<'js>| {
                let days = (millis(cx, v, to)? / DAY_MS).floor();
                in_range(days, f64::from(i32::MIN), f64::from(i32::MAX), v, to).map(|d| d as i32)
            };
            Arc::new(each(values, days)?.into_iter().collect::<Date32Array>())
        }
        DataType::Timestamp(TimeUnit::Microsecond, zone) => {
            let micros = |v: &Value<'js>| {
                let ms = millis(cx, v, to)?;
                // Whole and fractional part apart: the product of the whole number rounds away the last
                // microsecond of dates far from 1970.
                let micros = ms.trunc() * 1000.0 + (ms.fract() * 1000.0).round();
                // 2^63 is exact as f64 and one more than i64::MAX.
                match (-(2f64.powi(63))..2f64.powi(63)).contains(&micros) {
                    true => Ok(micros as i64),
                    false => Err(out_of_range(v, to)),
                }
            };
            let a = each(values, micros)?
                .into_iter()
                .collect::<TimestampMicrosecondArray>();
            Arc::new(a.with_timezone_opt(zone.clone()))
        }
        DataType::List(item) => {
            let lists = each(values, |v| {
                JsArray::from_value(v.clone()).map_err(|_| mismatch(v, to))
            })?;
            let mut items = Vec::new();
            for list in lists.iter().flatten() {
                for i in 0..list.len() {
                    items.push(list.get::<Value<'js>>(i)?);
                }
            }
            let offsets = OffsetBuffer::from_lengths(
                lists.iter().map(|l| l.as_ref().map_or(0, JsArray::len)),
            );
            let items = array(cx, &items, item.data_type())?;
            Arc::new(ListArray::try_new(
                Arc::clone(item),
                offsets,
                items,
                nulls(&lists),
            )?)
        }
        DataType::Struct(fields) => {
            let objects = each(values, |v| object(v, to))?;
            let mut columns = Vec::with_capacity(fields.len());
            for field in fields {
                let mut column = Vec::with_capacity(objects.len());
                for o in &objects {
                    column.push(match o {
                        Some(o) => o.get::<_, Value<'js>>(field.name())?,
                        None => Value::new_null(cx.clone()),
                    });
                }
                columns.push(array(cx, &column, field.data_type())?);
            }
            let out = StructArray::try_new_with_length(
                fields.clone(),
                columns,
                nulls(&objects),
                objects.len(),
            );
            Arc::new(out?)
        }
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(Failure::Text(format!("type {to} is not supported")));
            };
            let [key, item] = kv.as_ref() else {
                return Err(Failure::Text(format!("type {to} is not supported")));
            };
            // `snapshot` made each map a list of `[key, value]` arrays.
            let maps = each(values, |v| {
                let list = v.as_array().ok_or_else(|| mismatch(v, to))?;
                list.iter::<JsArray<'js>>()
                    .collect::<rquickjs::Result<Vec<_>>>()
                    .map_err(Failure::Js)
            })?;
            let mut keys = Vec::new();
            let mut items = Vec::new();
            for pair in maps.iter().flatten().flatten() {
                let k: Value<'js> = pair.get(0)?;
                if is_null(&k) {
                    return Err(Failure::Text(
                        "the function returned a map with a null key".to_owned(),
                    ));
                }
                keys.push(k);
                items.push(pair.get::<Value<'js>>(1)?);
            }
            let offsets =
                OffsetBuffer::from_lengths(maps.iter().map(|m| m.as_ref().map_or(0, Vec::len)));
            let columns = vec![
                array(cx, &keys, key.data_type())?,
                array(cx, &items, item.data_type())?,
            ];
            let rows = StructArray::try_new(kv.clone(), columns, None)?;
            let out = MapArray::try_new(Arc::clone(entries), offsets, rows, nulls(&maps), *sorted);
            Arc::new(out?)
        }
        _ => return Err(Failure::Text(format!("a function cannot return {to}"))),
    })
}

fn is_null(v: &Value<'_>) -> bool {
    v.is_null() || v.is_undefined()
}

fn each<'js, T>(
    values: &[Value<'js>],
    f: impl Fn(&Value<'js>) -> Result<T>,
) -> Result<Vec<Option<T>>> {
    values
        .iter()
        .map(|v| if is_null(v) { Ok(None) } else { f(v).map(Some) })
        .collect()
}

fn nulls<T>(values: &[Option<T>]) -> Option<NullBuffer> {
    values
        .iter()
        .any(Option::is_none)
        .then(|| values.iter().map(Option::is_some).collect())
}

/// What a value is, for error texts.
pub(crate) fn kind(v: &Value<'_>) -> &'static str {
    if is_null(v) {
        "null"
    } else if v.is_bool() {
        "a boolean"
    } else if v.is_number() {
        "a number"
    } else if v.is_big_int() {
        "a bigint"
    } else if v.is_string() {
        "a string"
    } else if v.is_promise() {
        "a Promise (async functions are not supported)"
    } else if v.is_array() {
        "an array"
    } else if v.is_function() {
        "a function"
    } else if v.is_symbol() {
        "a symbol"
    } else {
        "an object"
    }
}

fn sql_name(t: &DataType) -> String {
    match t {
        DataType::Null => "VOID".into(),
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INT".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        DataType::Utf8 => "STRING".into(),
        DataType::Binary => "BINARY".into(),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".into(),
        DataType::List(_) => "ARRAY".into(),
        DataType::Struct(_) => "STRUCT".into(),
        DataType::Map(..) => "MAP".into(),
        t => t.to_string(),
    }
}

fn mismatch(v: &Value<'_>, to: &DataType) -> Failure {
    let wants = match to {
        DataType::Null => "null",
        DataType::Boolean => "a boolean",
        DataType::Int8 | DataType::Int16 | DataType::Int32 => "a whole number",
        DataType::Int64 => "a bigint or a whole number",
        DataType::Float32 | DataType::Float64 => "a number",
        DataType::Decimal128(..) => "a string or a bigint",
        DataType::Utf8 => "a string",
        DataType::Binary => "a Uint8Array",
        DataType::Date32 | DataType::Timestamp(..) => "milliseconds since 1970 or a Date",
        DataType::List(_) => "an array",
        DataType::Map(..) => "a Map or an object",
        _ => "an object",
    };
    Failure::Text(format!(
        "the function returned {}, but {} needs {wants}",
        kind(v),
        sql_name(to)
    ))
}

fn out_of_range(v: &Value<'_>, to: &DataType) -> Failure {
    Failure::Text(match v.as_number() {
        Some(n) => format!(
            "the function returned {n}, which {} cannot hold",
            sql_name(to)
        ),
        None => format!(
            "the function returned {} that {} cannot hold",
            kind(v),
            sql_name(to)
        ),
    })
}

fn number(v: &Value<'_>, to: &DataType) -> Result<f64> {
    v.as_number().ok_or_else(|| mismatch(v, to))
}

/// Infinity and NaN pass; a finite number that would become infinite does not.
fn float(v: &Value<'_>, to: &DataType) -> Result<f32> {
    let n = number(v, to)?;
    let f = n as f32;
    if n.is_finite() && !f.is_finite() {
        return Err(out_of_range(v, to));
    }
    Ok(f)
}

fn in_range(n: f64, min: f64, max: f64, v: &Value<'_>, to: &DataType) -> Result<f64> {
    // False for NaN too.
    if (min..=max).contains(&n) {
        Ok(n)
    } else {
        Err(out_of_range(v, to))
    }
}

fn whole<T: TryFrom<i64>>(v: &Value<'_>, to: &DataType) -> Result<T> {
    let n = in_range(number(v, to)?, -MAX_SAFE, MAX_SAFE, v, to)?;
    if n.fract() != 0.0 {
        return Err(out_of_range(v, to));
    }
    T::try_from(n as i64).map_err(|_| out_of_range(v, to))
}

fn long(v: &Value<'_>, to: &DataType) -> Result<i64> {
    if !v.is_big_int() {
        return if v.is_number() {
            whole(v, to)
        } else {
            Err(mismatch(v, to))
        };
    }
    // `to_i64` wraps, so compare the round trip through the decimal text.
    let text = big_text(v)?;
    Ok(text
        .parse()
        .map_err(|_| format!("the function returned {text}, which BIGINT cannot hold"))?)
}

fn big_text(v: &Value<'_>) -> Result<String> {
    let text: rquickjs::Coerced<String> = v.get()?;
    Ok(text.0)
}

fn string(v: &Value<'_>, to: &DataType) -> Result<String> {
    let s = v.as_string().ok_or_else(|| mismatch(v, to))?;
    s.to_string().map_err(|_| {
        Failure::Text(
            "the function returned a string that is not valid Unicode (half of a surrogate pair)"
                .into(),
        )
    })
}

fn bytes<'js>(v: &Value<'js>, to: &DataType) -> Result<Vec<u8>> {
    let a = TypedArray::<u8>::from_value(v.clone()).map_err(|_| mismatch(v, to))?;
    // SAFETY: the bytes are copied before any JavaScript runs again, so nothing can change or free them meanwhile.
    unsafe { a.as_bytes() }
        .map(<[u8]>::to_vec)
        .ok_or_else(|| Failure::Text("the function returned a detached Uint8Array".into()))
}

/// Milliseconds since 1970 of a number or a `Date`.
fn millis<'js>(cx: &Ctx<'js>, v: &Value<'js>, to: &DataType) -> Result<f64> {
    let n = if let Some(n) = v.as_number() {
        n
    } else {
        let date: Value<'js> = cx.globals().get("Date")?;
        let o = v
            .as_object()
            .filter(|o| o.is_instance_of(&date))
            .ok_or_else(|| mismatch(v, to))?;
        let get: Function<'js> = o.get("getTime")?;
        get.call((This(o.clone()),))?
    };
    if n.is_finite() {
        Ok(n)
    } else {
        Err(Failure::Text(format!(
            "the function returned an invalid date for {}",
            sql_name(to)
        )))
    }
}

fn object<'js>(v: &Value<'js>, to: &DataType) -> Result<Object<'js>> {
    match v.as_object() {
        Some(o) if !(v.is_array() || v.is_function() || v.is_promise()) => Ok(o.clone()),
        _ => Err(mismatch(v, to)),
    }
}

/// The entries of a `Map`, or of a plain object, as `[key, value]` arrays.
fn pairs<'js>(cx: &Ctx<'js>, v: &Value<'js>, to: &DataType) -> Result<Vec<JsArray<'js>>> {
    let o = object(v, to)?;
    let map: Value<'js> = cx.globals().get("Map")?;
    let list: JsArray<'js> = if o.is_instance_of(&map) {
        let array: Object<'js> = cx.globals().get("Array")?;
        let from: Function<'js> = array.get("from")?;
        from.call((This(array), o))?
    } else {
        let object: Object<'js> = cx.globals().get("Object")?;
        let entries: Function<'js> = object.get("entries")?;
        entries.call((o,))?
    };
    list.iter::<JsArray<'js>>()
        .collect::<rquickjs::Result<_>>()
        .map_err(Failure::Js)
}

/// The unscaled value of a decimal written as a string or a bigint; extra digits round half up, as Spark's cast does.
fn decimal(v: &Value<'_>, precision: u8, scale: i8, to: &DataType) -> Result<i128> {
    let text = match v.is_big_int() {
        true => big_text(v)?,
        false => string(v, to)?,
    };
    parse_decimal(&text, precision, scale).ok_or_else(|| {
        format!(
            "the function returned {text:?}, which {} cannot hold",
            sql_name(to)
        )
        .into()
    })
}

fn parse_decimal(text: &str, precision: u8, scale: i8) -> Option<i128> {
    let text = text.trim();
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.len() + fraction.len() == 0
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = usize::try_from(scale).ok()?;
    let kept = fraction.bytes().chain(std::iter::repeat(b'0')).take(scale);
    let mut n: i128 = 0;
    for b in whole.bytes().chain(kept) {
        n = n.checked_mul(10)?.checked_add(i128::from(b - b'0'))?;
    }
    if fraction.as_bytes().get(scale).is_some_and(|b| *b >= b'5') {
        n = n.checked_add(1)?;
    }
    if n >= 10i128.checked_pow(u32::from(precision))? {
        return None;
    }
    Some(if negative { -n } else { n })
}

#[cfg(test)]
mod tests {
    use super::parse_decimal;

    #[test]
    fn decimals_parse_and_round() {
        assert_eq!(parse_decimal("12.345", 10, 2), Some(1235));
        assert_eq!(parse_decimal("-12.344", 10, 2), Some(-1234));
        assert_eq!(parse_decimal("7", 10, 2), Some(700));
        assert_eq!(parse_decimal(".5", 10, 0), Some(1));
        assert_eq!(
            parse_decimal("99.995", 4, 2),
            None,
            "rounds up past the precision"
        );
        for bad in ["", "-", ".", "1e3", "NaN", "1.2.3", "é"] {
            assert_eq!(parse_decimal(bad, 10, 2), None, "{bad}");
        }
    }
}
