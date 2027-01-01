// SPDX-License-Identifier: Apache-2.0
//! `krishiv._native.Column`: an immutable handle on a `krishiv-session`
//! column expression. All builder semantics live in `krishiv-session`.

use krishiv_plan::Literal;
use krishiv_session::Column;
use krishiv_session::functions::{
    call_distinct_function, call_function, col, count_distinct, count_star, lit, lit_null,
};
use krishiv_types::{DataType, DayTimeField, DecimalType};
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyFloat, PyInt, PyString};

use crate::dataframe::PyDataFrame;
use crate::errors::to_py;
use crate::window::PyWindowSpec;

/// A column expression.
#[pyclass(name = "Column", module = "krishiv._native", frozen, from_py_object)]
#[derive(Clone, Debug)]
pub struct PyColumn {
    pub(crate) inner: Column,
}

impl PyColumn {
    pub(crate) fn wrap(inner: Column) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyColumn {
    fn alias(&self, name: &str) -> Self {
        Self::wrap(self.inner.clone().alias(name))
    }

    /// `alias(name, metadata=...)`, `metadata` a JSON object.
    fn alias_with_metadata(&self, py: Python<'_>, name: &str, metadata: &str) -> PyResult<Self> {
        let metadata = krishiv_types::parse_metadata(metadata).map_err(|e| to_py(py, &e))?;
        Ok(Self::wrap(
            self.inner.clone().alias_with_metadata(name, metadata),
        ))
    }

    /// `self AS (a, b, ..)` over a generator.
    fn alias_all(&self, names: Vec<String>) -> Self {
        Self::wrap(self.inner.clone().alias_all(names))
    }

    /// `CAST(self AS to)`, `to` a Spark type string (`int`, `decimal(10,2)`).
    fn cast(&self, py: Python<'_>, to: &str) -> PyResult<Self> {
        let data_type = to.parse::<DataType>().map_err(|e| to_py(py, &e))?;
        Ok(Self::wrap(self.inner.clone().cast(data_type)))
    }

    /// `TRY_CAST(self AS to)`, `to` a Spark type string: invalid input
    /// becomes `NULL`, even under ANSI.
    fn try_cast(&self, py: Python<'_>, to: &str) -> PyResult<Self> {
        let data_type = to.parse::<DataType>().map_err(|e| to_py(py, &e))?;
        Ok(Self::wrap(self.inner.clone().try_cast(data_type)))
    }

    fn add(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone() + other.inner.clone())
    }

    fn sub(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone() - other.inner.clone())
    }

    fn mul(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone() * other.inner.clone())
    }

    fn div(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone() / other.inner.clone())
    }

    fn rem(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone() % other.inner.clone())
    }

    /// The SQL name of a plain column reference, else `None`.
    fn plain_reference_sql(&self) -> Option<String> {
        self.inner.plain_reference_sql()
    }

    fn neg(&self) -> Self {
        Self::wrap(-self.inner.clone())
    }

    fn invert(&self) -> Self {
        Self::wrap(!self.inner.clone())
    }

    #[pyo3(name = "eq")]
    fn equal(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().eq(other.inner.clone()))
    }

    fn ne(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().not_eq(other.inner.clone()))
    }

    fn lt(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().lt(other.inner.clone()))
    }

    fn le(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().lt_eq(other.inner.clone()))
    }

    fn gt(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().gt(other.inner.clone()))
    }

    fn ge(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().gt_eq(other.inner.clone()))
    }

    fn eq_null_safe(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().eq_null_safe(other.inner.clone()))
    }

    #[pyo3(name = "and_")]
    fn and(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().and(other.inner.clone()))
    }

    #[pyo3(name = "or_")]
    fn or(&self, other: &Self) -> Self {
        Self::wrap(self.inner.clone().or(other.inner.clone()))
    }

    fn is_null(&self) -> Self {
        Self::wrap(self.inner.clone().is_null())
    }

    fn is_not_null(&self) -> Self {
        Self::wrap(self.inner.clone().is_not_null())
    }

    fn like(&self, pattern: &str) -> Self {
        Self::wrap(self.inner.clone().like(pattern))
    }

    fn isin(&self, values: Vec<Self>) -> Self {
        Self::wrap(
            self.inner
                .clone()
                .is_in(values.into_iter().map(|c| c.inner)),
        )
    }

    /// `isin(df)`: whether a row of `query` equals this value.
    fn isin_query(&self, py: Python<'_>, query: &PyDataFrame) -> PyResult<Self> {
        let column = self.inner.clone().is_in_query(&query.as_subquery());
        column.map(Self::wrap).map_err(|e| to_py(py, &e))
    }

    fn get_field(&self, name: &str) -> Self {
        Self::wrap(self.inner.clone().get_field(name))
    }

    fn with_field(&self, name: &str, value: &Self) -> Self {
        Self::wrap(self.inner.clone().with_field(name, value.inner.clone()))
    }

    fn drop_fields(&self, names: Vec<String>) -> Self {
        Self::wrap(self.inner.clone().drop_fields(names))
    }

    fn between(&self, low: &Self, high: &Self) -> Self {
        Self::wrap(
            self.inner
                .clone()
                .between(low.inner.clone(), high.inner.clone()),
        )
    }

    /// The sort order: `ascending`, nulls first by default (Spark's), or
    /// last when `nulls_first` is false; the same for descending.
    fn sort_order(&self, ascending: bool, nulls_first: bool) -> Self {
        let c = self.inner.clone();
        Self::wrap(match (ascending, nulls_first) {
            (true, true) => c.asc(),
            (true, false) => c.asc_nulls_last(),
            (false, true) => c.desc_nulls_first(),
            (false, false) => c.desc(),
        })
    }

    /// `self OVER window` (PySpark's `Column.over`).
    fn over(&self, window: &PyWindowSpec) -> Self {
        Self::wrap(self.inner.clone().over(window.inner.clone()))
    }
}

/// The column named `name` (`a`, `t.a`, `` `a.b` ``, `*`, `t.*`).
#[pyfunction(name = "col")]
pub(crate) fn column(name: &str) -> PyColumn {
    PyColumn::wrap(col(name))
}

/// A literal: `None` (an untyped null), `bool`, `int` (Spark `int`, or `bigint` beyond 32 bits),
/// `float` (`double`) or `str`.
#[pyfunction(name = "lit")]
pub(crate) fn literal(value: &Bound<'_, PyAny>) -> PyResult<PyColumn> {
    // `bool` is an `int` subclass: test it first.
    let column = if value.is_none() {
        lit_null()
    } else if let Ok(b) = value.cast::<PyBool>() {
        lit(b.is_true())
    } else if value.is_instance_of::<PyInt>() {
        let n: i64 = value
            .extract()
            .map_err(|_| PyOverflowError::new_err("integer literal out of the 64-bit range"))?;
        i32::try_from(n).map_or_else(|_| lit(n), lit)
    } else if value.is_instance_of::<PyFloat>() {
        lit(value.extract::<f64>()?)
    } else if value.is_instance_of::<PyString>() {
        lit(value.extract::<String>()?)
    } else {
        return Err(PyTypeError::new_err(format!(
            "unsupported literal type {}",
            value.get_type().name()?
        )));
    };
    Ok(PyColumn::wrap(column))
}

/// A literal of a type Python has no plain value for, as PySpark's `lit` makes it from
/// `datetime.date` (`date`: days since the epoch), `datetime.datetime` (`timestamp`:
/// microseconds since the epoch, UTC), `datetime.timedelta` (`day_time_interval`:
/// microseconds, `INTERVAL DAY TO SECOND`), `bytes` (`binary`) and `Decimal`
/// (`decimal`: the unscaled digits, precision and scale).
#[pyfunction(name = "typed_literal")]
#[pyo3(signature = (kind, value, precision = 0, scale = 0))]
pub(crate) fn typed_literal(
    py: Python<'_>,
    kind: &str,
    value: &Bound<'_, PyAny>,
    precision: u32,
    scale: u32,
) -> PyResult<PyColumn> {
    let literal = match kind {
        "date" => Literal::Date(value.extract()?),
        "timestamp" => Literal::Timestamp(value.extract()?),
        "day_time_interval" => Literal::DayTimeInterval {
            micros: value.extract()?,
            start: DayTimeField::Day,
            end: DayTimeField::Second,
        },
        "binary" => Literal::Binary(value.extract()?),
        "decimal" => {
            let data_type = DecimalType::try_new(precision, scale).map_err(|e| to_py(py, &e))?;
            let digits: String = value.extract()?;
            let unscaled = digits.parse::<i128>().map_err(|_| {
                PyValueError::new_err(format!("not a decimal's unscaled value: {digits}"))
            })?;
            Literal::Decimal {
                unscaled,
                data_type,
            }
        }
        other => {
            return Err(PyValueError::new_err(format!(
                "unknown literal kind {other}"
            )));
        }
    };
    Ok(PyColumn::wrap(lit(literal)))
}

/// A `MAP<STRING, STRING>` literal from its entries in order: the JSON
/// options of one call, as the wrappers pass them.
#[pyfunction(name = "map_literal")]
pub(crate) fn map_literal(pairs: Vec<(String, String)>) -> PyColumn {
    PyColumn::wrap(krishiv_session::functions::map_literal(pairs))
}

/// A call of the function `name` with `args` (resolved when queried).
#[pyfunction(name = "call_function")]
pub(crate) fn call(name: &str, args: Vec<PyColumn>) -> PyColumn {
    PyColumn::wrap(call_function(name, args.into_iter().map(|c| c.inner)))
}

/// `name(DISTINCT args)`.
#[pyfunction(name = "call_distinct_function")]
pub(crate) fn call_distinct(name: &str, args: Vec<PyColumn>) -> PyColumn {
    PyColumn::wrap(call_distinct_function(
        name,
        args.into_iter().map(|c| c.inner),
    ))
}

/// The lambda `params -> body` of a higher-order function (`transform`, `filter`, ...): the body
/// refers to a parameter through `col(name)`.
#[pyfunction(name = "lambda_function")]
pub(crate) fn lambda_function(params: Vec<String>, body: &PyColumn) -> PyColumn {
    PyColumn::wrap(krishiv_session::functions::lambda(
        params,
        body.inner.clone(),
    ))
}

/// `count(*)`.
#[pyfunction(name = "count_star")]
pub(crate) fn count_all() -> PyColumn {
    PyColumn::wrap(count_star())
}

/// `count(DISTINCT cols)`.
#[pyfunction(name = "count_distinct")]
pub(crate) fn count_distinct_of(cols: Vec<PyColumn>) -> PyResult<PyColumn> {
    if cols.is_empty() {
        return Err(PyValueError::new_err("count_distinct needs a column"));
    }
    Ok(PyColumn::wrap(count_distinct(
        cols.into_iter().map(|c| c.inner),
    )))
}

/// Parses `text` as a SQL expression (`F.expr`) with the default parser
/// options; parse and lowering errors become the engine's exceptions.
#[pyfunction(name = "expr")]
pub(crate) fn expression(py: Python<'_>, text: &str) -> PyResult<PyColumn> {
    let column = krishiv_session::functions::expr(text).map_err(|e| to_py(py, &e))?;
    Ok(PyColumn::wrap(column))
}
