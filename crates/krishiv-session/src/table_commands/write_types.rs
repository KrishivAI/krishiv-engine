// SPDX-License-Identifier: Apache-2.0
//! Which column types a table write can bucket and sort by.

/// Whether an Arrow type is or contains a map (which the bucket hash cannot take).
pub(super) fn arrow_type_has_map(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Map(..) => true,
        T::List(f) | T::LargeList(f) | T::FixedSizeList(f, _) => arrow_type_has_map(f.data_type()),
        T::Struct(fs) => fs.iter().any(|f| arrow_type_has_map(f.data_type())),
        _ => false,
    }
}

/// Whether the write's sort can order a column of this type (the rule of the sort operator,
/// `orderable` in `operators/sort/keys.rs`: a struct or array of sortable parts can, a map cannot).
pub(super) fn sortable_type(t: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType as T;
    match t {
        T::Dictionary(_, values) => {
            !matches!(**values, T::Float32 | T::Float64) && sortable_type(values)
        }
        T::Struct(fields) => fields.iter().all(|f| sortable_type(f.data_type())),
        T::List(f) | T::LargeList(f) => sortable_type(f.data_type()),
        T::Float16
        | T::Interval(
            arrow_schema::IntervalUnit::DayTime | arrow_schema::IntervalUnit::MonthDayNano,
        )
        | T::ListView(_)
        | T::LargeListView(_)
        | T::FixedSizeList(..)
        | T::Map(..)
        | T::Union(..)
        | T::RunEndEncoded(..) => false,
        _ => true,
    }
}
