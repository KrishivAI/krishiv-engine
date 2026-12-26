// SPDX-License-Identifier: Apache-2.0
//! The wire form of the interval fields (year-month and day-time).

use krishiv_plan::{DayTimeField, YearMonthField};

use crate::proto as pb;

pub(crate) fn year_month_field(f: YearMonthField) -> pb::YearMonthField {
    match f {
        YearMonthField::Year => pb::YearMonthField::Year,
        YearMonthField::Month => pb::YearMonthField::Month,
    }
}

pub(crate) fn day_time_field(f: DayTimeField) -> pb::DayTimeField {
    match f {
        DayTimeField::Day => pb::DayTimeField::Day,
        DayTimeField::Hour => pb::DayTimeField::Hour,
        DayTimeField::Minute => pb::DayTimeField::Minute,
        DayTimeField::Second => pb::DayTimeField::Second,
    }
}
