// SPDX-License-Identifier: Apache-2.0
// Forked from orc-rust 0.9.0 (https://github.com/datafusion-contrib/orc-rust, ./statistics.rs), Apache-2.0; see NOTICE.

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Column statistics from the file, stripe and row-index entries.

use crate::orc::{error, proto};

/// Contains statistics for a specific column, for the entire file
/// or for a specific stripe.
#[derive(Debug, Clone)]
pub(crate) struct ColumnStatistics {
    /// `None` when the writer left it out (older writers may).
    number_of_values: Option<u64>,
    /// Use aid in 'IS NULL' predicates; `None` when the writer left it out.
    has_null: Option<bool>,
    /// The column's compressed bytes; `None` when the writer left it out.
    bytes_on_disk: Option<u64>,
    type_statistics: Option<TypeStatistics>,
}

impl ColumnStatistics {
    pub(crate) fn number_of_values(&self) -> Option<u64> {
        self.number_of_values
    }

    pub(crate) fn has_null(&self) -> Option<bool> {
        self.has_null
    }

    pub(crate) fn bytes_on_disk(&self) -> Option<u64> {
        self.bytes_on_disk
    }

    pub(crate) fn type_statistics(&self) -> Option<&TypeStatistics> {
        self.type_statistics.as_ref()
    }
}

#[derive(Debug, Clone)]
pub(crate) enum TypeStatistics {
    /// For TinyInt, SmallInt, Int and BigInt
    Integer {
        /// `None` when the writer left the bound out (it is not zero).
        min: Option<i64>,
        max: Option<i64>,
        /// If sum overflows then recorded as None
        sum: Option<i64>,
    },
    /// For Float and Double
    Double {
        /// `None` when the writer left the bound out (it is not zero).
        min: Option<f64>,
        max: Option<f64>,
        /// If sum overflows then recorded as None
        sum: Option<f64>,
    },
    String {
        /// `None` when the file gives neither the exact value nor a bound.
        lower_bound: Option<String>,
        upper_bound: Option<String>,
        /// Total length of all strings
        sum: i64,
        /// If true, 'min' is an exact minimum. If false, it is a lower bound.
        is_exact_min: bool,
        /// If true, 'max' is an exact maximum. If false, it is an upper bound.
        is_exact_max: bool,
    },
    /// For Boolean
    Bucket { true_count: u64 },
    Decimal {
        // TODO: use our own decimal type?
        min: String,
        max: String,
        sum: String,
    },
    Date {
        /// Days since epoch; `None` when the writer left the bound out.
        min: Option<i32>,
        max: Option<i32>,
    },
    Binary {
        // Total number of bytes across all values
        sum: i64,
    },
    Timestamp {
        /// Milliseconds since epoch
        /// These were used before ORC-135
        /// Where local timezone offset was included
        min: i64,
        max: i64,
        /// Milliseconds since UNIX epoch
        /// `None` from writers before ORC-135, which do not record them.
        min_utc: Option<i64>,
        max_utc: Option<i64>,
        /// Nanoseconds within the millisecond of `min_utc` and `max_utc`.
        min_nanos: i32,
        max_nanos: i32,
    },
    Collection {
        min_children: u64,
        max_children: u64,
        total_children: u64,
    },
}

impl TryFrom<&proto::ColumnStatistics> for ColumnStatistics {
    type Error = error::OrcError;

    fn try_from(value: &proto::ColumnStatistics) -> Result<Self, Self::Error> {
        let type_statistics = if value.number_of_values == Some(0) {
            None
        } else if let Some(stats) = &value.int_statistics {
            Some(TypeStatistics::Integer {
                min: stats.minimum,
                max: stats.maximum,
                sum: stats.sum,
            })
        } else if let Some(stats) = &value.double_statistics {
            Some(TypeStatistics::Double {
                min: stats.minimum,
                max: stats.maximum,
                sum: stats.sum,
            })
        } else if let Some(stats) = &value.string_statistics {
            let (lower_bound, is_exact_min) = match &stats.minimum {
                Some(m) => (Some(m.clone()), true),
                None => (stats.lower_bound.clone(), false),
            };
            let (upper_bound, is_exact_max) = match &stats.maximum {
                Some(m) => (Some(m.clone()), true),
                None => (stats.upper_bound.clone(), false),
            };
            Some(TypeStatistics::String {
                lower_bound,
                upper_bound,
                sum: stats.sum(),
                is_exact_min,
                is_exact_max,
            })
        } else if let Some(stats) = &value.bucket_statistics {
            // Krishiv: an empty bucket message carries no count; treat it as no statistics.
            stats
                .count
                .first()
                .map(|&true_count| TypeStatistics::Bucket { true_count })
        } else if let Some(stats) = &value.decimal_statistics {
            Some(TypeStatistics::Decimal {
                min: stats.minimum().to_owned(),
                max: stats.maximum().to_owned(),
                sum: stats.sum().to_owned(),
            })
        } else if let Some(stats) = &value.date_statistics {
            Some(TypeStatistics::Date {
                min: stats.minimum,
                max: stats.maximum,
            })
        } else if let Some(stats) = &value.binary_statistics {
            Some(TypeStatistics::Binary { sum: stats.sum() })
        } else if let Some(stats) = &value.timestamp_statistics {
            Some(TypeStatistics::Timestamp {
                min: stats.minimum(),
                max: stats.maximum(),
                min_utc: stats.minimum_utc,
                max_utc: stats.maximum_utc,
                min_nanos: stats.minimum_nanos.map_or(0, |n| n.saturating_sub(1)),
                max_nanos: stats.maximum_nanos.map_or(999_999, |n| n.saturating_sub(1)),
            })
        } else {
            value
                .collection_statistics
                .as_ref()
                .map(|stats| TypeStatistics::Collection {
                    min_children: stats.min_children(),
                    max_children: stats.max_children(),
                    total_children: stats.total_children(),
                })
        };
        Ok(Self {
            number_of_values: value.number_of_values,
            has_null: value.has_null,
            bytes_on_disk: value.bytes_on_disk,
            type_statistics,
        })
    }
}
