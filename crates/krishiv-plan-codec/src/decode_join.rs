// SPDX-License-Identifier: Apache-2.0
//! Decoding of what a join or an exchange is planned with: the join type,
//! the distribution of the build side, the partitioning and the key filter.

use krishiv_exec::JoinType;
use krishiv_exec::physical::{HashScheme, JoinDistribution, JoinFilterPlan, Partitioning};
use krishiv_io::{FilterId, KeyFilterOptions};

use crate::decode::{enum_map, required, sort_keys, usize_of, usizes};
use crate::error::{Result, corrupt};
use crate::proto as pb;

pub(crate) fn join_type(t: i32) -> Result<JoinType> {
    enum_map!(pb::JoinType, t, "join type", {
        Inner => JoinType::Inner,
        LeftOuter => JoinType::LeftOuter,
        LeftSemi => JoinType::LeftSemi,
        LeftAnti => JoinType::LeftAnti,
        NullAwareAnti => JoinType::NullAwareAnti,
        Existence => JoinType::Existence,
        RightSemi => JoinType::RightSemi,
        RightAnti => JoinType::RightAnti,
        RightOuter => JoinType::RightOuter,
        FullOuter => JoinType::FullOuter,
    })
}

pub(crate) fn distribution(d: i32) -> Result<JoinDistribution> {
    // v1 bytes carry no distribution (`UNSPECIFIED`): they predate the
    // partitioned join, when every hash join broadcast its build.
    Ok(match pb::JoinDistribution::try_from(d) {
        Ok(pb::JoinDistribution::Unspecified | pb::JoinDistribution::Broadcast) => {
            JoinDistribution::Broadcast
        }
        Ok(pb::JoinDistribution::Partitioned) => JoinDistribution::Partitioned,
        Err(_) => return Err(corrupt("an unknown join distribution")),
    })
}

pub(crate) fn partitioning(p: &pb::Partitioning) -> Result<Partitioning> {
    use pb::partitioning::Kind;
    Ok(match required(&p.kind, "a partitioning kind")? {
        Kind::Hash(h) => Partitioning::Hash {
            keys: usizes(&h.keys)?,
            // Not `enum_map!`: 0 is not "unspecified" here but the scheme of
            // plans written before the field existed.
            scheme: match pb::HashScheme::try_from(h.scheme) {
                Ok(pb::HashScheme::Unpinned) => HashScheme::Unpinned,
                Ok(pb::HashScheme::KeyGroupV1) => HashScheme::KeyGroupV1,
                Ok(pb::HashScheme::KeyGroupV2) => HashScheme::KeyGroupV2,
                Err(_) => return Err(corrupt("an unknown hash scheme")),
            },
        },
        Kind::Single(_) => Partitioning::Single,
        Kind::Broadcast(_) => Partitioning::Broadcast,
        Kind::RoundRobin(_) => Partitioning::RoundRobin,
        Kind::Range(r) => Partitioning::Range {
            keys: sort_keys(&r.keys)?,
        },
        Kind::Kept(k) => Partitioning::Kept { ordered: k.ordered },
    })
}

pub(crate) fn join_filter(f: &pb::JoinFilter) -> Result<JoinFilterPlan> {
    let o = required(&f.options, "filter options")?;
    // A bound column is one side of a residual's comparison: a two-sided
    // range over it would drop probe rows the residual keeps.
    if f.bound_column.is_some() && o.side == pb::RangeSide::Both as i32 {
        return Err(corrupt("a bound column on a two-sided range"));
    }
    Ok(JoinFilterPlan {
        id: FilterId(f.id),
        key: usize_of(f.key)?,
        options: KeyFilterOptions {
            max_values: usize_of(o.max_values)?,
            exact_max_values: usize_of(o.exact_max_values)?,
            bloom: o.bloom,
            scan_waits: o.scan_waits,
            bloom_max_items: o.bloom_max_items,
            bloom_max_bytes: usize_of(o.bloom_max_bytes)?,
            bloom_fpp: o.bloom_fpp,
            bloom_max_fpp: o.bloom_max_fpp,
            bloom_bytes: o.bloom_bytes,
            bloom_spill_bytes: o.bloom_spill_bytes,
            side: match pb::RangeSide::try_from(o.side) {
                Ok(pb::RangeSide::Both) => krishiv_io::RangeSide::Both,
                Ok(pb::RangeSide::Upper) => krishiv_io::RangeSide::Upper,
                Ok(pb::RangeSide::Lower) => krishiv_io::RangeSide::Lower,
                Err(_) => return Err(corrupt("an unknown range side")),
            },
        },
        column: f.bound_column.map(usize_of).transpose()?,
    })
}
