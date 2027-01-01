// SPDX-License-Identifier: Apache-2.0
//! A scan's vector top-k from its wire form (feature `vector_top_k`).

use krishiv_exec::{ApproxOptions, RankOrder, VectorMetric, VectorTopK};
use krishiv_io::ColumnPath;
use krishiv_kernels::SparkVersion;

use crate::decode::required;
use crate::error::{Result, corrupt};
use crate::proto as pb;

/// A scan's vector top-k (feature `vector_top_k`).
pub(crate) fn vector_top_k(r: &pb::VectorTopK) -> Result<VectorTopK> {
    let metric = match r.metric() {
        pb::VectorMetric::L2 => VectorMetric::L2,
        pb::VectorMetric::Cosine => VectorMetric::Cosine,
        pb::VectorMetric::InnerProduct => VectorMetric::InnerProduct,
        pb::VectorMetric::Unspecified => return Err(corrupt("an unknown vector metric")),
    };
    let order = match r.order() {
        pb::VectorRankOrder::Smallest => RankOrder::Smallest,
        pb::VectorRankOrder::Greatest => RankOrder::Greatest,
        pb::VectorRankOrder::Unspecified => return Err(corrupt("an unknown vector rank order")),
    };
    if r.k == 0 {
        return Err(corrupt("a vector top-k of no rows"));
    }
    if r.query.is_empty() || r.query.iter().any(|v| !v.is_finite()) {
        return Err(corrupt("a query vector that is empty or not finite"));
    }
    let approximate = r
        .approximate
        .as_ref()
        .map(|a| match a.target_recall {
            Some(recall) if !(recall > 0.0 && recall <= 1.0) => {
                Err(corrupt("a target recall outside (0, 1]"))
            }
            target_recall => Ok(ApproxOptions { target_recall }),
        })
        .transpose()?;
    Ok(VectorTopK {
        column: ColumnPath(required(&r.column, "a vector column")?.parts.clone()),
        query: r.query.clone(),
        metric,
        order,
        k: r.k,
        nulls_first: r.nulls_first,
        profile: SparkVersion::from_line(&r.spark_version)
            .ok_or_else(|| corrupt("an unknown Spark version of a vector top-k"))?,
        approximate,
    })
}
