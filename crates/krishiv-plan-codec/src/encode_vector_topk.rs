// SPDX-License-Identifier: Apache-2.0
//! The wire form of a scan's vector top-k (feature `vector_top_k`).

use krishiv_exec::physical::ScanNode;
use krishiv_exec::{RankOrder, VectorMetric, VectorTopK};

use crate::encode::column_path;
use crate::error::{CodecError, Result};
use crate::proto as pb;

/// A scan's vector top-k, when it has one (feature `vector_top_k`).
pub(crate) fn of_scan(node: &ScanNode) -> Result<Option<pb::VectorTopK>> {
    node.vector_top_k.as_deref().map(vector_top_k).transpose()
}

fn vector_top_k(r: &VectorTopK) -> Result<pb::VectorTopK> {
    let metric = match r.metric {
        VectorMetric::L2 => pb::VectorMetric::L2,
        VectorMetric::Cosine => pb::VectorMetric::Cosine,
        VectorMetric::InnerProduct => pb::VectorMetric::InnerProduct,
        other => {
            return Err(CodecError::Unsupported(format!(
                "the vector metric {}",
                other.name()
            )));
        }
    };
    let order = match r.order {
        RankOrder::Smallest => pb::VectorRankOrder::Smallest,
        RankOrder::Greatest => pb::VectorRankOrder::Greatest,
    };
    Ok(pb::VectorTopK {
        column: Some(column_path(&r.column)),
        query: r.query.clone(),
        metric: metric.into(),
        order: order.into(),
        k: r.k,
        nulls_first: r.nulls_first,
        spark_version: r.profile.line().to_owned(),
        approximate: r.approximate.map(|a| pb::VectorApproximate {
            target_recall: a.target_recall,
        }),
    })
}
