// SPDX-License-Identifier: Apache-2.0
//! Product quantization of an `ivf_pq` index: the short code the build writes beside each vector,
//! and the scores a search estimates from the codes alone. A code is of the vector minus the
//! centroid of its list; under the metric `cosine` vectors are scaled to length 1 first.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_exec::VectorMetric;
use krishiv_io::FileRef;
use krishiv_kernels::kmeans;
use krishiv_kernels::pq::{DistanceTable, ProductQuantizer};
use krishiv_kernels::vector::inner_product;

use super::build::vector_type;

/// The most centroids per part: a part's number is one byte.
pub(super) const CENTROIDS: usize = 256;
/// The most numbers per part. With 8 the best ten rows of unstructured vectors are too often not
/// among the hundred best codes; with 4 they are, and a code is still 1/16 of the vector.
const PART: usize = 4;

/// The parts a vector of `dim` numbers is cut into: as few as parts of one length allow.
pub(super) fn subspaces(dim: usize) -> usize {
    let width = (1..=PART).rev().find(|w| dim.is_multiple_of(*w));
    dim / width.unwrap_or(1)
}

/// The columns of `codes-<n>.parquet`.
pub(super) fn code_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("list_id", ArrowType::Int32, false),
        Field::new("file", ArrowType::Int32, false),
        Field::new("pos", ArrowType::Int64, false),
        Field::new("code", ArrowType::Binary, false),
    ]))
}

/// The columns of `codebook.parquet`, whose centroids have `width` numbers.
pub(super) fn codebook_schema(width: usize) -> Result<SchemaRef, KrishivError> {
    Ok(Arc::new(Schema::new(vec![
        Field::new("subspace", ArrowType::Int32, false),
        Field::new("code", ArrowType::Int32, false),
        Field::new("vector", vector_type(width)?, false),
    ])))
}

/// The vector `at` of `vectors`, which lie one after the other.
fn nth(vectors: &[f32], dim: usize, at: usize) -> Option<&[f32]> {
    let start = at.checked_mul(dim)?;
    vectors.get(start..start.checked_add(dim)?)
}

/// `vector -= centroid`.
pub(super) fn subtract(vector: &mut [f32], centroid: &[f32]) {
    for (v, c) in vector.iter_mut().zip(centroid) {
        *v -= c;
    }
}

/// Gives vectors their codes.
#[derive(Clone)]
pub(super) struct Encoder {
    pub(super) product: Arc<ProductQuantizer>,
    pub(super) centroids: Arc<Vec<f32>>,
    /// Vectors are scaled to length 1.
    pub(super) normalise: bool,
}

impl Encoder {
    /// The codes of `vectors`, all of the list `list`, one after the other. A vector that is not
    /// finite gets some code: what it is worth is only known from the table.
    pub(super) fn encode(&self, list: usize, mut vectors: Vec<f32>) -> Option<Vec<u8>> {
        let dim = self.product.dim();
        let centroid = nth(&self.centroids, dim, list)?;
        for vector in vectors.chunks_exact_mut(dim) {
            if self.normalise {
                kmeans::normalize(vector);
            }
            subtract(vector, centroid);
        }
        let mut codes = Vec::new();
        self.product.encode(&vectors, &mut codes)?;
        Some(codes)
    }
}

/// The codes of an opened index.
pub(super) struct Codes {
    pub(super) product: ProductQuantizer,
    /// One per list file, with the same rows in the same order.
    pub(super) files: Vec<FileRef>,
}

impl Codes {
    /// `query` as the codes are compared with it; `None` when no estimate can be given.
    pub(super) fn query(metric: VectorMetric, query: &[f32]) -> Option<Vec<f32>> {
        let mut query = query.to_vec();
        if metric == VectorMetric::Cosine && !kmeans::normalize(&mut query) {
            return None;
        }
        query.iter().all(|x| x.is_finite()).then_some(query)
    }

    /// What estimates the scores of the list of `centroid` for a query of [`Codes::query`].
    pub(super) fn estimator(
        &self,
        metric: VectorMetric,
        query: &[f32],
        centroid: &[f32],
    ) -> Option<Estimator> {
        let (table, base) = if metric == VectorMetric::InnerProduct {
            let base = inner_product(query, centroid);
            (self.product.inner_product_table(query)?, base)
        } else {
            let mut query = query.to_vec();
            subtract(&mut query, centroid);
            (self.product.l2_table(&query)?, 0.0)
        };
        Some(Estimator {
            metric,
            table,
            base: f64::from(base),
        })
    }
}

/// Estimates the scores of one list's rows.
pub(super) struct Estimator {
    metric: VectorMetric,
    table: DistanceTable,
    /// The inner product of the query and the list's centroid.
    base: f64,
}

impl Estimator {
    /// The score of each of `codes`, in the scale of the exact scores; `None` when `codes` do not
    /// fit or the metric is one this index does not know.
    pub(super) fn scores(&self, codes: &[u8]) -> Option<Vec<f64>> {
        let mut raw = Vec::new();
        self.table.estimate(codes, &mut raw)?;
        let score = |x: f32| {
            let x = f64::from(x);
            Some(match self.metric {
                VectorMetric::L2 => x.sqrt(),
                // Of two vectors of length 1: |a - b|^2 = 2 - 2 cos(a, b).
                VectorMetric::Cosine => 1.0 - x / 2.0,
                VectorMetric::InnerProduct => self.base + x,
                _ => return None,
            })
        };
        raw.into_iter().map(score).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_part_has_at_most_four_numbers_and_every_part_as_many() {
        for (dim, parts) in [
            (1, 1),
            (3, 1),
            (8, 2),
            (10, 5),
            (11, 11),
            (12, 3),
            (100, 25),
            (768, 192),
        ] {
            assert_eq!(subspaces(dim), parts, "{dim}");
        }
    }

    /// With a centroid for every residual the estimate is the score itself.
    #[test]
    fn estimates_of_a_lossless_code_are_the_scores() {
        // One part of two numbers, and one list.
        let residuals = vec![1.0_f32, 0.0, 0.0, 2.0, -1.0, -1.0];
        let centroid = vec![3.0_f32, 1.0];
        let product = ProductQuantizer::new(2, 1, 3, residuals.clone()).unwrap();
        let vectors: Vec<f32> = residuals
            .chunks(2)
            .flat_map(|r| [r[0] + centroid[0], r[1] + centroid[1]])
            .collect();
        let codes = Encoder {
            product: Arc::new(product.clone()),
            centroids: Arc::new(centroid.clone()),
            normalise: false,
        }
        .encode(0, vectors.clone())
        .unwrap();
        assert_eq!(codes, [0, 1, 2]);

        let index = Codes {
            product,
            files: Vec::new(),
        };
        let query = [2.0_f32, -1.0];
        for metric in [VectorMetric::L2, VectorMetric::InnerProduct] {
            let q = Codes::query(metric, &query).unwrap();
            let estimator = index.estimator(metric, &q, &centroid).unwrap();
            for (score, v) in estimator
                .scores(&codes)
                .unwrap()
                .iter()
                .zip(vectors.chunks(2))
            {
                let (dx, dy) = (f64::from(v[0]) - 2.0, f64::from(v[1]) + 1.0);
                let want = match metric {
                    VectorMetric::L2 => dx.hypot(dy),
                    _ => 2.0 * f64::from(v[0]) - f64::from(v[1]),
                };
                assert!((score - want).abs() < 1e-5, "{metric:?}: {score} {want}");
            }
        }
    }

    #[test]
    fn cosine_estimates_do_not_depend_on_lengths() {
        // The unit vectors along the axes, around the centroid (1, 0).
        let product = ProductQuantizer::new(2, 1, 2, vec![0.0, 0.0, -1.0, 1.0]).unwrap();
        let centroid = vec![1.0_f32, 0.0];
        let codes = Encoder {
            product: Arc::new(product.clone()),
            centroids: Arc::new(centroid.clone()),
            normalise: true,
        }
        .encode(0, vec![5.0, 0.0, 0.0, 0.25])
        .unwrap();
        let index = Codes {
            product,
            files: Vec::new(),
        };
        let q = Codes::query(VectorMetric::Cosine, &[7.0, 0.0]).unwrap();
        let scores = index
            .estimator(VectorMetric::Cosine, &q, &centroid)
            .unwrap()
            .scores(&codes)
            .unwrap();
        assert!(
            (scores[0] - 1.0).abs() < 1e-6 && scores[1].abs() < 1e-6,
            "{scores:?}"
        );
        assert!(Codes::query(VectorMetric::Cosine, &[0.0, 0.0]).is_none());
        assert!(Codes::query(VectorMetric::L2, &[f32::NAN, 0.0]).is_none());
    }
}
