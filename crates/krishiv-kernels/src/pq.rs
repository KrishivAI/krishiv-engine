// SPDX-License-Identifier: Apache-2.0
//! Product quantization: a vector of floats kept as a few bytes, and an
//! estimate of its distance to a query read from a table.
//!
//! A vector is cut into `subspaces` parts of equal width. Each part is
//! replaced by the number of the nearest of up to 256 centroids trained for
//! that part, so a vector of 768 floats (3,072 bytes) becomes, with 96 parts,
//! 96 bytes. For a query, the distance of each of its parts to each centroid
//! is computed once ([`DistanceTable`]); the estimate for a stored vector is
//! then one lookup and one add per part.
//!
//! The estimate only chooses candidates. Whoever answers a query computes
//! the exact distance of the candidates from the stored vectors.
//!
//! These functions know nothing of NULLs, files or an index. A shape that
//! does not fit gives `None`, never a panic. Cosine is the inner product of
//! vectors the caller has normalised.

/// Centroids per part that one code byte can name.
const MAX_CENTROIDS: usize = 256;

/// The trained centroids of every part.
#[derive(Debug, Clone, PartialEq)]
pub struct ProductQuantizer {
    /// Floats per part.
    width: usize,
    subspaces: usize,
    /// Centroids per part, 1 to 256.
    centroids: usize,
    /// `subspaces * centroids * width` values, part by part.
    codebook: Vec<f32>,
}

/// Width of a part, when `dim` floats can be cut into `subspaces` equal parts.
fn part_width(dim: usize, subspaces: usize) -> Option<usize> {
    let width = dim.checked_div(subspaces)?;
    (width > 0 && dim.is_multiple_of(subspaces)).then_some(width)
}

impl ProductQuantizer {
    /// A quantizer over a stored codebook: `subspaces` parts one after the
    /// other, each `centroids` vectors of `dim / subspaces` floats.
    ///
    /// `None` when `dim` is not a multiple of `subspaces`, `centroids` is not
    /// in 1 to 256, the codebook has another length, or a value in it is not
    /// finite.
    #[must_use]
    pub fn new(dim: usize, subspaces: usize, centroids: usize, codebook: Vec<f32>) -> Option<Self> {
        let width = part_width(dim, subspaces)?;
        let valid = (1..=MAX_CENTROIDS).contains(&centroids)
            && dim.checked_mul(centroids) == Some(codebook.len())
            && codebook.iter().all(|v| v.is_finite());
        valid.then_some(Self {
            width,
            subspaces,
            centroids,
            codebook,
        })
    }

    /// Trains one codebook per part on `data`, vectors of `dim` floats one
    /// after the other. `cluster(values, width, centroids)` is the clustering:
    /// it gets one part of every vector and returns `centroids * width`
    /// floats.
    ///
    /// # Errors
    ///
    /// The first error of `cluster`. `Ok(None)` when the shapes do not fit,
    /// as in [`Self::new`], or `data` is empty or not whole vectors.
    pub fn train<E>(
        data: &[f32],
        dim: usize,
        subspaces: usize,
        centroids: usize,
        mut cluster: impl FnMut(&[f32], usize, usize) -> Result<Vec<f32>, E>,
    ) -> Result<Option<Self>, E> {
        let Some(width) = part_width(dim, subspaces) else {
            return Ok(None);
        };
        if data.is_empty() || !data.len().is_multiple_of(dim) {
            return Ok(None);
        }
        let mut codebook = Vec::new();
        let mut part = Vec::with_capacity(data.len().checked_div(subspaces).unwrap_or(0));
        for s in 0..subspaces {
            part.clear();
            for vector in data.chunks_exact(dim) {
                part.extend(vector.chunks_exact(width).nth(s).into_iter().flatten());
            }
            let trained = cluster(&part, width, centroids)?;
            if centroids.checked_mul(width) != Some(trained.len()) {
                return Ok(None);
            }
            codebook.extend(trained);
        }
        Ok(Self::new(dim, subspaces, centroids, codebook))
    }

    /// Floats per vector.
    #[must_use]
    pub fn dim(&self) -> usize {
        // `width` was got by dividing `dim` by `subspaces`.
        self.width.wrapping_mul(self.subspaces)
    }

    /// Bytes per encoded vector.
    #[must_use]
    pub fn code_len(&self) -> usize {
        self.subspaces
    }

    /// The codebook, in the order [`Self::new`] takes it.
    #[must_use]
    pub fn codebook(&self) -> &[f32] {
        &self.codebook
    }

    /// Each part's centroids.
    fn books(&self) -> impl Iterator<Item = &[f32]> {
        // At most the length of the codebook, so it cannot wrap.
        self.codebook
            .chunks_exact(self.centroids.wrapping_mul(self.width))
    }

    /// Appends the codes of `data`, whole vectors one after the other, to
    /// `out`. Of two centroids equally near, the lower number is taken.
    /// `None`, with `out` unchanged, when `data` is not whole vectors.
    #[must_use]
    pub fn encode(&self, data: &[f32], out: &mut Vec<u8>) -> Option<()> {
        if !data.len().is_multiple_of(self.dim()) {
            return None;
        }
        out.reserve(data.chunks_exact(self.width).len());
        for vector in data.chunks_exact(self.dim()) {
            for (part, book) in vector.chunks_exact(self.width).zip(self.books()) {
                out.push(nearest(part, book));
            }
        }
        Some(())
    }

    /// The vector that a code stands for. `None` when the code has another
    /// length or names a centroid that does not exist.
    #[must_use]
    pub fn decode(&self, code: &[u8]) -> Option<Vec<f32>> {
        if code.len() != self.subspaces {
            return None;
        }
        let mut out = Vec::with_capacity(self.dim());
        for (&c, book) in code.iter().zip(self.books()) {
            out.extend(book.chunks_exact(self.width).nth(usize::from(c))?);
        }
        Some(out)
    }

    /// The table that estimates the **squared** L2 distance to `query`; the
    /// smallest estimate is the nearest. `None` when `query` has another
    /// length or a value that is not finite.
    #[must_use]
    pub fn l2_table(&self, query: &[f32]) -> Option<DistanceTable> {
        self.table(query, f32::INFINITY, |q, c| (q - c) * (q - c))
    }

    /// The table that estimates the inner product with `query`; the largest
    /// estimate is the nearest. `None` as for [`Self::l2_table`].
    #[must_use]
    pub fn inner_product_table(&self, query: &[f32]) -> Option<DistanceTable> {
        self.table(query, f32::NEG_INFINITY, |q, c| q * c)
    }

    fn table(
        &self,
        query: &[f32],
        worst: f32,
        term: impl Fn(f64, f64) -> f64,
    ) -> Option<DistanceTable> {
        if query.len() != self.dim() || !query.iter().all(|v| v.is_finite()) {
            return None;
        }
        let parts = query
            .chunks_exact(self.width)
            .zip(self.books())
            .map(|(part, book)| {
                // A code no centroid has (a damaged file) stays at `worst`.
                let mut row = [worst; MAX_CENTROIDS];
                for (slot, centroid) in row.iter_mut().zip(book.chunks_exact(self.width)) {
                    let sum = part
                        .iter()
                        .zip(centroid)
                        .map(|(&q, &c)| term(f64::from(q), f64::from(c)))
                        .sum();
                    *slot = self.bounded(sum);
                }
                row
            })
            .collect();
        Some(DistanceTable { parts })
    }

    /// `sum` as a float small enough that adding one per part cannot
    /// overflow, so an estimate is never infinite minus infinite.
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "clamped to the range of f32 first; the value is an estimate"
    )]
    fn bounded(&self, sum: f64) -> f32 {
        let limit = f64::from(f32::MAX) / (2.0 * self.subspaces as f64);
        sum.clamp(-limit, limit) as f32
    }
}

/// The number of the centroid in `book` nearest to `part`.
fn nearest(part: &[f32], book: &[f32]) -> u8 {
    // In f64: a squared distance of finite floats can pass the range of f32.
    let mut best = (0_u8, f64::INFINITY);
    for (number, centroid) in (0..=u8::MAX).zip(book.chunks_exact(part.len())) {
        let distance = part
            .iter()
            .zip(centroid)
            .map(|(x, c)| {
                let d = f64::from(*x) - f64::from(*c);
                d * d
            })
            .sum();
        if distance < best.1 {
            best = (number, distance);
        }
    }
    best.0
}

/// The distance of each part of one query to each centroid.
#[derive(Debug, Clone, PartialEq)]
pub struct DistanceTable {
    parts: Vec<[f32; MAX_CENTROIDS]>,
}

impl DistanceTable {
    /// Appends the estimate for each of `codes`, whole codes one after the
    /// other, to `out`. A code that names a centroid that does not exist gets
    /// the worst estimate there is (infinite), never a wrong good one.
    /// `None`, with `out` unchanged, when `codes` is not whole codes.
    #[must_use]
    pub fn estimate(&self, codes: &[u8], out: &mut Vec<f32>) -> Option<()> {
        if !codes.len().is_multiple_of(self.parts.len()) {
            return None;
        }
        out.extend(codes.chunks_exact(self.parts.len()).map(|code| {
            code.iter()
                .zip(&self.parts)
                .map(|(&c, row)| row[usize::from(c)])
                .sum::<f32>()
        }));
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use super::*;

    #[test]
    fn nearest_orders_distances_past_the_range_of_f32() {
        // Both squared distances are past `f32::MAX`; the second centroid is the nearer one.
        assert_eq!(nearest(&[3e19], &[-3e19, -1e19]), 1);
    }

    /// Two parts of two floats; three centroids each.
    fn small() -> ProductQuantizer {
        let first = [0.0, 0.0, 1.0, 0.0, 0.0, 2.0];
        let second = [5.0, 5.0, -1.0, 0.0, 3.0, 3.0];
        ProductQuantizer::new(4, 2, 3, [first, second].concat()).unwrap()
    }

    #[test]
    fn encodes_each_part_to_its_nearest_centroid() {
        let pq = small();
        let mut codes = vec![9];
        pq.encode(&[0.9, 0.1, 3.2, 2.9, 0.0, 1.9, -4.0, 0.0], &mut codes)
            .unwrap();
        assert_eq!(codes, [9, 1, 2, 2, 1]);
        assert_eq!(pq.decode(&[1, 2]).unwrap(), [1.0, 0.0, 3.0, 3.0]);
        // Half way between centroids 0 and 1 of the first part.
        codes.clear();
        pq.encode(&[0.5, 0.0, 5.0, 5.0], &mut codes).unwrap();
        assert_eq!(codes, [0, 0]);
    }

    #[test]
    fn an_estimate_is_the_distance_to_the_decoded_vector() {
        let pq = small();
        let query = [0.5, -1.5, 2.0, 4.0];
        let l2 = pq.l2_table(&query).unwrap();
        let ip = pq.inner_product_table(&query).unwrap();
        for a in 0..3 {
            for b in 0..3 {
                let v = pq.decode(&[a, b]).unwrap();
                let pairs = || query.iter().zip(&v);
                let mut got = Vec::new();
                l2.estimate(&[a, b], &mut got).unwrap();
                ip.estimate(&[a, b], &mut got).unwrap();
                // Every value here is a multiple of 1/4, so the sums are exact.
                let want_l2: f32 = pairs().map(|(q, x)| (q - x) * (q - x)).sum();
                let want_ip: f32 = pairs().map(|(q, x)| q * x).sum();
                assert_eq!(got, [want_l2, want_ip], "code {a}, {b}");
            }
        }
    }

    #[test]
    fn a_code_without_a_centroid_is_never_a_candidate() {
        let pq = small();
        let mut got = Vec::new();
        let query = [0.0; 4];
        pq.l2_table(&query)
            .unwrap()
            .estimate(&[0, 3, 255, 255], &mut got)
            .unwrap();
        pq.inner_product_table(&query)
            .unwrap()
            .estimate(&[3, 0], &mut got)
            .unwrap();
        assert_eq!(got, [f32::INFINITY, f32::INFINITY, f32::NEG_INFINITY]);
        assert_eq!(pq.decode(&[0, 3]), None);
    }

    #[test]
    fn huge_values_give_a_finite_estimate() {
        let pq = ProductQuantizer::new(2, 2, 1, vec![f32::MAX, f32::MAX]).unwrap();
        let query = [f32::MAX, -f32::MAX];
        let mut got = Vec::new();
        pq.l2_table(&query)
            .unwrap()
            .estimate(&[0, 0], &mut got)
            .unwrap();
        pq.inner_product_table(&query)
            .unwrap()
            .estimate(&[0, 0], &mut got)
            .unwrap();
        assert!(got.iter().all(|d| d.is_finite()), "{got:?}");
    }

    #[test]
    fn refuses_shapes_that_do_not_fit() {
        let ok = vec![0.0; 8];
        assert!(ProductQuantizer::new(4, 2, 2, ok.clone()).is_some());
        for (dim, subspaces, centroids) in [
            (4, 0, 2),
            (4, 3, 2),
            (0, 2, 2),
            (4, 8, 2),
            (4, 2, 0),
            (4, 2, 3),
            (usize::MAX, 1, 2),
        ] {
            assert_eq!(
                ProductQuantizer::new(dim, subspaces, centroids, ok.clone()),
                None,
                "{dim} {subspaces} {centroids}"
            );
        }
        assert_eq!(ProductQuantizer::new(1, 1, 257, vec![0.0; 257]), None);
        assert!(ProductQuantizer::new(1, 1, 256, vec![0.0; 256]).is_some());
        assert_eq!(ProductQuantizer::new(1, 1, 1, vec![f32::NAN]), None);

        let pq = small();
        let mut codes = vec![7];
        assert_eq!(pq.encode(&[0.0; 5], &mut codes), None);
        assert_eq!(codes, [7]);
        assert_eq!(pq.decode(&[0]), None);
        assert_eq!(pq.l2_table(&[0.0; 3]), None);
        assert_eq!(pq.l2_table(&[0.0, 0.0, f32::INFINITY, 0.0]), None);
        let table = pq.l2_table(&[0.0; 4]).unwrap();
        assert_eq!(table.estimate(&[0, 0, 0], &mut Vec::new()), None);
    }

    #[test]
    fn trains_each_part_on_its_own_values() {
        // Stands in for the clustering: the first vectors are the centroids.
        let first = |values: &[f32], width: usize, k: usize| {
            Ok::<_, Infallible>(values[..k * width].to_vec())
        };
        let data = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 0.0, 0.0, 0.0, 0.0];
        let pq = ProductQuantizer::train(&data, 4, 2, 2, first)
            .unwrap()
            .unwrap();
        assert_eq!(pq.codebook(), [1.0, 2.0, 5.0, 6.0, 3.0, 4.0, 7.0, 8.0]);
        let mut codes = Vec::new();
        pq.encode(&data[..8], &mut codes).unwrap();
        assert_eq!(codes, [0, 0, 1, 1]);

        assert_eq!(ProductQuantizer::train(&data, 5, 1, 2, first), Ok(None));
        assert_eq!(ProductQuantizer::train(&[], 4, 2, 2, first), Ok(None));
        let short = |_: &[f32], _: usize, _: usize| Ok::<_, Infallible>(vec![0.0]);
        assert_eq!(ProductQuantizer::train(&data, 4, 2, 2, short), Ok(None));
        let fails = |_: &[f32], _: usize, _: usize| Err("stopped");
        assert_eq!(
            ProductQuantizer::train(&data, 4, 2, 2, fails),
            Err("stopped")
        );
    }
}
