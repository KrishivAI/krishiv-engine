// SPDX-License-Identifier: Apache-2.0
//! The box that holds a set of geometry or geography values, as a table format's column bounds
//! need it.

use super::{SpatialKind, Visit, split_type, walk};
use crate::error::Result;

/// One corner of a [`BoundingBox`]; `z` and `m` are `None` when no value had one.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Corner {
    /// X, or the longitude in degrees.
    pub x: f64,
    /// Y, or the latitude in degrees.
    pub y: f64,
    /// Z.
    pub z: Option<f64>,
    /// M.
    pub m: Option<f64>,
}

/// The smallest box around the values [added](Self::add) to it.
///
/// NaN ordinates (an empty point) are skipped, each dimension on its own. The edges of a
/// geometry are straight, so its vertices bound it. Those of a geography follow the sphere and
/// can leave the box of their ends, so a geography line or polygon leaves the set without a box;
/// points always have one.
///
/// ```
/// use krishiv_types::geo::{BoundingBox, SpatialKind};
///
/// let point = |x: f64, y: f64| {
///     [&[1, 1, 0, 0, 0][..], &x.to_le_bytes(), &y.to_le_bytes()].concat()
/// };
/// let mut b = BoundingBox::new(SpatialKind::Geometry);
/// assert!(b.corners().is_none());
/// b.add(&point(1.0, 5.0)).unwrap();
/// b.add(&point(3.0, 2.0)).unwrap();
/// let (min, max) = b.corners().unwrap();
/// assert_eq!((min.x, min.y, max.x, max.y), (1.0, 2.0, 3.0, 5.0));
/// assert_eq!(min.z, None);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct BoundingBox {
    kind: SpatialKind,
    /// The lowest and highest X, Y, Z and M so far.
    ranges: [Option<(f64, f64)>; 4],
    /// Whether a value may reach outside `ranges`.
    unknown: bool,
}

impl BoundingBox {
    /// An empty box for values of `kind`.
    #[must_use]
    pub fn new(kind: SpatialKind) -> Self {
        Self {
            kind,
            ranges: [None; 4],
            unknown: false,
        }
    }

    /// Widens the box to hold the value `wkb`.
    ///
    /// # Errors
    /// `WKB_PARSE_ERROR` when `wkb` is not a valid value; the set has no box from then on.
    pub fn add(&mut self, wkb: &[u8]) -> Result<()> {
        if self.unknown {
            return Ok(());
        }
        let mut v = Ordinates {
            bounds: self,
            dims: &[],
            next: 0,
            curved: false,
        };
        let walked = walk(wkb, v.bounds.kind, &mut v);
        self.unknown |= walked.is_err();
        walked
    }

    /// The lowest and the highest corner; `None` when no value had an X or none a Y, or when the
    /// box of the values is not known.
    #[must_use]
    pub fn corners(&self) -> Option<(Corner, Corner)> {
        let [x, y, z, m] = self.ranges;
        let (x, y) = (x?, y?);
        let corner = |of: fn((f64, f64)) -> f64| Corner {
            x: of(x),
            y: of(y),
            z: z.map(of),
            m: m.map(of),
        };
        (!self.unknown).then(|| (corner(|r| r.0), corner(|r| r.1)))
    }
}

/// Adds the ordinates of one value to a box.
struct Ordinates<'a> {
    bounds: &'a mut BoundingBox,
    /// The dimension of each ordinate of a point: indexes into `ranges`.
    dims: &'static [usize],
    /// The place in `dims` of the next ordinate.
    next: usize,
    /// Whether the points are joined by edges of a sphere.
    curved: bool,
}

impl Visit for Ordinates<'_> {
    fn header(&mut self, code: u32) {
        self.dims = match code / 1000 {
            0 => &[0, 1],
            1 => &[0, 1, 2],
            2 => &[0, 1, 3],
            _ => &[0, 1, 2, 3],
        };
        self.next = 0;
        self.curved = self.bounds.kind == SpatialKind::Geography
            && split_type(code).is_some_and(|(base, _)| base != super::POINT);
    }

    fn count(&mut self, _: u32) {}

    fn ordinate(&mut self, bits: u64) {
        // An empty line has no ordinates and bounds nothing.
        self.bounds.unknown |= self.curved;
        let v = f64::from_bits(bits);
        if !v.is_nan()
            && let Some(range) = self
                .dims
                .get(self.next)
                .and_then(|d| self.bounds.ranges.get_mut(*d))
        {
            let (low, high) = range.unwrap_or((v, v));
            *range = Some((low.min(v), high.max(v)));
        }
        self.next = (self.next + 1) % self.dims.len().max(1);
    }
}
