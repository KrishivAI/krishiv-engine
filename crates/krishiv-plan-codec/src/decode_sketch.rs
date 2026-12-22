// SPDX-License-Identifier: Apache-2.0
//! The wire form of the HLL and Theta sketch aggregates, checked on decode (`hll_sketch_agg`, `hll_union_agg`,
//! `theta_sketch_agg`, `theta_union_agg`, `theta_intersection_agg`).

use krishiv_exec::aggregate::AggregateFunction;
use krishiv_exec::aggregate::KllType;

use crate::error::{Result, corrupt};
use crate::proto as pb;

/// An `hll_sketch_agg` (`sketch`: `hll_precision` is its lgConfigK, in `4..=21`) or `hll_union_agg` (`hll_precision`
/// is 0 or 1) function from its wire form.
pub(crate) fn hll_sketch_function(
    a: &pb::AggregateExpr,
    sketch: bool,
) -> Result<AggregateFunction> {
    let bad = || corrupt("an HLL sketch aggregate of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
    {
        return Err(bad());
    }
    if sketch {
        match u8::try_from(a.hll_precision) {
            Ok(lg_k) if (4..=21).contains(&lg_k) => Ok(AggregateFunction::HllSketchAgg { lg_k }),
            _ => Err(bad()),
        }
    } else {
        match a.hll_precision {
            0 | 1 => Ok(AggregateFunction::HllUnionAgg {
                allow_different: a.hll_precision == 1,
            }),
            _ => Err(bad()),
        }
    }
}

/// A `count_min_sketch` from its wire form: a shape whose serialized sketch fits a `binary` value.
pub(crate) fn count_min_function(a: &pb::AggregateExpr) -> Result<AggregateFunction> {
    let (depth, width) = (a.count_min_depth, a.count_min_width);
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
        || a.hll_precision != 0
        || a.histogram_bins != 0
        || !krishiv_exec::aggregate::count_min_shape_fits(depth, width)
    {
        return Err(corrupt("a count_min_sketch aggregate of bad parameters"));
    }
    Ok(AggregateFunction::CountMinSketch {
        depth,
        width,
        seed: a.count_min_seed,
    })
}

/// Which `approx_top_k` aggregate a wire function names.
#[derive(Clone, Copy)]
pub(crate) enum TopKKind {
    /// `approx_top_k`.
    Agg,
    /// `approx_top_k_accumulate`.
    Accumulate,
    /// `approx_top_k_combine`.
    Combine,
}

/// An `approx_top_k` aggregate from its wire form: `top_k` (`approx_top_k` only, at least 1 and at most the size) and
/// `top_k_max_items` (1 to 1000000; -1 for a combine without one).
pub(crate) fn top_k_function(a: &pb::AggregateExpr, kind: TopKKind) -> Result<AggregateFunction> {
    use krishiv_exec::aggregate::VOID_MAX_ITEMS_TRACKED;
    let bad = || corrupt("an approx_top_k aggregate of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
        || a.hll_precision != 0
        || a.histogram_bins != 0
    {
        return Err(bad());
    }
    let (k, max) = (a.top_k, a.top_k_max_items);
    let fits = crate::encode_sketch::top_k_max_fits(max);
    match kind {
        TopKKind::Agg if fits && (1..=max).contains(&k) => {
            Ok(AggregateFunction::ApproxTopK { k, max })
        }
        TopKKind::Accumulate if fits && k == 0 => {
            Ok(AggregateFunction::ApproxTopKAccumulate { max })
        }
        TopKKind::Combine if k == 0 && (fits || max == VOID_MAX_ITEMS_TRACKED) => {
            Ok(AggregateFunction::ApproxTopKCombine {
                max: fits.then_some(max),
            })
        }
        _ => Err(bad()),
    }
}

/// Which Theta aggregate a wire function names.
#[derive(Clone, Copy)]
pub(crate) enum ThetaKind {
    /// `theta_sketch_agg`.
    Sketch,
    /// `theta_union_agg`.
    Union,
    /// `theta_intersection_agg`.
    Intersection,
}

/// A Theta aggregate from its wire form: `hll_precision` is the lgNomEntries in `4..=26` of a sketch or a union,
/// and 0 for an intersection.
pub(crate) fn theta_sketch_function(
    a: &pb::AggregateExpr,
    kind: ThetaKind,
) -> Result<AggregateFunction> {
    let bad = || corrupt("a Theta sketch aggregate of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
    {
        return Err(bad());
    }
    let lg_nom = || match u8::try_from(a.hll_precision) {
        Ok(k) if (4..=26).contains(&k) => Ok(k),
        _ => Err(bad()),
    };
    match kind {
        ThetaKind::Sketch => Ok(AggregateFunction::ThetaSketchAgg { lg_nom: lg_nom()? }),
        ThetaKind::Union => Ok(AggregateFunction::ThetaUnionAgg { lg_nom: lg_nom()? }),
        ThetaKind::Intersection if a.hll_precision == 0 => {
            Ok(AggregateFunction::ThetaIntersectionAgg)
        }
        ThetaKind::Intersection => Err(bad()),
    }
}

/// A KLL aggregate from its wire form: `hll_precision` is the folded `k` in `8..=65535` of a sketch, and of a merge
/// when given (0 when omitted).
pub(crate) fn kll_sketch_function(
    a: &pb::AggregateExpr,
    ty: KllType,
    sketch: bool,
) -> Result<AggregateFunction> {
    let bad = || corrupt("a KLL sketch aggregate of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
    {
        return Err(bad());
    }
    let k = u16::try_from(a.hll_precision)
        .ok()
        .filter(|k| (8..=u16::MAX).contains(k));
    match (sketch, k, a.hll_precision) {
        (true, Some(k), _) => Ok(AggregateFunction::KllSketchAgg { ty, k }),
        (false, Some(k), _) => Ok(AggregateFunction::KllMergeAgg { ty, k: Some(k) }),
        (false, None, 0) => Ok(AggregateFunction::KllMergeAgg { ty, k: None }),
        _ => Err(bad()),
    }
}

/// A Tuple aggregate from its wire form: `hll_precision` is lgNomEntries (4 to 26; 0 for an intersection) plus 256
/// times the mode.
pub(crate) fn tuple_sketch_function(
    a: &pb::AggregateExpr,
    kind: crate::decode_sketch::ThetaKind,
    integer: bool,
) -> Result<AggregateFunction> {
    use krishiv_exec::aggregate::TupleMode as Mode;
    let bad = || corrupt("a Tuple sketch aggregate of bad parameters");
    if !a.percentages.is_empty()
        || a.percentile_array
        || a.percentile_reverse
        || a.percentile_accuracy != 0
        || a.percentile_legacy
    {
        return Err(bad());
    }
    let mode = match a.hll_precision >> 8 {
        0 => Mode::Sum,
        1 => Mode::Min,
        2 => Mode::Max,
        3 => Mode::AlwaysOne,
        _ => return Err(bad()),
    };
    let lg = a.hll_precision & 0xFF;
    let lg_nom = u8::try_from(lg).ok().filter(|k| (4..=26).contains(k));
    match (kind, lg_nom, lg) {
        (ThetaKind::Sketch, Some(lg_nom), _) => Ok(AggregateFunction::TupleSketchAgg {
            integer,
            lg_nom,
            mode,
        }),
        (ThetaKind::Union, Some(lg_nom), _) => Ok(AggregateFunction::TupleUnionAgg {
            integer,
            lg_nom,
            mode,
        }),
        (ThetaKind::Intersection, _, 0) => {
            Ok(AggregateFunction::TupleIntersectionAgg { integer, mode })
        }
        _ => Err(bad()),
    }
}
