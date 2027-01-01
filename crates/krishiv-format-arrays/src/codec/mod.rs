// SPDX-License-Identifier: Apache-2.0
//! The codecs of a chunk, in the order that decodes it: bytes to bytes, bytes
//! to elements, then the order of the dimensions.

mod shard;
mod stage;

use krishiv_io::{FormatError, FormatResult};
use serde_json::{Map, Value};

pub use self::shard::{ShardIndex, Sharding};
pub(crate) use self::stage::Stage;
use crate::assemble::{ArrayBuilder, element_count};
use crate::dtype::ElementType;
use crate::elements::Elements;
use crate::error::{bad_chunk, bad_metadata, printable, too_large, unsupported};
use crate::json;

/// Room an encoded stage may take beyond twice the decoded size (checksums,
/// frame headers, incompressible data).
const STAGE_SLACK: usize = 64 * 1024;
/// Most codecs one array may chain.
pub(crate) const MAX_CODECS: usize = 32;

/// How bytes become elements.
#[derive(Debug, Clone)]
pub(crate) enum Serializer {
    /// Values of one size, back to back.
    Fixed {
        /// Whether the stored values are big-endian.
        big_endian: bool,
    },
    /// `vlen-utf8` and `vlen-bytes`: a count, then a length before each value.
    Variable,
    /// `sharding_indexed`: chunks inside the chunk.
    Sharded(Box<Sharding>),
}

/// The codecs of one array, with its element type and fill value.
#[derive(Debug, Clone)]
pub struct CodecChain {
    element: ElementType,
    fill: Vec<u8>,
    /// Dimension orders, in the order they were applied when encoding.
    transposes: Vec<Vec<usize>>,
    serializer: Serializer,
    /// In the order they were applied when encoding.
    stages: Vec<Stage>,
}

impl CodecChain {
    /// A chain of parts that are already checked.
    pub(crate) fn new(
        element: ElementType,
        fill: Vec<u8>,
        transposes: Vec<Vec<usize>>,
        serializer: Serializer,
        stages: Vec<Stage>,
    ) -> Self {
        Self {
            element,
            fill,
            transposes,
            serializer,
            stages,
        }
    }

    /// The `codecs` list of V3 metadata, for chunks of `shape`.
    pub(crate) fn from_v3(
        codecs: &Value,
        element: &ElementType,
        fill: &[u8],
        shape: &[u64],
    ) -> FormatResult<Self> {
        Self::from_v3_at(codecs, element, fill, shape, 0)
    }

    /// [`Self::from_v3`] inside `depth` shards.
    fn from_v3_at(
        codecs: &Value,
        element: &ElementType,
        fill: &[u8],
        shape: &[u64],
        depth: usize,
    ) -> FormatResult<Self> {
        let list = codecs
            .as_array()
            .ok_or_else(|| bad_metadata("the Zarr `codecs` are not a list"))?;
        if list.len() > MAX_CODECS {
            return Err(unsupported(format!("more than {MAX_CODECS} Zarr codecs")));
        }
        let mut shape = shape.to_vec();
        let mut transposes = Vec::new();
        let mut serializer = None;
        let mut stages = Vec::new();
        for codec in list {
            let (name, config) = json::named("codecs", codec)?;
            let to_bytes = match name {
                "transpose" => {
                    if serializer.is_some() {
                        return Err(bad_metadata("a Zarr `transpose` comes after the bytes"));
                    }
                    let order = transpose_order(&config, shape.len())?;
                    shape = permute(&shape, &order);
                    transposes.push(order);
                    continue;
                }
                "bytes" => {
                    if element.size().is_none() {
                        return Err(bad_metadata("`bytes` cannot hold variable-length values"));
                    }
                    let big_endian = big_endian(&config, element.swap_width() > 1)?;
                    Serializer::Fixed { big_endian }
                }
                "vlen-utf8" if *element == ElementType::String => Serializer::Variable,
                "vlen-bytes" if *element == ElementType::Bytes => Serializer::Variable,
                "sharding_indexed" => {
                    let sharding = Sharding::from_v3(&config, element, fill, &shape, depth)?;
                    Serializer::Sharded(Box::new(sharding))
                }
                _ => {
                    if serializer.is_none() {
                        // Name an unknown codec before the misplaced one.
                        Stage::from_v3(name)?;
                        return Err(bad_metadata(format!(
                            "the Zarr codec `{}` comes before the values are bytes",
                            printable(name)
                        )));
                    }
                    stages.push(Stage::from_v3(name)?);
                    continue;
                }
            };
            if serializer.replace(to_bytes).is_some() {
                return Err(bad_metadata("two Zarr codecs turn the values into bytes"));
            }
        }
        let serializer =
            serializer.ok_or_else(|| bad_metadata("no Zarr codec turns the values into bytes"))?;
        Ok(Self::new(
            element.clone(),
            fill.to_vec(),
            transposes,
            serializer,
            stages,
        ))
    }

    /// The type of the decoded elements.
    #[must_use]
    pub fn element(&self) -> &ElementType {
        &self.element
    }

    /// One element as missing chunks hold it, little-endian.
    #[must_use]
    pub fn fill(&self) -> &[u8] {
        &self.fill
    }

    /// The sharding, when single inner chunks can be read from the store: no
    /// other codec changes the shard's bytes or the order of its dimensions.
    #[must_use]
    pub fn sharding(&self) -> Option<&Sharding> {
        match &self.serializer {
            Serializer::Sharded(s) if self.stages.is_empty() && self.transposes.is_empty() => {
                Some(s)
            }
            _ => None,
        }
    }

    /// The elements of a chunk of `shape` that the store does not hold.
    ///
    /// # Errors
    /// The chunk takes more than `limit` bytes, counted as by
    /// [`Self::decode`].
    pub fn missing(&self, shape: &[u64], limit: usize) -> FormatResult<Elements> {
        let (shape, _) = self.checked_shape(shape, self.fill.len(), limit)?;
        ArrayBuilder::new(shape, self.element.size(), self.fill.clone())?.finish()
    }

    /// The elements of the stored chunk `bytes` of `shape`, in C order.
    ///
    /// # Errors
    /// The chunk is damaged, or decodes to more than `limit` bytes. Values of
    /// any length count with one offset each. Joining the chunks of a shard
    /// takes more for a while: what is decoded is there up to three times.
    pub fn decode(&self, bytes: &[u8], shape: &[u64], limit: usize) -> FormatResult<Elements> {
        self.decode_with(bytes, shape, limit, limit)
    }

    /// [`Self::decode`], where variable-length values may add up to `payload`
    /// bytes: what a shard has left of its own limit.
    fn decode_with(
        &self,
        bytes: &[u8],
        shape: &[u64],
        limit: usize,
        payload: usize,
    ) -> FormatResult<Elements> {
        let (shape, total) = self.checked_shape(shape, 0, limit)?;
        let size = self.element.size().map(|_| total);
        // The offsets and the values share one limit.
        let payload = payload.min(limit.saturating_sub(total));
        if self.transposes.iter().any(|o| o.len() != shape.len()) {
            return Err(bad_chunk("a Zarr chunk does not have the array's rank"));
        }
        let cap = match (&self.serializer, size) {
            (Serializer::Fixed { .. }, Some(size)) => size.saturating_mul(2),
            _ => limit.saturating_mul(2),
        };
        let cap = cap.saturating_add(STAGE_SLACK);
        let mut decoded = None;
        for (i, stage) in self.stages.iter().enumerate().rev() {
            let input = decoded.as_deref().unwrap_or(bytes);
            // The last stage to decode gives the values themselves.
            let cap = match (&self.serializer, size) {
                (Serializer::Fixed { .. }, Some(size)) if i == 0 => size,
                _ => cap,
            };
            decoded = Some(stage.decode(input, cap)?);
        }
        let mut stored_shape = shape;
        for order in &self.transposes {
            stored_shape = permute(&stored_shape, order);
        }
        let mut elements = match &self.serializer {
            Serializer::Fixed { big_endian } => {
                // Checked before the copy: a stored chunk can have any length.
                let len = decoded.as_deref().unwrap_or(bytes).len();
                if Some(len) != size {
                    return Err(bad_chunk(format!(
                        "a Zarr chunk has {len} bytes of values, not {}",
                        size.unwrap_or(0)
                    )));
                }
                let mut values = decoded.unwrap_or_else(|| bytes.to_vec());
                let width = self.element.swap_width();
                if *big_endian && width > 1 {
                    values.chunks_exact_mut(width).for_each(<[u8]>::reverse);
                }
                Elements::Fixed(values)
            }
            Serializer::Variable => {
                let count = element_count(&stored_shape);
                let values = variable(decoded.as_deref().unwrap_or(bytes), count, payload);
                let values = values.map_err(|e| match e {
                    FormatError::ChunkTooLarge { .. } => too_large("vlen", limit),
                    other => other,
                })?;
                if self.element == ElementType::String {
                    check_utf8(&values)?;
                }
                values
            }
            Serializer::Sharded(sharding) => {
                let input = decoded.as_deref().unwrap_or(bytes);
                sharding.decode(input, &stored_shape, limit, payload)?
            }
        };
        for order in self.transposes.iter().rev() {
            (elements, stored_shape) = untranspose(elements, &stored_shape, order)?;
        }
        Ok(elements)
    }

    /// `shape` in memory lengths, and its decoded bytes. An element of any
    /// length takes its offset and `value` bytes.
    fn checked_shape(
        &self,
        shape: &[u64],
        value: usize,
        limit: usize,
    ) -> FormatResult<(Vec<usize>, usize)> {
        let too_large = || too_large("zarr", limit);
        let shape: Vec<usize> = shape
            .iter()
            .map(|n| usize::try_from(*n).ok())
            .collect::<Option<_>>()
            .ok_or_else(too_large)?;
        let width = (self.element.size()).unwrap_or(value.saturating_add(size_of::<usize>()));
        let size = element_count(&shape)
            .and_then(|n| n.checked_mul(width))
            .filter(|n| *n <= limit)
            .ok_or_else(too_large)?;
        Ok((shape, size))
    }
}

/// `shape` with its dimensions in `order`.
fn permute<T: Copy>(shape: &[T], order: &[usize]) -> Vec<T> {
    order
        .iter()
        .filter_map(|d| shape.get(*d).copied())
        .collect()
}

/// The `order` of a `transpose`: every dimension once.
fn transpose_order(config: &Map<String, Value>, rank: usize) -> FormatResult<Vec<usize>> {
    let order = json::lengths("order", json::member(config, "order")?)?;
    let bad = || bad_metadata("the `order` of a Zarr `transpose` is not a permutation");
    let order: Vec<usize> = order
        .iter()
        .map(|d| usize::try_from(*d).ok())
        .collect::<Option<_>>()
        .ok_or_else(bad)?;
    let mut sorted = order.clone();
    sorted.sort_unstable();
    if !sorted.into_iter().eq(0..rank) {
        return Err(bad());
    }
    Ok(order)
}

/// The `endian` of a `bytes` codec, which it must have when `needed`.
fn big_endian(config: &Map<String, Value>, needed: bool) -> FormatResult<bool> {
    match config.get("endian").map(Value::as_str) {
        Some(Some("little")) => Ok(false),
        Some(Some("big")) => Ok(true),
        None if !needed => Ok(false),
        _ => Err(bad_metadata("the Zarr `bytes` codec has no valid `endian`")),
    }
}

/// The values of a `vlen-utf8` or `vlen-bytes` chunk.
fn variable(src: &[u8], count: Option<usize>, limit: usize) -> FormatResult<Elements> {
    let bad = || bad_chunk("a Zarr chunk of variable-length values is damaged");
    let next = |src: &mut &[u8]| {
        let (head, tail) = src.split_first_chunk::<4>()?;
        *src = tail;
        usize::try_from(u32::from_le_bytes(*head)).ok()
    };
    let mut rest = src;
    let count = next(&mut rest)
        .filter(|n| Some(*n) == count)
        .ok_or_else(bad)?;
    // Each value has a 4-byte length, so `count` is no larger than the chunk.
    if rest.len() / 4 < count {
        return Err(bad());
    }
    let mut offsets = Vec::with_capacity(count + 1);
    let mut bytes = Vec::with_capacity((rest.len() - 4 * count).min(limit));
    offsets.push(0);
    for _ in 0..count {
        let len = next(&mut rest).ok_or_else(bad)?;
        let (value, tail) = rest.split_at_checked(len).ok_or_else(bad)?;
        if value.len() > limit - bytes.len() {
            return Err(too_large("vlen", limit));
        }
        bytes.extend_from_slice(value);
        offsets.push(bytes.len());
        rest = tail;
    }
    if !rest.is_empty() {
        return Err(bad());
    }
    Ok(Elements::Variable { offsets, bytes })
}

/// Refuses `values` of which one is not UTF-8.
fn check_utf8(values: &Elements) -> FormatResult<()> {
    let Elements::Variable { offsets, bytes } = values else {
        return Ok(());
    };
    let text = |w: &[usize]| match w {
        [from, to] => bytes
            .get(*from..*to)
            .is_some_and(|v| std::str::from_utf8(v).is_ok()),
        _ => false,
    };
    if offsets.windows(2).all(text) {
        Ok(())
    } else {
        Err(bad_chunk("a Zarr string is not UTF-8"))
    }
}

/// Undoes a `transpose`: `stored`, of `shape`, has dimension `order[i]` of the
/// result at place `i`. Returns the result and its shape.
fn untranspose(
    stored: Elements,
    shape: &[usize],
    order: &[usize],
) -> FormatResult<(Elements, Vec<usize>)> {
    let bad = || bad_chunk("a transposed Zarr chunk does not have the chunk's shape");
    let count = element_count(shape).ok_or_else(bad)?;
    let mut out_shape = vec![0; shape.len()];
    for (d, n) in order.iter().zip(shape) {
        *out_shape.get_mut(*d).ok_or_else(bad)? = *n;
    }
    if count == 0 {
        return Ok((stored, out_shape));
    }
    // How far one step along each result dimension moves in `stored`.
    let mut steps = vec![0; shape.len()];
    let mut step = 1;
    for (d, n) in order.iter().zip(shape).rev() {
        *steps.get_mut(*d).ok_or_else(bad)? = step;
        step *= n;
    }
    let mut at = vec![0_usize; shape.len()];
    let mut places = std::iter::from_fn(|| {
        let place = at
            .iter()
            .zip(&steps)
            .map(|(i, step)| i * step)
            .sum::<usize>();
        crate::grid::advance(&mut at, &out_shape);
        Some(place)
    })
    .take(count);
    let elements = match stored {
        Elements::Fixed(bytes) => {
            let size = bytes.len() / count;
            let mut out = Vec::with_capacity(bytes.len());
            places
                .try_for_each(|p| {
                    out.extend_from_slice(bytes.get(p * size..(p + 1) * size)?);
                    Some(())
                })
                .ok_or_else(bad)?;
            Elements::Fixed(out)
        }
        Elements::Variable { offsets, bytes } => {
            let mut out = Vec::with_capacity(bytes.len());
            let mut out_offsets = Vec::with_capacity(offsets.len());
            out_offsets.push(0);
            places
                .try_for_each(|p| {
                    out.extend_from_slice(bytes.get(*offsets.get(p)?..*offsets.get(p + 1)?)?);
                    out_offsets.push(out.len());
                    Some(())
                })
                .ok_or_else(bad)?;
            Elements::Variable {
                offsets: out_offsets,
                bytes: out,
            }
        }
    };
    Ok((elements, out_shape))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{CodecChain, Elements, MAX_CODECS, untranspose, variable};
    use crate::dtype::ElementType;

    fn chain(codecs: &serde_json::Value, shape: &[u64]) -> krishiv_io::FormatResult<CodecChain> {
        CodecChain::from_v3(codecs, &ElementType::Int16, &[7, 0], shape)
    }

    #[test]
    fn bytes_and_transpose() {
        let codecs = json!([
            {"name": "transpose", "configuration": {"order": [1, 0]}},
            {"name": "bytes", "configuration": {"endian": "big"}}
        ]);
        let c = chain(&codecs, &[2, 3]).unwrap();
        // [[0, 1, 2], [3, 4, 5]] stored by column.
        let stored = [0, 0, 0, 3, 0, 1, 0, 4, 0, 2, 0, 5];
        let want = Elements::Fixed(vec![0, 0, 1, 0, 2, 0, 3, 0, 4, 0, 5, 0]);
        assert_eq!(c.decode(&stored, &[2, 3], 12).unwrap(), want);
        assert!(c.decode(&stored, &[2, 3], 11).is_err());
        assert!(c.decode(&stored[1..], &[2, 3], 12).is_err());
        assert_eq!(
            c.missing(&[1, 2], 4).unwrap(),
            Elements::Fixed(vec![7, 0, 7, 0])
        );
    }

    #[test]
    fn three_dimensions_transpose_back() {
        // Shape (2, 3, 4) stored in the order (2, 0, 1).
        let value = |i, j, k| u8::try_from(12 * i + 4 * j + k).unwrap();
        let mut stored = Vec::new();
        for k in 0..4 {
            for i in 0..2 {
                for j in 0..3 {
                    stored.push(value(i, j, k));
                }
            }
        }
        let got = untranspose(Elements::Fixed(stored), &[4, 2, 3], &[2, 0, 1]).unwrap();
        assert_eq!(got, (Elements::Fixed((0..24).collect()), vec![2, 3, 4]));
    }

    #[test]
    fn chains_that_make_no_sense_are_refused() {
        let bytes = json!({"name": "bytes", "configuration": {"endian": "little"}});
        for codecs in [
            json!([]),
            json!(["bytes"]),
            json!([bytes, bytes]),
            json!([bytes, "vlen-utf8"]),
            json!(["zstd", bytes]),
            json!([bytes, {"name": "someones.codec"}]),
            json!([bytes, {"name": "transpose", "configuration": {"order": [0]}}]),
            json!([{"name": "transpose", "configuration": {"order": [1]}}, bytes]),
        ] {
            assert!(chain(&codecs, &[2]).is_err(), "{codecs}");
        }
    }

    #[test]
    fn variable_length_values() {
        let src = [2, 0, 0, 0, 1, 0, 0, 0, b'a', 0, 0, 0, 0];
        let want = Elements::Variable {
            offsets: vec![0, 1, 1],
            bytes: vec![b'a'],
        };
        assert_eq!(variable(&src, Some(2), 9).unwrap(), want);
        assert_eq!(variable(&src, Some(2), 1).unwrap(), want);
        assert!(variable(&src, Some(2), 0).is_err());
        assert!(variable(&src, Some(3), 9).is_err());
        assert!(variable(&src[..12], Some(2), 9).is_err());
        assert!(variable(&[255; 8], Some(0xffff_ffff), 9).is_err());
        assert!(variable(&[&src[..], &[0]].concat(), Some(2), 9).is_err());
    }

    #[test]
    fn strings_are_utf8_and_shapes_have_the_rank() {
        let codecs = json!(["vlen-utf8"]);
        let c = CodecChain::from_v3(&codecs, &ElementType::String, &[], &[1]).unwrap();
        assert!(c.decode(&[1, 0, 0, 0, 1, 0, 0, 0, b'a'], &[1], 9).is_ok());
        assert!(c.decode(&[1, 0, 0, 0, 1, 0, 0, 0, 0xff], &[1], 9).is_err());
        let codecs = json!([{"name": "transpose", "configuration": {"order": [1, 0]}},
            {"name": "bytes", "configuration": {"endian": "little"}}]);
        let c = chain(&codecs, &[2, 2]).unwrap();
        assert!(c.decode(&[0; 8], &[2, 2, 1], 8).is_err());
    }

    #[test]
    fn long_chains_are_refused() {
        for (stages, fits) in [(MAX_CODECS - 1, true), (MAX_CODECS, false)] {
            let mut codecs = vec![json!({"name": "bytes", "configuration": {"endian": "little"}})];
            codecs.resize(stages + 1, json!("crc32c"));
            assert_eq!(chain(&json!(codecs), &[2]).is_ok(), fits, "{stages}");
        }
    }

    #[test]
    fn a_fixed_chunk_has_exactly_its_size() {
        let c = CodecChain::from_v3(&json!(["bytes"]), &ElementType::UInt8, &[0], &[2]).unwrap();
        assert!(c.decode(&[1, 2], &[2], 2).is_ok());
        assert!(c.decode(&[1], &[2], 2).is_err());
        assert!(c.decode(&[1, 2, 3], &[2], 2).is_err());
    }
}
