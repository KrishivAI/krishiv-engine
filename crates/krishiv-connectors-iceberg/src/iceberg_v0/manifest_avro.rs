// SPDX-License-Identifier: Apache-2.0
//! Manifests of tables with `variant`, `geometry` or `geography` columns. Iceberg writes lower and upper bounds
//! for a shredded variant (a variant object keyed by path), and the format allows them for geometry and
//! geography (a corner point of the bounding box). iceberg-rust 0.11 refuses a bound of any of these fields
//! (`field v is not a primitive type`, `Cannot create geospatial datum from bytes yet`), so the whole manifest
//! would not load. Before iceberg-rust parses a manifest, these types of the table schema in its Avro header
//! are renamed to `binary`: the bounds are then kept as the bytes they are (a rewritten manifest carries them
//! unchanged), and nothing prunes by them, since pruning goes by the table's own schema, where the column
//! still has its type.

use std::borrow::Cow;

use iceberg::spec::Manifest;
use serde_json::Value;

/// The Avro object container magic.
const MAGIC: &[u8] = b"Obj\x01";
/// The header entry holding the table schema as JSON.
const SCHEMA_KEY: &[u8] = b"schema";

/// [`Manifest::parse_avro`], also for a manifest with bounds of `variant`, `geometry` or `geography` columns.
pub(crate) fn parse_avro(bytes: &[u8]) -> iceberg::Result<Manifest> {
    Manifest::parse_avro(&with_binary_bounds(bytes))
}

/// `bytes` with every `variant`, `geometry` and `geography` type of the header's table schema renamed to
/// `binary`; `bytes` itself when there is none, or when the header is not one this reads (iceberg-rust then
/// reports what is wrong).
fn with_binary_bounds(bytes: &[u8]) -> Cow<'_, [u8]> {
    rewritten(bytes).map_or(Cow::Borrowed(bytes), Cow::Owned)
}

fn rewritten(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut at = bytes.strip_prefix(MAGIC)?;
    let mut entries = Vec::new();
    let mut changed = false;
    loop {
        let mut count = long(&mut at)?;
        if count == 0 {
            break;
        }
        if count < 0 {
            // A negative count is followed by the block's size in bytes.
            long(&mut at)?;
            count = count.checked_neg()?;
        }
        for _ in 0..count {
            let key = chunk(&mut at)?;
            let mut value = Cow::Borrowed(chunk(&mut at)?);
            if key == SCHEMA_KEY {
                let mut schema: Value = serde_json::from_slice(&value).ok()?;
                if rename(&mut schema) {
                    value = Cow::Owned(serde_json::to_vec(&schema).ok()?);
                    changed = true;
                }
            }
            entries.push((key, value));
        }
    }
    if !changed {
        return None;
    }
    let mut out = MAGIC.to_vec();
    put_long(&mut out, i64::try_from(entries.len()).ok()?);
    for (key, value) in entries {
        for part in [key, value.as_ref()] {
            put_long(&mut out, i64::try_from(part.len()).ok()?);
            out.extend_from_slice(part);
        }
    }
    put_long(&mut out, 0);
    // The sync marker and the data blocks, as they were.
    out.extend_from_slice(at);
    Some(out)
}

/// Whether iceberg-rust refuses a bound of the type `text`. The geo types may carry parameters, as in
/// `geography(OGC:CRS84, spherical)`.
fn refused_bound(text: &str) -> bool {
    let name = text.split_once('(').map_or(text, |(name, _)| name).trim();
    matches!(name, "variant" | "geometry" | "geography")
}

/// Renames the [refused](refused_bound) types under `v` (a field's `type`, a list's `element`, a map's `key` and `value`);
/// whether there was one. A field's name or doc saying `variant` or `geometry` is left alone, and so is an
/// `initial-default`, which cannot hold a type: a struct default is keyed by field ids, a map default by
/// `keys` and `values`.
fn rename(v: &mut Value) -> bool {
    match v {
        Value::Object(o) => {
            let mut found = false;
            for (k, child) in o.iter_mut() {
                if matches!(k.as_str(), "type" | "element" | "key" | "value")
                    && child.as_str().is_some_and(refused_bound)
                {
                    *child = Value::from("binary");
                    found = true;
                } else {
                    found |= rename(child);
                }
            }
            found
        }
        Value::Array(a) => a.iter_mut().fold(false, |found, c| rename(c) | found),
        _ => false,
    }
}

/// An Avro `long` (zig-zag varint) off the front of `at`.
fn long(at: &mut &[u8]) -> Option<i64> {
    let mut n = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = at.split_first()?;
        *at = rest;
        n |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((n >> 1).cast_signed() ^ -(n & 1).cast_signed());
        }
    }
    None
}

/// An Avro `bytes` or `string` off the front of `at`.
fn chunk<'a>(at: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(long(at)?).ok()?;
    let (head, rest) = at.split_at_checked(len)?;
    *at = rest;
    Some(head)
}

fn put_long(out: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)).cast_unsigned();
    loop {
        let byte = u8::try_from(n & 0x7f).unwrap_or_default();
        n >>= 7;
        if n == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn header(blocks: &[(i64, &[(&str, &str)])]) -> Vec<u8> {
        let mut out = MAGIC.to_vec();
        for (count, entries) in blocks {
            put_long(&mut out, *count);
            if *count < 0 {
                put_long(&mut out, 1);
            }
            for (k, v) in *entries {
                for part in [k, v] {
                    put_long(&mut out, i64::try_from(part.len()).unwrap());
                    out.extend_from_slice(part.as_bytes());
                }
            }
        }
        put_long(&mut out, 0);
        out.extend_from_slice(b"sync and blocks");
        out
    }

    #[test]
    fn longs_round_trip() {
        for v in [0, 1, -1, 63, -64, 64, 1 << 20, i64::MAX, i64::MIN] {
            let mut out = Vec::new();
            put_long(&mut out, v);
            let mut at = out.as_slice();
            assert_eq!(long(&mut at), Some(v));
            assert!(at.is_empty());
        }
        assert_eq!(long(&mut [0x80; 11].as_slice()), None);
    }

    #[test]
    fn variant_types_are_renamed_wherever_they_are_nested() {
        let schema = r#"{"type":"struct","fields":[{"name":"variant","type":"variant","doc":"variant"},
            {"name":"l","type":{"type":"list","element":"variant"}},
            {"name":"m","type":{"type":"map","key":"string","value":"variant"}}]}"#;
        let bytes = header(&[(1, &[("schema", schema)]), (-1, &[("content", "data")])]);
        let got = with_binary_bounds(&bytes);
        let want = schema
            .replace(r#""type":"variant""#, r#""type":"binary""#)
            .replace(r#""element":"variant""#, r#""element":"binary""#)
            .replace(r#""value":"variant""#, r#""value":"binary""#);
        let want: Value = serde_json::from_str(&want).unwrap();
        let want = serde_json::to_string(&want).unwrap();
        assert_eq!(
            got.as_ref(),
            header(&[(2, &[("schema", &want), ("content", "data")])])
        );
    }

    #[test]
    fn geo_types_are_renamed_with_and_without_parameters() {
        for text in [
            "geometry",
            "geometry(EPSG:3857)",
            "geography",
            "geography(OGC:CRS84, spherical)",
        ] {
            let schema =
                |t: &str| json!({"type": "struct", "fields": [{"name": "geometry", "type": t}]});
            let bytes = header(&[(1, &[("schema", &schema(text).to_string())])]);
            let want = header(&[(1, &[("schema", &schema("binary").to_string())])]);
            assert_eq!(with_binary_bounds(&bytes).as_ref(), want, "{text}");
        }
        assert!(!refused_bound("binary") && !refused_bound("geometry_like"));
    }

    #[test]
    fn anything_else_is_handed_on_as_it_is() {
        let plain = header(&[(1, &[("schema", r#"{"type":"struct","fields":[]}"#)])]);
        let not_json = header(&[(1, &[("schema", "{")])]);
        for bytes in [plain.as_slice(), &not_json, b"Obj\x01", b"not avro", b""] {
            assert!(matches!(with_binary_bounds(bytes), Cow::Borrowed(b) if b == bytes));
        }
    }
}
