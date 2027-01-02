// SPDX-License-Identifier: Apache-2.0
//! Zarr V2: `.zarray`, `.zgroup`, `.zattrs` and the consolidated `.zmetadata`.

use std::collections::BTreeMap;

use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use super::{ArrayMeta, GroupMeta, Stored, check_member, check_version};
use crate::codec::{CodecChain, MAX_CODECS, Serializer, Stage};
use crate::dtype::ElementType;
use crate::error::{bad_metadata, unsupported};
use crate::fill::fill_bytes;
use crate::grid::{ChunkGrid, ChunkKeys};
use crate::json;

/// The attribute in which xarray keeps the names of the dimensions.
const DIMENSIONS: &str = "_ARRAY_DIMENSIONS";

/// Parses a `.zarray` and the `.zattrs` beside it, if there is one.
///
/// # Errors
/// The metadata is damaged, or uses something this reader does not support.
pub fn array(zarray: &[u8], zattrs: Option<&[u8]>) -> FormatResult<ArrayMeta> {
    let attributes = zattrs.map(|b| json::parse(".zattrs", b)).transpose()?;
    array_node(&json::parse(".zarray", zarray)?, attributes.as_ref())
}

/// Parses a `.zgroup` and the `.zattrs` beside it, if there is one.
///
/// # Errors
/// The metadata is damaged.
pub fn group(zgroup: &[u8], zattrs: Option<&[u8]>) -> FormatResult<GroupMeta> {
    let attributes = zattrs.map(|b| json::parse(".zattrs", b)).transpose()?;
    group_node(&json::parse(".zgroup", zgroup)?, attributes.as_ref())
}

/// Parses a `.zmetadata`: the root group with everything below it.
///
/// # Errors
/// The metadata is damaged, or has no root group.
pub fn consolidated(bytes: &[u8]) -> FormatResult<GroupMeta> {
    let value = json::parse(".zmetadata", bytes)?;
    let map = json::object(".zmetadata", &value)?;
    if json::member(map, "zarr_consolidated_format")?.as_u64() != Some(1) {
        return Err(unsupported("Zarr consolidated metadata of this version"));
    }
    let files = json::object("`metadata`", json::member(map, "metadata")?)?;
    let mut members = BTreeMap::new();
    for (key, meta) in files {
        let (path, name) = key.rsplit_once('/').unwrap_or(("", key));
        let is_array = name == ".zarray";
        if !is_array && name != ".zgroup" {
            continue;
        }
        // Without a `/` the key is the root's own.
        if key.contains('/') {
            check_member(path)?;
        }
        let prefix = key.strip_suffix(name).unwrap_or_default();
        let stored = Stored::V2 {
            meta: meta.clone(),
            is_array,
            attributes: files.get(&format!("{prefix}.zattrs")).cloned(),
        };
        // An array wins over a group at the same path, as in zarr-python.
        if is_array || !members.contains_key(path) {
            members.insert(path.to_owned(), stored);
        }
    }
    let root = match members.remove("") {
        Some(Stored::V2 {
            meta,
            is_array: false,
            attributes,
        }) => group_node(&meta, attributes.as_ref())?,
        _ => return Err(bad_metadata("the `.zmetadata` has no root group")),
    };
    Ok(GroupMeta {
        members: Some(members),
        ..root
    })
}

fn attributes(value: Option<&Value>) -> FormatResult<Map<String, Value>> {
    value.map_or_else(
        || Ok(Map::new()),
        |v| Ok(json::object(".zattrs", v)?.clone()),
    )
}

pub(super) fn group_node(meta: &Value, attrs: Option<&Value>) -> FormatResult<GroupMeta> {
    check_version(json::object(".zgroup", meta)?, 2)?;
    Ok(GroupMeta {
        attributes: attributes(attrs)?,
        members: None,
    })
}

pub(super) fn array_node(meta: &Value, attrs: Option<&Value>) -> FormatResult<ArrayMeta> {
    let map = json::object(".zarray", meta)?;
    check_version(map, 2)?;
    let shape = json::lengths("shape", json::member(map, "shape")?)?;
    let chunks = json::lengths("chunks", json::member(map, "chunks")?)?;
    let grid = ChunkGrid::new(shape, chunks)?;
    let rank = grid.shape().len();

    let dtype = json::member(map, "dtype")?
        .as_str()
        .ok_or_else(|| unsupported("structured Zarr V2 dtypes"))?;
    let filters = match map.get("filters") {
        None | Some(Value::Null) => &[][..],
        Some(Value::Array(filters)) => filters.as_slice(),
        Some(_) => return Err(bad_metadata("the Zarr `filters` are not a list")),
    };
    let (element, serializer, filters) = match ElementType::from_numpy(dtype)? {
        Some((element, big_endian)) => (element, Serializer::Fixed { big_endian }, filters),
        None => {
            let refused = || unsupported("Zarr V2 object arrays without a `vlen` filter");
            let (first, rest) = filters.split_first().ok_or_else(refused)?;
            let element = match first.get("id").and_then(Value::as_str) {
                Some("vlen-utf8") => ElementType::String,
                Some("vlen-bytes") => ElementType::Bytes,
                _ => return Err(refused()),
            };
            (element, Serializer::Variable, rest)
        }
    };
    let compressor = map.get("compressor").filter(|c| !c.is_null());
    if filters.len() >= MAX_CODECS {
        return Err(unsupported(format!("more than {MAX_CODECS} Zarr codecs")));
    }
    let stages = filters
        .iter()
        .chain(compressor)
        .map(|codec| Stage::from_v2(json::object("a Zarr V2 codec", codec)?))
        .collect::<FormatResult<_>>()?;
    let transposes = match map.get("order").map(Value::as_str) {
        None | Some(Some("C")) => Vec::new(),
        Some(Some("F")) => vec![(0..rank).rev().collect()],
        Some(_) => return Err(bad_metadata("the Zarr `order` is not `C` or `F`")),
    };
    let separator = match map.get("dimension_separator").map(Value::as_str) {
        None | Some(Some(".")) => '.',
        Some(Some("/")) => '/',
        Some(_) => return Err(bad_metadata("invalid Zarr `dimension_separator`")),
    };
    let fill = fill_bytes(&element, map.get("fill_value").unwrap_or(&Value::Null))?;
    let attributes = attributes(attrs)?;
    Ok(ArrayMeta {
        grid,
        keys: ChunkKeys::V2 { separator },
        codecs: CodecChain::new(element, fill, transposes, serializer, stages),
        dimension_names: dimension_names(&attributes, rank),
        attributes,
    })
}

/// The names xarray wrote; an attribute of another form is not one of those.
fn dimension_names(attributes: &Map<String, Value>, rank: usize) -> Option<Vec<Option<String>>> {
    let names = attributes.get(DIMENSIONS)?.as_array()?;
    if names.len() != rank {
        return None;
    }
    names
        .iter()
        .map(|name| Some(Some(name.as_str()?.to_owned())))
        .collect()
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::NodeMeta;
    use super::{array, array_node, consolidated, group};
    use crate::dtype::ElementType;
    use crate::elements::Elements;

    fn zarray() -> Value {
        json!({
            "zarr_format": 2, "shape": [2, 3], "chunks": [2, 2], "dtype": ">i2",
            "compressor": null, "fill_value": null, "order": "F", "filters": null,
        })
    }

    #[test]
    fn an_array_in_column_order() {
        let attrs = br#"{"_ARRAY_DIMENSIONS": ["y", "x"], "scale": NaN}"#;
        let a = array(zarray().to_string().as_bytes(), Some(attrs)).unwrap();
        assert_eq!(a.keys().key(&[0, 1]), "0.1");
        let names = ["y", "x"].map(|n| Some(n.to_owned()));
        assert_eq!(a.dimension_names(), Some(&names[..]));
        let chunk = a.decode_chunk(Some(&[0, 1, 0, 3, 0, 2, 0, 4]), 8).unwrap();
        assert_eq!(chunk, Elements::Fixed(vec![1, 0, 2, 0, 3, 0, 4, 0]));
        assert_eq!(
            a.decode_chunk(None, 8).unwrap(),
            Elements::Fixed(vec![0; 8])
        );
    }

    #[test]
    fn text_arrays() {
        let mut meta = zarray();
        meta["dtype"] = json!("|O");
        assert!(array_node(&meta, None).is_err());
        meta["filters"] = json!([{"id": "vlen-utf8"}]);
        meta["fill_value"] = json!(0);
        let a = array_node(&meta, None).unwrap();
        assert_eq!(a.element(), &ElementType::String);
        assert!(a.codecs().fill().is_empty());
    }

    #[test]
    fn what_is_refused() {
        for (field, value) in [
            ("dtype", json!([["a", "<i4"]])),
            ("order", json!("K")),
            ("dimension_separator", json!("-")),
            ("compressor", json!({"id": "lzma"})),
            ("filters", json!([{"id": "pickle"}])),
            ("chunks", json!([2, 0])),
            ("zarr_format", json!(3)),
        ] {
            let mut meta = zarray();
            meta[field] = value;
            assert!(array_node(&meta, None).is_err(), "{meta}");
        }
        assert!(group(br#"{"zarr_format": 3}"#, None).is_err());
    }

    #[test]
    fn consolidated_metadata() {
        let mut meta = json!({"zarr_consolidated_format": 1, "metadata": {
            ".zgroup": {"zarr_format": 2}, ".zattrs": {"title": "t"},
            "g/.zgroup": {"zarr_format": 2},
            "g/a/.zarray": zarray(), "g/a/.zattrs": {"units": "K"},
        }});
        let root = consolidated(meta.to_string().as_bytes()).unwrap();
        assert_eq!(root.attributes()["title"], "t");
        assert!(root.paths().unwrap().eq(["g", "g/a"]));
        assert!(matches!(root.node("g"), Ok(Some(NodeMeta::Group(_)))));
        let Ok(Some(NodeMeta::Array(a))) = root.node("g/a") else {
            panic!("no array");
        };
        assert_eq!(a.attributes()["units"], "K");
        meta["metadata"].as_object_mut().unwrap().remove(".zgroup");
        assert!(consolidated(meta.to_string().as_bytes()).is_err());
    }

    #[test]
    fn member_paths_stay_below_the_group() {
        for key in [
            "../a/.zarray",
            "/.zarray",
            "/etc/.zarray",
            "a//.zgroup",
            "a/./.zgroup",
            "a\\b/.zgroup",
            "C:/a/.zgroup",
            "c:a/.zgroup",
            "a/C:/.zgroup",
            "a\u{0}/.zgroup",
        ] {
            let mut meta = json!({"zarr_consolidated_format": 1, "metadata": {
                ".zgroup": {"zarr_format": 2},
            }});
            meta["metadata"][key] = zarray();
            assert!(
                consolidated(meta.to_string().as_bytes()).is_err(),
                "{key:?}"
            );
        }
    }
}
