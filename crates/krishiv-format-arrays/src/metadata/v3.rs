// SPDX-License-Identifier: Apache-2.0
//! Zarr V3: one `zarr.json` for each array and group.

use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use super::{ArrayMeta, GroupMeta, NodeMeta, Stored, check_member, check_version};
use crate::codec::CodecChain;
use crate::dtype::ElementType;
use crate::error::{bad_metadata, printable, unsupported};
use crate::fill::fill_bytes;
use crate::grid::{ChunkGrid, ChunkKeys};
use crate::json;

const ARRAY_FIELDS: [&str; 11] = [
    "zarr_format",
    "node_type",
    "shape",
    "data_type",
    "chunk_grid",
    "chunk_key_encoding",
    "fill_value",
    "codecs",
    "attributes",
    "storage_transformers",
    "dimension_names",
];
const GROUP_FIELDS: [&str; 4] = [
    "zarr_format",
    "node_type",
    "attributes",
    "consolidated_metadata",
];

/// Parses a `zarr.json`.
///
/// # Errors
/// The metadata is damaged, or uses something this reader does not support.
pub fn parse(bytes: &[u8]) -> FormatResult<NodeMeta> {
    node(&json::parse("zarr.json", bytes)?)
}

pub(super) fn node(value: &Value) -> FormatResult<NodeMeta> {
    let map = json::object("zarr.json", value)?;
    check_version(map, 3)?;
    match json::member(map, "node_type")?.as_str() {
        Some("array") => Ok(NodeMeta::Array(Box::new(array(map)?))),
        Some("group") => Ok(NodeMeta::Group(group(map)?)),
        _ => Err(bad_metadata(
            "the Zarr `node_type` is not `array` or `group`",
        )),
    }
}

/// Refuses a field outside `known`, unless it says that it may be ignored.
fn check_fields(map: &Map<String, Value>, known: &[&str]) -> FormatResult<()> {
    for (name, value) in map {
        let optional = value.get("must_understand") == Some(&Value::Bool(false));
        if !optional && !known.contains(&name.as_str()) {
            return Err(unsupported(format!(
                "the Zarr metadata field `{}`",
                printable(name)
            )));
        }
    }
    Ok(())
}

fn attributes(map: &Map<String, Value>) -> FormatResult<Map<String, Value>> {
    match map.get("attributes") {
        None => Ok(Map::new()),
        Some(value) => Ok(json::object("`attributes`", value)?.clone()),
    }
}

fn group(map: &Map<String, Value>) -> FormatResult<GroupMeta> {
    check_fields(map, &GROUP_FIELDS)?;
    let members = match map.get("consolidated_metadata") {
        None | Some(Value::Null) => None,
        Some(c) if c.get("kind").and_then(Value::as_str) == Some("inline") => {
            let nodes = c.get("metadata").unwrap_or(&Value::Null);
            let nodes = json::object("the consolidated metadata", nodes)?.iter();
            let members = nodes.map(|(path, v)| {
                check_member(path)?;
                Ok((path.clone(), Stored::V3(v.clone())))
            });
            Some(members.collect::<FormatResult<_>>()?)
        }
        Some(c) if c.get("must_understand") == Some(&Value::Bool(false)) => None,
        Some(_) => return Err(unsupported("Zarr consolidated metadata of this kind")),
    };
    Ok(GroupMeta {
        attributes: attributes(map)?,
        members,
    })
}

fn array(map: &Map<String, Value>) -> FormatResult<ArrayMeta> {
    check_fields(map, &ARRAY_FIELDS)?;
    if let Some(transformers) = map.get("storage_transformers")
        && transformers.as_array().is_none_or(|t| !t.is_empty())
    {
        return Err(unsupported("Zarr storage transformers"));
    }
    let shape = json::lengths("shape", json::member(map, "shape")?)?;
    let (name, config) = json::named("chunk_grid", json::member(map, "chunk_grid")?)?;
    if name != "regular" {
        return Err(unsupported(format!(
            "the Zarr chunk grid `{}`",
            printable(name)
        )));
    }
    let chunk_shape = json::lengths("chunk_shape", json::member(&config, "chunk_shape")?)?;
    let grid = ChunkGrid::new(shape, chunk_shape)?;
    let element = ElementType::from_v3(json::member(map, "data_type")?)?;
    let fill = json::member(map, "fill_value")?;
    if fill.is_null() {
        return Err(bad_metadata("the Zarr `fill_value` is null"));
    }
    let fill = fill_bytes(&element, fill)?;
    let codecs = json::member(map, "codecs")?;
    Ok(ArrayMeta {
        codecs: CodecChain::from_v3(codecs, &element, &fill, grid.chunk_shape())?,
        keys: keys(json::member(map, "chunk_key_encoding")?)?,
        attributes: attributes(map)?,
        dimension_names: dimension_names(map, grid.shape().len())?,
        grid,
    })
}

fn keys(value: &Value) -> FormatResult<ChunkKeys> {
    let (name, config) = json::named("chunk_key_encoding", value)?;
    let separator = |default| match config.get("separator").map(Value::as_str) {
        None => Ok(default),
        Some(Some("/")) => Ok('/'),
        Some(Some(".")) => Ok('.'),
        Some(_) => Err(bad_metadata("invalid Zarr chunk key separator")),
    };
    match name {
        "default" => Ok(ChunkKeys::Default {
            separator: separator('/')?,
        }),
        "v2" => Ok(ChunkKeys::V2 {
            separator: separator('.')?,
        }),
        other => Err(unsupported(format!(
            "the Zarr chunk key encoding `{}`",
            printable(other)
        ))),
    }
}

fn dimension_names(
    map: &Map<String, Value>,
    rank: usize,
) -> FormatResult<Option<Vec<Option<String>>>> {
    let bad = || bad_metadata("the Zarr `dimension_names` do not name every dimension");
    let names = match map.get("dimension_names") {
        None | Some(Value::Null) => return Ok(None),
        Some(names) => names
            .as_array()
            .filter(|n| n.len() == rank)
            .ok_or_else(bad)?,
    };
    let names = names.iter().map(|name| match name {
        Value::Null => Ok(None),
        Value::String(name) => Ok(Some(name.clone())),
        _ => Err(bad()),
    });
    names.collect::<FormatResult<_>>().map(Some)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::super::NodeMeta;
    use super::{node, parse};
    use crate::dtype::ElementType;
    use crate::elements::Elements;

    fn array() -> Value {
        json!({
            "zarr_format": 3, "node_type": "array", "shape": [5], "data_type": "int16",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [2]}},
            "chunk_key_encoding": {"name": "default"}, "fill_value": 7,
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": {"units": "m"}, "dimension_names": ["x"],
        })
    }

    #[test]
    fn an_array() {
        let NodeMeta::Array(a) = node(&array()).unwrap() else {
            panic!("not an array");
        };
        assert_eq!(a.element(), &ElementType::Int16);
        assert_eq!(a.grid().counts(), [3]);
        assert_eq!(a.keys().key(&[2]), "c/2");
        assert_eq!(a.attributes()["units"], "m");
        assert_eq!(a.dimension_names(), Some(&[Some("x".to_owned())][..]));
        let chunk = a.decode_chunk(Some(&[1, 0, 2, 0]), 4).unwrap();
        assert_eq!(chunk, Elements::Fixed(vec![1, 0, 2, 0]));
        assert_eq!(
            a.decode_chunk(None, 4).unwrap(),
            Elements::Fixed(vec![7, 0, 7, 0])
        );
        assert!(a.decode_chunk(None, 3).is_err());
    }

    #[test]
    fn unknown_fields_and_extensions_are_refused() {
        for (field, value) in [
            ("surprise", json!(1)),
            ("surprise", json!({"must_understand": true})),
            ("storage_transformers", json!([{"name": "x"}])),
            ("chunk_grid", json!({"name": "rectangular"})),
            ("chunk_key_encoding", json!("hashed")),
            ("dimension_names", json!(["x", "y"])),
            ("fill_value", json!(null)),
            ("zarr_format", json!(2)),
            ("shape", json!([5, 5])),
        ] {
            let mut meta = array();
            meta[field] = value;
            assert!(node(&meta).is_err(), "{meta}");
        }
        let mut meta = array();
        meta["surprise"] = json!({"must_understand": false});
        assert!(node(&meta).is_ok());
    }

    #[test]
    fn one_unsupported_array_leaves_the_group_readable() {
        let mut odd = array();
        odd["data_type"] = json!("int2");
        let group = json!({
            "zarr_format": 3, "node_type": "group",
            "consolidated_metadata": {
                "kind": "inline", "must_understand": false,
                "metadata": {"a": array(), "odd": odd},
            },
        });
        let NodeMeta::Group(g) = parse(group.to_string().as_bytes()).unwrap() else {
            panic!("not a group");
        };
        assert!(g.paths().unwrap().eq(["a", "odd"]));
        assert!(matches!(g.node("a"), Ok(Some(NodeMeta::Array(_)))));
        assert!(g.node("odd").is_err());
        assert!(g.node("b").unwrap().is_none());
    }

    #[test]
    fn consolidated_metadata_that_is_refused() {
        let group = |consolidated: Value| {
            node(&json!({"zarr_format": 3, "node_type": "group",
                "consolidated_metadata": consolidated}))
        };
        for path in [
            "..", "/a", "a/", "a/../b", "a\\b", "", "C:/a", "c:a", "a/C:",
        ] {
            let c = json!({"kind": "inline", "metadata": {path: array()}});
            assert!(group(c).is_err(), "{path:?}");
        }
        assert!(group(json!({"kind": "external"})).is_err());
        assert!(group(json!({"kind": "external", "must_understand": false})).is_ok());
        assert!(group(json!(null)).is_ok());
    }
}
