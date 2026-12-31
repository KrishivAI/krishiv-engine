// SPDX-License-Identifier: Apache-2.0
//! The metadata of arrays and groups, the same for both Zarr versions.

pub mod v2;
pub mod v3;

use std::collections::BTreeMap;

use krishiv_io::FormatResult;
use serde_json::{Map, Value};

use crate::codec::CodecChain;
use crate::dtype::ElementType;
use crate::elements::Elements;
use crate::error::{bad_metadata, printable};
use crate::grid::{ChunkGrid, ChunkKeys};

/// Refuses a path below a group that could name something outside it: it is
/// relative, with no empty, `.` or `..` part, and no part that Windows takes
/// for a drive (`C:`).
fn check_member(path: &str) -> FormatResult<()> {
    let part = |s: &str| {
        matches!(s, "" | "." | "..")
            || matches!(s.as_bytes(), [d, b':', ..] if d.is_ascii_alphabetic())
    };
    if path.contains('\\') || path.chars().any(char::is_control) || path.split('/').any(part) {
        let path = printable(path);
        return Err(bad_metadata(format!("invalid Zarr member path `{path}`")));
    }
    Ok(())
}

/// One array: its shape, how it is cut into chunks and how a chunk is stored.
#[derive(Debug, Clone)]
pub struct ArrayMeta {
    grid: ChunkGrid,
    keys: ChunkKeys,
    codecs: CodecChain,
    attributes: Map<String, Value>,
    dimension_names: Option<Vec<Option<String>>>,
}

impl ArrayMeta {
    /// The shape of the array and of its chunks.
    #[must_use]
    pub fn grid(&self) -> &ChunkGrid {
        &self.grid
    }

    /// How the chunks are named below the array's path.
    #[must_use]
    pub fn keys(&self) -> ChunkKeys {
        self.keys
    }

    /// The type of the elements.
    #[must_use]
    pub fn element(&self) -> &ElementType {
        self.codecs.element()
    }

    /// The codecs of a stored chunk.
    #[must_use]
    pub fn codecs(&self) -> &CodecChain {
        &self.codecs
    }

    /// The user attributes.
    #[must_use]
    pub fn attributes(&self) -> &Map<String, Value> {
        &self.attributes
    }

    /// The names of the dimensions, one per dimension, when the array has any.
    #[must_use]
    pub fn dimension_names(&self) -> Option<&[Option<String>]> {
        self.dimension_names.as_deref()
    }

    /// The elements of a whole chunk; `None` is a chunk the store does not
    /// hold, which is full of the fill value.
    ///
    /// # Errors
    /// The chunk is damaged, or decodes to more than `limit` bytes.
    pub fn decode_chunk(&self, stored: Option<&[u8]>, limit: usize) -> FormatResult<Elements> {
        let shape = self.grid.chunk_shape();
        match stored {
            Some(bytes) => self.codecs.decode(bytes, shape, limit),
            None => self.codecs.missing(shape, limit),
        }
    }
}

/// A group: its attributes and, when the store has consolidated metadata, what
/// is below it.
#[derive(Debug, Clone, Default)]
pub struct GroupMeta {
    attributes: Map<String, Value>,
    members: Option<BTreeMap<String, Stored>>,
}

/// Metadata of a member, parsed only when asked for, so that one array this
/// reader does not support leaves the others readable.
#[derive(Debug, Clone)]
enum Stored {
    V2 {
        meta: Value,
        is_array: bool,
        attributes: Option<Value>,
    },
    V3(Value),
}

/// An array or a group.
#[derive(Debug, Clone)]
pub enum NodeMeta {
    /// An array.
    Array(Box<ArrayMeta>),
    /// A group.
    Group(GroupMeta),
}

impl GroupMeta {
    /// The user attributes.
    #[must_use]
    pub fn attributes(&self) -> &Map<String, Value> {
        &self.attributes
    }

    /// The paths of all arrays and groups below this group, in order; `None`
    /// without consolidated metadata, when only a listing of the store tells.
    pub fn paths(&self) -> Option<impl Iterator<Item = &str>> {
        Some(self.members.as_ref()?.keys().map(String::as_str))
    }

    /// The consolidated metadata of the array or group at `path`; `None` when
    /// there is none.
    ///
    /// # Errors
    /// The metadata is damaged, or uses something this reader does not
    /// support.
    pub fn node(&self, path: &str) -> FormatResult<Option<NodeMeta>> {
        let Some(stored) = self.members.as_ref().and_then(|m| m.get(path)) else {
            return Ok(None);
        };
        Ok(Some(match stored {
            Stored::V3(value) => v3::node(value)?,
            Stored::V2 {
                meta,
                is_array: true,
                attributes,
            } => NodeMeta::Array(Box::new(v2::array_node(meta, attributes.as_ref())?)),
            Stored::V2 {
                meta, attributes, ..
            } => NodeMeta::Group(v2::group_node(meta, attributes.as_ref())?),
        }))
    }
}

/// Checks the `zarr_format` of `map`.
fn check_version(map: &Map<String, Value>, version: u64) -> FormatResult<()> {
    match map.get("zarr_format").and_then(Value::as_u64) {
        Some(v) if v == version => Ok(()),
        _ => Err(bad_metadata(format!(
            "the Zarr metadata is not of version {version}"
        ))),
    }
}
