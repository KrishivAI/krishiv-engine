// SPDX-License-Identifier: Apache-2.0
//! A limit on how deeply one record may nest.
//!
//! `apache-avro` decodes by recursion, one level per nested record, array or
//! map. A writer schema that is recursive, or that chains many named types,
//! lets the data choose that depth, so such a schema's records are walked
//! before they are decoded. A schema that cannot nest past the limit needs no
//! walk.

use std::collections::HashMap;

use apache_avro::Schema;
use apache_avro::schema::{DecimalSchema, InnerDecimalSchema, Name, UuidSchema};

/// The deepest nesting of records, arrays and maps one record may have.
pub(super) const MAX_DEPTH: usize = 128;

/// Why a record past the limit is refused.
pub(super) fn too_deep() -> String {
    format!("a record nested deeper than {MAX_DEPTH} levels")
}

/// What a schema node takes from the input.
#[derive(Debug, Clone)]
enum Node {
    /// A fixed number of bytes.
    Fixed(usize),
    /// One varint.
    Varint,
    /// A length and that many bytes.
    Bytes,
    /// Blocks of items.
    Array(usize),
    /// Blocks of string keys and values.
    Map(usize),
    /// The fields in order.
    Record(Vec<usize>),
    /// A branch index and that branch.
    Union(Vec<usize>),
    /// A use of a named type, replaced once every name is known.
    Named(Name),
}

/// Why a walk ended early.
enum Halt {
    /// The record nests past [`MAX_DEPTH`].
    TooDeep,
    /// The bytes are cut off or malformed; the decoder reports that.
    Bad,
}

/// The shape of a writer schema whose records can nest past [`MAX_DEPTH`].
#[derive(Debug, Clone)]
pub(super) struct DepthLimit {
    nodes: Vec<Node>,
    root: usize,
}

impl DepthLimit {
    /// The check `writer`'s records need, or `None` when the schema alone
    /// keeps them within [`MAX_DEPTH`].
    pub(super) fn of(writer: &Schema) -> Option<Self> {
        let mut nodes = Vec::new();
        let mut names = HashMap::new();
        let root = compile(writer, None, &mut nodes, &mut names);
        // Point every child at the named type itself.
        let targets: Vec<usize> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| match n {
                Node::Named(name) => names.get(name).copied().unwrap_or(i),
                _ => i,
            })
            .collect();
        for node in &mut nodes {
            match node {
                Node::Array(c) | Node::Map(c) => *c = targets[*c],
                Node::Record(cs) | Node::Union(cs) => {
                    for c in cs {
                        *c = targets[*c];
                    }
                }
                Node::Fixed(_) | Node::Varint | Node::Bytes | Node::Named(_) => {}
            }
        }
        let root = targets[root];
        let mut fits_in = vec![usize::MAX; nodes.len()];
        (!fits(&nodes, root, MAX_DEPTH, &mut fits_in)).then_some(Self { nodes, root })
    }

    /// Whether the record that starts `bytes` nests past [`MAX_DEPTH`].
    pub(super) fn exceeded_by(&self, mut bytes: &[u8]) -> bool {
        matches!(
            self.walk(self.root, &mut bytes, MAX_DEPTH),
            Err(Halt::TooDeep)
        )
    }

    fn walk(&self, node: usize, input: &mut &[u8], levels: usize) -> Result<(), Halt> {
        match &self.nodes[node] {
            Node::Fixed(n) => skip(input, *n),
            Node::Varint => long(input).map(drop),
            Node::Bytes => skip_bytes(input),
            Node::Union(branches) => {
                let index = usize::try_from(long(input)?).map_err(|_| Halt::Bad)?;
                let branch = *branches.get(index).ok_or(Halt::Bad)?;
                self.walk(branch, input, levels)
            }
            Node::Record(fields) => {
                let levels = levels.checked_sub(1).ok_or(Halt::TooDeep)?;
                fields.iter().try_for_each(|&f| self.walk(f, input, levels))
            }
            Node::Array(item) => self.walk_blocks(*item, false, input, levels),
            Node::Map(value) => self.walk_blocks(*value, true, input, levels),
            Node::Named(_) => Err(Halt::Bad),
        }
    }

    fn walk_blocks(
        &self,
        item: usize,
        keyed: bool,
        input: &mut &[u8],
        levels: usize,
    ) -> Result<(), Halt> {
        let levels = levels.checked_sub(1).ok_or(Halt::TooDeep)?;
        loop {
            let mut count = long(input)?;
            if count == 0 {
                return Ok(());
            }
            if count < 0 {
                // The block's size in bytes follows.
                long(input)?;
                count = count.checked_neg().ok_or(Halt::Bad)?;
            }
            for _ in 0..count {
                let before = input.len();
                if keyed {
                    skip_bytes(input)?;
                }
                self.walk(item, input, levels)?;
                // Items that take no bytes are all alike: one says enough.
                if input.len() == before {
                    break;
                }
            }
        }
    }
}

/// Adds `schema`'s nodes and returns the index of its own.
fn compile(
    schema: &Schema,
    namespace: Option<&str>,
    nodes: &mut Vec<Node>,
    names: &mut HashMap<Name, usize>,
) -> usize {
    let index = nodes.len();
    nodes.push(Node::Fixed(0));
    let node = match schema {
        Schema::Null => Node::Fixed(0),
        Schema::Boolean => Node::Fixed(1),
        Schema::Float => Node::Fixed(4),
        Schema::Double => Node::Fixed(8),
        Schema::Int
        | Schema::Long
        | Schema::Date
        | Schema::TimeMillis
        | Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos => Node::Varint,
        Schema::Bytes
        | Schema::String
        | Schema::BigDecimal
        | Schema::Uuid(UuidSchema::Bytes | UuidSchema::String)
        | Schema::Decimal(DecimalSchema {
            inner: InnerDecimalSchema::Bytes,
            ..
        }) => Node::Bytes,
        Schema::Fixed(f)
        | Schema::Duration(f)
        | Schema::Uuid(UuidSchema::Fixed(f))
        | Schema::Decimal(DecimalSchema {
            inner: InnerDecimalSchema::Fixed(f),
            ..
        }) => {
            names.insert(f.name.fully_qualified_name(namespace).into_owned(), index);
            Node::Fixed(f.size)
        }
        Schema::Enum(e) => {
            names.insert(e.name.fully_qualified_name(namespace).into_owned(), index);
            Node::Varint
        }
        Schema::Array(a) => Node::Array(compile(&a.items, namespace, nodes, names)),
        Schema::Map(m) => Node::Map(compile(&m.types, namespace, nodes, names)),
        Schema::Union(u) => Node::Union(
            u.variants()
                .iter()
                .map(|v| compile(v, namespace, nodes, names))
                .collect(),
        ),
        Schema::Record(r) => {
            let name = r.name.fully_qualified_name(namespace).into_owned();
            let inner = name.namespace().map(str::to_owned);
            names.insert(name, index);
            Node::Record(
                r.fields
                    .iter()
                    .map(|f| compile(&f.schema, inner.as_deref(), nodes, names))
                    .collect(),
            )
        }
        Schema::Ref { name } => Node::Named(name.fully_qualified_name(namespace).into_owned()),
    };
    nodes[index] = node;
    index
}

/// Whether `node` nests at most `levels` deep. `fits_in` holds the fewest
/// levels each node is known to fit in, so a shared type is visited once.
fn fits(nodes: &[Node], node: usize, levels: usize, fits_in: &mut [usize]) -> bool {
    if levels >= fits_in[node] {
        return true;
    }
    let fit = match &nodes[node] {
        Node::Fixed(_) | Node::Varint | Node::Bytes => true,
        Node::Union(cs) => cs.iter().all(|&c| fits(nodes, c, levels, fits_in)),
        Node::Record(cs) => levels
            .checked_sub(1)
            .is_some_and(|l| cs.iter().all(|&c| fits(nodes, c, l, fits_in))),
        Node::Array(c) | Node::Map(c) => levels
            .checked_sub(1)
            .is_some_and(|l| fits(nodes, *c, l, fits_in)),
        // A name the schema never defines cannot be shown to fit.
        Node::Named(_) => false,
    };
    if fit {
        fits_in[node] = levels;
    }
    fit
}

fn long(input: &mut &[u8]) -> Result<i64, Halt> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or(Halt::Bad)?;
        *input = rest;
        value |= u64::from(byte & 0x7f) << shift.min(63);
        if byte & 0x80 == 0 {
            // Zigzag.
            let half = i64::try_from(value >> 1).map_err(|_| Halt::Bad)?;
            return Ok(if value & 1 == 0 { half } else { !half });
        }
    }
    Err(Halt::Bad)
}

fn skip(input: &mut &[u8], n: usize) -> Result<(), Halt> {
    *input = input.get(n..).ok_or(Halt::Bad)?;
    Ok(())
}

fn skip_bytes(input: &mut &[u8]) -> Result<(), Halt> {
    let len = usize::try_from(long(input)?).map_err(|_| Halt::Bad)?;
    skip(input, len)
}
