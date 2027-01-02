// SPDX-License-Identifier: Apache-2.0
//! The pickles of the state protocol: a bounded reader of what a worker sends, and the writer of what it is sent.
//!
//! PySpark's state client pickles the internal form of a row (`schema.toInternal`): tuples, lists, dicts,
//! numbers, strings, bytes and `decimal.Decimal`. [`read`] accepts the opcodes CPython writes for those and
//! refuses every other opcode and every other global, so a pickle never names code to run: the worker is not
//! trusted. A pickle is data of its sender only; two equal rows may differ in bytes (the memo depends on object
//! identity), so nothing compares pickles.
//!
//! Containers are memoized before they are filled, so a pickle may hold cycles and shared parts. [`read`] keeps
//! them as node ids ([`Pickled`]); who walks them bounds the walk (`convert.rs`).

use krishiv_common::error::{KrishivError, KrishivPythonWorkerExited, KrishivUnsupportedFeature};

/// The most nodes one pickle may hold.
const MAX_NODES: usize = 8 << 20;

/// A node's place in its [`Pickled`].
pub(crate) type NodeId = usize;

/// One Python value; strings and bytes borrow from the pickle.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Node<'a> {
    None,
    Bool(bool),
    Int(i128),
    /// An `int` beyond 128 bits: no Spark type holds it.
    HugeInt,
    Float(f64),
    Str(&'a str),
    Bytes(&'a [u8]),
    /// A finite `decimal.Decimal`, by its text.
    Decimal(&'a str),
    Tuple(Vec<NodeId>),
    List(Vec<NodeId>),
    Dict(Vec<(NodeId, NodeId)>),
    /// A `datetime` object: no column's internal form is one.
    DateTime,
    /// A callable of the closed list of globals; never a value.
    Global(Global),
}

/// The globals a pickle may name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Global {
    /// `decimal.Decimal(text)`.
    Decimal,
    /// `pyspark.sql.types._create_row(fields, values)`: the values, as a tuple.
    CreateRow,
    /// `datetime.{date,datetime,time,timedelta}(…)`.
    DateTime,
}

/// A pickle read: its nodes and the one it stands for.
#[derive(Debug)]
pub(crate) struct Pickled<'a> {
    nodes: Vec<Node<'a>>,
    root: NodeId,
}

impl<'a> Pickled<'a> {
    pub(crate) fn root(&self) -> NodeId {
        self.root
    }

    /// The node `id`; ids come from this pickle, any other is `None`'s node.
    pub(crate) fn node(&self, id: NodeId) -> &Node<'a> {
        self.nodes.get(id).unwrap_or(&Node::None)
    }
}

/// The number a pickle of one Python `int` stands for, `None` for every other pickle.
pub(crate) fn number(bytes: &[u8]) -> Option<i128> {
    let pickled = read(bytes).ok()?;
    match pickled.node(pickled.root()) {
        Node::Int(number) => Some(*number),
        _ => None,
    }
}

/// A pickle that is damaged or outside what a state row holds: the worker broke the protocol.
fn refused(what: &str) -> KrishivError {
    KrishivPythonWorkerExited {
        reason: format!(
            "it broke the worker protocol: it sent a state value that is not a row: {what}"
        ),
    }
    .into()
}

/// A Python value that user code may well put into a state row, but that no column holds.
fn unsupported(what: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("{what} in a Python state value"),
    }
    .into()
}

/// Reads one pickle; it must end with its `STOP`.
///
/// # Errors
/// `KRISHIV_PYTHON_WORKER_EXITED` for a truncated pickle, an opcode outside the closed list, or too many nodes;
/// `KRISHIV_UNSUPPORTED_FEATURE` for a value that no state row holds, such as an object of another class.
pub(crate) fn read(bytes: &[u8]) -> Result<Pickled<'_>, KrishivError> {
    let mut reader = Reader {
        rest: bytes,
        nodes: Vec::new(),
        stack: Vec::new(),
        marks: Vec::new(),
        memo: Vec::new(),
        gets: 0,
    };
    while !reader.step()? {}
    if !reader.rest.is_empty() {
        return Err(refused("bytes after its end"));
    }
    let root = reader.pop()?;
    if !reader.stack.is_empty() || !reader.marks.is_empty() {
        return Err(refused("values left on its stack"));
    }
    Ok(Pickled {
        nodes: reader.nodes,
        root,
    })
}

struct Reader<'a> {
    rest: &'a [u8],
    nodes: Vec<Node<'a>>,
    stack: Vec<NodeId>,
    /// The stack's length at each open `MARK`.
    marks: Vec<usize>,
    memo: Vec<NodeId>,
    /// How many values were read back from the memo: each puts an entry on the stack without a new node.
    gets: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], KrishivError> {
        let (head, rest) = self
            .rest
            .split_at_checked(len)
            .ok_or_else(|| refused("it is truncated"))?;
        self.rest = rest;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], KrishivError> {
        self.take(N)?
            .try_into()
            .map_err(|_| refused("it is truncated"))
    }

    fn byte(&mut self) -> Result<u8, KrishivError> {
        let [b] = self.array::<1>()?;
        Ok(b)
    }

    /// A little-endian length of `N` bytes.
    fn len<const N: usize>(&mut self) -> Result<usize, KrishivError> {
        let mut wide = [0_u8; 8];
        for (to, from) in wide.iter_mut().zip(self.array::<N>()?) {
            *to = from;
        }
        usize::try_from(u64::from_le_bytes(wide)).map_err(|_| refused("a length is too large"))
    }

    fn line(&mut self) -> Result<&'a [u8], KrishivError> {
        let end = self
            .rest
            .iter()
            .position(|b| *b == b'\n')
            .ok_or_else(|| refused("it is truncated"))?;
        let line = self.take(end)?;
        self.take(1)?;
        Ok(line)
    }

    fn push(&mut self, node: Node<'a>) -> Result<(), KrishivError> {
        if self.nodes.len() >= MAX_NODES {
            return Err(refused("it holds too many values"));
        }
        self.stack.push(self.nodes.len());
        self.nodes.push(node);
        Ok(())
    }

    /// The items above the innermost mark, or above the whole stack's start.
    fn floor(&self) -> usize {
        self.marks.last().copied().unwrap_or(0)
    }

    fn pop(&mut self) -> Result<NodeId, KrishivError> {
        if self.stack.len() <= self.floor() {
            return Err(refused("its stack is empty"));
        }
        self.stack
            .pop()
            .ok_or_else(|| refused("its stack is empty"))
    }

    fn top(&self) -> Result<NodeId, KrishivError> {
        if self.stack.len() <= self.floor() {
            return Err(refused("its stack is empty"));
        }
        self.stack
            .last()
            .copied()
            .ok_or_else(|| refused("its stack is empty"))
    }

    fn pop_mark(&mut self) -> Result<Vec<NodeId>, KrishivError> {
        let at = self
            .marks
            .pop()
            .ok_or_else(|| refused("a mark is missing"))?;
        Ok(self.stack.split_off(at.min(self.stack.len())))
    }

    fn str(&mut self, len: usize) -> Result<&'a str, KrishivError> {
        std::str::from_utf8(self.take(len)?)
            .map_err(|_| unsupported("a string that is not valid Unicode text"))
    }

    fn tuple(&mut self, len: usize) -> Result<(), KrishivError> {
        let mut items = Vec::with_capacity(len);
        for _ in 0..len {
            items.push(self.pop()?);
        }
        items.reverse();
        self.push(Node::Tuple(items))
    }

    /// Adds `items` to the list on top of the stack.
    fn append(&mut self, items: Vec<NodeId>) -> Result<(), KrishivError> {
        let top = self.top()?;
        match self.nodes.get_mut(top) {
            Some(Node::List(list)) => {
                list.extend(items);
                Ok(())
            }
            _ => Err(refused("items for something that is not a list")),
        }
    }

    /// Adds the `key, value, …` of `items` to the dict on top of the stack.
    fn set_items(&mut self, items: &[NodeId]) -> Result<(), KrishivError> {
        let top = self.top()?;
        let (pairs, odd) = items.as_chunks::<2>();
        match self.nodes.get_mut(top) {
            Some(Node::Dict(dict)) if odd.is_empty() => {
                dict.extend(pairs.iter().map(|[k, v]| (*k, *v)));
                Ok(())
            }
            _ => Err(refused("entries for something that is not a dict")),
        }
    }

    fn memoize(&mut self, at: usize) -> Result<(), KrishivError> {
        let top = self.top()?;
        // CPython numbers the memo densely, in the order of the writes.
        match at.cmp(&self.memo.len()) {
            std::cmp::Ordering::Less => {
                if let Some(slot) = self.memo.get_mut(at) {
                    *slot = top;
                }
            }
            // One value can be written again and again, so the nodes do not bound the memo.
            std::cmp::Ordering::Equal if self.memo.len() >= MAX_NODES => {
                return Err(refused("it holds too many values"));
            }
            std::cmp::Ordering::Equal => self.memo.push(top),
            std::cmp::Ordering::Greater => return Err(refused("its memo has a gap")),
        }
        Ok(())
    }

    fn get(&mut self, at: usize) -> Result<(), KrishivError> {
        if self.gets >= MAX_NODES {
            return Err(refused("it holds too many values"));
        }
        self.gets += 1;
        let id = self
            .memo
            .get(at)
            .copied()
            .ok_or_else(|| refused("its memo has no such entry"))?;
        self.stack.push(id);
        Ok(())
    }

    fn global(&mut self, module: &str, name: &str) -> Result<(), KrishivError> {
        let global = match (module, name) {
            ("decimal" | "_decimal" | "_pydecimal", "Decimal") => Global::Decimal,
            ("pyspark.sql.types", "_create_row") => Global::CreateRow,
            ("datetime", "date" | "datetime" | "time" | "timedelta") => Global::DateTime,
            _ => return Err(unsupported(&format!("an object of {module}.{name}"))),
        };
        self.push(Node::Global(global))
    }

    fn reduce(&mut self) -> Result<(), KrishivError> {
        let args = self.pop()?;
        let callable = self.pop()?;
        let Some(Node::Global(global)) = self.nodes.get(callable) else {
            return Err(refused("a call of something that is not a function"));
        };
        let Some(Node::Tuple(args)) = self.nodes.get(args) else {
            return Err(refused("a call without arguments"));
        };
        let node = match (global, args.as_slice()) {
            (Global::Decimal, [text]) => match self.nodes.get(*text) {
                Some(Node::Str(text)) => decimal(text)?,
                _ => return Err(refused("a Decimal without text")),
            },
            (Global::CreateRow, [_, values]) => match self.nodes.get(*values) {
                // The tuple itself, not a copy: a worker may name one large tuple many times.
                Some(Node::Tuple(_)) => {
                    let values = *values;
                    self.stack.push(values);
                    return Ok(());
                }
                _ => return Err(refused("a Row without values")),
            },
            (Global::DateTime, _) => Node::DateTime,
            _ => return Err(refused("a call with the wrong arguments")),
        };
        self.push(node)
    }

    /// Runs one opcode; `true` for `STOP`.
    fn step(&mut self) -> Result<bool, KrishivError> {
        match self.byte()? {
            // PROTO: 2 and later (0 and 1 are never written by the client).
            0x80 => {
                let version = self.byte()?;
                if !(2..=5).contains(&version) {
                    return Err(refused(&format!("pickle protocol {version}")));
                }
            }
            // FRAME: a hint for readers of files.
            0x95 => {
                self.take(8)?;
            }
            b'.' => return Ok(true),
            b'N' => self.push(Node::None)?,
            0x88 => self.push(Node::Bool(true))?,
            0x89 => self.push(Node::Bool(false))?,
            b'J' => {
                let v = i32::from_le_bytes(self.array()?);
                self.push(Node::Int(v.into()))?;
            }
            b'K' => {
                let v = self.byte()?;
                self.push(Node::Int(v.into()))?;
            }
            b'M' => {
                let v = u16::from_le_bytes(self.array()?);
                self.push(Node::Int(v.into()))?;
            }
            // LONG1, LONG4: two's complement, little-endian.
            0x8a => {
                let len = self.len::<1>()?;
                self.long(len)?;
            }
            0x8b => {
                let len = self.len::<4>()?;
                self.long(len)?;
            }
            b'G' => {
                let v = f64::from_be_bytes(self.array()?);
                self.push(Node::Float(v))?;
            }
            0x8c => {
                let len = self.len::<1>()?;
                self.push_str(len)?;
            }
            b'X' => {
                let len = self.len::<4>()?;
                self.push_str(len)?;
            }
            0x8d => {
                let len = self.len::<8>()?;
                self.push_str(len)?;
            }
            b'C' => {
                let len = self.len::<1>()?;
                self.push_bytes(len)?;
            }
            b'B' => {
                let len = self.len::<4>()?;
                self.push_bytes(len)?;
            }
            // BINBYTES8, BYTEARRAY8.
            0x8e | 0x96 => {
                let len = self.len::<8>()?;
                self.push_bytes(len)?;
            }
            b')' => self.push(Node::Tuple(Vec::new()))?,
            0x85 => self.tuple(1)?,
            0x86 => self.tuple(2)?,
            0x87 => self.tuple(3)?,
            b't' => {
                let items = self.pop_mark()?;
                self.push(Node::Tuple(items))?;
            }
            b']' => self.push(Node::List(Vec::new()))?,
            b'a' => {
                let item = self.pop()?;
                self.append(vec![item])?;
            }
            b'e' => {
                let items = self.pop_mark()?;
                self.append(items)?;
            }
            b'}' => self.push(Node::Dict(Vec::new()))?,
            b's' => {
                let value = self.pop()?;
                let key = self.pop()?;
                self.set_items(&[key, value])?;
            }
            b'u' => {
                let items = self.pop_mark()?;
                self.set_items(&items)?;
            }
            b'(' => {
                // A mark makes no node, so the limit of the nodes does not hold for it.
                if self.marks.len() >= MAX_NODES {
                    return Err(refused("it holds too many values"));
                }
                self.marks.push(self.stack.len());
            }
            b'0' => {
                self.pop()?;
            }
            b'1' => {
                self.pop_mark()?;
            }
            0x94 => self.memoize(self.memo.len())?,
            b'q' => {
                let at = self.len::<1>()?;
                self.memoize(at)?;
            }
            b'r' => {
                let at = self.len::<4>()?;
                self.memoize(at)?;
            }
            b'h' => {
                let at = self.len::<1>()?;
                self.get(at)?;
            }
            b'j' => {
                let at = self.len::<4>()?;
                self.get(at)?;
            }
            b'c' => {
                let (module, name) = (self.line()?, self.line()?);
                self.global(
                    &String::from_utf8_lossy(module),
                    &String::from_utf8_lossy(name),
                )?;
            }
            0x93 => {
                let name = self.pop()?;
                let module = self.pop()?;
                match (self.nodes.get(module), self.nodes.get(name)) {
                    (Some(Node::Str(module)), Some(Node::Str(name))) => {
                        let (module, name) = (*module, *name);
                        self.global(module, name)?;
                    }
                    _ => return Err(refused("a global without a name")),
                }
            }
            b'R' => self.reduce()?,
            other => return Err(refused(&format!("pickle opcode {other:#04x}"))),
        }
        Ok(false)
    }

    fn push_str(&mut self, len: usize) -> Result<(), KrishivError> {
        let text = self.str(len)?;
        self.push(Node::Str(text))
    }

    fn push_bytes(&mut self, len: usize) -> Result<(), KrishivError> {
        let bytes = self.take(len)?;
        self.push(Node::Bytes(bytes))
    }

    fn long(&mut self, len: usize) -> Result<(), KrishivError> {
        let bytes = self.take(len)?;
        let negative = bytes.last().is_some_and(|b| b & 0x80 != 0);
        let mut wide = [if negative { 0xff } else { 0 }; 16];
        if bytes.len() > wide.len() {
            return self.push(Node::HugeInt);
        }
        for (to, from) in wide.iter_mut().zip(bytes) {
            *to = *from;
        }
        self.push(Node::Int(i128::from_le_bytes(wide)))
    }
}

/// A `Decimal` of `text`: its non-finite values are read as floats, as Spark's unpickler reads them.
fn decimal(text: &str) -> Result<Node<'_>, KrishivError> {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    if unsigned.starts_with("NaN") || unsigned.starts_with("sNaN") {
        return Ok(Node::Float(f64::NAN));
    }
    if unsigned == "Infinity" {
        return Ok(Node::Float(if text.starts_with('-') {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        }));
    }
    if unsigned.starts_with(|c: char| c.is_ascii_digit()) {
        return Ok(Node::Decimal(text));
    }
    Err(unsupported("a Decimal that is not a number"))
}

/// Writes one pickle (opcodes of protocol 5 and below).
pub(crate) struct Writer {
    out: Vec<u8>,
    memos: u32,
}

impl Writer {
    pub(crate) fn new() -> Self {
        Self {
            out: vec![0x80, 5],
            memos: 0,
        }
    }

    pub(crate) fn finish(mut self) -> Vec<u8> {
        self.out.push(b'.');
        self.out
    }

    pub(crate) fn none(&mut self) {
        self.out.push(b'N');
    }

    pub(crate) fn bool(&mut self, v: bool) {
        self.out.push(if v { 0x88 } else { 0x89 });
    }

    pub(crate) fn int(&mut self, v: i64) {
        if let Ok(v) = i32::try_from(v) {
            self.out.push(b'J');
            self.out.extend(v.to_le_bytes());
        } else {
            self.out.extend([0x8a, 8]);
            self.out.extend(v.to_le_bytes());
        }
    }

    pub(crate) fn float(&mut self, v: f64) {
        self.out.push(b'G');
        self.out.extend(v.to_be_bytes());
    }

    fn sized(&mut self, op: u8, bytes: &[u8]) -> Result<(), KrishivError> {
        let len = u32::try_from(bytes.len()).map_err(|_| refused("a value of 4 GiB or more"))?;
        self.out.push(op);
        self.out.extend(len.to_le_bytes());
        self.out.extend(bytes);
        Ok(())
    }

    pub(crate) fn str(&mut self, v: &str) -> Result<(), KrishivError> {
        self.sized(b'X', v.as_bytes())
    }

    pub(crate) fn bytes(&mut self, v: &[u8]) -> Result<(), KrishivError> {
        self.sized(b'B', v)
    }

    /// `bytearray`, for `spark.sql.execution.pyspark.binaryAsBytes` = false.
    pub(crate) fn bytearray(&mut self, v: &[u8]) -> Result<(), KrishivError> {
        let len = u64::try_from(v.len()).map_err(|_| refused("a value too long"))?;
        self.out.push(0x96);
        self.out.extend(len.to_le_bytes());
        self.out.extend(v);
        Ok(())
    }

    /// `decimal.Decimal(text)`.
    pub(crate) fn decimal(&mut self, text: &str) -> Result<(), KrishivError> {
        self.global("decimal", "Decimal");
        self.str(text)?;
        self.call1();
        Ok(())
    }

    /// Names a callable; its call follows.
    pub(crate) fn global(&mut self, module: &str, name: &str) {
        self.out.push(b'c');
        for part in [module, name] {
            self.out.extend(part.as_bytes());
            self.out.push(b'\n');
        }
    }

    /// Calls the callable below the top with the top as its one argument.
    pub(crate) fn call1(&mut self) {
        self.out.extend([0x85, b'R']);
    }

    pub(crate) fn mark(&mut self) {
        self.out.push(b'(');
    }

    /// The values since the mark as one tuple.
    #[cfg(test)]
    pub(crate) fn tuple(&mut self) {
        self.out.push(b't');
    }

    /// Calls the callable below the mark with the values since it.
    pub(crate) fn call(&mut self) {
        self.out.extend(*b"tR");
    }

    /// An empty list; [`Self::append`] fills it with the values since a mark.
    pub(crate) fn list(&mut self) {
        self.out.push(b']');
    }

    pub(crate) fn append(&mut self) {
        self.out.push(b'e');
    }

    /// An empty dict; [`Self::set_items`] fills it with the keys and values since a mark.
    pub(crate) fn dict(&mut self) {
        self.out.push(b'}');
    }

    pub(crate) fn set_items(&mut self) {
        self.out.push(b'u');
    }

    /// Remembers the top value, for [`Self::recall`].
    pub(crate) fn remember(&mut self) -> u32 {
        let id = self.memos;
        self.memos = self.memos.saturating_add(1);
        self.out.push(b'r');
        self.out.extend(id.to_le_bytes());
        id
    }

    pub(crate) fn recall(&mut self, id: u32) {
        self.out.push(b'j');
        self.out.extend(id.to_le_bytes());
    }

    /// Drops the value on top of the pickle's stack; it stays in the memo.
    #[cfg(test)]
    pub(crate) fn pop(&mut self) {
        self.out.push(b'0');
    }
}

#[cfg(test)]
#[path = "pickle_tests.rs"]
mod tests;
