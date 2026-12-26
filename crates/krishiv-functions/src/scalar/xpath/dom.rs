// SPDX-License-Identifier: Apache-2.0
//! The document `xpath*` reads: a small DOM built from `quick-xml` events.
//!
//! It follows what Spark's JAXP parse yields, as the goldens show: not namespace aware (a prefix is part of
//! the name), line ends and attribute values normalised, the internal DTD subset read (general entities,
//! attribute defaults), adjacent character data and CDATA one text node. `xmlns` attributes are namespace
//! nodes, not attributes (Xalan's `DOM2DTM`). Attributes are kept sorted by name (Xerces' attribute map).
//!
//! Where it differs from Spark, on purpose: an external DTD is refused (Spark opens it), an external general
//! entity reads as empty text (as Spark's, which does not resolve it), a document nested deeper than
//! [`MAX_DEPTH`] or expanding more than [`MAX_EXPANSIONS`] entity references or [`MAX_EXPANDED_BYTES`] bytes
//! is refused (so is one whose default attribute values and namespace nodes copy more than [`MAX_EXPANDED_BYTES`]
//! bytes, and one nesting entities deeper than 16), an entity whose replacement text holds markup is refused, and
//! so is an internal subset that references a parameter entity (Spark expands it).

use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use quick_xml::Reader;
use quick_xml::events::{BytesStart, Event};

/// The deepest element nesting read; deeper is an error, so nothing over a document can overflow the stack.
pub(super) const MAX_DEPTH: usize = 1000;
/// Entity references expanded in one document (the JDK's `entityExpansionLimit` is 64,000).
const MAX_EXPANSIONS: usize = 64_000;
/// Text produced by entity expansion in one document.
const MAX_EXPANDED_BYTES: usize = 16 << 20;
/// Nodes in one document.
const MAX_NODES: usize = 4_000_000;

/// The URI of the `xml` prefix.
const XML_NS: &str = "http://www.w3.org/XML/1998/namespace";

/// A node's id; document order is id order.
pub(super) type NodeId = usize;

/// What a node is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Kind {
    Document,
    Element,
    Attribute,
    Text,
    Comment,
    Pi,
    Namespace,
}

/// One node.
#[derive(Debug)]
pub(super) struct Node {
    pub(super) kind: Kind,
    /// An element's or attribute's qualified name, a PI's target, a namespace node's prefix.
    pub(super) name: String,
    /// Character data, an attribute's value, a PI's data, a namespace's URI.
    pub(super) value: String,
    /// For a text node, the length of its first DOM node (what `getNodeValue` reports).
    first_len: Option<usize>,
    pub(super) parent: Option<NodeId>,
    pub(super) children: Vec<NodeId>,
    pub(super) attrs: Vec<NodeId>,
    pub(super) namespaces: Vec<NodeId>,
    /// The length of the string-value of a document or an element (summed once the document is read).
    sv_len: usize,
    /// The nodes a walk of that string-value visits below the node.
    sv_nodes: usize,
}

/// A parsed document; node 0 is the document node.
#[derive(Debug)]
pub(super) struct Dom {
    nodes: Vec<Node>,
    ids: HashMap<String, NodeId>,
}

impl Dom {
    pub(super) fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id]
    }

    /// The element whose `ID` attribute is `id`.
    pub(super) fn element_by_id(&self, id: &str) -> Option<NodeId> {
        self.ids.get(id).copied()
    }

    pub(super) fn len(&self) -> usize {
        self.nodes.len()
    }

    /// The XPath string-value of `id`.
    pub(super) fn string_value(&self, id: NodeId) -> String {
        let n = self.node(id);
        match n.kind {
            Kind::Document | Kind::Element => {
                let mut out = String::new();
                let mut stack = vec![id];
                while let Some(cur) = stack.pop() {
                    let c = self.node(cur);
                    if c.kind == Kind::Text {
                        out.push_str(&c.value);
                    } else {
                        stack.extend(c.children.iter().rev());
                    }
                }
                out
            }
            _ => n.value.clone(),
        }
    }

    /// The byte length of [`Dom::string_value`] of `id`, without building it.
    pub(super) fn string_len(&self, id: NodeId) -> usize {
        let n = self.node(id);
        match n.kind {
            Kind::Document | Kind::Element => n.sv_len,
            _ => n.value.len(),
        }
    }

    /// The nodes building or comparing the string-value of `id` visits.
    pub(super) fn walk_len(&self, id: NodeId) -> usize {
        self.node(id).sv_nodes
    }

    /// Whether the string-value of `id` is `s`, compared without building it.
    pub(super) fn string_is(&self, id: NodeId, s: &str) -> bool {
        if self.string_len(id) != s.len() {
            return false;
        }
        let n = self.node(id);
        if !matches!(n.kind, Kind::Document | Kind::Element) {
            return n.value == s;
        }
        let mut rest = s.as_bytes();
        let mut stack = vec![id];
        while let Some(cur) = stack.pop() {
            let c = self.node(cur);
            if c.kind == Kind::Text {
                let v = c.value.as_bytes();
                if rest.len() < v.len() || &rest[..v.len()] != v {
                    return false;
                }
                rest = &rest[v.len()..];
            } else {
                stack.extend(c.children.iter().rev());
            }
        }
        rest.is_empty()
    }

    /// DOM `getNodeValue`: `None` for a document or an element.
    pub(super) fn node_value(&self, id: NodeId) -> Option<&str> {
        let n = self.node(id);
        match n.kind {
            Kind::Document | Kind::Element => None,
            Kind::Text => Some(&n.value[..n.first_len.unwrap_or(n.value.len())]),
            _ => Some(&n.value),
        }
    }
}

/// Whether `c` is an XML 1.0 character.
fn is_xml_char(c: char) -> bool {
    matches!(c, '\t' | '\n' | '\r' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}')
}

pub(super) fn is_name_start(c: char) -> bool {
    matches!(c, ':' | '_' | 'A'..='Z' | 'a'..='z'
        | '\u{C0}'..='\u{D6}' | '\u{D8}'..='\u{F6}' | '\u{F8}'..='\u{2FF}' | '\u{370}'..='\u{37D}'
        | '\u{37F}'..='\u{1FFF}' | '\u{200C}'..='\u{200D}' | '\u{2070}'..='\u{218F}'
        | '\u{2C00}'..='\u{2FEF}' | '\u{3001}'..='\u{D7FF}' | '\u{F900}'..='\u{FDCF}'
        | '\u{FDF0}'..='\u{FFFD}' | '\u{10000}'..='\u{EFFFF}')
}

pub(super) fn is_name_char(c: char) -> bool {
    is_name_start(c)
        || matches!(c, '-' | '.' | '0'..='9' | '\u{B7}' | '\u{300}'..='\u{36F}' | '\u{203F}'..='\u{2040}')
}

fn is_name(s: &str) -> bool {
    let mut it = s.chars();
    it.next().is_some_and(is_name_start) && it.all(is_name_char)
}

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

/// The result of reading a document: the message is what is wrong with it.
type Parsed<T> = Result<T, String>;

/// `\r\n` and a lone `\r` are `\n`; every character must be an XML character.
fn normalize_text(raw: &str, out: &mut String) -> Parsed<()> {
    let mut chars = raw.chars().peekable();
    while let Some(c) = chars.next() {
        if !is_xml_char(c) {
            return Err(format!(
                "An invalid XML character (Unicode: 0x{:x}) was found in the document.",
                u32::from(c)
            ));
        }
        if c == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            out.push('\n');
        } else {
            out.push(c);
        }
    }
    Ok(())
}

/// What an attribute's declared type does to its value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum AttType {
    Cdata,
    Id,
    /// Any other type: the value's spaces are collapsed, as an `ID`'s are.
    Token,
}

/// One element's declared attributes.
#[derive(Default)]
struct Attlist {
    /// The first declared type of each attribute wins.
    types: HashMap<String, AttType>,
    /// The attributes that have a default, for the first-default-wins rule.
    defaulted: HashSet<String>,
    /// (attribute, raw value, whether the declaration carrying it is not `CDATA`).
    defaults: Vec<(String, String, bool)>,
}

/// What the internal DTD subset declares.
#[derive(Default)]
struct Dtd {
    /// General entities: `None` is an external one (read as empty).
    entities: HashMap<String, Option<String>>,
    /// Attribute declarations per element name.
    attlists: HashMap<String, Attlist>,
}

impl Dtd {
    /// Reads a `DOCTYPE` event's text.
    fn read(content: &str) -> Parsed<Self> {
        let mut dtd = Self::default();
        let s = content.trim_start_matches(is_space);
        let name_end = s.find(|c: char| is_space(c) || c == '[').unwrap_or(s.len());
        let rest = s[name_end..].trim_start_matches(is_space);
        if rest.starts_with("SYSTEM") || rest.starts_with("PUBLIC") {
            return Err("An external DTD is not read.".to_owned());
        }
        let Some(subset) = rest.strip_prefix('[') else {
            return Ok(dtd);
        };
        let Some(end) = subset.rfind(']') else {
            return Err("The DOCTYPE internal subset is not closed.".to_owned());
        };
        dtd.subset(&subset[..end])?;
        Ok(dtd)
    }

    fn subset(&mut self, s: &str) -> Parsed<()> {
        let mut rest = s;
        loop {
            rest = rest.trim_start_matches(is_space);
            if rest.is_empty() {
                return Ok(());
            }
            if let Some(r) = rest.strip_prefix("<!--") {
                let end = r.find("-->").ok_or("A comment is not closed.")?;
                rest = &r[end + 3..];
            } else if let Some(r) = rest.strip_prefix("<?") {
                let end = r
                    .find("?>")
                    .ok_or("A processing instruction is not closed.")?;
                rest = &r[end + 2..];
            } else if rest.starts_with("<!") {
                let end = decl_end(rest).ok_or("A markup declaration is not closed.")?;
                self.declaration(&rest[2..end])?;
                rest = &rest[end + 1..];
            } else if rest.starts_with('%') {
                // Spark expands a parameter entity; its declarations would be missing here, so refuse.
                return Err(
                    "A parameter-entity reference in the internal subset is not read.".to_owned(),
                );
            } else {
                return Err("Invalid text in the DOCTYPE internal subset.".to_owned());
            }
        }
    }

    fn declaration(&mut self, d: &str) -> Parsed<()> {
        if let Some(r) = d.strip_prefix("ENTITY") {
            let mut t = Tokens(r);
            let first = t.word().ok_or("An entity declaration has no name.")?;
            if first == "%" {
                return Ok(());
            }
            let name = first.to_owned();
            let next = t.peek_quoted();
            if let Some(value) = next {
                // An internal entity: character references are resolved now, the rest at use.
                // Literal line endings are normalised first; a referenced CR or LF stays as written.
                let mut literal = String::new();
                normalize_text(value, &mut literal)?;
                let text = resolve_char_refs(&literal)?;
                self.entities.entry(name).or_insert(Some(text));
            } else {
                self.entities.entry(name).or_insert(None);
            }
        } else if let Some(r) = d.strip_prefix("ATTLIST") {
            let mut t = Tokens(r);
            let element = t
                .word()
                .ok_or("An ATTLIST has no element name.")?
                .to_owned();
            while let Some(attr) = t.word() {
                let attr = attr.to_owned();
                let ty = t.word().ok_or("An ATTLIST attribute has no type.")?;
                // `NOTATION (a|b)`: the enumeration follows the keyword.
                let group = if ty == "NOTATION" {
                    t.word().ok_or("An ATTLIST NOTATION type has no names.")?
                } else {
                    ty
                };
                let kind = match ty {
                    "CDATA" => AttType::Cdata,
                    "ID" => AttType::Id,
                    "IDREF" | "IDREFS" | "ENTITY" | "ENTITIES" | "NMTOKEN" | "NMTOKENS" => {
                        AttType::Token
                    }
                    _ if group.starts_with('(') => AttType::Token,
                    _ => return Err(format!("\"{ty}\" is not an attribute type.")),
                };
                let list = self.attlists.entry(element.clone()).or_default();
                list.types.entry(attr.clone()).or_insert(kind);
                let token = kind != AttType::Cdata;
                if group.starts_with('(') && !group.contains(')') {
                    while t.word().is_some_and(|w| !w.contains(')')) {}
                }
                match t.word() {
                    Some("#FIXED") => {
                        if let Some(v) = t.peek_quoted() {
                            self.add_default(&element, attr, v, token);
                        }
                    }
                    Some("#REQUIRED" | "#IMPLIED") => {}
                    Some(w) if w.starts_with(['"', '\'']) => {
                        if let Some(v) = w.get(1..w.len().saturating_sub(1)) {
                            self.add_default(&element, attr, v, token);
                        }
                    }
                    _ => return Err("An ATTLIST default is not valid.".to_owned()),
                }
            }
        }
        Ok(())
    }

    fn add_default(&mut self, element: &str, attr: String, value: &str, token: bool) {
        // The value is read as an attribute value when the element first uses it (entities may follow).
        let d = self.attlists.entry(element.to_owned()).or_default();
        if d.defaulted.insert(attr.clone()) {
            d.defaults.push((attr, value.to_owned(), token));
        }
    }
}

/// The value of an attribute that is not `CDATA`: no leading or trailing space, one between words. Only
/// `#x20` counts; a referenced tab or line ending stays.
fn collapse_spaces(v: &str) -> String {
    let words: Vec<&str> = v.split(' ').filter(|w| !w.is_empty()).collect();
    words.join(" ")
}

/// Checks the XML declaration's text after `<?xml`: `version` (1.0 or 1.1), then an optional `encoding`, then
/// an optional `standalone`.
fn check_declaration(body: &str) -> Parsed<()> {
    const BAD: &str = "The XML declaration is not well-formed.";
    let mut rest = body;
    // The position, in that order, of the last pseudo-attribute read.
    let mut seen = 0_u8;
    loop {
        let next = rest.trim_start_matches(is_space);
        if next.is_empty() {
            break;
        }
        if next.len() == rest.len() {
            return Err(BAD.to_owned());
        }
        let (name, value) = next.split_once('=').ok_or(BAD)?;
        let value = value.trim_start_matches(is_space);
        let quote = value
            .chars()
            .next()
            .filter(|c| matches!(c, '"' | '\''))
            .ok_or(BAD)?;
        let (value, after) = value[1..].split_once(quote).ok_or(BAD)?;
        seen = match (name.trim_end_matches(is_space), seen) {
            ("version", 0) if matches!(value, "1.0" | "1.1") => 1,
            ("encoding", 1) => 2,
            ("standalone", 1 | 2) if matches!(value, "yes" | "no") => 3,
            _ => return Err(BAD.to_owned()),
        };
        rest = after;
    }
    if seen == 0 {
        return Err(BAD.to_owned());
    }
    Ok(())
}

/// The end of a markup declaration starting at `s`: the `>` outside quotes.
fn decl_end(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    for (i, c) in s.char_indices() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (None, '"' | '\'') => quote = Some(c),
            (None, '>') => return Some(i),
            _ => {}
        }
    }
    None
}

/// A whitespace-separated token reader over a declaration's text.
struct Tokens<'a>(&'a str);

impl<'a> Tokens<'a> {
    fn word(&mut self) -> Option<&'a str> {
        self.0 = self.0.trim_start_matches(is_space);
        if self.0.is_empty() {
            return None;
        }
        if self.0.starts_with(['"', '\'']) {
            // A quoted string is one token, quotes included.
            let q = self.0.chars().next()?;
            let end = self.0[1..].find(q)? + 2;
            let (w, r) = self.0.split_at(end);
            self.0 = r;
            return Some(w);
        }
        let end = self.0.find(is_space).unwrap_or(self.0.len());
        let (w, r) = self.0.split_at(end);
        self.0 = r;
        Some(w)
    }

    /// The inside of the next quoted string, if the next token is one.
    fn peek_quoted(&mut self) -> Option<&'a str> {
        let w = self.word()?;
        let inner = w.strip_prefix(['"', '\''])?;
        inner.get(..inner.len().checked_sub(1)?)
    }
}

/// Replaces the character references of `s` (`&#65;`, `&#x41;`) and leaves entity references.
fn resolve_char_refs(s: &str) -> Parsed<String> {
    let mut out = String::new();
    let mut rest = s;
    while let Some(i) = rest.find("&#") {
        out.push_str(&rest[..i]);
        let r = &rest[i + 2..];
        let end = r.find(';').ok_or("A character reference is not closed.")?;
        out.push(char_ref(&r[..end])?);
        rest = &r[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// The character a reference's number (`65`, `x41`) names.
fn char_ref(n: &str) -> Parsed<char> {
    let code = match n.strip_prefix('x') {
        Some(h) if !h.is_empty() && h.bytes().all(|b| b.is_ascii_hexdigit()) => {
            u32::from_str_radix(h, 16)
        }
        None if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => n.parse::<u32>(),
        _ => return Err("A character reference is not a number.".to_owned()),
    }
    .map_err(|_| "A character reference is not a number.".to_owned())?;
    char::from_u32(code)
        .filter(|c| is_xml_char(*c))
        .ok_or_else(|| format!("The character reference &#{n}; is not an XML character."))
}

/// Entity expansion state.
struct Budget {
    expansions: usize,
    /// Bytes produced by entity expansion and copied as default attribute values.
    bytes: usize,
    /// Bytes of namespace nodes.
    ns_bytes: usize,
}

impl Budget {
    fn charge(&mut self, n: usize) -> Parsed<()> {
        self.bytes = self.bytes.saturating_add(n);
        if self.bytes > MAX_EXPANDED_BYTES {
            return Err("Entity expansion exceeds the limit.".to_owned());
        }
        Ok(())
    }

    fn charge_ns(&mut self, n: usize) -> Parsed<()> {
        self.ns_bytes = self.ns_bytes.saturating_add(n);
        if self.ns_bytes > MAX_EXPANDED_BYTES {
            return Err("The namespace declarations in scope exceed the limit.".to_owned());
        }
        Ok(())
    }
}

/// Appends the expansion of entity `name` to `out`; `attr` normalises whitespace as an attribute value does.
fn expand_entity(
    name: &str,
    dtd: &Dtd,
    budget: &mut Budget,
    depth: usize,
    attr: bool,
    out: &mut String,
) -> Parsed<()> {
    let predefined = match name {
        "lt" => Some('<'),
        "gt" => Some('>'),
        "amp" => Some('&'),
        "quot" => Some('"'),
        "apos" => Some('\''),
        _ => None,
    };
    match predefined {
        Some(c) => {
            // One written in the document is bounded by it; one in replacement text is expansion.
            if depth > 0 {
                budget.charge(1)?;
            }
            out.push(c);
        }
        None => {
            let Some(def) = dtd.entities.get(name) else {
                return Err(format!(
                    "The entity \"{name}\" was referenced, but not declared."
                ));
            };
            budget.expansions += 1;
            if budget.expansions > MAX_EXPANSIONS || depth > 16 {
                return Err("Entity expansion exceeds the limit.".to_owned());
            }
            // An external entity is not read.
            let Some(text) = def else { return Ok(()) };
            let mut rest = text.as_str();
            while let Some(i) = rest.find('&') {
                push_literal(&rest[..i], attr, out, budget)?;
                let r = &rest[i + 1..];
                let end = r.find(';').ok_or("An entity reference is not closed.")?;
                if let Some(n) = r[..end].strip_prefix('#') {
                    // `&#38;#60;` declares the text `&#60;`, a reference read at use: data, not markup.
                    let c = char_ref(n)?;
                    budget.charge(c.len_utf8())?;
                    out.push(c);
                } else {
                    expand_entity(&r[..end], dtd, budget, depth + 1, attr, out)?;
                }
                rest = &r[end + 1..];
            }
            push_literal(rest, attr, out, budget)?;
        }
    }
    Ok(())
}

/// Entity replacement text that is not a reference: no markup, whitespace as the context folds it.
fn push_literal(s: &str, attr: bool, out: &mut String, budget: &mut Budget) -> Parsed<()> {
    budget.charge(s.len())?;
    if s.contains('<') {
        return Err("An entity whose replacement text holds markup is not read.".to_owned());
    }
    if attr {
        out.extend(s.chars().map(|c| if is_space(c) { ' ' } else { c }));
    } else {
        out.push_str(s);
    }
    Ok(())
}

/// Where the reader is.
#[derive(PartialEq)]
enum Phase {
    Prolog,
    Content,
    Epilog,
}

struct Builder {
    nodes: Vec<Node>,
    want_ns: bool,
    dtd: Dtd,
    budget: Budget,
    /// The open elements.
    stack: Vec<NodeId>,
    /// The text node still taking characters, if any.
    text: Option<NodeId>,
    /// In-scope namespace declarations per open element (prefix, uri).
    scopes: Vec<Rc<Scope>>,
    /// Default attributes per element name, read as attribute values the first time an element uses them.
    resolved: HashMap<String, Defaulted>,
    /// The first element carrying each value of a DTD-declared `ID` attribute.
    ids: HashMap<String, NodeId>,
    /// The most nodes the document may hold ([`MAX_NODES`]; a parameter so a test can use a small one).
    max_nodes: usize,
}

type Scope = Vec<(String, String)>;
/// An element's default attributes, read as attribute values.
type Defaulted = Rc<[(String, String)]>;

impl Builder {
    fn push(&mut self, kind: Kind, name: String, value: String, parent: NodeId) -> Parsed<NodeId> {
        if self.nodes.len() >= self.max_nodes {
            return Err("The document has too many nodes.".to_owned());
        }
        self.nodes.push(Node {
            kind,
            name,
            value,
            first_len: None,
            parent: Some(parent),
            children: Vec::new(),
            attrs: Vec::new(),
            namespaces: Vec::new(),
            sv_len: 0,
            sv_nodes: 0,
        });
        Ok(self.nodes.len() - 1)
    }

    fn parent(&self) -> NodeId {
        self.stack.last().copied().unwrap_or(0)
    }

    fn child(&mut self, kind: Kind, name: String, value: String) -> Parsed<NodeId> {
        let p = self.parent();
        let id = self.push(kind, name, value, p)?;
        self.nodes[p].children.push(id);
        Ok(id)
    }

    /// Text goes to the open text node, or to a new one.
    fn add_text(&mut self, s: &str) -> Parsed<()> {
        if s.is_empty() {
            return Ok(());
        }
        let id = match self.text {
            Some(id) => id,
            None => {
                let id = self.child(Kind::Text, String::new(), String::new())?;
                self.text = Some(id);
                id
            }
        };
        self.nodes[id].value.push_str(s);
        Ok(())
    }

    /// CDATA ends the text node's first DOM node (a text node in front of it) and is one itself.
    fn add_cdata(&mut self, s: &str) -> Parsed<()> {
        if let Some(id) = self.text {
            let len = self.nodes[id].value.len();
            self.nodes[id].first_len.get_or_insert(len);
            self.nodes[id].value.push_str(s);
        } else {
            let id = self.child(Kind::Text, String::new(), s.to_owned())?;
            self.nodes[id].first_len = Some(s.len());
            self.text = Some(id);
        }
        Ok(())
    }

    fn start(&mut self, e: &BytesStart<'_>, empty: bool) -> Parsed<()> {
        if self.stack.len() >= MAX_DEPTH {
            return Err("The document is nested too deeply.".to_owned());
        }
        self.text = None;
        let name = utf8(e.name().as_ref())?;
        if !is_name(&name) {
            return Err(format!("The element type \"{name}\" is not a name."));
        }
        let el = self.child(Kind::Element, name.clone(), String::new())?;
        // Attributes, sorted by name; declarations are namespace nodes.
        let mut attrs: Vec<(String, String)> = Vec::new();
        for a in e.attributes() {
            let a = a.map_err(|e| e.to_string())?;
            let key = utf8(a.key.as_ref())?;
            if !is_name(&key) {
                return Err(format!("The attribute \"{key}\" is not a name."));
            }
            let value = self.attr_value(&utf8(&a.value)?)?;
            attrs.push((key, value));
        }
        if let Some(list) = self.dtd.attlists.get(&name) {
            for (k, v) in &mut attrs {
                if list.types.get(k).is_some_and(|t| *t != AttType::Cdata) {
                    *v = collapse_spaces(v);
                }
            }
        }
        if let Some(defaults) = self.resolved_defaults(&name)? {
            let present: HashSet<String> = attrs.iter().map(|(a, _)| a.clone()).collect();
            for (k, v) in defaults.iter() {
                if !present.contains(k) {
                    self.budget.charge(k.len() + v.len())?;
                    attrs.push((k.clone(), v.clone()));
                }
            }
        }
        if let Some(list) = self.dtd.attlists.get(&name) {
            for (k, v) in &attrs {
                if !v.is_empty() && list.types.get(k) == Some(&AttType::Id) {
                    self.budget.charge(v.len())?;
                    self.ids.entry(v.clone()).or_insert(el);
                }
            }
        }
        attrs.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        let mut decls: Scope = Vec::new();
        for (k, v) in attrs {
            if let Some(prefix) = ns_prefix(&k) {
                // `xml` always has its own node; declaring it adds none.
                if self.want_ns && prefix != "xml" {
                    decls.push((prefix.to_owned(), v));
                }
            } else {
                let id = self.push(Kind::Attribute, k, v, el)?;
                self.nodes[el].attrs.push(id);
            }
        }
        let scope = if self.want_ns {
            let scope = self.next_scope(decls);
            let xml = self.push(Kind::Namespace, "xml".to_owned(), XML_NS.to_owned(), el)?;
            self.nodes[el].namespaces.push(xml);
            for (p, u) in scope.iter() {
                self.budget.charge_ns(p.len() + u.len())?;
                let id = self.push(Kind::Namespace, p.clone(), u.clone(), el)?;
                self.nodes[el].namespaces.push(id);
            }
            Some(scope)
        } else {
            None
        };
        if !empty {
            self.stack.push(el);
            if let Some(scope) = scope {
                self.scopes.push(scope);
            }
        }
        Ok(())
    }

    /// The scope inside an element that declares `decls` (shared with its parent when it declares none).
    fn next_scope(&self, decls: Scope) -> Rc<Scope> {
        let parent = self.scopes.last().cloned().unwrap_or_default();
        if decls.is_empty() {
            return parent;
        }
        let declared: HashSet<&str> = decls.iter().map(|(p, _)| p.as_str()).collect();
        let mut scope: Scope = parent
            .iter()
            .filter(|(p, _)| !declared.contains(p.as_str()))
            .cloned()
            .collect();
        // An empty declaration (`xmlns:p=""`, `xmlns=""`) is a namespace node too: the parse is not namespace
        // aware, so it is an attribute like any other to Xalan.
        scope.extend(decls);
        Rc::new(scope)
    }

    /// The default attributes of elements called `name`, read as attribute values once.
    fn resolved_defaults(&mut self, name: &str) -> Parsed<Option<Defaulted>> {
        if let Some(r) = self.resolved.get(name) {
            return Ok(Some(Rc::clone(r)));
        }
        let Some(raw) = self.dtd.attlists.get(name).map(|d| d.defaults.clone()) else {
            return Ok(None);
        };
        let mut list = Vec::with_capacity(raw.len());
        for (k, v, token) in raw {
            let mut v = self.attr_value(&v)?;
            if token {
                v = collapse_spaces(&v);
            }
            list.push((k, v));
        }
        let list: Defaulted = Rc::from(list);
        self.resolved.insert(name.to_owned(), Rc::clone(&list));
        Ok(Some(list))
    }

    /// An attribute value: references expanded, literal whitespace folded to spaces.
    fn attr_value(&mut self, raw: &str) -> Parsed<String> {
        let mut out = String::new();
        let mut chars = raw.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '<' => {
                    return Err("The '<' character cannot be used in attribute values.".to_owned());
                }
                '&' => {
                    let mut name = String::new();
                    loop {
                        match chars.next() {
                            Some(';') => break,
                            Some(c) => name.push(c),
                            None => return Err("An entity reference is not closed.".to_owned()),
                        }
                    }
                    if let Some(n) = name.strip_prefix('#') {
                        out.push(char_ref(n)?);
                    } else {
                        expand_entity(&name, &self.dtd, &mut self.budget, 0, true, &mut out)?;
                    }
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        chars.next();
                    }
                    out.push(' ');
                }
                c if is_space(c) => out.push(' '),
                c if !is_xml_char(c) => {
                    return Err(format!(
                        "An invalid XML character (Unicode: 0x{:x}) was found in the attribute value.",
                        u32::from(c)
                    ));
                }
                c => out.push(c),
            }
        }
        Ok(out)
    }
}

/// The prefix a `xmlns` declaration binds (`""` for the default namespace), `None` for other attributes.
fn ns_prefix(attr: &str) -> Option<&str> {
    if attr == "xmlns" {
        Some("")
    } else {
        attr.strip_prefix("xmlns:")
    }
}

fn utf8(b: &[u8]) -> Parsed<String> {
    String::from_utf8(b.to_vec()).map_err(|_| "The document is not valid UTF-8.".to_owned())
}

/// Reads `text` as a document; `want_ns` also builds the namespace nodes (only the `namespace` axis reads
/// them). `Err` is the reason it is not a well-formed document.
pub(super) fn parse(text: &str, want_ns: bool) -> Parsed<Dom> {
    parse_with(text, want_ns, MAX_NODES)
}

/// [`parse`] with a limit of `max_nodes` nodes.
pub(super) fn parse_with(text: &str, want_ns: bool, max_nodes: usize) -> Parsed<Dom> {
    let mut b = Builder {
        max_nodes,
        nodes: vec![Node {
            kind: Kind::Document,
            name: String::new(),
            value: String::new(),
            first_len: None,
            parent: None,
            children: Vec::new(),
            attrs: Vec::new(),
            namespaces: Vec::new(),
            sv_len: 0,
            sv_nodes: 0,
        }],
        want_ns,
        dtd: Dtd::default(),
        budget: Budget {
            expansions: 0,
            bytes: 0,
            ns_bytes: 0,
        },
        stack: Vec::new(),
        text: None,
        scopes: Vec::new(),
        resolved: HashMap::new(),
        ids: HashMap::new(),
    };
    // A byte order mark is character data to a parser handed characters (Java's `StringReader`).
    if text.starts_with('\u{feff}') {
        return Err("Content is not allowed in prolog.".to_owned());
    }
    let mut reader = Reader::from_str(text);
    reader.config_mut().trim_text(false);
    let mut phase = Phase::Prolog;
    let mut doctype = false;
    let mut root = false;
    loop {
        let before = usize::try_from(reader.buffer_position()).map_err(|e| e.to_string())?;
        let event = reader.read_event().map_err(|e| e.to_string())?;
        match event {
            Event::Decl(d) => {
                if before != 0 {
                    return Err(
                        "The processing instruction target matching \"[xX][mM][lL]\" is not allowed."
                            .to_owned(),
                    );
                }
                let d = utf8(&d)?;
                check_declaration(d.strip_prefix("xml").unwrap_or(&d))?;
            }
            Event::DocType(d) => {
                if phase != Phase::Prolog || doctype {
                    return Err("A DOCTYPE is not allowed here.".to_owned());
                }
                doctype = true;
                b.dtd = Dtd::read(&utf8(&d)?)?;
            }
            Event::Start(e) | Event::Empty(e) if phase == Phase::Epilog => {
                let _ = e;
                return Err(
                    "The markup in the document following the root element must be well-formed."
                        .to_owned(),
                );
            }
            Event::Start(e) => {
                phase = Phase::Content;
                root = true;
                b.start(&e, false)?;
            }
            Event::Empty(e) => {
                root = true;
                b.start(&e, true)?;
                if b.stack.is_empty() {
                    phase = Phase::Epilog;
                }
            }
            Event::End(_) => {
                b.text = None;
                b.stack.pop();
                b.scopes.pop();
                if b.stack.is_empty() {
                    phase = Phase::Epilog;
                }
            }
            Event::Text(t) => {
                let s = t.decode().map_err(|e| e.to_string())?;
                if phase == Phase::Content {
                    if s.contains("]]>") {
                        return Err(
                            "The character sequence \"]]>\" must not appear in content.".to_owned()
                        );
                    }
                    let mut norm = String::new();
                    normalize_text(&s, &mut norm)?;
                    b.add_text(&norm)?;
                } else if !s.chars().all(is_space) {
                    return Err(if phase == Phase::Prolog {
                        "Content is not allowed in prolog.".to_owned()
                    } else {
                        "Content is not allowed in trailing section.".to_owned()
                    });
                }
            }
            Event::CData(c) if phase == Phase::Content => {
                let mut norm = String::new();
                normalize_text(&c.decode().map_err(|e| e.to_string())?, &mut norm)?;
                b.add_cdata(&norm)?;
            }
            Event::GeneralRef(r) if phase == Phase::Content => {
                let mut s = String::new();
                if r.is_char_ref() {
                    let c = r
                        .resolve_char_ref()
                        .map_err(|e| e.to_string())?
                        .ok_or("A character reference is not valid.")?;
                    if !is_xml_char(c) {
                        return Err("A character reference is not an XML character.".to_owned());
                    }
                    s.push(c);
                } else {
                    let name = r.decode().map_err(|e| e.to_string())?;
                    expand_entity(&name, &b.dtd, &mut b.budget, 0, false, &mut s)?;
                }
                b.add_text(&s)?;
            }
            Event::CData(_) | Event::GeneralRef(_) => {
                return Err("Content is not allowed in prolog.".to_owned());
            }
            Event::Comment(c) => {
                let mut norm = String::new();
                let s = c.decode().map_err(|e| e.to_string())?;
                if s.contains("--") || s.ends_with('-') {
                    return Err("The string \"--\" is not permitted within comments.".to_owned());
                }
                normalize_text(&s, &mut norm)?;
                b.text = None;
                b.child(Kind::Comment, String::new(), norm)?;
            }
            Event::PI(p) => {
                let target = utf8(p.target())?;
                if !is_name(&target) || target.eq_ignore_ascii_case("xml") {
                    return Err(
                        "The processing instruction target matching \"[xX][mM][lL]\" is not allowed."
                            .to_owned(),
                    );
                }
                let data = p.content().to_vec();
                let data = utf8(&data)?;
                let mut norm = String::new();
                normalize_text(data.trim_start_matches(is_space), &mut norm)?;
                b.text = None;
                b.child(Kind::Pi, target, norm)?;
            }
            Event::Eof => break,
        }
    }
    if !root {
        return Err("Premature end of file.".to_owned());
    }
    if !b.stack.is_empty() {
        return Err(
            "XML document structures must start and end within the same entity.".to_owned(),
        );
    }
    // A node's id is below its children's, so one pass from the end sums the text under each element.
    for i in (0..b.nodes.len()).rev() {
        if matches!(b.nodes[i].kind, Kind::Document | Kind::Element) {
            let total = b.nodes[i]
                .children
                .iter()
                .map(|&c| match b.nodes[c].kind {
                    Kind::Text => b.nodes[c].value.len(),
                    Kind::Element => b.nodes[c].sv_len,
                    _ => 0,
                })
                .sum();
            let walked = b.nodes[i]
                .children
                .iter()
                .map(|&c| 1 + b.nodes[c].sv_nodes)
                .sum();
            b.nodes[i].sv_len = total;
            b.nodes[i].sv_nodes = walked;
        }
    }
    Ok(Dom {
        nodes: b.nodes,
        ids: b.ids,
    })
}
