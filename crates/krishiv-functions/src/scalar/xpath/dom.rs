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
//! is refused, and an entity whose replacement text holds markup is refused.

use std::collections::HashMap;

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
}

/// A parsed document; node 0 is the document node.
#[derive(Debug)]
pub(super) struct Dom {
    nodes: Vec<Node>,
}

impl Dom {
    pub(super) fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id]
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

/// What the internal DTD subset declares.
#[derive(Default)]
struct Dtd {
    /// General entities: `None` is an external one (read as empty).
    entities: HashMap<String, Option<String>>,
    /// Attribute defaults per element name: (attribute, value).
    defaults: HashMap<String, Vec<(String, String)>>,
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
                // A parameter-entity reference: not expanded.
                let end = rest
                    .find(';')
                    .ok_or("A parameter-entity reference is not closed.")?;
                rest = &rest[end + 1..];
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
                let text = resolve_char_refs(value)?;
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
                if ty.starts_with('(') && !ty.contains(')') {
                    while t.word().is_some_and(|w| !w.contains(')')) {}
                }
                match t.word() {
                    Some("#FIXED") => {
                        if let Some(v) = t.peek_quoted() {
                            self.add_default(&element, attr, v)?;
                        }
                    }
                    Some("#REQUIRED" | "#IMPLIED") => {}
                    Some(w) if w.starts_with(['"', '\'']) => {
                        if let Some(v) = w.get(1..w.len().saturating_sub(1)) {
                            self.add_default(&element, attr, v)?;
                        }
                    }
                    _ => return Err("An ATTLIST default is not valid.".to_owned()),
                }
            }
        }
        Ok(())
    }

    fn add_default(&mut self, element: &str, attr: String, value: &str) -> Parsed<()> {
        let text = resolve_char_refs(value)?;
        let list = self.defaults.entry(element.to_owned()).or_default();
        if !list.iter().any(|(a, _)| *a == attr) {
            list.push((attr, text));
        }
        Ok(())
    }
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
        Some(h) => u32::from_str_radix(h, 16),
        None => n.parse::<u32>(),
    }
    .map_err(|_| "A character reference is not a number.".to_owned())?;
    char::from_u32(code)
        .filter(|c| is_xml_char(*c))
        .ok_or_else(|| format!("The character reference &#{n}; is not an XML character."))
}

/// Entity expansion state.
struct Budget {
    expansions: usize,
    bytes: usize,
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
    match name {
        "lt" => out.push('<'),
        "gt" => out.push('>'),
        "amp" => out.push('&'),
        "quot" => out.push('"'),
        "apos" => out.push('\''),
        _ => {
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
                push_literal(&rest[..i], attr, out)?;
                let r = &rest[i + 1..];
                let end = r.find(';').ok_or("An entity reference is not closed.")?;
                expand_entity(&r[..end], dtd, budget, depth + 1, attr, out)?;
                rest = &r[end + 1..];
            }
            push_literal(rest, attr, out)?;
            budget.bytes += out.len();
            if budget.bytes > MAX_EXPANDED_BYTES {
                return Err("Entity expansion exceeds the limit.".to_owned());
            }
        }
    }
    Ok(())
}

/// Entity replacement text that is not a reference: no markup, whitespace as the context folds it.
fn push_literal(s: &str, attr: bool, out: &mut String) -> Parsed<()> {
    if s.contains('<') {
        return Err("An entity whose replacement text holds markup is not read.".to_owned());
    }
    if attr {
        out.extend(s.chars().map(|c| if is_space(c) { ' ' } else { c }));
    } else {
        normalize_text(s, out)?;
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
    scopes: Vec<Vec<(String, String)>>,
}

impl Builder {
    fn push(&mut self, kind: Kind, name: String, value: String, parent: NodeId) -> Parsed<NodeId> {
        if self.nodes.len() >= MAX_NODES {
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
        if let Some(defaults) = self.dtd.defaults.get(&name) {
            for (k, v) in defaults {
                if !attrs.iter().any(|(a, _)| a == k) {
                    attrs.push((k.clone(), v.clone()));
                }
            }
        }
        attrs.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
        let mut scope = self.scopes.last().cloned().unwrap_or_default();
        for (k, v) in attrs {
            if let Some(prefix) = ns_prefix(&k) {
                scope.retain(|(p, _)| p != prefix);
                scope.push((prefix.to_owned(), v));
            } else {
                let id = self.push(Kind::Attribute, k, v, el)?;
                self.nodes[el].attrs.push(id);
            }
        }
        if self.want_ns {
            let xml = self.push(Kind::Namespace, "xml".to_owned(), XML_NS.to_owned(), el)?;
            self.nodes[el].namespaces.push(xml);
            for (p, u) in scope.clone() {
                if !u.is_empty() {
                    let id = self.push(Kind::Namespace, p, u, el)?;
                    self.nodes[el].namespaces.push(id);
                }
            }
        }
        if !empty {
            self.stack.push(el);
            self.scopes.push(scope);
        }
        Ok(())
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
    let mut b = Builder {
        nodes: vec![Node {
            kind: Kind::Document,
            name: String::new(),
            value: String::new(),
            first_len: None,
            parent: None,
            children: Vec::new(),
            attrs: Vec::new(),
            namespaces: Vec::new(),
        }],
        want_ns,
        dtd: Dtd::default(),
        budget: Budget {
            expansions: 0,
            bytes: 0,
        },
        stack: Vec::new(),
        text: None,
        scopes: Vec::new(),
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
            Event::Decl(_) => {
                if before != 0 {
                    return Err(
                        "The processing instruction target matching \"[xX][mM][lL]\" is not allowed."
                            .to_owned(),
                    );
                }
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
    Ok(Dom { nodes: b.nodes })
}
