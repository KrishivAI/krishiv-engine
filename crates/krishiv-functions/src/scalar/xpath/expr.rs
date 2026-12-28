// SPDX-License-Identifier: Apache-2.0
//! XPath 1.0 text into an expression tree.
//!
//! Spark compiles the path with the JDK's Xalan; a path that does not compile, calls a function Xalan does not
//! have (or one with the wrong number of arguments), names a variable (no resolver is set) or a prefixed
//! function (no extension provider is set) fails the call. A prefixed name test compiles and matches nothing:
//! the document is not namespace aware and no prefix is bound.

/// The axes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Axis {
    Child,
    Descendant,
    Parent,
    Ancestor,
    FollowingSibling,
    PrecedingSibling,
    Following,
    Preceding,
    Attribute,
    Namespace,
    This,
    DescendantOrSelf,
    AncestorOrSelf,
}

/// A node test.
#[derive(Clone, PartialEq, Debug)]
pub(super) enum Test {
    /// `*`.
    Any,
    /// A name without a prefix.
    Name(String),
    /// A name compared whole, as Xalan's descendant iterator does (it filters on the expanded name, which
    /// for this document is the qualified name; every other axis compares the local part).
    Exact(String),
    /// A name with a prefix (`p:n`, `p:*`): no node has a bound prefix, so none matches.
    Prefixed,
    /// `node()`.
    Node,
    Text,
    Comment,
    /// `processing-instruction()` with its optional target.
    Pi(Option<String>),
}

/// One location step.
#[derive(Clone, Debug)]
pub(super) struct Step {
    pub(super) axis: Axis,
    pub(super) test: Test,
    pub(super) preds: Vec<Expr>,
}

/// Binary operators.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Op {
    Or,
    And,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

/// An expression.
#[derive(Clone, Debug)]
pub(super) enum Expr {
    Num(f64),
    Str(String),
    Bin(Op, Box<Expr>, Box<Expr>),
    Neg(Box<Expr>),
    Union(Box<Expr>, Box<Expr>),
    /// A call of a core function.
    Call(Func, Vec<Expr>),
    /// `base` (when present) then `steps`; `absolute` starts at the document node.
    Path {
        base: Option<Box<Expr>>,
        absolute: bool,
        steps: Vec<Step>,
    },
    /// A primary expression with predicates (`(a|b)[1]`).
    Filter(Box<Expr>, Vec<Expr>),
    /// An expression in parentheses: Xalan treats a predicate with one in it as maybe positional.
    Group(Box<Expr>),
}

/// The functions Xalan's XPath 1.0 has, plus `current`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Func {
    Last,
    Position,
    Count,
    Id,
    LocalName,
    NamespaceUri,
    Name,
    String,
    Concat,
    StartsWith,
    Contains,
    SubstringBefore,
    SubstringAfter,
    Substring,
    StringLength,
    NormalizeSpace,
    Translate,
    Boolean,
    Not,
    True,
    False,
    Lang,
    Number,
    Sum,
    Floor,
    Ceiling,
    Round,
    Current,
}

/// A function by name with its argument range.
fn function(name: &str) -> Option<(Func, usize, usize)> {
    const MANY: usize = usize::MAX;
    Some(match name {
        "last" => (Func::Last, 0, 0),
        "position" => (Func::Position, 0, 0),
        "count" => (Func::Count, 1, 1),
        "id" => (Func::Id, 1, 1),
        "local-name" => (Func::LocalName, 0, 1),
        "namespace-uri" => (Func::NamespaceUri, 0, 1),
        "name" => (Func::Name, 0, 1),
        "string" => (Func::String, 0, 1),
        "concat" => (Func::Concat, 2, MANY),
        "starts-with" => (Func::StartsWith, 2, 2),
        "contains" => (Func::Contains, 2, 2),
        "substring-before" => (Func::SubstringBefore, 2, 2),
        "substring-after" => (Func::SubstringAfter, 2, 2),
        "substring" => (Func::Substring, 2, 3),
        "string-length" => (Func::StringLength, 0, 1),
        "normalize-space" => (Func::NormalizeSpace, 0, 1),
        "translate" => (Func::Translate, 3, 3),
        "boolean" => (Func::Boolean, 1, 1),
        "not" => (Func::Not, 1, 1),
        "true" => (Func::True, 0, 0),
        "false" => (Func::False, 0, 0),
        "lang" => (Func::Lang, 1, 1),
        "number" => (Func::Number, 0, 1),
        "sum" => (Func::Sum, 1, 1),
        "floor" => (Func::Floor, 1, 1),
        "ceiling" => (Func::Ceiling, 1, 1),
        "round" => (Func::Round, 1, 1),
        "current" => (Func::Current, 0, 0),
        _ => return None,
    })
}

/// The longest path text compiled: tokens and the tree are built from all of it.
const MAX_EXPR_BYTES: usize = 1 << 20;
/// How deeply expressions may nest.
const MAX_EXPR_DEPTH: usize = 100;
/// Binary and union operators in one expression: a chain `1+1+...` builds a tree as deep as it is long, and
/// compile, evaluation and drop recurse over that tree.
const MAX_EXPR_OPS: usize = 256;
/// Location steps in one expression (`//a//a//a...` is one step per name; compile and evaluation walk them).
const MAX_EXPR_STEPS: usize = 4096;

#[derive(Clone, PartialEq, Debug)]
enum Tok {
    Num(f64),
    Lit(String),
    /// A name, possibly `prefix:local` or `prefix:*`, or `*`.
    Name(String),
    Var,
    Slash,
    DSlash,
    Dot,
    DDot,
    At,
    ColonColon,
    LParen,
    RParen,
    LBracket,
    RBracket,
    Comma,
    Pipe,
    Op(Op),
    Star,
}

fn ncname_start(c: char) -> bool {
    c != ':' && super::dom::is_name_start(c)
}

fn ncname_char(c: char) -> bool {
    c != ':' && super::dom::is_name_char(c)
}

/// Splits `src` into tokens; whether `*`, `and`, `or`, `div` and `mod` are operators follows the previous token.
fn lex(src: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = src.chars().collect();
    let mut toks: Vec<Tok> = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if matches!(c, ' ' | '\t' | '\r' | '\n') {
            i += 1;
            continue;
        }
        // After an operand, a name or `*` is an operator.
        let operand_before = matches!(
            toks.last(),
            Some(
                Tok::Num(_)
                    | Tok::Lit(_)
                    | Tok::Name(_)
                    | Tok::Dot
                    | Tok::DDot
                    | Tok::RParen
                    | Tok::RBracket
                    | Tok::Star
            )
        ) && !matches!(toks.last(), Some(Tok::Op(_)));
        match c {
            '(' => {
                toks.push(Tok::LParen);
                i += 1;
            }
            ')' => {
                toks.push(Tok::RParen);
                i += 1;
            }
            '[' => {
                toks.push(Tok::LBracket);
                i += 1;
            }
            ']' => {
                toks.push(Tok::RBracket);
                i += 1;
            }
            ',' => {
                toks.push(Tok::Comma);
                i += 1;
            }
            '@' => {
                toks.push(Tok::At);
                i += 1;
            }
            '|' => {
                toks.push(Tok::Pipe);
                i += 1;
            }
            '+' => {
                toks.push(Tok::Op(Op::Add));
                i += 1;
            }
            '-' => {
                toks.push(Tok::Op(Op::Sub));
                i += 1;
            }
            '=' => {
                toks.push(Tok::Op(Op::Eq));
                i += 1;
            }
            '!' if chars.get(i + 1) == Some(&'=') => {
                toks.push(Tok::Op(Op::Ne));
                i += 2;
            }
            '<' | '>' => {
                let eq = chars.get(i + 1) == Some(&'=');
                toks.push(Tok::Op(match (c, eq) {
                    ('<', false) => Op::Lt,
                    ('<', true) => Op::Le,
                    (_, false) => Op::Gt,
                    (_, true) => Op::Ge,
                }));
                i += 1 + usize::from(eq);
            }
            '/' => {
                if chars.get(i + 1) == Some(&'/') {
                    toks.push(Tok::DSlash);
                    i += 2;
                } else {
                    toks.push(Tok::Slash);
                    i += 1;
                }
            }
            ':' if chars.get(i + 1) == Some(&':') => {
                toks.push(Tok::ColonColon);
                i += 2;
            }
            '*' => {
                if operand_before {
                    toks.push(Tok::Op(Op::Mul));
                } else {
                    toks.push(Tok::Star);
                }
                i += 1;
            }
            '$' => {
                toks.push(Tok::Var);
                i += 1;
            }
            '"' | '\'' => {
                let end = chars[i + 1..]
                    .iter()
                    .position(|x| *x == c)
                    .ok_or("A literal is not closed.")?;
                toks.push(Tok::Lit(chars[i + 1..i + 1 + end].iter().collect()));
                i += end + 2;
            }
            '.' if chars.get(i + 1) == Some(&'.') => {
                toks.push(Tok::DDot);
                i += 2;
            }
            '.' if !chars.get(i + 1).is_some_and(char::is_ascii_digit) => {
                toks.push(Tok::Dot);
                i += 1;
            }
            '0'..='9' | '.' => {
                let start = i;
                while chars.get(i).is_some_and(char::is_ascii_digit) {
                    i += 1;
                }
                if chars.get(i) == Some(&'.') {
                    i += 1;
                    while chars.get(i).is_some_and(char::is_ascii_digit) {
                        i += 1;
                    }
                }
                let text: String = chars[start..i].iter().collect();
                toks.push(Tok::Num(
                    text.parse().map_err(|_| "A number is not valid.")?,
                ));
            }
            c if ncname_start(c) => {
                let start = i;
                while chars.get(i).is_some_and(|x| ncname_char(*x)) {
                    i += 1;
                }
                // `prefix:local` and `prefix:*` (but not `axis::`).
                if chars.get(i) == Some(&':') && chars.get(i + 1) != Some(&':') {
                    if chars.get(i + 1) == Some(&'*') {
                        i += 2;
                    } else if chars.get(i + 1).is_some_and(|x| ncname_start(*x)) {
                        i += 1;
                        while chars.get(i).is_some_and(|x| ncname_char(*x)) {
                            i += 1;
                        }
                    } else {
                        return Err("A name after the prefix was expected.".to_owned());
                    }
                }
                let name: String = chars[start..i].iter().collect();
                if operand_before {
                    match name.as_str() {
                        "and" => toks.push(Tok::Op(Op::And)),
                        "or" => toks.push(Tok::Op(Op::Or)),
                        "div" => toks.push(Tok::Op(Op::Div)),
                        "mod" => toks.push(Tok::Op(Op::Mod)),
                        _ => return Err(format!("An operator was expected before \"{name}\".")),
                    }
                } else {
                    toks.push(Tok::Name(name));
                }
            }
            _ => {
                return Err(format!(
                    "The character '{c}' is not valid in an XPath expression."
                ));
            }
        }
    }
    Ok(toks)
}

struct Parser {
    toks: Vec<Tok>,
    at: usize,
    depth: usize,
    ops: usize,
    steps: usize,
}

/// A compiled path.
#[derive(Debug)]
pub(super) struct Compiled {
    pub(super) expr: Expr,
    /// Whether the path walks the `namespace` axis (the document then builds namespace nodes).
    pub(super) namespaces: bool,
}

/// Compiles `src`.
pub(super) fn compile(src: &str) -> Result<Compiled, String> {
    if src.len() > MAX_EXPR_BYTES {
        return Err("The XPath expression is too long.".to_owned());
    }
    let mut p = Parser {
        toks: lex(src)?,
        at: 0,
        depth: 0,
        ops: 0,
        steps: 0,
    };
    let mut expr = p.or()?;
    fold_descendants(&mut expr);
    if p.at != p.toks.len() {
        return Err("The XPath expression has extra tokens.".to_owned());
    }
    let namespaces = uses_namespaces(&expr);
    Ok(Compiled { expr, namespaces })
}

/// Marks the name tests Xalan compares whole, then folds `descendant-or-self::node()/child::name` into one
/// descendant step.
fn fold_descendants(e: &mut Expr) {
    match e {
        Expr::Num(_) | Expr::Str(_) => {}
        Expr::Bin(_, a, b) | Expr::Union(a, b) => {
            fold_descendants(a);
            fold_descendants(b);
        }
        Expr::Neg(a) | Expr::Group(a) => fold_descendants(a),
        Expr::Call(_, args) => args.iter_mut().for_each(fold_descendants),
        Expr::Filter(a, preds) => {
            fold_descendants(a);
            preds.iter_mut().for_each(fold_descendants);
        }
        Expr::Path {
            base,
            absolute,
            steps,
        } => {
            if let Some(b) = base {
                fold_descendants(b);
            } else {
                compare_whole_name(*absolute, steps);
            }
            for s in steps.iter_mut() {
                s.preds.iter_mut().for_each(fold_descendants);
            }
            // One pass: `//name` is `descendant-or-self::node()/child::name`, folded into one step.
            let old = std::mem::take(steps);
            let mut folded: Vec<Step> = Vec::with_capacity(old.len());
            let mut it = old.into_iter().peekable();
            while let Some(s) = it.next() {
                let fold = is_any_descendant_or_self(&s)
                    && it.peek().is_some_and(|n| {
                        n.axis == Axis::Child
                            && n.preds.is_empty()
                            && matches!(n.test, Test::Name(_) | Test::Exact(_))
                    });
                match it.next_if(|_| fold) {
                    Some(mut n) => {
                        n.axis = Axis::Descendant;
                        folded.push(n);
                    }
                    None => folded.push(s),
                }
            }
            *steps = folded;
        }
    }
}

/// `descendant-or-self::node()` without predicates, what `//` stands for.
fn is_any_descendant_or_self(s: &Step) -> bool {
    s.axis == Axis::DescendantOrSelf && s.test == Test::Node && s.preds.is_empty()
}

/// Xalan reads a path that is one descendant walk (`//x`, `/descendant::x`, `.//x`, `./descendant::x`) with a
/// descendant iterator, which compares the whole name. Any other shape, a positional predicate, or a relative
/// `descendant::x` on its own compares the local part. Spark 4.2.0 runs.
fn compare_whole_name(absolute: bool, steps: &mut [Step]) {
    let descends = |s: &Step| matches!(s.axis, Axis::Descendant | Axis::DescendantOrSelf);
    let is_self = |s: &Step| s.axis == Axis::This && s.test == Test::Node && s.preds.is_empty();
    let child = |s: &Step| s.axis == Axis::Child;
    let one_walk = match &*steps {
        [only] => absolute && descends(only),
        [first, last] => {
            (is_any_descendant_or_self(first) && child(last))
                || (!absolute && is_self(first) && descends(last))
        }
        [first, second, last] => {
            !absolute
                && (is_self(first) || is_any_descendant_or_self(first))
                && is_any_descendant_or_self(second)
                && child(last)
        }
        _ => false,
    };
    let Some(last) = steps.last_mut() else { return };
    if !one_walk || last.preds.iter().any(is_positional) {
        return;
    }
    if let Test::Name(name) = &last.test {
        last.test = Test::Exact(name.clone());
    }
}

/// Whether Xalan may treat a predicate as selecting by position (`WalkerFactory.mightBeProximate`): anything
/// but a location path (a filtered or continued one too), or a function or a `=`, `<`, `<=`, `>`, `>=` over operands that are not proximate.
fn is_positional(e: &Expr) -> bool {
    match e {
        Expr::Path { .. }
        | Expr::Filter(..)
        | Expr::Call(..)
        | Expr::Bin(Op::Eq | Op::Lt | Op::Le | Op::Gt | Op::Ge, _, _) => proximate_operand(e),
        _ => true,
    }
}

/// The same inside a function call or a comparison (`WalkerFactory.isProximateInnerExpr`), where a literal
/// selects nothing by position.
fn proximate_operand(e: &Expr) -> bool {
    match e {
        Expr::Num(_) | Expr::Str(_) | Expr::Path { .. } | Expr::Filter(..) => false,
        Expr::Call(f, args) => {
            matches!(f, Func::Position | Func::Last) || args.iter().any(proximate_operand)
        }
        Expr::Bin(Op::Eq | Op::Lt | Op::Le | Op::Gt | Op::Ge, a, b) => {
            proximate_operand(a) || proximate_operand(b)
        }
        _ => true,
    }
}

fn uses_namespaces(e: &Expr) -> bool {
    match e {
        Expr::Num(_) | Expr::Str(_) => false,
        Expr::Bin(_, a, b) | Expr::Union(a, b) => uses_namespaces(a) || uses_namespaces(b),
        Expr::Neg(a) | Expr::Group(a) => uses_namespaces(a),
        Expr::Call(_, args) => args.iter().any(uses_namespaces),
        Expr::Path { base, steps, .. } => {
            base.as_deref().is_some_and(uses_namespaces)
                || steps
                    .iter()
                    .any(|s| s.axis == Axis::Namespace || s.preds.iter().any(uses_namespaces))
        }
        Expr::Filter(a, preds) => uses_namespaces(a) || preds.iter().any(uses_namespaces),
    }
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn eat(&mut self, t: &Tok) -> bool {
        if self.peek() == Some(t) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, t: &Tok, what: &str) -> Result<(), String> {
        if self.eat(t) {
            Ok(())
        } else {
            Err(format!("{what} was expected."))
        }
    }

    fn enter(&mut self) -> Result<(), String> {
        self.depth += 1;
        if self.depth > MAX_EXPR_DEPTH {
            return Err("The XPath expression is nested too deeply.".to_owned());
        }
        Ok(())
    }

    /// Counts one binary or union operator against [`MAX_EXPR_OPS`].
    fn op(&mut self) -> Result<(), String> {
        self.ops += 1;
        if self.ops > MAX_EXPR_OPS {
            return Err("The XPath expression has too many operators.".to_owned());
        }
        Ok(())
    }

    fn or(&mut self) -> Result<Expr, String> {
        self.enter()?;
        let mut l = self.and()?;
        while self.eat(&Tok::Op(Op::Or)) {
            self.op()?;
            l = Expr::Bin(Op::Or, Box::new(l), Box::new(self.and()?));
        }
        self.depth -= 1;
        Ok(l)
    }

    fn and(&mut self) -> Result<Expr, String> {
        let mut l = self.equality()?;
        while self.eat(&Tok::Op(Op::And)) {
            self.op()?;
            l = Expr::Bin(Op::And, Box::new(l), Box::new(self.equality()?));
        }
        Ok(l)
    }

    fn equality(&mut self) -> Result<Expr, String> {
        let mut l = self.relational()?;
        while let Some(Tok::Op(op @ (Op::Eq | Op::Ne))) = self.peek().cloned() {
            self.at += 1;
            self.op()?;
            l = Expr::Bin(op, Box::new(l), Box::new(self.relational()?));
        }
        Ok(l)
    }

    fn relational(&mut self) -> Result<Expr, String> {
        let mut l = self.additive()?;
        while let Some(Tok::Op(op @ (Op::Lt | Op::Le | Op::Gt | Op::Ge))) = self.peek().cloned() {
            self.at += 1;
            self.op()?;
            l = Expr::Bin(op, Box::new(l), Box::new(self.additive()?));
        }
        Ok(l)
    }

    fn additive(&mut self) -> Result<Expr, String> {
        let mut l = self.multiplicative()?;
        while let Some(Tok::Op(op @ (Op::Add | Op::Sub))) = self.peek().cloned() {
            self.at += 1;
            self.op()?;
            l = Expr::Bin(op, Box::new(l), Box::new(self.multiplicative()?));
        }
        Ok(l)
    }

    fn multiplicative(&mut self) -> Result<Expr, String> {
        let mut l = self.unary()?;
        while let Some(Tok::Op(op @ (Op::Mul | Op::Div | Op::Mod))) = self.peek().cloned() {
            self.at += 1;
            self.op()?;
            l = Expr::Bin(op, Box::new(l), Box::new(self.unary()?));
        }
        Ok(l)
    }

    fn unary(&mut self) -> Result<Expr, String> {
        if self.eat(&Tok::Op(Op::Sub)) {
            self.enter()?;
            let e = self.unary()?;
            self.depth -= 1;
            return Ok(Expr::Neg(Box::new(e)));
        }
        self.union()
    }

    fn union(&mut self) -> Result<Expr, String> {
        let mut l = self.path()?;
        while self.eat(&Tok::Pipe) {
            self.op()?;
            l = Expr::Union(Box::new(l), Box::new(self.path()?));
        }
        Ok(l)
    }

    /// Whether the next token starts a location step.
    fn step_start(&self) -> bool {
        matches!(
            self.peek(),
            Some(Tok::Name(_) | Tok::Star | Tok::At | Tok::Dot | Tok::DDot)
        )
    }

    fn path(&mut self) -> Result<Expr, String> {
        match self.peek() {
            Some(Tok::Slash) => {
                self.at += 1;
                let mut steps = Vec::new();
                if self.step_start() {
                    steps.push(self.step()?);
                    self.more_steps(&mut steps)?;
                }
                Ok(Expr::Path { base: None, absolute: true, steps })
            }
            Some(Tok::DSlash) => {
                self.at += 1;
                let mut steps = vec![descendant_or_self()];
                if !self.step_start() {
                    return Err("A location step was expected following the '/' or '//' token.".to_owned());
                }
                steps.push(self.step()?);
                self.more_steps(&mut steps)?;
                Ok(Expr::Path { base: None, absolute: true, steps })
            }
            Some(Tok::Num(_) | Tok::Lit(_) | Tok::LParen | Tok::Var) => self.filter_path(),
            Some(Tok::Name(n)) if self.toks.get(self.at + 1) == Some(&Tok::LParen) && !is_node_type(n) => {
                self.filter_path()
            }
            Some(_) => {
                let mut steps = vec![self.step()?];
                self.more_steps(&mut steps)?;
                Ok(Expr::Path { base: None, absolute: false, steps })
            }
            None => Err("A location path was expected, but the end of the XPath expression was found instead.".to_owned()),
        }
    }

    fn filter_path(&mut self) -> Result<Expr, String> {
        let mut e = self.primary()?;
        let mut preds = Vec::new();
        while self.peek() == Some(&Tok::LBracket) {
            preds.push(self.predicate()?);
        }
        if !preds.is_empty() {
            e = Expr::Filter(Box::new(e), preds);
        }
        let mut steps = Vec::new();
        self.more_steps(&mut steps)?;
        if steps.is_empty() {
            Ok(e)
        } else {
            Ok(Expr::Path {
                base: Some(Box::new(e)),
                absolute: false,
                steps,
            })
        }
    }

    fn more_steps(&mut self, steps: &mut Vec<Step>) -> Result<(), String> {
        loop {
            if self.eat(&Tok::Slash) {
                if !self.step_start() {
                    return Err(
                        "A location step was expected following the '/' or '//' token.".to_owned(),
                    );
                }
                steps.push(self.step()?);
            } else if self.eat(&Tok::DSlash) {
                steps.push(descendant_or_self());
                if !self.step_start() {
                    return Err(
                        "A location step was expected following the '/' or '//' token.".to_owned(),
                    );
                }
                steps.push(self.step()?);
            } else {
                return Ok(());
            }
        }
    }

    fn predicate(&mut self) -> Result<Expr, String> {
        self.expect(&Tok::LBracket, "'['")?;
        let e = self.or()?;
        self.expect(&Tok::RBracket, "']'")?;
        Ok(e)
    }

    fn step(&mut self) -> Result<Step, String> {
        self.steps += 1;
        if self.steps > MAX_EXPR_STEPS {
            return Err("The XPath expression has too many steps.".to_owned());
        }
        if self.eat(&Tok::Dot) {
            return Ok(Step {
                axis: Axis::This,
                test: Test::Node,
                preds: Vec::new(),
            });
        }
        if self.eat(&Tok::DDot) {
            return Ok(Step {
                axis: Axis::Parent,
                test: Test::Node,
                preds: Vec::new(),
            });
        }
        let mut axis = Axis::Child;
        if self.eat(&Tok::At) {
            axis = Axis::Attribute;
        } else if let (Some(Tok::Name(n)), Some(Tok::ColonColon)) =
            (self.peek().cloned(), self.toks.get(self.at + 1))
        {
            axis = match n.as_str() {
                "child" => Axis::Child,
                "descendant" => Axis::Descendant,
                "parent" => Axis::Parent,
                "ancestor" => Axis::Ancestor,
                "following-sibling" => Axis::FollowingSibling,
                "preceding-sibling" => Axis::PrecedingSibling,
                "following" => Axis::Following,
                "preceding" => Axis::Preceding,
                "attribute" => Axis::Attribute,
                "namespace" => Axis::Namespace,
                "self" => Axis::This,
                "descendant-or-self" => Axis::DescendantOrSelf,
                "ancestor-or-self" => Axis::AncestorOrSelf,
                _ => return Err(format!("\"{n}\" is not an axis.")),
            };
            self.at += 2;
        }
        let test = match self.next() {
            Some(Tok::Star) => Test::Any,
            Some(Tok::Name(n)) => {
                if self.peek() == Some(&Tok::LParen) && is_node_type(&n) {
                    self.at += 1;
                    let t = match n.as_str() {
                        "node" => Test::Node,
                        "text" => Test::Text,
                        "comment" => Test::Comment,
                        _ => match self.peek().cloned() {
                            Some(Tok::Lit(l)) => {
                                self.at += 1;
                                Test::Pi(Some(l))
                            }
                            _ => Test::Pi(None),
                        },
                    };
                    self.expect(&Tok::RParen, "')'")?;
                    t
                } else if n.contains(':') {
                    Test::Prefixed
                } else {
                    Test::Name(n)
                }
            }
            _ => return Err("A node test was expected.".to_owned()),
        };
        let mut preds = Vec::new();
        while self.peek() == Some(&Tok::LBracket) {
            preds.push(self.predicate()?);
        }
        Ok(Step { axis, test, preds })
    }

    fn primary(&mut self) -> Result<Expr, String> {
        match self.next() {
            Some(Tok::Num(n)) => Ok(Expr::Num(n)),
            Some(Tok::Lit(s)) => Ok(Expr::Str(s)),
            Some(Tok::Var) => Err(
                "Attempting to resolve a variable, but a variable resolver is not set.".to_owned(),
            ),
            Some(Tok::LParen) => {
                let e = self.or()?;
                self.expect(&Tok::RParen, "')'")?;
                Ok(Expr::Group(Box::new(e)))
            }
            Some(Tok::Name(name)) => {
                self.expect(&Tok::LParen, "'('")?;
                let mut args = Vec::new();
                if !self.eat(&Tok::RParen) {
                    loop {
                        args.push(self.or()?);
                        if self.eat(&Tok::RParen) {
                            break;
                        }
                        self.expect(&Tok::Comma, "',' or ')'")?;
                    }
                }
                if name.contains(':') {
                    return Err("Attempting to call an extension function, but an extension provider is not set.".to_owned());
                }
                let (func, min, max) =
                    function(&name).ok_or_else(|| format!("Could not find function: {name}"))?;
                if args.len() < min || args.len() > max {
                    return Err(format!(
                        "The function {name} does not take {} arguments.",
                        args.len()
                    ));
                }
                Ok(Expr::Call(func, args))
            }
            _ => Err("A primary expression was expected.".to_owned()),
        }
    }
}

fn is_node_type(n: &str) -> bool {
    matches!(n, "node" | "text" | "comment" | "processing-instruction")
}

fn descendant_or_self() -> Step {
    Step {
        axis: Axis::DescendantOrSelf,
        test: Test::Node,
        preds: Vec::new(),
    }
}
