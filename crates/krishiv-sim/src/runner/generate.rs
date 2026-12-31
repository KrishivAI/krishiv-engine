// SPDX-License-Identifier: Apache-2.0
//! Seeded queries for comparing a cluster with one process.
//!
//! A query is a tree of [`Node`]s. A node holds numbers, not names: each
//! choice its text needs (a table, a column, a kind of join) takes the next
//! number modulo what there is to choose from, and 0 is always the simplest.
//! So every tree is a valid query, also one with nodes taken out or numbers
//! set to 0, which is how [`Node::smaller`] narrows a failure.
//!
//! While it writes the text, [`Node::query`] keeps track of which results
//! may differ between two right runs (a floating-point sum, the spelling
//! that stands for a group of a case-insensitive collation, ...) and writes
//! that into the query's [`Compare`]. Such a value is never a key or in a
//! condition, so it cannot change which rows there are.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use super::case::{Draw, Query};
use super::compare::{Compare, Limit, Same};

/// The table of edge values (see [`super::tables`]): NULL, NaN, -0.0, equal
/// keys and strings that differ in case only.
pub(crate) const ODD: &str = "odd";

/// The most rows a join may be expected to give.
const MOST_ROWS: u64 = 20_000;

/// The most row pairs a join without an equality may compare.
const MOST_PAIRS: u64 = 4_000_000;

/// The most columns a node passes on.
const MOST_COLUMNS: usize = 8;

/// What a node does with its inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    /// Some rows of a table. No input.
    Table,
    /// A condition.
    Filter,
    /// A condition with a subquery over the second input.
    Subquery,
    /// Any kind of join.
    Join,
    /// Aggregates, also over grouping sets.
    Group,
    /// A window function.
    Window,
    /// `UNION`, `INTERSECT` or `EXCEPT`, with and without `ALL`.
    SetOperation,
    /// `DISTINCT`.
    Distinct,
    /// The first rows by every column.
    Top,
    /// A `WITH` table that is read twice.
    Twice,
    /// The same rows, sent to other tasks by a random value of each: a reader
    /// that mixes two attempts of a task loses rows or has some twice.
    Shuffled,
}

/// A node of a query's tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Node {
    /// What it does.
    pub kind: NodeKind,
    /// Its choices, in the order its text needs them; missing ones are 0.
    pub picks: Vec<u64>,
    /// What it reads.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: Vec<Node>,
}

/// A generated query: the tree and the choices of its end (`ORDER BY`,
/// `LIMIT`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tree {
    /// The tree.
    pub root: Node,
    /// The choices of the end.
    pub end: Vec<u64>,
    /// How often the tables' rows are halved.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub halved: u32,
}

/// The most often a tree's tables are halved.
const MOST_HALVED: u32 = 8;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes a reference"
)]
fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// A column's type, as far as the generator cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ty {
    Int,
    Decimal,
    Double,
    Text,
    /// Text of a case-insensitive collation.
    Folded,
    Date,
}

impl Ty {
    fn sql(self) -> &'static str {
        match self {
            Self::Int => "BIGINT",
            Self::Decimal => "DECIMAL(38, 2)",
            Self::Double => "DOUBLE",
            Self::Text => "STRING",
            Self::Folded => "STRING COLLATE UTF8_LCASE",
            Self::Date => "DATE",
        }
    }

    /// How a value compares once it stands for others that are equal to it.
    fn as_one_of_equals(self, same: Same) -> Same {
        match self {
            Self::Folded => Same::AnyCase,
            Self::Double if same == Same::Exact => Same::AnyZero,
            _ => same,
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Column {
    ty: Ty,
    same: Same,
    /// About how many values it has, fewer when some are much more frequent.
    values: u64,
}

impl Column {
    /// Whether conditions, keys and functions may use it.
    fn is_usable(self) -> bool {
        !matches!(self.same, Same::Near | Same::Elements)
    }
}

/// A node's text and what it returns: columns `c0`, `c1`, ...
struct Relation {
    sql: String,
    columns: Vec<Column>,
    /// About how many rows.
    rows: u64,
}

/// Reads a node's choices.
struct Picks<'a>(std::slice::Iter<'a, u64>);

impl<'a> Picks<'a> {
    fn new(picks: &'a [u64]) -> Self {
        Self(picks.iter())
    }

    fn number(&mut self) -> u64 {
        self.0.next().copied().unwrap_or(0)
    }

    /// An index below `n` (which must not be 0).
    fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.number() % (n.max(1) as u64)).unwrap_or(0)
    }

    fn of<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.index(items.len())]
    }

    /// True `percent` times in a hundred, and never for 0.
    fn chance(&mut self, percent: u64) -> bool {
        self.number() % 100 >= 100 - percent.min(99)
    }

    /// A usable column of one of `types` (all if empty).
    fn column(&mut self, columns: &[Column], types: &[Ty]) -> Option<usize> {
        let fitting: Vec<usize> = (0..columns.len())
            .filter(|&i| columns[i].is_usable())
            .filter(|&i| types.is_empty() || types.contains(&columns[i].ty))
            .collect();
        let n = self.number();
        let at = usize::try_from(n % (fitting.len().max(1) as u64)).unwrap_or(0);
        fitting.get(at).copied()
    }
}

/// A table's name, the condition that leaves some hundred rows spread over
/// its whole file, their number, and its columns.
struct Source {
    name: &'static str,
    some: &'static str,
    rows: u64,
    columns: &'static [(&'static str, Ty, u64)],
}

const SOURCES: [Source; 7] = [
    Source {
        name: ODD,
        some: "",
        rows: 600,
        columns: &[
            ("k", Ty::Int, 8),
            ("v", Ty::Int, 600),
            ("d", Ty::Double, 12),
            ("s", Ty::Text, 20),
            ("collate(s, 'UTF8_LCASE')", Ty::Folded, 10),
        ],
    },
    Source {
        name: "orders",
        some: "o_custkey <= 150",
        rows: 1500,
        columns: &[
            ("o_orderkey", Ty::Int, 15_000),
            ("o_custkey", Ty::Int, 100),
            ("o_totalprice", Ty::Decimal, 1500),
            ("o_orderdate", Ty::Date, 1000),
            ("o_orderpriority", Ty::Text, 5),
            ("CAST(o_totalprice AS DOUBLE)", Ty::Double, 1500),
        ],
    },
    Source {
        name: "lineitem",
        some: "l_partkey <= 60",
        rows: 1800,
        columns: &[
            ("l_orderkey", Ty::Int, 15_000),
            ("l_partkey", Ty::Int, 60),
            ("l_suppkey", Ty::Int, 100),
            ("l_quantity", Ty::Decimal, 50),
            ("l_shipdate", Ty::Date, 1200),
            ("l_shipmode", Ty::Text, 7),
            ("CAST(l_extendedprice AS DOUBLE)", Ty::Double, 1800),
        ],
    },
    Source {
        name: "partsupp",
        some: "ps_suppkey <= 20",
        rows: 1600,
        columns: &[
            ("ps_partkey", Ty::Int, 1300),
            ("ps_suppkey", Ty::Int, 20),
            ("ps_availqty", Ty::Int, 1500),
            ("ps_supplycost", Ty::Decimal, 1500),
        ],
    },
    Source {
        name: "customer",
        some: "",
        rows: 1500,
        columns: &[
            ("c_custkey", Ty::Int, 1500),
            ("c_nationkey", Ty::Int, 25),
            ("c_acctbal", Ty::Decimal, 1500),
            ("c_mktsegment", Ty::Text, 5),
            ("collate(c_mktsegment, 'UTF8_LCASE')", Ty::Folded, 5),
        ],
    },
    Source {
        name: "part",
        some: "",
        rows: 2000,
        columns: &[
            ("p_partkey", Ty::Int, 2000),
            ("p_size", Ty::Int, 50),
            ("p_retailprice", Ty::Decimal, 1000),
            ("p_brand", Ty::Text, 25),
        ],
    },
    Source {
        name: "nation",
        some: "",
        rows: 25,
        columns: &[
            ("n_nationkey", Ty::Int, 25),
            ("n_regionkey", Ty::Int, 5),
            ("n_name", Ty::Text, 25),
        ],
    },
];

impl Tree {
    /// Draws a query.
    pub(crate) fn draw(d: &mut Draw) -> Self {
        let depth = d.within(1, 4);
        Self {
            root: Node::draw(d, depth),
            end: (0..8).map(|_| d.number() >> 12).collect(),
            halved: 0,
        }
    }

    /// The query `name` of this tree.
    #[must_use]
    pub fn query(&self, name: &str) -> Query {
        let r = self.root.relation(self.halved);
        let mut p = Picks::new(&self.end);
        let mut compare = Compare {
            columns: r.columns.iter().map(|c| c.same).collect(),
            ..Compare::default()
        };
        let mut sql = r.sql;
        if p.chance(40) {
            let mut keys = Vec::new();
            for _ in 0..=p.index(2) {
                if let Some(c) = p.column(&r.columns, &[])
                    && !compare.order.contains(&c)
                {
                    keys.push(format!("c{c}{}", p.of(&DIRECTIONS)));
                    compare.order.push(c);
                    // Equal keys may come in any order, so each place of the
                    // order holds one of them.
                    let col = r.columns[c];
                    compare.columns[c] = col.ty.as_one_of_equals(col.same);
                }
            }
            if !keys.is_empty() {
                sql = format!("SELECT * FROM ({sql}) q ORDER BY {}", keys.join(", "));
            }
        }
        if p.chance(15) {
            let rows = 1 + p.number() % 100;
            let all = sql.clone();
            sql = if compare.order.is_empty() {
                format!("SELECT * FROM ({sql}) q LIMIT {rows}")
            } else {
                format!("{sql} LIMIT {rows}")
            };
            compare.limit = Some(Limit { rows, all });
        }
        Query {
            name: name.to_owned(),
            sql,
            compare,
            tree: Some(self.clone()),
        }
    }

    /// Trees that are a step simpler, the largest steps first.
    #[must_use]
    pub fn smaller(&self) -> Vec<Self> {
        let mut out: Vec<Self> = self
            .root
            .smaller()
            .into_iter()
            .map(|root| Self {
                root,
                ..self.clone()
            })
            .collect();
        for end in simpler(&self.end) {
            out.push(Self {
                end,
                ..self.clone()
            });
        }
        if self.halved < MOST_HALVED {
            out.push(Self {
                halved: self.halved + 1,
                ..self.clone()
            });
        }
        out
    }
}

/// `picks` all 0, then with each one 0.
fn simpler(picks: &[u64]) -> Vec<Vec<u64>> {
    let used: Vec<usize> = (0..picks.len()).filter(|&i| picks[i] != 0).collect();
    let mut out = Vec::new();
    if used.len() > 1 {
        out.push(Vec::new());
    }
    for i in used {
        let mut fewer = picks.to_vec();
        fewer[i] = 0;
        while fewer.last() == Some(&0) {
            fewer.pop();
        }
        out.push(fewer);
    }
    out
}

const DIRECTIONS: [&str; 4] = ["", " DESC", " NULLS LAST", " DESC NULLS FIRST"];

impl Node {
    fn draw(d: &mut Draw, depth: u64) -> Self {
        use NodeKind::{
            Distinct, Filter, Group, Join, SetOperation, Shuffled, Subquery, Table, Top, Twice,
            Window,
        };
        let kind = if depth == 0 {
            Table
        } else {
            *d.pick(&[
                Filter,
                Subquery,
                Join,
                Join,
                Join,
                Group,
                Group,
                Group,
                Window,
                SetOperation,
                Distinct,
                Top,
                Twice,
                Shuffled,
            ])
        };
        let inputs = match kind {
            Table => 0,
            Subquery | Join | SetOperation => 2,
            _ => 1,
        };
        Self {
            kind,
            // Fewer bits, as some JSON readers know no larger numbers.
            picks: (0..16).map(|_| d.number() >> 12).collect(),
            inputs: (0..inputs)
                .map(|i| {
                    // The second input is mostly the smaller one.
                    let less = if i == 1 { d.within(1, 2) } else { 1 };
                    Self::draw(d, depth.saturating_sub(less))
                })
                .collect(),
        }
    }

    /// Nodes a step simpler: an input instead of the node, then the inputs a
    /// step simpler, then simpler choices.
    #[must_use]
    pub fn smaller(&self) -> Vec<Self> {
        let mut out = self.inputs.clone();
        for (i, input) in self.inputs.iter().enumerate() {
            for smaller in input.smaller() {
                let mut node = self.clone();
                node.inputs[i] = smaller;
                out.push(node);
            }
        }
        for picks in simpler(&self.picks) {
            out.push(Self {
                picks,
                ..self.clone()
            });
        }
        out
    }

    /// The number of nodes.
    #[must_use]
    pub fn size(&self) -> usize {
        1 + self.inputs.iter().map(Self::size).sum::<usize>()
    }

    /// Input `i`; a table for one that a hand-made tree lacks.
    fn input(&self, i: usize, halved: u32) -> Relation {
        self.inputs.get(i).map_or_else(
            || table(&mut Picks::new(&[]), halved),
            |n| n.relation(halved),
        )
    }

    fn relation(&self, halved: u32) -> Relation {
        let mut p = Picks::new(&self.picks);
        let input = |i| self.input(i, halved);
        match self.kind {
            NodeKind::Table => table(&mut p, halved),
            NodeKind::Filter => filter(&mut p, input(0)),
            NodeKind::Subquery => subquery(&mut p, input(0), &input(1)),
            NodeKind::Join => {
                let (a, b) = (input(0), input(1));
                let from = |hint: &str, how: &str| {
                    format!("{hint}|({}) a {how} JOIN ({}) b", a.sql, b.sql)
                };
                join(&mut p, &a, &b, &from)
            }
            NodeKind::Group => group(&mut p, &input(0)),
            NodeKind::Window => window(&mut p, &input(0)),
            NodeKind::SetOperation => set_operation(&mut p, &input(0), &input(1)),
            NodeKind::Distinct => {
                let r = usable(input(0));
                Relation {
                    sql: format!("SELECT DISTINCT * FROM ({}) a", r.sql),
                    columns: one_of_equals(&r.columns),
                    rows: r.rows,
                }
            }
            NodeKind::Top => {
                let r = usable(input(0));
                let rows = p.of(&[10, 1, 100, 1000]);
                let mut keys: Vec<usize> = (0..r.columns.len()).collect();
                keys.rotate_left(p.index(r.columns.len()));
                let keys: Vec<String> = keys
                    .iter()
                    .map(|c| format!("c{c}{}", p.of(&DIRECTIONS)))
                    .collect();
                let keys = keys.join(", ");
                Relation {
                    sql: format!("SELECT * FROM ({}) a ORDER BY {keys} LIMIT {rows}", r.sql),
                    columns: one_of_equals(&r.columns),
                    rows: r.rows.min(rows),
                }
            }
            NodeKind::Twice => twice(&mut p, &input(0)),
            NodeKind::Shuffled => shuffled(&mut p, input(0)),
        }
    }
}

/// The columns once each value may be any of those equal to it.
fn one_of_equals(columns: &[Column]) -> Vec<Column> {
    columns
        .iter()
        .map(|c| Column {
            same: c.ty.as_one_of_equals(c.same),
            ..*c
        })
        .collect()
}

/// `r` without the columns that no key may use; a constant if none is left.
fn usable(r: Relation) -> Relation {
    let kept: Vec<usize> = (0..r.columns.len())
        .filter(|&i| r.columns[i].is_usable())
        .collect();
    if kept.len() == r.columns.len() {
        return r;
    }
    let mut columns: Vec<Column> = kept.iter().map(|&i| r.columns[i]).collect();
    let mut items: Vec<String> = kept
        .iter()
        .enumerate()
        .map(|(to, from)| format!("c{from} AS c{to}"))
        .collect();
    if items.is_empty() {
        items.push("CAST(1 AS BIGINT) AS c0".to_owned());
        columns.push(exact(Ty::Int, 1));
    }
    Relation {
        sql: format!("SELECT {} FROM ({}) u", items.join(", "), r.sql),
        columns,
        rows: r.rows,
    }
}

fn exact(ty: Ty, values: u64) -> Column {
    Column {
        ty,
        same: Same::Exact,
        values,
    }
}

fn table(p: &mut Picks<'_>, halved: u32) -> Relation {
    let source = &SOURCES[p.index(SOURCES.len())];
    // Leave out some columns, never the first.
    let kept: Vec<_> = source
        .columns
        .iter()
        .enumerate()
        .filter(|(i, _)| *i == 0 || !p.chance(25))
        .map(|(_, c)| c)
        .collect();
    let items: Vec<String> = kept
        .iter()
        .enumerate()
        .map(|(i, (sql, ty, _))| match ty {
            Ty::Int => format!("CAST({sql} AS BIGINT) AS c{i}"),
            _ => format!("{sql} AS c{i}"),
        })
        .collect();
    let mut sql = format!("SELECT {} FROM {}", items.join(", "), source.name);
    let mut conditions = Vec::new();
    if !source.some.is_empty() {
        conditions.push(source.some.to_owned());
    }
    if halved > 0
        && let Some((key, ..)) = source.columns.first()
    {
        conditions.push(format!("{key} % {} = 0", 1u64 << halved));
    }
    if !conditions.is_empty() {
        let _ = write!(sql, " WHERE {}", conditions.join(" AND "));
    }
    Relation {
        sql,
        columns: kept
            .iter()
            .map(|(_, ty, values)| exact(*ty, *values))
            .collect(),
        rows: (source.rows >> halved).max(1),
    }
}

/// A literal of `ty`.
fn literal(p: &mut Picks<'_>, ty: Ty) -> String {
    let n = p.number();
    match ty {
        Ty::Int => (n % 200).to_string(),
        Ty::Decimal => format!("{}.{:02}", n % 5000, n % 100),
        Ty::Double => ["CAST('NaN' AS DOUBLE)", "0.0D", "1.5D", "20000.0D"]
            [usize::try_from(n % 4).unwrap_or(0)]
        .to_owned(),
        Ty::Text | Ty::Folded => {
            let texts = ["'b'", "'A'", "'MAIL'", "'building'", "'3-MEDIUM'", "''"];
            texts[usize::try_from(n % 6).unwrap_or(0)].to_owned()
        }
        Ty::Date => format!("DATE '199{}-0{}-15'", 2 + n % 7, 1 + n % 9),
    }
}

/// A condition on the columns `prefix.c<i>`.
fn condition(p: &mut Picks<'_>, prefix: &str, columns: &[Column]) -> String {
    let mut parts = Vec::new();
    let both = p.of(&[" AND ", " OR "]);
    for _ in 0..=p.index(2) {
        let Some(c) = p.column(columns, &[]) else {
            break;
        };
        let name = format!("{prefix}.c{c}");
        let ty = columns[c].ty;
        let text = match p.index(8) {
            0 | 1 => format!("{name} >= {}", literal(p, ty)),
            2 => format!("{name} < {}", literal(p, ty)),
            3 => format!("{name} <> {}", literal(p, ty)),
            4 => format!("{name} IS NOT NULL"),
            5 => format!("{name} IS NULL"),
            6 => format!("{name} IN ({}, {})", literal(p, ty), literal(p, ty)),
            _ => format!("NOT ({name} <=> {})", literal(p, ty)),
        };
        parts.push(text);
    }
    if parts.is_empty() {
        return "true".to_owned();
    }
    format!("({})", parts.join(both))
}

fn filter(p: &mut Picks<'_>, r: Relation) -> Relation {
    let condition = condition(p, "a", &r.columns);
    Relation {
        sql: format!("SELECT * FROM ({}) a WHERE {condition}", r.sql),
        ..r
    }
}

/// A pair of columns of `a` and `b` with the same type, best one with as
/// many values as there are.
fn pair(p: &mut Picks<'_>, a: &[Column], b: &[Column]) -> Option<(usize, usize)> {
    let mut pairs: Vec<(usize, usize)> = Vec::new();
    for (i, x) in a.iter().enumerate() {
        for (j, y) in b.iter().enumerate() {
            if x.ty == y.ty && x.is_usable() && y.is_usable() {
                pairs.push((i, j));
            }
        }
    }
    pairs.sort_by_key(|(i, j)| std::cmp::Reverse(a[*i].values.max(b[*j].values)));
    let n = p.index(pairs.len());
    pairs.get(n).copied()
}

fn subquery(p: &mut Picks<'_>, a: Relation, b: &Relation) -> Relation {
    let Some((x, y)) = pair(p, &a.columns, &b.columns) else {
        return filter(p, a);
    };
    let number = [Ty::Int, Ty::Decimal, Ty::Date];
    let value = p
        .column(&a.columns, &number)
        .and_then(|v| Some((v, p.column(&b.columns, &[a.columns[v].ty])?)));
    let b = &b.sql;
    let condition = match (p.index(6), value) {
        (1, _) => format!("a.c{x} NOT IN (SELECT c{y} FROM ({b}) b)"),
        (2, _) => format!("EXISTS (SELECT 1 FROM ({b}) b WHERE b.c{y} = a.c{x})"),
        (3, _) => format!("NOT EXISTS (SELECT 1 FROM ({b}) b WHERE b.c{y} = a.c{x})"),
        (4, Some((v, w))) => format!("a.c{v} <= (SELECT max(b.c{w}) FROM ({b}) b)"),
        (5, Some((v, w))) => {
            format!("a.c{v} >= (SELECT min(b.c{w}) FROM ({b}) b WHERE b.c{y} = a.c{x})")
        }
        _ => format!("a.c{x} IN (SELECT c{y} FROM ({b}) b)"),
    };
    Relation {
        sql: format!("SELECT * FROM ({}) a WHERE {condition}", a.sql),
        ..a
    }
}

/// A join of `a` and `b`. `from` writes what follows `FROM`, given a hint
/// and the kind, as `hint|from`.
fn join(
    p: &mut Picks<'_>,
    a: &Relation,
    b: &Relation,
    from: &dyn Fn(&str, &str) -> String,
) -> Relation {
    let mut kind = p.of(&[
        "INNER",
        "INNER",
        "LEFT OUTER",
        "RIGHT OUTER",
        "FULL OUTER",
        "LEFT SEMI",
        "LEFT ANTI",
    ]);
    let hint = p.of(&[
        "",
        "",
        "",
        "",
        "/*+ BROADCAST(b) */ ",
        "/*+ MERGE(b) */ ",
        "/*+ SHUFFLE_HASH(b) */ ",
        "/*+ SHUFFLE_REPLICATE_NL(b) */ ",
    ]);
    let mut on = Vec::new();
    let pairs = a.rows.saturating_mul(b.rows);
    let mut rows = pairs;
    let without_equality = p.chance(10) && pairs <= MOST_PAIRS;
    let first = pair(p, &a.columns, &b.columns);
    if let Some((x, y)) = first
        && !without_equality
    {
        let op = if p.chance(15) { "<=>" } else { "=" };
        on.push(format!("a.c{x} {op} b.c{y}"));
        rows /= a.columns[x].values.max(b.columns[y].values).max(1);
        if p.chance(20)
            && let Some((x, y)) = pair(p, &a.columns, &b.columns)
        {
            on.push(format!("a.c{x} = b.c{y}"));
        }
    }
    let ordered = [Ty::Int, Ty::Date];
    if (p.chance(25) || on.is_empty())
        && let Some(x) = p.column(&a.columns, &ordered)
        && let Some(y) = p.column(&b.columns, &[a.columns[x].ty])
    {
        on.push(format!("a.c{x} <= b.c{y}"));
    }
    if on.is_empty() {
        on.push("true".to_owned());
    }
    // Rather a small result than one that takes minutes.
    let one_sided = kind == "LEFT SEMI" || kind == "LEFT ANTI";
    if rows > MOST_ROWS && !one_sided {
        kind = "LEFT SEMI";
    }
    let one_sided = one_sided || kind == "LEFT SEMI";
    let mut items = Vec::new();
    let mut columns = Vec::new();
    let left = if one_sided {
        MOST_COLUMNS
    } else {
        MOST_COLUMNS / 2
    };
    let sides = [("a", a, left), ("b", b, if one_sided { 0 } else { left })];
    for (side, r, most) in sides {
        for (i, c) in r.columns.iter().enumerate().take(most) {
            items.push(format!("{side}.c{i} AS c{}", items.len()));
            columns.push(*c);
        }
    }
    let text = from(hint, kind);
    let (hint, from) = text.split_once('|').unwrap_or(("", &text));
    let rows = if one_sided {
        a.rows
    } else {
        rows.max(a.rows).max(b.rows)
    };
    Relation {
        sql: format!(
            "SELECT {hint}{} FROM {from} ON {}",
            items.join(", "),
            on.join(" AND ")
        ),
        columns,
        rows,
    }
}

/// The types whose equal values have the same text.
const KEPT_AS_TEXT: [Ty; 4] = [Ty::Int, Ty::Text, Ty::Decimal, Ty::Date];

/// An aggregate of a column of `columns`, and its result.
fn aggregate(p: &mut Picks<'_>, columns: &[Column], rows: u64) -> (String, Column) {
    // Most groups are small, so counts repeat: a join on one is a large join.
    let count = || ("count(*)".to_owned(), exact(Ty::Int, 2));
    let ints = [Ty::Int];
    match p.index(11) {
        1 => p.column(columns, &[Ty::Int, Ty::Decimal]).map(|c| {
            let ty = columns[c].ty;
            (format!("sum(c{c})"), exact(ty, rows))
        }),
        2 => p.column(columns, &[]).map(|c| {
            let col = columns[c];
            let same = col.ty.as_one_of_equals(col.same);
            let f = p.of(&["min", "max"]);
            (format!("{f}(c{c})"), Column { same, ..col })
        }),
        3 => p.column(columns, &[]).map(|c| {
            let text = format!("count(DISTINCT c{c})");
            (text, exact(Ty::Int, 2))
        }),
        4 => p
            .column(columns, &[])
            .map(|c| (format!("count(c{c})"), exact(Ty::Int, 2))),
        5 => p.column(columns, &[Ty::Double]).map(|c| {
            let f = p.of(&["sum", "avg"]);
            let mut near = exact(Ty::Double, rows);
            near.same = Same::Near;
            (format!("{f}(c{c})"), near)
        }),
        6 => p
            .column(columns, &ints)
            .map(|c| (format!("sum(DISTINCT c{c})"), exact(Ty::Int, rows))),
        7 => p.column(columns, &ints).map(|c| {
            let text = format!("array_join(sort_array(collect_list(CAST(c{c} AS STRING))), ',')");
            (text, exact(Ty::Text, rows))
        }),
        8 => p.column(columns, &ints).map(|c| {
            let mut any_order = exact(Ty::Text, rows);
            any_order.same = Same::Elements;
            let text = format!("array_join(collect_list(CAST(c{c} AS STRING)), ',')");
            (text, any_order)
        }),
        // Which of several values these return is open, so the query returns
        // whether it is one of them.
        9 => p.column(columns, &KEPT_AS_TEXT).map(|c| {
            let f = p.of(&["first", "last", "any_value"]);
            let text = format!(
                "CAST(CASE WHEN {f}(c{c}) IS NULL THEN count(*) > count(c{c}) \
                 ELSE array_contains(collect_list(c{c}), {f}(c{c})) END AS BIGINT)"
            );
            (text, exact(Ty::Int, 2))
        }),
        10 => p.column(columns, &ints).and_then(|c| {
            let by = p.column(columns, &KEPT_AS_TEXT)?;
            let (f, most) = p.of(&[("max_by", "max"), ("min_by", "min")]);
            let pair = |value: &str, by: &str| {
                format!(
                    "concat(coalesce(CAST({by} AS STRING), '-'), ':', \
                     coalesce(CAST({value} AS STRING), '-'))"
                )
            };
            let (value, key) = (format!("c{c}"), format!("c{by}"));
            let text = format!(
                "CAST(array_contains(collect_list({}), {}) AS BIGINT)",
                pair(&value, &key),
                pair(&format!("{f}({value}, {key})"), &format!("{most}({key})")),
            );
            Some((text, exact(Ty::Int, 2)))
        }),
        _ => None,
    }
    .unwrap_or_else(count)
}

fn group(p: &mut Picks<'_>, r: &Relation) -> Relation {
    let mut keys: Vec<usize> = Vec::new();
    for _ in 0..p.of(&[1, 1, 2, 2, 3, 0]) {
        if let Some(c) = p.column(&r.columns, &[])
            && !keys.contains(&c)
        {
            keys.push(c);
        }
    }
    let mut items: Vec<String> = Vec::new();
    let mut columns: Vec<Column> = Vec::new();
    for c in &keys {
        items.push(format!("c{c} AS c{}", items.len()));
        columns.push(r.columns[*c]);
    }
    columns = one_of_equals(&columns);
    let groups = columns
        .iter()
        .fold(1u64, |n, c| n.saturating_mul(c.values.max(1) + 1));
    let mut rows = groups.min(r.rows);
    let list: Vec<String> = keys.iter().map(|c| format!("c{c}")).collect();
    let list = list.join(", ");
    let sets = if keys.is_empty() || !p.chance(25) {
        None
    } else {
        Some(p.index(3))
    };
    let by = match sets {
        _ if keys.is_empty() => String::new(),
        None => format!(" GROUP BY {list}"),
        Some(0) => format!(" GROUP BY ROLLUP ({list})"),
        Some(1) => format!(" GROUP BY CUBE ({list})"),
        Some(_) => {
            let single: Vec<String> = keys.iter().map(|c| format!("(c{c})")).collect();
            format!(
                " GROUP BY GROUPING SETS (({list}), {}, ())",
                single.join(", ")
            )
        }
    };
    if sets.is_some() {
        items.push(format!("CAST(grouping_id() AS BIGINT) AS c{}", items.len()));
        columns.push(exact(Ty::Int, 8));
        rows = rows.saturating_mul(4);
    }
    // The columns that DISTINCT aggregates read.
    let mut distinct: Vec<String> = Vec::new();
    for _ in 0..=p.index(3) {
        let (mut text, mut column) = aggregate(p, &r.columns, r.rows);
        if let Some((_, of)) = text.split_once("DISTINCT ")
            && !distinct.iter().any(|d| d == of)
        {
            if sets.is_some() && !distinct.is_empty() {
                // Not supported over grouping sets.
                (text, column) = ("count(*)".to_owned(), exact(Ty::Int, 2));
            } else {
                distinct.push(of.to_owned());
            }
        }
        items.push(format!("{text} AS c{}", items.len()));
        columns.push(column);
    }
    if distinct.len() > 1 {
        return group_by_named_keys(r, &keys, &items, columns, rows);
    }
    let having = if p.chance(15) {
        format!(" HAVING count(*) > {}", 1 + p.number() % 5)
    } else {
        String::new()
    };
    Relation {
        sql: format!("SELECT {} FROM ({}) a{by}{having}", items.join(", "), r.sql),
        columns,
        rows,
    }
}

/// A grouping whose aggregates are DISTINCT over several columns. The input
/// names the keys `k<i>` and a select above renames them: a key renamed in the
/// select list of such a grouping loses its new name. HAVING is not supported,
/// and without keys a list of no rows is NULL there, not empty, so it is
/// counted instead.
fn group_by_named_keys(
    r: &Relation,
    keys: &[usize],
    items: &[String],
    mut columns: Vec<Column>,
    rows: u64,
) -> Relation {
    let mut items = items.to_vec();
    if keys.is_empty() {
        for (i, item) in items.iter_mut().enumerate() {
            if item.contains("collect_list") {
                *item = format!("count(*) AS c{i}");
                columns[i] = exact(Ty::Int, 1);
            }
        }
    }
    let names: Vec<String> = (0..keys.len()).map(|i| format!("k{i}")).collect();
    let mut input = vec!["*".to_owned()];
    input.extend(keys.iter().zip(&names).map(|(c, k)| format!("c{c} AS {k}")));
    let mut inner = names.clone();
    inner.extend_from_slice(&items[keys.len()..]);
    let mut outer: Vec<String> = (0..keys.len()).map(|i| format!("k{i} AS c{i}")).collect();
    outer.extend((keys.len()..items.len()).map(|i| format!("c{i}")));
    let by = if keys.is_empty() {
        String::new()
    } else {
        format!(" GROUP BY {}", names.join(", "))
    };
    Relation {
        sql: format!(
            "SELECT {} FROM (SELECT {} FROM (SELECT {} FROM ({}) a) a{by}) g",
            outer.join(", "),
            inner.join(", "),
            input.join(", "),
            r.sql
        ),
        columns,
        rows,
    }
}

fn window(p: &mut Picks<'_>, r: &Relation) -> Relation {
    let part = if p.chance(85) {
        p.column(&r.columns, &[])
    } else {
        None
    };
    let part = part.map_or_else(String::new, |c| format!("PARTITION BY c{c} "));
    let key = p.column(&r.columns, &[]);
    let direction = p.of(&DIRECTIONS);
    let number = p.column(&r.columns, &[Ty::Int, Ty::Decimal]);
    // An order by every column: rows it leaves tied are equal, so which of
    // them comes first shows nowhere.
    let total = r.columns.iter().all(|c| c.is_usable());
    let all: Vec<String> = (0..r.columns.len()).map(|c| format!("c{c}")).collect();
    let all = all.join(", ");
    let mut columns = r.columns.clone();
    let by_key = key.map(|c| format!("ORDER BY c{c}{direction}"));
    let (text, column) = match (p.index(7), &by_key, number) {
        (1, Some(by), _) => (
            format!("dense_rank() OVER ({part}{by})"),
            exact(Ty::Int, 50),
        ),
        (2, _, Some(n)) => (
            format!("sum(c{n}) OVER ({part})"),
            exact(columns[n].ty, 100),
        ),
        (3, Some(by), Some(n)) => (
            format!("sum(c{n}) OVER ({part}{by})"),
            exact(columns[n].ty, r.rows),
        ),
        (4, ..) if total => {
            columns = one_of_equals(&columns);
            (
                format!("row_number() OVER ({part}ORDER BY {all})"),
                exact(Ty::Int, 100),
            )
        }
        (5, _, Some(n)) if total => {
            columns = one_of_equals(&columns);
            let text = format!("lag(c{n}) OVER ({part}ORDER BY {all})");
            (text, exact(columns[n].ty, r.rows))
        }
        (6, _, Some(n)) if total => {
            columns = one_of_equals(&columns);
            let frame = "ROWS BETWEEN 2 PRECEDING AND CURRENT ROW";
            let text = format!("sum(c{n}) OVER ({part}ORDER BY {all} {frame})");
            (text, exact(columns[n].ty, r.rows))
        }
        (_, Some(by), _) => (format!("rank() OVER ({part}{by})"), exact(Ty::Int, 50)),
        _ => (format!("count(*) OVER ({part})"), exact(Ty::Int, 50)),
    };
    let to = columns.len();
    columns.push(column);
    Relation {
        sql: format!("SELECT *, {text} AS c{to} FROM ({}) a", r.sql),
        columns,
        rows: r.rows,
    }
}

fn set_operation(p: &mut Picks<'_>, a: &Relation, b: &Relation) -> Relation {
    let op = p.of(&[
        "UNION ALL",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "INTERSECT ALL",
        "EXCEPT ALL",
    ]);
    let (mut left, mut right, mut columns) = (Vec::new(), Vec::new(), Vec::new());
    // Few columns, so that some rows are in both.
    for (i, c) in a.columns.iter().enumerate() {
        if !c.is_usable() || columns.len() >= 3 {
            continue;
        }
        let (to, ty) = (columns.len(), c.ty.sql());
        let other = p.column(&b.columns, &[c.ty]);
        let (text, other) = other.map_or_else(
            || ("NULL".to_owned(), *c),
            |o| (format!("c{o}"), b.columns[o]),
        );
        left.push(format!("CAST(c{i} AS {ty}) AS c{to}"));
        right.push(format!("CAST({text} AS {ty}) AS c{to}"));
        let same = if op == "UNION ALL" && c.same == other.same {
            c.same
        } else {
            c.ty.as_one_of_equals(c.same)
        };
        // The side with more rows per value decides: a join with this column
        // meets that many rows for each of them.
        let per_value = (a.rows / c.values.max(1))
            .max(b.rows / other.values.max(1))
            .max(1);
        let values = a.rows.saturating_add(b.rows) / per_value;
        columns.push(Column { same, values, ..*c });
    }
    if columns.is_empty() {
        for side in [&mut left, &mut right] {
            side.push("CAST(1 AS BIGINT) AS c0".to_owned());
        }
        columns.push(exact(Ty::Int, 1));
    }
    Relation {
        sql: format!(
            "SELECT * FROM (SELECT {} FROM ({}) l {op} SELECT {} FROM ({}) r) a",
            left.join(", "),
            a.sql,
            right.join(", "),
            b.sql
        ),
        columns,
        rows: a.rows.saturating_add(b.rows),
    }
}

/// Functions that give each row a random value.
const RANDOM: [&str; 2] = ["uuid()", "rand()"];

/// Whether two tasks of a stage never draw the same random values. The engine does not promise
/// it yet: each task numbers its partitions from 0, so the tasks draw equal streams
/// (`ids_and_random_values_differ_between_tasks` in `tests/runner.rs`). Until it does, no query
/// may drop rows with equal values.
const UNIQUE_BETWEEN_TASKS: bool = false;

/// The rows of `r`, each once, after a shuffle by a value drawn per row.
fn shuffled(p: &mut Picks<'_>, r: Relation) -> Relation {
    let how = if UNIQUE_BETWEEN_TASKS { p.index(3) } else { 0 };
    let random = p.of(&RANDOM);
    let r = if how == 1 { usable(r) } else { r };
    let c: Vec<String> = (0..r.columns.len()).map(|i| format!("c{i}")).collect();
    let c = c.join(", ");
    let drawn = format!("SELECT *, {random} AS u FROM ({}) a", r.sql);
    let sql = match how {
        1 => format!("SELECT {c} FROM ({drawn}) a GROUP BY {c}, u"),
        2 => format!(
            "SELECT {c} FROM (SELECT *, row_number() OVER (PARTITION BY u ORDER BY u) AS n \
             FROM ({drawn}) a) a WHERE n = 1"
        ),
        _ => format!("SELECT {c} FROM (SELECT * FROM ({drawn}) a DISTRIBUTE BY u) a"),
    };
    Relation {
        sql,
        columns: if how == 1 {
            one_of_equals(&r.columns)
        } else {
            r.columns
        },
        rows: r.rows,
    }
}

fn twice(p: &mut Picks<'_>, r: &Relation) -> Relation {
    // A cluster refuses a random value in a query that several stages share.
    let (with, w) = if RANDOM.iter().any(|f| r.sql.contains(f)) {
        (String::new(), format!("({})", r.sql))
    } else {
        (format!("WITH w AS ({}) ", r.sql), "w".to_owned())
    };
    if p.chance(40) {
        return Relation {
            sql: format!("{with}SELECT * FROM {w} a UNION ALL SELECT * FROM {w} b"),
            columns: r.columns.clone(),
            rows: r.rows.saturating_mul(2),
        };
    }
    let from = |hint: &str, how: &str| format!("{hint}|{w} a {how} JOIN {w} b");
    let mut joined = join(p, r, r, &from);
    joined.sql = format!("{with}{}", joined.sql);
    joined
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drawn(seed: u64) -> Tree {
        Tree::draw(&mut Draw::new(seed, "test"))
    }

    #[test]
    fn a_seed_draws_the_same_query_and_every_kind_of_node_is_drawn() {
        fn kinds(n: &Node, seen: &mut Vec<NodeKind>) {
            if !seen.contains(&n.kind) {
                seen.push(n.kind);
            }
            n.inputs.iter().for_each(|i| kinds(i, seen));
        }
        let mut seen = Vec::new();
        let mut fixed = 0;
        for seed in 0..300 {
            let tree = drawn(seed);
            let query = tree.query("q");
            assert_eq!(query, drawn(seed).query("q"));
            assert_eq!(query.tree.as_ref(), Some(&tree));
            kinds(&tree.root, &mut seen);
            fixed += u32::from(query.compare.class() == "fixed");
            let json = serde_json::to_string(&query).unwrap();
            assert_eq!(serde_json::from_str::<Query>(&json).unwrap(), query);
        }
        assert_eq!(seen.len(), 11, "{seen:?}");
        // Most results must be fixed, or the comparison proves little.
        assert!(fixed >= 210, "{fixed} of 300");
    }

    #[test]
    fn every_smaller_tree_is_a_query_that_parses() {
        let options = krishiv_sql::ParserOptions::default();
        let parses = |tree: &Tree| {
            let q = tree.query("q");
            let all = q.compare.limit.map(|l| l.all);
            for sql in [Some(q.sql), all].into_iter().flatten() {
                krishiv_sql::parse_and_lower(&sql, &options, krishiv_plan::SourceId(0))
                    .unwrap_or_else(|e| panic!("{e}: {sql}"));
            }
        };
        for seed in 0..25 {
            let mut tree = drawn(seed);
            parses(&tree);
            // Down to one table by always taking the last step offered.
            let mut steps = 0;
            while let Some(next) = tree.smaller().pop() {
                parses(&next);
                tree = next;
                steps += 1;
                assert!(steps < 1000, "no end");
            }
            for next in drawn(seed).smaller() {
                parses(&next);
                assert!(next.root.size() <= drawn(seed).root.size());
            }
        }
    }

    #[test]
    fn a_value_that_may_vary_is_never_a_key() {
        let node = |kind, picks: &[u64], inputs| Node {
            kind,
            picks: picks.to_vec(),
            inputs,
        };
        let table = node(NodeKind::Table, &[], vec![]);
        // By the first column, the sum of the double column.
        let sums = node(NodeKind::Group, &[0, 0, 0, 0, 5], vec![table]);
        let r = sums.relation(0);
        assert_eq!(r.columns.last().unwrap().same, Same::Near, "{}", r.sql);
        let distinct = node(NodeKind::Distinct, &[], vec![sums]).relation(0);
        assert!(distinct.columns.iter().all(|c| c.is_usable()));
        assert_eq!(distinct.columns.len(), r.columns.len() - 1);
    }

    #[test]
    fn halving_leaves_fewer_rows_and_ends() {
        let mut tree = drawn(1);
        let whole = tree.query("q").sql;
        assert!(!serde_json::to_string(&tree).unwrap().contains("halved"));
        let step = |tree: &Tree| {
            let halved = tree.halved;
            tree.smaller().into_iter().find(|t| t.halved > halved)
        };
        let mut steps = 0;
        while let Some(next) = step(&tree) {
            assert_eq!(next.root, tree.root);
            tree = next;
            steps += 1;
        }
        assert_eq!(steps, MOST_HALVED);
        let sql = tree.query("q").sql;
        assert!(
            sql.contains(" % 256 = 0") && !whole.contains(" % "),
            "{sql}"
        );
    }
}
