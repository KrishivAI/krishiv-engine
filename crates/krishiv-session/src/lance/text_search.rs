// SPDX-License-Identifier: Apache-2.0
//! lance-spark's table functions `SEARCH(table, query, search_columns, num_results)` and
//! `HYBRID_SEARCH(table, query_vector, vector_column, query, search_columns, num_results, rrf_k)`,
//! answered by reading every row: no full-text or vector index is used, and the table may have any
//! format. A call is rewritten before Bind into ordinary reads of the table, so each read is bound
//! and authorized as any other:
//!
//! ```text
//! Project(* without the score, score AS _score)      -- SEARCH
//!   Limit(num_results)
//!     Sort(score DESC)
//!       Filter(score IS NOT NULL)
//!         Project(*, <BM25 score> AS score)
//!           Read(table)
//! ```
//!
//! The score is BM25 as Lance works it out for rows outside an index (`K1` 1.2, `B` 0.75). A word is
//! a run of letters and digits, compared as written; a row's words in a column are its document, and
//! the number of documents, their mean length and the number that hold each word of the query come
//! from a scalar subquery over the same table. The words of the query are alternatives (a word
//! written twice counts twice), and a row's score is that of its best column. A row that holds no
//! word of the query is not found.
//!
//! `HYBRID_SEARCH` takes the `num_results` nearest rows and the `num_results` best scored ones, and
//! orders those found by either by the sum of `1 / (rank + rrf_k)` over the two lists, the ranks
//! counted from zero. As the rows have no identity here, the two lists are found by the distance and
//! the score of their last row (two more scalar subqueries), then ranked by window functions.
//!
//! The answers are those of lance-spark 0.9.0 (`tests/fixtures/lance-spark-0.9.0/SEARCH.json` and
//! `VECTOR.json`), but an argument it ignores is refused by name.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{InvalidParameterValueInteger, KrishivError};
use krishiv_plan::{
    Builtin, Expr, ExprNode, Grouping, Literal, LogicalPlan, NullOrdering, PlanNode, ReadSource,
    SortDirection, SortOrder, SubqueryKind, WindowExpr, WindowSpec, WindowSpecRef,
};
use krishiv_sql::ParserOptions;
use krishiv_types::DataType;

use super::search_args::{Args, Number, Routine, integer, number, quoted, shown, unsupported};
use super::vector_search::{DEFAULT_COLUMN, DEFAULT_RESULTS, DISTANCE, l2, star};

const SEARCH: Routine = Routine {
    name: "SEARCH",
    positional: &[],
    positional_count: "0",
    named: &["table", "query", "search_columns", "num_results"],
    index_options: &[],
};

const HYBRID_SEARCH: Routine = Routine {
    name: "HYBRID_SEARCH",
    positional: &[],
    positional_count: "0",
    named: &[
        "table",
        "query_vector",
        "vector_column",
        "query",
        "search_columns",
        "num_results",
        "rrf_k",
    ],
    index_options: &[],
};

/// The column the score is returned in.
pub(super) const SCORE: &str = "_score";

/// The column `HYBRID_SEARCH` returns the merged rank's score in.
const RELEVANCE: &str = "_relevance_score";

/// lance-spark's default `rrf_k`.
const DEFAULT_RRF_K: f64 = 60.0;

/// BM25's term frequency saturation and length normalization, as in Lance.
const K1: f64 = 1.2;
const B: f64 = 0.75;

/// A word: Rust's `char::is_alphanumeric`, by which [`words`] splits the query.
const WORD: &str = r"[\p{IsAlphabetic}\p{N}]+";

// Names of the columns between the read and the result.
// The `__lance_` prefix is reserved: a table column of one of these names
// makes the search fail as ambiguous.
const WORDS: &str = "__lance_words";
const ROW_DISTANCE: &str = "__lance_distance";
const ROW_SCORE: &str = "__lance_score";
const VECTOR_RANK: &str = "__lance_vector_rank";
const TEXT_RANK: &str = "__lance_text_rank";

/// Whether `name` is one of the functions.
pub(super) fn is_call(name: &str) -> bool {
    [&SEARCH, &HYBRID_SEARCH]
        .iter()
        .any(|r| name.eq_ignore_ascii_case(r.name))
}

/// The plan the call `call` of the function `name` stands for.
pub(super) fn rewrite_call(
    name: &str,
    args: &[Arc<Expr>],
    call: &LogicalPlan,
    parser: &ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if name.eq_ignore_ascii_case(SEARCH.name) {
        let args = SEARCH.by_name(args)?;
        let text = TextQuery::from_args(&SEARCH, &args, 1, call, parser)?;
        let results = args
            .get("num_results")
            .map_or(Ok(DEFAULT_RESULTS), |e| row_limit(e))?;
        return Ok(text.search(results, call));
    }
    let args = HYBRID_SEARCH.by_name(args)?;
    let text = TextQuery::from_args(&HYBRID_SEARCH, &args, 3, call, parser)?;
    let query = HYBRID_SEARCH.required(&args, "query_vector", 1)?;
    let hybrid = HybridQuery {
        text,
        vector: HYBRID_SEARCH.query_vector(query)?,
        column: match args.get("vector_column") {
            Some(e) => HYBRID_SEARCH.identifier("vector_column", e, parser)?,
            None => vec![DEFAULT_COLUMN.to_owned()],
        },
        results: args
            .get("num_results")
            .map_or(Ok(DEFAULT_RESULTS), |e| HYBRID_SEARCH.num_results(e))?,
        rrf_k: args.get("rrf_k").map_or(Ok(DEFAULT_RRF_K), |e| rrf_k(e))?,
    };
    Ok(hybrid.search(call))
}

/// `num_results` of `SEARCH`: 0 gives no rows, and a negative one is `LIMIT`'s error.
fn row_limit(e: &Expr) -> Result<i32, KrishivError> {
    SEARCH.not_null("num_results", e)?;
    integer(e)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            InvalidParameterValueInteger {
                parameter: quoted("num_results"),
                function_name: quoted("search"),
                invalid_value: shown(e),
            }
            .into()
        })
}

fn rrf_k(e: &Expr) -> Result<f64, KrishivError> {
    HYBRID_SEARCH.not_null("rrf_k", e)?;
    number(e)
        .and_then(Number::to_f64)
        .filter(|k| *k > 0.0)
        .ok_or_else(|| {
            unsupported(format!(
                "the HYBRID_SEARCH rrf_k {} (use a number above 0)",
                shown(e)
            ))
        })
}

/// The words of `text`.
fn words(text: &str) -> impl Iterator<Item = &str> {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
}

/// What a column must hold for a row to be found by it.
pub(super) enum Gate {
    /// One of the words.
    Any,
    /// Every word.
    All,
    /// The words in the order of the query, each at most `slop` places further from the word before
    /// it than in the query.
    Phrase { slop: i32 },
}

/// What a call searches for in the text columns of a table.
pub(super) struct TextQuery {
    /// The rows searched, all of which count for the statistics.
    source: Arc<LogicalPlan>,
    /// The words of the query, in order.
    phrase: Vec<String>,
    /// The words of the query, with how often each is written.
    words: BTreeMap<String, u32>,
    columns: Vec<Vec<String>>,
    gate: Gate,
    /// What the score is multiplied by.
    boost: f64,
}

impl TextQuery {
    /// A search of `columns` for the words of `query`.
    pub(super) fn new(
        source: Arc<LogicalPlan>,
        query: &str,
        columns: Vec<Vec<String>>,
        gate: Gate,
        boost: f64,
    ) -> Self {
        let phrase: Vec<String> = words(query).map(str::to_owned).collect();
        let mut counts = BTreeMap::new();
        for word in &phrase {
            *counts.entry(word.clone()).or_insert(0) += 1;
        }
        Self {
            source,
            phrase,
            words: counts,
            columns,
            gate,
            boost,
        }
    }

    /// `query_index` is the place of `query` in the function's signature.
    fn from_args(
        routine: &Routine,
        args: &Args<'_>,
        query_index: usize,
        call: &LogicalPlan,
        parser: &ParserOptions,
    ) -> Result<Self, KrishivError> {
        let table = routine.required(args, "table", 0)?;
        let table = routine.identifier("table", table, parser)?;
        let query = routine.string("query", routine.required(args, "query", query_index)?)?;
        if query.is_empty() {
            return Err(unsupported(format!("an empty {} query", routine.name)));
        }
        let columns = routine.required(args, "search_columns", query_index + 1)?;
        routine.not_null("search_columns", columns)?;
        let names = match &columns.node {
            ExprNode::Function(f)
                if f.unqualified()
                    .is_some_and(|n| n.eq_ignore_ascii_case("array"))
                    && !f.args.is_empty() =>
            {
                &f.args
            }
            _ => {
                return Err(unsupported(format!(
                    "{} search_columns that are not array(...) with at least one column name",
                    routine.name
                )));
            }
        };
        let columns = names
            .iter()
            .map(|e| routine.identifier("search_columns", e, parser))
            .collect::<Result<_, _>>()?;
        let source = node(
            call,
            PlanNode::Read(ReadSource::Table {
                name: table,
                options: BTreeMap::new(),
                time_travel: None,
            }),
        );
        Ok(Self::new(source, &query, columns, Gate::Any, 1.0))
    }

    /// The rows searched, read once more.
    fn read(&self, call: &LogicalPlan) -> Arc<LogicalPlan> {
        filter(call, Arc::clone(&self.source), self.text_columns())
    }

    /// A condition that is always true, and an analysis error unless every column is a string.
    pub(super) fn text_columns(&self) -> Expr {
        // `array_contains` refuses a column that is not a string, which the functions below would
        // cast. The analyzer checks it; the optimizer then drops it, as `true OR x` is true.
        let is_text = self.columns.iter().map(|c| {
            Expr::function(
                "array_contains",
                vec![
                    Expr::function("array", vec![Expr::column(c.iter().cloned())]),
                    string(""),
                ],
            )
        });
        is_text.fold(Expr::literal(Literal::Boolean(true)), |all, one| {
            Expr::builtin(Builtin::Or, vec![all, one])
        })
    }

    /// Whether the words `d` of a row pass the gate; `None` when any score will do.
    fn gate(&self) -> Option<Expr> {
        let row = || Expr::column(["d"]);
        match self.gate {
            Gate::Any => None,
            Gate::All => self
                .words
                .keys()
                .map(|word| Expr::function("array_contains", vec![row(), string(word)]))
                .reduce(and),
            Gate::Phrase { slop } => {
                let places = (0i32..)
                    .zip(&self.phrase)
                    .map(|(k, word)| places(row(), word, k));
                let last = places.reduce(|before, next| follow(before, next, slop))?;
                let found = Expr::function("array_size", vec![last]);
                Some(Expr::builtin(
                    Builtin::Gt,
                    vec![found, Expr::literal(Literal::Integer(0))],
                ))
            }
        }
    }

    /// The words of `column` in one row.
    fn row_words(column: &[String]) -> Expr {
        Expr::function(
            "regexp_extract_all",
            vec![
                Expr::column(column.iter().cloned()).cast(DataType::String),
                string(WORD),
                Expr::literal(Literal::Integer(0)),
            ],
        )
    }

    /// The numbers BM25 needs of all rows of `column`, as one array of doubles: the rows with at
    /// least one word, their mean number of words, and the rows that hold each word of the query.
    fn statistics(&self, column: &[String], call: &LogicalPlan) -> Expr {
        let rows = project(
            call,
            self.read(call),
            vec![Self::row_words(column).alias(WORDS)],
        );
        let length = || {
            Expr::function(
                "nullif",
                vec![
                    Expr::function("array_size", vec![Expr::column([WORDS])]),
                    Expr::literal(Literal::Integer(0)),
                ],
            )
        };
        let mut numbers = vec![
            Expr::function("count", vec![length()]).cast(DataType::Double),
            Expr::function("avg", vec![length()]).cast(DataType::Double),
        ];
        numbers.extend(self.words.keys().map(|word| {
            let holds = Expr::function("array_contains", vec![Expr::column([WORDS]), string(word)]);
            Expr::function("count_if", vec![holds]).cast(DataType::Double)
        }));
        aggregate(call, rows, Expr::function("array", numbers))
    }

    /// The BM25 score of a row in `column`, a double; zero or null when no word is found.
    fn column_score(&self, column: &[String], call: &LogicalPlan) -> Expr {
        let statistic = |i: usize| {
            let i = i32::try_from(i).unwrap_or(i32::MAX);
            Expr::function(
                "element_at",
                vec![Expr::column(["s"]), Expr::literal(Literal::Integer(i))],
            )
        };
        let length = Expr::function("array_size", vec![Expr::column(["d"])]).cast(DataType::Double);
        // K1 * (1 - B + B * length / mean length)
        let norm = times(
            double(K1),
            plus(
                double(1.0 - B),
                over(times(double(B), length), statistic(2)),
            ),
        );
        let weights = self.words.iter().enumerate().map(|(i, (word, count))| {
            let same = Expr::builtin(Builtin::Eq, vec![Expr::column(["w"]), string(word)]);
            let found = Expr::function(
                "filter",
                vec![
                    Expr::column(["d"]),
                    Expr::lambda(vec!["w".to_owned()], same),
                ],
            );
            let tf = Expr::function("array_size", vec![found]).cast(DataType::Double);
            let df = || statistic(i + 3);
            // ln((N - df + 0.5) / (df + 0.5) + 1)
            let idf = Expr::function(
                "ln",
                vec![plus(
                    over(
                        plus(minus(statistic(1), df()), double(0.5)),
                        plus(df(), double(0.5)),
                    ),
                    double(1.0),
                )],
            );
            times(
                times(double(f64::from(*count)), idf),
                over(times(tf.clone(), double(K1 + 1.0)), plus(tf, norm.clone())),
            )
        });
        let score = weights.reduce(plus).unwrap_or_else(|| double(0.0));
        let score = match self.gate() {
            Some(gate) => either(gate, score, null()),
            None => score,
        };
        // The row's words and the statistics are named once, as the variables of a lambda.
        let one = |e| Expr::function("array", vec![e]);
        let scores = Expr::function(
            "zip_with",
            vec![
                one(Self::row_words(column)),
                one(self.statistics(column, call)),
                Expr::lambda(vec!["d".to_owned(), "s".to_owned()], score),
            ],
        );
        Expr::function(
            "element_at",
            vec![scores, Expr::literal(Literal::Integer(1))],
        )
    }

    /// A row's score, that of its best column; null when the row is not found.
    pub(super) fn score(&self, call: &LogicalPlan) -> Expr {
        let mut scores: Vec<Expr> = self
            .columns
            .iter()
            .map(|c| self.column_score(c, call))
            .collect();
        let best = if scores.len() == 1 {
            scores.remove(0)
        } else {
            Expr::function("greatest", scores)
        };
        let score = Expr::function("nullif", vec![best, double(0.0)]);
        if self.boost.to_bits() == 1.0_f64.to_bits() {
            score
        } else {
            times(score, double(self.boost))
        }
    }

    /// The plan of `SEARCH`.
    fn search(&self, results: i32, call: &LogicalPlan) -> Arc<LogicalPlan> {
        let scored = project(
            call,
            self.read(call),
            vec![star(&[]), self.score(call).alias(ROW_SCORE)],
        );
        let found = filter(call, scored, is_not_null(Expr::column([ROW_SCORE])));
        let order = vec![SortOrder::desc(Expr::column([ROW_SCORE]))];
        let best = top(call, found, order, results);
        let score = Expr::column([ROW_SCORE]).cast(DataType::Float);
        project(call, best, vec![star(&[ROW_SCORE]), score.alias(SCORE)])
    }
}

/// What a call of `HYBRID_SEARCH` searches for.
struct HybridQuery {
    text: TextQuery,
    vector: Vec<f32>,
    column: Vec<String>,
    results: i32,
    rrf_k: f64,
}

impl HybridQuery {
    /// A row's squared distance; null without a vector.
    fn distance(&self) -> Expr {
        let (root, square) = l2(&self.column, &self.vector);
        let missing = Expr::builtin(Builtin::IsNull, vec![root]);
        either(missing, null(), square)
    }

    /// The value of `key` in the last of the first `num_results` rows by `order`, which `last`
    /// (`max` or `min`) picks from them.
    fn threshold(&self, key: Expr, order: SortOrder, last: &str, call: &LogicalPlan) -> Expr {
        let name = order.expr.as_ref().clone();
        let ExprNode::Column(column) = &name.node else {
            return null();
        };
        let alias = column.name.join(".");
        let keys = project(call, self.text.read(call), vec![key.alias(alias)]);
        let keys = filter(call, keys, is_not_null(name.clone()));
        let first = top(call, keys, vec![order], self.results);
        aggregate(call, first, Expr::function(last, vec![name]))
    }

    /// The plan of the call.
    fn search(&self, call: &LogicalPlan) -> Arc<LogicalPlan> {
        let distance = || Expr::column([ROW_DISTANCE]);
        let score = || Expr::column([ROW_SCORE]);
        let vector_rank = || Expr::column([VECTOR_RANK]);
        let text_rank = || Expr::column([TEXT_RANK]);

        let rows = project(
            call,
            self.text.read(call),
            vec![
                star(&[]),
                self.distance().alias(ROW_DISTANCE),
                self.text.score(call).alias(ROW_SCORE),
            ],
        );
        // Only the rows of the two lists (and ties with their last rows) are ranked.
        let furthest = self.threshold(self.distance(), ascending(distance()), "max", call);
        let lowest = self.threshold(self.text.score(call), SortOrder::desc(score()), "min", call);
        let candidates = filter(
            call,
            rows,
            Expr::builtin(
                Builtin::Or,
                vec![
                    Expr::builtin(Builtin::LtEq, vec![distance(), furthest]),
                    Expr::builtin(Builtin::GtEq, vec![score(), lowest]),
                ],
            ),
        );
        let ranked = project(
            call,
            candidates,
            vec![
                star(&[]),
                row_number(ascending(distance())).alias(VECTOR_RANK),
                row_number(SortOrder::desc(score())).alias(TEXT_RANK),
            ],
        );
        // A rank stays only on the list that holds the row.
        let listed = |key: Expr, rank: Expr| {
            let first = Expr::builtin(
                Builtin::LtEq,
                vec![rank.clone(), Expr::literal(Literal::Integer(self.results))],
            );
            let on_list = Expr::builtin(Builtin::And, vec![is_not_null(key), first]);
            either(on_list, rank, null())
        };
        let listed = project(
            call,
            ranked,
            vec![
                star(&[VECTOR_RANK, TEXT_RANK]),
                listed(distance(), vector_rank()).alias(VECTOR_RANK),
                listed(score(), text_rank()).alias(TEXT_RANK),
            ],
        );
        let found = filter(
            call,
            listed,
            Expr::builtin(
                Builtin::Or,
                vec![is_not_null(vector_rank()), is_not_null(text_rank())],
            ),
        );
        // `row_number` counts from 1, the ranks from 0.
        let share = |rank: Expr| {
            // Subtract first: `rrf_k - 1.0` loses an `rrf_k` near zero.
            let below = plus(
                minus(rank.cast(DataType::Double), double(1.0)),
                double(self.rrf_k),
            );
            Expr::function("coalesce", vec![over(double(1.0), below), double(0.0)])
        };
        let relevance = || plus(share(vector_rank()), share(text_rank()));
        let order = vec![SortOrder::desc(relevance()), ascending(vector_rank())];
        let merged = top(call, found, order, self.results);
        let value = |rank: Expr, value: Expr| {
            either(is_not_null(rank), value.cast(DataType::Float), null()).cast(DataType::Float)
        };
        project(
            call,
            merged,
            vec![
                star(&[ROW_DISTANCE, ROW_SCORE, VECTOR_RANK, TEXT_RANK]),
                value(vector_rank(), distance()).alias(DISTANCE),
                value(text_rank(), score()).alias(SCORE),
                relevance().cast(DataType::Float).alias(RELEVANCE),
            ],
        )
    }
}

/// Where `word`, the `k`th of the query, stands in the words `row`, less `k`: the words of an exact
/// phrase all have the same place.
fn places(row: Expr, word: &str, k: i32) -> Expr {
    let same = Expr::builtin(Builtin::Eq, vec![Expr::column(["w"]), string(word)]);
    let place = minus(Expr::column(["i"]), Expr::literal(Literal::Integer(k)));
    let place = Expr::lambda(
        vec!["w".to_owned(), "i".to_owned()],
        either(same, place, null()),
    );
    let all = Expr::function("transform", vec![row, place]);
    let held = Expr::lambda(vec!["p".to_owned()], is_not_null(Expr::column(["p"])));
    Expr::function("filter", vec![all, held])
}

/// The places in `next` that are at most `slop` after one of `before`, and none before it.
fn follow(before: Expr, next: Expr, slop: i32) -> Expr {
    let (x, y) = (|| Expr::column(["x"]), || Expr::column(["y"]));
    let slop = Expr::literal(Literal::Integer(slop));
    let near = and(
        Expr::builtin(Builtin::LtEq, vec![y(), x()]),
        Expr::builtin(Builtin::LtEq, vec![minus(x(), y()), slop]),
    );
    let near = Expr::function(
        "exists",
        vec![
            Expr::column(["a"]),
            Expr::lambda(vec!["y".to_owned()], near),
        ],
    );
    let kept = Expr::function(
        "filter",
        vec![
            Expr::column(["r"]),
            Expr::lambda(vec!["x".to_owned()], near),
        ],
    );
    // `before` is named once, as the variable of a lambda, and not worked out for each place.
    let one = |e| Expr::function("array", vec![e]);
    let kept = Expr::function(
        "zip_with",
        vec![
            one(before),
            one(next),
            Expr::lambda(vec!["a".to_owned(), "r".to_owned()], kept),
        ],
    );
    Expr::function("element_at", vec![kept, Expr::literal(Literal::Integer(1))])
}

/// A node at the place of `call` in the query text.
fn node(call: &LogicalPlan, node: PlanNode) -> Arc<LogicalPlan> {
    Arc::new(LogicalPlan::new(node).with_origin(call.origin))
}

pub(super) fn project(
    call: &LogicalPlan,
    input: Arc<LogicalPlan>,
    exprs: Vec<Expr>,
) -> Arc<LogicalPlan> {
    let exprs = exprs.into_iter().map(Arc::new).collect();
    node(call, PlanNode::Project { input, exprs })
}

pub(super) fn filter(
    call: &LogicalPlan,
    input: Arc<LogicalPlan>,
    predicate: Expr,
) -> Arc<LogicalPlan> {
    let predicate = Arc::new(predicate);
    node(call, PlanNode::Filter { input, predicate })
}

/// The first `rows` rows of `input` by `order`.
fn top(
    call: &LogicalPlan,
    input: Arc<LogicalPlan>,
    order: Vec<SortOrder>,
    rows: i32,
) -> Arc<LogicalPlan> {
    let input = node(
        call,
        PlanNode::Sort {
            input,
            order,
            global: true,
        },
    );
    let limit = Arc::new(Expr::literal(Literal::Integer(rows)));
    node(call, PlanNode::Limit { input, limit })
}

/// The scalar subquery `SELECT value FROM input`, `value` being an aggregate.
fn aggregate(call: &LogicalPlan, input: Arc<LogicalPlan>, value: Expr) -> Expr {
    let plan = LogicalPlan::new(PlanNode::Aggregate {
        input,
        grouping: Grouping::GroupBy(Vec::new()),
        aggregates: vec![Arc::new(value)],
        unsorted_map_keys_from: None,
    });
    Expr::subquery(SubqueryKind::Scalar, plan.with_origin(call.origin))
}

/// `key ASC NULLS LAST`.
fn ascending(key: Expr) -> SortOrder {
    SortOrder {
        expr: Arc::new(key),
        direction: SortDirection::Ascending,
        nulls: NullOrdering::NullsLast,
    }
}

/// `row_number() OVER (ORDER BY order)`.
fn row_number(order: SortOrder) -> Expr {
    Expr::new(ExprNode::Window(WindowExpr {
        function: Arc::new(Expr::function("row_number", Vec::new())),
        window: WindowSpecRef::Spec(WindowSpec {
            partition_by: Vec::new(),
            order_by: vec![order],
            frame: None,
        }),
    }))
}

fn either(condition: Expr, then: Expr, otherwise: Expr) -> Expr {
    Expr::function("if", vec![condition, then, otherwise])
}

pub(super) fn is_not_null(e: Expr) -> Expr {
    Expr::builtin(Builtin::IsNotNull, vec![e])
}

pub(super) fn and(a: Expr, b: Expr) -> Expr {
    Expr::builtin(Builtin::And, vec![a, b])
}

fn null() -> Expr {
    Expr::literal(Literal::Null(None))
}

fn double(v: f64) -> Expr {
    Expr::literal(Literal::Double(v))
}

fn string(s: &str) -> Expr {
    Expr::literal(Literal::String(s.into()))
}

fn plus(a: Expr, b: Expr) -> Expr {
    Expr::builtin(Builtin::Add, vec![a, b])
}

fn minus(a: Expr, b: Expr) -> Expr {
    Expr::builtin(Builtin::Subtract, vec![a, b])
}

fn times(a: Expr, b: Expr) -> Expr {
    Expr::builtin(Builtin::Multiply, vec![a, b])
}

fn over(a: Expr, b: Expr) -> Expr {
    Expr::builtin(Builtin::Divide, vec![a, b])
}
