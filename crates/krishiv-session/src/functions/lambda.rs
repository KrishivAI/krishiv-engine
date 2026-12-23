// SPDX-License-Identifier: Apache-2.0
//! The higher-order functions (`transform`, `filter`, `aggregate`, ...), written by hand because their
//! parameters are closures (ADR 0063, design D4; the generator has no parameter kind for them).
//!
//! A closure's parameters are the lambda's variables: `transform(col("xs"), |x| x + lit(1))` is the SQL
//! `transform(xs, x -> x + 1)`. Rust cannot read a closure's arity, so a function Spark takes with one or two
//! lambda variables is a pair: `transform` (the element) and `transform_indexed` (the element and its
//! position). Each variable is named by how deeply its lambda is nested in the closures being built
//! (`__krishiv_lambda_<depth>_x`), so a lambda inside a lambda never captures its parent's variable, a user column
//! called `x` stays the user's, and the same expression built twice has the same plan text. The depth is the
//! thread's, so the lambdas inside a closure must be built on the thread that called the builder: one built on
//! another thread starts at depth 0 and its variable would take the name of its parent's (`y + x` reading as
//! `y + y`, with no error).

use std::cell::Cell;

use super::{call_function, col, lambda};
use crate::Column;

thread_local! {
    /// How many lambda closures the current thread is inside of.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Restores the depth when a closure returns or unwinds.
struct Level(usize);

impl Drop for Level {
    fn drop(&mut self) {
        DEPTH.with(|d| d.set(self.0));
    }
}

/// One lambda of `n` variables (`n` is 1 to 3): `f` is called with a column per variable. `f` must build any
/// lambda it contains on this thread (see the module docs).
fn make(names: &[&str], f: impl FnOnce(&[Column]) -> Column) -> Column {
    let depth = DEPTH.with(Cell::get);
    let params: Vec<String> = names
        .iter()
        .map(|n| format!("__krishiv_lambda_{depth}_{n}"))
        .collect();
    let vars: Vec<Column> = params.iter().map(|p| col(p)).collect();
    DEPTH.with(|d| d.set(depth + 1));
    let _level = Level(depth);
    lambda(params, f(&vars))
}

fn lambda1(f: impl FnOnce(Column) -> Column) -> Column {
    make(&["x"], |v| f(v[0].clone()))
}

fn lambda2(f: impl FnOnce(Column, Column) -> Column) -> Column {
    make(&["x", "y"], |v| f(v[0].clone(), v[1].clone()))
}

fn lambda3(f: impl FnOnce(Column, Column, Column) -> Column) -> Column {
    make(&["x", "y", "z"], |v| {
        f(v[0].clone(), v[1].clone(), v[2].clone())
    })
}

/// Spark's `transform`: the array with `f(element)` of each element
/// (`docs/reference/sql/functions/transform.md`).
///
/// ```
/// use krishiv_session::functions::{col, lit, transform};
/// let plus_one = transform(col("xs"), |x| x + lit(1));
/// ```
#[must_use]
pub fn transform(col: Column, f: impl FnOnce(Column) -> Column) -> Column {
    call_function("transform", [col, lambda1(f)])
}

/// Spark's `transform` with the element's position: `f(element, index)`.
///
/// ```
/// use krishiv_session::functions::{col, transform_indexed};
/// let with_index = transform_indexed(col("xs"), |x, i| x + i);
/// ```
#[must_use]
pub fn transform_indexed(col: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("transform", [col, lambda2(f)])
}

/// Spark's `filter`: the elements for which `f(element)` holds
/// (`docs/reference/sql/functions/filter.md`).
///
/// ```
/// use krishiv_session::functions::{col, filter, lit};
/// let positive = filter(col("xs"), |x| x.gt(lit(0)));
/// ```
#[must_use]
pub fn filter(col: Column, f: impl FnOnce(Column) -> Column) -> Column {
    call_function("filter", [col, lambda1(f)])
}

/// Spark's `filter` with the element's position: `f(element, index)`.
///
/// ```
/// use krishiv_session::functions::{col, filter_indexed, lit};
/// let even_positions = filter_indexed(col("xs"), |_, i| (i % lit(2)).eq(lit(0)));
/// ```
#[must_use]
pub fn filter_indexed(col: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("filter", [col, lambda2(f)])
}

/// Spark's `exists`: whether `f(element)` holds for at least one element
/// (`docs/reference/sql/functions/exists.md`).
///
/// ```
/// use krishiv_session::functions::{col, exists, lit};
/// let any_negative = exists(col("xs"), |x| x.lt(lit(0)));
/// ```
#[must_use]
pub fn exists(col: Column, f: impl FnOnce(Column) -> Column) -> Column {
    call_function("exists", [col, lambda1(f)])
}

/// Spark's `forall`: whether `f(element)` holds for every element
/// (`docs/reference/sql/functions/forall.md`).
///
/// ```
/// use krishiv_session::functions::{col, forall, lit};
/// let all_positive = forall(col("xs"), |x| x.gt(lit(0)));
/// ```
#[must_use]
pub fn forall(col: Column, f: impl FnOnce(Column) -> Column) -> Column {
    call_function("forall", [col, lambda1(f)])
}

/// Spark's `aggregate`: folds the array from `initial_value` with `merge(acc, element)`
/// (`docs/reference/sql/functions/aggregate.md`).
///
/// ```
/// use krishiv_session::functions::{aggregate, col, lit};
/// let total = aggregate(col("xs"), lit(0), |acc, x| acc + x);
/// ```
#[must_use]
pub fn aggregate(
    col: Column,
    initial_value: Column,
    merge: impl FnOnce(Column, Column) -> Column,
) -> Column {
    call_function("aggregate", [col, initial_value, lambda2(merge)])
}

/// Spark's `aggregate` with a last step: `finish(acc)` of the folded value.
///
/// ```
/// use krishiv_session::functions::{aggregate_finish, col, lit};
/// let half_sum = aggregate_finish(col("xs"), lit(0.0), |acc, x| acc + x, |acc| acc / lit(2.0));
/// ```
#[must_use]
pub fn aggregate_finish(
    col: Column,
    initial_value: Column,
    merge: impl FnOnce(Column, Column) -> Column,
    finish: impl FnOnce(Column) -> Column,
) -> Column {
    call_function(
        "aggregate",
        [col, initial_value, lambda2(merge), lambda1(finish)],
    )
}

/// Spark's `reduce`, an alias of [`aggregate`] (`docs/reference/sql/functions/reduce.md`).
///
/// ```
/// use krishiv_session::functions::{col, lit, reduce};
/// let total = reduce(col("xs"), lit(0), |acc, x| acc + x);
/// ```
#[must_use]
pub fn reduce(
    col: Column,
    initial_value: Column,
    merge: impl FnOnce(Column, Column) -> Column,
) -> Column {
    call_function("reduce", [col, initial_value, lambda2(merge)])
}

/// Spark's `reduce` with a last step: `finish(acc)` of the folded value.
///
/// ```
/// use krishiv_session::functions::{col, lit, reduce_finish};
/// let total = reduce_finish(col("xs"), lit(0), |acc, x| acc + x, |acc| acc * lit(2));
/// ```
#[must_use]
pub fn reduce_finish(
    col: Column,
    initial_value: Column,
    merge: impl FnOnce(Column, Column) -> Column,
    finish: impl FnOnce(Column) -> Column,
) -> Column {
    call_function(
        "reduce",
        [col, initial_value, lambda2(merge), lambda1(finish)],
    )
}

/// Spark's `zip_with`: the arrays merged element by element with `f(left, right)`
/// (`docs/reference/sql/functions/zip_with.md`).
///
/// ```
/// use krishiv_session::functions::{col, zip_with};
/// let sums = zip_with(col("a"), col("b"), |l, r| l + r);
/// ```
#[must_use]
pub fn zip_with(left: Column, right: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("zip_with", [left, right, lambda2(f)])
}

/// Spark's `map_filter`: the entries for which `f(key, value)` holds
/// (`docs/reference/sql/functions/map_filter.md`).
///
/// ```
/// use krishiv_session::functions::{col, lit, map_filter};
/// let big = map_filter(col("m"), |_, v| v.gt(lit(10)));
/// ```
#[must_use]
pub fn map_filter(col: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("map_filter", [col, lambda2(f)])
}

/// Spark's `map_zip_with`: the maps merged by key with `f(key, left_value, right_value)`
/// (`docs/reference/sql/functions/map_zip_with.md`).
///
/// ```
/// use krishiv_session::functions::{col, map_zip_with};
/// let sums = map_zip_with(col("a"), col("b"), |_, l, r| l + r);
/// ```
#[must_use]
pub fn map_zip_with(
    left: Column,
    right: Column,
    f: impl FnOnce(Column, Column, Column) -> Column,
) -> Column {
    call_function("map_zip_with", [left, right, lambda3(f)])
}

/// Spark's `transform_keys`: the map with the keys `f(key, value)`
/// (`docs/reference/sql/functions/transform_keys.md`).
///
/// ```
/// use krishiv_session::functions::{col, lit, transform_keys};
/// let shifted = transform_keys(col("m"), |k, _| k + lit(1));
/// ```
#[must_use]
pub fn transform_keys(col: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("transform_keys", [col, lambda2(f)])
}

/// Spark's `transform_values`: the map with the values `f(key, value)`
/// (`docs/reference/sql/functions/transform_values.md`).
///
/// ```
/// use krishiv_session::functions::{col, lit, transform_values};
/// let doubled = transform_values(col("m"), |_, v| v * lit(2));
/// ```
#[must_use]
pub fn transform_values(col: Column, f: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("transform_values", [col, lambda2(f)])
}

/// Spark's `array_sort` in its natural order (`docs/reference/sql/functions/array_sort.md`).
///
/// ```
/// use krishiv_session::functions::{array_sort, col};
/// let sorted = array_sort(col("xs"));
/// ```
#[must_use]
pub fn array_sort(col: Column) -> Column {
    call_function("array_sort", [col])
}

/// Spark's `array_sort` with a comparator: `comparator(left, right)` is negative, zero or positive.
///
/// ```
/// use krishiv_session::functions::{array_sort_by, col};
/// let descending = array_sort_by(col("xs"), |l, r| r - l);
/// ```
#[must_use]
pub fn array_sort_by(col: Column, comparator: impl FnOnce(Column, Column) -> Column) -> Column {
    call_function("array_sort", [col, lambda2(comparator)])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::lit;

    fn text(c: &Column) -> String {
        format!("{:?}", c.expr)
    }

    #[test]
    fn the_same_expression_built_twice_is_the_same_text() {
        let a = text(&transform(col("x"), |x| x + lit(1)));
        let b = text(&transform(col("x"), |x| x + lit(1)));
        assert_eq!(a, b);
        assert!(a.contains("__krishiv_lambda_0_x"), "{a}");
    }

    #[test]
    fn a_user_column_named_like_a_variable_is_not_captured() {
        let c = text(&transform(col("xs"), |x| x + col("x")));
        // The body holds the user's `x` and the lambda's variable, which are two names.
        assert!(c.contains("\"__krishiv_lambda_0_x\""), "{c}");
        assert!(c.matches("\"x\"").count() >= 1, "{c}");
    }

    #[test]
    fn nested_lambdas_have_variables_of_their_own() {
        let c = text(&transform(col("xss"), |row| transform(row, |x| x + lit(1))));
        assert!(c.contains("__krishiv_lambda_0_x"), "{c}");
        assert!(c.contains("__krishiv_lambda_1_x"), "{c}");
        // The depth comes back: a lambda built afterwards starts at 0 again.
        assert!(text(&transform(col("x"), |x| x)).contains("__krishiv_lambda_0_x"));
    }
}
