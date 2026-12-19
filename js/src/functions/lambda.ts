// SPDX-License-Identifier: Apache-2.0
// The builders the generator has no form for, written by hand as Python's are (ADR 0063, design D4): the
// higher-order functions take an arrow function, and `stack`, `log` and `unixTimestamp` have shapes a signature
// row cannot say. Each builds the SQL text of the call, as the generated ones do.
import { Column, lit } from "../dataframe.js";
import * as s from "./support.js";
import type { ColumnOrName } from "./support.js";

// Lambda variables are columns by name to the engine, so theirs carry a prefix no user column has (and a token
// that differs per process): `(x) => x.plus(col("x_0"))` must read the column `x_0`.
const TOKEN = Math.random().toString(16).slice(2, 10);
let nextLambda = 0;
const BASES = ["x", "y", "z"] as const;

/** An arrow function of one to three parameters, as PySpark's lambdas are, as SQL's `x -> body`. */
function lambda(f: (...args: Column[]) => Column, what: string): Column {
  if (typeof f !== "function") throw new TypeError(`${what}: expected a function, got ${typeof f}`);
  const n = f.length;
  if (n < 1 || n > 3) {
    throw new TypeError(
      `[WRONG_NUM_ARGS_FOR_HIGHER_ORDER_FUNCTION] ${what}: the function should take between 1 and 3 arguments, but takes ${n}.`,
    );
  }
  // Fresh names, so a lambda inside a lambda never captures its parent's variable.
  const id = nextLambda++;
  const names = BASES.slice(0, n).map((b) => `__krishiv_lambda_${TOKEN}_${id}_${b}`);
  const body = f(...names.map((v) => new Column(v)));
  if (!(body instanceof Column)) {
    throw new TypeError(
      `[HIGHER_ORDER_FUNCTION_SHOULD_RETURN_COLUMN] ${what}: the function should return a Column, got ${typeof body}.`,
    );
  }
  return new Column(`${n === 1 ? names[0] : `(${names.join(", ")})`} -> ${body.sql}`);
}

/** Spark's `transform`: the array with `f(element)` or `f(element, index)` of each element. */
export function transform(column: ColumnOrName, f: (x: Column, i: Column) => Column): Column {
  return s.call("transform", [s.name(column), lambda(f, "transform")]);
}

/** Spark's `exists`: whether `f(element)` holds for at least one element. */
export function exists(column: ColumnOrName, f: (x: Column) => Column): Column {
  return s.call("exists", [s.name(column), lambda(f, "exists")]);
}

/** Spark's `forall`: whether `f(element)` holds for every element. */
export function forall(column: ColumnOrName, f: (x: Column) => Column): Column {
  return s.call("forall", [s.name(column), lambda(f, "forall")]);
}

/** Spark's `filter`: the elements for which `f(element)` or `f(element, index)` holds. */
export function filter(column: ColumnOrName, f: (x: Column, i: Column) => Column): Column {
  return s.call("filter", [s.name(column), lambda(f, "filter")]);
}

/** Spark's `aggregate`: folds the array from `initialValue` with `merge(acc, element)`, then `finish(acc)` if given. */
export function aggregate(
  column: ColumnOrName,
  initialValue: ColumnOrName,
  merge: (acc: Column, x: Column) => Column,
  finish?: (acc: Column) => Column,
): Column {
  const args = [s.name(column), s.name(initialValue), lambda(merge, "aggregate")];
  if (finish !== undefined) args.push(lambda(finish, "aggregate"));
  return s.call("aggregate", args);
}

/** Spark's `reduce`, an alias of `aggregate`. */
export function reduce(
  column: ColumnOrName,
  initialValue: ColumnOrName,
  merge: (acc: Column, x: Column) => Column,
  finish?: (acc: Column) => Column,
): Column {
  const args = [s.name(column), s.name(initialValue), lambda(merge, "reduce")];
  if (finish !== undefined) args.push(lambda(finish, "reduce"));
  return s.call("reduce", args);
}

/** Spark's `zip_with`: the arrays merged element by element with `f(left, right)`. */
export function zipWith(left: ColumnOrName, right: ColumnOrName, f: (l: Column, r: Column) => Column): Column {
  return s.call("zip_with", [s.name(left), s.name(right), lambda(f, "zipWith")]);
}

/** Spark's `map_filter`: the entries for which `f(key, value)` holds. */
export function mapFilter(column: ColumnOrName, f: (k: Column, v: Column) => Column): Column {
  return s.call("map_filter", [s.name(column), lambda(f, "mapFilter")]);
}

/** Spark's `map_zip_with`: the maps merged by key with `f(key, value1, value2)`. */
export function mapZipWith(
  col1: ColumnOrName,
  col2: ColumnOrName,
  f: (k: Column, v1: Column, v2: Column) => Column,
): Column {
  return s.call("map_zip_with", [s.name(col1), s.name(col2), lambda(f, "mapZipWith")]);
}

/** Spark's `transform_keys`: the map with the keys `f(key, value)`. */
export function transformKeys(column: ColumnOrName, f: (k: Column, v: Column) => Column): Column {
  return s.call("transform_keys", [s.name(column), lambda(f, "transformKeys")]);
}

/** Spark's `transform_values`: the map with the values `f(key, value)`. */
export function transformValues(column: ColumnOrName, f: (k: Column, v: Column) => Column): Column {
  return s.call("transform_values", [s.name(column), lambda(f, "transformValues")]);
}

/** Spark's `array_sort`: ascending, nulls last, or by `comparator(left, right)` (a negative integer, 0 or a positive one). */
export function arraySort(column: ColumnOrName, comparator?: (l: Column, r: Column) => Column): Column {
  const args = [s.name(column)];
  if (comparator !== undefined) args.push(lambda(comparator, "arraySort"));
  return s.call("array_sort", args);
}

/** Spark's `stack`: separates the columns after the first into that many rows (the first is a count). */
export function stack(...cols: (ColumnOrName | number | bigint)[]): Column {
  return s.call("stack", cols.map((c) => s.nameOrInt(c)));
}

/** Spark's `ln` for one argument; with two, `log(base, column)`. A number is a DOUBLE literal; a string names a column. */
export function log(arg1: ColumnOrName | number, arg2?: ColumnOrName): Column {
  if (arg2 === undefined) return s.call("ln", [s.name(arg1 as ColumnOrName)]);
  return s.call("log", [s.nameOrDouble(arg1), s.name(arg2)]);
}

/** Spark's `unix_timestamp`: the current time in seconds, or `timestamp` parsed with `format`. */
export function unixTimestamp(timestamp?: ColumnOrName, format = "yyyy-MM-dd HH:mm:ss"): Column {
  if (timestamp === undefined) return s.call("unix_timestamp", []);
  return s.call("unix_timestamp", [s.name(timestamp), lit(format)]);
}
