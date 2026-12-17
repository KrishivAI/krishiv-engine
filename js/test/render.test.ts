// SPDX-License-Identifier: Apache-2.0
// The SQL text of names, literals and generated builders: the one place a JS builder could build a
// different call than PySpark's.
import { describe, expect, it } from "vitest";
import { KrishivError, col, lit } from "../src/index.js";
import * as generated from "../src/functions/generated.js";
import { double, int } from "../src/functions/support.js";

describe("column names", () => {
  it.each([
    ["a", "`a`"],
    ["a.b", "`a`.`b`"],
    ["`a.b`", "`a.b`"],
    ["`a``b`", "`a``b`"],
    ["t.`a.b`.c", "`t`.`a.b`.`c`"],
    ["*", "*"],
    ["t.*", "`t`.*"],
    ["`*`", "`*`"],
    ["order", "`order`"],
  ])("%s", (name, sql) => expect(col(name).sql).toBe(sql));

  it.each(["`a", "a`b", "`a`b", "a..b", ".a", "a."])("%s is refused", (name) => {
    let thrown: unknown;
    try {
      col(name);
    } catch (e) {
      thrown = e;
    }
    expect(thrown).toBeInstanceOf(KrishivError);
    expect((thrown as KrishivError).errorClass).toBe("INVALID_ATTRIBUTE_NAME_SYNTAX");
  });
});

describe("untyped literals", () => {
  it.each([
    [1, "1"],
    [-2147483648, "-2147483648"],
    [2147483647, "2147483647"],
    [2147483648, "2147483648L"],
    [1.5, "1.5D"],
    [1e-7, "1e-7D"],
    [-0, "-0.0D"],
    [NaN, "CAST('NaN' AS DOUBLE)"],
    [Infinity, "CAST('Infinity' AS DOUBLE)"],
    [-Infinity, "CAST('-Infinity' AS DOUBLE)"],
    [5n, "5L"],
    [true, "true"],
    [null, "NULL"],
  ])("%s", (value, sql) => expect(lit(value).sql).toBe(sql));

  it("refuses a bigint outside BIGINT", () => {
    expect(() => lit(2n ** 63n)).toThrow(RangeError);
  });

  it("renders bytes as BINARY", () => {
    expect(lit(Uint8Array.of(0, 171, 255)).sql).toBe("X'00ABFF'");
  });
});

describe("string literals read the same with escapedStringLiterals off and on", () => {
  it.each([
    ["plain", "'plain'"],
    ["", "''"],
    ["grüße", "'grüße'"],
    ["a'b", "CAST(X'612762' AS STRING)"],
    ["a\\b", "CAST(X'615C62' AS STRING)"],
    ["a\nb", "CAST(X'610A62' AS STRING)"],
  ])("%j", (value, sql) => expect(lit(value).sql).toBe(sql));
});

describe("a Date is an instant, rendered with its offset", () => {
  it.each([
    // Either side of the America/Los_Angeles change of 2026-03-08.
    ["2026-03-08T09:59:59.999Z", "TIMESTAMP '2026-03-08 09:59:59.999000+00:00'"],
    ["2026-03-08T10:00:00.000Z", "TIMESTAMP '2026-03-08 10:00:00.000000+00:00'"],
    // The same calendar day in Pacific/Kiritimati (+14) and Pacific/Pago_Pago (-11).
    ["2026-01-02T00:00:00+14:00", "TIMESTAMP '2026-01-01 10:00:00.000000+00:00'"],
    ["2026-01-02T00:00:00-11:00", "TIMESTAMP '2026-01-02 11:00:00.000000+00:00'"],
  ])("%s", (iso, sql) => expect(lit(new Date(iso)).sql).toBe(sql));
});

describe("declared kinds", () => {
  it.each([
    [int(3), "3"],
    [int(2147483648), "2147483648L"],
    [int(3n), "3"],
    [double(3), "3.0D"],
    [double(0.5), "0.5D"],
    [double(NaN), "CAST('NaN' AS DOUBLE)"],
  ])("%o", (column, sql) => expect(column.sql).toBe(sql));

  it.each([1.5, NaN, 2 ** 60])("an integer parameter refuses %s", (value) => {
    expect(() => int(value)).toThrow(TypeError);
  });
});

describe("generated builders", () => {
  it("takes a string as a column name where the parameter is ColumnOrName", () => {
    expect(generated.abs("x").sql).toBe("abs(`x`)");
  });

  it("calls the registry function, not the PySpark name", () => {
    expect(generated.upper(lit("a")).sql).toBe("upper('a')");
  });

  it("refuses a number where the parameter takes a column or a name", () => {
    expect(() => generated.abs(3 as unknown as string)).toThrow(TypeError);
  });

  it("leaves a trailing optional argument out", () => {
    expect(generated.lower(col("t.s")).sql).toBe("lower(`t`.`s`)");
    expect(generated.coalesce("a", "b").sql).toBe("coalesce(`a`, `b`)");
  });
});
