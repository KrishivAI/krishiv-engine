// SPDX-License-Identifier: Apache-2.0
//! The batch side of the oracle: `Q(Σ inputs)` through the session's batch executor, with `Σ inputs` given
//! as an inline `VALUES` table (each row repeated by its weight).

use krishiv_testkit::query_oracle::{QueryRunner, SessionRunner};

use crate::changes::Bag;

/// A column of the input table: its name and SQL type.
#[derive(Clone, Copy)]
pub(crate) struct Col {
    pub(crate) name: &'static str,
    pub(crate) ty: Ty,
}

/// The SQL types the generator produces.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Ty {
    Int,
    BigInt,
    Decimal(u8, i8),
    /// DOUBLE; the row value is the `f64`'s bits (`f64::to_bits`), so a NaN payload and `-0.0` survive.
    Double,
}

impl Ty {
    fn sql(self) -> String {
        match self {
            Self::Int => "INT".into(),
            Self::BigInt => "BIGINT".into(),
            Self::Decimal(p, s) => format!("DECIMAL({p},{s})"),
            Self::Double => "DOUBLE".into(),
        }
    }

    /// `v` as a SQL literal of this type.
    pub(crate) fn literal(self, v: Option<i128>) -> String {
        match v {
            None => format!("CAST(NULL AS {})", self.sql()),
            Some(v) => match self {
                Self::Int | Self::BigInt => format!("CAST({v} AS {})", self.sql()),
                Self::Decimal(_, s) => format!("CAST('{}' AS {})", decimal(v, s), self.sql()),
                // Every NaN is `'NaN'`: SQL has no NaN payload, which is the point (the batch side sees the
                // canonical NaN, the incremental side the payload).
                Self::Double => format!("CAST('{}' AS DOUBLE)", double_text(double(v))),
            },
        }
    }
}

/// The `f64` whose bits are `v`.
pub(crate) fn double(v: i128) -> f64 {
    f64::from_bits(u64::try_from(v).expect("f64 bits"))
}

/// `x` as the session prints a DOUBLE (and as a DOUBLE string literal reads back): `NaN`, `Infinity`,
/// `-0.0`, `1.5`. Only for the small magnitudes the generators use (no exponent form).
pub(crate) fn double_text(x: f64) -> String {
    if x.is_nan() {
        "NaN".into()
    } else if x.is_infinite() {
        if x > 0.0 { "Infinity" } else { "-Infinity" }.into()
    } else {
        format!("{x:?}")
    }
}

/// `x` as a generated row value (its bits).
pub(crate) fn double_value(x: f64) -> i128 {
    i128::from(x.to_bits())
}

/// The unscaled `v` at scale `s` as plain text: `-1234`, 2 → `-12.34`.
pub(crate) fn decimal(v: i128, s: i8) -> String {
    let s = usize::try_from(s).unwrap_or(0);
    let digits = v.unsigned_abs().to_string();
    let sign = if v < 0 { "-" } else { "" };
    if s == 0 {
        return format!("{sign}{digits}");
    }
    let padded = format!("{digits:0>width$}", width = s + 1);
    let (int, frac) = padded.split_at(padded.len() - s);
    format!("{sign}{int}.{frac}")
}

/// The batch executor over one session.
pub(crate) struct Batch(SessionRunner);

impl Batch {
    pub(crate) fn new() -> Self {
        Self(SessionRunner::empty().expect("a session"))
    }

    /// `select` (which reads table `t`) over `bag`, rows sorted; an error is its class.
    pub(crate) fn run(
        &mut self,
        cols: &[Col],
        bag: &Bag,
        select: &str,
    ) -> Result<Vec<Vec<String>>, String> {
        self.run_tables(
            &[Table {
                name: "t",
                cols,
                bag,
            }],
            select,
        )
    }

    /// `select` over `tables` (each an inline `VALUES` CTE of its bag), rows sorted; an error is its class.
    pub(crate) fn run_tables(
        &mut self,
        tables: &[Table<'_>],
        select: &str,
    ) -> Result<Vec<Vec<String>>, String> {
        let ctes: Vec<String> = tables.iter().map(cte).collect();
        let sql = format!("WITH {} {select}", ctes.join(", "));
        let mut out = self
            .0
            .run(&sql)
            .map_err(|e| e.split_whitespace().next().unwrap_or_default().to_owned())?;
        out.sort();
        Ok(out)
    }
}

/// One input table of a batch query: its name, columns and rows.
pub(crate) struct Table<'a> {
    pub(crate) name: &'static str,
    pub(crate) cols: &'a [Col],
    pub(crate) bag: &'a Bag,
}

/// `name AS (SELECT * FROM VALUES ...)`, each row repeated by its weight; an empty bag is one NULL row
/// filtered out, so the CTE keeps its column types.
fn cte(table: &Table<'_>) -> String {
    let names: Vec<_> = table.cols.iter().map(|c| c.name).collect();
    let mut rows = Vec::new();
    for (row, &w) in table.bag {
        let lit = table
            .cols
            .iter()
            .zip(row)
            .map(|(c, v)| c.ty.literal(*v))
            .collect::<Vec<_>>()
            .join(", ");
        for _ in 0..w {
            rows.push(format!("({lit})"));
        }
    }
    let (values, filter) = if rows.is_empty() {
        let nulls = table
            .cols
            .iter()
            .map(|c| c.ty.literal(None))
            .collect::<Vec<_>>()
            .join(", ");
        (format!("({nulls})"), " WHERE false")
    } else {
        (rows.join(", "), "")
    };
    format!(
        "{} AS (SELECT * FROM VALUES {values} AS v({}){filter})",
        table.name,
        names.join(", ")
    )
}
