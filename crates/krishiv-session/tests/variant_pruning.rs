// SPDX-License-Identifier: Apache-2.0
//! VS1b: row-group pruning on requested variant fields changes neither rows
//! nor errors (design 0.4-VS1 section 5). Each random layout is written
//! shredded and unshredded; every query must agree on both.

use std::path::Path;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

fn session() -> Session {
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.session.timeZone = UTC")).unwrap();
    s
}

/// A linear congruential generator, so a failing layout can be replayed.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 33) % n
    }
}

/// The JSON of row `i` of a file whose two fields follow `a` and `s`.
fn json(i: u64, base: u64, a: u64, s: u64) -> String {
    let a = match (a, i % 4) {
        (0, _) | (3, 0 | 1) => format!("\"a\":{}", base + i),
        (1, _) | (3, 2) => "\"a\":\"x\"".to_owned(),
        _ => "\"b\":1".to_owned(),
    };
    let s = match (s, i % 3) {
        (0, _) => format!(",\"s\":\"{}\"", base + i),
        (1, 0) => ",\"s\":\"nan?\"".to_owned(),
        (2, _) => String::new(),
        _ => format!(",\"s\":\"{i}\""),
    };
    format!("{{{a}{s}}}")
}

/// Writes one file per entry of `files` under `dir`.
fn write_files(s: &Session, dir: &Path, files: &[(u64, u64, u64)], shred: bool) {
    block_on(s.sql(&format!(
        "SET spark.sql.variant.writeShredding.enabled = {shred}"
    )))
    .unwrap();
    std::fs::create_dir_all(dir).unwrap();
    for (f, &(base, a, field)) in files.iter().enumerate() {
        let rows: Vec<String> = (0..8)
            .map(|i| format!("({}, '{}')", f as u64 * 8 + i, json(i, base, a, field)))
            .collect();
        let sql = format!(
            "SELECT id, parse_json(j) AS v FROM VALUES {} AS t(id, j)",
            rows.join(", ")
        );
        let out = dir.with_extension(format!("part{f}"));
        block_on(async {
            s.sql(&sql)
                .await?
                .write()
                .format("parquet")
                .save(out.to_str().unwrap())
                .await
        })
        .unwrap();
        for entry in std::fs::read_dir(&out).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "parquet") {
                std::fs::rename(&path, dir.join(format!("{f:02}.parquet"))).unwrap();
            }
        }
    }
}

/// The rows of `sql`, or the error class it raises.
fn run(s: &Session, sql: &str) -> Result<Vec<Option<String>>, String> {
    let out = block_on(async { s.sql(sql).await?.collect().await }).map_err(|e| {
        let text = e.to_string();
        text.split(']').next().unwrap_or_default().to_owned()
    })?;
    let mut rows: Vec<Option<String>> = out
        .iter()
        .flat_map(|b| {
            let a = b.column(0).as_string_view();
            (0..b.num_rows())
                .map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned()))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    Ok(rows)
}

fn queries(dir: &Path, k: u64) -> Vec<String> {
    let t = format!("parquet.`{}`", dir.display());
    let mut out = Vec::new();
    let predicates = [
        format!("variant_get(v, '$.a', 'bigint') > {k}"),
        format!("variant_get(v, '$.a', 'bigint') = {k}"),
        format!("try_variant_get(v, '$.a', 'bigint') < {k}"),
        format!("try_variant_get(v, '$.a', 'int') >= {k}"),
        format!("try_variant_get(v, '$.a', 'double') <= {k}"),
        format!("try_variant_get(v, '$.a', 'bigint') IN ({k}, {})", k + 100),
        "try_variant_get(v, '$.a', 'bigint') IS NULL".to_owned(),
        "variant_get(v, '$.a', 'string') IS NOT NULL".to_owned(),
        format!("try_variant_get(v, '$.s', 'string') = '{k}'"),
    ];
    for p in &predicates {
        // A second, strict field that fails in some files: pruning on the
        // first must not hide or add its error.
        for strict in ["'-'", "cast(variant_get(v, '$.s', 'int') AS string)"] {
            out.push(format!(
                "SELECT concat(cast(id AS string), ':', coalesce({strict}, 'null')) \
                 FROM {t} WHERE {p}"
            ));
        }
        // A runtime filter from the join's build side.
        out.push(format!(
            "SELECT cast(l.id AS string) FROM {t} l JOIN (VALUES ({k}), ({})) r(k) \
             ON try_variant_get(l.v, '$.a', 'bigint') = r.k WHERE {p}",
            k + 100
        ));
    }
    out
}

#[test]
fn pruned_scans_give_the_rows_and_errors_of_unpruned_ones() {
    let s = session();
    block_on(s.sql("SET spark.sql.variant.inferShreddingSchema = false")).unwrap();
    let root = tempfile::tempdir().unwrap();
    let mut rng = Lcg(42);
    let (mut rows, mut errors) = (0, 0);
    for layout in 0..20 {
        // Random leaf type, against the request types of the predicates.
        let leaf = ["bigint", "int", "double", "string"][layout % 4];
        block_on(s.sql(&format!(
            "SET spark.sql.variant.forceShreddingSchemaForTest = a {leaf}, s string"
        )))
        .unwrap();
        let files: Vec<(u64, u64, u64)> = (0..2 + rng.next(4))
            .map(|_| (rng.next(5) * 100, rng.next(4), rng.next(3)))
            .collect();
        let shredded = root.path().join(format!("s{layout}"));
        let plain = root.path().join(format!("u{layout}"));
        write_files(&s, &shredded, &files, true);
        write_files(&s, &plain, &files, false);
        let k = rng.next(5) * 100 + rng.next(8);
        for (a, b) in queries(&shredded, k).iter().zip(queries(&plain, k)) {
            let got = run(&s, a);
            match &got {
                Ok(r) => rows += r.len(),
                Err(_) => errors += 1,
            }
            assert_eq!(got, run(&s, &b), "leaf {leaf}, layout {files:?}: {a}");
        }
    }
    // Both outcomes are exercised.
    assert!(rows > 0 && errors > 0, "rows {rows}, errors {errors}");
    eprintln!("rows {rows}, errors {errors}");
}

#[test]
fn a_predicate_on_a_shredded_field_prunes_row_groups() {
    let s = session();
    block_on(s.sql("SET spark.sql.variant.inferShreddingSchema = false")).unwrap();
    let root = tempfile::tempdir().unwrap();
    // A leaf narrower than the requested type prunes like a leaf of that type.
    for leaf in ["bigint", "int"] {
        block_on(s.sql(&format!(
            "SET spark.sql.variant.forceShreddingSchemaForTest = a {leaf}"
        )))
        .unwrap();
        // Three files of integers; the fourth holds residual strings.
        let dir = root.path().join(leaf);
        write_files(
            &s,
            &dir,
            &[(0, 0, 2), (100, 0, 2), (200, 0, 2), (300, 1, 2)],
            true,
        );
        let plan = run(
            &s,
            &format!(
                "EXPLAIN ANALYZE SELECT id FROM parquet.`{}` \
                 WHERE try_variant_get(v, '$.a', 'bigint') > 150",
                dir.display()
            ),
        )
        .unwrap()
        .into_iter()
        .flatten()
        .collect::<String>();
        // Only the file above 150 and the residual file are decoded.
        assert!(plan.contains("Filter p0: in 16 rows"), "{leaf}: {plan}");
    }
}
