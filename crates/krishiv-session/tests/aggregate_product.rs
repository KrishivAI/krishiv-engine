// SPDX-License-Identifier: Apache-2.0
//! The DataFrame `product` aggregate end to end. Spark has no SQL function of
//! that name: `F.product` reaches the engine as `__product` (the Spark Connect
//! translation renames it), so these tests call it by that name. The expected
//! values were recorded from Spark 4.2.0 (`aggregate/Product.scala`, v4.2.0).
#![forbid(unsafe_code)]

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::Session;

type R<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// The one DOUBLE column `p` of `query`'s result.
fn doubles(s: &Session, query: &str) -> Result<Vec<Option<f64>>, KrishivError> {
    let batches = block_on(async { s.sql(query).await?.collect().await })?;
    Ok(batches
        .iter()
        .flat_map(|b| {
            let c = b
                .column_by_name("p")
                .map(AsArray::as_primitive::<Float64Type>);
            (0..b.num_rows()).map(move |i| c.filter(|c| c.is_valid(i)).map(|c| c.value(i)))
        })
        .collect())
}

fn fails_with(s: &Session, query: &str, parts: &[&str]) -> R {
    let Err(e) = doubles(s, query) else {
        return Err(format!("{query} did not fail").into());
    };
    let text = e.to_string();
    for part in parts {
        assert!(text.contains(part), "{query}: {text}");
    }
    Ok(())
}

#[test]
fn product_of_groups_and_of_no_values() -> R {
    let s = Session::new()?;
    assert_eq!(
        doubles(
            &s,
            "select __product(x) as p from values (2), (3), (cast(null as int)), (-1) t(x)"
        )?,
        [Some(-6.0)]
    );
    assert_eq!(
        doubles(
            &s,
            "select __product(x) as p from values (1, 2), (1, 5), (2, null) t(k, x) \
             group by k order by k"
        )?,
        [Some(10.0), None]
    );
    assert_eq!(
        doubles(&s, "select __product(x) as p from values (1.5), (4.0) t(x)")?,
        [Some(6.0)]
    );
    assert_eq!(
        doubles(
            &s,
            "select __product(x) as p from values (1) t(x) where x > 1"
        )?,
        [None]
    );
    Ok(())
}

#[test]
fn product_over_a_row_frame() -> R {
    let s = Session::new()?;
    assert_eq!(
        doubles(
            &s,
            "select __product(x) over (order by x rows between 1 preceding and current row) \
             as p from values (2), (3), (4) t(x)"
        )?,
        [Some(2.0), Some(6.0), Some(12.0)]
    );
    Ok(())
}

#[test]
fn product_casts_strings_as_the_ansi_mode_says() -> R {
    let s = Session::new()?;
    let query = "select __product(x) as p from values ('2'), ('abc') t(x)";
    s.conf().set("spark.sql.ansi.enabled", "false")?;
    assert_eq!(doubles(&s, query)?, [Some(2.0)]);
    s.conf().set("spark.sql.ansi.enabled", "true")?;
    fails_with(&s, query, &["CAST_INVALID_INPUT"])
}

#[test]
fn product_refuses_types_that_do_not_cast_to_double() -> R {
    let s = Session::new()?;
    for value in ["true", "date '2026-01-01'", "interval '1' day"] {
        fails_with(
            &s,
            &format!("select __product(x) as p from values ({value}) t(x)"),
            &[
                "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
                "product(x)",
                "requires the \"DOUBLE\" type",
            ],
        )?;
    }
    Ok(())
}

/// SQL has no `product`, as in Spark.
#[test]
fn sql_has_no_product() -> R {
    let s = Session::new()?;
    fails_with(
        &s,
        "select product(x) as p from values (1) t(x)",
        &["UNRESOLVED_ROUTINE"],
    )
}
