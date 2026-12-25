// SPDX-License-Identifier: Apache-2.0
//! What a `CREATE AI INDEX` asks for: its options checked, and everything the engine does not
//! build refused by name.

use krishiv_common::error::{KrishivAiIndexUnsupportedOption, KrishivError};
use krishiv_sql::ast::{AiIndexColumns, ExprKind, Literal, TableOption};

/// How an index is built and searched.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    /// The build decides by the number of vectors.
    Auto,
    /// No lists: every search is exact.
    None,
    /// Inverted lists over k-means centroids, whole vectors.
    IvfFlat,
    /// The same lists with a short code per vector (product quantization): a search reads the
    /// codes, then the best rows' whole vectors from the table.
    IvfPq,
}

impl Kind {
    const ALL: [Self; 4] = [Self::Auto, Self::None, Self::IvfFlat, Self::IvfPq];

    /// Its name in SQL and in the manifest.
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::None => "none",
            Self::IvfFlat => "ivf_flat",
            Self::IvfPq => "ivf_pq",
        }
    }

    pub(super) fn of(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|k| k.name().eq_ignore_ascii_case(name))
    }
}

/// What makes two vectors close.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Metric {
    /// The cosine of their angle, higher first.
    Cosine,
    /// Their euclidean distance, lower first.
    L2,
    /// Their inner product, higher first.
    InnerProduct,
}

impl Metric {
    const ALL: [Self; 3] = [Self::Cosine, Self::L2, Self::InnerProduct];

    /// Its name in SQL and in the manifest.
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::L2 => "l2",
            Self::InnerProduct => "inner_product",
        }
    }

    pub(super) fn of(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|m| m.name().eq_ignore_ascii_case(name))
    }
}

/// A checked `CREATE AI INDEX`, and what a later `REFRESH` builds again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct IndexSpec {
    pub(super) name: String,
    pub(super) column: String,
    /// The columns the statement calls unique; checked at every build, empty when not given.
    pub(super) key: Vec<String>,
    pub(super) kind: Kind,
    pub(super) metric: Metric,
}

impl IndexSpec {
    /// The index `name` of `table` a statement describes.
    ///
    /// # Errors
    /// `KRISHIV_AI_INDEX.UNSUPPORTED_OPTION` for a form, an option or a value this version does
    /// not build, and for an option given twice.
    pub(super) fn of(
        name: &str,
        table: &str,
        columns: &AiIndexColumns,
        key: &[String],
        model: Option<&str>,
        options: &[TableOption],
    ) -> Result<Self, KrishivError> {
        let refuse = |option: &str, hint: &str| -> KrishivError {
            KrishivAiIndexUnsupportedOption {
                index: name.to_owned(),
                table: table.to_owned(),
                option: option.to_owned(),
                hint: hint.to_owned(),
            }
            .into()
        };
        let column = match columns {
            AiIndexColumns::Auto => {
                return Err(refuse("AUTO COLUMNS", "Name one ARRAY<FLOAT> column."));
            }
            AiIndexColumns::Named(named) => match named.as_slice() {
                [one] => one.clone(),
                _ => return Err(refuse("several columns", "Name one ARRAY<FLOAT> column.")),
            },
        };
        if model.is_some() {
            return Err(refuse(
                "USING MODEL",
                "Index a column that already holds the vectors.",
            ));
        }
        let (mut kind, mut metric) = (Kind::Auto, Metric::Cosine);
        let mut seen: Vec<String> = Vec::new();
        for o in options {
            let parts: Vec<&str> = o.key.parts.iter().map(|p| p.value.as_str()).collect();
            let option = parts.join(".").to_ascii_lowercase();
            if seen.contains(&option) {
                return Err(refuse(&option, "Give the option once."));
            }
            let value = match o.value.as_ref().map(|e| &e.kind) {
                Some(ExprKind::Literal(Literal::String(s))) => s.as_str(),
                _ => return Err(refuse(&option, "Give its value as a string literal.")),
            };
            match option.as_str() {
                "index_type" => {
                    kind = Kind::of(value).ok_or_else(|| {
                        refuse(
                            &format!("index_type '{value}'"),
                            "Use 'auto', 'none', 'ivf_flat' or 'ivf_pq'.",
                        )
                    })?;
                }
                "metric" => {
                    metric = Metric::of(value).ok_or_else(|| {
                        refuse(
                            &format!("metric '{value}'"),
                            "Use 'cosine', 'l2' or 'inner_product'.",
                        )
                    })?;
                }
                "refresh" if value.eq_ignore_ascii_case("manual") => {}
                "refresh" => {
                    return Err(refuse(
                        &format!("refresh '{value}'"),
                        "Use 'manual' and run REFRESH AI INDEX.",
                    ));
                }
                other => {
                    return Err(refuse(
                        other,
                        "The options are index_type, metric and refresh.",
                    ));
                }
            }
            seen.push(option);
        }
        for (i, k) in key.iter().enumerate() {
            if key.iter().take(i).any(|p| p.eq_ignore_ascii_case(k)) {
                return Err(refuse(
                    &format!("KEY with {k} twice"),
                    "Name each key column once.",
                ));
            }
        }
        Ok(Self {
            name: name.to_owned(),
            column,
            key: key.to_vec(),
            kind,
            metric,
        })
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_sql::ast::{AiIndexCommand, Statement};

    use super::*;

    fn spec(sql: &str) -> Result<IndexSpec, KrishivError> {
        let Statement::AiIndex(a) =
            krishiv_sql::parse_statement(sql, &krishiv_sql::ParserOptions::default()).unwrap()
        else {
            panic!("{sql}");
        };
        let AiIndexCommand::Create {
            name,
            columns,
            key,
            model,
            options,
            ..
        } = a.command
        else {
            panic!("{sql}");
        };
        IndexSpec::of(&name, "t", &columns, &key, model.as_deref(), &options)
    }

    #[test]
    fn defaults_and_every_value_are_read_whatever_their_case() {
        let s = spec("CREATE AI INDEX i ON t (v)").unwrap();
        assert_eq!((s.kind, s.metric), (Kind::Auto, Metric::Cosine));
        assert!(s.key.is_empty());
        for k in Kind::ALL {
            for m in Metric::ALL {
                let s = spec(&format!(
                    "CREATE AI INDEX i ON t (v) KEY (a, b) OPTIONS (INDEX_TYPE '{}', metric '{}', refresh 'MANUAL')",
                    k.name().to_uppercase(),
                    m.name().to_uppercase(),
                ))
                .unwrap();
                assert_eq!((s.kind, s.metric), (k, m));
                assert_eq!(s.key, ["a", "b"]);
            }
        }
    }

    #[test]
    fn what_version_1_does_not_build_is_refused_by_name() {
        for (sql, named) in [
            ("CREATE AI INDEX i ON t AUTO COLUMNS", "AUTO COLUMNS"),
            ("CREATE AI INDEX i ON t (a, b)", "several columns"),
            ("CREATE AI INDEX i ON t (v) USING MODEL 'm'", "USING MODEL"),
            (
                "CREATE AI INDEX i ON t (v) OPTIONS (index_type 'hnsw')",
                "hnsw",
            ),
            (
                "CREATE AI INDEX i ON t (v) OPTIONS (refresh 'on_commit')",
                "on_commit",
            ),
            (
                "CREATE AI INDEX i ON t (v) OPTIONS (keyword 'bm25')",
                "keyword",
            ),
            (
                "CREATE AI INDEX i ON t (v) OPTIONS (metric 'dot')",
                "metric 'dot'",
            ),
            ("CREATE AI INDEX i ON t (v) OPTIONS (metric 1)", "metric"),
            (
                "CREATE AI INDEX i ON t (v) OPTIONS (metric 'l2', METRIC 'l2')",
                "metric",
            ),
            ("CREATE AI INDEX i ON t (v) KEY (a, A)", "KEY with A twice"),
        ] {
            let e = spec(sql).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivAiIndexUnsupportedOption,
                "{sql}"
            );
            assert!(e.to_string().contains(named), "{sql}: {e}");
        }
    }
}
