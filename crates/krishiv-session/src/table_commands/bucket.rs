// SPDX-License-Identifier: Apache-2.0
//! The bucket spec of a `DataFrame` write.

/// `CLUSTERED BY (columns) SORTED BY (sort) INTO buckets BUCKETS` as `bucketBy`/`sortBy` give it.
pub(crate) fn bucket_spec(
    buckets: u64,
    columns: &[String],
    sort: &[String],
) -> krishiv_sql::ast::BucketSpec {
    let ident = |name: &String| krishiv_sql::ast::Ident {
        value: name.clone(),
        quoted: false,
        span: krishiv_sql::ast::Span::default(),
    };
    krishiv_sql::ast::BucketSpec {
        clustered_by: columns.iter().map(ident).collect(),
        sorted_by: sort
            .iter()
            .map(|c| krishiv_sql::ast::OrderedIdent {
                name: ident(c),
                asc: None,
                span: krishiv_sql::ast::Span::default(),
            })
            .collect(),
        buckets,
        span: krishiv_sql::ast::Span::default(),
    }
}
