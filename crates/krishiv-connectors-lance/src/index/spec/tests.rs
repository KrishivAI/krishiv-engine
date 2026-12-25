// SPDX-License-Identifier: Apache-2.0
//! `CREATE INDEX` statements against a schema, without a table.

use std::sync::Arc;

use arrow_schema_59::{Field as LanceArrow, Fields, Schema as LanceArrowSchema};
use krishiv_common::error::ErrorClass;

use super::*;

fn vector(numbers: DataType, length: i32) -> DataType {
    DataType::FixedSizeList(Arc::new(LanceArrow::new("item", numbers, true)), length)
}

fn schema() -> Schema {
    let field = |name: &str, ty: DataType| LanceArrow::new(name, ty, true);
    let inner = Fields::from(vec![
        field("x", DataType::Int32),
        field("t", DataType::Utf8),
    ]);
    let entry = DataType::Struct(Fields::from(vec![field("a", DataType::Int32)]));
    let json = field("json", DataType::Utf8).with_metadata(
        [("ARROW:extension:name".to_owned(), "arrow.json".to_owned())]
            .into_iter()
            .collect(),
    );
    let mut schema = Schema::try_from(&LanceArrowSchema::new(vec![
        field("id", DataType::Int64),
        field("txt", DataType::Utf8),
        field("bin", DataType::Binary),
        field("s", DataType::Struct(inner)),
        field("arr", DataType::List(Arc::new(field("item", entry)))),
        field("v", vector(DataType::Float32, 32)),
        field("v24", vector(DataType::Float64, 24)),
        field("v6", vector(DataType::Float32, 6)),
        field("ints", vector(DataType::Int32, 32)),
        json,
    ]))
    .unwrap();
    schema.set_field_id(None);
    schema
}

fn request(method: &str, column: &str, options: &[(&str, &str)]) -> IndexRequest {
    IndexRequest {
        table: "`t`".to_owned(),
        name: "i".to_owned(),
        method: method.to_owned(),
        columns: vec![column.split('.').map(str::to_owned).collect()],
        options: options
            .iter()
            .map(|&(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
        case_sensitive: false,
    }
}

fn parse(method: &str, column: &str, options: &[(&str, &str)]) -> IndexSpec {
    IndexSpec::parse(&request(method, column, options), &schema()).unwrap()
}

fn refusal_of(request: &IndexRequest) -> (ErrorClass, String) {
    let error = IndexSpec::parse(request, &schema()).unwrap_err();
    (error.error_class(), error.to_string())
}

#[track_caller]
fn refused_with(method: &str, column: &str, options: &[(&str, &str)], text: &str) {
    let (_, message) = refusal_of(&request(method, column, options));
    assert!(message.contains(text), "{message}");
}

#[test]
fn scalar_methods_take_ordered_columns_and_their_size() {
    assert_eq!(
        parse("btree", "id", &[]),
        IndexSpec::BTree { zone_size: 4096 }
    );
    assert_eq!(
        parse("BTREE", "S.X", &[("ZONE_SIZE", "10")]),
        IndexSpec::BTree { zone_size: 10 }
    );
    assert_eq!(
        parse("zonemap", "txt", &[]),
        IndexSpec::ZoneMap {
            rows_per_zone: 8192
        }
    );
    for column in ["bin", "s", "v", "json", "arr"] {
        refused_with("btree", column, &[], "its type has no order");
    }
    refused_with("btree", "id", &[("zone_size", "0")], "zone_size");
    refused_with("btree", "id", &[("rows_per_zone", "5")], "no such option");
}

#[test]
fn full_text_defaults_are_lances() {
    let IndexSpec::FullText(spec) = parse("fts", "txt", &[]) else {
        panic!("not a full-text index");
    };
    assert_eq!(
        spec,
        FullTextSpec {
            tokenizer: Tokenizer::Simple,
            language: "English",
            with_position: false,
            max_token_length: 40,
            lower_case: true,
            stem: true,
            remove_stop_words: true,
            ascii_folding: true,
            block_size: 128,
        }
    );
}

#[test]
fn full_text_options_are_checked() {
    let ngram = [
        ("base_tokenizer", "ngram"),
        ("min_ngram_length", "4"),
        ("prefix_only", "true"),
        ("language", "german"),
    ];
    let IndexSpec::FullText(spec) = parse("fts", "txt", &ngram) else {
        panic!("not a full-text index");
    };
    let tokenizer = Tokenizer::Ngram {
        min: 4,
        max: 4,
        prefix_only: true,
    };
    assert_eq!((spec.tokenizer, spec.language), (tokenizer, "German"));

    for (options, text) in [
        (&[("base_tokenizer", "jieba")][..], "expected simple"),
        (&[("language", "Klingon")], "expected one of Arabic"),
        (&[("block_size", "64")], "expected 128 or 256"),
        (&[("stem", "maybe")], "stem"),
        // Only the ngram tokenizer has it.
        (&[("min_ngram_length", "2")], "no such option"),
        (
            &[
                ("base_tokenizer", "ngram"),
                ("min_ngram_length", "5"),
                ("max_ngram_length", "4"),
            ],
            "at least min_ngram_length",
        ),
        (
            &[("base_tokenizer", "ngram"), ("with_position", "true")],
            "no positions",
        ),
    ] {
        refused_with("fts", "txt", options, text);
    }
    for column in ["id", "s.t", "json"] {
        refused_with("fts", column, &[], "top-level string column");
    }
}

#[test]
fn vector_methods_name_the_graph_and_the_codes() {
    let of = |method: &str| match parse(method, "v", &[]) {
        IndexSpec::Vector(spec) => (spec.graph.is_some(), spec.codes),
        other => panic!("{other:?}"),
    };
    let product = Codes::Product {
        sub_vectors: 2,
        bits: 8,
    };
    assert_eq!(of("ivf_flat"), (false, Codes::Flat));
    assert_eq!(of("ivf_sq"), (false, Codes::Scalar));
    assert_eq!(of("ivf_pq"), (false, product));
    assert_eq!(of("ivf_rq"), (false, Codes::Rabit { bits: 5 }));
    assert_eq!(of("ivf_hnsw_flat"), (true, Codes::Flat));
    assert_eq!(of("ivf_hnsw_sq"), (true, Codes::Scalar));
    assert_eq!(of("IVF_HNSW_PQ"), (true, product));
    for method in ["ivf", "ivf_hnsw_rq", "hnsw", "nosuch"] {
        refused_with(method, "v", &[], &format!("USING {method}"));
    }
}

#[test]
fn vector_defaults_are_lances() {
    let expected = VectorSpec {
        dimension: 32,
        distance: Distance::L2,
        num_partitions: None,
        target_partition_size: None,
        max_iters: 50,
        sample_rate: 256,
        graph: Some(Graph {
            max_level: 7,
            m: 20,
            ef_construction: 150,
        }),
        codes: Codes::Flat,
    };
    assert_eq!(
        parse("ivf_hnsw_flat", "v", &[]),
        IndexSpec::Vector(expected)
    );
}

#[test]
fn vector_options_are_checked() {
    let sub_vectors =
        |column: &str, options: &[(&str, &str)]| match parse("ivf_pq", column, options) {
            IndexSpec::Vector(VectorSpec {
                codes: Codes::Product { sub_vectors, bits },
                ..
            }) => (sub_vectors, bits),
            other => panic!("{other:?}"),
        };
    // 24 is no multiple of 16, so a part has 8 numbers.
    assert_eq!(sub_vectors("v24", &[]), (3, 8));
    let options = [("num_sub_vectors", "3"), ("num_bits", "4")];
    assert_eq!(sub_vectors("v6", &options), (3, 4));

    for (method, column, options, text) in [
        ("ivf_pq", "v6", &[][..], "divisor of the vector's length, 6"),
        ("ivf_pq", "v", &[("num_sub_vectors", "5")], "divisor"),
        ("ivf_pq", "v", &[("num_bits", "5")], "expected 4 or 8"),
        ("ivf_rq", "v", &[("num_bits", "10")], "expected 1 to 9"),
        ("ivf_flat", "v", &[("num_bits", "8")], "no such option"),
        ("ivf_flat", "v", &[("m", "8")], "no such option"),
        ("ivf_flat", "v", &[("distance_type", "l1")], "expected l2"),
        (
            "ivf_flat",
            "v",
            &[("num_partitions", "-1")],
            "num_partitions",
        ),
        (
            "ivf_flat",
            "v",
            &[("num_partitions", "2"), ("target_partition_size", "9")],
            "already sets the partitions",
        ),
        ("ivf_flat", "ints", &[], "array of float or double"),
        ("ivf_flat", "id", &[], "array of float or double"),
    ] {
        refused_with(method, column, options, text);
    }
}

#[test]
fn errors_have_their_class() {
    let class = |method: &str, column: &str, options: &[(&str, &str)]| {
        refusal_of(&request(method, column, options)).0
    };
    let unsupported = ErrorClass::UnsupportedFeatureTableOperation;
    assert_eq!(class("nosuch", "id", &[]), unsupported);
    assert_eq!(class("ivf_flat", "arr.element.a", &[]), unsupported);
    assert_eq!(
        class("ivf_flat", "v", &[("num_partitions", "x")]),
        ErrorClass::KrishivInvalidFormatOptionValue
    );
    refused_with("ivf_flat", "nope", &[], "UNRESOLVED_COLUMN");
}

#[test]
fn names_and_column_lists_are_checked() {
    let mut two = request("ivf_flat", "v", &[]);
    two.columns.push(vec!["v24".to_owned()]);
    assert!(refusal_of(&two).1.contains("over more than one column"));
    let mut own = request("ivf_flat", "v", &[]);
    own.name = "__lance_frag_reuse".to_owned();
    assert!(refusal_of(&own).1.contains("starts with __lance"));
}
