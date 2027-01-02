// SPDX-License-Identifier: Apache-2.0
//! Tests of `files.rs` (split out to keep it under 2,000 lines).
use super::*;

#[test]
fn an_overlapped_data_column_keeps_its_place_as_the_partition_column() {
    use arrow_schema::{DataType as A, Field, Schema};
    let files: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("a", A::Utf8View, true),
        Field::new("K", A::Utf8View, true),
        Field::new("v", A::Utf8View, true),
    ]));
    let parts: Vec<FieldRef> = vec![
        Arc::new(Field::new("k", A::Int32, true)),
        Arc::new(Field::new("j", A::Int32, true)),
    ];
    let names = |s: &SchemaRef| {
        s.fields()
            .iter()
            .map(|f| format!("{}:{}", f.name(), f.data_type()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        names(&with_partition_columns(&files, &parts, false)),
        ["a:Utf8View", "k:Int32", "v:Utf8View", "j:Int32"]
    );
    assert_eq!(
        names(&with_partition_columns(&files, &parts, true)),
        [
            "a:Utf8View",
            "K:Utf8View",
            "v:Utf8View",
            "k:Int32",
            "j:Int32"
        ]
    );
}

fn locate(path: &str) -> Result<LocatedPath> {
    LocalPaths::new(StoreId::new("file"), "/work/dir").locate(path)
}

#[test]
fn local_paths_are_qualified_like_hadoop() {
    for (input, path, display) in [
        ("/a/b.parquet", "a/b.parquet", "file:/a/b.parquet"),
        ("nope", "work/dir/nope", "file:/work/dir/nope"),
        ("../x/./y/", "work/x/y", "file:/work/x/y"),
        ("file:/a/b", "a/b", "file:/a/b"),
        ("file:///a/b", "a/b", "file:/a/b"),
        ("file://localhost/a", "a", "file:/a"),
        ("/", "", "file:/"),
    ] {
        let at = locate(input).unwrap();
        assert_eq!(at.path.as_ref(), path, "{input}");
        assert_eq!(at.display, display, "{input}");
        assert_eq!(at.store, StoreId::new("file"));
        assert_eq!(locate(&at.display).unwrap(), at, "{input}");
    }
    for input in ["s3a://bucket/k", "ftp://x/y", "file://other/a"] {
        let e = locate(input).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{input}"
        );
    }
    // A colon later in a name is no scheme.
    assert_eq!(locate("/a:b").unwrap().display, "file:/a:b");
    assert_eq!(locate("1a:b").unwrap().display, "file:/work/dir/1a:b");
}

fn object_paths() -> ObjectPaths {
    use krishiv_common::config::Config;
    use krishiv_io::{IoConfig, IoScheduler, StoreRegistry};

    let config = Config::new();
    ObjectPaths::new(
        StoreId::new("file"),
        "/work/dir",
        IoScheduler::new(IoConfig::from_config(&config)),
        Arc::new(StoreRegistry::new(Arc::new(config))),
    )
}

/// Qualifying never builds a store: cloud paths print their canonical
/// form whatever the build, local paths print as `LocalPaths` does, and
/// local locating is the same through the options form.
#[test]
fn object_paths_qualify_without_building_stores() {
    let paths = object_paths();
    for (input, display) in [
        ("s3a://bucket/k", "s3a://bucket/k"),
        ("gs://bucket/k", "gs://bucket/k"),
        ("/a/b.parquet", "file:/a/b.parquet"),
        ("rel", "file:/work/dir/rel"),
        ("file:/a/b", "file:/a/b"),
    ] {
        assert_eq!(paths.qualified_display(input).unwrap(), display, "{input}");
    }
    assert_eq!(
        paths
            .qualified_display("ftp://x/y")
            .unwrap_err()
            .error_class()
            .name(),
        "KRISHIV_UNSUPPORTED_FEATURE"
    );
    let options = BTreeMap::new();
    assert_eq!(
        paths.locate_with_options("/a/b", &options).unwrap(),
        paths.locate("/a/b").unwrap()
    );
}

/// Without the cloud store builders a cloud path locates to the unsupported error rather than a
/// store, with or without per-read options. Another crate in the build (`krishiv-catalogs`) can
/// turn the builders on without this crate's `cloud` feature; then the path locates to its bucket.
#[cfg(not(feature = "cloud"))]
#[test]
fn cloud_paths_need_the_cloud_feature_to_locate() {
    let paths = object_paths();
    let options = BTreeMap::new();
    let located = [
        paths.locate("s3://bucket/k"),
        paths.locate_with_options("s3://bucket/k", &options),
    ];
    for result in located {
        if krishiv_io::CLOUD_BUILDERS {
            assert_eq!(result.unwrap().display, "s3://bucket/k");
        } else {
            assert_eq!(
                result.unwrap_err().error_class().name(),
                "KRISHIV_UNSUPPORTED_FEATURE"
            );
        }
    }
}

#[cfg(feature = "cloud")]
#[test]
fn cloud_urls_locate_in_their_bucket_stores() {
    use krishiv_common::config::Config;
    use krishiv_io::{IoConfig, IoScheduler, StoreRegistry};

    let (config, _) = Config::from_pairs([
        ("fs.s3a.endpoint", "http://127.0.0.1:9000"),
        ("fs.azure.account.name", "acct"),
        (
            "fs.azure.account.key.acct",
            "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
        ),
    ])
    .unwrap();
    let sched = IoScheduler::new(IoConfig::from_config(&config));
    let paths = ObjectPaths::new(
        StoreId::new("file"),
        "/work/dir",
        sched,
        Arc::new(StoreRegistry::new(Arc::new(config))),
    );
    for (input, store, path, display) in [
        ("s3a://bucket/k", "s3://bucket", "k", "s3a://bucket/k"),
        ("s3://bucket/", "s3://bucket", "", "s3://bucket"),
        ("gs://bucket/k", "gs://bucket", "k", "gs://bucket/k"),
        (
            "abfss://cont@acct.dfs.core.windows.net/k",
            "abfss://cont@acct.dfs.core.windows.net",
            "k",
            "abfss://cont@acct.dfs.core.windows.net/k",
        ),
        ("az://cont/k", "abfss://cont", "k", "az://cont/k"),
        ("/a/b.parquet", "file", "a/b.parquet", "file:/a/b.parquet"),
    ] {
        let at = paths.locate(input).unwrap();
        // A store built from `fs.*` settings is registered as
        // `<store>#cfg:<hash>`; its display is the location.
        assert_eq!(
            at.store.to_string(),
            StoreId::new(store).to_string(),
            "{input}"
        );
        if store == "file" {
            assert_eq!(at.store, StoreId::new(store), "{input}");
        } else {
            assert!(
                at.store.key().contains("#cfg:"),
                "{input}: {}",
                at.store.key()
            );
        }
        assert_eq!(at.path.as_ref(), path, "{input}");
        assert_eq!(at.display, display, "{input}");
        assert_eq!(paths.locate(&at.display).unwrap(), at, "{input}");
    }
    for input in ["ftp://x/y", "s3a://AKIA:secret@bucket/k"] {
        let e = paths.locate(input).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{input}"
        );
    }
}

#[test]
fn hidden_names_follow_spark() {
    for name in [".x", "_SUCCESS", "_temporary", "a._COPYING_"] {
        assert!(hidden(name), "{name}");
    }
    for name in [
        "a.parquet",
        "_k=1",
        "k=_1",
        "_metadata",
        "_common_metadata",
        "_metadata.parquet",
        "_common_metadata2",
    ] {
        assert!(!hidden(name), "{name}");
    }
    assert!(!is_data_path("_metadata") && !is_data_path("_common_metadata2"));
    assert!(is_data_path("a.parquet") && is_data_path("_k=1"));
    assert_eq!(display_name("parquet"), "Parquet");
    assert_eq!(display_name("avro"), "Avro");
    assert_eq!(display_name("json"), "JSON");
    assert_eq!(display_name("mock"), "mock");
}

#[cfg(feature = "cloud")]
#[test]
fn cloud_locating_honours_per_read_options() {
    use std::collections::BTreeMap;

    use krishiv_common::config::Config;
    use krishiv_io::{IoConfig, IoScheduler, StoreRegistry};

    fn options(pairs: &[(&str, &str)]) -> BTreeMap<String, OptionValue> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_owned(), OptionValue::from_user(k, v)))
            .collect()
    }

    // An invalid session flag fails a plain locate ...
    let (config, _) = Config::from_pairs([("fs.s3a.path.style.access", "banana")]).unwrap();
    let sched = IoScheduler::new(IoConfig::from_config(&config));
    let paths = ObjectPaths::new(
        StoreId::new("file"),
        "/work/dir",
        sched,
        Arc::new(StoreRegistry::new(Arc::new(config))),
    );
    let error = paths.locate("s3://bucket/k").unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    // ... but a valid per-read option overrides it, and an invalid
    // per-read option beats a valid session value the other way.
    let at = paths
        .locate_with_options(
            "s3://bucket/k",
            &options(&[("fs.s3a.path.style.access", "true")]),
        )
        .unwrap();
    assert_eq!(at.display, "s3://bucket/k");
    let (good, _) = Config::from_pairs([("fs.s3a.path.style.access", "true")]).unwrap();
    let sched = IoScheduler::new(IoConfig::from_config(&good));
    let paths = ObjectPaths::new(
        StoreId::new("file"),
        "/work/dir",
        sched,
        Arc::new(StoreRegistry::new(Arc::new(good))),
    );
    let error = paths
        .locate_with_options(
            "s3://bucket/k",
            &options(&[("fs.s3a.path.style.access", "banana")]),
        )
        .unwrap_err();
    assert_eq!(error.error_class().name(), "KRISHIV_INVALID_CONFIG_VALUE");
    assert!(!error.to_string().contains("banana"));
    // Qualifying never builds a store: it succeeds despite the invalid
    // session flag, and unknown schemes still fail as before.
    assert_eq!(
        paths.qualified_display("s3://bucket/k").unwrap(),
        "s3://bucket/k"
    );
    for input in ["ftp://x/y", "s3a://AKIA:secret@bucket/k"] {
        assert_eq!(
            paths
                .locate_with_options(input, &options(&[]))
                .unwrap_err()
                .error_class()
                .name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{input}"
        );
        assert_eq!(
            paths
                .qualified_display(input)
                .unwrap_err()
                .error_class()
                .name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{input}"
        );
    }
}

#[test]
fn merging_timestamp_fields_of_two_precisions_is_refused() {
    // Spark 4.3 `StructType.mergeInternal` has no widening case for TIMESTAMP_NTZ(p) /
    // TIMESTAMP(p): equal precisions merge, others fail in either file order.
    let ntz = |p: u8, name: &str| -> FieldRef {
        Arc::new(DataType::TimestampNtzNanos { precision: p }.to_arrow_field(name, true))
    };
    let ltz = |p: u8| -> FieldRef {
        Arc::new(DataType::TimestampNanos { precision: p }.to_arrow_field("t", true))
    };
    for (a, b) in [
        (ntz(7, "t"), ntz(9, "t")),
        (ntz(9, "t"), ntz(7, "t")),
        (ltz(8), ltz(9)),
    ] {
        let err = merge_field(&a, &b, true).map(|_| ()).unwrap_err();
        assert_eq!(
            err.error_class().name(),
            "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE",
            "{err}"
        );
    }
    let err = merge_field(&ntz(7, "t"), &ntz(9, "t"), true)
        .map(|_| ())
        .unwrap_err();
    let text = err.to_string();
    assert!(
        text.contains("TIMESTAMP_NTZ(7)") && text.contains("TIMESTAMP_NTZ(9)"),
        "{text}"
    );
    // Nested: a struct child and a list element.
    let st = |p: u8| -> FieldRef {
        Arc::new(arrow_schema::Field::new(
            "s",
            arrow_schema::DataType::Struct(vec![ntz(p, "c")].into()),
            true,
        ))
    };
    assert!(merge_field(&st(7), &st(9), true).is_err());
    let li = |p: u8| -> FieldRef {
        Arc::new(arrow_schema::Field::new(
            "l",
            arrow_schema::DataType::List(ntz(p, "element")),
            true,
        ))
    };
    assert!(merge_field(&li(9), &li(7), true).is_err());
    // Equal precisions merge and keep it.
    let merged = merge_field(&ntz(7, "t"), &ntz(7, "t"), true).map_err(|e| e.to_string());
    assert_eq!(merged.map(|f| nanos_precision(&f)), Ok(Some(7)),);
}

/// Spark 4.2.0, 4.3.0 and 3.5.9 (`StructType.mergeInternal`) merge interval columns of one
/// family to the range covering both, in either file order; the families do not merge.
#[test]
fn merged_intervals_of_one_family_cover_both_ranges() {
    use krishiv_types::{DayTimeField as D, YearMonthField as Y};
    let ym = |a, b| DataType::year_month_interval(a, b).unwrap();
    let dt = |a, b| DataType::day_time_interval(a, b).unwrap();
    let field = |t: &DataType| -> FieldRef { Arc::new(t.to_arrow_field("c", false)) };
    let merged = |a: &FieldRef, b: &FieldRef| {
        merge_field(a, b, true)
            .map(|f| DataType::from_arrow_field(&f).unwrap())
            .map_err(|e| e.error_class().name())
    };
    for (a, b, want) in [
        (
            ym(Y::Year, Y::Year),
            ym(Y::Month, Y::Month),
            ym(Y::Year, Y::Month),
        ),
        (
            ym(Y::Year, Y::Year),
            ym(Y::Year, Y::Month),
            ym(Y::Year, Y::Month),
        ),
        (
            ym(Y::Month, Y::Month),
            ym(Y::Month, Y::Month),
            ym(Y::Month, Y::Month),
        ),
        (
            dt(D::Day, D::Day),
            dt(D::Second, D::Second),
            dt(D::Day, D::Second),
        ),
        (
            dt(D::Hour, D::Minute),
            dt(D::Day, D::Day),
            dt(D::Day, D::Minute),
        ),
        (
            dt(D::Minute, D::Minute),
            dt(D::Second, D::Second),
            dt(D::Minute, D::Second),
        ),
    ] {
        for (x, y) in [(&a, &b), (&b, &a)] {
            assert_eq!(
                merged(&field(x), &field(y)),
                Ok(want.clone()),
                "{x:?} {y:?}"
            );
        }
        // Struct members and list elements merge the same way.
        let nested = |t: &DataType| -> FieldRef {
            let list = arrow_schema::DataType::List(field(t));
            let s = arrow_schema::DataType::Struct(
                vec![arrow_schema::Field::new("l", list, true)].into(),
            );
            Arc::new(arrow_schema::Field::new("s", s, true))
        };
        assert_eq!(
            merge_field(&nested(&a), &nested(&b), true).ok(),
            Some(nested(&want)),
            "{a:?} {b:?}"
        );
    }
    let refused = Err("CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE");
    let year = field(&ym(Y::Year, Y::Year));
    for other in [dt(D::Day, D::Day), DataType::Integer] {
        assert_eq!(merged(&year, &field(&other)), refused, "{other:?}");
    }
    // Other field metadata stays with the first file's column.
    let mut commented = dt(D::Day, D::Day).to_arrow_field("c", false);
    let metadata = commented.metadata().clone().with("comment", "x");
    commented.set_metadata(metadata);
    let commented: FieldRef = Arc::new(commented);
    let both = merge_field(&commented, &field(&dt(D::Second, D::Second)), true).unwrap();
    assert_eq!(
        both.metadata().get("comment").map(String::as_str),
        Some("x")
    );
}

#[test]
fn merged_decimals_of_one_scale_take_the_larger_precision_and_its_carrier() {
    use arrow_schema::DataType as Arrow;
    let merged = |a: Arrow, b: Arrow| {
        let field = |t| Arc::new(arrow_schema::Field::new("c", t, true));
        merge_field(&field(a), &field(b), true)
            .map(|f| f.data_type().clone())
            .map_err(|e| e.error_class().name())
    };
    let (narrow, wide) = (Arrow::Decimal64(9, 2), Arrow::Decimal128(20, 2));
    assert_eq!(merged(narrow.clone(), wide.clone()), Ok(wide.clone()));
    assert_eq!(merged(wide.clone(), narrow.clone()), Ok(wide));
    assert_eq!(
        merged(narrow, Arrow::Decimal64(9, 3)),
        Err("CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")
    );
}

/// Spark reads a vector column as an array, so its length and the name of its child do not matter.
#[test]
fn merged_vectors_are_arrays_unless_their_types_are_equal() {
    use arrow_schema::DataType as Arrow;
    let child = |name, t| Arc::new(arrow_schema::Field::new(name, t, name == "item"));
    let merged = |a: &Arrow, b: &Arrow| {
        let field = |t: &Arrow| Arc::new(arrow_schema::Field::new("v", t.clone(), true));
        merge_field(&field(a), &field(b), true)
            .map(|f| f.data_type().clone())
            .map_err(|e| e.error_class().name())
    };
    let three = Arrow::FixedSizeList(child("item", Arrow::Float32), 3);
    let two = Arrow::FixedSizeList(child("item", Arrow::Float32), 2);
    let named = Arrow::FixedSizeList(child("element", Arrow::Float32), 3);
    let list = Arrow::List(child("item", Arrow::Float32));
    assert_eq!(merged(&three, &three), Ok(three.clone()));
    for other in [&two, &named, &list] {
        assert_eq!(merged(&three, other), Ok(list.clone()), "{other}");
        let back = merged(other, &three).unwrap();
        let Arrow::List(numbers) = &back else {
            panic!("{back}");
        };
        assert_eq!(numbers.data_type(), &Arrow::Float32);
        assert!(numbers.is_nullable(), "one of them allows nulls: {other}");
    }
    let doubles = Arrow::FixedSizeList(child("item", Arrow::Float64), 3);
    assert_eq!(
        merged(&three, &doubles),
        Err("CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")
    );
}

fn reads_with(session: Config) -> FileReads {
    let config = Config::new();
    FileReads::new(
        IoScheduler::new(krishiv_io::IoConfig::from_config(&config)).context(),
        Arc::new(FormatRegistry::new()),
        Arc::new(LocalPaths::new(StoreId::new("file"), "/work/dir")),
        Arc::new(session),
    )
}

fn merge_option(value: &str) -> BTreeMap<String, OptionValue> {
    BTreeMap::from([(
        "MergeSchema".to_owned(),
        OptionValue::Plain(value.to_owned()),
    )])
}

/// Parquet and ORC read the `mergeSchema` option with `toBoolean` (not
/// trimmed, another value fails); other formats trim it and take anything
/// else as false; without the option the trimmed session conf decides.
#[test]
fn merge_schema_reads_the_option_then_the_session_conf() {
    let reads = reads_with(Config::new());
    for format in ["parquet", "orc"] {
        assert!(reads.merges_schemas(format, &merge_option("TRUE")).unwrap());
        assert!(
            !reads
                .merges_schemas(format, &merge_option("false"))
                .unwrap()
        );
        assert!(
            reads
                .merges_schemas(format, &merge_option(" true"))
                .is_err()
        );
    }
    assert!(
        reads
            .merges_schemas("csv", &merge_option(" True "))
            .unwrap()
    );
    assert!(!reads.merges_schemas("csv", &merge_option("yes")).unwrap());
    assert!(!reads.merges_schemas("parquet", &BTreeMap::new()).unwrap());

    let mut session = Config::new();
    session
        .set("spark.sql.parquet.mergeSchema", " true ")
        .unwrap();
    let reads = reads_with(session);
    assert!(reads.merges_schemas("parquet", &BTreeMap::new()).unwrap());
    assert!(!reads.merges_schemas("orc", &BTreeMap::new()).unwrap());
    assert!(
        !reads
            .merges_schemas("parquet", &merge_option("false"))
            .unwrap()
    );
}

/// vortex-spark merges unless `vortex.mergeSchema` says no, and does not read `mergeSchema` or a conf.
#[test]
fn vortex_merges_schemas_unless_its_own_option_says_no() {
    let mut session = Config::new();
    session
        .set("spark.sql.vortex.mergeSchema", "false")
        .unwrap();
    let reads = reads_with(session);
    let own = |v: &str| {
        BTreeMap::from([(
            "VORTEX.MERGESCHEMA".to_owned(),
            OptionValue::Plain(v.to_owned()),
        )])
    };
    assert!(reads.merges_schemas("vortex", &BTreeMap::new()).unwrap());
    assert!(
        reads
            .merges_schemas("vortex", &merge_option("false"))
            .unwrap()
    );
    assert!(!reads.merges_schemas("vortex", &own("FALSE")).unwrap());
    let refused = reads.merges_schemas("vortex", &own("maybe")).unwrap_err();
    assert!(refused.to_string().contains("vortex.mergeSchema"));
}

#[test]
fn vortex_schemas_merge_by_exact_name_and_one_type() {
    use arrow_schema::DataType as Arrow;
    let of = |columns: &[(&str, Arrow)]| -> SchemaRef {
        let fields = columns
            .iter()
            .map(|(n, t)| arrow_schema::Field::new(*n, t.clone(), true));
        Arc::new(arrow_schema::Schema::new(fields.collect::<Vec<_>>()))
    };
    let one = |t: Arrow| of(&[("c", t)]);
    let structs = |name: &str| {
        let field = arrow_schema::Field::new(name, Arrow::Int32, true);
        one(Arrow::Struct(vec![field].into()))
    };
    let merged = merge_file_schemas(
        "vortex",
        &of(&[("id", Arrow::Int32), ("l", Arrow::Utf8)]),
        &of(&[
            ("r", Arrow::Utf8),
            ("ID", Arrow::Int32),
            ("id", Arrow::Int32),
        ]),
        false,
    )
    .unwrap();
    let names: Vec<_> = merged.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "l", "r", "ID"]);
    let twice = no_duplicate_columns(&merged, false).unwrap_err();
    assert_eq!(twice.error_class().name(), "COLUMN_ALREADY_EXISTS");
    no_duplicate_columns(&merged, true).unwrap();
    for (a, b) in [
        (one(Arrow::Int32), one(Arrow::Int64)),
        (one(Arrow::Decimal64(3, 2)), one(Arrow::Decimal64(7, 2))),
        (structs("a"), structs("b")),
    ] {
        let refused = merge_file_schemas("vortex", &a, &b, false).unwrap_err();
        assert_eq!(refused.error_class().name(), "CANNOT_MERGE_SCHEMAS");
    }
}
