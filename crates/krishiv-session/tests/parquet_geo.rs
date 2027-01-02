// SPDX-License-Identifier: Apache-2.0
//! `GEOMETRY` and `GEOGRAPHY` columns in Parquet files (P2b row 4, `krishiv-io` `parquet/geo.rs`),
//! against a real Spark 4.2.0 run (`research/2026-11-07-spark-parquet-geo.md`): the logical
//! type and CRS string a written column gets, the SRID a CRS spelling reads as, and the errors.
#![expect(clippy::unwrap_used, reason = "test code")]

use std::fs::File;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_session::Session;
use parquet::basic::{EdgeInterpolationAlgorithm, LogicalType, Repetition, Type as Physical};
use parquet::data_type::ByteArray;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::FileReader;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;

const POINT: &str = "X'0101000000000000000000F03F0000000000000040'";

fn rows(s: &Session, sql: &str) -> Result<Vec<String>, String> {
    let df = block_on(s.sql(sql)).map_err(|e| e.to_string())?;
    let batches = block_on(df.collect()).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    for b in &batches {
        let c = b.column(0);
        for i in 0..b.num_rows() {
            if c.is_null(i) {
                out.push("NULL".to_owned());
            } else if let Some(st) = c.as_struct_opt() {
                let srid = st.column(0).as_primitive::<Int32Type>().value(i);
                let wkb = st.column(1).as_binary_view().value(i);
                out.push(krishiv_types::geo::to_ewkt(srid, wkb).map_err(|e| e.to_string())?);
            } else {
                out.push(format!("<{}>", c.data_type()));
            }
        }
    }
    Ok(out)
}

fn first_file(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap()
}

fn schema_text(file: &std::path::Path) -> String {
    let reader =
        parquet::file::reader::SerializedFileReader::new(File::open(file).unwrap()).unwrap();
    let mut out = Vec::new();
    parquet::schema::printer::print_schema(
        &mut out,
        reader
            .metadata()
            .file_metadata()
            .schema_descr()
            .root_schema(),
    );
    String::from_utf8(out).unwrap()
}

#[test]
fn written_columns_carry_spark_s_logical_type_and_crs() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let df = block_on(s.sql(&format!(
        "SELECT ST_GeomFromWKB({POINT}) g0, ST_GeomFromWKB({POINT}, 3857) g3857, \
         ST_GeomFromWKB({POINT}, 4326) g4326, ST_GeomFromWKB({POINT}, 4269) g4269, \
         ST_GeogFromWKB({POINT}) h4326"
    )))
    .unwrap();
    block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
    let file = first_file(&out);
    let reader =
        parquet::file::reader::SerializedFileReader::new(File::open(&file).unwrap()).unwrap();
    let got: Vec<_> = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|c| (c.name().to_owned(), c.logical_type_ref().cloned()))
        .collect();
    let geometry = |crs: &str| Some(LogicalType::geometry(Some(crs.to_owned())));
    let want = vec![
        ("g0".to_owned(), geometry("SRID:0")),
        ("g3857".to_owned(), geometry("EPSG:3857")),
        ("g4326".to_owned(), geometry("OGC:CRS84")),
        ("g4269".to_owned(), geometry("OGC:CRS83")),
        // Spark names the algorithm (`ParquetSchemaConverter`), though it is also the default.
        (
            "h4326".to_owned(),
            Some(LogicalType::geography(
                Some("OGC:CRS84".to_owned()),
                Some(EdgeInterpolationAlgorithm::SPHERICAL),
            )),
        ),
    ];
    assert_eq!(got, want, "{}", schema_text(&file));
}

#[test]
fn a_written_column_reads_back_with_its_srid_and_nulls() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let df = block_on(s.sql(&format!(
        "SELECT CASE WHEN i = 1 THEN NULL ELSE ST_GeomFromWKB({POINT}, 3857) END g \
         FROM range(3) t(i) ORDER BY i"
    )))
    .unwrap();
    block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
    let got = rows(&s, &format!("SELECT g FROM parquet.`{}` ", out.display())).unwrap();
    assert_eq!(
        got,
        ["SRID=3857;POINT(1 2)", "NULL", "SRID=3857;POINT(1 2)"]
    );
    let geog = dir.path().join("geog");
    let df = block_on(s.sql(&format!("SELECT ST_GeogFromWKB({POINT}) g"))).unwrap();
    block_on(df.write().parquet(geog.to_str().unwrap())).unwrap();
    let got = rows(&s, &format!("SELECT g FROM parquet.`{}`", geog.display())).unwrap();
    assert_eq!(got, ["SRID=4326;POINT(1 2)"]);
}

#[test]
fn an_any_srid_column_is_refused_as_spark_refuses_it() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let df = block_on(s.sql(&format!(
        "SELECT CAST(ST_GeomFromWKB({POINT}, 4326) AS GEOMETRY(ANY)) g"
    )))
    .unwrap();
    let e = block_on(df.write().parquet(dir.path().join("o").to_str().unwrap())).unwrap_err();
    assert!(
        e.to_string()
            .contains("UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"),
        "{e}"
    );
}

/// A file with one optional BINARY column `g` annotated `logical`, holding `values`.
fn crafted(path: &std::path::Path, logical: Option<LogicalType>, values: &[Option<&[u8]>]) {
    let mut column = Type::primitive_type_builder("g", Physical::BYTE_ARRAY)
        .with_repetition(Repetition::OPTIONAL);
    if let Some(l) = logical {
        column = column.with_logical_type(Some(l));
    }
    let schema = Type::group_type_builder("m")
        .with_fields(vec![Arc::new(column.build().unwrap())])
        .build()
        .unwrap();
    let mut w = SerializedFileWriter::new(
        File::create(path).unwrap(),
        Arc::new(schema),
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let mut rg = w.next_row_group().unwrap();
    let mut col = rg.next_column().unwrap().unwrap();
    let defs: Vec<i16> = values.iter().map(|v| i16::from(v.is_some())).collect();
    let data: Vec<ByteArray> = values
        .iter()
        .flatten()
        .map(|v| ByteArray::from(v.to_vec()))
        .collect();
    col.typed::<parquet::data_type::ByteArrayType>()
        .write_batch(&data, Some(&defs), None)
        .unwrap();
    col.close().unwrap();
    rg.close().unwrap();
    w.close().unwrap();
}

fn point() -> Vec<u8> {
    let mut v = vec![1_u8, 1, 0, 0, 0];
    v.extend_from_slice(&1.0_f64.to_le_bytes());
    v.extend_from_slice(&2.0_f64.to_le_bytes());
    v
}

fn read_crafted(
    logical: Option<LogicalType>,
    values: &[Option<&[u8]>],
) -> Result<Vec<String>, String> {
    let dir = tempfile::tempdir().map_err(|e| e.to_string())?;
    let file = dir.path().join("f.parquet");
    crafted(&file, logical, values);
    let s = Session::new().map_err(|e| e.to_string())?;
    rows(&s, &format!("SELECT g FROM parquet.`{}`", file.display()))
}

#[test]
fn a_crs_spelling_reads_as_spark_reads_it() {
    let p = point();
    let one = [Some(p.as_slice())];
    for (crs, want) in [
        (None, "SRID=4326;POINT(1 2)"),
        (Some("EPSG:3857"), "SRID=3857;POINT(1 2)"),
        (Some("EPSG:4326"), "SRID=4326;POINT(1 2)"),
        (Some("OGC:CRS84"), "SRID=4326;POINT(1 2)"),
        (Some("SRID:0"), "POINT(1 2)"),
    ] {
        let got = read_crafted(Some(LogicalType::geometry(crs.map(str::to_owned))), &one);
        assert_eq!(got, Ok(vec![want.to_owned()]), "{crs:?}");
    }
    // Case-sensitive; `srid:N` and PROJJSON are no registry names.
    for crs in [
        "srid:0",
        "srid:3857",
        "srid:4326",
        "{\"type\":\"ProjectedCRS\",\"name\":\"x\"}",
    ] {
        let e = read_crafted(Some(LogicalType::geometry(Some(crs.to_owned()))), &one).unwrap_err();
        assert!(e.contains("ST_INVALID_CRS_VALUE"), "{crs}: {e}");
    }
    // A geography needs a geographic system.
    let ok = read_crafted(
        Some(LogicalType::geography(Some("OGC:CRS84".to_owned()), None)),
        &one,
    );
    assert_eq!(ok, Ok(vec!["SRID=4326;POINT(1 2)".to_owned()]));
    for crs in ["EPSG:3857", "SRID:0"] {
        let e = read_crafted(
            Some(LogicalType::geography(Some(crs.to_owned()), None)),
            &one,
        )
        .unwrap_err();
        assert!(e.contains("ST_INVALID_CRS_VALUE"), "{crs}: {e}");
    }
}

#[test]
fn nulls_big_endian_and_malformed_values() {
    let p = point();
    let mut big = vec![0_u8, 0, 0, 0, 1];
    big.extend_from_slice(&1.0_f64.to_be_bytes());
    big.extend_from_slice(&2.0_f64.to_be_bytes());
    let got = read_crafted(
        Some(LogicalType::geometry(None)),
        &[Some(p.as_slice()), None, Some(big.as_slice())],
    );
    assert_eq!(
        got,
        Ok(vec![
            "SRID=4326;POINT(1 2)".to_owned(),
            "NULL".to_owned(),
            "SRID=4326;POINT(1 2)".to_owned()
        ])
    );
    let e = read_crafted(
        Some(LogicalType::geometry(None)),
        &[Some(&[0xff_u8, 0][..])],
    )
    .unwrap_err();
    // Spark: `FAILED_READ_FILE.NO_HINT` caused by `WKB_PARSE_ERROR`.
    assert!(e.contains("FAILED_READ_FILE.NO_HINT"), "{e}");
}

#[test]
fn binary_as_string_leaves_a_spatial_column_binary() {
    // `spark.sql.parquet.binaryAsString` makes unannotated BINARY a string; a column with a
    // GEOMETRY logical type is not unannotated and keeps reading as a geometry.
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("f.parquet");
    let p = point();
    crafted(
        &file,
        Some(LogicalType::geometry(None)),
        &[Some(p.as_slice())],
    );
    let s = Session::new().unwrap();
    block_on(s.sql("SET spark.sql.parquet.binaryAsString=true")).unwrap();
    let got = rows(&s, &format!("SELECT g FROM parquet.`{}`", file.display()));
    assert_eq!(got, Ok(vec!["SRID=4326;POINT(1 2)".to_owned()]));
}

#[test]
fn a_spatial_column_beside_rewritten_timestamps_and_intervals_round_trips() {
    // The TIMESTAMP_MILLIS and INT96 rewrites touch the other columns of the file; the geometry
    // column, a tz-aware timestamp and a year-month interval must all survive it.
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for stored in ["TIMESTAMP_MILLIS", "INT96"] {
        let out = dir.path().join(stored);
        let df = block_on(s.sql(&format!(
            "SELECT ST_GeomFromWKB({POINT}, 3857) g, TIMESTAMP '2024-03-05 06:07:08.123' ts, \
         INTERVAL '1-2' YEAR TO MONTH ym, \
         named_struct('h', ST_GeogFromWKB({POINT}), 't', TIMESTAMP '2024-03-05 06:07:08.123') n"
        )))
        .unwrap();
        block_on(
            df.write()
                .option("outputTimestampType", stored)
                .parquet(out.to_str().unwrap()),
        )
        .unwrap();
        let path = out.display();
        assert_eq!(
            rows(&s, &format!("SELECT g FROM parquet.`{path}`")),
            Ok(vec!["SRID=3857;POINT(1 2)".to_owned()])
        );
        assert_eq!(
            rows(&s, &format!("SELECT n.h FROM parquet.`{path}`")),
            Ok(vec!["SRID=4326;POINT(1 2)".to_owned()])
        );
        let text = schema_text(&first_file(&out));
        assert_eq!(
            text.matches("INT96").count(),
            if stored == "INT96" { 2 } else { 0 },
            "{text}"
        );
        let other = block_on(s.sql(&format!(
            "SELECT CAST(ts AS STRING) a, CAST(ym AS STRING) b FROM parquet.`{path}`"
        )))
        .unwrap();
        let batches = block_on(other.collect()).unwrap();
        let col = |i: usize| batches[0].column(i).as_string_view().value(0).to_owned();
        assert!(col(0).starts_with("2024-03-05 06:07:08.123"), "{}", col(0));
        assert!(col(1).contains("1-2"), "{}", col(1));
    }
}

#[test]
fn a_plain_binary_column_stays_binary() {
    let p = point();
    let got = read_crafted(None, &[Some(p.as_slice())]).unwrap();
    assert_eq!(got, ["<BinaryView>"]);
}

#[test]
fn a_geography_value_outside_longitude_and_latitude_fails_the_read() {
    // Spark 4.2 `STUtils.stGeogFromWKB` checks the bounds; a geometry is not bounded.
    let mut out = vec![1_u8, 1, 0, 0, 0];
    out.extend_from_slice(&200.0_f64.to_le_bytes());
    out.extend_from_slice(&100.0_f64.to_le_bytes());
    let e = read_crafted(
        Some(LogicalType::geography(Some("OGC:CRS84".to_owned()), None)),
        &[Some(out.as_slice())],
    )
    .unwrap_err();
    assert!(e.contains("FAILED_READ_FILE.NO_HINT"), "{e}");
    let ok = read_crafted(Some(LogicalType::geometry(None)), &[Some(out.as_slice())]);
    assert_eq!(ok, Ok(vec!["SRID=4326;POINT(200 100)".to_owned()]));
}

#[test]
fn nothing_to_write_and_all_null_columns() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    for (name, filter) in [("none", "i < 0"), ("nulls", "i >= 0")] {
        let out = dir.path().join(name);
        let df = block_on(s.sql(&format!(
            "SELECT CASE WHEN i < 0 THEN ST_GeomFromWKB({POINT}, 3857) END g FROM range(3) t(i) WHERE {filter}"
        )))
        .unwrap();
        block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
        let got = rows(&s, &format!("SELECT g FROM parquet.`{}`", out.display())).unwrap();
        let want: Vec<&str> = if name == "none" {
            vec![]
        } else {
            vec!["NULL"; 3]
        };
        assert_eq!(got, want, "{name}");
    }
}

#[test]
fn a_nested_geometry_in_a_file_reads_as_a_geometry() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("n.parquet");
    let leaf = Type::primitive_type_builder("x", Physical::BYTE_ARRAY)
        .with_repetition(Repetition::OPTIONAL)
        .with_logical_type(Some(LogicalType::geometry(None)))
        .build()
        .unwrap();
    let group = Type::group_type_builder("g")
        .with_repetition(Repetition::OPTIONAL)
        .with_fields(vec![Arc::new(leaf)])
        .build()
        .unwrap();
    let schema = Type::group_type_builder("m")
        .with_fields(vec![Arc::new(group)])
        .build()
        .unwrap();
    let mut w = SerializedFileWriter::new(
        File::create(&file).unwrap(),
        Arc::new(schema),
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let mut rg = w.next_row_group().unwrap();
    let mut col = rg.next_column().unwrap().unwrap();
    col.typed::<parquet::data_type::ByteArrayType>()
        .write_batch(&[ByteArray::from(point())], Some(&[2]), None)
        .unwrap();
    col.close().unwrap();
    rg.close().unwrap();
    w.close().unwrap();
    let s = Session::new().unwrap();
    let got = rows(&s, &format!("SELECT g.x FROM parquet.`{}`", file.display()));
    assert_eq!(got, Ok(vec!["SRID=4326;POINT(1 2)".to_owned()]));
}

/// The Spark type of each column of the file or directory at `path`.
fn types(s: &Session, path: &std::path::Path) -> Vec<String> {
    let df = block_on(s.sql(&format!("SELECT * FROM parquet.`{}`", path.display()))).unwrap();
    let batches = block_on(df.collect()).unwrap();
    let schema = batches[0].schema();
    let fields = schema.fields().iter();
    fields
        .map(|f| krishiv_types::DataType::from_arrow_field(f).unwrap().sql())
        .collect()
}

#[test]
fn spatial_values_in_structs_arrays_and_maps_round_trip() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    // Row 1 has a NULL parent of each kind, row 2 NULL values below them; the timestamps are
    // rewritten to TIMESTAMP_MILLIS around the spatial values.
    let geom = format!("ST_GeomFromWKB({POINT}, 3857)");
    let null = |v: &str| format!("CASE WHEN i = 2 THEN NULL ELSE {v} END");
    let or = |v: String| format!("CASE WHEN i = 1 THEN NULL ELSE {v} END");
    let ts = "TIMESTAMP '2024-03-05 06:07:08.123'";
    let sql = format!(
        "SELECT i, {} st, {} a, {} m, {} deep FROM range(3) t(i) ORDER BY i",
        or(format!(
            "named_struct('t', {ts}, 'g', {}, 'n', named_struct('h', {}))",
            null(&geom),
            null(&format!("ST_GeogFromWKB({POINT})"))
        )),
        or(format!("array({}, {geom})", null(&geom))),
        or(format!("map('k', {})", null(&geom))),
        or(format!(
            "array(map('k', named_struct('g', {}, 't', {ts})))",
            null(&geom)
        )),
    );
    let df = block_on(s.sql(&sql)).unwrap();
    block_on(
        df.write()
            .option("outputTimestampType", "TIMESTAMP_MILLIS")
            .parquet(out.to_str().unwrap()),
    )
    .unwrap();
    let text = schema_text(&first_file(&out));
    assert_eq!(text.matches("GEOMETRY").count(), 4, "{text}");
    assert_eq!(text.matches("GEOGRAPHY").count(), 1, "{text}");
    assert_eq!(
        types(&s, &out),
        [
            "BIGINT",
            "STRUCT<t: TIMESTAMP, g: GEOMETRY(3857), n: STRUCT<h: GEOGRAPHY(4326)>>",
            "ARRAY<GEOMETRY(3857)>",
            "MAP<STRING, GEOMETRY(3857)>",
            "ARRAY<MAP<STRING, STRUCT<g: GEOMETRY(3857), t: TIMESTAMP>>>",
        ]
    );
    let path = out.display();
    let (geom, geog) = ("SRID=3857;POINT(1 2)", "SRID=4326;POINT(1 2)");
    for (column, want) in [
        ("st.g", [geom, "NULL", "NULL"]),
        ("st.n.h", [geog, "NULL", "NULL"]),
        ("a[0]", [geom, "NULL", "NULL"]),
        ("a[1]", [geom, "NULL", geom]),
        ("m['k']", [geom, "NULL", "NULL"]),
        ("deep[0]['k'].g", [geom, "NULL", "NULL"]),
    ] {
        let got = rows(
            &s,
            &format!("SELECT {column} FROM parquet.`{path}` ORDER BY i"),
        );
        assert_eq!(got, Ok(want.map(str::to_owned).to_vec()), "{column}");
    }
    // A NULL parent is not a parent of NULLs.
    let got = block_on(s.sql(&format!(
        "SELECT count(st) a, count(a) b, count(m) c, count(deep) d, \
         count(st.t) e, count(deep[0]['k'].t) f FROM parquet.`{path}`"
    )))
    .unwrap();
    let batches = block_on(got.collect()).unwrap();
    for c in batches[0].columns() {
        let n = c.as_primitive::<arrow_array::types::Int64Type>().value(0);
        assert_eq!(n, 2);
    }
}

#[test]
fn a_nested_any_srid_value_is_refused_as_a_top_level_one() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let df = block_on(s.sql(&format!(
        "SELECT array(CAST(ST_GeomFromWKB({POINT}, 4326) AS GEOMETRY(ANY))) g"
    )))
    .unwrap();
    let e = block_on(df.write().parquet(dir.path().join("o").to_str().unwrap())).unwrap_err();
    assert!(
        e.to_string()
            .contains("UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE"),
        "{e}"
    );
}

/// Writes the one row of `sql` and returns the folder.
fn saved(s: &Session, dir: &std::path::Path, name: &str, sql: &str) -> std::path::PathBuf {
    let out = dir.join(name);
    let df = block_on(s.sql(sql)).unwrap();
    block_on(df.write().parquet(out.to_str().unwrap())).unwrap();
    out
}

#[test]
fn binary_as_string_leaves_nested_spatial_values_binary() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = saved(
        &s,
        dir.path(),
        "out",
        &format!(
            "SELECT named_struct('g', ST_GeomFromWKB({POINT}, 3857), 'b', X'6162') st, \
             array(ST_GeomFromWKB({POINT}, 3857)) a, \
             map('k', ST_GeogFromWKB({POINT})) m, \
             array(named_struct('g', ST_GeomFromWKB({POINT}))) d, array(X'6162') b"
        ),
    );
    block_on(s.sql("SET spark.sql.parquet.binaryAsString=true")).unwrap();
    for (column, want) in [
        ("st.g", "SRID=3857;POINT(1 2)"),
        ("a[0]", "SRID=3857;POINT(1 2)"),
        ("m['k']", "SRID=4326;POINT(1 2)"),
        ("d[0].g", "POINT(1 2)"),
    ] {
        let sql = format!("SELECT {column} FROM parquet.`{}`", out.display());
        assert_eq!(rows(&s, &sql), Ok(vec![want.to_owned()]), "{column}");
    }
}

#[test]
fn a_spatial_value_beside_a_variant_in_one_column_round_trips() {
    let s = Session::new().unwrap();
    for set in [
        "spark.sql.variant.inferShreddingSchema = false",
        "spark.sql.variant.forceShreddingSchemaForTest = a int, s string",
    ] {
        block_on(s.sql(&format!("SET {set}"))).unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    for shred in [false, true] {
        block_on(s.sql(&format!(
            "SET spark.sql.variant.writeShredding.enabled = {shred}"
        )))
        .unwrap();
        let pair = format!(
            "named_struct('v', parse_json('{{\"a\":7,\"s\":\"x\"}}'), 'g', ST_GeomFromWKB({POINT}, 3857))"
        );
        let out = saved(
            &s,
            dir.path(),
            &format!("shred-{shred}"),
            &format!("SELECT {pair} st, array({pair}) a, map('k', {pair}) m"),
        );
        assert_eq!(
            schema_text(&first_file(&out)).contains("typed_value"),
            shred
        );
        for column in ["st", "a[0]", "m['k']"] {
            let from = format!("FROM parquet.`{}`", out.display());
            assert_eq!(
                rows(&s, &format!("SELECT {column}.g {from}")),
                Ok(vec!["SRID=3857;POINT(1 2)".to_owned()]),
                "{column}, shredded: {shred}"
            );
            let df = block_on(s.sql(&format!("SELECT to_json({column}.v) j {from}"))).unwrap();
            let got = block_on(df.collect()).unwrap();
            assert_eq!(
                got[0].column(0).as_string_view().value(0),
                r#"{"a":7,"s":"x"}"#,
                "{column}, shredded: {shred}"
            );
        }
    }
}
