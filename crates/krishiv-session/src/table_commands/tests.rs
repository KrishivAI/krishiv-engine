// SPDX-License-Identifier: Apache-2.0
//! Unit tests of `table_commands.rs` (kept apart so the file stays under its size baseline).

use super::location::windows_form;
use super::*;
use krishiv_types::{ArrayType, DecimalType};

fn q(location: &str, wh: &std::path::Path) -> String {
    qualified_namespace_location(location, || Ok(wh.to_path_buf())).unwrap()
}

#[test]
fn a_namespace_location_is_qualified_against_the_warehouse() {
    let wh = std::path::Path::new("/w/warehouse");
    assert_eq!(q("someloc", wh), "file:/w/warehouse/someloc");
    assert_eq!(q("/abs/x", wh), "file:/abs/x");
    assert_eq!(q("file:/abs/x", wh), "file:/abs/x");
    assert_eq!(q("s3a://bucket/x", wh), "s3a://bucket/x");
    // Hadoop `Path` normalisation (Spark 4.2.0 local run, 2026-11-08).
    assert_eq!(q("rel/dir//x/", wh), "file:/w/warehouse/rel/dir/x");
    assert_eq!(q("rel/./y", wh), "file:/w/warehouse/rel/y");
    assert_eq!(q("a/../b", wh), "file:/w/warehouse/b");
    assert_eq!(q("/abs//z/", wh), "file:/abs/z");
    assert_eq!(q("file:/abs2//w/", wh), "file:/abs2/w");
    // A colon after a path character is not a scheme.
    assert_eq!(q("a/b:c", wh), "file:/w/warehouse/a/b:c");
}

/// On Windows a drive location is local and absolute whatever its separators or verbatim prefix; a UNC
/// or drive-relative one is refused, never placed in the warehouse or on the current drive; a URL is left
/// alone. The rule is tested on every platform; on Windows the qualified form is checked too.
#[test]
fn windows_drive_locations_are_local_and_unc_ones_are_refused() {
    for written in [r"C:\x", "C:/x", r"\\?\C:\x", r"/C:\x"] {
        assert_eq!(
            windows_form(written).unwrap().as_deref(),
            Some("/C:/x"),
            "{written}"
        );
    }
    assert_eq!(windows_form(r"rel\y").unwrap().as_deref(), Some("rel/y"));
    assert_eq!(windows_form("s3a://b/x").unwrap(), None);
    assert_eq!(
        windows_form("file:/C:/x").unwrap().as_deref(),
        Some("file:/C:/x")
    );
    assert_eq!(
        windows_form(r"file:///C:\x").unwrap().as_deref(),
        Some("file:///C:/x")
    );
    assert_eq!(
        windows_form(r"FILE:C:\x").unwrap().as_deref(),
        Some("FILE:C:/x")
    );
    for written in [
        r"\\srv\share\x",
        "//srv/share/x",
        r"\\?\UNC\srv\share\x",
        r"\\?\unc\srv\share\x",
        r"\\?\Volume{0}\x",
        r"\\?\GLOBALROOT\Device\x",
        r"\\.\C:\x",
        "C:x",
        "C:",
    ] {
        let e = windows_form(written).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_UNSUPPORTED_FEATURE",
            "{written}"
        );
    }
    #[cfg(windows)]
    {
        let wh = std::path::Path::new(r"D:\w\warehouse");
        assert_eq!(q(r"C:\x\", wh), "file:/C:/x");
        assert_eq!(q(r"\\?\C:\x", wh), "file:/C:/x");
        assert_eq!(q(r"rel\y", wh), "file:/D:/w/warehouse/rel/y");
        assert_eq!(q(r"file:///C:\x", wh), "file:/C:/x");
        assert_eq!(q(r"file:C:\x", wh), "file:/C:/x");
        // A `..` never removes the drive.
        assert_eq!(q("C:/../x", wh), "file:/C:/../x");
        assert_eq!(q("C:/a/../x", wh), "file:/C:/x");
    }
}

#[test]
fn a_namespace_location_keeps_a_dotdot_above_the_root_and_refuses_an_empty_one() {
    let wh = std::path::Path::new("/w/warehouse");
    // Spark 4.2.0: `CREATE NAMESPACE n LOCATION '/../x'` is `file:/../x`; `''` is INVALID_EMPTY_LOCATION.
    assert_eq!(q("/../x", wh), "file:/../x");
    assert_eq!(q("/a/../../x", wh), "file:/../x");
    let err = qualified_namespace_location("", || Ok(wh.to_path_buf())).unwrap_err();
    assert!(err.to_string().contains("INVALID_EMPTY_LOCATION"), "{err}");
    // `new Path(..)` normalises every scheme (Spark 4.2.0 run through `org.apache.hadoop.fs.Path`).
    assert_eq!(q("s3a://b/x//y/", wh), "s3a://b/x/y");
    assert_eq!(q("s3a://b/x/./y/../z", wh), "s3a://b/x/z");
    assert_eq!(q("hdfs://nn:8020/a//b/", wh), "hdfs://nn:8020/a/b");
    assert_eq!(q("s3a://B/Up", wh), "s3a://B/Up");
    assert_eq!(q("s3a://b", wh), "s3a://b");
    // The root slash stays (Hadoop Path, Spark 4.2.0 JVM): `s3a://b/` and `s3a://b//` are `s3a://b/`.
    assert_eq!(q("s3a://b/", wh), "s3a://b/");
    assert_eq!(q("s3a://b//", wh), "s3a://b/");
    assert_eq!(q("s3a://b/../x", wh), "s3a://b/../x");
    assert_eq!(q("file:///tmp/x//y/", wh), "file:/tmp/x/y");
    assert_eq!(q("file://host/a//b", wh), "file://host/a/b");
}

#[test]
fn an_owned_directory_is_exclusive_and_reports_why_it_cannot_be_made() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("a").join("t");
    let owned = OwnedDirectory::create(path.clone()).unwrap();
    assert!(matches!(
        OwnedDirectory::create(path.clone()),
        Err(OwnedDirectoryError::Exists)
    ));
    drop(owned);
    assert!(!path.exists(), "a directory not kept is removed again");
    // A file where the parent should be.
    let file = tmp.path().join("f");
    std::fs::write(&file, b"x").unwrap();
    assert!(matches!(
        OwnedDirectory::create(file.join("t")),
        Err(OwnedDirectoryError::Io(m)) if m.contains("cannot create")
    ));
    // A parent that exists but takes no new entries.
    #[cfg(target_os = "linux")]
    assert!(matches!(
        OwnedDirectory::create(PathBuf::from("/proc/krishiv-owned-directory")),
        Err(OwnedDirectoryError::Io(_))
    ));
}

#[test]
fn ansi_store_assignment() {
    use DataType as T;
    assert!(can_store(&T::Integer, &T::Integer));
    assert!(can_store(&T::Null, &T::Date));
    assert!(can_store(&T::Integer, &T::Byte));
    assert!(can_store(
        &T::Long,
        &T::Decimal(DecimalType::try_new(5, 2).unwrap())
    ));
    assert!(can_store(&T::Integer, &T::String));
    assert!(can_store(&T::Date, &T::String));
    assert!(can_store(&T::Date, &T::Timestamp));
    assert!(!can_store(&T::String, &T::Binary));
    assert!(!can_store(&T::String, &T::Integer));
    assert!(!can_store(&T::String, &T::Date));
    assert!(!can_store(&T::Boolean, &T::Integer));
    assert!(can_store(&T::Timestamp, &T::Date));
    let a = |t: T| T::Array(Arc::new(ArrayType::new(t, true)));
    assert!(can_store(&a(T::Integer), &a(T::Long)));
    assert!(!can_store(&a(T::String), &a(T::Long)));
}

/// A location with a scheme or an absolute path never asks for the warehouse directory, so a
/// warehouse that cannot be created does not fail it.
#[test]
fn only_a_relative_location_needs_the_warehouse() {
    let no_warehouse = || Err(internal("cannot create the warehouse directory".to_owned()));
    assert_eq!(
        qualified_namespace_location("s3a://b/x", no_warehouse).unwrap(),
        "s3a://b/x"
    );
    assert_eq!(
        qualified_namespace_location("/abs/y", no_warehouse).unwrap(),
        "file:/abs/y"
    );
    assert!(qualified_namespace_location("rel", no_warehouse).is_err());
}

/// A command that took `session.v` as the temporary view was authorized for that view only: once
/// the view is gone it finds nothing, never the permanent table of the bare name.
#[test]
fn a_vanished_session_qualified_view_never_stands_for_the_permanent_table() {
    let dir = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
        .profile(krishiv_plan::analyzer::SparkProfile::V4_3)
        .build()
        .unwrap();
    let run = |sql: &str| {
        futures::executor::block_on(async { s.sql(sql).await?.collect().await }).unwrap()
    };
    run("CREATE TABLE v USING parquet AS SELECT 1 AS x");
    run("CREATE TEMPORARY VIEW v AS SELECT 2 AS y");
    let env = s.query_env();
    let parts = ["system".to_owned(), "session".to_owned(), "v".to_owned()];
    let target = s.session_view_target(&parts, &env).unwrap().unwrap();
    run("DROP VIEW v");
    let missing = |e: KrishivError| {
        assert_eq!(e.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND", "{e}");
    };
    futures::executor::block_on(async {
        missing(
            s.drop_named_table(&target, &env, false, false)
                .await
                .unwrap_err(),
        );
        s.drop_named_table(&target, &env, true, false)
            .await
            .unwrap();
        missing(
            s.columns_of_relation(&target, Privilege::Browse, true)
                .await
                .unwrap_err(),
        );
    });
    missing(s.table_for_write(&target, "INSERT", &env).unwrap_err());
    assert_eq!(run("SELECT x FROM v")[0].num_rows(), 1);
}
