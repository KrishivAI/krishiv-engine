// SPDX-License-Identifier: Apache-2.0
//! The image source reads a file's pixels only for a query that needs them: `count(*)` over files that would not
//! fit the memory limit decoded still answers. (`image.origin` alone still asks for the whole `image` column: the
//! planner prunes whole columns, not struct fields.)

#![expect(clippy::unwrap_used, reason = "test code")]

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_session::Session;

/// A 4096 x 4096 RLE8 BMP in 1,100 bytes: its decode holds about 100 MB, far over the 32 MiB limit.
fn rle_bmp(w: i32, h: i32) -> Vec<u8> {
    let palette = 256 * 4;
    let offset = 14 + 40 + palette;
    let body = [0u8, 1]; // end of bitmap
    let mut f = b"BM".to_vec();
    f.extend_from_slice(&u32::try_from(offset + body.len()).unwrap().to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    f.extend_from_slice(&u32::try_from(offset).unwrap().to_le_bytes());
    f.extend_from_slice(&40u32.to_le_bytes());
    f.extend_from_slice(&w.to_le_bytes());
    f.extend_from_slice(&h.to_le_bytes());
    f.extend_from_slice(&1u16.to_le_bytes());
    f.extend_from_slice(&8u16.to_le_bytes());
    f.extend_from_slice(&1u32.to_le_bytes()); // BI_RLE8
    f.extend_from_slice(&u32::try_from(body.len()).unwrap().to_le_bytes());
    f.extend_from_slice(&[0; 8]);
    f.extend_from_slice(&256u32.to_le_bytes());
    f.extend_from_slice(&[0; 4]);
    f.extend((0..=255u8).flat_map(|i| [i, i, i, 0]));
    f.extend_from_slice(&body);
    f
}

fn query(
    dir: &std::path::Path,
    limit: &str,
    sql: &str,
) -> Result<Vec<arrow_array::RecordBatch>, String> {
    let s = Session::builder()
        .config("krishiv.memory.limit", limit)
        .build()
        .map_err(|e| e.to_string())?;
    let df = s
        .read()
        .format("image")
        .load(vec![dir.display().to_string()]);
    block_on(df.create_or_replace_temp_view("t")).map_err(|e| e.to_string())?;
    let df = block_on(s.sql(sql)).map_err(|e| e.to_string())?;
    block_on(df.collect()).map_err(|e| e.to_string())
}

#[test]
fn a_count_does_not_decode_what_would_not_fit() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..4 {
        std::fs::write(dir.path().join(format!("f{i}.bmp")), rle_bmp(4096, 4096)).unwrap();
    }
    let batches = query(dir.path(), "32m", "SELECT count(*) FROM t").unwrap();
    let n = batches[0]
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>()
        .value(0);
    assert_eq!(n, 4);
    // The pixels are still refused, as the memory error, when a query needs them.
    let e = query(dir.path(), "32m", "SELECT sum(image.width) FROM t").unwrap_err();
    assert!(e.contains("UNABLE_TO_ACQUIRE_MEMORY"), "{e}");
}

/// 24 files of 12 megapixels reserve 72 MB each: a scan whose reservation does not fit beside the ones in flight
/// waits for one to end instead of failing (review of 9452dfa21, P2-1).
#[test]
fn a_folder_of_ordinary_images_waits_for_a_reservation() {
    let dir = tempfile::tempdir().unwrap();
    for i in 0..24 {
        std::fs::write(dir.path().join(format!("f{i:02}.bmp")), rle_bmp(4000, 3000)).unwrap();
    }
    let sql = "SELECT count(image.width), sum(image.width) FROM t";
    let batches = query(dir.path(), "300m", sql).unwrap_or_else(|e| panic!("{e}"));
    let value = |i: usize| {
        batches[0]
            .column(i)
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0)
    };
    // Every file decoded: an invalid row would have width -1.
    assert_eq!((value(0), value(1)), (24, 24 * 4000));
}
