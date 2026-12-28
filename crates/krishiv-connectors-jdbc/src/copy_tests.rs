// SPDX-License-Identifier: Apache-2.0
//! Tests of the `COPY` framing.

use super::*;

type Rows = Vec<Vec<Option<Vec<u8>>>>;

fn header() -> Vec<u8> {
    let mut bytes = SIGNATURE.to_vec();
    bytes.extend_from_slice(&[0; 8]);
    bytes
}

fn tuple(fields: &[Option<&[u8]>]) -> Vec<u8> {
    let mut bytes = i16::try_from(fields.len()).unwrap().to_be_bytes().to_vec();
    for field in fields {
        match field {
            None => bytes.extend_from_slice(&(-1_i32).to_be_bytes()),
            Some(value) => {
                bytes.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
                bytes.extend_from_slice(value);
            }
        }
    }
    bytes
}

fn stream() -> Vec<u8> {
    let mut bytes = header();
    bytes.extend(tuple(&[Some(b"ab"), None]));
    bytes.extend(tuple(&[Some(b""), Some(b"c")]));
    bytes.extend_from_slice(&(-1_i16).to_be_bytes());
    bytes
}

fn read(columns: usize, max_row: usize, chunks: &[&[u8]]) -> Result<Rows, CopyError> {
    let mut copy = CopyRows::new(columns, max_row);
    let mut rows = Rows::new();
    for chunk in chunks {
        copy.push(chunk, |row| {
            rows.push(
                (0..row.len())
                    .map(|i| row.field(i).map(<[u8]>::to_vec))
                    .collect(),
            );
            Ok::<_, CopyError>(())
        })?;
    }
    copy.finish()?;
    Ok(rows)
}

fn expected() -> Rows {
    vec![
        vec![Some(b"ab".to_vec()), None],
        vec![Some(Vec::new()), Some(b"c".to_vec())],
    ]
}

#[test]
fn reads_rows_however_the_stream_is_cut() {
    let bytes = stream();
    assert_eq!(read(2, 64, &[&bytes]), Ok(expected()));
    for cut in 0..bytes.len() {
        let (a, b) = bytes.split_at(cut);
        assert_eq!(read(2, 64, &[a, b]), Ok(expected()), "cut at {cut}");
    }
    let single: Vec<&[u8]> = bytes.chunks(1).collect();
    assert_eq!(read(2, 64, &single), Ok(expected()));
}

#[test]
fn a_stream_without_its_trailer_is_truncated() {
    let bytes = stream();
    for length in 0..bytes.len() {
        let part = bytes.get(..length).unwrap();
        assert_eq!(read(2, 64, &[part]), Err(CopyError::Truncated), "{length}");
    }
}

#[test]
fn refuses_what_is_not_a_binary_copy() {
    assert_eq!(read(1, 64, &[b"1\tab\n"]), Err(CopyError::Signature));
    let mut flags = header();
    flags[SIGNATURE.len() + 1] = 1;
    assert_eq!(read(1, 64, &[&flags]), Err(CopyError::Flags));
}

#[test]
fn refuses_impossible_counts_and_lengths() {
    let mut wrong_count = header();
    wrong_count.extend(tuple(&[None, None]));
    assert_eq!(read(1, 64, &[&wrong_count]), Err(CopyError::Malformed));

    let mut negative = header();
    negative.extend_from_slice(&1_i16.to_be_bytes());
    negative.extend_from_slice(&(-2_i32).to_be_bytes());
    assert_eq!(read(1, 64, &[&negative]), Err(CopyError::Malformed));

    let mut after = stream();
    after.push(0);
    assert_eq!(read(2, 64, &[&after]), Err(CopyError::AfterEnd));
}

#[test]
fn a_row_over_the_limit_is_refused_before_it_arrives() {
    let mut bytes = header();
    bytes.extend_from_slice(&1_i16.to_be_bytes());
    bytes.extend_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(read(1, 64, &[&bytes]), Err(CopyError::RowTooLong(64)));

    let mut long = header();
    long.extend(tuple(&[Some(&[7; 40]), Some(&[7; 40])]));
    assert_eq!(read(2, 64, &[&long]), Err(CopyError::RowTooLong(64)));
}

#[test]
fn the_row_limit_does_not_count_the_header() {
    let mut bytes = b"PGCOPY\n\xff\r\n\0".to_vec();
    bytes.extend([0; 8]);
    bytes.extend((-1_i16).to_be_bytes());
    let (start, end) = bytes.split_at(12);
    assert!(read(1, 8, &[&bytes]).is_ok());
    assert!(read(1, 8, &[start, end]).is_ok());
}
