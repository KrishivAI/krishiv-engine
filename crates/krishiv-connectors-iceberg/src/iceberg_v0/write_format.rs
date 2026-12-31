// SPDX-License-Identifier: Apache-2.0
//! The format a write gives its files, from the table's properties as Java's
//! `SparkWriteConf` and the formats' `WriteBuilder`s (apache-iceberg 1.12.0)
//! read them:
//!
//! - **Data files:** `write.format.default` (`parquet`), any case. Parquet has
//!   its settings from [`parquet_options`]. Avro has
//!   `write.avro.compression-codec` (`gzip`; `uncompressed`, `snappy`,
//!   `zstd`, any case; otherwise "Unsupported compression codec: " + codec)
//!   and `write.avro.compression-level` (gzip 9, zstd 1; the others have
//!   none).
//! - **Position delete files:** `write.delete.format.default`, else the data
//!   files' format. Each `write.delete.parquet.*` and `write.delete.avro.*` key
//!   overrides its data key, one by one as `SparkWriteConf` does (Java's
//!   `Avro.deleteContext` alone would ignore a level without a codec).
//!
//! ORC is refused: Krishiv has no ORC writer yet.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::DataFileFormat;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    Encoder, FileFormat as _, FormatOptions, IcebergAvroCodec, IoContext, iceberg_avro_encoder,
};

use super::stored::{holds_spatial, without_unknown};
use super::write::parquet_options;

/// `write.format.default`.
const FILE_FORMAT: &str = "write.format.default";
/// `write.delete.format.default`.
const DELETE_FILE_FORMAT: &str = "write.delete.format.default";
const AVRO_CODEC: &str = "write.avro.compression-codec";
const AVRO_LEVEL: &str = "write.avro.compression-level";
const DELETE_AVRO_CODEC: &str = "write.delete.avro.compression-codec";
const DELETE_AVRO_LEVEL: &str = "write.delete.avro.compression-level";

/// The format and settings of the files of one write.
#[derive(Debug, Clone)]
pub(super) enum WriteFormat {
    /// Parquet with these options.
    Parquet(Box<FormatOptions>),
    /// Avro with this codec.
    Avro(IcebergAvroCodec),
}

impl WriteFormat {
    /// The format of the data files of a table with `props`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a format or codec Krishiv cannot
    /// write and a setting that is not a number.
    pub(super) fn of_data(props: &HashMap<String, String>) -> Result<Self, KrishivError> {
        let format = props.get(FILE_FORMAT).map_or("parquet", String::as_str);
        match format.to_ascii_lowercase().as_str() {
            "parquet" => Ok(Self::Parquet(Box::new(parquet_options(props)?))),
            "avro" => Ok(Self::Avro(avro_codec(props)?)),
            _ => Err(unsupported(format!(
                "writing Iceberg {format} data files ({FILE_FORMAT})"
            ))),
        }
    }

    /// The format of the position delete files of a table with `props`.
    ///
    /// # Errors
    /// As [`Self::of_data`].
    pub(super) fn of_deletes(props: &HashMap<String, String>) -> Result<Self, KrishivError> {
        let (key, format) = [DELETE_FILE_FORMAT, FILE_FORMAT]
            .into_iter()
            .find_map(|k| Some((k, props.get(k)?.as_str())))
            .unwrap_or((FILE_FORMAT, "parquet"));
        match format.to_ascii_lowercase().as_str() {
            "parquet" => Self::parquet_deletes(props),
            "avro" => Ok(Self::Avro(avro_codec(&avro_delete_properties(props))?)),
            _ => Err(unsupported(format!(
                "writing Iceberg {format} position delete files ({key})"
            ))),
        }
    }

    /// Parquet position delete files, whatever format the table asks for.
    ///
    /// # Errors
    /// As [`Self::of_data`].
    pub(super) fn parquet_deletes(props: &HashMap<String, String>) -> Result<Self, KrishivError> {
        let mut own = props.clone();
        for (k, v) in props {
            if let Some(rest) = k.strip_prefix("write.delete.parquet.") {
                own.insert(format!("write.parquet.{rest}"), v.clone());
            }
        }
        Ok(Self::Parquet(Box::new(parquet_options(&own)?)))
    }

    /// The suffix of a file's name, without the dot.
    pub(super) fn extension(&self) -> &'static str {
        match self {
            Self::Parquet(_) => "parquet",
            Self::Avro(_) => "avro",
        }
    }

    /// The format a manifest entry names.
    pub(super) fn data_file_format(&self) -> DataFileFormat {
        match self {
            Self::Parquet(_) => DataFileFormat::Parquet,
            Self::Avro(_) => DataFileFormat::Avro,
        }
    }

    /// Whether files record column counts and bounds: Java's Avro writer
    /// records the row count alone.
    pub(super) fn has_metrics(&self) -> bool {
        matches!(self, Self::Parquet(_))
    }

    /// The schema of files of rows of `schema` when it leaves columns out: Java's Parquet
    /// writer has no column for an `unknown` one, its Avro writer has one of type `null`.
    pub(super) fn stored(
        &self,
        schema: &arrow_schema::SchemaRef,
    ) -> Option<arrow_schema::SchemaRef> {
        match self {
            Self::Parquet(_) => without_unknown(schema),
            Self::Avro(_) => None,
        }
    }

    /// Refuses a file schema this format cannot hold, before any file is
    /// opened. `what` names the table in the error.
    ///
    /// # Errors
    /// The encoder's.
    pub(super) fn check(
        &self,
        schema: &arrow_schema::SchemaRef,
        what: &str,
    ) -> Result<(), KrishivError> {
        match self {
            Self::Parquet(o) => ParquetFormat
                .check_write(schema, o)
                .map_err(|e| e.into_error(what)),
            Self::Avro(codec) => {
                // Java accepts such a table and fails its writes too.
                if let Some(f) = schema
                    .fields()
                    .iter()
                    .find(|f| holds_spatial(f.data_type()))
                {
                    return Err(unsupported(format!(
                        "writing the geometry or geography column {} as an Iceberg Avro file",
                        f.name()
                    )));
                }
                iceberg_avro_encoder(schema, *codec, &[], "").map(drop)
            }
        }
    }

    /// An encoder of one file of rows of `schema`. `seed` is unique to the
    /// file; `properties` go into an Avro header; `what` names the file in an
    /// error.
    ///
    /// # Errors
    /// The encoder's.
    pub(super) async fn encoder(
        &self,
        io: &IoContext,
        schema: &arrow_schema::SchemaRef,
        seed: String,
        properties: &[(&str, &str)],
        what: &str,
    ) -> Result<Box<dyn Encoder>, KrishivError> {
        match self {
            Self::Parquet(o) => ParquetFormat
                .writer(
                    io,
                    Arc::clone(schema),
                    &o.as_ref().clone().with_write_seed(seed),
                )
                .await
                .map_err(|e| e.into_error(what)),
            Self::Avro(codec) => iceberg_avro_encoder(schema, *codec, properties, &seed),
        }
    }
}

/// The properties an Avro delete file's codec is read from.
fn avro_delete_properties(props: &HashMap<String, String>) -> HashMap<String, String> {
    let mut own = props.clone();
    for (delete, data) in [
        (DELETE_AVRO_CODEC, AVRO_CODEC),
        (DELETE_AVRO_LEVEL, AVRO_LEVEL),
    ] {
        if let Some(value) = props.get(delete) {
            own.insert(data.to_owned(), value.clone());
        }
    }
    own
}

fn avro_codec(props: &HashMap<String, String>) -> Result<IcebergAvroCodec, KrishivError> {
    let codec = props.get(AVRO_CODEC).map_or("gzip", String::as_str);
    let level = |default: i32, allowed: std::ops::RangeInclusive<i32>| match props.get(AVRO_LEVEL) {
        None => Ok(default),
        Some(v) => v
            .parse::<i32>()
            .ok()
            .filter(|n| allowed.contains(n))
            .ok_or_else(|| {
                unsupported(format!(
                    "writing an Iceberg table whose {AVRO_LEVEL} is {v:?}, not a level of {codec}"
                ))
            }),
    };
    Ok(match codec.to_ascii_lowercase().as_str() {
        "uncompressed" => IcebergAvroCodec::Uncompressed,
        "snappy" => IcebergAvroCodec::Snappy,
        // Java's `Deflater` takes -1 for its own default, which is 6.
        "gzip" => IcebergAvroCodec::Gzip(match level(9, -1..=9)? {
            -1 => 6,
            n => u8::try_from(n).unwrap_or(9),
        }),
        "zstd" => IcebergAvroCodec::Zstd(level(1, -(1 << 17)..=22)?),
        _ => {
            return Err(unsupported(format!(
                "writing Iceberg Avro files: Unsupported compression codec: {codec}"
            )));
        }
    })
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn props(kv: &[(&str, &str)]) -> HashMap<String, String> {
        kv.iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    fn codec(f: &WriteFormat) -> IcebergAvroCodec {
        match f {
            WriteFormat::Avro(c) => *c,
            WriteFormat::Parquet(_) => panic!("Parquet"),
        }
    }

    #[test]
    fn avro_codecs_and_levels_of_data_files() {
        use IcebergAvroCodec::{Gzip, Snappy, Uncompressed, Zstd};
        for (kv, want) in [
            (vec![], Gzip(9)),
            (vec![(AVRO_LEVEL, "3")], Gzip(3)),
            (vec![(AVRO_LEVEL, "-1")], Gzip(6)),
            (vec![(AVRO_CODEC, "ZSTD")], Zstd(1)),
            (vec![(AVRO_CODEC, "zstd"), (AVRO_LEVEL, "7")], Zstd(7)),
            (vec![(AVRO_CODEC, "snappy"), (AVRO_LEVEL, "7")], Snappy),
            (vec![(AVRO_CODEC, "uncompressed")], Uncompressed),
        ] {
            let mut p = props(&kv);
            p.insert(FILE_FORMAT.to_owned(), "AVRO".to_owned());
            let f = WriteFormat::of_data(&p).unwrap();
            assert_eq!((codec(&f), f.extension()), (want, "avro"), "{kv:?}");
        }
        for (k, v) in [
            (AVRO_CODEC, "lz4"),
            (AVRO_LEVEL, "ten"),
            (AVRO_LEVEL, "10"),
            (FILE_FORMAT, "orc"),
        ] {
            let mut p = props(&[(FILE_FORMAT, "avro")]);
            p.insert(k.to_owned(), v.to_owned());
            let e = WriteFormat::of_data(&p).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{k}={v}: {e}"
            );
        }
    }

    #[test]
    fn delete_files_follow_the_data_files_unless_told() {
        use IcebergAvroCodec::{Gzip, Snappy, Zstd};
        let of = |kv: &[(&str, &str)]| WriteFormat::of_deletes(&props(kv)).unwrap();
        assert_eq!(of(&[]).extension(), "parquet");
        assert_eq!(codec(&of(&[(FILE_FORMAT, "avro")])), Gzip(9));
        assert_eq!(codec(&of(&[(DELETE_FILE_FORMAT, "avro")])), Gzip(9));
        let parquet = of(&[(FILE_FORMAT, "avro"), (DELETE_FILE_FORMAT, "parquet")]);
        assert_eq!(parquet.extension(), "parquet");
        let avro = (DELETE_FILE_FORMAT, "avro");
        let data = [avro, (AVRO_CODEC, "zstd"), (AVRO_LEVEL, "5")];
        assert_eq!(codec(&of(&data)), Zstd(5));
        // The codec and the level fall back to the data files' one by one.
        let level = [&data[..], &[(DELETE_AVRO_LEVEL, "2")]].concat();
        assert_eq!(codec(&of(&level)), Zstd(2));
        let own_codec = [&data[..], &[(DELETE_AVRO_CODEC, "gzip")]].concat();
        assert_eq!(codec(&of(&own_codec)), Gzip(5));
        let both = [&level[..], &[(DELETE_AVRO_CODEC, "gzip")]].concat();
        assert_eq!(codec(&of(&both)), Gzip(2));
        let snappy = [&data[..], &[(DELETE_AVRO_CODEC, "snappy")]].concat();
        assert_eq!(codec(&of(&snappy)), Snappy);
        assert!(WriteFormat::of_deletes(&props(&[(DELETE_FILE_FORMAT, "orc")])).is_err());
    }

    #[test]
    fn delete_parquet_keys_override_data_keys() {
        // The data key alone would be refused.
        let p = props(&[
            ("write.parquet.compression-codec", "lzo"),
            ("write.delete.parquet.compression-codec", "zstd"),
        ]);
        assert!(WriteFormat::of_data(&p).is_err());
        assert!(WriteFormat::parquet_deletes(&p).is_ok());
        assert!(WriteFormat::of_deletes(&p).is_ok());
    }
}
