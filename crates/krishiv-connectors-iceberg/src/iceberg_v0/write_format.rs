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
//!   none). ORC has `write.orc.compression-codec` (`zlib`; `none`, `snappy`,
//!   `lz4`, `zstd`), `write.orc.compression-strategy` (`speed`;
//!   `compression`) and `write.orc.stripe-size-bytes` (64 MiB), each falling
//!   back to its `orc.*` key as `ORC.WriteBuilder` does.
//!   `write.orc.block-size-bytes` and `write.orc.vectorized.batch-size` are
//!   checked but not applied: Krishiv pads no stripe to a block and has its
//!   own batches. The bloom-filter properties are checked and not applied:
//!   no bloom filter is written, as for Parquet.
//! - **Position delete files:** `write.delete.format.default`, else the data
//!   files' format. Each `write.delete.{parquet,avro,orc}.*` key
//!   overrides its data key, one by one as `SparkWriteConf` does (Java's
//!   `Avro.deleteContext` alone would ignore a level without a codec).
//!
//! The `lzo` and `brotli` codecs of ORC are refused: Krishiv does not write them.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::spec::DataFileFormat;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::{
    Encoder, FileFormat as _, FormatOptions, IcebergAvroCodec, IcebergOrcCodec, IcebergOrcOptions,
    IoContext, iceberg_avro_encoder, iceberg_orc_encoder,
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
/// Each ORC property with the ORC library's own key, read when it is not set.
const ORC_CODEC: [&str; 2] = ["write.orc.compression-codec", "orc.compress"];
const ORC_STRATEGY: [&str; 2] = ["write.orc.compression-strategy", "orc.compression.strategy"];
const ORC_STRIPE: [&str; 2] = ["write.orc.stripe-size-bytes", "orc.stripe.size"];
const ORC_BLOCK: [&str; 2] = ["write.orc.block-size-bytes", "orc.block.size"];
const ORC_BATCH: &str = "write.orc.vectorized.batch-size";
const ORC_BLOOM_FPP: [&str; 2] = ["write.orc.bloom.filter.fpp", "orc.bloom.filter.fpp"];
/// `ORC_STRIPE_SIZE_BYTES_DEFAULT`, 64 MiB.
const ORC_STRIPE_DEFAULT: i64 = 64 * 1024 * 1024;
/// `write.delete.orc.<name>` overrides `write.orc.<name>` for these names.
const DELETE_ORC_NAMES: [&str; 5] = [
    "compression-codec",
    "compression-strategy",
    "stripe-size-bytes",
    "block-size-bytes",
    "vectorized.batch-size",
];

/// The format and settings of the files of one write.
#[derive(Debug, Clone)]
pub(super) enum WriteFormat {
    /// Parquet with these options.
    Parquet(Box<FormatOptions>),
    /// Avro with this codec.
    Avro(IcebergAvroCodec),
    /// ORC with these options.
    Orc(IcebergOrcOptions),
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
            "orc" => Ok(Self::Orc(orc_options(props)?)),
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
            "orc" => Ok(Self::Orc(orc_options(&orc_delete_properties(props))?)),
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
            Self::Orc(_) => "orc",
        }
    }

    /// The format a manifest entry names.
    pub(super) fn data_file_format(&self) -> DataFileFormat {
        match self {
            Self::Parquet(_) => DataFileFormat::Parquet,
            Self::Avro(_) => DataFileFormat::Avro,
            Self::Orc(_) => DataFileFormat::Orc,
        }
    }

    /// Whether files record column counts and bounds: Java's Avro writer
    /// records the row count alone.
    pub(super) fn has_metrics(&self) -> bool {
        !matches!(self, Self::Avro(_))
    }

    /// The schema of files of rows of `schema` when it leaves columns out: Java's Parquet and
    /// ORC writers have no column for an `unknown` one, its Avro writer has one of type `null`.
    pub(super) fn stored(
        &self,
        schema: &arrow_schema::SchemaRef,
    ) -> Option<arrow_schema::SchemaRef> {
        match self {
            Self::Parquet(_) | Self::Orc(_) => without_unknown(schema),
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
            Self::Parquet(o) => {
                refuse_without_leaves(schema, "Parquet", true)?;
                ParquetFormat
                    .check_write(schema, o)
                    .map_err(|e| e.into_error(what))
            }
            Self::Avro(codec) => {
                refuse_spatial(schema, "Avro")?;
                iceberg_avro_encoder(schema, *codec, &[], "").map(drop)
            }
            Self::Orc(options) => {
                refuse_spatial(schema, "ORC")?;
                refuse_without_leaves(schema, "ORC", false)?;
                iceberg_orc_encoder(schema, *options, &[]).map(drop)
            }
        }
    }

    /// An encoder of one file of rows of `schema`. `seed` is unique to the
    /// file; `properties` go into an Avro header or
    /// an ORC footer; `what` names the file in an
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
            Self::Orc(options) => iceberg_orc_encoder(schema, *options, properties),
        }
    }
}

/// Java accepts a table with a geometry or geography column in `format` and fails its writes too.
fn refuse_spatial(schema: &arrow_schema::Schema, format: &str) -> Result<(), KrishivError> {
    let spatial = |f: &&arrow_schema::FieldRef| holds_spatial(f.data_type());
    match schema.fields().iter().find(spatial) {
        Some(f) => Err(unsupported(format!(
            "writing the geometry or geography column {} as an Iceberg {format} file",
            f.name()
        ))),
        None => Ok(()),
    }
}

/// Refuses what Java's writers fail on once the `unknown` columns are left out of `schema`: in Parquet
/// (`groups`) a group of no fields, the file's own or a struct's ("Cannot write a schema with an empty
/// group"); in both formats a list or map of `unknown` values; in ORC a file with columns but no field
/// other than structs without any ("ORC schema does not contain Iceberg IDs").
fn refuse_without_leaves(
    schema: &arrow_schema::Schema,
    format: &str,
    groups: bool,
) -> Result<(), KrishivError> {
    use arrow_schema::DataType as A;
    fn refused(t: &A, groups: bool) -> bool {
        match t {
            A::Null => true,
            A::Struct(c) => {
                (groups && c.is_empty()) || c.iter().any(|f| refused(f.data_type(), groups))
            }
            A::List(f) | A::LargeList(f) | A::Map(f, _) => refused(f.data_type(), groups),
            _ => false,
        }
    }
    fn bare(t: &A) -> bool {
        matches!(t, A::Struct(c) if c.iter().all(|f| bare(f.data_type())))
    }
    let fields = schema.fields();
    if groups && fields.is_empty() {
        return Err(unsupported(format!(
            "writing an Iceberg {format} file of a table whose columns are all VOID: the file would have no column"
        )));
    }
    let all_bare = !groups && fields.iter().all(|f| bare(f.data_type()));
    match fields
        .iter()
        .find(|f| all_bare || refused(f.data_type(), groups))
    {
        Some(f) => Err(unsupported(format!(
            "writing the column {} as an Iceberg {format} file: without its VOID values nothing of it is left to store",
            f.name()
        ))),
        None => Ok(()),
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

/// The properties an ORC delete file's settings are read from.
fn orc_delete_properties(props: &HashMap<String, String>) -> HashMap<String, String> {
    let mut own = props.clone();
    for name in DELETE_ORC_NAMES {
        if let Some(value) = props.get(&format!("write.delete.orc.{name}")) {
            own.insert(format!("write.orc.{name}"), value.clone());
        }
    }
    own
}

fn orc_options(props: &HashMap<String, String>) -> Result<IcebergOrcOptions, KrishivError> {
    let get = |keys: &[&str]| keys.iter().find_map(|k| props.get(*k)).map(String::as_str);
    let refused = |what: String| unsupported(format!("writing Iceberg ORC files: {what}"));
    let positive = |keys: &[&str], max: i64, default: i64, what: &str| match get(keys) {
        None => Ok(default),
        Some(v) => v
            .parse::<i64>()
            .ok()
            .filter(|n| (1..=max).contains(n))
            .ok_or_else(|| refused(format!("{what} must be > 0, not {v:?}"))),
    };
    let stripe = positive(&ORC_STRIPE, i64::MAX, ORC_STRIPE_DEFAULT, "Stripe size")?;
    // Only checked (module docs).
    positive(&ORC_BLOCK, i64::MAX, 1, "Block size")?;
    positive(&[ORC_BATCH], i32::MAX.into(), 1, "VectorizedRow batch size")?;
    if let Some(fpp) = get(&ORC_BLOOM_FPP)
        && !fpp.parse::<f64>().is_ok_and(|p| p > 0.0 && p < 1.0)
    {
        return Err(refused(format!(
            "Bloom filter fpp must be > 0.0 and < 1.0, not {fpp:?}"
        )));
    }
    let strategy = get(&ORC_STRATEGY).unwrap_or("speed");
    let small = match strategy.to_ascii_lowercase().as_str() {
        "speed" => false,
        "compression" => true,
        _ => {
            return Err(refused(format!(
                "Unsupported compression strategy: {strategy}"
            )));
        }
    };
    let codec = get(&ORC_CODEC).unwrap_or("zlib");
    let codec = match codec.to_ascii_lowercase().as_str() {
        "none" => IcebergOrcCodec::None,
        "zlib" => IcebergOrcCodec::Zlib { small },
        "snappy" => IcebergOrcCodec::Snappy,
        "lz4" => IcebergOrcCodec::Lz4,
        "zstd" => IcebergOrcCodec::Zstd,
        // `lzo` and `brotli` are Java's too (module docs).
        _ => return Err(refused(format!("Unsupported compression codec: {codec}"))),
    };
    Ok(IcebergOrcOptions {
        codec,
        stripe_bytes: usize::try_from(stripe).unwrap_or(usize::MAX),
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
            other => panic!("{}", other.extension()),
        }
    }

    fn orc(f: &WriteFormat) -> IcebergOrcOptions {
        match f {
            WriteFormat::Orc(o) => *o,
            other => panic!("{}", other.extension()),
        }
    }

    #[test]
    fn orc_settings_of_data_files() {
        use IcebergOrcCodec::{Lz4, None, Snappy, Zlib, Zstd};
        let fast = Zlib { small: false };
        for (kv, codec, stripe_bytes) in [
            (vec![], fast, 64 << 20),
            (
                vec![("write.orc.compression-codec", "ZSTD")],
                Zstd,
                64 << 20,
            ),
            (
                vec![("write.orc.compression-codec", "none")],
                None,
                64 << 20,
            ),
            (vec![("orc.compress", "LZ4")], Lz4, 64 << 20),
            (
                vec![
                    ("orc.compress", "lz4"),
                    ("write.orc.compression-codec", "snappy"),
                ],
                Snappy,
                64 << 20,
            ),
            (
                vec![("write.orc.compression-strategy", "Compression")],
                Zlib { small: true },
                64 << 20,
            ),
            (vec![("orc.stripe.size", "4096")], fast, 4096),
            (
                vec![
                    ("orc.stripe.size", "4096"),
                    ("write.orc.stripe-size-bytes", "8192"),
                ],
                fast,
                8192,
            ),
            // Checked, not applied.
            (
                vec![
                    ("write.orc.block-size-bytes", "1"),
                    ("write.orc.vectorized.batch-size", "1"),
                    ("write.orc.bloom.filter.columns", "a"),
                    ("write.orc.bloom.filter.fpp", "0.5"),
                ],
                fast,
                64 << 20,
            ),
        ] {
            let mut p = props(&kv);
            p.insert(FILE_FORMAT.to_owned(), "ORC".to_owned());
            let f = WriteFormat::of_data(&p).unwrap();
            assert_eq!((f.extension(), f.has_metrics()), ("orc", true));
            let want = IcebergOrcOptions {
                codec,
                stripe_bytes,
            };
            assert_eq!(orc(&f), want, "{kv:?}");
        }
        for (k, v) in [
            ("write.orc.compression-codec", "lzo"),
            ("write.orc.compression-codec", "brotli"),
            ("write.orc.compression-codec", "gzip"),
            ("write.orc.compression-strategy", "best"),
            ("write.orc.stripe-size-bytes", "0"),
            ("write.orc.block-size-bytes", "-1"),
            ("write.orc.vectorized.batch-size", "3000000000"),
            ("write.orc.bloom.filter.fpp", "1.0"),
        ] {
            let e = WriteFormat::of_data(&props(&[(FILE_FORMAT, "orc"), (k, v)])).unwrap_err();
            let class = ErrorClass::KrishivUnsupportedFeature;
            assert_eq!(e.error_class(), class, "{k}={v}: {e}");
        }
    }

    #[test]
    fn orc_delete_keys_override_data_keys_one_by_one() {
        let data = [
            (FILE_FORMAT, "orc"),
            ("write.orc.compression-codec", "zstd"),
            ("write.orc.stripe-size-bytes", "4096"),
        ];
        let of = |more: &[(&str, &str)]| {
            let all = [&data[..], more].concat();
            let o = orc(&WriteFormat::of_deletes(&props(&all)).unwrap());
            (o.codec, o.stripe_bytes)
        };
        assert_eq!(of(&[]), (IcebergOrcCodec::Zstd, 4096));
        assert_eq!(
            of(&[("write.delete.orc.compression-codec", "snappy")]),
            (IcebergOrcCodec::Snappy, 4096)
        );
        assert_eq!(
            of(&[("write.delete.orc.stripe-size-bytes", "77")]),
            (IcebergOrcCodec::Zstd, 77)
        );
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
            (FILE_FORMAT, "puffin"),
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
        assert_eq!(of(&[(DELETE_FILE_FORMAT, "orc")]).extension(), "orc");
        assert!(WriteFormat::of_deletes(&props(&[(DELETE_FILE_FORMAT, "puffin")])).is_err());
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
