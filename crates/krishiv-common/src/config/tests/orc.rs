// SPDX-License-Identifier: Apache-2.0
//! The ORC writer's config entry: its default, parsing and aliases.

use super::*;

#[test]
fn the_orc_codec_parses_and_defaults() {
    let mut c = Config::new();
    let codec = |c: &Config| {
        c.get(&ORC_COMPRESSION_CODEC)
            .and_then(ConfigValue::as_str)
            .map(str::to_owned)
    };
    assert_eq!(codec(&c).as_deref(), Some("zstd"));
    c.set("spark.sql.orc.compression.codec", "ZLIB").unwrap();
    assert_eq!(codec(&c).as_deref(), Some("zlib"));
    c.set("krishiv.sql.orc.compression.codec", "none").unwrap();
    assert_eq!(codec(&c).as_deref(), Some("none"));
    assert!(c.set("spark.sql.orc.compression.codec", "gzip").is_err());
}
