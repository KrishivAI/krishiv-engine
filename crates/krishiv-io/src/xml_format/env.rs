// SPDX-License-Identifier: Apache-2.0
//! The session settings the XML reader reads, from the format options.

use std::sync::Arc;

use krishiv_kernels::datetime::{resolve_zone, zone_id};

use crate::error::{FormatError, FormatResult};
use crate::options::FormatOptions;
use crate::xml::XmlEnv;

/// The reader's environment under the options `o` (`timeZone`, the legacy
/// time parser policy).
pub(crate) fn env(o: &FormatOptions) -> FormatResult<XmlEnv> {
    let configured = o.str("timeZone").unwrap_or("UTC");
    let rules = resolve_zone(configured).map_err(FormatError::Other)?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .unwrap_or(0);
    Ok(XmlEnv {
        time_zone: Arc::new(rules),
        time_zone_name: Arc::from(zone_id(configured).as_ref()),
        binary_style: {
            let style = o.str("binaryOutputStyle").unwrap_or("HEX_DISCRETE");
            krishiv_kernels::binary_style::BinaryStyle::from_name(style).ok_or_else(|| {
                FormatError::Other(crate::text::invalid_option(
                    "xml",
                    "binaryOutputStyle",
                    style,
                    "not a binary output style",
                ))
            })?
        },
        // The profile's `timeNanos` switch tells Spark 4.3 from 4.2.
        spark_version: if o.bool(crate::text::TIME_NANOS_CONF).unwrap_or(true) {
            krishiv_kernels::SparkVersion::V4_3
        } else {
            krishiv_kernels::SparkVersion::V4_2
        },
        legacy_time_parser: crate::text::legacy_parser(o),
        exception_time_parser: crate::text::exception_parser(o),
        query_start_micros: now,
        timestamp_write_default: if o.bool(crate::text::SECOND_OFFSETS_CONF).unwrap_or(true) {
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXXXX]"
        } else {
            "yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]"
        },
    })
}
