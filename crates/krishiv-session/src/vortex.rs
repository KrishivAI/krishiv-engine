// SPDX-License-Identifier: Apache-2.0
//! Vortex files in the session (feature `vortex`, ADR 0027): `format("vortex")`, `USING vortex` and
//! `` vortex.`path` ``.
//!
//! Without the feature, `vortex` is not a data source: every use fails as an unknown one does, which
//! is what Spark does without the vortex-spark package.

use arrow_schema::Schema;
use krishiv_common::error::KrishivError;
use krishiv_io::FormatRegistry;

/// The data source name of Vortex files.
#[cfg(feature = "vortex")]
const VORTEX: &str = "vortex";

/// Whether `format` names a Vortex source this build handles.
#[cfg(feature = "vortex")]
pub(crate) fn handles(format: &str) -> bool {
    format.eq_ignore_ascii_case(VORTEX)
}

/// Whether `format` names a Vortex source this build handles.
#[cfg(not(feature = "vortex"))]
pub(crate) fn handles(_format: &str) -> bool {
    false
}

/// The file formats of a session: the built-in ones, and Vortex in a build with it.
pub(crate) fn formats() -> Result<FormatRegistry, KrishivError> {
    #[cfg_attr(
        not(feature = "vortex"),
        expect(unused_mut, reason = "only an optional format is added")
    )]
    let mut formats = FormatRegistry::with_defaults();
    #[cfg(feature = "vortex")]
    formats.register(std::sync::Arc::new(krishiv_format_vortex::VortexFormat))?;
    Ok(formats)
}

/// Refuses a table whose columns `provider` cannot store.
///
/// # Errors
/// `UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE` naming the first such column.
pub(crate) fn check_declared_schema(provider: &str, schema: &Schema) -> Result<(), KrishivError> {
    #[cfg(feature = "vortex")]
    if handles(provider) {
        use krishiv_io::FileFormat;
        let format = krishiv_format_vortex::VortexFormat;
        let options = krishiv_io::FormatOptions::defaults(format.options());
        return format
            .check_write(&std::sync::Arc::new(schema.clone()), &options)
            .map_err(|e| e.into_error(VORTEX));
    }
    krishiv_io::check_declared_schema(provider, schema)
}
