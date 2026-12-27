// SPDX-License-Identifier: Apache-2.0
//! The scans of Delta, Lance and registered-format tables: which reader provides one, and what a distributed
//! stage refuses.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::PhysicalPlan;
use krishiv_exec::planner::TableProvider;
use krishiv_plan::ReadSource;
use krishiv_plan::analyzer::FileMetadata;

use super::{QueryCatalog, unsupported};

impl QueryCatalog {
    /// The registered formats' reads of this query.
    pub(crate) fn formats(&self) -> &crate::table_format::QueryFormats {
        &self.scans.formats
    }

    /// The provider of the scan of `source` when it is a Delta or Lance table or one of a registered format; `None` for
    /// every other source.
    pub(super) fn lake_provider(
        &self,
        source: &ReadSource,
    ) -> Option<Result<Arc<dyn TableProvider>, KrishivError>> {
        #[cfg(feature = "delta")]
        if crate::delta::is_delta(source) {
            return Some(self.delta.provider(source));
        }
        if crate::lance::is_lance(source) {
            return Some(self.scans.lance.provider(source));
        }
        self.scans
            .formats
            .of(source)
            .map(|f| f.reads.provider(source))
    }

    /// Refuses a `plan` that reads such a table anywhere (a build side, a subquery or a shared
    /// plan included, not only the streaming pipeline): a worker cannot open the tables the
    /// session has opened, so no such stage leaves the driver.
    pub(super) fn refuse_lake_stage(&self, plan: &PhysicalPlan) -> Result<(), KrishivError> {
        #[cfg(feature = "delta")]
        if self.reads(plan, crate::delta::is_delta) {
            return Err(unsupported("a Delta scan in a distributed stage"));
        }
        if self.reads(plan, crate::lance::is_lance) {
            return Err(unsupported("a Lance scan in a distributed stage"));
        }
        if self.reads(plan, |source| self.scans.formats.of(source).is_some()) {
            return Err(unsupported(
                "a scan of a registered table format in a distributed stage",
            ));
        }
        Ok(())
    }
}

/// The hidden metadata columns of a table read through `provider`
/// (Spark: file sources; row positions only from Parquet).
pub(crate) fn file_metadata(provider: &str) -> FileMetadata {
    match provider.to_ascii_lowercase().as_str() {
        "parquet" => FileMetadata::WithRowIndex,
        "orc" | "csv" | "json" | "text" | "avro" | "xml" | "binaryfile" => FileMetadata::Basic,
        "lance" => FileMetadata::Lance,
        _ => FileMetadata::None,
    }
}
