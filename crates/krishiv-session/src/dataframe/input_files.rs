// SPDX-License-Identifier: Apache-2.0
//! `DataFrame::input_files`, Spark's `Dataset.inputFiles`.

use krishiv_common::error::KrishivError;

use super::DataFrame;

impl DataFrame {
    /// The URIs of the files this frame reads, each once (Spark's `inputFiles`): `file:///dir/f`
    /// for a local file. The files are listed, not read, and no filter prunes them.
    ///
    /// A cached subplan has no files, as in Spark. The files of Iceberg and Delta tables are not
    /// listed; those of a subquery's scans are (Spark leaves them out).
    ///
    /// ```
    /// # let s = krishiv_session::Session::new()?;
    /// let df = futures::executor::block_on(s.sql("SELECT 1 AS a"))?;
    /// assert!(futures::executor::block_on(df.input_files())?.is_empty());
    /// # Ok::<(), krishiv_common::error::KrishivError>(())
    /// ```
    ///
    /// # Errors
    /// Analysis errors, a listing that fails, and `KRISHIV_INSUFFICIENT_PERMISSIONS` without
    /// `Select` on what the plan reads, or on what a definer view in it reads.
    pub async fn input_files(&self) -> Result<Vec<String>, KrishivError> {
        let df = self.clone();
        self.session
            .on_executor(async move {
                let a = df.analysis().await?;
                // The paths show what a definer view reads, as an explain does.
                df.session
                    .authorize_shown_definer_reads(&a.analyzed)
                    .await?;
                df.session.register_pending_caches().await;
                let (substituted, _lease) = df.cache_shown(&a)?;
                let shown = substituted.as_ref().unwrap_or(&a.analyzed);
                a.env.catalog.input_files(shown.plan.root()).await
            })
            .await
    }
}
