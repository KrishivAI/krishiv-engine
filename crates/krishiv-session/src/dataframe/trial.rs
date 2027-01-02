// SPDX-License-Identifier: Apache-2.0
//! Trial analysis: a `DataFrame` analysed without the audit record of a read denial. And the analysis of a streaming
//! query's start, whose rights are kept.

use std::sync::{Arc, PoisonError};

use krishiv_common::error::KrishivError;

use super::{Analysis, DataFrame};
use crate::session::WholeRefusal;

impl DataFrame {
    /// [`Self::analysis`] whose read denials write no audit record (P3 PR-14d): the
    /// caller answers a denial with an analysis of its own, which is audited. A success is
    /// the frame's ordinary analysis and is kept as one.
    pub(crate) async fn trial_analysis(&self) -> Result<Arc<Analysis>, KrishivError> {
        self.analysis_with(true, false, None, None).await
    }

    /// [`Self::trial_analysis`], whose failure in a definer view comes with the whole error the
    /// reader is not shown, for the caller that writes the refusal's audit record.
    pub(crate) async fn trial_analysis_for_record(
        &self,
    ) -> Result<Arc<Analysis>, Box<(KrishivError, Option<KrishivError>)>> {
        let slot = WholeRefusal::default();
        let trial = self.analysis_with(true, false, Some(&slot), None).await;
        trial.map_err(|shown| {
            let whole = slot.lock().unwrap_or_else(PoisonError::into_inner).take();
            // Only the error the analysis failed with: one it went on after is another refusal's.
            let whole = whole.filter(|w| {
                w.clone().redacted().without_pending_site().to_string() == shown.to_string()
            });
            Box::new((shown, whole))
        })
    }

    /// An analysis made now, whatever the frame keeps, that asks the session's policy through `rights`.
    #[cfg(feature = "streaming")]
    pub(crate) async fn recorded_analysis(
        &self,
        rights: &Arc<crate::access::RecordingPolicy>,
    ) -> Result<Arc<Analysis>, KrishivError> {
        let policy = Arc::clone(rights) as Arc<dyn krishiv_plan::analyzer::AccessPolicy>;
        self.analysis_with(false, false, None, Some(&policy)).await
    }
}
