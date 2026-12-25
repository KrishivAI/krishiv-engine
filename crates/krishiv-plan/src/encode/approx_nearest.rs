// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a scan's `APPROX_NEAREST` hint (version 17).

use super::Encoder;
use crate::plan::ApproxNearest;

impl Encoder<'_, '_> {
    /// What the plan asks of a scan's source besides columns: its variant
    /// fields, then the `APPROX_NEAREST` hint.
    #[inline(never)]
    pub(super) fn scan_requests(
        &mut self,
        variants: &[krishiv_io::VariantRequest],
        hint: Option<ApproxNearest>,
    ) {
        self.variant_requests(variants);
        self.approx_nearest(hint);
    }

    /// The hint, and the recall it asks for: a hinted read may miss rows, so
    /// it never shares a plan with an exact one. Kept out of line so the
    /// plan encoder's frame stays small.
    #[inline(never)]
    fn approx_nearest(&mut self, hint: Option<ApproxNearest>) {
        let Some(hint) = hint else {
            return self.u8(0);
        };
        match hint.recall() {
            None => self.u8(1),
            Some(recall) => {
                self.u8(2);
                self.put(&recall.to_bits().to_le_bytes());
            }
        }
    }
}
