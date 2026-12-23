// SPDX-License-Identifier: Apache-2.0
//! The canonical encoding of a scan's variant requests (version 16).

use super::Encoder;

impl Encoder<'_, '_> {
    /// The variant extractions pushed into a scan (design 0.4-VS1 §3):
    /// column path, then per field its kind, path, exact type, strictness
    /// and time zone. Kept out of line so the plan encoder's frame stays
    /// small.
    #[inline(never)]
    pub(super) fn variant_requests(&mut self, requests: &[krishiv_io::VariantRequest]) {
        self.len(requests.len());
        for r in requests {
            self.len(r.column.0.len());
            r.column.0.iter().for_each(|p| self.str(p));
            self.len(r.fields.len());
            for f in &r.fields {
                match &f.kind {
                    krishiv_io::VariantFieldKind::Value => self.u8(0),
                    krishiv_io::VariantFieldKind::CastErrorFor(sibling) => {
                        self.u8(1);
                        self.str(sibling);
                    }
                    // A kind added later: its full `Debug` form, under a tag
                    // no named kind uses, so no two kinds share bytes.
                    other => {
                        self.u8(u8::MAX);
                        self.str(&format!("{other:?}"));
                    }
                }
                self.str(&f.path);
                self.lossless_type(&f.data_type);
                self.bool(f.fail_on_error);
                self.str(&f.time_zone);
            }
        }
    }
}
