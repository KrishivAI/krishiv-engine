// SPDX-License-Identifier: Apache-2.0
//! The streaming clauses of Spark's grammar after a relation, which only a pipeline statement takes.

use super::*;

impl Parser<'_> {
    /// Refuses the `CHANGES FROM` and `WATERMARK .. DELAY OF` clauses of Spark's grammar after a
    /// relation; both words stay ordinary aliases otherwise.
    pub(super) fn refuse_stream_clauses(&mut self) -> PR<()> {
        let clause = if self.kw_at(0, "CHANGES")
            && self.kw_at(1, "FROM")
            && self.any_kw_at(
                2,
                &["VERSION", "SYSTEM_VERSION", "TIMESTAMP", "SYSTEM_TIME"],
            ) {
            "the CHANGES clause"
        } else if self.kw_at(0, "WATERMARK")
            && (1..self.toks.len().saturating_sub(self.pos))
                .any(|n| self.kw_at(n, "DELAY") && self.kw_at(n + 1, "OF"))
        {
            "the WATERMARK clause"
        } else {
            return Ok(());
        };
        if self.in_pipeline_statement() {
            return Ok(());
        }
        let span = self.tok(0).map_or_else(|| self.span_from(0), |t| t.span);
        Self::fatal(error::streaming_sql(clause, span))
    }

    /// Whether the statement defines a pipeline dataset or flow, whose own refusal Spark reports
    /// whatever its query reads.
    fn in_pipeline_statement(&mut self) -> bool {
        let at = std::mem::replace(&mut self.pos, 0);
        let pipeline = self.kw_at(0, "CREATE")
            && (1..5).any(|n| self.any_kw_at(n, &["STREAMING", "MATERIALIZED", "FLOW"]));
        self.pos = at;
        pipeline
    }
}
