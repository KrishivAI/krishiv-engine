// SPDX-License-Identifier: Apache-2.0
//! The aggregate's `EXPLAIN ANALYZE` counters ([`Sink::extra_metrics`](crate::operator::Sink::extra_metrics)).

use std::sync::atomic::Ordering as AtomicOrdering;

use super::{HashAggregate, lock};

impl HashAggregate {
    /// Every counter this aggregate reports.
    pub(super) fn all_metrics(&self) -> crate::metrics::ExtraMetrics {
        let m = self.metrics();
        let c = &self.counters;
        let mut out = crate::metrics::counts([
            ("groups", m.groups),
            ("spill_runs", m.spill_runs),
            ("spill_files", m.spill_files),
            ("spill_bytes", m.spill_bytes),
            ("repartitions", m.repartitions),
            ("hash_entries", c.hash_entries.load(AtomicOrdering::Relaxed)),
            ("hash_buckets", c.hash_buckets.load(AtomicOrdering::Relaxed)),
            ("hash_resizes", c.resizes.load(AtomicOrdering::Relaxed)),
        ]);
        out.push((
            std::borrow::Cow::Borrowed("hash_index"),
            crate::metrics::Metric::Text("swiss".to_owned()),
        ));
        if c.row_layout.load(AtomicOrdering::Relaxed) {
            out.extend(crate::metrics::counts([
                ("row_abandons", c.row_abandons.load(AtomicOrdering::Relaxed)),
                (
                    "row_final_tasks",
                    c.row_final_tasks.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_widens_early",
                    c.row_widens_early.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_widens_late",
                    c.row_widens_late.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_widened_rows",
                    c.row_widened_rows.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_final_presized",
                    c.row_final_presized.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_final_spills",
                    c.row_final_spills.load(AtomicOrdering::Relaxed),
                ),
                (
                    "row_final_flushes",
                    c.row_final_flushes.load(AtomicOrdering::Relaxed),
                ),
            ]));
            out.push((
                std::borrow::Cow::Borrowed("table_layout"),
                crate::metrics::Metric::Text("rows".to_owned()),
            ));
        }
        let writers = c.spill_writers.load(AtomicOrdering::Relaxed);
        if writers > 1 {
            out.push((
                std::borrow::Cow::Borrowed("spill_writers"),
                crate::metrics::Metric::Max(writers),
            ));
        }
        let handbacks = c.spill_handbacks.load(AtomicOrdering::Relaxed);
        if handbacks > 0 {
            out.extend(crate::metrics::counts([("spill_handbacks", handbacks)]));
        }
        let helper_runs = c.spill_helper_runs.load(AtomicOrdering::Relaxed);
        if helper_runs > 0 {
            out.extend(crate::metrics::counts([("spill_helper_runs", helper_runs)]));
        }
        let write_ns = c.spill_write_ns.load(AtomicOrdering::Relaxed);
        if write_ns > 0 {
            out.extend(crate::metrics::counts([("spill_write_ns", write_ns)]));
            out.push((
                std::borrow::Cow::Borrowed("spill_write_max_ns"),
                crate::metrics::Metric::Max(c.spill_write_max_ns.load(AtomicOrdering::Relaxed)),
            ));
        }
        let disk_tasks = c.disk_tasks.load(AtomicOrdering::Relaxed);
        if disk_tasks > 0 {
            out.extend(crate::metrics::counts([
                ("disk_tasks", disk_tasks),
                // Stalls, not tasks: a task refused memory beside running
                // ones counts once per refusal.
                ("disk_stalls", c.disk_stalls.load(AtomicOrdering::Relaxed)),
            ]));
            out.push((
                std::borrow::Cow::Borrowed("disk_peak_tasks"),
                crate::metrics::Metric::Max(c.disk_peak.load(AtomicOrdering::Relaxed)),
            ));
        }
        out.extend(crate::metrics::probe_metrics(&c.probes.get()));
        if let Some(e) = &self.exchange {
            out.extend(lock(e).metrics());
        }
        out
    }
}
