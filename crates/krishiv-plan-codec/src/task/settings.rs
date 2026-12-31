// SPDX-License-Identifier: Apache-2.0
//! The executor's settings on the wire. The writer sets every field and the
//! reader refuses an absent one, so two builds with other defaults run a
//! query alike.

use std::time::Duration;

use krishiv_exec::ExecConfig;

use super::TaskError;
use super::parts::narrow;
use super::proto::{self, optional_uint64::Choice};

fn wide(value: usize, what: &str) -> Result<u64, TaskError> {
    u64::try_from(value).map_err(|_| TaskError::Invalid(format!("the setting {what} is too large")))
}

fn nanos(value: Duration, what: &str) -> Result<u64, TaskError> {
    u64::try_from(value.as_nanos())
        .map_err(|_| TaskError::Invalid(format!("the setting {what} is too long")))
}

#[expect(
    clippy::unnecessary_wraps,
    reason = "the field of the message is an `Option`"
)]
fn choice(value: Option<u64>) -> Option<proto::OptionalUint64> {
    Some(proto::OptionalUint64 {
        choice: Some(value.map_or(Choice::None(proto::Nothing {}), Choice::Value)),
    })
}

/// The settings as a message.
pub(super) fn write(config: &ExecConfig) -> Result<proto::ExecSettings, TaskError> {
    // Exhaustive: a new setting does not compile here until it travels.
    let ExecConfig {
        batch_size,
        morsel_rows,
        result_buffer_per_slot,
        stall_threshold,
        fail_on_stall,
        seed,
        agg_row_layout,
        agg_direct_keys,
        detailed_metrics,
        join_row_layout,
        join_direct_index,
        join_radix_bits,
        sort_hash_buckets,
        join_merge_buffer_bytes,
        shared_broadcast_bytes,
        join_idle_spill_after,
        deterministic_order,
        union_output_partitioning,
        coalesce_input,
        dataflow_scheduling,
        max_cores,
    } = config.clone();
    Ok(proto::ExecSettings {
        batch_size: Some(wide(batch_size, "batch_size")?),
        morsel_rows: Some(wide(morsel_rows, "morsel_rows")?),
        result_buffer_per_slot: Some(wide(result_buffer_per_slot, "result_buffer_per_slot")?),
        stall_threshold_nanos: Some(nanos(stall_threshold, "stall_threshold")?),
        fail_on_stall: Some(fail_on_stall),
        agg_row_layout: Some(agg_row_layout),
        detailed_metrics: Some(detailed_metrics),
        join_row_layout: Some(join_row_layout),
        join_radix_bits: Some(join_radix_bits),
        sort_hash_buckets: Some(sort_hash_buckets),
        join_merge_buffer_bytes: Some(wide(join_merge_buffer_bytes, "join_merge_buffer_bytes")?),
        deterministic_order: Some(deterministic_order),
        join_idle_spill_after_nanos: Some(nanos(join_idle_spill_after, "join_idle_spill_after")?),
        agg_direct_keys: Some(agg_direct_keys),
        union_output_partitioning: Some(union_output_partitioning),
        coalesce_input: Some(coalesce_input),
        join_direct_index: Some(join_direct_index),
        dataflow_scheduling: Some(dataflow_scheduling),
        seed: choice(seed),
        shared_broadcast_bytes: choice(
            shared_broadcast_bytes
                .map(|n| wide(n, "shared_broadcast_bytes"))
                .transpose()?,
        ),
        max_cores: choice(max_cores.map(|n| wide(n, "max_cores")).transpose()?),
    })
}

/// The settings of a message.
pub(super) fn read(settings: &proto::ExecSettings) -> Result<ExecConfig, TaskError> {
    fn set<T>(value: Option<T>, name: &str) -> Result<T, TaskError> {
        value.ok_or_else(|| TaskError::corrupt(format!("the setting {name} is absent")))
    }
    fn optional(
        value: Option<&proto::OptionalUint64>,
        name: &str,
    ) -> Result<Option<u64>, TaskError> {
        match set(value.and_then(|v| v.choice.as_ref()), name)? {
            Choice::None(_) => Ok(None),
            Choice::Value(value) => Ok(Some(*value)),
        }
    }
    macro_rules! size {
        ($field:ident) => {
            narrow(
                set(settings.$field, stringify!($field))?,
                stringify!($field),
            )?
        };
    }
    macro_rules! plain {
        ($field:ident) => {
            set(settings.$field, stringify!($field))?
        };
    }
    macro_rules! limit {
        ($field:ident) => {
            optional(settings.$field.as_ref(), stringify!($field))?
                .map(|n| narrow(n, stringify!($field)))
                .transpose()?
        };
    }
    Ok(ExecConfig {
        batch_size: size!(batch_size),
        morsel_rows: size!(morsel_rows),
        result_buffer_per_slot: size!(result_buffer_per_slot),
        stall_threshold: Duration::from_nanos(plain!(stall_threshold_nanos)),
        fail_on_stall: plain!(fail_on_stall),
        seed: optional(settings.seed.as_ref(), "seed")?,
        agg_row_layout: plain!(agg_row_layout),
        agg_direct_keys: plain!(agg_direct_keys),
        detailed_metrics: plain!(detailed_metrics),
        join_row_layout: plain!(join_row_layout),
        join_direct_index: plain!(join_direct_index),
        join_radix_bits: plain!(join_radix_bits),
        sort_hash_buckets: plain!(sort_hash_buckets),
        join_merge_buffer_bytes: size!(join_merge_buffer_bytes),
        shared_broadcast_bytes: limit!(shared_broadcast_bytes),
        join_idle_spill_after: Duration::from_nanos(plain!(join_idle_spill_after_nanos)),
        deterministic_order: plain!(deterministic_order),
        union_output_partitioning: plain!(union_output_partitioning),
        coalesce_input: plain!(coalesce_input),
        dataflow_scheduling: plain!(dataflow_scheduling),
        max_cores: limit!(max_cores),
    })
}
