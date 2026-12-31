// SPDX-License-Identifier: Apache-2.0
//! The stateful Python node of the property tests: its generator and its mutations.

use super::*;

impl Gen<'_> {
    pub(super) fn stateful_map(&mut self, d: u8) -> crate::StatefulMap {
        crate::StatefulMap {
            input: self.input(d),
            keys: self.exprs(),
            initial_state: self.flag().then(|| crate::InitialState {
                input: self.input(d),
                keys: self.exprs(),
            }),
            udf: crate::PythonUdfRef {
                name: self.name(),
                version: u32::from(self.pick(5)),
                eval_type: crate::PythonEvalType::TransformWithStateRow,
                thread_safe: self.flag(),
                deterministic: self.flag(),
            },
            output: self.many(1, 2, Gen::bound),
            output_mode: if self.flag() {
                crate::analyzer::OutputMode::Append
            } else {
                crate::analyzer::OutputMode::Update
            },
            kind: if self.flag() {
                crate::StatefulKind::TransformWithState(crate::TimeMode::EventTime)
            } else {
                crate::StatefulKind::GroupState {
                    state: DataType::Struct(krishiv_types::StructType::new([
                        krishiv_types::StructField::new(self.name(), DataType::Long, self.flag()),
                    ])),
                    timeout: crate::GroupStateTimeout::ProcessingTime,
                }
            },
        }
    }
}

/// One mutation of a field of `m`, or of what it holds.
pub(super) fn mutate(m: &mut crate::StatefulMap, w: &mut Walk) -> bool {
    site!(w, m.udf.version += 1);
    site!(
        w,
        m.output_mode = match m.output_mode {
            crate::analyzer::OutputMode::Append => crate::analyzer::OutputMode::Update,
            _ => crate::analyzer::OutputMode::Append,
        }
    );
    site!(
        w,
        m.kind = match m.kind {
            crate::StatefulKind::TransformWithState(crate::TimeMode::None) =>
                crate::StatefulKind::TransformWithState(crate::TimeMode::EventTime),
            _ => crate::StatefulKind::TransformWithState(crate::TimeMode::None),
        }
    );
    if m.initial_state
        .as_mut()
        .is_some_and(|i| m_plan(&mut i.input, w) || m_exprs(&mut i.keys, w))
    {
        return true;
    }
    m_plan(&mut m.input, w) || m_exprs(&mut m.keys, w) || m.output.iter_mut().any(|c| m_bound(c, w))
}
