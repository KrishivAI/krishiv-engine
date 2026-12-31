// SPDX-License-Identifier: Apache-2.0
//! The handle bytes of a [`StateSnapshot`] (`docs/own-store.md`, section 6). A provisional one, from `commit_epoch`,
//! names a handle of a running store and means nothing outside of it. A sealed one names a manifest.
//!
//! ```text
//! version u8, kind u8, query u128, operator u32, key groups start u32 and end u32, epoch u64, then
//!   kind 0 (provisional): uuid of the store, number of the handle u64
//!   kind 1 (sealed): length u64 of the manifest, crc32c u32 of all of it before its own checksum, its name (the rest)
//! ```
//!
//! Integers are big-endian. Operator and key groups are here again because the snapshot's own checksum does not cover
//! its outer fields.

use std::ops::Range;
use std::sync::Arc;

use krishiv_types::stream::EpochId;
use uuid::Uuid;

use super::files::StoreError;
use super::manifest::StoreDir;
use crate::snapshot::{StateNamespace, StateSnapshot};

/// The name of this backend in a snapshot.
pub const NATIVE_BACKEND: &str = "native";
/// The format level this build writes into a snapshot. 0 is the level before the freeze: no release reads it.
pub const NATIVE_FORMAT_VERSION: u16 = 0;

/// The version of the handle bytes.
const HANDLE_VERSION: u8 = 0;
const PROVISIONAL: u8 = 0;
const SEALED: u8 = 1;

/// The manifest a sealed snapshot names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestRef {
    pub(crate) name: Arc<str>,
    pub(crate) length: u64,
    pub(crate) crc: u32,
}

/// What a snapshot points to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Target {
    /// What the handle `id` of the running store `store` committed.
    Provisional { store: Uuid, id: u64 },
    /// A durable manifest.
    Sealed(ManifestRef),
}

/// The snapshot of the handle of `ns` over `groups` at `epoch`.
pub(crate) fn snapshot(
    ns: &StateNamespace,
    groups: &Range<u32>,
    epoch: EpochId,
    target: &Target,
) -> StateSnapshot {
    let mut bytes = Vec::with_capacity(64);
    bytes.push(HANDLE_VERSION);
    bytes.push(match target {
        Target::Provisional { .. } => PROVISIONAL,
        Target::Sealed(_) => SEALED,
    });
    bytes.extend_from_slice(&ns.query.0.to_be_bytes());
    bytes.extend_from_slice(&ns.operator.0.to_be_bytes());
    bytes.extend_from_slice(&groups.start.to_be_bytes());
    bytes.extend_from_slice(&groups.end.to_be_bytes());
    bytes.extend_from_slice(&epoch.0.to_be_bytes());
    match target {
        Target::Provisional { store, id } => {
            bytes.extend_from_slice(store.as_bytes());
            bytes.extend_from_slice(&id.to_be_bytes());
        }
        Target::Sealed(m) => {
            bytes.extend_from_slice(&m.length.to_be_bytes());
            bytes.extend_from_slice(&m.crc.to_be_bytes());
            bytes.extend_from_slice(m.name.as_bytes());
        }
    }
    StateSnapshot::new(
        ns.clone(),
        groups.clone(),
        epoch,
        NATIVE_BACKEND,
        NATIVE_FORMAT_VERSION,
        &bytes,
    )
}

/// Takes the first `N` bytes of `bytes`.
fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (head, rest) = bytes.split_first_chunk::<N>()?;
    *bytes = rest;
    Some(*head)
}

/// What `s` points to, once its checksum and its outer fields are checked against the handle bytes.
pub(crate) fn target(s: &StateSnapshot) -> Result<Target, StoreError> {
    let file: Arc<str> = Arc::from(format!(
        "snapshot of {:?} key groups {:?}",
        s.namespace, s.groups
    ));
    let damaged = |cause: &str| StoreError::Damaged {
        file: Arc::clone(&file),
        cause: cause.to_owned(),
    };
    if !s.checksum_ok() {
        return Err(damaged("wrong checksum"));
    }
    if &*s.backend != NATIVE_BACKEND {
        return Err(StoreError::Store(crate::backend::load_err(
            &file,
            &format!("backend `{}` is not `{NATIVE_BACKEND}`", s.backend),
        )));
    }
    let bytes = &mut &s.handle[..];
    let version = take::<1>(bytes).map(|[v]| v);
    if s.format_version != NATIVE_FORMAT_VERSION || version.is_some_and(|v| v != HANDLE_VERSION) {
        return Err(StoreError::Version {
            file,
            version: s.format_version.max(version.map_or(0, u16::from)),
            features: 0,
        });
    }
    let parsed = (|| {
        let [kind] = take::<1>(bytes)?;
        let query = u128::from_be_bytes(take(bytes)?);
        let operator = u32::from_be_bytes(take(bytes)?);
        let groups = u32::from_be_bytes(take(bytes)?)..u32::from_be_bytes(take(bytes)?);
        let epoch = u64::from_be_bytes(take(bytes)?);
        let target = match kind {
            PROVISIONAL => {
                let store = Uuid::from_bytes(take(bytes)?);
                let id = u64::from_be_bytes(take(bytes)?);
                bytes
                    .is_empty()
                    .then_some(Target::Provisional { store, id })?
            }
            SEALED => {
                let length = u64::from_be_bytes(take(bytes)?);
                let crc = u32::from_be_bytes(take(bytes)?);
                let name = std::str::from_utf8(bytes).ok()?;
                StoreDir::parse(name, "m")?;
                Target::Sealed(ManifestRef {
                    name: Arc::from(name),
                    length,
                    crc,
                })
            }
            _ => return None,
        };
        Some((query, operator, groups, epoch, target))
    })();
    let Some((query, operator, groups, epoch, target)) = parsed else {
        return Err(damaged("malformed handle"));
    };
    if (query, operator) != (s.namespace.query.0, s.namespace.operator.0)
        || groups != s.groups
        || epoch != s.epoch.0
    {
        return Err(damaged(
            "its query, operator, key groups or epoch are not those of the handle",
        ));
    }
    Ok(target)
}

#[cfg(test)]
mod tests {
    use krishiv_types::stream::QueryId;

    use super::*;
    use crate::snapshot::StateOperatorId;

    fn targets() -> [Target; 2] {
        let dir = StoreDir {
            generation: 3,
            uuid: Uuid::from_u128(9),
        };
        [
            Target::Provisional {
                store: Uuid::from_u128(5),
                id: 17,
            },
            Target::Sealed(ManifestRef {
                name: dir.manifest(EpochId(8)),
                length: 1_234,
                crc: 99,
            }),
        ]
    }

    fn ns() -> StateNamespace {
        StateNamespace {
            query: QueryId(u128::MAX - 1),
            operator: StateOperatorId(4),
        }
    }

    #[test]
    fn a_snapshot_gives_back_its_target() {
        for t in targets() {
            let s = snapshot(&ns(), &(2..9), EpochId(8), &t);
            assert_eq!(target(&s).unwrap(), t);
        }
    }

    #[test]
    fn changed_outer_fields_and_bytes_are_damage() {
        for t in targets() {
            let s = snapshot(&ns(), &(2..9), EpochId(8), &t);
            let mut wider = s.clone();
            wider.groups = 0..9;
            let mut other = s.clone();
            other.namespace.operator = StateOperatorId(5);
            let mut short = s.clone();
            short.handle = Arc::from(&s.handle[..40]);
            let mut resealed = StateSnapshot::new(
                ns(),
                2..9,
                EpochId(8),
                NATIVE_BACKEND,
                NATIVE_FORMAT_VERSION,
                &s.handle[..45],
            );
            for bad in [&wider, &other, &short, &resealed] {
                let e = target(bad).unwrap_err();
                assert!(matches!(e, StoreError::Damaged { .. }), "{e}");
            }
            resealed = StateSnapshot::new(ns(), 2..9, EpochId(8), NATIVE_BACKEND, 7, &s.handle);
            let e = target(&resealed).unwrap_err();
            assert!(matches!(e, StoreError::Version { version: 7, .. }), "{e}");
        }
    }
}
