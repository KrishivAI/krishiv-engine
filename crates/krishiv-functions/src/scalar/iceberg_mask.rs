// SPDX-License-Identifier: Apache-2.0
//! `__iceberg_mask(action, column)` and `__iceberg_mask_salted(action, column)`: the column masks of an Iceberg
//! REST catalog's read restrictions (`krishiv_kernels::iceberg_mask`). The salted one reads the query's
//! [`QuerySalt`] and does not bind without one.

use std::fmt;
use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::DataType;
use krishiv_common::error::KrishivError;
use krishiv_kernels::iceberg_mask::{MaskAction, mask};

use super::args::{Inputs, internal, is_binary, is_string, to_utf8};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["__iceberg_mask", "__iceberg_mask_salted"];

/// The random bytes one query puts before every value it digests for `sha-256-query-local`. They must stay
/// inside the query: whoever knows them can test guesses of the masked values, so `Debug` hides them.
#[derive(Clone, PartialEq, Eq)]
pub struct QuerySalt(Arc<[u8]>);

impl QuerySalt {
    /// The fewest bytes the REST spec allows.
    pub const MIN_LEN: usize = 16;

    /// A new salt from the system's random source.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` if that source fails.
    pub fn random() -> Result<Self, KrishivError> {
        let mut bytes = [0_u8; 32];
        getrandom::fill(&mut bytes)
            .map_err(|e| internal(format!("no random bytes for a query salt: {e}")))?;
        Ok(Self(Arc::from(bytes)))
    }

    /// The salt a plan carries.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for fewer than [`Self::MIN_LEN`] bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, KrishivError> {
        if bytes.len() < Self::MIN_LEN {
            return Err(internal("a query salt that is too short".to_owned()));
        }
        Ok(Self(Arc::from(bytes)))
    }

    /// The bytes, for the plan sent to the executors of the query.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for QuerySalt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QuerySalt(..)")
    }
}

fn action(arg: &BindArg) -> Result<Option<MaskAction>, KrishivError> {
    let BindArg::Literal(text) = arg else {
        return Ok(None);
    };
    let text = to_utf8(text.as_ref())?;
    Ok((text.len() == 1 && !text.is_null(0))
        .then(|| MaskAction::parse(text.value(0)))
        .flatten())
}

pub(super) fn bind(name: &str, args: &[BindArg], opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    let bound = (|| {
        let [a, column] = args else {
            return Err(bad_types(listed, args));
        };
        let salted = listed == "__iceberg_mask_salted";
        let action = action(a)?
            .filter(|a| (*a == MaskAction::Sha256QueryLocal) == salted)
            .ok_or_else(|| bad_types(listed, args))?;
        let salt = match (&opts.query_salt, salted) {
            (_, false) => None,
            (Some(salt), true) => Some(salt.clone()),
            (None, true) => {
                return Err(internal("a masked column without a query salt".to_owned()));
            }
        };
        let ty = match column.data_type() {
            t if is_string(&t) => DataType::Utf8,
            t if is_binary(&t) => DataType::Binary,
            t => t,
        };
        Ok(Binding::new(ty, move |x: &Inputs<'_>| {
            let col = x.plain_column(1)?;
            mask(
                &action,
                col.as_ref(),
                salt.as_ref().map(QuerySalt::as_bytes),
            )
            .map_err(|e| e.error().clone())
        }))
    })();
    Some((listed, bound))
}
