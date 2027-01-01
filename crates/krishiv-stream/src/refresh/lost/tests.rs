// SPDX-License-Identifier: Apache-2.0
//! What counts as lost state.

use krishiv_common::error::InternalError;

use super::*;
use crate::manifest::tests::sample;

#[derive(Clone, Copy)]
enum Found {
    There,
    Gone,
    Damaged,
    Unread,
}

/// `sample()` has one operator, 4, with the snapshots `h0` and `h1`.
async fn lost_when(first: Found, second: Found) -> Result<Vec<u32>, KrishivError> {
    let manifest = sample();
    let verify = |snapshot: &StateSnapshot| {
        let found = if snapshot.handle.as_ref() == b"h0" {
            first
        } else {
            second
        };
        async move {
            let file = "file".to_owned();
            match found {
                Found::There => Ok(()),
                Found::Gone => Err(VerifyError::Missing { file }),
                Found::Damaged => Err(VerifyError::Damaged {
                    file,
                    cause: "checksum".to_owned(),
                }),
                Found::Unread => Err(VerifyError::Store(
                    InternalError {
                        message: "503".to_owned(),
                    }
                    .into(),
                )),
            }
        }
    };
    let lost = lost(&manifest, verify).await?;
    Ok(lost.into_iter().map(|id| id.0).collect())
}

#[tokio::test]
async fn an_operator_with_a_file_that_is_gone_lost_its_state() {
    use Found::{Damaged, Gone, There, Unread};
    assert_eq!(lost_when(There, There).await.unwrap(), [0_u32; 0]);
    assert_eq!(lost_when(There, Gone).await.unwrap(), [4]);
    assert_eq!(lost_when(Gone, There).await.unwrap(), [4]);
    // Damage anywhere is an error to report, whatever else is gone.
    assert_eq!(lost_when(Gone, Damaged).await.unwrap(), [0_u32; 0]);
    assert_eq!(lost_when(Damaged, Gone).await.unwrap(), [0_u32; 0]);
    // A store that does not answer says nothing about the files.
    assert!(lost_when(Gone, Unread).await.is_err());
}
