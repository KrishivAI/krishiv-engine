// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE` and `REORG TABLE` in a build without the `delta` feature: refused by name.

use std::future::{Ready, ready};

use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_sql::ast::{Optimize, Reorg};

use crate::dataframe::DataFrame;
use crate::session::Session;

impl Session {
    pub(crate) fn exec_optimize(
        &self,
        _: &Optimize,
        _: &str,
    ) -> Ready<Result<DataFrame, KrishivError>> {
        ready(Err(refused("OPTIMIZE")))
    }

    pub(crate) fn exec_reorg(&self, _: &Reorg, _: &str) -> Ready<Result<DataFrame, KrishivError>> {
        ready(Err(refused("REORG TABLE")))
    }
}

fn refused(command: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("{command} in a build without the `delta` feature"),
    }
    .into()
}
