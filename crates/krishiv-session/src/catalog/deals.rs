// SPDX-License-Identifier: Apache-2.0
//! Lake tables in a distributed stage: which scans the opened table deals to the tasks itself
//! (a declared catalog's table, a Delta table), and the plans that may not leave the driver.
//!
//! Access was checked when the query opened the table; the deal is made from that opened table, so
//! it names no table the query did not open, and a task's scan refuses a file that is not in its
//! own listing. Credentials a catalog vends stay on the driver.

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysNode, PhysicalPlan};
use krishiv_plan::{ReadSource, Scan};

use super::QueryCatalog;
use crate::catalog_decl::CatalogStorage;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the distributed scheduler is the caller; unit tests cover it until then"
    )
)]
impl QueryCatalog {
    /// Whether `scan` reads a declared catalog's table or a Delta table, whose provider deals its
    /// files.
    pub(super) fn is_lake_scan(&self, scan: &Scan) -> bool {
        if let ReadSource::Table { name, .. } = &scan.source
            && self.is_declared_scan(name, scan.version)
        {
            return true;
        }
        #[cfg(feature = "delta")]
        return match &scan.source {
            ReadSource::Table { name, .. } => self.loaded_for(name).is_some_and(|t| {
                matches!(&*t, super::TempTable::Files { source, .. } if crate::delta::is_delta(source))
            }),
            source => crate::delta::is_delta(source),
        };
        #[cfg(not(feature = "delta"))]
        false
    }

    /// Refuses `plan` when any of its scans reads a catalog that vends credentials: every tree
    /// ([`PhysicalPlan::roots`]) and every node's inputs and subquery plans
    /// ([`PhysNode::children`]), whatever the number of tasks. No task may hold such a credential
    /// until workers get grants of their own.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` naming the catalog.
    pub(super) fn refuse_vended(&self, plan: &PhysicalPlan) -> Result<(), KrishivError> {
        let mut stack: Vec<&PhysNode> = plan.roots().collect();
        while let Some(node) = stack.pop() {
            if let PhysNode::Scan(scan) = node
                && let ReadSource::Table { name, .. } = &scan.scan.source
                && self
                    .declared_loads()
                    .storage(&(name.clone(), scan.scan.version))
                    == Some(CatalogStorage::Vended)
            {
                return Err(
                    self.declared_refusal(name, " with vended credentials in a distributed stage")
                );
            }
            stack.extend(node.children());
        }
        Ok(())
    }
}
