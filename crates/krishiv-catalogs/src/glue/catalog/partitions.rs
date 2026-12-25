// SPDX-License-Identifier: Apache-2.0
//! The partitions of a Glue table, page by page.

use krishiv_common::error::KrishivError;

use super::{GlueCatalog, quoted};
use crate::glue::client::Paging;
use crate::glue::error::GlueError;
use crate::location::check_partition_location;
use crate::partition::{CatalogPartition, over_limit};

impl GlueCatalog {
    /// Every partition of `database`.`table`, a table of `keys` partition keys (blocking). More than `max`
    /// (`krishiv.catalog.maxPartitions`) is an error, never a shorter list.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` when there are more than `max` partitions or a page is over a limit;
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` when a partition's location is refused; `KRISHIV_CATALOG_FAILURE` when
    /// Glue fails or describes a partition that does not fit the table.
    pub fn load_partitions(
        &self,
        database: &str,
        table: &str,
        keys: usize,
        max: usize,
    ) -> Result<Vec<CatalogPartition>, KrishivError> {
        let inner = &*self.inner;
        let relation = format!(
            "{}.{}.{}",
            quoted(&inner.name),
            quoted(database),
            quoted(table)
        );
        let fail = |e: GlueError| inner.client.fail(e, &relation);
        let mut paging = Paging::default();
        let mut out = Vec::new();
        while let Some(page) = inner
            .client
            .next_partitions(database, table, &mut paging)
            .map_err(fail)?
        {
            if out.len().saturating_add(page.len()) > max {
                return Err(over_limit(&relation, max, &format!("more than {max}")));
            }
            for p in page {
                if p.values.len() != keys {
                    return Err(fail(GlueError::Protocol(
                        "a partition with the wrong number of values".to_owned(),
                    )));
                }
                let location = p.location.unwrap_or_default();
                check_partition_location(&inner.name, &relation, &location, inner.policy.as_ref())?;
                out.push(CatalogPartition {
                    values: p.values,
                    location,
                    input_format: p.input_format,
                    serde: p.serde,
                    serde_parameters: p.serde_parameters,
                    parameters: p.parameters,
                });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
