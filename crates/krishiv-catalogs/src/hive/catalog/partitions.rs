// SPDX-License-Identifier: Apache-2.0
//! The partitions of a Hive table: every name first, then the partitions in batches of names, so no single reply
//! has to hold them all.

use krishiv_common::error::KrishivError;

use super::{HiveCatalog, fault, quoted};
use crate::location::check_partition_location;
use crate::partition::{CatalogPartition, over_limit};

/// Most partitions asked for in one call.
const MAX_BATCH: usize = 500;

/// What one partition can add to a reply's element count besides its columns and values: its own fields, those of
/// its storage descriptor, and its serde and partition properties.
const ELEMENTS_BESIDE_COLUMNS: usize = 64;

/// How many partitions to ask for in one call, so that a reply with `per_partition` columns and values each stays
/// under the client's `max_elements`.
fn batch_size(max_elements: usize, per_partition: usize) -> usize {
    (max_elements / per_partition.saturating_add(ELEMENTS_BESIDE_COLUMNS)).clamp(1, MAX_BATCH)
}

impl HiveCatalog {
    /// Every partition of `database`.`table`, a table of `columns` columns and `keys` partition keys. More than
    /// `max` (`krishiv.catalog.maxPartitions`) is an error, never a shorter list. Each call to the metastore has
    /// its own `krishiv.catalog.requestTimeout`. A partition dropped while the list is read is left out.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LIMIT_EXCEEDED` when there are more than `max` partitions or a reply is over a limit;
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` when a partition's location is refused; `KRISHIV_CATALOG_FAILURE` when
    /// the metastore fails or describes a partition that does not fit the table.
    pub fn load_partitions(
        &self,
        database: &str,
        table: &str,
        columns: usize,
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
        let names = self
            .with_client(|c| c.get_partition_names(database, table))
            .map_err(|e| self.failure(&relation, &e))?;
        if names.len() > max {
            return Err(over_limit(&relation, max, &names.len().to_string()));
        }
        let damaged = |detail: &str| fault(&inner.name, &relation, detail);
        let mut out = Vec::with_capacity(names.len());
        for batch in names.chunks(batch_size(
            inner.config.max_elements,
            columns.saturating_add(keys),
        )) {
            let partitions = self
                .with_client(|c| c.get_partitions_by_names(database, table, batch))
                .map_err(|e| self.failure(&relation, &e))?;
            if partitions.len() > batch.len() {
                return Err(damaged("more partitions than were asked for"));
            }
            for p in partitions {
                if p.values.len() != keys {
                    return Err(damaged("a partition with the wrong number of values"));
                }
                let sd =
                    p.sd.ok_or_else(|| damaged("a partition without a storage descriptor"))?;
                let location = sd.location.unwrap_or_default();
                check_partition_location(&inner.name, &relation, &location, &*inner.policy)?;
                let serde = sd.serde_info.unwrap_or_default();
                out.push(CatalogPartition {
                    values: p.values,
                    location,
                    input_format: sd.input_format,
                    serde: serde.serialization_lib,
                    serde_parameters: serde.parameters,
                    parameters: p.parameters,
                });
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use krishiv_common::error::ErrorClass;
    use thrift::protocol::{TListIdentifier, TOutputProtocol, TStructIdentifier, TType};

    use super::super::super::test_server::fake::{
        cfg, field, map_field, reply_with, serve, string_field, strings_field, struct_field,
    };
    use super::*;
    use crate::location::RemoteLocationPolicy;

    /// A partition as the fake metastore sends it: its values and its location, or no storage descriptor.
    type Sent = (Vec<&'static str>, Option<&'static str>);

    fn write(o: &mut dyn TOutputProtocol, partitions: &[Sent]) -> thrift::Result<()> {
        field(o, TType::List, 0)?;
        let n = i32::try_from(partitions.len()).map_err(|e| thrift::Error::from(e.to_string()))?;
        o.write_list_begin(&TListIdentifier::new(TType::Struct, n))?;
        for (values, location) in partitions {
            o.write_struct_begin(&TStructIdentifier::new("Partition"))?;
            strings_field(o, 1, values)?;
            if let Some(location) = location {
                struct_field(o, 6, |o| {
                    string_field(o, 2, location)?;
                    string_field(o, 3, "TextInputFormat")?;
                    struct_field(o, 7, |o| {
                        string_field(o, 2, "LazySimpleSerDe")?;
                        map_field(o, 3, &[("field.delim", "|")])
                    })
                })?;
            }
            o.write_field_stop()?;
            o.write_struct_end()?;
        }
        o.write_list_end()?;
        o.write_field_end()
    }

    /// A metastore that lists `names`, then answers each batch call with the next of `batches`.
    fn metastore(
        names: Vec<&'static str>,
        batches: Vec<Vec<Sent>>,
    ) -> (String, std::thread::JoinHandle<()>) {
        let calls = 1 + batches.len();
        let batches = Mutex::new(batches.into_iter());
        serve(calls, move |method, seq, o| {
            reply_with(o, method, seq, |o| match method {
                "get_partition_names" => strings_field(o, 0, &names),
                _ => write(o, &batches.lock().unwrap().next().unwrap()),
            })
        })
    }

    fn catalog(address: &str, max_elements: usize) -> HiveCatalog {
        let mut config = cfg(address);
        config.max_elements = max_elements;
        HiveCatalog::new(
            "hms",
            config,
            10_000,
            Arc::new(RemoteLocationPolicy::default()),
        )
    }

    /// Lists a table with one key from a metastore that answers one batch with `sent`.
    fn one_batch(sent: Vec<Sent>) -> Result<Vec<CatalogPartition>, KrishivError> {
        let (address, server) = metastore(vec!["dt=a"], vec![sent]);
        let got = catalog(&address, 1_000_000).load_partitions("web", "events", 3, 1, 10);
        assert!(server.join().is_ok(), "the metastore's thread failed");
        got
    }

    #[test]
    fn a_batch_keeps_a_reply_under_the_element_limit() {
        assert_eq!(batch_size(1_000_000, 10), MAX_BATCH);
        assert_eq!(batch_size(1_000_000, 9_936), 100);
        assert_eq!(batch_size(10, usize::MAX), 1);
    }

    #[test]
    fn partitions_come_in_batches_each_with_its_own_location_and_serde() {
        // 140 elements at 3 columns, 1 key and 64 more: two partitions a call.
        let (address, server) = metastore(
            vec!["dt=a", "dt=b", "dt=c"],
            vec![
                vec![
                    (vec!["a"], Some("s3a://bucket/a")),
                    (vec!["b"], Some("s3a://other/b")),
                ],
                vec![(vec!["c"], Some("s3a://bucket/c"))],
            ],
        );
        let got = catalog(&address, 140)
            .load_partitions("web", "events", 3, 1, 3)
            .unwrap();
        server.join().unwrap();
        let places: Vec<_> = got
            .iter()
            .map(|p| (p.values[0].as_str(), p.location.as_str()))
            .collect();
        assert_eq!(
            places,
            [
                ("a", "s3a://bucket/a"),
                ("b", "s3a://other/b"),
                ("c", "s3a://bucket/c")
            ]
        );
        assert_eq!(got[2].input_format.as_deref(), Some("TextInputFormat"));
        assert_eq!(got[2].serde.as_deref(), Some("LazySimpleSerDe"));
        assert_eq!(got[2].serde_parameters["field.delim"], "|");
    }

    #[test]
    fn more_partitions_than_the_limit_is_an_error_that_names_the_table_and_the_setting() {
        let (address, server) = metastore(vec!["dt=a", "dt=b", "dt=c"], Vec::new());
        let e = catalog(&address, 1_000_000)
            .load_partitions("web", "events", 3, 1, 2)
            .unwrap_err();
        server.join().unwrap();
        assert_eq!(e.error_class(), ErrorClass::KrishivCatalogLimitExceeded);
        let text = e.to_string();
        for part in [
            "`hms`.`web`.`events`",
            "2 partitions",
            "3 partitions",
            "krishiv.catalog.maxPartitions",
        ] {
            assert!(text.contains(part), "{part} is not in {text}");
        }
    }

    #[test]
    fn a_table_without_partitions_makes_no_second_call() {
        let (address, server) = metastore(Vec::new(), Vec::new());
        let got = catalog(&address, 1_000_000).load_partitions("web", "events", 3, 1, 2);
        server.join().unwrap();
        assert_eq!(got.unwrap(), []);
    }

    #[test]
    fn a_partition_dropped_since_the_names_were_listed_is_left_out() {
        assert_eq!(one_batch(Vec::new()).unwrap(), []);
    }

    #[test]
    fn a_partition_that_does_not_fit_the_table_is_a_catalog_fault() {
        let ok = "s3a://bucket/a";
        for sent in [
            vec![(vec!["a", "b"], Some(ok))],
            vec![(Vec::new(), Some(ok))],
            vec![(vec!["a"], None)],
            vec![(vec!["a"], Some(ok)), (vec!["b"], Some(ok))],
        ] {
            let e = one_batch(sent.clone()).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivCatalogFailure,
                "{sent:?}"
            );
        }
    }

    /// The table's own location passing the rules says nothing about its partitions'.
    #[test]
    fn a_partition_location_the_rules_refuse_is_refused_without_naming_it() {
        for location in ["file:///etc/secret", ""] {
            let e = one_batch(vec![(vec!["a"], Some(location))]).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivCatalogLocationRefused,
                "{location}"
            );
            assert!(!e.to_string().contains("secret"));
        }
    }
}
