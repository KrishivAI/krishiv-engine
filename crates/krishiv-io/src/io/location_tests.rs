// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

use super::*;
#[cfg(feature = "cloud")]
use crate::io::register_with_options;
use crate::io::{CacheScope, IoConfig, IoScheduler, StorePolicy};
#[cfg(feature = "cloud")]
use krishiv_common::secret::OptionValue;

fn named(location: &str, read: u64, written: u64) -> LocationBytes {
    LocationBytes {
        bytes_read: read,
        bytes_written: written,
        ..place_of(&StoreId::new(location), &StorePlace::default())
    }
}

#[test]
fn cloud_and_location_come_from_the_store_id() {
    let own_endpoint = StorePlace {
        region: Some("eu-west-1".to_owned()),
        custom_endpoint: true,
    };
    let region = StorePlace {
        custom_endpoint: false,
        ..own_endpoint.clone()
    };
    let at = |id: &str, place: &StorePlace| {
        let e = place_of(&StoreId::new(id), place);
        (e.location.unwrap_or_default(), e.cloud, e.region)
    };
    let eu = Some("eu-west-1".to_owned());
    assert_eq!(
        at("s3://b#scope:7", &region),
        ("s3://b".to_owned(), "aws", eu)
    );
    assert_eq!(at("s3://b", &own_endpoint).1, "other");
    let none = StorePlace::default();
    assert_eq!(at("s3://b", &none), ("s3://b".to_owned(), "aws", None));
    assert_eq!(at("abfss://c@acct.dfs.core.windows.net", &none).1, "azure");
    assert_eq!(at("gs://b", &none).1, "gcp");
    assert_eq!(at("https://h", &none).1, "other");
    for local in ["file", "file#write-1"] {
        assert_eq!(at(local, &none), ("file://".to_owned(), "local", None));
    }
}

#[test]
fn url_credentials_never_reach_the_location() {
    let shown = named("s3://user:topsecret@b", 1, 0).location;
    assert!(!shown.unwrap_or_default().contains("topsecret"));
}

#[test]
fn stores_past_the_limit_share_one_entry() {
    let all: Vec<_> = (0..MAX_LOCATIONS as u64 + 2)
        .map(|i| named(&format!("s3://b{i}"), i, 1))
        .collect();
    let total: u64 = all.iter().map(|e| e.bytes_read).sum();
    let folded = LocationBytes::fold(all);
    assert_eq!(folded.len(), MAX_LOCATIONS + 1);
    assert_eq!(folded.iter().map(|e| e.bytes_read).sum::<u64>(), total);
    let rest = folded.last().cloned();
    assert_eq!(
        rest.map(|r| (r.location, r.cloud, r.bytes_written)),
        Some((None, "other", 2))
    );
}

#[test]
fn since_leaves_what_moved_after_the_snapshot() {
    let base = vec![named("s3://a", 10, 0), named("s3://idle", 3, 0)];
    let now = vec![
        named("s3://a", 15, 2),
        named("s3://idle", 3, 0),
        named("s3://new", 0, 4),
    ];
    assert_eq!(
        LocationBytes::since(now, &base),
        vec![named("s3://a", 5, 2), named("s3://new", 0, 4)]
    );
}

#[tokio::test]
async fn two_stores_in_one_query_add_up_to_its_totals() {
    let sched = Arc::new(IoScheduler::new(IoConfig::default()));
    let (a, b) = (StoreId::new("s3://a"), StoreId::new("gs://b"));
    for id in [&a, &b] {
        sched.register_store_placed(
            id.clone(),
            Arc::new(InMemory::new()) as Arc<dyn ObjectStore>,
            StorePolicy::UNPACED,
            &CacheScope::Isolated,
            &StorePlace {
                region: (id == &a).then(|| "eu-west-1".to_owned()),
                custom_endpoint: false,
            },
        );
    }
    let io = sched.context();
    let path = Path::from("k");
    io.put_object(&a, &path, Bytes::from_static(b"abc"))
        .await
        .unwrap();
    assert!(
        io.put_if_absent(&b, &path, Bytes::from_static(b"de"))
            .await
            .is_ok()
    );
    let entries = io.bytes_by_location();
    let seen: Vec<_> = entries
        .iter()
        .map(|e| (e.cloud, e.region.as_deref(), e.bytes_written))
        .collect();
    assert_eq!(seen, [("aws", Some("eu-west-1"), 3), ("gcp", None, 2)]);
    // Another query's context counts on its own.
    assert!(sched.context().bytes_by_location().is_empty());
}

#[test]
fn raise_to_lifts_each_place_and_keeps_the_ones_only_seen() {
    let mut end = vec![named("s3://a", 1, 8), named("s3://b", 4, 4)];
    LocationBytes::raise_to(&mut end, &[named("s3://a", 3, 2), named("s3://late", 9, 9)]);
    assert_eq!(
        end,
        [
            named("s3://a", 3, 8),
            named("s3://b", 4, 4),
            named("s3://late", 9, 9)
        ]
    );
}

#[test]
fn raise_to_keeps_the_limit_and_one_rest_entry() {
    let all: Vec<_> = (0..=MAX_LOCATIONS)
        .map(|i| named(&format!("s3://b{i}"), 1, 0))
        .collect();
    let mut end = LocationBytes::fold(all);
    let rest = end
        .last()
        .cloned()
        .map(|r| LocationBytes { bytes_read: 5, ..r });
    let mut seen = vec![named("s3://late", 2, 0)];
    seen.extend(rest);
    LocationBytes::raise_to(&mut end, &seen);
    assert_eq!(end.len(), MAX_LOCATIONS + 1);
    let last = end.last().cloned();
    assert_eq!(last.map(|r| (r.location, r.bytes_read)), Some((None, 7)));
}

#[cfg(feature = "cloud")]
#[tokio::test]
async fn registering_with_options_places_the_store_in_its_region() {
    let sched = Arc::new(IoScheduler::new(IoConfig::default()));
    let registry = crate::query_registry(Arc::default(), &sched);
    let options = [
        ("fs.s3a.endpoint.region", "eu-west-1"),
        ("fs.s3a.access.key", "k"),
        ("fs.s3a.secret.key", "s"),
    ]
    .map(|(k, v)| (k.to_owned(), OptionValue::Plain(v.to_owned())))
    .into();
    let (id, _, _) = register_with_options(&sched, &registry, "s3://b/k", &options).unwrap();
    let place = Arc::clone(&sched.stores.read().unwrap().get(&id).unwrap().lane.place);
    assert_eq!(place.region.as_deref(), Some("eu-west-1"));
}
