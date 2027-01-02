// SPDX-License-Identifier: Apache-2.0
//! The store options an Iceberg REST catalog may name for its tables' reads and writes: `allowConfigKeys` (design
//! P3-T067 §4.1).
//!
//! - **Which keys.** Only those of [`STORE_KEYS`], each mapped onto one `fs.*` option, never passed through: no key a
//!   catalog sends can reach a credential, a credential endpoint or a signer. A declaration naming another key is
//!   refused at startup.
//! - **Which stores.** Only `s3://` and `s3a://` locations of a `storage = vended` table, whose stores hold nothing
//!   but the catalog's own vended credentials: the server's credentials never sign a request to an endpoint a catalog
//!   chose (the declaration parser refuses `allowConfigKeys` with other storage). The egress policy checks the
//!   endpoint when the store is built, as it does a configured one.
//! - **Precedence**, highest first: the `config` of the storage credential with the longest prefix covering the
//!   location, the table's `config`, the `/v1/config` overrides, the session's `fs.s3a.*`, the `/v1/config` defaults (as
//!   Iceberg puts a client's own properties between the two). A blank value counts as absent. An option given on the
//!   read itself wins over all of them.
//! - **When.** Taken from the `loadTable` answer; a credential refresh does not change them.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_common::secret::{OptionValue, SecretString};
use krishiv_session::catalog_decl::CatalogDecl;
use krishiv_store::{ObjectScheme, ParsedUrl, StoreSettings, parse_object_url};

use super::key_of;
use crate::iceberg_rest::LoadedTable;
use crate::iceberg_rest::types::CatalogConfig;
use crate::iceberg_rest::vended::VendedPrefix;

/// The catalog key naming the S3 endpoint.
pub(crate) const S3_ENDPOINT_KEY: &str = "s3.endpoint";

/// The keys `allowConfigKeys` may list, with the `fs.*` option each sets.
const STORE_KEYS: [(&str, &str); 3] = [
    (S3_ENDPOINT_KEY, krishiv_store::S3_ENDPOINT),
    ("s3.path-style-access", krishiv_store::S3_PATH_STYLE_ACCESS),
    ("client.region", krishiv_store::S3_ENDPOINT_REGION),
];

/// `fs.*` options by key.
type Options = BTreeMap<String, OptionValue>;

/// Refuses a declaration whose `allowConfigKeys` names a key outside [`STORE_KEYS`].
pub(crate) fn check_allowed(decl: &CatalogDecl) -> Result<(), KrishivError> {
    let known = |key: &String| STORE_KEYS.iter().any(|(k, _)| k == key);
    match decl.allow_config_keys.iter().find(|k| !known(k)) {
        None => Ok(()),
        Some(key) => Err(KrishivInvalidConfigValue {
            value: format!("'{key}'"),
            key: format!("\"{}\"", key_of(decl, "allowConfigKeys")),
            reason: format!(
                "the keys a catalog may set are {}",
                STORE_KEYS.map(|(k, _)| k).join(", ")
            ),
        }
        .into()),
    }
}

/// The store options one `loadTable` answer names, of the allowed keys only (module docs).
#[derive(Debug, Clone, Default)]
pub(crate) struct StoreOptions {
    /// The `/v1/config` defaults, under everything else.
    defaults: Options,
    /// For a location no credential's prefix covers.
    table: Options,
    /// Per storage credential: its options over those of `table`.
    prefixes: Vec<(VendedPrefix, Options)>,
}

impl StoreOptions {
    /// The options of `answer`, over those of the catalog's own configuration `server`.
    pub(crate) fn new(
        allowed: &BTreeSet<String>,
        server: Option<&CatalogConfig>,
        answer: &LoadedTable,
    ) -> Self {
        if allowed.is_empty() {
            return Self::default();
        }
        let (mut defaults, mut table) = (Options::new(), Options::new());
        if let Some(server) = server {
            apply(&mut defaults, allowed, &server.defaults);
            apply(&mut table, allowed, &server.overrides);
        }
        apply(&mut table, allowed, &answer.config);
        let prefixes = answer
            .storage_credentials
            .iter()
            .filter_map(|c| {
                // A prefix that does not parse fails the credential itself, so nothing is read with it.
                let prefix = VendedPrefix::parse(&c.prefix).ok()?;
                let mut options = table.clone();
                apply(&mut options, allowed, &c.config);
                Some((prefix, options))
            })
            .collect();
        Self {
            defaults,
            table,
            prefixes,
        }
    }

    /// These options for a session with `settings`: a default the session sets itself is dropped.
    pub(crate) fn under(mut self, settings: &dyn StoreSettings) -> Self {
        self.defaults
            .retain(|option, _| !spellings(option).any(|key| settings.lookup(key).is_some()));
        self
    }

    /// The options to open `path` with: `given`, and the catalog's where `given` does not name the key.
    pub(crate) fn over<'a>(&self, path: &str, given: &'a Options) -> Cow<'a, Options> {
        let Some(named) = self.of(path) else {
            return Cow::Borrowed(given);
        };
        let mut all = Cow::Borrowed(given);
        // The defaults come last: an option already there stays.
        for (option, value) in named.iter().chain(&self.defaults) {
            let set = |key: &str| all.keys().any(|k| k.eq_ignore_ascii_case(key));
            if !spellings(option).any(set) {
                all.to_mut().insert(option.clone(), value.clone());
            }
        }
        all
    }

    /// Whether the catalog gives an S3 endpoint for the files at `url`.
    pub(crate) fn names_endpoint(&self, url: &ParsedUrl) -> bool {
        url.scheme == ObjectScheme::S3
            && self
                .at(url)
                .iter()
                .chain(&self.defaults)
                .any(|(option, _)| option == krishiv_store::S3_ENDPOINT)
    }

    /// The catalog's options for `path`, without the defaults; `None` unless it is an S3 location.
    fn of(&self, path: &str) -> Option<&Options> {
        let url = parse_object_url(path)
            .ok()
            .filter(|u| u.scheme == ObjectScheme::S3)?;
        Some(self.at(&url))
    }

    /// The options of the longest prefix covering `url`, else the table's.
    fn at(&self, url: &ParsedUrl) -> &Options {
        self.prefixes
            .iter()
            .filter(|(prefix, _)| prefix.covers(url))
            .max_by_key(|(prefix, _)| prefix.depth())
            .map_or(&self.table, |(_, options)| options)
    }
}

/// The keys that set the same thing as `option`: the store reads the region under two names.
fn spellings(option: &str) -> impl Iterator<Item = &str> {
    let other = (option == krishiv_store::S3_ENDPOINT_REGION).then_some(krishiv_store::S3_REGION);
    std::iter::once(option).chain(other)
}

/// Sets in `options` what `config` gives for each allowed key.
fn apply(
    options: &mut Options,
    allowed: &BTreeSet<String>,
    config: &BTreeMap<String, SecretString>,
) {
    for (key, option) in STORE_KEYS {
        if !allowed.contains(key) {
            continue;
        }
        if let Some(value) = config.get(key).map(|v| v.expose_secret().trim())
            && !value.is_empty()
        {
            options.insert(option.to_owned(), OptionValue::from_user(option, value));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg_rest::types::StorageCredential;

    type Pairs<'a> = &'a [(&'a str, &'a str)];

    fn map(pairs: Pairs<'_>) -> BTreeMap<String, SecretString> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), SecretString::new(*v)))
            .collect()
    }

    fn answer(config: Pairs<'_>, credentials: &[(&str, Pairs<'_>)]) -> LoadedTable {
        LoadedTable {
            metadata_location: None,
            location: "s3://b/wh/t".to_owned(),
            format_version: 2,
            metadata: serde_json::Value::Null,
            config: map(config),
            storage_credentials: credentials
                .iter()
                .map(|(prefix, config)| StorageCredential {
                    prefix: (*prefix).to_owned(),
                    config: map(config),
                })
                .collect(),
            remote_signing: None,
            restricted: false,
        }
    }

    fn server(defaults: Pairs<'_>, overrides: Pairs<'_>) -> CatalogConfig {
        CatalogConfig {
            defaults: map(defaults),
            overrides: map(overrides),
            ..CatalogConfig::default()
        }
    }

    fn allowed(keys: &[&str]) -> BTreeSet<String> {
        keys.iter().map(|k| (*k).to_owned()).collect()
    }

    /// The options `path` opens with when the read names `given`, as plain text.
    fn opened(options: &StoreOptions, path: &str, given: Pairs<'_>) -> Vec<(String, String)> {
        let given = given
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::from_user(k, *v)))
            .collect();
        options
            .over(path, &given)
            .iter()
            .map(|(k, v)| (k.clone(), v.as_plain().unwrap().to_owned()))
            .collect()
    }

    fn region(options: &StoreOptions, path: &str) -> String {
        let all = opened(options, path, &[]);
        let [(key, value)] = all.as_slice() else {
            panic!("one option: {all:?}")
        };
        assert_eq!(key, krishiv_store::S3_ENDPOINT_REGION);
        value.clone()
    }

    #[test]
    fn the_nearer_setting_wins() {
        let keys = allowed(&["client.region"]);
        let of = |server: &CatalogConfig, answer: &LoadedTable| {
            region(
                &StoreOptions::new(&keys, Some(server), answer),
                "s3://b/wh/t/f.parquet",
            )
        };
        let defaults = server(&[("client.region", "default")], &[]);
        let both = server(
            &[("client.region", "default")],
            &[("client.region", "override")],
        );
        let table: Pairs<'_> = &[("client.region", "table")];
        assert_eq!(of(&defaults, &answer(&[], &[])), "default");
        assert_eq!(of(&both, &answer(&[], &[])), "override");
        assert_eq!(of(&both, &answer(table, &[])), "table");
        let credential = answer(table, &[("s3://b/wh", &[("client.region", "credential")])]);
        assert_eq!(of(&both, &credential), "credential");
    }

    /// The session's own setting, in either spelling and any case, is over a default and under an override.
    #[test]
    fn a_session_setting_is_between_the_defaults_and_the_overrides() {
        let keys = allowed(&["client.region"]);
        let default: Pairs<'_> = &[("client.region", "default")];
        let of = |overrides: Pairs<'_>, set: &str| {
            let settings = BTreeMap::from([(set.to_owned(), "session".to_owned())]);
            let options =
                StoreOptions::new(&keys, Some(&server(default, overrides)), &answer(&[], &[]));
            opened(&options.under(&settings), "s3://b/f", &[])
        };
        for set in ["fs.s3a.endpoint.region", "fs.s3a.region", "FS.S3A.REGION"] {
            assert!(of(&[], set).is_empty(), "{set}");
            let over = of(&[("client.region", "override")], set);
            assert_eq!(over.len(), 1, "{set}");
            assert_eq!(over[0].1, "override", "{set}");
        }
        assert_eq!(of(&[], "fs.s3a.endpoint")[0].1, "default");
    }

    #[test]
    fn the_longest_covering_prefix_wins() {
        let answer = answer(
            &[("client.region", "table")],
            &[
                ("s3://b/wh", &[("client.region", "wide")]),
                ("s3://b/wh/t", &[("client.region", "narrow")]),
                ("s3://b/plain", &[]),
            ],
        );
        let options = StoreOptions::new(&allowed(&["client.region"]), None, &answer);
        assert_eq!(region(&options, "s3://b/wh/t/f"), "narrow");
        assert_eq!(region(&options, "s3a://b/wh/u/f"), "wide");
        assert_eq!(region(&options, "s3://b/plain/f"), "table");
        assert_eq!(region(&options, "s3://other/f"), "table");
    }

    /// Only the allowed keys, never one beside them, and a blank value sets nothing.
    #[test]
    fn only_allowed_keys_with_a_value_apply() {
        let answer = answer(
            &[
                ("s3.endpoint", "http://minio:9000"),
                ("s3.path-style-access", " true "),
                ("client.region", "  "),
                ("s3.access-key-id", "AKIA"),
            ],
            &[],
        );
        let options = StoreOptions::new(
            &allowed(&["s3.path-style-access", "client.region"]),
            None,
            &answer,
        );
        assert_eq!(
            opened(&options, "s3://b/f", &[]),
            [(
                krishiv_store::S3_PATH_STYLE_ACCESS.to_owned(),
                "true".to_owned()
            )]
        );
        let none = StoreOptions::new(&BTreeSet::new(), None, &answer);
        assert!(opened(&none, "s3://b/f", &[]).is_empty());
    }

    /// An option the read itself names wins, whatever its case; another scheme's path takes nothing.
    #[test]
    fn the_reads_own_option_wins_and_other_schemes_take_none() {
        let answer = answer(&[("s3.endpoint", "http://catalog:9000")], &[]);
        let options = StoreOptions::new(&allowed(&["s3.endpoint"]), None, &answer);
        let own: Pairs<'_> = &[("FS.S3A.ENDPOINT", "http://own:9000")];
        assert_eq!(
            opened(&options, "s3://b/f", own),
            [("FS.S3A.ENDPOINT".to_owned(), "http://own:9000".to_owned())]
        );
        let region = StoreOptions::new(
            &allowed(&["client.region"]),
            Some(&server(&[("client.region", "default")], &[])),
            &self::answer(&[("client.region", "table")], &[]),
        );
        let own: Pairs<'_> = &[("fs.s3a.region", "own")];
        assert_eq!(
            opened(&region, "s3://b/f", own),
            [("fs.s3a.region".to_owned(), "own".to_owned())]
        );
        for path in ["/tmp/f", "gs://b/f", "https://h/f"] {
            assert!(opened(&options, path, &[]).is_empty(), "{path}");
        }
    }
}
