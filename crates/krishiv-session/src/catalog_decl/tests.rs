// SPDX-License-Identifier: Apache-2.0
//! Declared catalogs (design P3-T067 §8, declarations).

use std::sync::Arc;

use krishiv_io::egress::{EgressPolicy, PrivateAddresses, ProviderEndpoints};

use super::*;

const ALL: [CatalogType; 7] = [
    CatalogType::IcebergRest,
    CatalogType::Hive,
    CatalogType::Unity,
    CatalogType::Glue,
    CatalogType::Sqlite,
    CatalogType::Hadoop,
    CatalogType::Memory,
];

fn parse(pairs: &[(&str, &str)], mode: DeclMode) -> Result<CatalogDeclarations, KrishivError> {
    CatalogDeclarations::parse(pairs.iter().copied(), mode, &ALL, None)
}

fn err(pairs: &[(&str, &str)], mode: DeclMode) -> String {
    parse(pairs, mode).unwrap_err().to_string()
}

const REST: [(&str, &str); 6] = [
    ("krishiv.catalog.lake.type", "iceberg-rest"),
    (
        "krishiv.catalog.lake.uri",
        "https://catalog.example.com/api/catalog",
    ),
    ("krishiv.catalog.lake.warehouse", "analytics"),
    ("krishiv.catalog.lake.auth", "client-credentials"),
    ("krishiv.catalog.lake.clientId", "krishiv"),
    ("krishiv.catalog.lake.clientSecret", "env:LAKE_SECRET"),
];

fn rest_with(extra: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
    let mut v = REST.to_vec();
    v.push((
        "krishiv.catalog.lake.tokenEndpoint",
        "https://idp.example.com/oauth2/token",
    ));
    v.extend_from_slice(extra);
    v
}

#[test]
fn catalog_keys_parse_same_in_all_modes() {
    let pairs = rest_with(&[("krishiv.catalog.mem.type", "memory")]);
    let server = parse(&pairs, DeclMode::Server).unwrap();
    let embedded = parse(&pairs, DeclMode::Embedded).unwrap();
    assert_eq!(server, embedded);
    let lake = &server.catalogs[0];
    assert_eq!(lake.name, "lake");
    assert_eq!(lake.kind, CatalogType::IcebergRest);
    assert_eq!(lake.storage, CatalogStorage::Vended);
    assert_eq!(lake.auth.name(), "client-credentials");
    assert_eq!(
        lake.declared_hosts(),
        ["catalog.example.com", "idp.example.com"]
    );
    assert_eq!(server.catalogs[1].storage, CatalogStorage::AllowedPrefixes);
}

#[test]
fn spark_catalog_alias_maps() {
    let pairs = [
        (
            "spark.sql.catalog.lake",
            "org.apache.iceberg.spark.SparkCatalog",
        ),
        ("spark.sql.catalog.lake.type", "rest"),
        (
            "spark.sql.catalog.lake.uri",
            "https://catalog.example.com/api/catalog",
        ),
        ("spark.sql.catalog.lake.warehouse", "analytics"),
        ("spark.sql.catalog.lake.credential", "id:secret"),
        (
            "spark.sql.catalog.lake.oauth2-server-uri",
            "https://idp.example.com/token",
        ),
        ("spark.sql.catalog.lake.scope", "catalog"),
        (
            "spark.sql.catalog.lake.header.X-Iceberg-Access-Delegation",
            "vended-credentials",
        ),
    ];
    let decls = parse(&pairs, DeclMode::Embedded).unwrap();
    let lake = &decls.catalogs[0];
    assert_eq!(lake.kind, CatalogType::IcebergRest);
    assert_eq!(lake.warehouse.as_deref(), Some("analytics"));
    match &lake.auth {
        CatalogAuth::ClientCredentials {
            client_id,
            token_endpoint,
            scope,
            ..
        } => {
            assert_eq!(client_id, "id");
            assert_eq!(token_endpoint, "https://idp.example.com/token");
            assert_eq!(scope.as_deref(), Some("catalog"));
        }
        other => panic!("{other:?}"),
    }
    // A Spark credential inline is refused in server mode (a reference only).
    let text = err(&pairs, DeclMode::Server);
    assert!(text.contains("spark.sql.catalog.lake.credential"), "{text}");
    assert!(!text.contains("id:secret"), "{text}");
    // Unity's class.
    let unity = parse(
        &[
            (
                "spark.sql.catalog.uc",
                "io.unitycatalog.spark.UCSingleCatalog",
            ),
            ("spark.sql.catalog.uc.uri", "https://uc.example.com"),
            ("spark.sql.catalog.uc.token", "env:UC_TOKEN"),
        ],
        DeclMode::Server,
    )
    .unwrap();
    assert_eq!(unity.catalogs[0].kind, CatalogType::Unity);
    assert_eq!(unity.catalogs[0].auth.name(), "token");
}

fn uc(
    extra: &[(&'static str, &'static str)],
    uri: &'static str,
) -> Vec<(&'static str, &'static str)> {
    let mut v = vec![
        (
            "spark.sql.catalog.uc",
            "io.unitycatalog.spark.UCSingleCatalog",
        ),
        ("spark.sql.catalog.uc.uri", uri),
    ];
    v.extend_from_slice(extra);
    v
}

const UC_URI: &str = "https://uc.example.com";

/// UC's Spark auth options (design `0.4-unity.md` §2, UC-5; `AuthConfigUtils` at UC v0.7.0).
#[test]
fn unity_spark_auth_options_map() {
    // `auth.token` is `token`'s new spelling; `auth.type = static` is the same.
    for extra in [
        &[("spark.sql.catalog.uc.auth.token", "env:UC_TOKEN")][..],
        &[
            ("spark.sql.catalog.uc.auth.type", "static"),
            ("spark.sql.catalog.uc.auth.token", "env:UC_TOKEN"),
        ][..],
        &[
            ("spark.sql.catalog.uc.auth.type", "STATIC"),
            ("spark.sql.catalog.uc.token", "env:UC_TOKEN"),
        ][..],
    ] {
        let d = parse(&uc(extra, UC_URI), DeclMode::Server).unwrap();
        assert_eq!(d.catalogs[0].kind, CatalogType::Unity);
        assert_eq!(d.catalogs[0].auth.name(), "token", "{extra:?}");
    }
    // `auth.type = oauth` is client-credentials with the `auth.oauth.*` fields.
    let d = parse(
        &uc(
            &[
                ("spark.sql.catalog.uc.auth.type", "oauth"),
                (
                    "spark.sql.catalog.uc.auth.oauth.uri",
                    "https://idp.example.com/token",
                ),
                ("spark.sql.catalog.uc.auth.oauth.clientId", "krishiv"),
                (
                    "spark.sql.catalog.uc.auth.oauth.clientSecret",
                    "env:UC_SECRET",
                ),
                ("spark.sql.catalog.uc.auth.oauth.scope", "sql"),
            ],
            UC_URI,
        ),
        DeclMode::Server,
    )
    .unwrap();
    match &d.catalogs[0].auth {
        CatalogAuth::ClientCredentials {
            client_id,
            token_endpoint,
            scope,
            ..
        } => {
            assert_eq!(client_id, "krishiv");
            assert_eq!(token_endpoint, "https://idp.example.com/token");
            assert_eq!(scope.as_deref(), Some("sql"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn unity_spark_auth_refusals_name_the_key() {
    // Both token spellings: an error, as UC's `AuthConfigUtils`.
    let text = err(
        &uc(
            &[
                ("spark.sql.catalog.uc.token", "env:A"),
                ("spark.sql.catalog.uc.auth.token", "env:B"),
            ],
            UC_URI,
        ),
        DeclMode::Embedded,
    );
    assert!(text.contains("set twice"), "{text}");
    assert!(
        text.contains("spark.sql.catalog.uc.auth.token")
            && text.contains("spark.sql.catalog.uc.token"),
        "{text}"
    );
    let text = err(
        &uc(&[("spark.sql.catalog.uc.auth.type", "pat")], UC_URI),
        DeclMode::Embedded,
    );
    assert!(
        text.contains("auth.type") && text.contains("static or oauth"),
        "{text}"
    );
    let text = err(
        &uc(
            &[
                ("spark.sql.catalog.uc.auth.type", "oauth"),
                ("spark.sql.catalog.uc.token", "env:A"),
            ],
            UC_URI,
        ),
        DeclMode::Embedded,
    );
    assert!(text.contains("takes no token"), "{text}");
    // An option of the Iceberg class is no Unity option.
    let text = err(
        &uc(&[("spark.sql.catalog.uc.credential", "id:secret")], UC_URI),
        DeclMode::Embedded,
    );
    assert!(text.contains("no option `credential`"), "{text}");
}

#[test]
fn unity_empty_token_is_no_auth_only_embedded_on_loopback() {
    for uri in [
        "http://localhost:8080",
        "http://127.0.0.1:8080/",
        "http://[::1]:8080",
    ] {
        let d = parse(
            &uc(&[("spark.sql.catalog.uc.token", "")], uri),
            DeclMode::Embedded,
        )
        .unwrap();
        assert_eq!(d.catalogs[0].auth.name(), "none", "{uri}");
    }
    for (uri, mode) in [
        ("http://localhost:8080", DeclMode::Server),
        ("https://uc.example.com", DeclMode::Embedded),
        ("http://user@localhost:8080", DeclMode::Embedded),
        ("http://localhost.example.com", DeclMode::Embedded),
    ] {
        let text = err(&uc(&[("spark.sql.catalog.uc.auth.token", " ")], uri), mode);
        assert!(text.contains("empty token"), "{uri} {mode:?}: {text}");
    }
}

#[test]
fn unknown_catalog_class_fails_startup() {
    let text = err(
        &[("spark.sql.catalog.x", "com.example.MyCatalog")],
        DeclMode::Embedded,
    );
    assert!(text.contains("spark.sql.catalog.x"), "{text}");
    assert!(text.contains("com.example.MyCatalog"), "{text}");
    let text = err(
        &[("spark.sql.catalog.x.uri", "https://h")],
        DeclMode::Embedded,
    );
    assert!(text.contains("class"), "{text}");
}

#[test]
fn unknown_catalog_option_fails_startup() {
    let text = err(
        &rest_with(&[("krishiv.catalog.lake.uriTypo", "x")]),
        DeclMode::Server,
    );
    assert!(text.contains("krishiv.catalog.lake.uriTypo"), "{text}");
    let text = err(
        &rest_with(&[("krishiv.catalog.lake.option.s3.endpoint", "x")]),
        DeclMode::Server,
    );
    assert!(text.contains("option.s3.endpoint"), "{text}");
    let text = err(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            ("spark.sql.catalog.lake.uri", "https://h"),
            ("spark.sql.catalog.lake.cache-enabled", "false"),
        ],
        DeclMode::Embedded,
    );
    assert!(text.contains("cache-enabled"), "{text}");
}

#[test]
fn java_only_catalog_option_warns() {
    let decls = parse(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            ("spark.sql.catalog.lake.uri", "https://h"),
            (
                "spark.sql.catalog.lake.rest-metrics-reporting-enabled",
                "true",
            ),
            (
                "spark.sql.catalog.lake.io-impl",
                "org.apache.iceberg.aws.s3.S3FileIO",
            ),
        ],
        DeclMode::Server,
    )
    .unwrap();
    assert_eq!(decls.warnings.len(), 2, "{:?}", decls.warnings);
}

#[test]
fn custom_io_impl_fails_startup() {
    let text = err(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            ("spark.sql.catalog.lake.uri", "https://h"),
            (
                "spark.sql.catalog.lake.io-impl",
                "com.example.EncryptingFileIO",
            ),
        ],
        DeclMode::Embedded,
    );
    assert!(text.contains("io-impl"), "{text}");
}

#[test]
fn compiled_out_catalog_type_fails_startup() {
    let e = CatalogDeclarations::parse(
        [("krishiv.catalog.g.type", "glue")],
        DeclMode::Server,
        &[CatalogType::Memory],
        None,
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(e.to_string().contains("glue"), "{e}");
}

#[test]
fn literal_secret_refused_in_server_mode() {
    let mut pairs = rest_with(&[]);
    pairs.retain(|(k, _)| !k.ends_with("clientSecret"));
    pairs.push(("krishiv.catalog.lake.clientSecret", "hunter2-literal"));
    for mode in [DeclMode::Server, DeclMode::Embedded] {
        let text = err(&pairs, mode);
        assert!(text.contains("clientSecret"), "{text}");
        assert!(!text.contains("hunter2"), "{text}");
    }
}

#[test]
fn reserved_and_malformed_names_fail_startup() {
    for name in ["spark_catalog", "system", "delegation", "vended"] {
        let key = format!("krishiv.catalog.{name}.type");
        let text = err(&[(key.as_str(), "memory")], DeclMode::Embedded);
        assert!(text.contains("reserved"), "{text}");
    }
    let text = err(
        &[("krishiv.catalog.Lake.type", "memory")],
        DeclMode::Embedded,
    );
    assert!(text.contains("lowercase"), "{text}");
}

#[test]
fn empty_tenants_fails_startup() {
    let text = err(
        &[
            ("krishiv.catalog.m.type", "memory"),
            ("krishiv.catalog.m.tenants", " , "),
        ],
        DeclMode::Server,
    );
    assert!(text.contains("krishiv.catalog.m.tenants"), "{text}");
}

/// `allowConfigKeys` is read only by an `iceberg-rest` catalog with vended storage; anywhere else it would be
/// accepted and do nothing.
#[test]
fn allow_config_keys_needs_a_vended_iceberg_rest_catalog() {
    let refused = |settings: &[(&str, &str)], keys: &str| {
        let mut all = settings.to_vec();
        all.push(("krishiv.catalog.m.allowConfigKeys", keys));
        let text = err(&all, DeclMode::Embedded);
        assert!(text.contains("krishiv.catalog.m.allowConfigKeys"), "{text}");
    };
    let rest = [
        ("krishiv.catalog.m.type", "iceberg-rest"),
        ("krishiv.catalog.m.uri", "http://localhost:1"),
    ];
    let vended = [rest[0], rest[1], ("krishiv.catalog.m.storage", "vended")];
    refused(&[("krishiv.catalog.m.type", "memory")], "s3.endpoint");
    // Vended is the iceberg-rest default, so other storage is named here.
    refused(
        &[
            rest[0],
            rest[1],
            ("krishiv.catalog.m.storage", "allowed-prefixes"),
        ],
        "s3.endpoint",
    );
    refused(
        &[
            ("krishiv.catalog.m.type", "unity"),
            ("krishiv.catalog.m.uri", "http://localhost:1"),
            ("krishiv.catalog.m.storage", "vended"),
        ],
        "s3.endpoint",
    );
    refused(&vended, " , ");

    let mut accepted = vended.to_vec();
    accepted.push((
        "krishiv.catalog.m.allowConfigKeys",
        " s3.endpoint , client.region",
    ));
    let decls = parse(&accepted, DeclMode::Embedded).unwrap();
    let keys: Vec<_> = decls.catalogs[0].allow_config_keys.iter().collect();
    assert_eq!(keys, ["client.region", "s3.endpoint"]);
}

#[test]
fn catalog_hidden_from_other_tenant() {
    let decls = parse(
        &[
            ("krishiv.catalog.m.type", "memory"),
            ("krishiv.catalog.m.tenants", "acme, globex"),
            ("krishiv.catalog.open.type", "memory"),
        ],
        DeclMode::Server,
    )
    .unwrap();
    let m = &decls.catalogs[0];
    assert!(m.visible_to(Some("acme")));
    assert!(!m.visible_to(Some("initech")));
    let open = &decls.catalogs[1];
    assert!(open.visible_to(Some("initech")));
    assert!(open.visible_to(None));
}

#[test]
fn tenantless_principal_hidden_from_tenant_catalog() {
    let decls = parse(
        &[
            ("krishiv.catalog.m.type", "memory"),
            ("krishiv.catalog.m.tenants", "acme"),
        ],
        DeclMode::Server,
    )
    .unwrap();
    assert!(!decls.catalogs[0].visible_to(None));
}

#[test]
fn http_uri_needs_allow_insecure_in_server_mode() {
    let mut pairs = rest_with(&[]);
    pairs.retain(|(k, _)| !k.ends_with(".uri"));
    pairs.push(("krishiv.catalog.lake.uri", "http://catalog.internal:8181"));
    assert!(err(&pairs, DeclMode::Server).contains("allowInsecure"));
    assert!(parse(&pairs, DeclMode::Embedded).is_ok());
    pairs.push(("krishiv.catalog.lake.allowInsecure", "true"));
    let decls = parse(&pairs, DeclMode::Server).unwrap();
    assert_eq!(decls.warnings.len(), 1);
}

#[test]
fn missing_keys_and_bad_values_fail_startup() {
    assert!(
        err(
            &[("krishiv.catalog.r.type", "iceberg-rest")],
            DeclMode::Embedded
        )
        .contains("uri")
    );
    assert!(err(&[("krishiv.catalog.r.type", "nessie")], DeclMode::Embedded).contains("nessie"));
    assert!(
        err(
            &[("krishiv.catalog.r.uri", "https://h")],
            DeclMode::Embedded
        )
        .contains("type")
    );
    // The token endpoint is required for client credentials (no `/v1/oauth/tokens`).
    let text = err(&REST, DeclMode::Server);
    assert!(text.contains("tokenEndpoint"), "{text}");
    let text = err(
        &[
            ("krishiv.catalog.m.type", "memory"),
            ("krishiv.catalog.default", "other"),
        ],
        DeclMode::Server,
    );
    assert!(text.contains("krishiv.catalog.default"), "{text}");
}

/// A `token` no request would carry is refused, not dropped (`auth` unset or `none`).
#[test]
fn a_token_without_auth_token_fails_startup() {
    for auth in [None, Some("none")] {
        let mut pairs = vec![
            ("krishiv.catalog.r.type", "iceberg-rest"),
            ("krishiv.catalog.r.uri", "https://h"),
            ("krishiv.catalog.r.token", "env:PATH"),
        ];
        pairs.extend(auth.map(|a| ("krishiv.catalog.r.auth", a)));
        let text = err(&pairs, DeclMode::Server);
        assert!(text.contains("krishiv.catalog.r.token"), "{text}");
        assert!(text.contains("auth = token only"), "{text}");
    }
}

const DELEGATED: [(&str, &str); 4] = [
    ("krishiv.catalog.r.type", "iceberg-rest"),
    ("krishiv.catalog.r.uri", "https://h"),
    ("krishiv.catalog.r.auth", "delegated"),
    ("krishiv.catalog.r.audience", "lake-api"),
];

fn delegated_with(extra: &[(&'static str, &'static str)]) -> Vec<(&'static str, &'static str)> {
    let mut v = DELEGATED.to_vec();
    v.extend_from_slice(extra);
    v
}

/// P3-T067 §3.3: `auth = delegated` defaults to exchange with the server's client as actor.
#[test]
fn delegated_exchange_and_forward_parse() {
    let pairs = delegated_with(&[
        ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
        ("krishiv.catalog.r.clientId", "krishiv"),
        ("krishiv.catalog.r.clientSecret", "env:R_SECRET"),
        ("krishiv.catalog.r.scope", "lake"),
    ]);
    let decl = &parse(&pairs, DeclMode::Server).unwrap().catalogs[0];
    let CatalogAuth::Delegated {
        delegation,
        audience,
        token_endpoint,
        scope,
        actor,
        client,
    } = &decl.auth
    else {
        panic!("{:?}", decl.auth)
    };
    assert_eq!(*delegation, Delegation::Exchange);
    assert_eq!(audience, "lake-api");
    assert_eq!(token_endpoint.as_deref(), Some("https://idp/token"));
    assert_eq!(scope.as_deref(), Some("lake"));
    assert_eq!(actor.as_ref().unwrap().client_id, "krishiv");
    assert!(client.is_none());
    assert_eq!(decl.auth.name(), "delegated");
    assert_eq!(decl.declared_hosts(), ["h", "idp"]);

    let pairs = delegated_with(&[
        ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
        ("krishiv.catalog.r.actorToken", "none"),
    ]);
    let decl = &parse(&pairs, DeclMode::Server).unwrap().catalogs[0];
    assert!(matches!(
        &decl.auth,
        CatalogAuth::Delegated {
            actor: None,
            client: None,
            ..
        }
    ));

    // No actor token, but the server logs in as its client on the exchange (Keycloak).
    let pairs = delegated_with(&[
        ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
        ("krishiv.catalog.r.actorToken", "none"),
        ("krishiv.catalog.r.clientId", "krishiv"),
        ("krishiv.catalog.r.clientSecret", "env:R_SECRET"),
    ]);
    let decl = &parse(&pairs, DeclMode::Server).unwrap().catalogs[0];
    let CatalogAuth::Delegated {
        actor: None,
        client: Some(client),
        ..
    } = &decl.auth
    else {
        panic!("{:?}", decl.auth)
    };
    assert_eq!(client.client_id, "krishiv");

    let pairs = delegated_with(&[("krishiv.catalog.r.delegation", "forward")]);
    let decl = &parse(&pairs, DeclMode::Server).unwrap().catalogs[0];
    assert_eq!(decl.auth.delegation(), Some(Delegation::Forward));
}

#[test]
fn each_hive_uri_is_declared_and_checked() {
    let parse = |uri: &str| {
        let policy = Arc::new(EgressPolicy::new(
            PrivateAddresses::Deny,
            Vec::new(),
            ProviderEndpoints::default(),
        ));
        CatalogDeclarations::parse(
            [
                ("krishiv.catalog.h.type", "hive"),
                ("krishiv.catalog.h.uri", uri),
            ],
            DeclMode::Server,
            &[CatalogType::Hive],
            Some(&policy),
        )
    };
    let decl = &parse("thrift://a:9083,thrift://10.0.0.1:9083,")
        .unwrap()
        .catalogs[0];
    assert_eq!(decl.uris(), ["thrift://a:9083", "thrift://10.0.0.1:9083"]);
    assert_eq!(decl.declared_hosts(), ["a", "10.0.0.1"]);
    // The link-local address is never allowed, wherever it stands in the list.
    let e = parse("thrift://a:9083,thrift://169.254.169.254:9083").unwrap_err();
    assert!(e.to_string().contains("krishiv.catalog.h.uri"), "{e}");
    // An empty or padded entry is no egress matter: the catalog's factory refuses it with its own text.
    for (uri, second) in [
        ("thrift://a:9083,,thrift://b:9083", ""),
        ("thrift://a:9083, thrift://b:9083", " thrift://b:9083"),
    ] {
        assert_eq!(parse(uri).unwrap().catalogs[0].uris()[1], second);
    }
}

#[test]
fn delegated_refusals_name_the_key() {
    for (extra, key) in [
        (vec![], "krishiv.catalog.r.tokenEndpoint"),
        (
            vec![("krishiv.catalog.r.tokenEndpoint", "https://idp/token")],
            "krishiv.catalog.r.clientId",
        ),
        (
            vec![
                ("krishiv.catalog.r.delegation", "forward"),
                ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
            ],
            "krishiv.catalog.r.tokenEndpoint",
        ),
        (
            vec![("krishiv.catalog.r.delegation", "relay")],
            "krishiv.catalog.r.delegation",
        ),
        (
            vec![
                ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
                ("krishiv.catalog.r.actorToken", "user"),
            ],
            "krishiv.catalog.r.actorToken",
        ),
        // The client of an exchange without an actor token: both parts or neither.
        (
            vec![
                ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
                ("krishiv.catalog.r.actorToken", "none"),
                ("krishiv.catalog.r.clientId", "krishiv"),
            ],
            "krishiv.catalog.r.clientSecret",
        ),
        (
            vec![
                ("krishiv.catalog.r.tokenEndpoint", "https://idp/token"),
                ("krishiv.catalog.r.actorToken", "none"),
                ("krishiv.catalog.r.clientSecret", "env:R_SECRET"),
            ],
            "krishiv.catalog.r.clientId",
        ),
    ] {
        let e = parse(&delegated_with(&extra), DeclMode::Server).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{e}"
        );
        assert!(e.to_string().contains(key), "{key}: {e}");
    }
    // No audience.
    let e = err(&DELEGATED[..3], DeclMode::Server);
    assert!(e.contains("krishiv.catalog.r.audience"), "{e}");
    // `delegation` on a catalog that is not delegated.
    let mut pairs = rest_with(&[("krishiv.catalog.lake.delegation", "forward")]);
    pairs.retain(|(k, _)| !k.ends_with("warehouse"));
    let e = err(&pairs, DeclMode::Server);
    assert!(e.contains("auth = delegated only"), "{e}");
}

#[test]
fn remote_signing_refused_in_this_build() {
    let pairs = [
        ("krishiv.catalog.r.type", "iceberg-rest"),
        ("krishiv.catalog.r.uri", "https://h"),
        ("krishiv.catalog.r.storage", "remote-signing"),
    ];
    let e = parse(&pairs, DeclMode::Server).unwrap_err();
    assert!(e.to_string().contains("remote signing"), "{e}");
}

#[test]
fn s3_tables_warehouse_refused() {
    let e = parse(
        &[
            ("krishiv.catalog.r.type", "iceberg-rest"),
            ("krishiv.catalog.r.uri", "https://h"),
            (
                "krishiv.catalog.r.warehouse",
                "arn:aws:s3tables:us-east-1:1:bucket/b",
            ),
        ],
        DeclMode::Server,
    )
    .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
}

fn deny() -> Arc<EgressPolicy> {
    EgressPolicy::new(
        PrivateAddresses::Deny,
        Vec::new(),
        ProviderEndpoints::default(),
    )
}

fn checked(pairs: &[(&str, &str)]) -> Result<CatalogDeclarations, KrishivError> {
    CatalogDeclarations::parse(pairs.iter().copied(), DeclMode::Server, &ALL, Some(&deny()))
}

#[test]
fn glue_endpoint_checked_when_set() {
    let pairs = [
        ("krishiv.catalog.g.type", "glue"),
        (
            "krishiv.catalog.g.option.endpoint",
            "https://169.254.169.254",
        ),
    ];
    assert!(parse(&pairs, DeclMode::Server).is_ok());
    let e = checked(&pairs).unwrap_err();
    assert!(e.to_string().contains("option.endpoint"), "{e}");
    assert!(!e.to_string().contains("169.254"), "{e}");
    // A private on-premises endpoint is exempt by name for the Glue client.
    let pairs = [
        ("krishiv.catalog.g.type", "glue"),
        ("krishiv.catalog.g.option.endpoint", "https://10.0.0.7:4566"),
    ];
    let decls = checked(&pairs).unwrap();
    assert_eq!(
        decls.catalogs[0]
            .options
            .get("endpoint")
            .map(String::as_str),
        Some("https://10.0.0.7:4566")
    );
}

/// Review 58a1 nit 2: the catalog `uri` and `tokenEndpoint` literals are checked at startup, in
/// every spelling, by the catalog's own scope (its declared hosts exempt by name, never
/// link-local), and the error names the key, never the address.
#[test]
fn catalog_uri_and_token_endpoint_literals_checked_at_startup() {
    for uri in [
        "https://169.254.169.254/api/catalog",
        "https://2852039166/api/catalog",
        "https://[::ffff:169.254.169.254]/api",
        "https://0xa9fea9fe/api",
    ] {
        let mut pairs = rest_with(&[]);
        pairs[1] = ("krishiv.catalog.lake.uri", uri);
        let e = checked(&pairs).unwrap_err().to_string();
        assert!(e.contains("krishiv.catalog.lake.uri"), "{uri}: {e}");
        assert!(!e.contains("169.254") && !e.contains("2852039166"), "{e}");
    }
    for endpoint in [
        "https://169.254.169.254/token",
        "https://0251.0376.0251.0376/t",
    ] {
        let mut pairs = REST.to_vec();
        pairs.push(("krishiv.catalog.lake.tokenEndpoint", endpoint));
        let e = checked(&pairs).unwrap_err().to_string();
        assert!(
            e.contains("krishiv.catalog.lake.tokenEndpoint"),
            "{endpoint}: {e}"
        );
    }
    // An on-premises catalog and IdP at private literals are their own declared hosts.
    let mut pairs = REST.to_vec();
    pairs[1] = ("krishiv.catalog.lake.uri", "https://10.0.0.5:8181/api");
    pairs.push((
        "krishiv.catalog.lake.tokenEndpoint",
        "https://10.0.0.6/token",
    ));
    let decls = checked(&pairs).unwrap();
    let lake = &decls.catalogs[0];
    assert_eq!(lake.uri.as_deref(), Some("https://10.0.0.5:8181/api"));
    match &lake.auth {
        CatalogAuth::ClientCredentials { token_endpoint, .. } => {
            assert_eq!(token_endpoint, "https://10.0.0.6/token");
        }
        other => panic!("{other:?}"),
    }
    // A name is checked when it resolves, not here.
    assert!(checked(&rest_with(&[])).is_ok());
}

#[test]
fn registered_catalog_settings_are_not_declarations() {
    let mut pairs = rest_with(&[]);
    pairs.push(("krishiv.catalog.requestTimeout", "5s"));
    pairs.push(("krishiv.catalog.maxMetadataBytes", "1g"));
    // The delegation limits are settings, never a catalog named `delegation` (P3-T067 §3.3).
    pairs.push(("krishiv.catalog.delegation.maxExchangesPerMinute", "5"));
    pairs.push((
        "krishiv.catalog.delegation.maxDistinctExchangesPerMinute",
        "2",
    ));
    let decls = parse(&pairs, DeclMode::Server).unwrap();
    assert_eq!(decls.catalogs.len(), 1);
    assert!(!is_declaration_key(
        "krishiv.catalog.delegation.maxExchangesPerMinute"
    ));
    // A mistyped one is a reserved catalog name, not a new catalog.
    let e = err(
        &[("krishiv.catalog.delegation.maxExchanges", "5")],
        DeclMode::Server,
    );
    assert!(e.contains("reserved"), "{e}");
    assert!(!is_declaration_key("krishiv.catalog.requestTimeout"));
    assert!(is_declaration_key("krishiv.catalog.lake.type"));
    assert!(is_declaration_key("spark.sql.catalog.lake"));
    assert!(is_declaration_key("krishiv.catalog.default"));
    assert!(!is_declaration_key("spark.sql.ansi.enabled"));
}

#[test]
fn catalog_keys_are_recognised() {
    assert!(is_catalog_key("krishiv.catalog.x.uri"));
    assert!(is_catalog_key("SPARK.SQL.CATALOG.x"));
    assert!(!is_catalog_key("spark.sql.catalogImplementation"));
}

/// Review M1: the internal `:inline` field cannot be set from configuration; server mode takes
/// references only.
#[test]
fn inline_secret_key_refused() {
    let mut pairs = rest_with(&[]);
    pairs.retain(|(k, _)| !k.ends_with("clientSecret"));
    pairs.push((
        "krishiv.catalog.lake.clientSecret:inline",
        "hunter2-literal",
    ));
    for mode in [DeclMode::Server, DeclMode::Embedded] {
        let text = err(&pairs, mode);
        assert!(text.contains("clientSecret:inline"), "{text}");
        assert!(!text.contains("hunter2"), "{text}");
    }
    let text = err(
        &[
            ("krishiv.catalog.m.type", "memory"),
            ("krishiv.catalog.m.spark:uri", "x"),
        ],
        DeclMode::Embedded,
    );
    assert!(text.contains("spark:uri"), "{text}");
}

/// T067 review 58a1 nit 1: a `uri` (or token endpoint) with userinfo is shown without it in
/// every error and in `Debug`.
#[test]
fn a_uri_userinfo_never_reaches_an_error_or_debug() {
    const CANARY: &str = "Canary-Pw-7f3e";
    let with_uri = |uri: &'static str| {
        let mut pairs = rest_with(&[]);
        pairs.retain(|(k, _)| !k.ends_with(".uri"));
        pairs.push(("krishiv.catalog.lake.uri", uri));
        pairs
    };
    for (pairs, mode) in [
        (
            with_uri("http://svc:Canary-Pw-7f3e@catalog.internal:8181/api"),
            DeclMode::Server,
        ),
        (
            with_uri("ftp://svc:Canary-Pw-7f3e@catalog.internal/api"),
            DeclMode::Embedded,
        ),
        (
            with_uri("http://svc:Canary/Pw@x:Canary-Pw-7f3e@catalog.internal/api"),
            DeclMode::Server,
        ),
        (
            with_uri("http://Canary-Pw-7f3e@catalog.internal/api"),
            DeclMode::Server,
        ),
    ] {
        let e = err(&pairs, mode);
        assert!(!e.contains(CANARY) && !e.contains("svc"), "{e}");
        assert!(e.contains("catalog.internal"), "{e}");
    }
    let mut pairs = REST.to_vec();
    pairs.push((
        "krishiv.catalog.lake.tokenEndpoint",
        "http://svc:Canary-Pw-7f3e@idp.example.com/token",
    ));
    let e = err(&pairs, DeclMode::Server);
    assert!(!e.contains(CANARY) && e.contains("idp.example.com"), "{e}");
    let mut pairs = rest_with(&[]);
    pairs.retain(|(k, _)| !k.ends_with(".uri"));
    pairs.push((
        "krishiv.catalog.lake.uri",
        "https://svc:Canary-Pw-7f3e@catalog.example.com/api",
    ));
    let decls = parse(&pairs, DeclMode::Server).unwrap();
    let shown = format!("{decls:?}");
    assert!(
        !shown.contains(CANARY) && shown.contains("catalog.example.com"),
        "{shown}"
    );
}

/// Review re-check 3 n2: a password holding an unencoded `?`, `#`, `@`, `:` or `/` is removed
/// whole.
#[test]
fn a_userinfo_with_delimiters_is_removed_whole() {
    const CANARY: &str = "Canary-Pw-7f3e";
    for uri in [
        "http://svc:x?Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x#Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x@Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x:Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x/Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x/y?Canary-Pw-7f3e@catalog.internal/x",
        "http://svc:x?y/Canary-Pw-7f3e#z@catalog.internal/x",
        "http://svc:Canary-Pw-7f3e@catalog.internal/x?q=a@b",
    ] {
        let mut pairs = rest_with(&[]);
        pairs.retain(|(k, _)| !k.ends_with(".uri"));
        pairs.push(("krishiv.catalog.lake.uri", uri));
        let e = err(&pairs, DeclMode::Server);
        assert!(!e.contains(CANARY) && !e.contains("svc"), "{uri}: {e}");
        assert!(e.contains("allowInsecure"), "{uri}: {e}");
    }
    assert_eq!(
        shown_uri("https://u:p?ss@host/x"),
        format!("https://{}@host/x", krishiv_common::secret::REDACTED)
    );
    assert_eq!(shown_uri("https://host/x"), "https://host/x");
}

/// Review 58a2 B1: a catalog key in any letter case is a declaration, parsed like the lowercase
/// one; nothing a key routes to the declarations is ever dropped.
#[test]
fn catalog_key_prefixes_match_in_any_case() {
    // A blank `tenants` under a mixed-case prefix still fails startup.
    let mut pairs = rest_with(&[]);
    pairs.push(("Krishiv.catalog.lake.tenants", ""));
    assert!(err(&pairs, DeclMode::Server).contains("empty tenant list"));
    let mut pairs = rest_with(&[]);
    pairs.push(("KRISHIV.CATALOG.lake.tenants", "acme"));
    let decls = parse(&pairs, DeclMode::Server).unwrap();
    assert!(!decls.catalogs[0].visible_to(Some("globex")));
    // A whole declaration in upper case is parsed, and refused as the lowercase one is.
    let e = CatalogDeclarations::parse(
        [
            ("KRISHIV.CATALOG.h.type", "hive"),
            ("krishiv.catalog.h.uri", "thrift://m:9083"),
        ],
        DeclMode::Server,
        &[CatalogType::IcebergRest],
        None,
    )
    .unwrap_err();
    assert!(e.to_string().contains("`hive`"), "{e}");
    // Spark's alias in another case.
    let decls = parse(
        &[
            (
                "Spark.SQL.Catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.CATALOG.lake.type", "rest"),
            (
                "SPARK.sql.catalog.lake.uri",
                "https://catalog.example.com/api",
            ),
        ],
        DeclMode::Embedded,
    )
    .unwrap();
    assert_eq!(decls.catalogs[0].kind, CatalogType::IcebergRest);
    // The default key too.
    let mut pairs = rest_with(&[]);
    pairs.push(("Krishiv.Catalog.Default", "lake"));
    assert_eq!(
        parse(&pairs, DeclMode::Server).unwrap().default.as_deref(),
        Some("lake")
    );
    // Every key `is_declaration_key` accepts is consumed or refused.
    for key in [
        "KRISHIV.CATALOG.requesttimeout",
        "krishiv.catalog.",
        "Spark.Sql.Catalog.",
    ] {
        assert!(is_declaration_key(key), "{key}");
        assert!(parse(&[(key, "x")], DeclMode::Server).is_err(), "{key}");
    }
}

/// Spark's inline `token` is accepted in embedded mode under any case of the Spark prefix, as
/// the parser matches that prefix (CodeRabbit #836).
#[test]
fn spark_inline_token_accepted_under_mixed_case_prefix() {
    for prefix in ["spark.sql.catalog.uc", "Spark.SQL.Catalog.uc"] {
        let class = (prefix.to_owned(), "io.unitycatalog.spark.UCSingleCatalog");
        let uri = (format!("{prefix}.uri"), "https://uc.example.com");
        let token = (format!("{prefix}.token"), "inline-token-value");
        let pairs = [
            (class.0.as_str(), class.1),
            (uri.0.as_str(), uri.1),
            (token.0.as_str(), token.1),
        ];
        let decls = parse(&pairs, DeclMode::Embedded).unwrap();
        match &decls.catalogs[0].auth {
            CatalogAuth::Token(SecretRef::Inline(s)) => {
                assert_eq!(s.expose_secret(), "inline-token-value", "{prefix}");
            }
            other => panic!("{prefix}: {other:?}"),
        }
    }
}

#[test]
fn one_field_under_two_spellings_fails_startup() {
    // Two spellings of one field would merge, the last one winning silently (review 58a2 N4).
    for (first, second) in [
        (
            "krishiv.catalog.lake.tenants",
            "KRISHIV.CATALOG.lake.tenants",
        ),
        ("krishiv.catalog.lake.uri", "spark.sql.catalog.lake.uri"),
        ("krishiv.catalog.default", "spark.sql.defaultCatalog"),
        ("Krishiv.Catalog.Default", "krishiv.catalog.default"),
    ] {
        let mut pairs = rest_with(&[]);
        let value = if first.ends_with(".uri") {
            // Spark's alias spelling of `uri` needs the class key.
            pairs.retain(|(k, _)| *k != first);
            pairs.push((
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ));
            "https://catalog.example.com/api"
        } else if first.ends_with("tenants") {
            "acme"
        } else {
            "lake"
        };
        pairs.push((first, value));
        pairs.push((second, value));
        let e = parse(&pairs, DeclMode::Server).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{first} / {second}: {e}"
        );
        assert!(
            e.to_string().contains("set twice"),
            "{first} / {second}: {e}"
        );
    }
    // Spark's class key in two spellings.
    let e = parse(
        &[
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            (
                "Spark.Sql.Catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "rest"),
            (
                "spark.sql.catalog.lake.uri",
                "https://catalog.example.com/api",
            ),
        ],
        DeclMode::Embedded,
    )
    .unwrap_err();
    assert!(e.to_string().contains("set twice"), "{e}");
    // The same key given twice keeps its meaning: the last value.
    let mut pairs = rest_with(&[]);
    pairs.push(("krishiv.catalog.lake.tenants", "globex"));
    pairs.push(("krishiv.catalog.lake.tenants", "acme"));
    let decls = parse(&pairs, DeclMode::Server).unwrap();
    assert!(decls.catalogs[0].visible_to(Some("acme")));
    assert!(!decls.catalogs[0].visible_to(Some("globex")));
}

/// A delegated declaration's `Debug` (logged at startup) names its mode, audience, actor client
/// and token endpoint host, never the endpoint's userinfo; the client secret shows only as its
/// reference (`env:`/`file:`), since a declaration holds no secret value to print.
#[test]
fn delegated_debug_hides_userinfo_and_secret() {
    let pairs = delegated_with(&[
        (
            "krishiv.catalog.r.tokenEndpoint",
            "https://svc:Canary-Pw-91c2@idp.example.com/token",
        ),
        ("krishiv.catalog.r.clientId", "krishiv"),
        ("krishiv.catalog.r.clientSecret", "env:R_SECRET"),
    ]);
    let decl = &parse(&pairs, DeclMode::Server).unwrap().catalogs[0];
    let shown = format!("{:?}", decl.auth);
    for part in [
        "Delegated",
        "Exchange",
        "lake-api",
        "idp.example.com",
        "ActorClient",
        "krishiv",
    ] {
        assert!(shown.contains(part), "{part}: {shown}");
    }
    assert!(
        !shown.contains("Canary-Pw-91c2") && !shown.contains("svc:"),
        "{shown}"
    );
    assert_eq!(Delegation::Exchange.name(), "exchange");
    assert_eq!(Delegation::Forward.name(), "forward");
}

/// Iceberg's JDBC ("SQL") catalog on a SQLite file (IF-2a): `type = sql` as PyIceberg names it, `sqlite`, and Spark's
/// `type = jdbc`, each with a SQLite URI in SQLAlchemy's or Java's form; its options are `catalogName` and `write`.
#[test]
fn sql_catalogs_parse_from_every_spelling() {
    for pairs in [
        vec![
            ("krishiv.catalog.lake.type", "sql"),
            (
                "krishiv.catalog.lake.uri",
                "sqlite:////var/lib/k/catalog.db",
            ),
            ("krishiv.catalog.lake.option.catalogName", "warehouse"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        vec![
            ("krishiv.catalog.lake.type", "sqlite"),
            (
                "krishiv.catalog.lake.uri",
                "jdbc:sqlite:/var/lib/k/catalog.db",
            ),
        ],
        vec![
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "jdbc"),
            (
                "spark.sql.catalog.lake.uri",
                "jdbc:sqlite:/var/lib/k/catalog.db",
            ),
        ],
    ] {
        let d = parse(&pairs, DeclMode::Server).unwrap();
        assert_eq!(d.catalogs[0].kind, CatalogType::Sqlite, "{pairs:?}");
    }
    let mut refused: Vec<(Vec<(&str, &str)>, &str)> = Vec::new();
    for uri in [None, Some("https://example.com/catalog.db")] {
        let mut pairs = vec![("krishiv.catalog.lake.type", "sql")];
        if let Some(u) = uri {
            pairs.push(("krishiv.catalog.lake.uri", u));
        }
        refused.push((pairs, "krishiv.catalog.lake.uri"));
    }
    refused.push((
        vec![
            ("krishiv.catalog.lake.type", "sql"),
            ("krishiv.catalog.lake.uri", "sqlite:////x.db"),
            ("krishiv.catalog.lake.option.lock-enabled", "true"),
        ],
        "krishiv.catalog.lake.option.lock-enabled",
    ));
    // `write = true` lets statements change the catalog's views.
    let writable = [
        ("krishiv.catalog.lake.type", "sql"),
        ("krishiv.catalog.lake.uri", "sqlite:////x.db"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    let d = parse(&writable, DeclMode::Embedded).unwrap();
    assert_eq!(
        d.catalogs[0].options.get("write").map(String::as_str),
        Some("true")
    );
    for (pairs, key) in refused {
        let e = parse(&pairs, DeclMode::Embedded).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{pairs:?}: {e}"
        );
        assert!(e.to_string().contains(key), "{pairs:?}: {e}");
    }
}

/// Iceberg's file-system ("Hadoop") catalog (IF-2a PR 2, design `0.4-hms-glue.md` §6): `type = hadoop` and Spark's
/// `type = hadoop`, over a `warehouse`; it takes no `uri` and no option.
#[test]
fn hadoop_catalogs_parse_from_both_spellings() {
    for pairs in [
        vec![
            ("krishiv.catalog.lake.type", "hadoop"),
            ("krishiv.catalog.lake.warehouse", "/var/lib/k/wh"),
        ],
        vec![
            (
                "spark.sql.catalog.lake",
                "org.apache.iceberg.spark.SparkCatalog",
            ),
            ("spark.sql.catalog.lake.type", "hadoop"),
            ("spark.sql.catalog.lake.warehouse", "file:///var/lib/k/wh"),
        ],
    ] {
        let d = parse(&pairs, DeclMode::Server).unwrap();
        assert_eq!(d.catalogs[0].kind, CatalogType::Hadoop, "{pairs:?}");
        assert_eq!(d.catalogs[0].kind.name(), "hadoop");
        assert!(d.catalogs[0].warehouse.is_some());
        assert!(d.catalogs[0].declared_hosts().is_empty());
    }
    for (pairs, key) in [
        (
            vec![
                ("krishiv.catalog.lake.type", "hadoop"),
                ("krishiv.catalog.lake.warehouse", "/wh"),
                ("krishiv.catalog.lake.uri", "https://example.com/"),
            ],
            "krishiv.catalog.lake.uri",
        ),
        (
            vec![
                ("krishiv.catalog.lake.type", "hadoop"),
                ("krishiv.catalog.lake.warehouse", "/wh"),
                ("krishiv.catalog.lake.option.prefix", "p"),
            ],
            "krishiv.catalog.lake.option.prefix",
        ),
        (
            vec![("krishiv.catalog.lake.type", "hadoop")],
            "krishiv.catalog.lake.warehouse",
        ),
    ] {
        let e = parse(&pairs, DeclMode::Embedded).unwrap_err();
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{pairs:?}: {e}"
        );
        assert!(e.to_string().contains(key), "{pairs:?}: {e}");
    }
}

#[test]
fn option_write_is_a_unity_option_and_no_memory_option() {
    let unity = [
        ("krishiv.catalog.lake.type", "unity"),
        ("krishiv.catalog.lake.uri", "https://uc.example.com"),
        ("krishiv.catalog.lake.storage", "allowed-prefixes"),
        ("krishiv.catalog.lake.option.write", "true"),
    ];
    let d = parse(&unity, DeclMode::Embedded).unwrap();
    assert_eq!(d.catalogs[0].kind, CatalogType::Unity);
    let e = err(
        &[
            ("krishiv.catalog.lake.type", "memory"),
            ("krishiv.catalog.lake.option.write", "true"),
        ],
        DeclMode::Embedded,
    );
    assert!(e.contains("krishiv.catalog.lake.option.write"), "{e}");
}
