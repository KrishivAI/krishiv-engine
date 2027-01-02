// SPDX-License-Identifier: Apache-2.0
//! Tests for secret strings and URLs: redaction in `Debug`/`Display`, constant-time equality and sensitive-key detection.

use super::{
    OptionValue, SecretString, SecretUrl, SecretValue, UrlPart, ct_eq, is_sensitive_key,
    path_has_credential, zero,
};

const CANARY: &str = "Canary-7f3a9c";

fn shown(v: &OptionValue) -> String {
    format!("{v} {v:?} {v:#?}")
}

#[test]
fn sensitive_keys() {
    for key in [
        "password",
        "PASSWORD",
        "ssl.keystore.password",
        "fs.s3a.access.key",
        "fs.s3a.secret.key",
        "fs.s3a.session.token",
        "fs.azure.account.key.acct.dfs.core.windows.net",
        "fs.gs.auth.service.account.private.key",
        "sasl.jaas.config",
        "apiKey",
        "api_key",
        "accessKeyId",
        "awsSecretAccessKey",
        "pwd",
        "sas",
        "azure.sas",
        "credentials",
        "ssl.keystore.key",
        "Authorization",
        "cloudFiles.connectionString",
        "connection_string",
    ] {
        assert!(is_sensitive_key(key), "{key}");
    }
    for key in [
        "url",
        "dbtable",
        "user",
        "header",
        "inferSchema",
        "sasl.mechanism",
        "path",
        "keyspace",
        "primaryKey",
        "passthrough",
    ] {
        assert!(!is_sensitive_key(key), "{key}");
    }
}

#[test]
fn sensitive_keys_are_inline_secrets() {
    let v = OptionValue::from_user("Password", CANARY);
    assert_eq!(
        v,
        OptionValue::Secret(SecretValue::Inline(SecretString::new(CANARY)))
    );
    assert_eq!(
        shown(&v),
        "*********(redacted) Secret(Inline(*********(redacted))) Secret(\n    Inline(\n        *********(redacted),\n    ),\n)"
    );
}

#[test]
fn plain_values_stay_plain() {
    let v = OptionValue::from_user("header", "true");
    assert_eq!(v.as_plain(), Some("true"));
    assert_eq!(v.to_string(), "true");
    let url = OptionValue::from_user("url", "jdbc:postgresql://h:5432/db?ssl=true");
    assert_eq!(url.as_plain(), Some("jdbc:postgresql://h:5432/db?ssl=true"));
}

/// URL credentials, as `(input, printed)`.
const URLS: &[(&str, &str)] = &[
    (
        "jdbc:postgresql://user:Canary-7f3a9c@h/db?password=Canary-7f3a9c&ssl=true",
        "jdbc:postgresql://user:*********(redacted)@h/db?password=*********(redacted)&ssl=true",
    ),
    (
        "https://acct.blob.core.windows.net/c/f?sv=2022-11-02&se=2026-01-01&sp=r&sig=Canary-7f3a9c",
        "https://acct.blob.core.windows.net/c/f?sv=2022-11-02&se=2026-01-01&sp=r&sig=*********(redacted)",
    ),
    (
        "https://b.s3.amazonaws.com/k?X-Amz-Credential=Canary-7f3a9c&X-Amz-Signature=Canary-7f3a9c&X-Amz-Security-Token=Canary-7f3a9c&X-Amz-Expires=60",
        "https://b.s3.amazonaws.com/k?X-Amz-Credential=*********(redacted)&X-Amz-Signature=*********(redacted)&X-Amz-Security-Token=*********(redacted)&X-Amz-Expires=60",
    ),
    (
        "https://storage.googleapis.com/b/o?X-Goog-Credential=Canary-7f3a9c&X-Goog-Signature=Canary-7f3a9c",
        "https://storage.googleapis.com/b/o?X-Goog-Credential=*********(redacted)&X-Goog-Signature=*********(redacted)",
    ),
    (
        "jdbc:sqlserver://h:1433;databaseName=d;user=u;password=Canary-7f3a9c",
        "jdbc:sqlserver://h:1433;databaseName=d;user=u;password=*********(redacted)",
    ),
    (
        "jdbc:oracle:thin:scott/Canary-7f3a9c@//h:1521/svc",
        "jdbc:oracle:thin:scott/*********(redacted)@//h:1521/svc",
    ),
    (
        "https://u:Canary-7f3a9c@h/p#access_token=Canary-7f3a9c&state=1",
        "https://u:*********(redacted)@h/p#access_token=*********(redacted)&state=1",
    ),
    (
        "https://h/p?%74oken=Canary-7f3a9c&pwd=Canary-7f3a9c",
        "https://h/p?%74oken=*********(redacted)&pwd=*********(redacted)",
    ),
    (
        "mongodb://u:p@ss:Canary-7f3a9c@h1,h2/db",
        "mongodb://u:*********(redacted)@h1,h2/db",
    ),
    // An `@` inside a `;` parameter is not a userinfo end.
    (
        "jdbc:sqlserver://h:1433;user=u;password=p@ssCanary-7f3a9c",
        "jdbc:sqlserver://h:1433;user=u;password=*********(redacted)",
    ),
    (
        "jdbc:derby:db;user=u@corp;password=p@s:sCanary-7f3a9c",
        "jdbc:derby:db;user=u@corp;password=*********(redacted)",
    ),
    (
        "jdbc:sqlserver://h;accessToken=Canary-7f3a9c;encrypt=true",
        "jdbc:sqlserver://h;accessToken=*********(redacted);encrypt=true",
    ),
    // SQL Server quotes `;` and `}` in values with braces (`}}` is `}`).
    (
        "jdbc:sqlserver://h;password={p;w}}Canary-7f3a9c=;x};user=u",
        "jdbc:sqlserver://h;password=*********(redacted);user=u",
    ),
    (
        "jdbc:sqlserver://h;password={unterminated;Canary-7f3a9c",
        "jdbc:sqlserver://h;password=*********(redacted)",
    ),
    // A base64 key holds `/` and `:`; the last `@` before parameters ends
    // the userinfo.
    (
        "s3a://AKIA:ab/c:d@Canary-7f3a9c@bucket/k?versionId=1",
        "s3a://AKIA:*********(redacted)@bucket/k?versionId=1",
    ),
    (
        "jdbc:oracle:thin:scott/ti:g@rCanary-7f3a9c@//h:1521/svc;x=1",
        "jdbc:oracle:thin:scott/*********(redacted)@//h:1521/svc;x=1",
    ),
    // pgjdbc ends a value at `&` only and knows no quotes.
    (
        "jdbc:postgresql://h/db?user=u&password=pa;ss#Canary-7f3a9c?x&ssl=true",
        "jdbc:postgresql://h/db?user=u&password=*********(redacted)&ssl=true",
    ),
    (
        "jdbc:postgresql://h/db?password={a}Canary-7f3a9c&ssl=true",
        "jdbc:postgresql://h/db?password=*********(redacted)&ssl=true",
    ),
    (
        "jdbc:postgresql:db?user={u&password=Canary-7f3a9c",
        "jdbc:postgresql:db?user={u&password=*********(redacted)",
    ),
    (
        "jdbc:mysql://u:a#Canary-7f3a9c@h/db?password=a#Canary-7f3a9c",
        "jdbc:mysql://u:*********(redacted)@h/db?password=*********(redacted)",
    ),
    (
        "postgresql://u:a#Canary-7f3a9c@h/db",
        "postgresql://u:*********(redacted)@h/db",
    ),
    (
        "jdbc:oracle:thin:scott/ti#Canary-7f3a9c@//h:1521/svc",
        "jdbc:oracle:thin:scott/*********(redacted)@//h:1521/svc",
    ),
    (
        "https://h/p?token=a;Canary-7f3a9c#top",
        "https://h/p?token=*********(redacted)#top",
    ),
    // SQL Server ends a value at `;` only, and takes blanks before the brace.
    (
        "jdbc:sqlserver://h;password=a&b#c?Canary-7f3a9c;user=u",
        "jdbc:sqlserver://h;password=*********(redacted);user=u",
    ),
    (
        "jdbc:sqlserver:;serverName=h;password= {a;b}Canary-7f3a9c;user=u",
        "jdbc:sqlserver:;serverName=h;password=*********(redacted);user=u",
    ),
    (
        "jdbc:sqlserver://h;user={u;password=Canary-7f3a9c",
        "jdbc:sqlserver://h;user={u;password=*********(redacted)",
    ),
];

#[test]
fn url_credentials_are_lifted_out() {
    for &(input, printed) in URLS {
        let v = OptionValue::from_user("url", input);
        assert_eq!(v.to_string(), printed);
        // Messages name the expected text only, never the value.
        assert!(!shown(&v).contains(CANARY), "{printed}");
        let OptionValue::Url(url) = &v else {
            panic!("{printed}: not a URL");
        };
        assert_eq!(url.expose_secret().expose_secret(), input);
        assert!(url.parts().iter().any(|p| matches!(p, UrlPart::Secret(_))));
    }
}

#[test]
fn non_urls_have_no_url_parts() {
    for s in [
        "/data/x?password=y",
        "a://",
        "1http://u:p@h",
        "jdbc:h2:mem:",
    ] {
        assert!(SecretUrl::parse(s).is_none(), "{s}");
    }
}

#[test]
fn references_print_their_name() {
    let v = OptionValue::reference("prod", "pg'pw");
    assert_eq!(v.to_string(), r"secret('prod', 'pg\'pw')");
    assert_ne!(v, OptionValue::reference("prod", "other"));
}

#[test]
fn equality_and_fingerprints() {
    let (a, b) = (SecretString::new(CANARY), SecretString::new(CANARY));
    let c = SecretString::new("Canary-7f3a9d");
    assert_eq!(a, b);
    assert_ne!(a, c);
    assert_ne!(a, SecretString::new("short"));
    assert_eq!(a.fingerprint(), b.fingerprint());
    assert_ne!(a.fingerprint(), c.fingerprint());
    assert!(ct_eq(b"", b""));
    assert!(!ct_eq(b"a", b"b"));
}

#[test]
fn zeroing_covers_the_whole_allocation() {
    let mut bytes = Vec::with_capacity(64);
    bytes.extend_from_slice(CANARY.as_bytes());
    let capacity = bytes.capacity();
    zero(&mut bytes);
    assert_eq!(bytes.len(), capacity);
    assert!(bytes.iter().all(|&b| b == 0));
}

#[test]
fn wiping_leaves_plaintext_empty() {
    let mut text = format!("password={CANARY}");
    super::wipe(&mut text);
    assert!(text.is_empty());
    let mut bytes = CANARY.as_bytes().to_vec();
    super::wipe_bytes(&mut bytes);
    assert!(bytes.is_empty());
}

#[test]
fn object_store_paths_are_not_credentials() {
    for url in [
        "hf://datasets/cornell-movie-review-data/rotten_tomatoes/validation.parquet",
        "hf://datasets/acme/tiny@v2/data/t.parquet",
        "https://huggingface.co/datasets/a/b/resolve/main/c.parquet",
        "s3a://bucket/key/part-00000.parquet",
        "abfss://exports@lakeacct.dfs.core.windows.net/public/a.parquet",
        "ABFS://exports@lakeacct.dfs.core.windows.net/x",
        "wasbs://cont@acct.blob.core.windows.net/k",
    ] {
        assert!(
            OptionValue::from_user("path", url).as_plain().is_some(),
            "{url} was classified as a credential"
        );
    }
    // Only the `hf://datasets/...` shape is exempt: userinfo in any other `hf://` URL is a credential.
    for url in [
        "hf://user:SECRET@datasets/acme/tiny/t.parquet",
        "hf://SECRETTOKEN@datasets/acme/tiny/t.parquet",
        "HF://user:SECRET@host/x",
        // Azure: a `:` in the userinfo, or an `@` past the authority, keeps the redaction.
        "abfss://user:SECRET@acct.dfs.core.windows.net/x",
        "abfss://acct.dfs.core.windows.net/a/SECRET@b",
        "wasbs://cont@acct.blob.core.windows.net/a/SECRET@b",
    ] {
        assert!(
            OptionValue::from_user("path", url).as_plain().is_none(),
            "{url} was not redacted"
        );
    }
}

#[test]
fn secret_path_forms() {
    for path in [
        "s3://b/in/part-?.parquet",
        "s3://b/sig=1/part-?.parquet",
        "s3://b/in/a@b/c:d@e.parquet",
        "http://host:9000/a@b",
        "abfss://exports@acct.dfs.core.windows.net/a.parquet",
        "wasbs://cont@acct.blob.core.windows.net/k?x=1",
        "file:///a/x:y@z",
        "https://[2001:db8::1]/data/file@v1",
        "https://[2001:db8::1]:8443/data/file@v1",
        "s3://b/in/x?versionId=abc&sv=1",
        "/data/in",
        "",
    ] {
        assert!(!path_has_credential(path), "{path}");
    }
    for path in [
        "s3://user:pw@bucket/x",
        "s3://user%3Apw@bucket/x",
        "s3://user:p/w@bucket/x",
        "s3://user:pw/part@bucket/data",
        "https://user:pw@[2001:db8::1]/x",
        "https://host/k?access_token=hunter2",
        "https://host/k?a=1&Client_Secret=x",
        "https://host/k#refresh%5Ftoken=x",
        "jdbc:sqlserver://h;password=x",
        "https://maps.example.com/k?key=abc",
        "https://acct.blob.core.windows.net/c/k?sv=1&sig=abc",
        "https://b.s3.amazonaws.com/k?AWSAccessKeyId=a&Signature=abc",
        "https://b.s3.amazonaws.com/k?X-Amz-Signature=abc",
        "https://b.s3.amazonaws.com/k?x%2Damz-signature=abc",
        "https://storage.googleapis.com/b/k?X-GOOG-SIGNATURE=abc",
    ] {
        assert!(path_has_credential(path), "{path}");
    }
}

#[test]
fn the_credentials_of_an_inline_secret_url_are_secret_texts() {
    let value = OptionValue::from_user("credentials", "https://user:p%40w@db/x");
    assert!(matches!(value, OptionValue::Secret(_)));
    let texts = value.secret_texts();
    let texts: Vec<&str> = texts.iter().map(SecretString::expose_secret).collect();
    for want in ["https://user:p%40w@db/x", "p%40w", "p@w"] {
        assert!(texts.contains(&want), "{want}");
    }
}
