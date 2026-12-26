// SPDX-License-Identifier: Apache-2.0
//! How a request to the queue service is authorized: an account key, a shared access signature or a token.

use std::fmt;
use std::fmt::Write as _;

use arrow_cast::base64::{BASE64_STANDARD, Engine as _};
use aws_lc_rs::hmac;
use futures::future::BoxFuture;
use krishiv_common::secret::SecretString;
use url::Url;

use super::address::Container;
use crate::client::CredentialsProvider;

/// The version of the service's interface. Tokens need 2017-11-09 or later.
pub(crate) const VERSION: &str = "2020-10-02";

/// What authorizes the requests to a storage queue.
#[derive(Clone)]
#[non_exhaustive]
pub enum AzureCredentials {
    /// A key of the storage account, in base64 as Azure shows it.
    SharedKey(SecretString),
    /// A shared access signature: the query string, with or without its `?`.
    Sas(SecretString),
    /// An access token of Microsoft Entra ID for `https://storage.azure.com/`.
    Bearer(SecretString),
}

impl fmt::Debug for AzureCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AzureCredentials").finish_non_exhaustive()
    }
}

impl CredentialsProvider<AzureCredentials> for AzureCredentials {
    fn credentials(&self, _refused: bool) -> BoxFuture<'_, Result<AzureCredentials, String>> {
        Box::pin(std::future::ready(Ok(self.clone())))
    }
}

/// Reads a storage account's connection string. It must be of the account that holds `container`: a queue elsewhere
/// cannot have this container's events under its own account's name. No reason quotes the text.
pub(crate) fn from_connection_string(
    text: &str,
    container: &Container,
) -> Result<AzureCredentials, &'static str> {
    let mut key = None;
    let mut signature = None;
    let mut names_the_account = false;
    for part in text.split(';').map(str::trim).filter(|p| !p.is_empty()) {
        let (name, value) = part
            .split_once('=')
            .ok_or("it must be a list of name=value pairs with ';' between them")?;
        match name.trim().to_ascii_lowercase().as_str() {
            "usedevelopmentstorage" => {
                return Err("the storage emulator is set in the server's configuration, not here");
            }
            "accountname" => {
                if !value.eq_ignore_ascii_case(&container.account) {
                    return Err("it is of another storage account than the stream's path");
                }
                names_the_account = true;
            }
            "endpointsuffix" => {
                if !value.eq_ignore_ascii_case(container.suffix) {
                    return Err("it is of another Azure cloud than the stream's path");
                }
            }
            "queueendpoint" => {
                let host = Url::parse(value)
                    .ok()
                    .filter(|url| url.scheme() == "https")
                    .and_then(|url| url.host_str().map(str::to_owned));
                if host != Some(container.queue_host()) {
                    return Err(
                        "its queue endpoint is not the https one of the stream's storage account",
                    );
                }
                names_the_account = true;
            }
            "accountkey" => key = Some(value),
            "sharedaccesssignature" => signature = Some(value),
            // The protocol, which is always https, and the endpoints of the other services.
            _ => {}
        }
    }
    if !names_the_account {
        return Err("it names no storage account");
    }
    match (key, signature) {
        (Some(key), None) if BASE64_STANDARD.decode(key).is_ok_and(|k| !k.is_empty()) => {
            Ok(AzureCredentials::SharedKey(SecretString::new(key)))
        }
        (Some(_), None) => Err("its account key is not valid"),
        (None, Some(signature)) if !signature.is_empty() => {
            Ok(AzureCredentials::Sas(SecretString::new(signature)))
        }
        (Some(_), Some(_)) => Err("it has both an account key and a shared access signature"),
        _ => Err("it has neither an account key nor a shared access signature"),
    }
}

/// Authorizes a request that has no body and no `x-ms-*` headers but the date and the version. Gives the value of the
/// `Authorization` header; a shared access signature goes into the URL instead. An error is for the log.
pub(crate) fn authorize(
    credentials: &AzureCredentials,
    method: &str,
    url: &mut Url,
    account: &str,
    date: &str,
) -> Result<Option<String>, &'static str> {
    match credentials {
        AzureCredentials::SharedKey(key) => {
            let key = BASE64_STANDARD
                .decode(key.expose_secret())
                .map_err(|_| "the account key is not base64")?;
            let key = hmac::Key::new(hmac::HMAC_SHA256, &key);
            let tag = hmac::sign(&key, string_to_sign(method, url, account, date).as_bytes());
            let signature = BASE64_STANDARD.encode(tag.as_ref());
            Ok(Some(format!("SharedKey {account}:{signature}")))
        }
        AzureCredentials::Sas(signature) => {
            let signature = signature.expose_secret().trim_start_matches('?');
            let query = match url.query() {
                Some(query) if !query.is_empty() => format!("{query}&{signature}"),
                _ => signature.to_owned(),
            };
            url.set_query(Some(&query));
            Ok(None)
        }
        AzureCredentials::Bearer(token) => Ok(Some(format!("Bearer {}", token.expose_secret()))),
    }
}

/// The method, eleven standard headers that are all empty here, the `x-ms-*` headers and the resource.
fn string_to_sign(method: &str, url: &Url, account: &str, date: &str) -> String {
    let mut text = format!(
        "{method}{}x-ms-date:{date}\nx-ms-version:{VERSION}\n/{account}{}",
        "\n".repeat(12),
        url.path()
    );
    let mut parameters: Vec<(String, String)> = url
        .query_pairs()
        .map(|(name, value)| (name.to_lowercase(), value.into_owned()))
        .collect();
    parameters.sort();
    for (name, value) in parameters {
        // Writing to a string cannot fail.
        let _ = write!(text, "\n{name}:{value}");
    }
    text
}

#[cfg(test)]
mod tests {
    //! Rules, read 2026-12-25:
    //! <https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-shared-key>. The expected signatures
    //! were computed from those rules with Python's `hmac`, not with this code.
    use super::*;

    const DATE: &str = "Fri, 25 Dec 2026 10:00:00 GMT";
    /// "a test key, not a real one" in base64.
    const KEY: &str = "YSB0ZXN0IGtleSwgbm90IGEgcmVhbCBvbmU=";

    fn container() -> Container {
        Container::of("abfss://in@acct.dfs.core.windows.net/a").unwrap()
    }

    fn header(method: &str, url: &str) -> String {
        let key = AzureCredentials::SharedKey(SecretString::new(KEY));
        let mut url = Url::parse(url).unwrap();
        authorize(&key, method, &mut url, "acct", DATE)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn an_account_key_signs_the_request() {
        assert_eq!(
            header(
                "GET",
                "https://acct.queue.core.windows.net/events/messages?visibilitytimeout=300&numofmessages=32"
            ),
            "SharedKey acct:GbG2SfKAjmlMbor7sh1LixHup004fXkwsruXT57PbF0="
        );
        // An emulator has the account in the path too, and then it is there twice.
        assert_eq!(
            header(
                "DELETE",
                "http://127.0.0.1:10001/acct/events/messages/id-1?popreceipt=AgAA%2B%2F+b%3D%3D"
            ),
            "SharedKey acct:rAucYm1fcAY1O/Y1y2Ugf+UfnsjVQFYZUdjHfs+mMOc="
        );
    }

    #[test]
    fn a_signature_goes_into_the_url_and_a_token_into_the_header() {
        let mut url = Url::parse("https://h/q/messages?numofmessages=1").unwrap();
        let sas = AzureCredentials::Sas(SecretString::new("?sv=2020-10-02&sig=a%2Bb%3D"));
        assert_eq!(authorize(&sas, "GET", &mut url, "acct", DATE), Ok(None));
        assert_eq!(
            url.as_str(),
            "https://h/q/messages?numofmessages=1&sv=2020-10-02&sig=a%2Bb%3D"
        );
        let token = AzureCredentials::Bearer(SecretString::new("token-1"));
        assert_eq!(
            authorize(&token, "GET", &mut url, "acct", DATE),
            Ok(Some("Bearer token-1".to_owned()))
        );
        assert_eq!(format!("{sas:?}"), "AzureCredentials { .. }");
    }

    #[test]
    fn a_connection_string_gives_its_key_or_signature() {
        let read = |text: &str| from_connection_string(text, &container());
        let key = read(&format!(
            "DefaultEndpointsProtocol=https;AccountName=acct;AccountKey={KEY};EndpointSuffix=core.windows.net"
        ));
        assert!(matches!(key, Ok(AzureCredentials::SharedKey(k)) if k.expose_secret() == KEY));
        let sas = read(
            "BlobEndpoint=https://acct.blob.core.windows.net/;\
             QueueEndpoint=https://acct.queue.core.windows.net/;SharedAccessSignature=sv=1&sig=x%3D",
        );
        assert!(
            matches!(sas, Ok(AzureCredentials::Sas(s)) if s.expose_secret() == "sv=1&sig=x%3D")
        );
    }

    #[test]
    fn a_connection_string_of_something_else_is_refused_without_its_text() {
        let account = "AccountName=acct;";
        for text in [
            String::new(),
            "hunter2".to_owned(),
            format!("AccountKey={KEY}"),
            format!("AccountName=other;AccountKey={KEY}"),
            format!("{account}AccountKey={KEY};EndpointSuffix=core.chinacloudapi.cn"),
            format!("{account}AccountKey={KEY};QueueEndpoint=https://evil.example/"),
            format!("{account}AccountKey={KEY};QueueEndpoint=http://acct.queue.core.windows.net/"),
            format!("{account}AccountKey={KEY};SharedAccessSignature=sig=hunter2"),
            format!("{account}AccountKey=hunter2!"),
            account.to_owned(),
            "UseDevelopmentStorage=true".to_owned(),
        ] {
            let reason = from_connection_string(&text, &container()).unwrap_err();
            assert!(
                !reason.contains("hunter2") && !reason.contains(KEY),
                "{text}"
            );
        }
    }
}
