// SPDX-License-Identifier: Apache-2.0
//! Where an Azure storage queue is: the storage account comes from the stream's input path, never from the queue's name.

use std::time::Duration;

use url::Url;

/// The storage clouds. An account outside them needs an endpoint in the server's configuration, and has none here.
const SUFFIXES: [&str; 3] = [
    "core.windows.net",
    "core.chinacloudapi.cn",
    "core.usgovcloudapi.net",
];

/// How to reach the queue service. It comes from the server's configuration, never from the options of a stream.
#[derive(Debug, Clone)]
pub struct AzureSettings {
    /// The queue service in place of the account's own, for example an emulator. Its path is `/` or `/<account>`.
    pub endpoint: Option<String>,
    /// Allows an `http://` endpoint, for tests.
    pub allow_http: bool,
    /// The limit for one request.
    pub request_timeout: Duration,
    /// How often a call is tried, the first time included.
    pub attempts: u32,
}

impl Default for AzureSettings {
    fn default() -> Self {
        Self {
            endpoint: None,
            allow_http: false,
            request_timeout: Duration::from_secs(30),
            attempts: 5,
        }
    }
}

/// The container a stream reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Container {
    /// Between `://` and the next `/`, as the path spells it.
    pub(crate) authority: String,
    pub(crate) account: String,
    pub(crate) name: String,
    pub(crate) suffix: &'static str,
}

impl Container {
    /// The container of `abfss://<container>@<account>.dfs.core.windows.net/...` and its relatives.
    pub(crate) fn of(path: &str) -> Result<Self, &'static str> {
        const FORM: &str = "the stream's path must be \
            abfss://<container>@<account>.dfs.core.windows.net/... (or wasbs, and the hosts of the other Azure clouds)";
        let (scheme, rest) = path.split_once("://").ok_or(FORM)?;
        if !["abfs", "abfss", "wasb", "wasbs"]
            .iter()
            .any(|s| scheme.eq_ignore_ascii_case(s))
        {
            return Err(FORM);
        }
        let authority = rest.split('/').next().unwrap_or_default();
        let (name, host) = authority.split_once('@').ok_or(FORM)?;
        let host = host.to_ascii_lowercase();
        let (account, service) = host.split_once('.').ok_or(FORM)?;
        let suffix = service
            .strip_prefix("dfs.")
            .or_else(|| service.strip_prefix("blob."))
            .and_then(|found| SUFFIXES.into_iter().find(|s| *s == found))
            .ok_or(FORM)?;
        let account_is_valid = (3..=24).contains(&account.len())
            && account
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        // A `:` would be a password; no container has one in its name.
        if name.is_empty() || name.contains(':') || !account_is_valid {
            return Err(FORM);
        }
        Ok(Self {
            authority: authority.to_owned(),
            account: account.to_owned(),
            name: name.to_owned(),
            suffix,
        })
    }

    /// The host of the account's queues.
    pub(crate) fn queue_host(&self) -> String {
        format!("{}.queue.{}", self.account, self.suffix)
    }

    /// Whether `host` serves the files of this account.
    pub(crate) fn is_served_by(&self, host: &str) -> bool {
        let host = host.to_ascii_lowercase();
        ["blob", "dfs"]
            .iter()
            .any(|service| host == format!("{}.{service}.{}", self.account, self.suffix))
    }
}

/// The URL of the queue's messages.
pub(crate) fn messages_url(
    container: &Container,
    queue: &str,
    settings: &AzureSettings,
) -> Result<Url, &'static str> {
    let mut url = match &settings.endpoint {
        Some(text) => endpoint(text, &container.account, settings.allow_http)?,
        None => Url::parse(&format!("https://{}/", container.queue_host()))
            .map_err(|_| "the storage account has no valid host")?,
    };
    url.path_segments_mut()
        .map_err(|()| "the configured endpoint is not a URL with a host")?
        .pop_if_empty()
        .extend([queue, "messages"]);
    Ok(url)
}

fn endpoint(text: &str, account: &str, allow_http: bool) -> Result<Url, &'static str> {
    let url = Url::parse(text).map_err(|_| "the configured endpoint is not a URL")?;
    if url.scheme() != "https" && !(allow_http && url.scheme() == "http") {
        return Err("the configured endpoint must use https");
    }
    let path = url.path().trim_matches('/');
    let plain = url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none();
    if !plain || !(path.is_empty() || path == account) {
        return Err("the configured endpoint may have a host, a port and the account as its path");
    }
    Ok(url)
}

/// Checks a queue's name by the service's rule, so that a name can never change the rest of the URL.
pub(crate) fn check_queue_name(name: &str) -> Result<(), &'static str> {
    let characters = name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if (3..=63).contains(&name.len())
        && characters
        && !name.starts_with('-')
        && !name.ends_with('-')
        && !name.contains("--")
    {
        Ok(())
    } else {
        Err(
            "a queue's name has 3 to 63 lower-case letters, digits and single hyphens, and starts and ends with \
             a letter or a digit",
        )
    }
}

#[cfg(test)]
mod tests {
    //! Addresses as in <https://learn.microsoft.com/en-us/rest/api/storageservices/get-messages>, read 2026-12-25.
    use super::*;

    #[test]
    fn the_account_comes_from_the_path() {
        for (path, account, suffix) in [
            (
                "abfss://in@acct.dfs.core.windows.net/a",
                "acct",
                SUFFIXES[0],
            ),
            (
                "WASBS://in@Acct.blob.core.chinacloudapi.cn",
                "acct",
                SUFFIXES[1],
            ),
            (
                "abfs://in@acct1.dfs.core.usgovcloudapi.net/",
                "acct1",
                SUFFIXES[2],
            ),
        ] {
            let found = Container::of(path).unwrap();
            assert_eq!((found.account.as_str(), found.suffix), (account, suffix));
            assert_eq!(found.name, "in");
        }
        let spelled = Container::of("abfss://in@Acct.dfs.core.windows.net/a").unwrap();
        assert_eq!(spelled.authority, "in@Acct.dfs.core.windows.net");
        assert!(spelled.is_served_by("ACCT.blob.core.windows.net"));
        assert!(!spelled.is_served_by("acct.blob.core.windows.net.evil.example"));
    }

    #[test]
    fn other_paths_are_refused() {
        for path in [
            "/data/in",
            "s3://in/a",
            "abfss://in/a",
            "abfss://@acct.dfs.core.windows.net/a",
            "abfss://in@acct.dfs.evil.example/a",
            "abfss://in@acct.z01.dfs.storage.azure.net/a",
            "abfss://in@acct.queue.core.windows.net/a",
            "abfss://in@acct.dfs.core.windows.net:444/a",
            "abfss://in@ac-ct.dfs.core.windows.net/a",
            "abfss://in@x@acct.dfs.core.windows.net/a",
            "abfss://in:x@acct.dfs.core.windows.net/a",
        ] {
            assert!(Container::of(path).is_err(), "{path}");
        }
    }

    #[test]
    fn the_queue_is_in_the_account_unless_the_server_says_otherwise() {
        let container = Container::of("abfss://in@acct.dfs.core.windows.net/a").unwrap();
        let url = |endpoint: Option<&str>, allow_http| {
            let settings = AzureSettings {
                endpoint: endpoint.map(str::to_owned),
                allow_http,
                ..AzureSettings::default()
            };
            messages_url(&container, "events", &settings).map(String::from)
        };
        assert_eq!(
            url(None, false).unwrap(),
            "https://acct.queue.core.windows.net/events/messages"
        );
        for endpoint in [
            "http://127.0.0.1:10001/acct",
            "http://127.0.0.1:10001/acct/",
        ] {
            assert_eq!(
                url(Some(endpoint), true).unwrap(),
                "http://127.0.0.1:10001/acct/events/messages"
            );
            assert!(url(Some(endpoint), false).is_err());
        }
        for endpoint in [
            "https://h/other",
            "https://u:p@h/",
            "https://h/?a=b",
            "acct",
        ] {
            assert!(url(Some(endpoint), true).is_err(), "{endpoint}");
        }
    }

    #[test]
    fn queue_names_follow_the_rule_of_the_service() {
        for name in ["abc", "file-events-1", &"a".repeat(63)] {
            assert_eq!(check_queue_name(name), Ok(()), "{name}");
        }
        for name in [
            "",
            "ab",
            "Abc",
            "a_b",
            "-abc",
            "abc-",
            "a--b",
            "a/b",
            "a?b",
            "../x",
            &"a".repeat(64),
        ] {
            assert!(check_queue_name(name).is_err(), "{name}");
        }
    }
}
