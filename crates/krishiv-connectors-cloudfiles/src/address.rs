// SPDX-License-Identifier: Apache-2.0
//! Where the requests for a queue go: `cloudFiles.queueUrl` checked against the server's settings.

use std::time::Duration;

use krishiv_stream::sources::notifications::QueueUrl;
use url::Url;

/// How the server reaches SQS. It comes from the server's configuration, never from the options of a stream: a user who
/// could choose the endpoint could have signed requests sent to a host of their own.
#[derive(Debug, Clone)]
pub struct SqsSettings {
    /// The endpoint to send every request to, for a VPC endpoint or a service compatible with SQS. The host of the queue's
    /// URL when None.
    pub endpoint: Option<String>,
    /// The region to sign for when the queue's URL does not name one, as one on `endpoint` does not.
    pub region: Option<String>,
    /// Whether `endpoint` may be `http`.
    pub allow_http: bool,
    /// The time for one request and its answer.
    pub request_timeout: Duration,
    /// How often a call is sent before its failure counts.
    pub attempts: u32,
}

impl Default for SqsSettings {
    fn default() -> Self {
        Self {
            endpoint: None,
            region: None,
            allow_http: false,
            request_timeout: Duration::from_secs(30),
            attempts: 5,
        }
    }
}

/// A queue whose URL was checked.
#[derive(Clone)]
pub(crate) struct Address {
    /// Where requests are sent.
    pub(crate) endpoint: Url,
    /// The region they are signed for.
    pub(crate) region: String,
    /// The account and the name of the queue.
    path: String,
}

impl Address {
    /// Checks `queue`. An error says what is wrong without a word of the URL.
    pub(crate) fn new(queue: &QueueUrl, settings: &SqsSettings) -> Result<Self, &'static str> {
        let endpoint = settings
            .endpoint
            .as_deref()
            .map(|e| endpoint(e, settings.allow_http))
            .transpose()?;
        let queue = Url::parse(queue.expose()).map_err(|_| "it is not a URL")?;
        if !queue.username().is_empty()
            || queue.password().is_some()
            || queue.query().is_some()
            || queue.fragment().is_some()
        {
            return Err("it has more than a host and the queue's path");
        }
        let segments: Vec<_> = queue.path().split('/').skip(1).collect();
        if segments.len() != 2 || segments.iter().any(|s| s.is_empty() || s.contains('%')) {
            return Err("its path must be the account and the name of the queue");
        }
        let path = queue.path().to_owned();
        if let Some(region) = aws_region(&queue) {
            let mut own = queue.clone();
            own.set_path("/");
            return Ok(Self {
                region: region.to_owned(),
                endpoint: endpoint.unwrap_or(own),
                path,
            });
        }
        let endpoint = endpoint
            .filter(|e| e.origin() == queue.origin())
            .ok_or("its host is neither one of Amazon SQS nor the server's configured endpoint")?;
        let region = settings
            .region
            .clone()
            .ok_or("it names no region, and the server has none configured")?;
        Ok(Self {
            endpoint,
            region,
            path,
        })
    }

    /// The queue by its own name, whatever the endpoint, and by the address of its requests, whatever the region.
    pub(crate) fn names(&self) -> Vec<String> {
        vec![
            format!("sqs {} {}", self.region, self.path),
            format!("sqs at {} {}", self.endpoint, self.path),
        ]
    }

    /// The `Host` header.
    pub(crate) fn host(&self) -> String {
        let name = self.endpoint.host_str().unwrap_or_default();
        self.endpoint
            .port()
            .map_or_else(|| name.to_owned(), |port| format!("{name}:{port}"))
    }
}

/// The region of `https://sqs.<region>.amazonaws.com/`, or None for any other host.
fn aws_region(url: &Url) -> Option<&str> {
    if url.scheme() != "https" || url.port().is_some() {
        return None;
    }
    let rest = url.host_str()?.strip_prefix("sqs.")?;
    let region = rest
        .strip_suffix(".amazonaws.com")
        .or_else(|| rest.strip_suffix(".amazonaws.com.cn"))?;
    let named = !region.is_empty()
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    let in_china = region.starts_with("cn-");
    (named && in_china == rest.ends_with(".cn")).then_some(region)
}

fn endpoint(text: &str, allow_http: bool) -> Result<Url, &'static str> {
    let url = Url::parse(text).map_err(|_| "the server's SQS endpoint is not a URL")?;
    if url.scheme() != "https" && !(allow_http && url.scheme() == "http") {
        return Err("the server's SQS endpoint is not https");
    }
    let bare = url.path() == "/"
        && url.query().is_none()
        && url.fragment().is_none()
        && url.username().is_empty()
        && url.password().is_none();
    if !bare || url.host_str().is_none() {
        return Err("the server's SQS endpoint has more than a host and a port");
    }
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Where requests go, and the region.
    fn address(queue: &str, settings: &SqsSettings) -> Result<(String, String), &'static str> {
        let a = Address::new(&QueueUrl::new(queue.to_owned()), settings)?;
        Ok((a.endpoint.to_string(), a.region))
    }

    fn on(endpoint: &str) -> SqsSettings {
        SqsSettings {
            endpoint: Some(endpoint.to_owned()),
            region: Some("local".to_owned()),
            allow_http: true,
            ..SqsSettings::default()
        }
    }

    /// <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-queue-message-identifiers.html>
    #[test]
    fn a_queue_on_aws_names_its_host_and_region() {
        for (queue, endpoint, region) in [
            (
                "https://sqs.us-east-2.amazonaws.com/123456789012/MyQueue",
                "https://sqs.us-east-2.amazonaws.com/",
                "us-east-2",
            ),
            (
                "https://sqs.cn-north-1.amazonaws.com.cn/123456789012/q",
                "https://sqs.cn-north-1.amazonaws.com.cn/",
                "cn-north-1",
            ),
        ] {
            assert_eq!(
                address(queue, &SqsSettings::default()),
                Ok((endpoint.to_owned(), region.to_owned()))
            );
        }
    }

    /// The security review of the design, points 5 and 8.
    #[test]
    fn a_url_that_leads_elsewhere_is_refused() {
        for queue in [
            "http://sqs.us-east-2.amazonaws.com/1/q",
            "https://sqs.us-east-2.amazonaws.com:8443/1/q",
            "https://sqs.us-east-2.amazonaws.com.evil.example/1/q",
            "https://sqs.evil.example/x.amazonaws.com/q",
            "https://sqs.a.b.amazonaws.com/1/q",
            "https://sqs..amazonaws.com/1/q",
            "https://s3.us-east-2.amazonaws.com/1/q",
            "https://sqs.us-east-2.amazonaws.com.cn/1/q",
            "https://sqs.cn-north-1.amazonaws.com/1/q",
            "https://user:pw@sqs.us-east-2.amazonaws.com/1/q",
            "https://sqs.us-east-2.amazonaws.com/1/q?Action=DeleteQueue",
            "https://sqs.us-east-2.amazonaws.com/1/q#x",
            "https://sqs.us-east-2.amazonaws.com/q",
            "https://sqs.us-east-2.amazonaws.com//q",
            "https://sqs.us-east-2.amazonaws.com/1/q/more",
            "https://sqs.us-east-2.amazonaws.com/1/%71",
            "https://169.254.169.254/1/q",
            "arn:aws:sqs:us-east-2:1:q",
            "MyQueue",
        ] {
            assert!(address(queue, &SqsSettings::default()).is_err(), "{queue}");
        }
    }

    #[test]
    fn the_configured_endpoint_gets_the_requests() {
        let vpc = on("https://vpce-1.sqs.example/");
        assert_eq!(
            address("https://sqs.eu-west-1.amazonaws.com/1/q", &vpc),
            Ok((
                "https://vpce-1.sqs.example/".to_owned(),
                "eu-west-1".to_owned()
            ))
        );
        let local = on("http://localhost:9324");
        assert_eq!(
            address("http://localhost:9324/000000000000/q", &local),
            Ok(("http://localhost:9324/".to_owned(), "local".to_owned()))
        );
        for other in [
            "http://localhost:9325/0/q",
            "https://localhost:9324/0/q",
            "http://other:9324/0/q",
        ] {
            assert!(address(other, &local).is_err(), "{other}");
        }
    }

    #[test]
    fn an_endpoint_that_would_be_misread_is_refused() {
        let queue = "https://sqs.eu-west-1.amazonaws.com/1/q";
        for endpoint in [
            "sqs",
            "ftp://h",
            "https://u:p@h",
            "https://h/p",
            "https://h/?q",
        ] {
            assert!(address(queue, &on(endpoint)).is_err(), "{endpoint}");
        }
        let mut plain = on("http://h");
        plain.allow_http = false;
        assert!(address(queue, &plain).is_err());
        let mut nowhere = on("https://h");
        nowhere.region = None;
        assert!(address("https://h/1/q", &nowhere).is_err());
    }
}
