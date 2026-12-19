// SPDX-License-Identifier: Apache-2.0
//! Web origins (`scheme://host[:port]`) as a browser sends them in an `Origin` header: the check that a configured
//! entry is one, and its form without the scheme's default port. Shared by the console's framing list
//! (`krishiv.ui.allowedOrigins`) and the statement API's cross-origin list (`krishiv.statement.allowedOriginsFile`).

/// Whether `o` is `http://` or `https://` plus a host name or bracketed IPv6 address and an optional port
/// (1 to 65535, written without a leading zero, so the textual default-port check sees every form of it).
#[must_use]
pub fn is_origin(o: &str) -> bool {
    let Some(rest) = o
        .strip_prefix("https://")
        .or_else(|| o.strip_prefix("http://"))
    else {
        return false;
    };
    let (host, port) = if rest.starts_with('[') {
        match rest.find(']') {
            Some(end) => (&rest[..=end], &rest[end + 1..]),
            None => return false,
        }
    } else {
        match rest.find(':') {
            Some(i) => (&rest[..i], &rest[i..]),
            None => (rest, ""),
        }
    };
    let host_ok = if host.starts_with('[') {
        host.len() > 2
            && host.contains(':')
            && host[1..host.len() - 1]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
    } else {
        !host.is_empty()
            && !host.starts_with(['.', '-'])
            && !host.contains("..")
            && host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    };
    let port_ok = port.is_empty()
        || port.strip_prefix(':').is_some_and(|p| {
            p.len() <= 5
                && !p.starts_with('0')
                && p.bytes().all(|b| b.is_ascii_digit())
                && p.parse::<u32>().is_ok_and(|n| (1..=65535).contains(&n))
        });
    host_ok && port_ok
}

/// `o` without the scheme's default port (`:443` for `https`, `:80` for `http`): the form a browser reports.
#[must_use]
pub fn without_default_port(o: &str) -> &str {
    o.strip_suffix(":443")
        .filter(|_| o.starts_with("https://"))
        .or_else(|| o.strip_suffix(":80").filter(|_| o.starts_with("http://")))
        .unwrap_or(o)
}

#[cfg(test)]
mod tests {
    use super::{is_origin, without_default_port};

    #[test]
    fn default_ports_are_dropped_for_their_own_scheme_only() {
        assert_eq!(
            without_default_port("https://a.example:443"),
            "https://a.example"
        );
        assert_eq!(
            without_default_port("http://a.example:80"),
            "http://a.example"
        );
        assert_eq!(
            without_default_port("http://a.example:443"),
            "http://a.example:443"
        );
        assert_eq!(
            without_default_port("https://a.example:80"),
            "https://a.example:80"
        );
        assert_eq!(
            without_default_port("https://a.example:8443"),
            "https://a.example:8443"
        );
    }

    #[test]
    fn origins_have_a_scheme_a_host_and_at_most_a_port() {
        for good in [
            "https://a.example",
            "http://localhost:8080",
            "https://[::1]:443",
        ] {
            assert!(is_origin(good), "{good}");
        }
        for bad in [
            "a.example",
            "https://a.example/",
            "https://*.example",
            "https://a.example:0",
            "null",
            "",
        ] {
            assert!(!is_origin(bad), "{bad}");
        }
    }
}
