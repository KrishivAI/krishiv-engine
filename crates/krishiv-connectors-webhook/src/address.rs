// SPDX-License-Identifier: Apache-2.0
//! Which hosts and addresses a webhook may be sent to.
//!
//! A host must be on the administrator's list, and the address that is dialled for it must be a
//! public one. The caller checks the address it connects to, after DNS, so that a second DNS
//! answer cannot point the request inside the network. It must not follow redirects.

use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use krishiv_common::error::{KrishivError, KrishivWebhookAddressRefused};

/// The hosts an administrator allows webhooks to be sent to.
#[derive(Clone, Debug, Default)]
pub struct AllowedHosts(BTreeSet<String>);

impl AllowedHosts {
    /// The list, from host names or addresses. Case and a trailing dot do not matter.
    pub fn new<'a>(hosts: impl IntoIterator<Item = &'a str>) -> Self {
        Self(
            hosts
                .into_iter()
                .map(normalize)
                .filter(|h| !h.is_empty())
                .collect(),
        )
    }

    /// Checks one connection: `host` as written in the URL (an IPv6 address without brackets) and
    /// the `address` about to be dialled.
    ///
    /// # Errors
    /// `KRISHIV_WEBHOOK_ADDRESS_REFUSED` when the host is not on the list or the address is not a
    /// public one.
    pub fn check(&self, host: &str, address: IpAddr) -> Result<(), KrishivError> {
        let refused = |reason: String| {
            KrishivError::from(KrishivWebhookAddressRefused {
                host: host.to_owned(),
                reason,
            })
        };
        if !self.0.contains(&normalize(host)) {
            return Err(refused("the host is not on the allowed list".to_owned()));
        }
        if !is_public(address) {
            return Err(refused(format!("{address} is not a public address")));
        }
        Ok(())
    }
}

fn normalize(host: &str) -> String {
    let host = host.trim();
    host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase()
}

/// Whether `address` is on the public internet: not loopback, private, link-local, shared,
/// multicast or otherwise reserved, also when it is written inside an IPv6 address.
#[must_use]
pub fn is_public(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => public_v4(v4),
        IpAddr::V6(v6) => public_v6(v6),
    }
}

fn public_v4(address: Ipv4Addr) -> bool {
    let [a, b, c, _] = address.octets();
    !(address.is_private()
        || address.is_loopback()
        || address.is_link_local()
        || address.is_documentation()
        // "this network", multicast and reserved (with the broadcast address)
        || a == 0
        || a >= 224
        // carrier-grade NAT, protocol assignments, 6to4 relay, benchmarking
        || (a == 100 && (64..128).contains(&b))
        || (a, b, c) == (192, 0, 0)
        || (a, b, c) == (192, 88, 99)
        || (a == 198 && (b == 18 || b == 19)))
}

fn public_v6(address: Ipv6Addr) -> bool {
    let s = address.segments();
    let embedded = |high: u16, low: u16| {
        let [a, b] = high.to_be_bytes();
        let [c, d] = low.to_be_bytes();
        public_v4(Ipv4Addr::new(a, b, c, d))
    };
    if let Some(v4) = address.to_ipv4_mapped() {
        return public_v4(v4);
    }
    // NAT64: the IPv4 address is what is reached.
    if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return embedded(s[6], s[7]);
    }
    // Only global unicast (2000::/3) is public; all local and multicast ranges are outside it.
    if s[0] & 0xe000 != 0x2000 {
        return false;
    }
    // 6to4 carries an IPv4 address.
    if s[0] == 0x2002 {
        return embedded(s[1], s[2]);
    }
    // Protocol assignments (Teredo among them) and documentation.
    !((s[0] == 0x2001 && s[1] < 0x200)
        || (s[0] == 0x2001 && s[1] == 0xdb8)
        || (s[0] == 0x3fff && s[1] < 0x1000))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    #[test]
    fn public_addresses_pass() {
        for text in [
            "8.8.8.8",
            "100.63.255.255",
            "100.128.0.0",
            "172.32.0.1",
            "2606:4700:4700::1111",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::1",
        ] {
            assert!(is_public(ip(text)), "{text}");
        }
    }

    #[test]
    fn inside_and_reserved_addresses_are_refused() {
        for text in [
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "192.0.0.8",
            "192.168.1.1",
            "198.18.0.1",
            "224.0.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "::127.0.0.1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "64:ff9b::a00:1",
            "2002:7f00:1::",
            "2001::1",
            "2001:db8::1",
            "fc00::1",
            "fd00:ec2::254",
            "fe80::1",
            "fec0::1",
            "ff02::1",
        ] {
            assert!(!is_public(ip(text)), "{text}");
        }
    }

    #[test]
    fn a_listed_host_needs_a_public_address() {
        let hosts = AllowedHosts::new(["Hooks.Example.com.", ""]);
        hosts.check("hooks.example.com", ip("8.8.8.8")).unwrap();
        for (host, address) in [
            ("hooks.example.com", "10.0.0.1"),
            ("evil.example.com", "8.8.8.8"),
            ("a.hooks.example.com", "8.8.8.8"),
            ("", "8.8.8.8"),
        ] {
            let error = hosts.check(host, ip(address)).unwrap_err();
            assert_eq!(
                error.error_class().name(),
                "KRISHIV_WEBHOOK_ADDRESS_REFUSED",
                "{host} {address}"
            );
        }
    }
}
