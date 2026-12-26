// SPDX-License-Identifier: Apache-2.0
//! The Kerberos login of a declared Hive metastore: a keytab, the KDCs of its realm and the ticket kept between
//! connections. All of it comes from the declaration, nothing from what the metastore answers.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Instant, SystemTime};

use super::client::{Halves, HmsConfig, HmsError, ask_kdc};
use super::gss_tokens::Key;
use super::kerberos::{Context, Credential, Principal, log_in};
use super::keytab::{KeyType, MAX_KEYTAB, key_of};
use super::sasl::{Protection, login};

/// The host part that stands for the metastore's own host, as in Hive's `hive.metastore.kerberos.principal`.
const HOST: &str = "_HOST";
/// The port of a KDC that is declared without one.
const KDC_PORT: u16 = 88;

/// How to log in to a metastore with Kerberos.
#[derive(Debug)]
pub(crate) struct KerberosLogin {
    /// The client's principal, as the keytab writes it.
    principal: String,
    client: Principal,
    /// `name/_HOST@REALM` or a fixed principal.
    service: String,
    keytab: PathBuf,
    /// `host:port` of each KDC, tried in this order.
    kdcs: Vec<String>,
    protection: Protection,
    /// The ticket of each service.
    tickets: Mutex<BTreeMap<String, Arc<Credential>>>,
}

impl KerberosLogin {
    /// The login of the declared options. The keytab is read at each login, so a new one needs no restart.
    ///
    /// # Errors
    /// The option (without `kerberos.`) that cannot be used, and why.
    pub(crate) fn new(
        principal: &str,
        service: &str,
        keytab: PathBuf,
        kdcs: &str,
        protection: Protection,
    ) -> Result<Self, (&'static str, &'static str)> {
        const NAME: &str = "expected name@REALM or name/host@REALM";
        let client = Principal::parse(principal).ok_or(("principal", NAME))?;
        let sample = Principal::parse(service).ok_or(("servicePrincipal", NAME))?;
        if !sample.is_in_realm_of(&client) {
            return Err((
                "servicePrincipal",
                "a service in another realm than the client's is not supported",
            ));
        }
        let kdcs = kdcs
            .split(',')
            .map(|kdc| kdc_address(kdc.trim()))
            .collect::<Option<Vec<_>>>()
            .ok_or((
                "kdc",
                "expected host or host:port, or several separated by commas",
            ))?;
        Ok(Self {
            principal: principal.to_owned(),
            client,
            service: service.to_owned(),
            keytab,
            kdcs,
            protection,
            tickets: Mutex::default(),
        })
    }

    /// The service principal of the metastore declared as `address`. Its name is the declared one: a name from DNS
    /// would let whoever answers for DNS choose the service this client trusts.
    fn service_of(&self, address: &str) -> io::Result<Principal> {
        let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
        let name = self.service.replace(
            &format!("/{HOST}@"),
            &format!("/{}@", host.to_ascii_lowercase()),
        );
        Principal::parse(&name).ok_or_else(|| {
            io::Error::other("the metastore's address gives no Kerberos service principal")
        })
    }

    fn key(&self) -> io::Result<Key> {
        let cannot =
            |e: io::Error| io::Error::other(format!("cannot read the keytab: {}", e.kind()));
        let mut file = Vec::new();
        let limit = u64::try_from(MAX_KEYTAB).map_err(io::Error::other)? + 1;
        std::fs::File::open(&self.keytab)
            .and_then(|f| f.take(limit).read_to_end(&mut file))
            .map_err(cannot)?;
        let found = key_of(&file, &self.principal, Key::supports);
        krishiv_common::secret::wipe_bytes(&mut file);
        let found = found.map_err(io::Error::other)?;
        let kind = match found.key_type {
            KeyType::Aes128Sha1 => 17,
            KeyType::Aes256Sha1 => 18,
            KeyType::Aes128Sha256 | KeyType::Aes256Sha384 => {
                return Err(io::Error::other(
                    "the key in the keytab is of an unsupported type",
                ));
            }
        };
        Key::new(kind, found.key)
    }

    /// The ticket for the metastore at `address`: the one of an earlier connection while it lasts.
    fn credential(
        &self,
        config: &HmsConfig,
        address: &str,
        deadline: Instant,
    ) -> io::Result<Arc<Credential>> {
        let kept = self
            .tickets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(address)
            .cloned();
        if let Some(kept) = kept
            && kept.is_fresh(SystemTime::now())
        {
            return Ok(kept);
        }
        // Not under the lock: a slow KDC must not hold up a connection that has its ticket.
        let service = self.service_of(address)?;
        let new = Arc::new(log_in(&self.client, &self.key()?, &service, &|request| {
            ask_kdc(config, &self.kdcs, request, deadline)
        })?);
        self.tickets
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(address.to_owned(), Arc::clone(&new));
        Ok(new)
    }

    /// Logs in over the new connection to the metastore declared as `address`, and returns what the calls go over.
    pub(super) fn open(
        &self,
        config: &HmsConfig,
        address: &str,
        (read, write): Halves,
        deadline: Instant,
    ) -> Result<Halves, HmsError> {
        let result = self.credential(config, address, deadline).and_then(|c| {
            let context = Box::new(Context::new(c));
            login(
                read,
                write,
                context,
                self.protection,
                config.max_message_bytes,
            )
        });
        match result {
            Ok((read, write)) => Ok((Box::new(read), Box::new(write))),
            Err(e) => {
                // The metastore may have a new key, which only a new ticket fits.
                self.tickets
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(address);
                Err(HmsError::Failed(format!(
                    "the Kerberos login to the metastore failed: {e}"
                )))
            }
        }
    }
}

/// `host:port` of a KDC declared as `host` or `host:port`; an IPv6 address stands in brackets.
fn kdc_address(kdc: &str) -> Option<String> {
    let name = |h: &str| {
        !h.is_empty()
            && h.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-'))
    };
    let (host, port) = match kdc.strip_prefix('[') {
        Some(rest) => {
            let (host, port) = rest.split_once(']')?;
            host.parse::<std::net::Ipv6Addr>().ok()?;
            let port = if port.is_empty() {
                None
            } else {
                Some(port.strip_prefix(':')?)
            };
            (format!("[{host}]"), port)
        }
        None => match kdc.split_once(':') {
            Some((host, port)) if name(host) => (host.to_owned(), Some(port)),
            None if name(kdc) => (kdc.to_owned(), None),
            _ => return None,
        },
    };
    let port = match port {
        Some(p) => p.parse::<u16>().ok().filter(|p| *p > 0)?,
        None => KDC_PORT,
    };
    Some(format!("{host}:{port}"))
}

#[cfg(test)]
#[path = "login_tests.rs"]
mod tests;
