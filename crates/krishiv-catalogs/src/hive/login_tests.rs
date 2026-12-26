// SPDX-License-Identifier: Apache-2.0
#![expect(clippy::unwrap_used, reason = "a failed step is the test's failure")]

use super::*;

fn login_with(
    principal: &str,
    service: &str,
    kdcs: &str,
) -> Result<KerberosLogin, (&'static str, &'static str)> {
    KerberosLogin::new(
        principal,
        service,
        "/nonexistent/client.keytab".into(),
        kdcs,
        Protection::Privacy,
    )
}

#[test]
fn a_kdc_has_a_host_and_port_88_unless_declared() {
    for (declared, want) in [
        ("kdc.example.test", Some("kdc.example.test:88")),
        ("kdc:750", Some("kdc:750")),
        ("10.0.0.1", Some("10.0.0.1:88")),
        ("[::1]", Some("[::1]:88")),
        ("[::1]:750", Some("[::1]:750")),
        ("", None),
        ("::1", None),
        ("kdc:0", None),
        ("kdc:", None),
        ("tcp://kdc", None),
        ("[kdc]", None),
        ("[::1]750", None),
    ] {
        assert_eq!(kdc_address(declared).as_deref(), want, "{declared}");
    }
    let login = login_with("c@R", "hive/_HOST@R", "a, b:1").unwrap();
    assert_eq!(login.kdcs, ["a:88", "b:1"]);
}

#[test]
fn the_wrong_option_is_named() {
    for (principal, service, kdcs, option) in [
        ("client", "hive/_HOST@R", "kdc", "principal"),
        ("c@R", "hive", "kdc", "servicePrincipal"),
        ("c@R", "hive/_HOST@OTHER", "kdc", "servicePrincipal"),
        ("c@R", "hive/_HOST@R", "kdc,,kdc2", "kdc"),
    ] {
        assert_eq!(login_with(principal, service, kdcs).unwrap_err().0, option);
    }
}

#[test]
fn the_service_is_named_after_the_declared_host() {
    let login = login_with("c@R", "hive/_HOST@R", "kdc").unwrap();
    assert_eq!(
        Some(login.service_of("HMS.Example.Test:9083").unwrap()),
        Principal::parse("hive/hms.example.test@R")
    );
    let fixed = login_with("c@R", "hive/one@R", "kdc").unwrap();
    assert_eq!(
        Some(fixed.service_of("other:9083").unwrap()),
        Principal::parse("hive/one@R")
    );
}

#[test]
fn a_missing_keytab_is_an_error_without_its_path() {
    let login = login_with("c@R", "hive/_HOST@R", "kdc").unwrap();
    let e = login.key().unwrap_err().to_string();
    assert!(e.starts_with("cannot read the keytab"), "{e}");
    assert!(!e.contains("nonexistent"), "{e}");
}

/// Against real metastores and a KDC (`tests/scripts/hive_kerberos_interop.sh`, skipped without its variables): one
/// metastore for each protection it can offer. A client that accepts as much reads from it, twice with one ticket;
/// a client that wants more is refused.
#[test]
fn a_kerberos_metastore_gives_its_databases() {
    use super::super::client::HmsClient;
    use Protection::{Authentication, Integrity, Privacy};

    let var = |name: &str| std::env::var(format!("KRISHIV_HMS_KERBEROS_{name}"));
    let (Ok(addresses), Ok(kdc), Ok(keytab)) = (var("ADDRESSES"), var("KDC"), var("KEYTAB")) else {
        return;
    };
    let addresses: Vec<&str> = addresses.split(',').collect();
    assert_eq!(addresses.len(), 3, "one for each protection");
    let all = [Authentication, Integrity, Privacy];
    for (address, offered) in addresses.into_iter().zip(all) {
        for wanted in all {
            let login = KerberosLogin::new(
                "client@EXAMPLE.TEST",
                "hive/hms.example.test@EXAMPLE.TEST",
                keytab.clone().into(),
                &kdc,
                wanted,
            )
            .unwrap();
            let mut config = HmsConfig::new(address);
            config.kerberos = Some(Arc::new(login));
            let first = HmsClient::connect(&config);
            if wanted > offered {
                let e = format!("{:?}", first.err());
                assert!(e.contains("Kerberos login"), "{offered:?} {wanted:?}: {e}");
                continue;
            }
            let mut first = first.unwrap();
            let names = first.get_all_databases().unwrap();
            assert!(names.iter().any(|n| n == "default"), "{names:?}");
            assert!(first.get_table("default", "missing").unwrap().is_none());
            let ticket = |config: &HmsConfig| {
                let login = config.kerberos.as_ref().unwrap();
                Arc::clone(login.tickets.lock().unwrap().get(address).unwrap())
            };
            let kept = ticket(&config);
            let mut second = HmsClient::connect(&config).unwrap();
            assert_eq!(second.get_all_databases().unwrap(), names);
            assert!(Arc::ptr_eq(&kept, &ticket(&config)), "a second login");
        }
    }
}
