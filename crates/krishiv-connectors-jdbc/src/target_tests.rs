// SPDX-License-Identifier: Apache-2.0
use super::*;

fn run(url: &str, options: &[(&str, &str)]) -> Result<Targets, TargetError> {
    let given = options
        .iter()
        .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
        .collect();
    let session = Given {
        os_user: "me",
        time_zone: "Europe/Paris",
        max_message: 1024,
        timeout: Duration::from_secs(30),
    };
    targets(url, &given, &session)
}

fn setting<'a>(target: &'a Target, name: &str) -> Vec<&'a str> {
    let named = target.settings.iter().filter(|(n, _)| n == name);
    named.map(|(_, v)| v.as_str()).collect()
}

#[test]
fn one_target_for_each_host_with_its_port() {
    let found = run("jdbc:postgresql://a:6000,[::1]/db?sslrootcert=/ca.pem", &[]).unwrap();
    let hosts: Vec<_> = found
        .targets
        .iter()
        .map(|t| (t.host.as_str(), t.port))
        .collect();
    assert_eq!(hosts, [("a", 6000), ("::1", 5432)]);
    assert_eq!(found.root_file.as_deref(), Some("/ca.pem"));
    assert_eq!(found.targets[0].database.as_deref(), Some("db"));
    assert_eq!(found.targets[0].user, "me");
    // The named file is the only source of roots.
    assert!(found.targets.iter().all(|t| !t.system_roots));
}

#[test]
fn the_callers_options_come_before_the_readers_own() {
    let options = [
        (
            "options",
            r"-c DateStyle=German -cwork_mem=1MB --search-path=a\ b",
        ),
        ("readOnly", "true"),
    ];
    let found = run("jdbc:postgresql://h/db", &options).unwrap();
    let target = &found.targets[0];
    assert_eq!(setting(target, "DateStyle"), ["German", "ISO"]);
    assert_eq!(setting(target, "work_mem"), ["1MB"]);
    assert_eq!(setting(target, "search_path"), ["a b"]);
    assert_eq!(setting(target, "default_transaction_read_only"), ["on"]);
    assert_eq!(setting(target, "TimeZone"), ["Europe/Paris"]);
}

#[test]
fn what_is_not_done_is_refused_by_name() {
    let refused = run("jdbc:postgresql://h/db?service=x", &[]).unwrap_err();
    assert_eq!(refused, TargetError::Unsupported("service"));
    let switch = run("jdbc:postgresql://h/db", &[("options", "-B 8")]).unwrap_err();
    assert_eq!(switch, TargetError::Unsupported("options"));
}
