// SPDX-License-Identifier: Apache-2.0
//! Each refusal with its own error, the archive attacks, and the store.

use std::collections::HashSet;
use std::fs;
use std::io::Write as _;

use flate2::write::DeflateEncoder;
use flate2::{Compression, Crc};

use crate::archive::Archive;
use crate::*;

const MANIFEST: &str = r#"
name = "acme_geo"
version = "1.2.0"
api = "1.0"
runtime = "wasm"
capabilities = ["net:connect:api.acme.example:443", "secret:read:acme"]

[[provides.functions]]
name = "acme_distance"
parameters = ["DOUBLE", "DOUBLE"]
returns = "DOUBLE"
deterministic = true
"#;
/// The part of [`MANIFEST`] that declares its function.
const FUNCTION: &str = r#"[[provides.functions]]
name = "acme_distance"
parameters = ["DOUBLE", "DOUBLE"]
returns = "DOUBLE"
deterministic = true
"#;
const COMPONENT: &[u8] = b"\0asm\x0d\0\x01\0";
const BUNDLE: &[u8] = b"bundle";
const LIMIT: usize = 1 << 20;

/// One file of a test archive; the fields that attacks change are set by hand.
struct Part {
    name: String,
    local_name: String,
    data: Vec<u8>,
    size: u32,
    crc: u32,
    method: u16,
    flags: u16,
    mode: u32,
    extra: Vec<u8>,
}

fn len(bytes: &[u8]) -> u32 {
    u32::try_from(bytes.len()).unwrap()
}

fn stored(name: &str, content: &[u8]) -> Part {
    let mut crc = Crc::new();
    crc.update(content);
    Part {
        name: name.into(),
        local_name: name.into(),
        data: content.to_vec(),
        size: len(content),
        crc: crc.sum(),
        method: 0,
        flags: 0,
        mode: 0o100_644,
        extra: Vec::new(),
    }
}

fn deflated(name: &str, content: &[u8]) -> Part {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(content).unwrap();
    Part {
        data: encoder.finish().unwrap(),
        method: 8,
        ..stored(name, content)
    }
}

fn u16_of(n: usize) -> [u8; 2] {
    u16::try_from(n).unwrap().to_le_bytes()
}

fn zip(parts: &[Part]) -> Vec<u8> {
    let (mut out, mut directory) = (Vec::new(), Vec::new());
    for part in parts {
        let at = len(&out);
        let mut common = Vec::new();
        common.extend(part.flags.to_le_bytes());
        common.extend(part.method.to_le_bytes());
        common.extend([0; 4]);
        common.extend(part.crc.to_le_bytes());
        common.extend(len(&part.data).to_le_bytes());
        common.extend(part.size.to_le_bytes());

        out.extend(0x0403_4b50_u32.to_le_bytes());
        out.extend(20_u16.to_le_bytes());
        out.extend(&common);
        out.extend(u16_of(part.local_name.len()));
        out.extend([0; 2]);
        out.extend(part.local_name.as_bytes());
        out.extend(&part.data);

        directory.extend(0x0201_4b50_u32.to_le_bytes());
        directory.extend([20, 3, 20, 0]);
        directory.extend(&common);
        directory.extend(u16_of(part.name.len()));
        directory.extend(u16_of(part.extra.len()));
        directory.extend([0; 6]);
        directory.extend((part.mode << 16).to_le_bytes());
        directory.extend(at.to_le_bytes());
        directory.extend(part.name.as_bytes());
        directory.extend(&part.extra);
    }
    let at = len(&out);
    out.extend(&directory);
    out.extend(0x0605_4b50_u32.to_le_bytes());
    out.extend([0; 4]);
    out.extend(u16_of(parts.len()));
    out.extend(u16_of(parts.len()));
    out.extend(len(&directory).to_le_bytes());
    out.extend(at.to_le_bytes());
    out.extend([0; 2]);
    out
}

fn package_with(manifest: &str) -> Vec<u8> {
    zip(&[
        deflated("manifest.toml", manifest.as_bytes()),
        stored("extension.wasm", COMPONENT),
    ])
}

fn package() -> Vec<u8> {
    package_with(MANIFEST)
}

fn signer() -> Signer {
    Signer {
        issuer: GITHUB_ISSUER.into(),
        repository: "acme/geo".into(),
        repository_id: 42,
        workflow: ".github/workflows/release.yml".into(),
        reference: "refs/tags/v1.2.0".into(),
    }
}

/// Accepts [`BUNDLE`] for one digest, as a real bundle covers one file.
struct Signed(Digest, Signer);

impl VerifyBundle for Signed {
    fn claimed(&self, _: &[u8]) -> Result<Signer, String> {
        Ok(self.1.clone())
    }

    fn verify(&self, digest: &Digest, bundle: &[u8], claimed: &Signer) -> Result<(), String> {
        if *digest == self.0 && bundle == BUNDLE && *claimed == self.1 {
            Ok(())
        } else {
            Err("the signature is for another file".into())
        }
    }
}

const PUBLISHER: &str = r#"
repository = "acme/geo"
repository_id = 42
workflow = ".github/workflows/release.yml"
ref = "refs/tags/v*"
names = ["acme_*"]
"#;

fn publisher(text: &str) -> Publisher {
    toml::from_str(text).unwrap()
}

fn policy() -> TrustPolicy {
    TrustPolicy::server(vec![publisher(PUBLISHER)], HashSet::new())
}

const ANY: Request<'static> = Request {
    shown: "geo.kext",
    name: None,
    version: None,
};

fn refusal(result: Result<CheckedPackage, ExtensionError>) -> Refusal {
    match result {
        Err(ExtensionError::Invalid { refusal, .. }) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

fn check_as(
    package: &[u8],
    signer: Signer,
    policy: &TrustPolicy,
) -> Result<CheckedPackage, ExtensionError> {
    let verifier = Signed(Digest::of(package), signer);
    check(package, Some(BUNDLE), ANY, policy, &verifier, LIMIT)
}

fn check_signed(package: &[u8]) -> Result<CheckedPackage, ExtensionError> {
    check_as(package, signer(), &policy())
}

#[test]
fn a_signed_package_of_a_listed_publisher_passes() {
    let package = package();
    let checked = check_signed(&package).unwrap();
    assert_eq!(checked.manifest().name, "acme_geo");
    assert_eq!(checked.component(), COMPONENT);
    assert_eq!(checked.digest(), &Digest::of(&package));
    assert_eq!(checked.signer(), Some(&signer()));
}

#[test]
fn a_changed_byte_breaks_the_signature() {
    let original = package();
    let verifier = Signed(Digest::of(&original), signer());
    for at in [0, original.len() / 2, original.len() - 1] {
        let mut changed = original.clone();
        changed[at] ^= 1;
        let result = check(&changed, Some(BUNDLE), ANY, &policy(), &verifier, LIMIT);
        assert!(matches!(refusal(result), Refusal::Signature(_)));
    }
}

#[test]
fn unsigned_and_unverifiable_packages_are_refused() {
    let package = package();
    let result = check(&package, None, ANY, &policy(), &NoVerifier, LIMIT);
    assert_eq!(refusal(result), Refusal::Unsigned);

    let embedded = TrustPolicy::embedded(Vec::new(), HashSet::new(), true);
    let checked = check(&package, None, ANY, &embedded, &NoVerifier, LIMIT).unwrap();
    assert_eq!(checked.signer(), None);
    // A bundle that is there is not ignored.
    let result = check(&package, Some(BUNDLE), ANY, &embedded, &NoVerifier, LIMIT);
    assert!(matches!(refusal(result), Refusal::Signature(_)));
}

#[test]
fn each_difference_from_the_allow_list_has_its_own_refusal() {
    let package = package();
    let cases = [
        (
            Signer {
                repository: "evil/geo".into(),
                ..signer()
            },
            Mismatch::Repository("evil/geo".into()),
        ),
        (
            Signer {
                repository_id: 43,
                ..signer()
            },
            Mismatch::RepositoryId {
                listed: 42,
                found: 43,
            },
        ),
        (
            Signer {
                issuer: "https://evil.example".into(),
                ..signer()
            },
            Mismatch::Issuer("https://evil.example".into()),
        ),
        (
            Signer {
                workflow: ".github/workflows/test.yml".into(),
                ..signer()
            },
            Mismatch::Workflow(".github/workflows/test.yml".into()),
        ),
        (
            Signer {
                reference: "refs/heads/v1".into(),
                ..signer()
            },
            Mismatch::Reference("refs/heads/v1".into()),
        ),
    ];
    for (signer, mismatch) in cases {
        let result = check_as(&package, signer, &policy());
        assert_eq!(refusal(result), Refusal::Publisher(mismatch));
    }

    let nobody = TrustPolicy::server(Vec::new(), HashSet::new());
    let result = check_as(&package, signer(), &nobody);
    assert_eq!(refusal(result), Refusal::Publisher(Mismatch::NoPublishers));

    let other_file = format!("{PUBLISHER}digests = [\"{}\"]", Digest::of(b"other"));
    let pinned = TrustPolicy::server(vec![publisher(&other_file)], HashSet::new());
    let result = check_as(&package, signer(), &pinned);
    let mismatch = Mismatch::Digest(Digest::of(&package));
    assert_eq!(refusal(result), Refusal::Publisher(mismatch));

    let named = package_with(&MANIFEST.replace("\"acme_geo\"", "\"core_geo\""));
    let mismatch = Mismatch::Name("core_geo".into());
    assert_eq!(refusal(check_signed(&named)), Refusal::Publisher(mismatch));
}

#[test]
fn a_blocked_file_is_refused_before_its_signature_is_read() {
    let package = package();
    let digest = Digest::of(&package);
    let policy = TrustPolicy::embedded(Vec::new(), HashSet::from([digest]), true);
    let result = check(&package, Some(BUNDLE), ANY, &policy, &NoVerifier, LIMIT);
    assert_eq!(refusal(result), Refusal::Blocked(digest));
}

#[test]
fn a_package_other_than_the_one_asked_for_is_refused() {
    let package = package();
    let verifier = Signed(Digest::of(&package), signer());
    let ask = |name, version| {
        let request = Request {
            name,
            version,
            ..ANY
        };
        refusal(check(
            &package,
            Some(BUNDLE),
            request,
            &policy(),
            &verifier,
            LIMIT,
        ))
    };
    assert!(matches!(
        ask(Some("acme_other"), None),
        Refusal::WrongName { .. }
    ));
    assert!(matches!(
        ask(None, Some("1.3.0")),
        Refusal::WrongVersion { .. }
    ));

    let result = check(
        &package,
        None,
        ANY,
        &policy(),
        &NoVerifier,
        package.len() - 1,
    );
    assert!(matches!(refusal(result), Refusal::TooLarge { .. }));
}

#[test]
fn an_extension_this_engine_cannot_run_is_refused() {
    for api in ["2.0", "0.9", "1.1"] {
        let package = package_with(&MANIFEST.replace("api = \"1.0\"", &format!("api = \"{api}\"")));
        assert!(
            matches!(refusal(check_signed(&package)), Refusal::Api { .. }),
            "{api}"
        );
    }
    let native = MANIFEST.replace("\"wasm\"", "\"native\"\nplatforms = [\"linux-x86_64\"]");
    assert_eq!(
        refusal(check_signed(&package_with(&native))),
        Refusal::NativeRuntime
    );
}

#[test]
fn malformed_manifests_are_refused() {
    let cases = [
        ("name = \"acme_geo\"", "name = \"../geo\""),
        ("version = \"1.2.0\"", "version = \"1.2\""),
        ("version = \"1.2.0\"", "version = \"1.2.0-..\""),
        ("version = \"1.2.0\"", "version = \"1.2.0\"\nunknown = 1"),
        ("api = \"1.0\"", "api = \"+1.0\""),
        (
            "runtime = \"wasm\"",
            "runtime = \"wasm\"\nplatforms = [\"linux-x86_64\"]",
        ),
        ("secret:read:acme", "secret:read:*"),
        ("api.acme.example:443", "*:443"),
        ("api.acme.example:443", "api.acme.example:0"),
        ("secret:read:acme", "net:connect:api.acme.example:443"),
        (FUNCTION, "[provides]\nfunctions = []\n"),
        (FUNCTION, "[provides]\nfunctions = [\"acme_distance\"]\n"),
        ("name = \"acme_distance\"", "name = \"acme distance\""),
        ("returns = \"DOUBLE\"\n", ""),
        ("deterministic = true\n", ""),
        (
            "deterministic = true",
            "deterministic = true\nvolatile = true",
        ),
        (
            "deterministic = true\n",
            "deterministic = true\n[[provides.functions]]\nname = \"acme_distance\"\nparameters = []\n\
             returns = \"INT\"\ndeterministic = true\n",
        ),
    ];
    for (from, to) in cases {
        let manifest = MANIFEST.replace(from, to);
        assert_ne!(manifest, MANIFEST);
        let refused = refusal(check_signed(&package_with(&manifest)));
        assert!(matches!(refused, Refusal::Manifest(_)), "{to}: {refused:?}");
    }
    let no_component = zip(&[stored("manifest.toml", MANIFEST.as_bytes())]);
    assert!(matches!(
        refusal(check_signed(&no_component)),
        Refusal::Manifest(_)
    ));
}

#[test]
fn malformed_allow_list_entries_are_refused() {
    let cases = [
        ("\"acme/geo\"", "\"acme/*\""),
        ("repository_id = 42\n", ""),
        ("\"refs/tags/v*\"", "\"refs/heads/*\""),
        ("\"refs/tags/v*\"", "\"*\""),
        ("\".github/workflows/release.yml\"", "\"release.yml\""),
        ("[\"acme_*\"]", "[]"),
        ("[\"acme_*\"]", "[\"*\"]"),
        ("[\"acme_*\"]", "[\"acme_*\"]\ndigests = [\"ABC\"]"),
    ];
    for (from, to) in cases {
        let text = PUBLISHER.replace(from, to);
        assert_ne!(text, PUBLISHER);
        assert!(toml::from_str::<Publisher>(&text).is_err(), "{to}");
    }
}

#[test]
fn unsafe_archives_are_refused() {
    let good = || stored("a.txt", b"a");
    let named = |name: &str| zip(&[stored(name, b"a")]);
    // The second directory record points at a whole local record inside the first file's content.
    let inner = zip(&[stored("b.txt", b"b")]);
    let inner = &inner[..30 + 5 + 1];
    let mut overlapping = zip(&[stored("a.txt", inner), stored("b.txt", b"b")]);
    let second = overlapping.len() - 22 - (46 + 5);
    overlapping[second + 42..second + 46].copy_from_slice(&35_u32.to_le_bytes());
    assert_eq!(
        Archive::open(&overlapping).unwrap_err(),
        "two files of the ZIP file overlap"
    );
    // A local record the directory does not list, before the listed file and after it.
    let mut unlisted_first = zip(&[good(), stored("b.txt", b"b")]);
    let directory = unlisted_first.len() - 22 - 2 * (46 + 5);
    let second = unlisted_first[directory + 51..directory + 102].to_vec();
    unlisted_first.splice(directory..directory + 102, second);
    let mut unlisted_last = zip(&[good(), stored("b.txt", b"b")]);
    let directory = unlisted_last.len() - 22 - 2 * (46 + 5);
    unlisted_last.drain(directory + 51..directory + 102);
    for bytes in [&mut unlisted_first, &mut unlisted_last] {
        let end = bytes.len() - 22;
        bytes[end + 8..end + 12].copy_from_slice(&[1, 0, 1, 0]);
        bytes[end + 12..end + 16].copy_from_slice(&51_u32.to_le_bytes());
        assert_eq!(
            Archive::open(bytes).unwrap_err(),
            "the ZIP file holds bytes that its directory does not list"
        );
    }
    let mut trailing = zip(&[good()]);
    trailing.push(0);
    let cases = [
        ("parent folder", named("../a.txt")),
        ("inner parent folder", named("a/../../b.txt")),
        ("absolute path", named("/etc/passwd")),
        ("drive", named("C:a.txt")),
        ("backslash", named("..\\a.txt")),
        ("folder", named("a/")),
        ("control character", named("a\n.txt")),
        (
            "link",
            zip(&[Part {
                mode: 0o120_777,
                ..good()
            }]),
        ),
        (
            "device",
            zip(&[Part {
                mode: 0o060_644,
                ..good()
            }]),
        ),
        ("same name", zip(&[good(), good()])),
        (
            "same name in another case",
            zip(&[good(), stored("A.TXT", b"a")]),
        ),
        ("encrypted", zip(&[Part { flags: 1, ..good() }])),
        (
            "unknown method",
            zip(&[Part {
                method: 12,
                ..good()
            }]),
        ),
        (
            "other local name",
            zip(&[Part {
                local_name: "b.txt".into(),
                ..good()
            }]),
        ),
        (
            "unicode path",
            zip(&[Part {
                extra: vec![0x75, 0x70, 0, 0],
                ..good()
            }]),
        ),
        ("overlap", overlapping),
        ("unlisted file first", unlisted_first),
        ("unlisted file last", unlisted_last),
        ("bytes after the end", trailing),
        ("cut short", zip(&[good()])[1..].to_vec()),
        ("empty", Vec::new()),
    ];
    for (what, bytes) in cases {
        assert!(Archive::open(&bytes).is_err(), "{what}");
        let refused = refusal(check_signed(&bytes));
        assert!(
            matches!(refused, Refusal::Archive(_)),
            "{what}: {refused:?}"
        );
    }
}

/// One stored file with bit 3 set, its local sizes zero and `descriptor` after its content.
fn with_descriptor(descriptor: &[u8]) -> Vec<u8> {
    let mut out = zip(&[Part {
        flags: 8,
        ..stored("a.txt", b"a")
    }]);
    out[14..26].fill(0);
    let data_end = 30 + 5 + 1;
    out.splice(data_end..data_end, descriptor.iter().copied());
    let end = out.len() - 22;
    let at = u32::try_from(data_end + descriptor.len()).unwrap();
    out[end + 16..end + 20].copy_from_slice(&at.to_le_bytes());
    out
}

#[test]
fn a_data_descriptor_has_to_agree_with_the_directory() {
    let mut crc = Crc::new();
    crc.update(b"a");
    let values: Vec<u8> = [crc.sum(), 1, 1]
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect();
    let signed = [&0x0807_4b50_u32.to_le_bytes()[..], &values].concat();
    for descriptor in [&values, &signed] {
        let bytes = with_descriptor(descriptor);
        let read = Archive::open(&bytes).unwrap().read("a.txt", LIMIT);
        assert_eq!(read.unwrap(), Some(b"a".to_vec()));
    }
    let mut other = signed;
    other[8] = 2;
    for descriptor in [&other[..], &[], &[0; 12]] {
        assert!(Archive::open(&with_descriptor(descriptor)).is_err());
    }
}

#[test]
fn a_file_that_unpacks_to_more_than_allowed_is_refused() {
    let zeros = vec![0; 4 << 20];
    let honest = zip(&[deflated("zeros", &zeros)]);
    assert!(honest.len() < 64 << 10);
    let archive = Archive::open(&honest).unwrap();
    assert!(archive.read("zeros", LIMIT).is_err());
    assert_eq!(
        archive.read("zeros", zeros.len()).unwrap(),
        Some(zeros.clone())
    );
    assert_eq!(archive.read("missing", LIMIT).unwrap(), None);

    let lying = zip(&[Part {
        size: 10,
        ..deflated("zeros", &zeros)
    }]);
    assert!(Archive::open(&lying).unwrap().read("zeros", LIMIT).is_err());
    let wrong_crc = zip(&[Part {
        crc: 1,
        ..stored("a", b"a")
    }]);
    assert!(Archive::open(&wrong_crc).unwrap().read("a", LIMIT).is_err());
}

#[test]
fn the_store_repeats_the_checks_on_every_load() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    let package = package();
    let digest = Digest::of(&package);
    let verifier = Signed(digest, signer());
    let load = |policy: &TrustPolicy| store.load("acme_geo", "1.2.0", policy, &verifier, LIMIT);

    let missing = load(&policy()).unwrap_err();
    assert!(matches!(missing, ExtensionError::NotAvailable { .. }));
    for _ in 0..2 {
        store
            .install(
                &package,
                Some(BUNDLE),
                ANY,
                &policy(),
                &verifier,
                LIMIT,
                false,
            )
            .unwrap();
    }
    assert_eq!(load(&policy()).unwrap().component(), COMPONENT);

    let blocked = TrustPolicy::server(vec![publisher(PUBLISHER)], HashSet::from([digest]));
    assert_eq!(refusal(load(&blocked)), Refusal::Blocked(digest));
    let removed = TrustPolicy::server(Vec::new(), HashSet::new());
    assert!(matches!(refusal(load(&removed)), Refusal::Publisher(_)));

    let folder = home.path().join("extensions/v1/wasm/acme_geo/1.2.0");
    let file = folder.join(format!("{digest}.kext"));
    let mut changed = package.clone();
    changed[40] ^= 1;
    fs::write(&file, &changed).unwrap();
    let refused = refusal(load(&policy()));
    let found = Digest::of(&changed);
    assert_eq!(
        refused,
        Refusal::StoredFileChanged {
            expected: digest,
            found
        }
    );

    fs::write(&file, &package).unwrap();
    fs::remove_file(folder.join(format!("{digest}.kext.sigstore.json"))).unwrap();
    assert_eq!(refusal(load(&policy())), Refusal::Unsigned);
}

#[test]
fn another_file_for_an_installed_version_needs_force() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    let first = package();
    let second = package_with(&format!("description = \"rebuilt\"\n{MANIFEST}"));
    let install = |package: &[u8], force| {
        let verifier = Signed(Digest::of(package), signer());
        store.install(
            package,
            Some(BUNDLE),
            ANY,
            &policy(),
            &verifier,
            LIMIT,
            force,
        )
    };
    install(&first, false).unwrap();
    assert!(matches!(
        refusal(install(&second, false)),
        Refusal::VersionTaken { .. }
    ));
    install(&second, true).unwrap();
    let verifier = Signed(Digest::of(&second), signer());
    let loaded = store
        .load("acme_geo", "1.2.0", &policy(), &verifier, LIMIT)
        .unwrap();
    assert_eq!(loaded.digest(), &Digest::of(&second));
    // The two replaced files are gone and no temporary file is left.
    let folder = home.path().join("extensions/v1/wasm/acme_geo/1.2.0");
    assert_eq!(fs::read_dir(folder).unwrap().count(), 2);
}

#[test]
fn of_two_files_installed_at_once_for_one_version_one_is_refused() {
    let first = package();
    let second = package_with(&format!("description = \"rebuilt\"\n{MANIFEST}"));
    for _ in 0..20 {
        let home = tempfile::tempdir().unwrap();
        let store = Store::new(home.path());
        let start = std::sync::Barrier::new(2);
        let results = std::thread::scope(|scope| {
            [&first, &second]
                .map(|package| {
                    let (store, start) = (&store, &start);
                    scope.spawn(move || {
                        let verifier = Signed(Digest::of(package), signer());
                        start.wait();
                        store.install(
                            package,
                            Some(BUNDLE),
                            ANY,
                            &policy(),
                            &verifier,
                            LIMIT,
                            false,
                        )
                    })
                })
                .map(|handle| handle.join().unwrap())
        });
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        let folder = home.path().join("extensions/v1/wasm/acme_geo/1.2.0");
        assert_eq!(fs::read_dir(folder).unwrap().count(), 2);
    }
}

#[test]
fn a_name_never_leaves_the_store() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    for (name, version) in [
        ("../x", "1.0.0"),
        ("x", "../1.0.0"),
        ("", "1.0.0"),
        ("x", ""),
    ] {
        let result = store.load(name, version, &policy(), &NoVerifier, LIMIT);
        assert!(matches!(result, Err(ExtensionError::NotAvailable { .. })));
    }
}

#[test]
fn a_digest_has_one_spelling() {
    let digest = Digest::of(b"");
    let text = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(digest.to_string(), text);
    assert_eq!(text.parse(), Ok(digest));
    assert!(text.to_uppercase().parse::<Digest>().is_err());
    assert!(text[1..].parse::<Digest>().is_err());
}

#[test]
fn the_store_lists_what_is_installed() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    assert_eq!(store.list().unwrap(), []);
    let package = package();
    let digest = Digest::of(&package);
    let verifier = Signed(digest, signer());
    let bundle = Some(BUNDLE);
    store
        .install(&package, bundle, ANY, &policy(), &verifier, LIMIT, false)
        .unwrap();
    // Neither a folder with another name nor a file is an extension.
    let root = home.path().join("extensions/v1/wasm");
    fs::create_dir_all(root.join("Not A Name/1.0.0")).unwrap();
    fs::create_dir_all(root.join("acme_geo/latest")).unwrap();
    fs::write(root.join("acme_other"), b"").unwrap();
    let expected = Installed {
        name: "acme_geo".into(),
        version: "1.2.0".into(),
        digest,
    };
    assert_eq!(store.list().unwrap(), [expected]);
}

#[test]
fn the_newest_version_is_the_one_semantic_versioning_puts_last() {
    let home = tempfile::tempdir().unwrap();
    let store = Store::new(home.path());
    let newest = || store.newest("acme_geo").map_err(|e| e.to_string());
    assert!(newest().unwrap_err().contains("it is not installed"));
    let verifier = |package: &[u8]| Signed(Digest::of(package), signer());
    // Each is newer than all before it, also where its text sorts lower.
    let versions = [
        "1.2.0-1",
        "1.2.0-9",
        "1.2.0-10",
        "1.2.0-beta",
        "1.2.0-rc",
        "1.2.0-rc.2",
        "1.2.0-rc.10",
        "1.2.0",
        "1.9.0",
        "1.10.0-rc.1",
        "1.10.0",
        "10.0.0",
    ];
    for version in versions {
        let package = package_with(&MANIFEST.replace("1.2.0", version));
        store
            .install(
                &package,
                Some(BUNDLE),
                ANY,
                &policy(),
                &verifier(&package),
                LIMIT,
                false,
            )
            .unwrap();
        assert_eq!(newest().unwrap(), version);
    }
    // A folder without a package is not an installed version.
    fs::create_dir_all(home.path().join("extensions/v1/wasm/acme_geo/11.0.0")).unwrap();
    assert_eq!(newest().unwrap(), "10.0.0");
    assert!(store.newest("../acme_geo").is_err());
}

#[test]
fn a_package_and_its_bundle_are_read_up_to_the_limit() {
    let folder = tempfile::tempdir().unwrap();
    let package = folder.path().join("a.kext");
    let bundle = folder.path().join("a.kext.sigstore.json");
    let read = || read_files("shown.kext", &package, &bundle, 4);
    let missing = read().unwrap_err().to_string();
    assert!(missing.contains("shown.kext"), "{missing}");
    assert!(missing.contains("no such file"), "{missing}");
    fs::write(&package, b"1234567890").unwrap();
    assert_eq!(read().unwrap(), (b"12345".to_vec(), None));
    fs::write(&bundle, BUNDLE).unwrap();
    assert_eq!(read().unwrap().1.as_deref(), Some(BUNDLE));
    fs::remove_file(&package).unwrap();
    fs::create_dir(&package).unwrap();
    let folder_given = read().unwrap_err().to_string();
    assert!(folder_given.contains("not a file"), "{folder_given}");
}

#[cfg(unix)]
#[test]
fn a_link_or_a_pipe_in_place_of_a_package_file_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(dir.path()).unwrap();
    let real = root.join("real");
    std::fs::write(&real, b"bytes").unwrap();
    let none = root.join("none");

    let link = root.join("link");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let read = |package: &std::path::Path| crate::read_files("x", package, &none, 16);
    assert_eq!(read(&real).unwrap(), (b"bytes".to_vec(), None));
    assert!(read(&link).is_err());

    // A link as a folder on the way is refused too, by both ways of opening.
    let folder = root.join("folder");
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("real"), b"bytes").unwrap();
    let linked_folder = root.join("linked");
    std::os::unix::fs::symlink(&folder, &linked_folder).unwrap();
    assert_eq!(read(&folder.join("real")).unwrap().0, b"bytes");
    assert!(read(&linked_folder.join("real")).is_err());
    assert!(crate::store::open_walking(&folder.join("real")).is_ok());
    assert!(crate::store::open_walking(&linked_folder.join("real")).is_err());
    assert!(crate::store::open_walking(&link).is_err());

    let pipe = root.join("pipe");
    let status = std::process::Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .unwrap();
    assert!(status.success());
    assert!(read(&pipe).is_err());
}
