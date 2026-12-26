// SPDX-License-Identifier: Apache-2.0
//! What this build is: its version, the commit it was made from and whether it is a release. Both
//! stamps are set in the environment of the release workflows' builds; a plain `cargo build` has
//! neither, so it reports an unknown commit and a development build.

/// The version, the commit and the kind of this build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildInfo {
    /// The version, exactly as in the package.
    pub version: &'static str,
    /// The commit the build was made from (`KRISHIV_GIT_SHA` at build time), if it was stamped.
    pub commit: Option<&'static str>,
    /// Whether this is a development build: any build that was not made from the tag of its own
    /// version (`KRISHIV_RELEASE_TAG` at build time).
    pub development: bool,
}

/// This build.
#[must_use]
pub fn build_info() -> BuildInfo {
    let version = env!("CARGO_PKG_VERSION");
    BuildInfo {
        version,
        // The image's Dockerfile says `unknown` when it is not told.
        commit: option_env!("KRISHIV_GIT_SHA").filter(|sha| !sha.is_empty() && *sha != "unknown"),
        development: !is_release(version, option_env!("KRISHIV_RELEASE_TAG")),
    }
}

/// Whether `tag` is the release tag of `version`: only `v<version>` is, so a branch name, another
/// version's tag or an empty stamp leaves a development build.
fn is_release(version: &str, tag: Option<&str>) -> bool {
    tag.and_then(|tag| tag.strip_prefix('v')) == Some(version)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_tag_of_its_own_version_makes_a_release() {
        assert!(is_release("0.4.0", Some("v0.4.0")));
        for tag in [
            None,
            Some(""),
            Some("main"),
            Some("0.4.0"),
            Some("v0.4.0-rc.1"),
            Some("v0.3.9"),
        ] {
            assert!(!is_release("0.4.0", tag), "{tag:?}");
        }
    }

    #[test]
    fn the_build_reports_the_package_version_and_never_an_empty_commit() {
        let info = build_info();
        assert_eq!(info.version, env!("CARGO_PKG_VERSION"));
        assert_ne!(info.commit, Some(""));
    }
}
