// SPDX-License-Identifier: Apache-2.0
//! [`AwsCredentialChain`]: the AWS credentials of the process for a client that is not an object
//! store (the Glue catalog signs its own requests).
//!
//! The chain is object_store's, the one an S3 store without configured keys uses: static keys, a
//! web identity token exchanged at STS, a container role, then the EC2 instance role (through
//! `InstanceRole`, so a machine without one gets a quick error naming the settings). object_store
//! caches a temporary credential and fetches the next one before it expires.
use std::fmt;
use std::sync::Arc;

use krishiv_common::secret::SecretString;
use object_store::CredentialProvider;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};

use super::instance_role::{self, InstanceRole};
use crate::http_clients::SharedHttpClients;

/// The variables that name a credential or where one is asked for. No other `AWS_*` variable is
/// read: one meant for S3 (an endpoint, a checksum) must not change or refuse this chain.
const VARIABLES: [(&str, AmazonS3ConfigKey); 11] = [
    ("AWS_ACCESS_KEY_ID", AmazonS3ConfigKey::AccessKeyId),
    ("AWS_SECRET_ACCESS_KEY", AmazonS3ConfigKey::SecretAccessKey),
    ("AWS_SESSION_TOKEN", AmazonS3ConfigKey::Token),
    (
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        AmazonS3ConfigKey::WebIdentityTokenFile,
    ),
    ("AWS_ROLE_ARN", AmazonS3ConfigKey::RoleArn),
    ("AWS_ROLE_SESSION_NAME", AmazonS3ConfigKey::RoleSessionName),
    ("AWS_ENDPOINT_URL_STS", AmazonS3ConfigKey::StsEndpoint),
    (
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        AmazonS3ConfigKey::ContainerCredentialsRelativeUri,
    ),
    (
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        AmazonS3ConfigKey::ContainerCredentialsFullUri,
    ),
    (
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        AmazonS3ConfigKey::ContainerAuthorizationTokenFile,
    ),
    ("AWS_METADATA_ENDPOINT", AmazonS3ConfigKey::MetadataEndpoint),
];

/// One set of AWS keys. `Debug` shows none of them.
#[derive(Clone)]
pub struct AwsKeys {
    /// The access key id.
    pub access_key_id: String,
    /// The secret access key.
    pub secret_access_key: SecretString,
    /// The session token of temporary keys.
    pub session_token: Option<SecretString>,
}

impl fmt::Debug for AwsKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsKeys").finish_non_exhaustive()
    }
}

/// The default AWS credentials of the process (see the module documentation for the order).
#[derive(Clone)]
pub struct AwsCredentialChain {
    provider: Arc<dyn CredentialProvider<Credential = AwsCredential>>,
}

impl fmt::Debug for AwsCredentialChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsCredentialChain").finish_non_exhaustive()
    }
}

impl AwsCredentialChain {
    /// The chain the process environment describes. `region` picks the STS endpoint, `service`
    /// names the client in errors, `settings` says what a user can set instead (the text after "no
    /// AWS credentials are configured"), and `clients` makes the HTTP clients that ask STS and the
    /// metadata services.
    ///
    /// # Errors
    /// Variables that do not form a credential, such as an access key id without its secret key.
    pub fn from_env(
        region: &str,
        service: &str,
        settings: &str,
        clients: Option<&SharedHttpClients>,
    ) -> object_store::Result<Self> {
        let vars = VARIABLES
            .iter()
            .filter_map(|(name, _)| Some(((*name).to_owned(), std::env::var(name).ok()?)));
        Self::from_vars(vars, region, service, settings, clients)
    }

    /// [`Self::from_env`] over `vars` instead of the process environment. Variables that name no
    /// credential, and empty ones, are ignored.
    ///
    /// # Errors
    /// As [`Self::from_env`].
    pub fn from_vars(
        vars: impl IntoIterator<Item = (String, String)>,
        region: &str,
        service: &str,
        settings: &str,
        clients: Option<&SharedHttpClients>,
    ) -> object_store::Result<Self> {
        // The bucket is never asked for: the builder only needs a name.
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(service)
            .with_region(region);
        for (name, value) in vars {
            if value.is_empty() {
                continue;
            }
            if let Some((_, key)) = VARIABLES.iter().find(|(known, _)| *known == name) {
                builder = builder.with_config(*key, value);
            }
        }
        if let Some(clients) = clients {
            builder = builder.with_http_connector(clients.clone());
        }
        let provider: Arc<dyn CredentialProvider<Credential = AwsCredential>> =
            if instance_role::applies(&builder) {
                Arc::new(
                    InstanceRole::new(&builder, service, clients)?
                        .naming(format!("no AWS credentials are configured {settings}")),
                )
            } else {
                Arc::clone(builder.build()?.credentials())
            };
        Ok(Self { provider })
    }

    /// The keys to sign with now. Ask before every request: temporary keys change.
    ///
    /// # Errors
    /// No credential is configured, or the service that gives it failed. The text may name
    /// addresses, never a secret.
    pub async fn get(&self) -> object_store::Result<AwsKeys> {
        let credential = self.provider.get_credential().await?;
        Ok(AwsKeys {
            access_key_id: credential.key_id.clone(),
            secret_access_key: SecretString::new(&credential.secret_key),
            session_token: credential.token.as_deref().map(SecretString::new),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::instance_role::tests::{metadata_service, metadata_service_with};
    use super::*;

    const SETTINGS: &str = "(set `option.accessKeyId`)";

    fn chain(vars: &[(&str, &str)]) -> object_store::Result<AwsCredentialChain> {
        let vars = vars.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        AwsCredentialChain::from_vars(vars, "eu-west-1", "glue", SETTINGS, None)
    }

    #[tokio::test]
    async fn static_variables_are_the_keys_and_other_variables_are_ignored() {
        let chain = chain(&[
            ("AWS_ACCESS_KEY_ID", "AKID"),
            ("AWS_SECRET_ACCESS_KEY", "hunter2"),
            ("AWS_SESSION_TOKEN", "tok"),
            // Neither a checksum S3 refuses nor its endpoint is this chain's business.
            ("AWS_CHECKSUM_ALGORITHM", "nonsense"),
            ("AWS_ENDPOINT_URL", "http://minio:9000"),
        ])
        .unwrap();
        let keys = chain.get().await.unwrap();
        assert_eq!(keys.access_key_id, "AKID");
        assert_eq!(keys.secret_access_key.expose_secret(), "hunter2");
        assert_eq!(keys.session_token.as_ref().unwrap().expose_secret(), "tok");
        let shown = format!("{keys:?} {chain:?}");
        for secret in ["AKID", "hunter2", "tok"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[test]
    fn half_a_pair_of_keys_is_refused() {
        let e = chain(&[("AWS_ACCESS_KEY_ID", "AKID")]).unwrap_err();
        assert!(!e.to_string().contains("AKID"), "{e}");
        chain(&[("AWS_SECRET_ACCESS_KEY", "hunter2")]).unwrap_err();
    }

    #[tokio::test]
    async fn the_instance_role_gives_keys_when_no_variable_does() {
        let (endpoint, seen) = metadata_service(0).await;
        let chain = chain(&[
            ("AWS_METADATA_ENDPOINT", &endpoint),
            // An empty variable is an unset one.
            ("AWS_ACCESS_KEY_ID", ""),
        ])
        .unwrap();
        let keys = chain.get().await.unwrap();
        assert_eq!(keys.access_key_id, "ASIAROLE");
        assert!(keys.session_token.is_some());
        let asked = seen.lock().unwrap().len();
        chain.get().await.unwrap();
        assert!(seen.lock().unwrap().len() <= 2 * asked);
    }

    #[tokio::test]
    async fn no_credential_at_all_names_the_settings_given() {
        let (endpoint, _) = metadata_service_with(|_, _| "404 Not Found").await;
        let e = chain(&[("AWS_METADATA_ENDPOINT", &endpoint)])
            .unwrap()
            .get()
            .await
            .unwrap_err();
        assert!(
            matches!(e, object_store::Error::Unauthenticated { .. }),
            "{e:?}"
        );
        let text = e.to_string();
        assert!(
            text.contains("no AWS credentials are configured (set `option.accessKeyId`)")
                && text.contains("has no role to give"),
            "{text}"
        );
        assert!(!text.contains("fs.s3a"), "{text}");
    }
}
