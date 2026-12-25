// SPDX-License-Identifier: Apache-2.0

//! The key material parquet-java's key tools store in a file (`KeyMaterial`,
//! type `PKMT1`): which master key wraps a data key, and the wrapped key.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Map, Value};

/// The only material type parquet-java has.
const TYPE: &str = "PKMT1";
/// Longer metadata is not a wrapped key.
const MAX_BYTES: usize = 64 * 1024;
/// What parquet-java writes for a KMS instance nobody named.
const DEFAULT_INSTANCE: &str = "DEFAULT";

/// A data key as a file stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct KeyMaterial {
    /// The id of the master key at the key service.
    pub(super) master_key_id: String,
    /// The data key: wrapped by the key encryption key when there is one, by
    /// the key service otherwise.
    pub(super) wrapped_dek: String,
    /// The key encryption key of double wrapping.
    pub(super) kek: Option<WrappedKek>,
    /// The file names a KMS instance or URL. Ours has none, and the names are
    /// used for nothing but a hint when the key is not available.
    pub(super) other_kms: bool,
}

/// A key encryption key as a file stores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct WrappedKek {
    /// Random bytes naming the key; the additional data of what it wraps.
    pub(super) id: Vec<u8>,
    /// The key, wrapped by the key service.
    pub(super) wrapped: String,
}

/// Why key metadata was not accepted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MaterialRefusal {
    /// Not the JSON of parquet-java's key tools.
    Malformed(&'static str),
    /// The keys are in a file next to the data (`_KEY_MATERIAL_FOR_…`).
    External,
}

impl KeyMaterial {
    /// Parses the key metadata of a footer or a column.
    pub(super) fn parse(metadata: &[u8]) -> Result<Self, MaterialRefusal> {
        use MaterialRefusal::Malformed;
        if metadata.is_empty() {
            return Err(Malformed("the file names no key"));
        }
        if metadata.len() > MAX_BYTES {
            return Err(Malformed("the key metadata is too long"));
        }
        let json: Map<String, Value> = serde_json::from_slice(metadata)
            .map_err(|_| Malformed("the key metadata was not written by Parquet's key tools"))?;
        let text = |name: &str| json.get(name).and_then(Value::as_str).map(str::to_owned);
        if text("keyMaterialType").as_deref() != Some(TYPE) {
            return Err(Malformed("the key metadata has an unknown type"));
        }
        if json.get("internalStorage").and_then(Value::as_bool) == Some(false) {
            return Err(MaterialRefusal::External);
        }
        let need = |name: &str| text(name).ok_or(Malformed("the key metadata misses a field"));
        let double = json
            .get("doubleWrapping")
            .and_then(Value::as_bool)
            .ok_or(Malformed("the key metadata misses a field"))?;
        let kek = if double {
            Some(WrappedKek {
                id: STANDARD
                    .decode(need("keyEncryptionKeyID")?)
                    .map_err(|_| Malformed("the key metadata holds an invalid key id"))?,
                wrapped: need("wrappedKEK")?,
            })
        } else {
            None
        };
        let other_kms = ["kmsInstanceID", "kmsInstanceURL"]
            .iter()
            .filter_map(|name| text(name))
            .any(|v| !v.is_empty() && v != DEFAULT_INSTANCE);
        Ok(Self {
            other_kms,
            master_key_id: need("masterKeyID")?,
            wrapped_dek: need("wrappedDEK")?,
            kek,
        })
    }

    /// The key metadata to store in a file. The footer's also names the KMS
    /// instance; ours is configured on the server, so the file says `DEFAULT`.
    pub(super) fn to_metadata(&self, footer: bool) -> Vec<u8> {
        let mut json = Map::new();
        let mut put = |name: &str, value: Value| json.insert(name.to_owned(), value);
        put("keyMaterialType", TYPE.into());
        put("internalStorage", true.into());
        put("isFooterKey", footer.into());
        if footer {
            put("kmsInstanceID", DEFAULT_INSTANCE.into());
            put("kmsInstanceURL", DEFAULT_INSTANCE.into());
        }
        put("masterKeyID", self.master_key_id.as_str().into());
        put("wrappedDEK", self.wrapped_dek.as_str().into());
        put("doubleWrapping", self.kek.is_some().into());
        if let Some(kek) = &self.kek {
            put("keyEncryptionKeyID", STANDARD.encode(&kek.id).into());
            put("wrappedKEK", kek.wrapped.as_str().into());
        }
        Value::Object(json).to_string().into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn material_round_trips() {
        for kek in [
            None,
            Some(WrappedKek {
                id: vec![1; 16],
                wrapped: "a2Vr".to_owned(),
            }),
        ] {
            let m = KeyMaterial {
                master_key_id: "k\"1".to_owned(),
                wrapped_dek: "ZGVr".to_owned(),
                kek,
                other_kms: false,
            };
            for footer in [true, false] {
                let bytes = m.to_metadata(footer);
                assert_eq!(KeyMaterial::parse(&bytes), Ok(m.clone()));
                let text = String::from_utf8(bytes).unwrap();
                assert_eq!(text.contains("kmsInstanceID"), footer, "{text}");
            }
        }
    }

    #[test]
    fn other_metadata_is_refused() {
        let malformed = |b: &[u8]| {
            assert!(
                matches!(KeyMaterial::parse(b), Err(MaterialRefusal::Malformed(_))),
                "{b:?}"
            );
        };
        malformed(b"");
        malformed(b"kf");
        malformed(b"[]");
        malformed(&vec![b' '; MAX_BYTES + 1]);
        malformed(br#"{"keyMaterialType":"PKMT2"}"#);
        malformed(br#"{"keyMaterialType":"PKMT1","internalStorage":true}"#);
        malformed(
            br#"{"keyMaterialType":"PKMT1","doubleWrapping":true,"masterKeyID":"k","wrappedDEK":"","keyEncryptionKeyID":"*","wrappedKEK":""}"#,
        );
        assert_eq!(
            KeyMaterial::parse(
                br#"{"keyMaterialType":"PKMT1","internalStorage":false,"keyReference":"footerKey"}"#
            ),
            Err(MaterialRefusal::External)
        );
    }
}
