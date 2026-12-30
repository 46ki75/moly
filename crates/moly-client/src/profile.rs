//! Portable, nonsecret Client configuration. No discovery, IPC or execution.
use serde::{
    Deserialize, Serialize,
    de::{self, MapAccess, Visitor},
};
use std::{collections::BTreeMap, fmt};

/// Configuration failures never include input values or parser diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The UTF-8 input exceeded 64 KiB.
    #[error("profile catalog exceeds 65536 bytes")]
    CatalogTooLarge,
    /// Not a nonempty, unambiguous catalog of well-formed profiles.
    #[error("invalid profile catalog")]
    InvalidCatalog,
    /// The selected name is not a logical identifier.
    #[error("invalid profile name")]
    InvalidName,
    /// No profile has this exact name.
    #[error("unknown profile")]
    UnknownProfile,
}

/// A validated collection of profiles keyed by case-sensitive logical name.
pub struct Catalog(BTreeMap<String, Profile>);

/// Logical settings, not executable bindings or a resolved Agent Server config.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Profile {
    provider: String,
    model: String,
    session_store: String,
    credential_store: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    credential_ref: Option<String>,
}

/// One complete, immutable selection from a catalog. This is **not** a
/// capability: the host must separately authorize and bind the requested
/// implementations and credential scope.
#[derive(Clone, Copy, Serialize)]
pub struct Selection<'a> {
    name: &'a str,
    #[serde(flatten)]
    profile: &'a Profile,
}

impl<'a> Selection<'a> {
    /// Exact catalog key.
    pub fn name(self) -> &'a str {
        self.name
    }

    /// Logical Provider name, never a path or command.
    pub fn provider(self) -> &'a str {
        &self.profile.provider
    }

    /// Provider model identifier, preserved verbatim.
    pub fn model(self) -> &'a str {
        &self.profile.model
    }

    /// Requested session storage policy.
    pub fn session_store(self) -> &'a str {
        &self.profile.session_store
    }

    /// Requested credential storage policy.
    pub fn credential_store(self) -> &'a str {
        &self.profile.credential_store
    }

    /// Logical credential label, not a secret, environment variable or
    /// globally addressable slot. Absence must not select an ambient key.
    pub fn credential_ref(self) -> Option<&'a str> {
        self.profile.credential_ref.as_deref()
    }
}

impl Catalog {
    /// Decode the entire catalog from JSON. Reject duplicate names and fields,
    /// including equivalent Unicode escapes, even in unselected entries.
    pub fn parse(json: &str) -> Result<Self, Error> {
        if json.len() > 64 * 1024 {
            return Err(Error::CatalogTooLarge);
        }
        let Object(entries) = serde_json::from_str::<Object<Object<String>>>(json)
            .map_err(|_| Error::InvalidCatalog)?;
        if entries.is_empty() {
            return Err(Error::InvalidCatalog);
        }
        let mut profiles = BTreeMap::new();
        for (name, Object(mut fields)) in entries {
            let profile = Profile {
                provider: fields.remove("provider").ok_or(Error::InvalidCatalog)?,
                model: fields.remove("model").ok_or(Error::InvalidCatalog)?,
                session_store: fields.remove("sessionStore").ok_or(Error::InvalidCatalog)?,
                credential_store: fields
                    .remove("credentialStore")
                    .ok_or(Error::InvalidCatalog)?,
                credential_ref: fields.remove("credentialRef"),
            };
            if !fields.is_empty()
                || !valid_name(&name)
                || !valid_name(&profile.provider)
                || !valid_name(&profile.session_store)
                || !valid_name(&profile.credential_store)
                || !profile.credential_ref.as_deref().is_none_or(valid_name)
                || profile.model.trim().is_empty()
                || profile.model.len() > 256
                || profile.model.chars().any(char::is_control)
            {
                return Err(Error::InvalidCatalog);
            }
            profiles.insert(name, profile);
        }
        Ok(Self(profiles))
    }

    /// Resolve exactly one name from explicit data. No fallback, expansion,
    /// inheritance or cross-profile merging takes place.
    pub fn resolve(&self, name: &str) -> Result<Selection<'_>, Error> {
        if !valid_name(name) {
            return Err(Error::InvalidName);
        }
        let (name, profile) = self.0.get_key_value(name).ok_or(Error::UnknownProfile)?;
        Ok(Selection { name, profile })
    }

    /// List the available names in byte order, independent of JSON field order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }
}

fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

// Require objects (not Serde's positional structs) and check uniqueness
// before an ordinary map or serde_json::Value could discard earlier values.
struct Object<T>(BTreeMap<String, T>);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct Unique<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for Unique<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object with unique keys")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut entries = BTreeMap::new();
                while let Some((key, value)) = map.next_entry()? {
                    if entries.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate key"));
                    }
                }
                Ok(Object(entries))
            }
        }
        input.deserialize_map(Unique(std::marker::PhantomData))
    }
}
