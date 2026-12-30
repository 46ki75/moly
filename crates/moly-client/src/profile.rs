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
    /// The host allowlist was malformed, ambiguous or exceeded 64 KiB.
    #[error("invalid profile bindings")]
    InvalidBindings,
    /// No host implementation was authorized for this complete request.
    #[error("profile binding unavailable")]
    UnavailableBinding,
}

/// A validated collection of profiles keyed by case-sensitive logical name.
pub struct Catalog(BTreeMap<String, Profile>);

/// Logical settings, not executable bindings or a resolved Agent Server config.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Profile {
    model: String,
    #[serde(flatten)]
    scope: Scope,
}

#[derive(PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Scope {
    provider: String,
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
        &self.profile.scope.provider
    }

    /// Provider model identifier, preserved verbatim.
    pub fn model(self) -> &'a str {
        &self.profile.model
    }

    /// Requested session storage policy.
    pub fn session_store(self) -> &'a str {
        &self.profile.scope.session_store
    }

    /// Requested credential storage policy.
    pub fn credential_store(self) -> &'a str {
        &self.profile.scope.credential_store
    }

    /// Logical credential label, not a secret, environment variable or
    /// globally addressable slot. Absence must not select an ambient key.
    pub fn credential_ref(self) -> Option<&'a str> {
        self.profile.scope.credential_ref.as_deref()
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
            let model = fields.remove("model").ok_or(Error::InvalidCatalog)?;
            if !valid_name(&name)
                || model.trim().is_empty()
                || model.len() > 256
                || model.chars().any(char::is_control)
            {
                return Err(Error::InvalidCatalog);
            }
            let scope = scope(fields).ok_or(Error::InvalidCatalog)?;
            profiles.insert(name, Profile { model, scope });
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

/// Trusted host policy, independent of the profile catalog. Each entry
/// authorizes one implementation bundle for one exact profile and scope.
/// Never take this policy from the party requesting access.
pub struct Bindings(BTreeMap<String, (String, Scope)>);

/// A matched selection and its host-defined implementation identifier.
/// The identifier is for lookup in a trusted host registry, not execution.
#[derive(Clone, Copy, Serialize)]
pub struct Bound<'a> {
    #[serde(flatten)]
    selection: Selection<'a>,
    binding: &'a str,
}

impl<'a> Bound<'a> {
    /// The original requested settings, without substitution.
    pub fn selection(self) -> Selection<'a> {
        self.selection
    }

    /// The matched host-local bundle name. Not a portable credential key.
    pub fn binding(self) -> &'a str {
        self.binding
    }
}

impl Bindings {
    /// Decode an explicit JSON allowlist (64 KiB maximum). Each profile name
    /// maps to its allowed settings with an opaque `id` instead of `model`.
    /// A host may authorize multiple models within this scope. An empty
    /// object denies everything. IDs must be unique even under ASCII folding.
    pub fn parse(json: &str) -> Result<Self, Error> {
        if json.len() > 64 * 1024 {
            return Err(Error::InvalidBindings);
        }
        let Object(entries) = serde_json::from_str::<Object<Object<String>>>(json)
            .map_err(|_| Error::InvalidBindings)?;
        let mut bindings = BTreeMap::new();
        let mut ids = std::collections::BTreeSet::new();
        for (name, Object(mut fields)) in entries {
            let id = fields.remove("id").ok_or(Error::InvalidBindings)?;
            if !valid_name(&name) || !valid_name(&id) || !ids.insert(id.to_ascii_lowercase()) {
                return Err(Error::InvalidBindings);
            }
            let scope = scope(fields).ok_or(Error::InvalidBindings)?;
            bindings.insert(name, (id, scope));
        }
        Ok(Self(bindings))
    }

    /// Reject missing or mismatched scopes, including addition or removal of
    /// a credential reference. Does not open stores or resolve secret values.
    pub fn bind<'a>(&'a self, selection: Selection<'a>) -> Result<Bound<'a>, Error> {
        let (binding, _) = self
            .0
            .get(selection.name)
            .filter(|(_, allowed)| *allowed == selection.profile.scope)
            .ok_or(Error::UnavailableBinding)?;
        Ok(Bound { selection, binding })
    }
}

fn scope(mut fields: BTreeMap<String, String>) -> Option<Scope> {
    let scope = Scope {
        provider: fields.remove("provider")?,
        session_store: fields.remove("sessionStore")?,
        credential_store: fields.remove("credentialStore")?,
        credential_ref: fields.remove("credentialRef"),
    };
    (fields.is_empty()
        && valid_name(&scope.provider)
        && valid_name(&scope.session_store)
        && valid_name(&scope.credential_store)
        && scope.credential_ref.as_deref().is_none_or(valid_name))
    .then_some(scope)
}

/// String-only bridge for the browser facade. Neither JS objects nor
/// JavaScript callbacks enter the resolver.
#[cfg(all(feature = "browser", target_arch = "wasm32", target_os = "unknown"))]
#[wasm_bindgen::prelude::wasm_bindgen(js_name = resolveProfileJson)]
pub fn resolve_profile_json(catalog: &str, name: &str, bindings: &str) -> Result<String, String> {
    let profiles = Catalog::parse(catalog).map_err(|error| error.to_string())?;
    let selection = profiles.resolve(name).map_err(|error| error.to_string())?;
    let allowed = Bindings::parse(bindings).map_err(|error| error.to_string())?;
    let matched = allowed.bind(selection).map_err(|error| error.to_string())?;
    serde_json::to_string(&matched).map_err(|_| "profile encoding failed".into())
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
