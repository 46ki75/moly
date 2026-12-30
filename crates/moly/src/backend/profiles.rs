//! Native host policy. Only a separately trusted binding ID selects host inputs.
use super::{
    AuthState, Error, ProviderConfig, ResolvedProvider, codex_options, command_for, optional_env,
    provider_options, secret_reference,
};
use moly_client::{
    profile::{Bindings, Bound, Catalog, Error::UnavailableBinding},
    protocol::{ConnectionId, MAX_CREDENTIAL_BYTES},
};
use std::{env, path::PathBuf};

pub(super) fn selected(named: Option<&str>) -> bool {
    named.is_some() || env::var_os("MOLY_PROFILE").is_some()
}

pub(super) fn resolve(name: &str) -> Result<ResolvedProvider, Error> {
    let catalog = Catalog::parse(
        &optional_env("MOLY_PROFILES")?.ok_or(Error::InvalidConfig("MOLY_PROFILES required"))?,
    )?;
    let selected = catalog.resolve(name)?;
    let bindings = Bindings::parse(
        &optional_env("MOLY_PROFILE_BINDINGS")?
            .ok_or(Error::InvalidConfig("MOLY_PROFILE_BINDINGS required"))?,
    )?;
    native(bindings.bind(selected)?)
}

fn native(bound: Bound<'_>) -> Result<ResolvedProvider, Error> {
    let selected = bound.selection();
    // The native hosts only have volatile context and an in-memory secret
    // slot. Neither implements a Session Store or durable credential storage.
    if selected.session_store() != "ephemeral" || selected.credential_store() != "memory" {
        return Err(UnavailableBinding.into());
    }
    let id = bound.binding().to_ascii_uppercase();
    let provider = selected.provider();
    let model = Some(selected.model().to_owned());
    let has_scope = selected.credential_ref().is_some();
    match provider {
        "openai" | "opencode-go" | "openai-x-api-key" => {
            // Require a destination even for Providers with legacy defaults.
            let endpoint = env::var(format!("MOLY_PROFILE_ENDPOINT_{id}"))
                .map_err(|_| Error::InvalidConfig("named endpoint required"))?;
            let credential = if has_scope {
                let key = env::var(format!("MOLY_PROFILE_KEY_{id}"))
                    .map_err(|_| Error::NamedCredential)?;
                if !(1..=MAX_CREDENTIAL_BYTES).contains(&key.len())
                    || !key.bytes().all(|b| b.is_ascii_graphic())
                {
                    return Err(Error::NamedCredential);
                }
                Some(key)
            } else if provider != "openai" {
                return Err(Error::NamedCredential);
            } else {
                None
            };
            Ok(ResolvedProvider {
                config: ProviderConfig {
                    command: command_for(provider, None)?,
                    options: provider_options(provider, Some(endpoint), model)?,
                },
                secret_ref: secret_reference(provider, has_scope),
                credential,
                auth_state: None,
            })
        }
        "openai-codex" if has_scope => {
            let path = env::var_os(format!("MOLY_PROFILE_AUTH_STATE_{id}"))
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
                .ok_or(Error::AuthState("absolute named OAuth state path required"))?;
            let state = AuthState::load(path, true)?;
            Ok(ResolvedProvider {
                config: ProviderConfig {
                    command: command_for(provider, None)?,
                    options: codex_options(model, &state)?,
                },
                secret_ref: Some(format!("cli-oauth-{}", ConnectionId::new())),
                credential: None,
                auth_state: Some(state),
            })
        }
        _ => Err(UnavailableBinding.into()),
    }
}

/// Neither the active binding nor other profiles' secrets belong to the
/// unmanaged Agent Server, even when starting it in legacy mode.
pub(super) fn remove_from(command: &mut tokio::process::Command) {
    for (name, _) in env::vars_os() {
        if name
            .to_string_lossy()
            .to_ascii_uppercase()
            .starts_with("MOLY_PROFILE")
        {
            command.env_remove(name);
        }
    }
}
